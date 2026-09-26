//! A real SQLite failure reaches the native negative reply and owned Complete.
use super::*;
use weft_mount_bridge::{CompleteCallbackRequest, NativeReplyOutcome};
use weft_mount_catalog::CatalogError;
use weft_storage::sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Table},
};

const STAGE: &str = "weft_mount_stage";
const HIDDEN: &str = "p18_fault_mount_stage";

async fn rename_stage(host: &TroveHost, from: &str, to: &str) -> Result<()> {
    let statement = Table::rename()
        .table(Alias::new(from), Alias::new(to))
        .to_owned();
    host.files()
        .platform()
        .connection()
        .execute(&statement)
        .await
        .map_err(CatalogError::from)
        .map_err(weft_file_host::Error::from)?;
    Ok(())
}

struct Evidence {
    stage: StagedPublication,
    cursor: CatalogCursor,
    failure: weft_file_host::Error,
    complete: CompleteCallbackRequest,
}

fn prepared_pair(first: &weft_file_host::Error, prepared: &weft_file_host::Error) -> bool {
    use weft_mount_publisher::Error as P;
    fn contains_pair(error: &P, expected: &Arc<weft_storage::sea_orm::DbErr>) -> bool {
        let P::Cleanup { cause, cleanup } = error else {
            return false;
        };
        if let (P::Io(io), P::Catalog(CatalogError::Database(database))) =
            (cause.as_ref(), cleanup.as_ref())
            && io.raw_os_error() == Some(nix::libc::EIO)
            && Arc::ptr_eq(database, expected)
        {
            return true;
        }
        contains_pair(cause, expected) || contains_pair(cleanup, expected)
    }
    match (first, prepared) {
        (
            weft_file_host::Error::Publisher(P::Catalog(CatalogError::Database(first))),
            weft_file_host::Error::Publisher(prepared),
        ) => contains_pair(prepared, first),
        _ => false,
    }
}

async fn inject(
    host: &TroveHost,
    mounted: &MountHost,
    observed: &Observed,
    config: &Config,
    hidden: &mut bool,
) -> Result<Evidence> {
    let gate = observed.sql_gate.as_ref().expect("SQL fixture gate");
    let mut before_sql = gate.begin.subscribe();
    let mut delivered = observed.captured.subscribe();
    let mut completed = observed.completed.subscribe();
    observed.armed.store(true, Ordering::SeqCst);
    apply_directory(host, config).await?;
    let begin = tokio::time::timeout(WAIT, before_sql.wait_for(Option::is_some))
        .await
        .map_err(|_| Error::Invalid("native Begin did not reach SQL gate"))?
        .map_err(|_| Error::Invalid("SQL gate observer closed"))?
        .clone()
        .ok_or(Error::Invalid("SQL gate Begin absent"))?;
    let catalog = CatalogStore::new(&host.files().platform());
    let stage = catalog
        .staging(&config.mount_id, &begin.ticket.operation_id)
        .await
        .map_err(weft_file_host::Error::from)?
        .ok_or(Error::Invalid("SQL gate stage absent"))?;
    let cursor = catalog
        .cursor(&config.mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    require(
        stage.phase == PublicationStagePhase::Reserved && stage.publication.receipt.is_none(),
        "SQL fault must precede materialization",
    )?;
    let (process, session) = observed
        .process
        .get()
        .ok_or(Error::Invalid("Bootstrap absent"))?;
    require(
        *session == begin.session
            && extension_process_identity(process.pid, process.launch_nonce.clone())? == *process,
        "SQL gate is not the actual native Begin",
    )?;

    // The only schema mutation is in this isolated test library. No raw SQL,
    // alternate connection or fabricated callback result is involved.
    rename_stage(host, STAGE, HIDDEN).await?;
    *hidden = true;
    gate.release.cancel();
    let captured = tokio::time::timeout(WAIT, delivered.wait_for(Option::is_some))
        .await
        .map_err(|_| Error::Invalid("real SQL failure delivery timed out"))?
        .map_err(|_| Error::Invalid("SQL delivery observer closed"))?
        .clone()
        .ok_or(Error::Invalid("SQL failure delivery absent"))?;
    require(
        captured.begin == begin && matches!(captured.delivery, CallbackDelivery::Failed { .. }),
        "SQL failure was not delivered as the exact Failed DTO",
    )?;
    // Restore the actual table before delivering the negative result, so any
    // subsequent recovery/close reads see the original database schema.
    rename_stage(host, HIDDEN, STAGE).await?;
    *hidden = false;
    require(
        catalog
            .staging(&config.mount_id, &begin.ticket.operation_id)
            .await
            .map_err(weft_file_host::Error::from)?
            .as_ref()
            == Some(&stage),
        "failed SQL callback changed its stage",
    )?;
    require(
        observed.completions.load(Ordering::SeqCst) == 0,
        "native Complete escaped the DTO gate",
    )?;
    observed.release.cancel();
    let (complete, successful) = tokio::time::timeout(WAIT, completed.wait_for(Option::is_some))
        .await
        .map_err(|_| Error::Invalid("negative native reply did not Complete"))?
        .map_err(|_| Error::Invalid("Complete observer closed"))?
        .clone()
        .ok_or(Error::Invalid("Complete result absent"))?;
    require(
        complete.begin == begin && complete.outcome == NativeReplyOutcome::Replied && !successful,
        "negative reply must drain, while generic SQL failure remains a failed Complete",
    )?;
    let failure = tokio::time::timeout(WAIT, mounted.wait_failure())
        .await
        .map_err(|_| Error::Invalid("generic SQL failure did not remain fatal"))?;
    require(
        matches!(
            failure,
            weft_file_host::Error::Publisher(weft_mount_publisher::Error::Catalog(
                CatalogError::Database(_)
            ))
        ),
        "the original typed database failure was replaced",
    )?;
    require(
        catalog
            .staging(&config.mount_id, &begin.ticket.operation_id)
            .await
            .map_err(weft_file_host::Error::from)?
            .as_ref()
            == Some(&stage)
            && catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?
                == cursor,
        "negative SQL callback advanced durable state",
    )?;
    eprintln!(
        "P18_CALLBACK_SQL {}",
        serde_json::json!({
            "stage": "negative_completed", "failed_dto": true, "exact_begin": true,
            "native_replied": true, "complete_rpc_success": false, "database_first": true,
            "table_restored": true, "phase_reserved": true, "receipt": false,
            "cursor_advanced": false,
        })
    );
    Ok(Evidence {
        stage,
        cursor,
        failure,
        complete,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: real FSKit negative reply from a temporary-library SQL fault"]
async fn real_sql_failure_replies_negatively_and_preserves_database_cause_through_close() {
    failed_sql_fixture().await;
}

pub(super) async fn failed_sql_fixture() -> (tempfile::TempDir, Config, StagedPublication) {
    assert_eq!(
        std::env::var("TROVE_P18_EXTENSION_EXIT_CONTRACT").as_deref(),
        Ok("1")
    );
    exclusive_mount(None).await.unwrap();
    let temporary = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(temporary.path()).unwrap();
    let root = base.join("library");
    let path = base.join("mounted");
    std::fs::create_dir(&path).unwrap();
    let host = TroveHost::initialize(library(&root)).await.unwrap();
    let config = config(&host, path.clone()).await;
    let directory = filesystem::Directory::prepare(path.clone(), host.files().root().into())
        .await
        .unwrap();
    let mounted = host
        .files()
        .initialize_mount(config.options())
        .await
        .unwrap();
    let observed = Observed::sql_failure(mounted.clone());
    let listener = transport::Listener::start(observed.clone(), &config.mount_id)
        .await
        .unwrap();
    let mut hidden = false;
    let result = async {
        directory.recheck().await?;
        filesystem::require_unmounted(&path).await?;
        filesystem::mount(&path, &listener.resource, CancellationToken::new()).await?;
        filesystem::require_owned(&path, &listener.resource).await?;
        mounted.attach_mounted(path.clone()).await?;
        exclusive_mount(Some((&path, &listener.resource))).await?;
        inject(&host, &mounted, &observed, &config, &mut hidden).await
    }
    .await;
    let restored = if hidden {
        rename_stage(&host, HIDDEN, STAGE).await
    } else {
        Ok(())
    };
    observed.sql_gate.as_ref().unwrap().release.cancel();
    observed.release.cancel();
    // Every accepted owner drains before any assertion, including SQL/setup
    // failure paths. There is no process signal or timeout cleanup policy.
    let prepared = mounted.prepare_unmount().await;
    let unmounted = filesystem::unmount_owned(&path, &listener.resource).await;
    let closed = mounted.close().await;
    let repeated = mounted.close().await;
    let listener_closed = listener.close().await;
    let host_closed = host.close().await;
    let gone = filesystem::require_unmounted(&path).await;
    eprintln!(
        "P18_CALLBACK_SQL {}",
        serde_json::json!({
            "stage": "owned_closed", "table_restored": restored.is_ok(),
            "prepared_failed": prepared.is_err(), "closed_failed": closed.is_err(),
            "repeated_failed": repeated.is_err(), "owner_failed": host_closed.is_err(),
            "ordinary_unmount": unmounted.is_ok(), "listener_close": listener_closed.is_ok(),
            "mount_absent": gone.is_ok(),
            "prepared_io_and_sql": result.as_ref().is_ok_and(|evidence| prepared.as_ref().is_err_and(|error| prepared_pair(&evidence.failure, error))),
            "closed_first_retained": result.as_ref().is_ok_and(|evidence| closed.as_ref().is_err_and(|error| retains_first(&evidence.failure, error))),
            "repeated_first_retained": result.as_ref().is_ok_and(|evidence| repeated.as_ref().is_err_and(|error| retains_first(&evidence.failure, error))),
        })
    );
    restored.unwrap();
    let evidence = result.unwrap();
    // Preparation returns publisher lane drainage, including the real syscall
    // EIO and original callback Database error. Full close additionally places
    // the MountHost's saved first cause at its own outer error boundary.
    assert!(
        prepared
            .as_ref()
            .is_err_and(|e| prepared_pair(&evidence.failure, e))
    );
    assert!(
        closed
            .as_ref()
            .is_err_and(|e| retains_first(&evidence.failure, e))
    );
    assert!(
        repeated
            .as_ref()
            .is_err_and(|e| retains_first(&evidence.failure, e))
    );
    assert!(host_closed.is_err());
    unmounted.unwrap();
    listener_closed.unwrap();
    gone.unwrap();
    assert!(observed.completions.load(Ordering::SeqCst) >= 1);
    assert!(!observed.changed_payload.load(Ordering::SeqCst));
    assert_eq!(evidence.complete.outcome, NativeReplyOutcome::Replied);
    let reopened = TroveHost::open(library(&root)).await.unwrap();
    let catalog = CatalogStore::new(&reopened.files().platform());
    let stage = catalog
        .staging(
            &config.mount_id,
            &evidence.stage.publication.intent.operation_id,
        )
        .await;
    let cursor = catalog.cursor(&config.mount_id).await;
    let closed = reopened.close().await;
    assert_eq!(stage.unwrap(), Some(evidence.stage.clone()));
    assert_eq!(cursor.unwrap(), evidence.cursor);
    closed.unwrap();
    exclusive_mount(None).await.unwrap();
    eprintln!(
        "P18_CALLBACK_SQL {}",
        serde_json::json!({
            "stage": "strict_reopen", "schema_restored": true, "stage_retained": true,
            "cursor_retained": true, "normal_close": true, "mount_absent": true,
        })
    );
    (temporary, config, evidence.stage)
}
