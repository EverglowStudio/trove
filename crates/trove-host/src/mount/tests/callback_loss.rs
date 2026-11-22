//! Actual extension exit after SQL Begin and before the native reply/Complete.
//! No Disconnect RPC, synthetic callback or hand-written catalog state is used.
mod complete_ack_loss;
mod complete_loss;
mod detach_response;
mod mixed;
mod obsolete;
mod prepare_drop;
mod recovery;
mod retain_cleanup;
mod service;
mod sql_failure;
mod sql_recovery;
mod terminal;

use super::*;
use service::{Captured, Observed};
use std::sync::atomic::Ordering;
use weft_core::items::{ApplyItems, ItemContentKind, ItemMutation, ItemOrderTarget, ItemRef};
use weft_file_host::mount::{MountHost, extension_process_identity};
use weft_mount_bridge::{CallbackDelivery, ExtensionProcess};
use weft_mount_catalog::{CatalogCursor, CatalogStore, PublicationStagePhase, StagedPublication};

const WAIT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
enum Boundary {
    Materialized,
    Parked,
    Installed,
    Applied,
}

impl Boundary {
    fn phase(self) -> PublicationStagePhase {
        match self {
            Self::Materialized => PublicationStagePhase::Materialized,
            Self::Parked => PublicationStagePhase::Parked,
            Self::Installed => PublicationStagePhase::Installed,
            Self::Applied => PublicationStagePhase::Applied,
        }
    }

    fn receipt(self) -> bool {
        matches!(self, Self::Applied)
    }

    fn label(self) -> &'static str {
        match self {
            Self::Materialized => "materialized",
            Self::Parked => "parked",
            Self::Installed => "installed",
            Self::Applied => "applied",
        }
    }
}

fn require(value: bool, message: &'static str) -> Result<()> {
    value.then_some(()).ok_or(Error::Invalid(message))
}

// Read only the OS table, never the mounted path while a callback is held.
// A process-wide fault is permitted only for this single test-owned volume.
async fn exclusive_mount(expected: Option<(&Path, &transport::Resource)>) -> Result<()> {
    let mut command = tokio::process::Command::new("/sbin/mount");
    command.env("LC_ALL", "C");
    let output = command::run(command, None).await?;
    output.success("contract-mount-table")?;
    let table =
        String::from_utf8(output.stdout).map_err(|_| Error::Invalid("mount table encoding"))?;
    let mut mounts = table
        .lines()
        .filter(|line| line.contains(" (weftfs,") || line.ends_with(" (weftfs)"));
    match expected {
        None => require(mounts.next().is_none(), "another FSKit volume is active"),
        Some((path, resource)) => {
            let prefix = format!("{} on {} (weftfs", resource.url, path.display());
            require(
                mounts.next().is_some_and(|line| line.starts_with(&prefix))
                    && mounts.next().is_none(),
                "fault requires the sole exact owned FSKit volume",
            )
        }
    }
}

fn reply_lost(error: &weft_file_host::Error) -> bool {
    match error {
        weft_file_host::Error::Cleanup { cause, cleanup } => {
            reply_lost(cause) || reply_lost(cleanup)
        }
        weft_file_host::Error::Publisher(error) => publisher_reply_lost(error),
        _ => false,
    }
}

fn publisher_reply_lost(error: &weft_mount_publisher::Error) -> bool {
    match error {
        weft_mount_publisher::Error::ReplyLost => true,
        weft_mount_publisher::Error::Cleanup { cause, cleanup } => {
            publisher_reply_lost(cause) || publisher_reply_lost(cleanup)
        }
        _ => false,
    }
}

// FileHost close combines the saved first failure with its drain result. Check
// the same typed failure, including the retained Arc identities for dual errors.
fn retains_first(first: &weft_file_host::Error, closed: &weft_file_host::Error) -> bool {
    let closed = match closed {
        weft_file_host::Error::Cleanup { cause, .. } => cause.as_ref(),
        value => value,
    };
    match (first, closed) {
        (weft_file_host::Error::Publisher(first), weft_file_host::Error::Publisher(closed)) => {
            match (first, closed) {
                (
                    weft_mount_publisher::Error::ReplyLost,
                    weft_mount_publisher::Error::ReplyLost,
                ) => true,
                (
                    weft_mount_publisher::Error::Catalog(
                        weft_mount_catalog::CatalogError::Database(a),
                    ),
                    weft_mount_publisher::Error::Catalog(
                        weft_mount_catalog::CatalogError::Database(b),
                    ),
                ) => Arc::ptr_eq(a, b),
                (
                    weft_mount_publisher::Error::Cleanup {
                        cause: a,
                        cleanup: b,
                    },
                    weft_mount_publisher::Error::Cleanup {
                        cause: c,
                        cleanup: d,
                    },
                ) => Arc::ptr_eq(a, c) && Arc::ptr_eq(b, d),
                _ => false,
            }
        }
        _ => false,
    }
}

struct Evidence {
    captured: Arc<Captured>,
    before: CatalogCursor,
    staged: StagedPublication,
    after: StagedPublication,
    cursor: CatalogCursor,
    failure: weft_file_host::Error,
    process: ExtensionProcess,
}

async fn apply_directory(host: &TroveHost, config: &Config) -> Result<()> {
    host.files()
        .owner()
        .item_apply(ApplyItems {
            space: config.options().catalog.space,
            command_id: uuid::Uuid::now_v7().to_string(),
            expected_version: None,
            mutations: vec![
                ItemMutation::Create {
                    temp_id: "child".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                    title: "Callback loss".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    relation: weft_core::items::DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    temp_id: "edge".into(),
                    parent: ItemRef::Id(config.root_item_id.clone()),
                    child: ItemRef::Temp("child".into()),
                    name: "callback-loss".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        })
        .await
        .map_err(weft_file_host::Error::from)?;
    Ok(())
}

async fn fail_accepted_reply(
    host: &TroveHost,
    mounted: &MountHost,
    observed: &Observed,
    config: &Config,
    listener: &transport::Listener,
    boundary: Boundary,
) -> Result<Evidence> {
    let catalog = CatalogStore::new(&host.files().platform());
    let mut captured = observed.captured.subscribe();
    observed.armed.store(true, Ordering::SeqCst);
    apply_directory(host, config).await?;
    let captured = tokio::time::timeout(WAIT, captured.wait_for(Option::is_some))
        .await
        .map_err(|_| Error::Invalid("actual Begin callback did not arrive"))?
        .map_err(|_| Error::Invalid("callback observer closed"))?
        .clone()
        .ok_or(Error::Invalid("callback observation absent"))?;
    let operation = &captured.begin.ticket.operation_id;
    let staged = catalog
        .staging(&config.mount_id, operation)
        .await
        .map_err(weft_file_host::Error::from)?
        .ok_or(Error::Invalid("accepted callback lacks a stage"))?;
    // Earlier startup work may legitimately advance before this Begin. Bind
    // the no-advance assertion to the held operation, immediately before exit.
    let before = catalog
        .cursor(&config.mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    let CallbackDelivery::Applied {
        entry: Some(entry),
        receipt,
        ..
    } = &captured.delivery
    else {
        return Err(Error::Invalid("expected the actual SQL applied delivery"));
    };
    require(
        staged.phase == boundary.phase()
            && staged.temporary.occurrence_id.0 == entry.entry.occurrence_id
            && staged.temporary.file_id.0 == entry.entry.file_id
            && staged.temporary.native_incarnation == entry.native_incarnation
            && staged.publication.receipt.is_some() == boundary.receipt()
            && receipt.is_some() == boundary.receipt(),
        "SQL delivery and exact staging differ",
    )?;
    if let (Some(wire), Some(sql)) = (receipt, &staged.publication.receipt) {
        require(
            wire.operation_id == sql.operation_id
                && wire.occurrence_id == sql.occurrence_id.0
                && wire.file_id == sql.file_id.0
                && wire.catalog_revision == sql.catalog_revision
                && entry.native_incarnation == sql.native_incarnation,
            "terminal delivery and exact SQL receipt differ",
        )?;
    }
    let (process, session) = observed
        .process
        .get()
        .ok_or(Error::Invalid("actual Bootstrap identity absent"))?;
    // Native Bootstrap and publisher Attach own different session UUIDs. The
    // original successful Begin already checked the ticket against Attach/Gate;
    // its public session must independently match this exact Bootstrap.
    require(
        session == &captured.begin.session,
        "callback does not belong to the bootstrapped process",
    )?;
    require(
        observed.completions.load(Ordering::SeqCst) == 0
            && !observed.changed_payload.load(Ordering::SeqCst),
        "reply escaped its immutable barrier",
    )?;
    exclusive_mount(Some((&config.path, &listener.resource))).await?;
    let identity = extension_process_identity(process.pid, process.launch_nonce.clone())?;
    require(
        &identity == process,
        "extension PID was reused before fault injection",
    )?;
    eprintln!(
        "P18_CALLBACK_LOSS {}",
        serde_json::json!({
            "stage": "sql_accepted_before_reply", "phase": boundary.label(),
            "exact_identity": true, "receipt": boundary.receipt(), "complete_count": 0,
            "cursor_before": before.through, "intent_through": staged.publication.intent.cursor.through,
        })
    );
    let mut signal = tokio::process::Command::new("/bin/kill");
    // Abrupt death is the fault under test, not a cleanup deadline. SIGTERM
    // can leave the service alive until its pending native RPC times out.
    signal.args(["-KILL", &process.pid.to_string()]);
    command::run(signal, None)
        .await?
        .success("contract-extension-terminate")?;
    let failure = tokio::time::timeout(WAIT, mounted.wait_failure())
        .await
        .map_err(|_| Error::Invalid("native exit did not produce an owned failure"))?;
    // Keep the Begin response withheld until the real exit watcher has failed
    // the host. No clock or dropped observer discharges native ownership.
    let after = catalog
        .staging(&config.mount_id, operation)
        .await
        .map_err(weft_file_host::Error::from)?
        .ok_or(Error::Invalid("failed callback lost its durable stage"))?;
    let cursor = catalog
        .cursor(&config.mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    Ok(Evidence {
        captured,
        before,
        staged,
        after,
        cursor,
        failure,
        process: process.clone(),
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: signed enabled FSKit, exclusive volume and explicit process-fault authorization"]
async fn actual_extension_exit_drains_sql_accepted_callback_without_a_native_reply() {
    let _ = lost_callback_fixture().await;
}

async fn lost_callback_fixture() -> (tempfile::TempDir, Config, StagedPublication) {
    lost_reply_fixture(Boundary::Materialized).await
}

async fn lost_reply_fixture(boundary: Boundary) -> (tempfile::TempDir, Config, StagedPublication) {
    assert_eq!(
        std::env::var("TROVE_P18_EXTENSION_EXIT_CONTRACT").as_deref(),
        Ok("1")
    );
    exclusive_mount(None).await.unwrap();
    let temp = tempfile::tempdir().unwrap();
    let base = std::fs::canonicalize(temp.path()).unwrap();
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
    let observed = Observed::new(mounted.clone(), boundary);
    let listener = transport::Listener::start(observed.clone(), &config.mount_id)
        .await
        .unwrap();
    let result = async {
        directory.recheck().await?;
        filesystem::require_unmounted(&path).await?;
        filesystem::mount(&path, &listener.resource, CancellationToken::new()).await?;
        filesystem::require_owned(&path, &listener.resource).await?;
        mounted.attach_mounted(path.clone()).await?;
        fail_accepted_reply(&host, &mounted, &observed, &config, &listener, boundary).await
    }
    .await;
    observed.release.cancel();
    // Always run the ordinary owned shutdown, including when setup/observation
    // failed. Assertions cannot strand a mount or a retained native callback.
    let mut preparing = Box::pin(mounted.prepare_unmount());
    let _ = futures::poll!(&mut preparing);
    drop(preparing);
    let prepared = mounted.prepare_unmount().await;
    let unmounted = filesystem::unmount_owned(&path, &listener.resource).await;
    let closed = mounted.close().await;
    let repeated = mounted.close().await;
    let listener_closed = listener.close().await;
    let host_closed = host.close().await;
    let gone = filesystem::require_unmounted(&path).await;
    let reopened = TroveHost::open(library(&root)).await;
    let durable = if let Ok(reopened) = &reopened {
        let catalog = CatalogStore::new(&reopened.files().platform());
        let state = if let Ok(evidence) = &result {
            catalog
                .staging(
                    &config.mount_id,
                    &evidence.captured.begin.ticket.operation_id,
                )
                .await
        } else {
            Ok(None)
        };
        let close = reopened.close().await;
        Some((state, close))
    } else {
        None
    };

    // Assertions follow every accepted close and the independent reopen close.
    let evidence = result.unwrap();
    assert!(reply_lost(&evidence.failure), "{:?}", evidence.failure);
    assert!(prepared.as_ref().is_err_and(reply_lost), "{prepared:?}");
    assert!(closed.as_ref().is_err_and(reply_lost), "{closed:?}");
    assert!(repeated.as_ref().is_err_and(reply_lost), "{repeated:?}");
    assert!(
        closed
            .as_ref()
            .is_err_and(|value| retains_first(&evidence.failure, value))
    );
    assert!(
        repeated
            .as_ref()
            .is_err_and(|value| retains_first(&evidence.failure, value))
    );
    assert!(
        host_closed.is_err(),
        "the FileHost failure must remain visible to its owner"
    );
    unmounted.unwrap();
    listener_closed.unwrap();
    gone.unwrap();
    assert!(
        extension_process_identity(evidence.process.pid, evidence.process.launch_nonce.clone())
            .is_err()
    );
    assert_eq!(observed.completions.load(Ordering::SeqCst), 0);
    assert!(!observed.changed_payload.load(Ordering::SeqCst));
    assert_eq!(evidence.staged, evidence.after);
    assert_eq!(evidence.cursor, evidence.before);
    assert!(evidence.cursor.through < evidence.staged.publication.intent.cursor.through);
    let (durable, reopened_closed) = durable.unwrap();
    assert_eq!(durable.unwrap(), Some(evidence.after.clone()));
    reopened_closed.unwrap();
    assert_ne!(
        nix::sys::statfs::statfs(&path)
            .unwrap()
            .filesystem_type_name(),
        "weftfs"
    );
    eprintln!(
        "P18_CALLBACK_LOSS {}",
        serde_json::json!({
            "stage": "closed_and_reopened", "reply_lost": true, "complete_count": 0,
            "stage_retained": true, "receipt": boundary.receipt(), "cursor_advanced": false,
            "owned_drain": true, "mount_absent": true, "reopen_close": true,
        })
    );
    (temp, config, evidence.after)
}
