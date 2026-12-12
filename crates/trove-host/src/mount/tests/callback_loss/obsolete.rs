//! Content-only desired invalidation after an actual first Rename enters B.
//! Reserved rejection has nothing to reverse physically; its real successor
//! must settle on this same mount. No DTO, Complete or syscall is synthesized.
use super::*;
use std::os::unix::fs::MetadataExt;
use weft_core::items::ItemFile;
use weft_mount_bridge::{
    ActualCallback, BeginCallbackRequest, CallbackDirection, FailureCode, MountError,
    NativeReplyOutcome,
};
use weft_mount_catalog::{
    DesiredEntry, Entry, EntryKind, OccurrenceId, PublicationChange, PublicationSettlement,
    TemporarySlot, temporary_operation,
};

mod input;
mod recovery;
mod terminal;

const OLD_NAME: &str = "obsolete-before.bin";
const NEW_NAME: &str = "obsolete-after.bin";
const OLD_BYTES: &[u8] = &[b'o'; 78];
const NEW_BYTES: &[u8] = &[b'n'; 90];

async fn observation<T: Clone>(
    sender: &tokio::sync::watch::Sender<Option<T>>,
    message: &'static str,
) -> Result<T> {
    let mut receiver = sender.subscribe();
    let value = tokio::time::timeout(WAIT, receiver.wait_for(Option::is_some))
        .await
        .map_err(|_| Error::Invalid(message))?
        .map_err(|_| Error::Invalid("obsolete callback observer closed"))?
        .clone();
    value.ok_or(Error::Invalid("obsolete callback observation absent"))
}

async fn stage(
    catalog: &CatalogStore,
    config: &Config,
    operation: &str,
) -> Result<StagedPublication> {
    catalog
        .staging(&config.mount_id, operation)
        .await
        .map_err(weft_file_host::Error::from)?
        .ok_or(Error::Invalid("obsolete publication stage absent"))
}

fn first_rename(
    begin: &BeginCallbackRequest,
    staged: &StagedPublication,
    old: &Entry,
    input: &input::Input,
) -> Result<DesiredEntry> {
    let PublicationChange::Put {
        expected: Some(expected),
        desired,
        replace: None,
    } = &staged.publication.intent.change
    else {
        return Err(Error::Invalid(
            "obsolete Begin is not an ordinary existing-file Put",
        ));
    };
    require(
        staged.phase == PublicationStagePhase::Reserved
            && staged.publication.receipt.is_none()
            && staged.publication.superseded.is_none()
            && staged.publication.abandonment.is_none()
            && staged.old_temporary.is_none()
            && staged.destination.is_none()
            && staged.source.as_ref() == Some(old)
            && *expected == old.stamp()
            && desired.kind == EntryKind::File
            && desired.parent == old.parent
            && desired.name == NEW_NAME
            && desired.entry_id == input.edge
            && desired.canonical_item_id == input.item
            && desired.file.as_ref() == Some(&input.old_file)
            && desired.link_target.is_none()
            && staged.temporary.kind == EntryKind::File
            && staged.temporary.occurrence_id == old.occurrence_id
            && staged.temporary.file_id == old.file_id
            && staged.temporary.native_incarnation == old.native_incarnation
            && staged.temporary.file == old.file
            && temporary_operation(&staged.temporary.name)
                == Some((begin.ticket.operation_id.clone(), TemporarySlot::Single))
            && begin.ticket.operation_id == staged.publication.intent.operation_id
            && begin.ticket.direction == CallbackDirection::Forward,
        "obsolete hold is not the original Reserved Single File Put",
    )?;
    let ActualCallback::Rename {
        file_id,
        native_incarnation,
        source_parent,
        source_name,
        destination_parent,
        destination_name,
        over_file_id,
        over_native_incarnation,
    } = &begin.actual
    else {
        return Err(Error::Invalid("obsolete Begin was not a real Rename"));
    };
    require(
        *file_id == old.file_id.0
            && *native_incarnation == old.native_incarnation
            && *source_parent == old.parent.0
            && source_name == &old.name
            && *destination_parent == staged.temporary.parent.0
            && destination_name == &staged.temporary.name
            && over_file_id.is_none()
            && over_native_incarnation.is_none(),
        "obsolete first Rename operands differ from its immutable stage",
    )?;
    Ok(desired.clone())
}

async fn invalidate(
    host: &TroveHost,
    mounted: &MountHost,
    observed: &Observed,
    config: &Config,
    input: &input::Input,
) -> Result<recovery::Recovered> {
    let catalog = CatalogStore::new(&host.files().platform());
    let old = input::await_seed(mounted, &catalog, config, input).await?;
    let gate = observed.sql_gate.as_ref().expect("obsolete Begin gate");
    observed.armed.store(true, Ordering::SeqCst);
    // A name-only Item graph mutation first creates the ordinary Single File Put.
    input::apply(
        host,
        config,
        ItemMutation::SetEdgeName {
            edge_id: input.edge.clone(),
            name: NEW_NAME.into(),
        },
    )
    .await?;
    let renamed = input::head(host, config).await?;
    let begin = observation(
        &gate.begin,
        "first native Rename never entered the Begin hold",
    )
    .await?;
    let original = stage(&catalog, config, &begin.ticket.operation_id).await?;
    let desired = first_rename(&begin, &original, &old, input)?;
    let before = catalog
        .cursor(&config.mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    let (process, session) = observed
        .process
        .get()
        .ok_or(Error::Invalid("obsolete Bootstrap absent"))?;
    require(
        begin.session == *session
            && extension_process_identity(process.pid, process.launch_nonce.clone())? == *process
            && !gate.release.is_cancelled()
            && observed.captured.borrow().is_none()
            && observed.completions.load(Ordering::SeqCst) == 0
            && before.epoch == renamed.epoch
            && before.through < renamed.through,
        "obsolete Begin was forwarded, completed or acknowledged before invalidation",
    )?;

    // Only content changes after admission; never edit a catalog intent or row.
    input::apply(
        host,
        config,
        ItemMutation::SetFile {
            item: ItemRef::Id(input.item.clone()),
            file: input.new_file.clone(),
        },
    )
    .await?;
    host.files()
        .owner()
        .item_mark_local_ready(config.options().catalog.space, input.item.clone())
        .await?;
    let target = input::head(host, config).await?;
    let current = catalog
        .desired(&config.mount_id, desired.parent, &input.edge)
        .await
        .map_err(weft_file_host::Error::from)?
        .ok_or(Error::Invalid("obsolete desired edge disappeared"))?;
    let mut content_only = desired.clone();
    content_only.file = Some(input.new_file.clone());
    require(
        current == content_only
            && current.file != desired.file
            && target.epoch == renamed.epoch
            && target.through > renamed.through
            && stage(&catalog, config, &begin.ticket.operation_id).await? == original
            && catalog
                .get(&config.mount_id, old.occurrence_id)
                .await
                .map_err(weft_file_host::Error::from)?
                == old,
        "SetFile changed more than desired content or rewrote the original stage",
    )?;
    eprintln!(
        "P18_CALLBACK_OBSOLETE {}",
        serde_json::json!({
            "stage": "before_original_begin_forward", "phase": "reserved", "slot": "single",
            "exact_operand_and_intent": true, "desired_content_only": true,
            "native_incarnation_unchanged": true, "cursor_before": before.through,
            "rename_through": renamed.through, "content_through": target.through,
        })
    );
    gate.release.cancel();
    let captured = observation(
        &observed.captured,
        "original Begin did not return its Failed DTO",
    )
    .await?;
    eprintln!(
        "P18_CALLBACK_OBSOLETE {}",
        serde_json::json!({
            "stage": "actual_begin_delivery",
            "original_begin_unchanged": captured.begin == begin,
            "failed_error": match &captured.delivery {
                CallbackDelivery::Failed { error } => Some(format!("{error:?}")),
                CallbackDelivery::Applied { .. } => None,
            },
        })
    );
    require(
        captured.begin == begin,
        "obsolete delivery changed the original Begin",
    )?;
    let CallbackDelivery::Failed {
        error: MountError::Failure { code, message, .. },
    } = &captured.delivery
    else {
        return Err(Error::Invalid(
            "obsolete Begin did not actually return a Failed DTO",
        ));
    };
    // Wire messages are redacted and cannot prove a typed obsolete reason.
    // Keep the content-only desired preimage and unchanged stage/cursor here;
    // the original real Replied + Complete Ok below must still distinguish
    // top-level ObsoleteRejected from generic Conflict/Database/cleanup errors.
    require(
        *code == FailureCode::Conflict,
        "obsolete Failed DTO did not retain the Conflict code",
    )?;
    require(
        stage(&catalog, config, &begin.ticket.operation_id).await? == original,
        "obsolete rollback changed the complete original Reserved stage",
    )?;
    require(
        catalog
            .cursor(&config.mount_id)
            .await
            .map_err(weft_file_host::Error::from)?
            == before,
        "obsolete rollback advanced the cursor before the negative reply",
    )?;
    require(
        observed.completions.load(Ordering::SeqCst) == 0,
        "obsolete Complete escaped while the Failed DTO was held",
    )?;
    // Later successor Rename callbacks must run normally. Retries already held
    // by the original gate still carry exactly the immutable captured payload.
    observed.armed.store(false, Ordering::SeqCst);
    observed.release.cancel();
    let (complete, ok) =
        observation(&observed.completed, "negative native reply never completed").await?;
    eprintln!(
        "P18_CALLBACK_OBSOLETE {}",
        serde_json::json!({
            "stage": "actual_complete_result", "original_begin_unchanged": complete.begin == begin,
            "native_outcome": format!("{:?}", complete.outcome), "complete_ok": ok,
        })
    );
    require(
        complete.begin == begin && complete.outcome == NativeReplyOutcome::Replied && ok,
        "original negative reply did not actually finish Replied with Complete Ok",
    )?;
    require(
        !observed.changed_payload.load(Ordering::SeqCst),
        "obsolete callback payload changed during native reply",
    )?;
    eprintln!(
        "P18_CALLBACK_OBSOLETE {}",
        serde_json::json!({
            "stage": "real_negative_complete", "failure_code": format!("{code:?}"),
            "failure_message": message, "native_replied": true, "complete_ok": ok,
            "original_begin_unchanged": true, "rollback_prephase_retained": true,
            "syscall_errno_directly_observed": false,
        })
    );
    let recovered =
        recovery::same_mount(mounted, &catalog, config, input, &original, &old, &target).await?;
    require(
        extension_process_identity(process.pid, process.launch_nonce.clone())? == *process
            && input::head(host, config).await? == target,
        "obsolete recovery changed the original native process or echoed a graph mutation",
    )?;
    Ok(recovered)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: signed enabled FSKit and exclusive volume; no process fault"]
async fn desired_content_obsolete_negative_reply_completes_and_recovers_on_same_mount() {
    assert_eq!(
        std::env::var("TROVE_P18_OBSOLETE_CONTRACT").as_deref(),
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
    let setup = async {
        let input = input::seed(&host, &config, &base).await?;
        let directory =
            filesystem::Directory::prepare(path.clone(), host.files().root().into()).await?;
        let mounted = host.files().initialize_mount(config.options()).await?;
        let observed = Observed::obsolete(mounted.clone());
        let listener = transport::Listener::start(observed.clone(), &config.mount_id).await?;
        Ok::<_, Error>((input, directory, mounted, observed, listener))
    }
    .await;
    let (input, directory, mounted, observed, listener) = match setup {
        Ok(setup) => setup,
        Err(error) => {
            let close = host.close().await;
            let repeated = host.close().await;
            panic!("obsolete setup failed: {error:?}; close: {close:?}; repeated: {repeated:?}");
        }
    };
    let result = async {
        directory.recheck().await?;
        filesystem::require_unmounted(&path).await?;
        filesystem::mount(&path, &listener.resource, CancellationToken::new()).await?;
        filesystem::require_owned(&path, &listener.resource).await?;
        mounted.attach_mounted(path.clone()).await?;
        exclusive_mount(Some((&path, &listener.resource))).await?;
        let recovered = invalidate(&host, &mounted, &observed, &config, &input).await?;
        filesystem::require_owned(&path, &listener.resource).await?;
        exclusive_mount(Some((&path, &listener.resource))).await?;
        Ok::<_, Error>(recovered)
    }
    .await;
    observed.armed.store(false, Ordering::SeqCst);
    observed.sql_gate.as_ref().unwrap().release.cancel();
    observed.release.cancel();
    // Assertions never strand the original Begin, a syscall, or native retains.
    // Release both holds and join every owner even if an observation failed.
    let prepared = mounted.prepare_unmount().await;
    let unmounted = filesystem::unmount_owned(&path, &listener.resource).await;
    let closed = mounted.close().await;
    let repeated = mounted.close().await;
    let listener_closed = listener.close().await;
    let host_closed = host.close().await;
    let host_repeated = host.close().await;
    let gone = filesystem::require_unmounted(&path).await;
    let reopened = TroveHost::open(library(&root)).await;
    let durable = if let Ok(reopened) = &reopened {
        let checked = match &result {
            Ok(evidence) => recovery::strict(reopened, &config, evidence).await,
            Err(_) => Err(Error::Invalid(
                "obsolete recovery failed before strict comparison",
            )),
        };
        let close = reopened.close().await;
        let repeated = reopened.close().await;
        Some((checked, close, repeated))
    } else {
        None
    };
    eprintln!(
        "P18_CALLBACK_OBSOLETE {}",
        serde_json::json!({
            "stage": "owned_closed", "scenario_ok": result.is_ok(),
            "prepared_ok": prepared.is_ok(), "ordinary_unmount": unmounted.is_ok(),
            "mount_close": closed.is_ok(), "mount_repeated_close": repeated.is_ok(),
            "listener_close": listener_closed.is_ok(), "host_close": host_closed.is_ok(),
            "host_repeated_close": host_repeated.is_ok(), "mount_absent": gone.is_ok(),
            "strict_reopen": reopened.is_ok(),
            "strict_state": durable.as_ref().is_some_and(|(check, _, _)| check.is_ok()),
            "strict_double_close": durable.as_ref().is_some_and(|(_, a, b)| a.is_ok() && b.is_ok()),
        })
    );
    result.unwrap();
    prepared.unwrap();
    unmounted.unwrap();
    closed.unwrap();
    repeated.unwrap();
    listener_closed.unwrap();
    host_closed.unwrap();
    host_repeated.unwrap();
    gone.unwrap();
    reopened.unwrap();
    let (checked, closed, repeated) = durable.unwrap();
    checked.unwrap();
    closed.unwrap();
    repeated.unwrap();
    assert!(observed.completions.load(Ordering::SeqCst) >= 1);
    assert!(!observed.changed_payload.load(Ordering::SeqCst));
    exclusive_mount(None).await.unwrap();
}
