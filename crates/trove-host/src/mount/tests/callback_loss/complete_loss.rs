//! Positive native reply returned; its real Complete is held before B consumes it.
use super::*;
use service::CapturedComplete;
use std::os::unix::fs::MetadataExt;
use weft_mount_bridge::{ActualCallback, FailureCode, MountError, NativeReplyOutcome};

struct Evidence {
    complete: Arc<CapturedComplete>,
    stage: StagedPublication,
    cursor: CatalogCursor,
    process: ExtensionProcess,
    failure: weft_file_host::Error,
}

async fn inject(
    host: &TroveHost,
    mounted: &MountHost,
    observed: &Observed,
    config: &Config,
    listener: &transport::Listener,
) -> Result<Evidence> {
    let gate = observed.completion_gate.as_ref().unwrap();
    let mut arrived = gate.arrived.subscribe();
    observed.armed.store(true, Ordering::SeqCst);
    apply_directory(host, config).await?;
    let complete = tokio::time::timeout(WAIT, arrived.wait_for(Option::is_some))
        .await
        .map_err(|_| Error::Invalid("positive native Complete did not arrive"))?
        .map_err(|_| Error::Invalid("Complete observer closed"))?
        .clone()
        .ok_or(Error::Invalid("Complete observation absent"))?;
    let captured = &complete.callback;
    let catalog = CatalogStore::new(&host.files().platform());
    let stage = catalog
        .staging(&config.mount_id, &captured.begin.ticket.operation_id)
        .await
        .map_err(weft_file_host::Error::from)?
        .ok_or(Error::Invalid("positive Complete lost its original stage"))?;
    let cursor = catalog
        .cursor(&config.mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    let CallbackDelivery::Applied {
        entry: Some(entry),
        receipt: Some(wire),
        mutation,
    } = &captured.delivery
    else {
        return Err(Error::Invalid(
            "positive Complete lacks the original Applied DTO",
        ));
    };
    let sql = stage.publication.receipt.as_ref().ok_or(Error::Invalid(
        "positive Complete lacks its full SQL receipt",
    ))?;
    let ActualCallback::Rename {
        file_id,
        native_incarnation,
        source_parent,
        source_name,
        destination_parent,
        destination_name,
        over_file_id,
        over_native_incarnation,
    } = &captured.begin.actual
    else {
        return Err(Error::Invalid("expected the actual terminal Rename"));
    };
    require(
        complete.request.begin == captured.begin
            && complete.request.outcome == NativeReplyOutcome::Replied
            && stage.phase == PublicationStagePhase::Applied
            && stage.publication.intent.operation_id == captured.begin.ticket.operation_id
            && stage.publication.intent.mount_id == config.mount_id
            && stage.publication.abandonment.is_none()
            && stage.publication.superseded.is_none()
            && stage.temporary.occurrence_id.0 == entry.entry.occurrence_id
            && stage.temporary.file_id.0 == *file_id
            && stage.temporary.native_incarnation == *native_incarnation
            && stage.temporary.parent.0 == *source_parent
            && stage.temporary.name == *source_name
            && *destination_parent == weft_mount_catalog::OccurrenceId::ROOT.0
            && destination_name == "callback-loss"
            && over_file_id.is_none()
            && over_native_incarnation.is_none()
            && wire.operation_id == sql.operation_id
            && wire.operation_id == captured.begin.ticket.operation_id
            && wire.occurrence_id == sql.occurrence_id.0
            && wire.occurrence_id == entry.entry.occurrence_id
            && wire.file_id == sql.file_id.0
            && wire.file_id == entry.entry.file_id
            && wire.file_id == *file_id
            && wire.catalog_revision == sql.catalog_revision
            && entry.native_incarnation == sql.native_incarnation
            && sql.native_incarnation == *native_incarnation
            && mutation.item == **entry,
        "Complete, immutable Begin, native operands and full SQL receipt differ",
    )?;
    let (process, session) = observed.process.get().ok_or(Error::Invalid(
        "positive Complete has no Bootstrap identity",
    ))?;
    require(
        *session == complete.request.begin.session
            && session.mount_id == config.mount_id
            && cursor.epoch == stage.publication.intent.cursor.epoch
            && cursor.through < stage.publication.intent.cursor.through
            && gate.forwarded.load(Ordering::SeqCst) == 0
            && gate.finished.borrow().is_none()
            && !observed.changed_payload.load(Ordering::SeqCst),
        "Complete escaped the exact pre-consumption boundary",
    )?;
    exclusive_mount(Some((&config.path, &listener.resource))).await?;
    require(
        extension_process_identity(process.pid, process.launch_nonce.clone())? == *process,
        "positive reply extension PID was reused before the fault",
    )?;
    eprintln!(
        "P18_COMPLETE_LOSS {}",
        serde_json::json!({
            "stage": "positive_replied_complete_held", "exact_begin_and_receipt": true,
            "native_replied": true, "complete_received": true, "forwarded": 0,
            "transport": "authenticated_loopback_tcp", "cursor_advanced": false,
        })
    );
    let mut signal = tokio::process::Command::new("/bin/kill");
    // An explicitly authorized process fault, never a timeout cleanup fallback.
    signal.args(["-KILL", &process.pid.to_string()]);
    command::run(signal, None)
        .await?
        .success("contract-positive-reply-extension-terminate")?;
    let failure = tokio::time::timeout(WAIT, mounted.wait_failure())
        .await
        .map_err(|_| Error::Invalid("positive reply process exit was not observed"))?;
    // The real exit watcher first marks pending slots Failed/ReplyLost. Releasing
    // Replied before that event would test a different, racy success window.
    require(
        gate.forwarded.load(Ordering::SeqCst) == 0 && gate.finished.borrow().is_none(),
        "Complete escaped before the process-exit failure",
    )?;
    require(
        catalog
            .staging(&config.mount_id, &captured.begin.ticket.operation_id)
            .await
            .map_err(weft_file_host::Error::from)?
            .as_ref()
            == Some(&stage)
            && catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?
                == cursor,
        "held Complete or native exit changed durable publication state",
    )?;
    Ok(Evidence {
        complete,
        stage,
        cursor,
        process: process.clone(),
        failure,
    })
}

async fn remount(host: &TroveHost, config: &Config, evidence: &Evidence) -> Result<CatalogCursor> {
    let files = host.files();
    let catalog = CatalogStore::new(&files.platform());
    let before = &evidence.stage;
    let operation = &before.publication.intent.operation_id;
    require(
        catalog
            .staging(&config.mount_id, operation)
            .await
            .map_err(weft_file_host::Error::from)?
            .as_ref()
            == Some(before)
            && catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?
                == evidence.cursor,
        "strict reopen changed the original intent, receipt or cursor",
    )?;
    host.open_mount(config.clone()).await?;
    let cursor = tokio::time::timeout(WAIT, async {
        loop {
            require(
                catalog
                    .staging(&config.mount_id, operation)
                    .await
                    .map_err(weft_file_host::Error::from)?
                    .as_ref()
                    == Some(before),
                "positive reply recovery superseded or changed the full Applied stage",
            )?;
            let cursor = catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?;
            if cursor.epoch == before.publication.intent.cursor.epoch
                && cursor.through >= before.publication.intent.cursor.through
            {
                return Ok(cursor);
            }
            tokio::select! {
                failure = files.wait_failure() => return Err(Error::from(failure)),
                _ = tokio::time::sleep(Duration::from_millis(10)) => {},
            }
        }
    })
    .await
    .map_err(|_| Error::Invalid("positive reply recovery cursor did not reach the intent"))??;
    let receipt = before.publication.receipt.as_ref().unwrap();
    let entry = catalog
        .get(&config.mount_id, receipt.occurrence_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    require(
        entry.file_id == receipt.file_id
            && entry.native_incarnation == receipt.native_incarnation
            && entry.parent == weft_mount_catalog::OccurrenceId::ROOT
            && entry.canonical_item_id == before.temporary.canonical_item_id
            && entry.name == "callback-loss"
            && entry.present
            && catalog
                .pending(&config.mount_id, "", 1)
                .await
                .map_err(weft_file_host::Error::from)?
                .is_empty(),
        "positive reply recovery lost identity or retained pending work",
    )?;
    let path = config.path.clone();
    let temporary = before.temporary.name.clone();
    let inode = receipt.file_id.0;
    // Always join actual namespace I/O before closing its mount owner.
    tokio::task::spawn_blocking(move || {
        let metadata = std::fs::symlink_metadata(path.join("callback-loss"))?;
        require(
            metadata.is_dir() && metadata.ino() == inode,
            "remount directory identity differs",
        )?;
        let names = std::fs::read_dir(&path)?
            .map(|row| row.map(|row| row.file_name()))
            .collect::<std::io::Result<Vec<_>>>()?;
        require(
            !names.iter().any(|name| name == temporary.as_str()),
            "positive reply temporary name leaked",
        )
    })
    .await??;
    Ok(cursor)
}

fn owner_retains(first: &weft_file_host::Error, error: &Error) -> bool {
    match error {
        Error::Files(error) => retains_first(first, error),
        Error::Cleanup { cause, .. } => owner_retains(first, cause),
        _ => false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: positive native reply, held real Complete, exclusive extension SIGKILL and remount"]
async fn positive_native_reply_before_complete_survives_extension_exit_and_remount() {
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
    let observed = Observed::complete_loss(mounted.clone());
    let gate = observed.completion_gate.as_ref().unwrap();
    let listener = transport::Listener::start(observed.clone(), &config.mount_id)
        .await
        .unwrap();
    let result = async {
        directory.recheck().await?;
        filesystem::require_unmounted(&path).await?;
        filesystem::mount(&path, &listener.resource, CancellationToken::new()).await?;
        filesystem::require_owned(&path, &listener.resource).await?;
        mounted.attach_mounted(path.clone()).await?;
        inject(&host, &mounted, &observed, &config, &listener).await
    }
    .await;
    gate.release.cancel();
    // Release even on observation/setup error; await the accepted real request
    // independently of its now-dead HTTP observer, then the ordinary owner chain.
    let completed = gate.drain().await;
    let prepared = mounted.prepare_unmount().await;
    let unmounted = filesystem::unmount_owned(&path, &listener.resource).await;
    let closed = mounted.close().await;
    let repeated = mounted.close().await;
    let listener_closed = listener.close().await;
    let drained = gate.drain().await;
    let host_closed = host.close().await;
    let host_repeated = host.close().await;
    let gone = filesystem::require_unmounted(&path).await;
    eprintln!(
        "P18_COMPLETE_LOSS {}",
        serde_json::json!({
            "stage": "owned_drained", "ordinary_unmount": unmounted.is_ok(),
            "listener_close": listener_closed.is_ok(), "mount_absent": gone.is_ok(),
            "complete_forwarded": gate.forwarded.load(Ordering::SeqCst),
            "complete_code": completed.as_ref().and_then(|result| result.as_ref().err()).map(|error| {
                let MountError::Failure { code, .. } = error;
                format!("{code:?}")
            }),
        })
    );
    // Every owned drain precedes assertions, including the negative paths.
    let evidence = result.unwrap();
    assert!(reply_lost(&evidence.failure), "{:?}", evidence.failure);
    assert!(prepared.as_ref().is_err_and(reply_lost), "{prepared:?}");
    for value in [&closed, &repeated] {
        assert!(
            value
                .as_ref()
                .is_err_and(|value| retains_first(&evidence.failure, value)),
            "{value:?}"
        );
    }
    for value in [&host_closed, &host_repeated] {
        assert!(
            value
                .as_ref()
                .is_err_and(|value| owner_retains(&evidence.failure, value)),
            "{value:?}"
        );
    }
    // process_exited stored Failed(ReplyLost). The original Replied now conflicts
    // in Registry::signal; this is neither ReplyLost nor a successful B ACK.
    assert!(
        matches!(
            completed,
            Some(Err(MountError::Failure {
                code: FailureCode::Conflict,
                ..
            }))
        ),
        "{completed:?}"
    );
    assert_eq!(completed, drained);
    assert_eq!(gate.finished.borrow().as_ref(), completed.as_ref());
    assert_eq!(gate.forwarded.load(Ordering::SeqCst), 1);
    assert!(observed.completions.load(Ordering::SeqCst) >= 1);
    assert_eq!(gate.arrived.borrow().as_ref(), Some(&evidence.complete));
    assert_eq!(
        observed.captured.borrow().as_ref(),
        Some(&evidence.complete.callback)
    );
    assert!(!observed.changed_payload.load(Ordering::SeqCst));
    unmounted.unwrap();
    listener_closed.unwrap();
    gone.unwrap();
    assert!(
        extension_process_identity(evidence.process.pid, evidence.process.launch_nonce.clone())
            .is_err()
    );
    exclusive_mount(None).await.unwrap();

    let host = TroveHost::open(library(&root)).await.unwrap();
    let recovered = remount(&host, &config, &evidence).await;
    let closed = host.close().await;
    let repeated = host.close().await;
    let gone = filesystem::require_unmounted(&path).await;
    let reopened = TroveHost::open(library(&root)).await;
    let durable = if let Ok(reopened) = &reopened {
        let catalog = CatalogStore::new(&reopened.files().platform());
        let stage = catalog
            .staging(
                &config.mount_id,
                &evidence.stage.publication.intent.operation_id,
            )
            .await;
        let cursor = catalog.cursor(&config.mount_id).await;
        let close = reopened.close().await;
        Some((stage, cursor, close))
    } else {
        None
    };
    let recovered = recovered.unwrap();
    closed.unwrap();
    repeated.unwrap();
    gone.unwrap();
    reopened.as_ref().map(|_| ()).unwrap();
    let (stage, cursor, close) = durable.unwrap();
    assert_eq!(stage.unwrap(), Some(evidence.stage));
    assert_eq!(cursor.unwrap(), recovered);
    close.unwrap();
    exclusive_mount(None).await.unwrap();
    eprintln!(
        "P18_COMPLETE_LOSS {}",
        serde_json::json!({
            "stage": "closed_reopened_remounted", "native_replied": true,
            "late_complete_conflict": true, "complete_success_ack": false,
            "typed_first_retained": true, "same_intent_and_full_receipt": true,
            "superseded": false, "cursor_reached": true, "actual_directory_identity": true,
            "temporary_absent": true, "pending_empty": true, "normal_double_close": true,
            "durable_after_reopen": true, "mount_absent": true,
        })
    );
}
