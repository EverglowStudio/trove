//! B consumed Complete successfully; its authenticated response is still withheld.
use super::*;
use service::CapturedComplete;
use std::os::unix::fs::MetadataExt;
use weft_mount_bridge::{ActualCallback, NativeReplyOutcome};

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
    let gate = observed.response_gate.as_ref().unwrap();
    let mut consumed = gate.consumed.subscribe();
    observed.armed.store(true, Ordering::SeqCst);
    apply_directory(host, config).await?;
    let (complete, result) = tokio::time::timeout(WAIT, consumed.wait_for(Option::is_some))
        .await
        .map_err(|_| Error::Invalid("B did not finish the original Complete"))?
        .map_err(|_| Error::Invalid("Complete response observer closed"))?
        .clone()
        .ok_or(Error::Invalid("consumed Complete observation absent"))?;
    // Preserve a real B error; only an actual Ok result can enter the fault window.
    result.map_err(weft_file_host::Error::Native)?;
    let captured = &complete.callback;
    let files = host.files();
    let catalog = CatalogStore::new(&files.platform());
    let stage = catalog
        .staging(&config.mount_id, &captured.begin.ticket.operation_id)
        .await
        .map_err(weft_file_host::Error::from)?
        .ok_or(Error::Invalid("positive Complete lost its original stage"))?;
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
            && gate.forwarded.load(Ordering::SeqCst) == 1
            && !gate.response_released.load(Ordering::SeqCst)
            && !gate.release.is_cancelled()
            && !observed.changed_payload.load(Ordering::SeqCst),
        "successful Complete escaped the pre-response boundary",
    )?;
    // Complete Ok proves the mount publisher callback Task returned. The durable cursor is
    // separate evidence that the publisher also joined the syscall/reply gate
    // and finished this graph pass while its TCP response remains withheld.
    let cursor = tokio::time::timeout(WAIT, async {
        loop {
            let cursor = catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?;
            require(
                catalog
                    .staging(&config.mount_id, &captured.begin.ticket.operation_id)
                    .await
                    .map_err(weft_file_host::Error::from)?
                    .as_ref()
                    == Some(&stage),
                "consumed Complete changed the original Applied stage",
            )?;
            if cursor.epoch == stage.publication.intent.cursor.epoch
                && cursor.through >= stage.publication.intent.cursor.through
            {
                require(
                    catalog
                        .pending(&config.mount_id, "", 1)
                        .await
                        .map_err(weft_file_host::Error::from)?
                        .is_empty(),
                    "consumed Complete left pending publication work",
                )?;
                return Ok(cursor);
            }
            tokio::select! {
                failure = files.wait_failure() => return Err(Error::from(failure)),
                _ = tokio::time::sleep(Duration::from_millis(10)) => {},
            }
        }
    })
    .await
    .map_err(|_| Error::Invalid("cursor did not reach the intent before response release"))??;
    exclusive_mount(Some((&config.path, &listener.resource))).await?;
    require(
        extension_process_identity(process.pid, process.launch_nonce.clone())? == *process,
        "positive reply extension PID was reused before the fault",
    )?;
    require(
        !gate.response_released.load(Ordering::SeqCst) && !gate.release.is_cancelled(),
        "success response was released before the process fault",
    )?;
    eprintln!(
        "P18_COMPLETE_ACK_LOSS {}",
        serde_json::json!({
            "stage": "complete_consumed_success_response_held", "exact_begin_and_receipt": true,
            "native_replied": true, "complete_consumed_ok": true, "forwarded": 1,
            "transport": "authenticated_loopback_tcp", "response_released": false,
            "cursor_reached": true, "pending_empty": true,
        })
    );
    let mut signal = tokio::process::Command::new("/bin/kill");
    // An explicitly authorized process fault, never a timeout cleanup fallback.
    signal.args(["-KILL", &process.pid.to_string()]);
    command::run(signal, None)
        .await?
        .success("contract-consumed-complete-extension-terminate")?;
    let failure = tokio::time::timeout(WAIT, mounted.wait_failure())
        .await
        .map_err(|_| Error::Invalid("positive reply process exit was not observed"))?;
    // This slot already contains Replied, which process_exited leaves intact.
    // The still-attached, non-detaching session independently fails at exit.
    require(
        gate.forwarded.load(Ordering::SeqCst) == 1
            && !gate.response_released.load(Ordering::SeqCst)
            && !gate.release.is_cancelled(),
        "success response escaped before the process-exit failure",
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
        "response loss or native exit changed durable publication state",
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
                require(
                    cursor == evidence.cursor,
                    "remount changed the already reached cursor",
                )?;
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

fn same_mount_close(a: &weft_file_host::Error, b: &weft_file_host::Error) -> bool {
    use weft_file_host::Error as E;
    match (a, b) {
        (
            E::Publisher(weft_mount_publisher::Error::ReplyLost),
            E::Publisher(weft_mount_publisher::Error::ReplyLost),
        ) => true,
        (
            E::Cleanup {
                cause: a,
                cleanup: b,
            },
            E::Cleanup {
                cause: c,
                cleanup: d,
            },
        ) => Arc::ptr_eq(a, c) && Arc::ptr_eq(b, d),
        _ => false,
    }
}

fn same_owner_close(a: &Error, b: &Error) -> bool {
    match (a, b) {
        (Error::Files(a), Error::Files(b)) => same_mount_close(a, b),
        (
            Error::Cleanup {
                cause: a,
                cleanup: b,
            },
            Error::Cleanup {
                cause: c,
                cleanup: d,
            },
        ) => Arc::ptr_eq(a, c) && Arc::ptr_eq(b, d),
        _ => false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: consumed Complete with held success response, exclusive extension SIGKILL and remount"]
async fn consumed_complete_before_success_response_survives_extension_exit_and_remount() {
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
    let observed = Observed::complete_ack_loss(mounted.clone());
    let gate = observed.response_gate.as_ref().unwrap();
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
    // Release the original result even on observation/setup error. Join its
    // owner independently of the dead HTTP observer; never submit another Complete.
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
        "P18_COMPLETE_ACK_LOSS {}",
        serde_json::json!({
            "stage": "owned_drained", "ordinary_unmount": unmounted.is_ok(),
            "listener_close": listener_closed.is_ok(), "mount_absent": gone.is_ok(),
            "complete_forwarded": gate.forwarded.load(Ordering::SeqCst),
            "complete_result_ok": completed.as_ref().is_some_and(|result| result.is_ok()),
            "response_released": gate.response_released.load(Ordering::SeqCst),
            "publisher_drain_ok": prepared.is_ok(),
        })
    );
    // Every owned drain precedes assertions, including the negative paths.
    let evidence = result.unwrap();
    // ProcessWatch fails a session which never began detach even if every slot
    // already replied. Publisher work itself completed successfully before exit.
    assert!(
        matches!(
            evidence.failure,
            weft_file_host::Error::Publisher(weft_mount_publisher::Error::ReplyLost)
        ),
        "{:?}",
        evidence.failure
    );
    prepared.unwrap();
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
    // Repeated close must preserve both retained branches if cleanup also
    // failed, not merely keep a ReplyLost somewhere in a rebuilt error chain.
    assert!(same_mount_close(
        closed.as_ref().unwrap_err(),
        repeated.as_ref().unwrap_err()
    ));
    assert!(same_owner_close(
        host_closed.as_ref().unwrap_err(),
        host_repeated.as_ref().unwrap_err()
    ));
    // B already returned this actual Ok. Releasing its held result after exit
    // cannot turn it into Conflict or prove that the dead extension received it.
    assert_eq!(completed, Some(Ok(())));
    assert_eq!(completed, drained);
    assert_eq!(
        gate.consumed.borrow().as_ref(),
        Some(&(evidence.complete.clone(), Ok(())))
    );
    assert_eq!(gate.forwarded.load(Ordering::SeqCst), 1);
    assert!(gate.response_released.load(Ordering::SeqCst));
    assert_eq!(observed.completions.load(Ordering::SeqCst), 1);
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
        "P18_COMPLETE_ACK_LOSS {}",
        serde_json::json!({
            "stage": "closed_reopened_remounted", "native_replied": true,
            "complete_consumed_ok": true, "response_withheld_until_process_exit": true,
            "publisher_drain_ok": true, "exit_first": "Publisher::ReplyLost",
            "typed_first_retained": true, "same_intent_and_full_receipt": true,
            "superseded": false, "cursor_reached": true, "actual_directory_identity": true,
            "temporary_absent": true, "pending_empty": true, "normal_double_close": true,
            "durable_after_reopen": true, "mount_absent": true,
        })
    );
}
