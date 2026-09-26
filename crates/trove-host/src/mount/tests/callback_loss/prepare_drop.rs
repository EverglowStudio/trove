//! Drop preparation observers while the real native Complete remains accepted.
use super::*;
use service::CapturedComplete;
use std::os::unix::fs::MetadataExt;
use weft_mount_bridge::{ActualCallback, MountClient, NativeReplyOutcome};

struct Evidence {
    complete: Arc<CapturedComplete>,
    stage: StagedPublication,
    cursor: CatalogCursor,
    target: CatalogCursor,
}

async fn hold_and_drop(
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
        .map_err(|_| Error::Invalid("actual positive Complete did not arrive"))?
        .map_err(|_| Error::Invalid("Complete observer closed"))?
        .clone()
        .ok_or(Error::Invalid("Complete observation absent"))?;
    let catalog = CatalogStore::new(&host.files().platform());
    let stage = catalog
        .staging(
            &config.mount_id,
            &complete.request.begin.ticket.operation_id,
        )
        .await
        .map_err(weft_file_host::Error::from)?
        .ok_or(Error::Invalid("held Complete lost its stage"))?;
    let cursor = catalog
        .cursor(&config.mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    let state = host
        .files()
        .platform()
        .item_state(&config.options().catalog.space)
        .await
        .map_err(weft_mount_catalog::CatalogError::from)
        .map_err(weft_file_host::Error::from)?;
    let target = CatalogCursor {
        epoch: state.epoch,
        through: state.change_head,
    };
    let CallbackDelivery::Applied {
        entry: Some(entry),
        receipt: Some(wire),
        mutation,
    } = &complete.callback.delivery
    else {
        return Err(Error::Invalid("held Complete lacks the real positive DTO"));
    };
    let receipt = stage
        .publication
        .receipt
        .as_ref()
        .ok_or(Error::Invalid("held Complete lacks a terminal receipt"))?;
    let ActualCallback::Rename {
        file_id,
        native_incarnation,
        destination_name,
        ..
    } = &complete.request.begin.actual
    else {
        return Err(Error::Invalid("expected the actual terminal Rename"));
    };
    require(
        complete.request.begin == complete.callback.begin
            && complete.request.outcome == NativeReplyOutcome::Replied
            && stage.phase == PublicationStagePhase::Applied
            && stage.publication.intent.operation_id == complete.request.begin.ticket.operation_id
            && stage.publication.intent.mount_id == config.mount_id
            && stage.publication.abandonment.is_none()
            && stage.publication.superseded.is_none()
            && receipt.operation_id == wire.operation_id
            && receipt.operation_id == complete.request.begin.ticket.operation_id
            && receipt.occurrence_id.0 == wire.occurrence_id
            && receipt.occurrence_id.0 == entry.entry.occurrence_id
            && receipt.file_id.0 == wire.file_id
            && receipt.file_id.0 == entry.entry.file_id
            && receipt.file_id.0 == *file_id
            && receipt.native_incarnation == entry.native_incarnation
            && receipt.native_incarnation == *native_incarnation
            && receipt.catalog_revision == wire.catalog_revision
            && mutation.item == **entry
            && destination_name == "callback-loss"
            && cursor.epoch == stage.publication.intent.cursor.epoch
            && cursor.through < stage.publication.intent.cursor.through
            && target.epoch == cursor.epoch
            && target.through >= stage.publication.intent.cursor.through,
        "held native reply, immutable Begin and full receipt differ",
    )?;
    require(
        gate.forwarded.load(Ordering::SeqCst) == 0
            && gate.finished.borrow().is_none()
            && !gate.release.is_cancelled()
            && !observed.changed_payload.load(Ordering::SeqCst),
        "Complete escaped before preparation",
    )?;
    exclusive_mount(Some((&config.path, &listener.resource))).await?;
    let (_, session) = observed
        .process
        .get()
        .ok_or(Error::Invalid("accepted reply has no Bootstrap session"))?;
    require(
        *session == complete.request.begin.session,
        "held Complete differs from the actual Bootstrap session",
    )?;

    // One poll enters the production begin_prepare_unmount, which retains its
    // owned completion. Dropping this future must not drop the accepted reply.
    let mut first = Box::pin(mounted.prepare_unmount());
    let first_pending = futures::poll!(&mut first).is_pending();
    drop(first);
    require(first_pending, "preparation completed before the held reply")?;
    let client = MountClient::authenticated_loopback(
        &format!("http://{}", listener.resource.address),
        &listener.resource.token,
    )
    .map_err(weft_file_host::Error::Native)?;
    // A real authenticated control request yields to the owner while the
    // reply is still held. Statistics creates no native retain to clean up.
    let statistics = tokio::time::timeout(WAIT, client.statistics(session.clone()))
        .await
        .map_err(|_| Error::Invalid("control RPC stalled during preparation"))?
        .map_err(weft_file_host::Error::Native)?;
    require(
        statistics.block_size > 0,
        "control RPC returned invalid statistics",
    )?;
    let mut second = Box::pin(mounted.prepare_unmount());
    let second_pending = futures::poll!(&mut second).is_pending();
    drop(second);
    require(
        second_pending
            && gate.forwarded.load(Ordering::SeqCst) == 0
            && gate.finished.borrow().is_none()
            && !gate.release.is_cancelled()
            && catalog
                .staging(&config.mount_id, &stage.publication.intent.operation_id)
                .await
                .map_err(weft_file_host::Error::from)?
                .as_ref()
                == Some(&stage)
            && catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?
                == cursor,
        "observer drop discharged the held reply or changed durable state",
    )?;
    eprintln!(
        "P18_PREPARE_DROP {}",
        serde_json::json!({
            "stage": "observers_dropped_while_complete_held",
            "native_replied": true, "exact_begin_and_full_receipt": true,
            "first_pending": first_pending, "second_pending": second_pending,
            "real_control_rpc_ok": true, "forwarded": 0, "cursor_unchanged": true,
        })
    );
    Ok(Evidence {
        complete,
        stage,
        cursor,
        target,
    })
}

async fn verify_settled(
    host: &TroveHost,
    config: &Config,
    evidence: &Evidence,
) -> Result<CatalogCursor> {
    let catalog = CatalogStore::new(&host.files().platform());
    let stage = catalog
        .staging(
            &config.mount_id,
            &evidence.stage.publication.intent.operation_id,
        )
        .await
        .map_err(weft_file_host::Error::from)?;
    let cursor = catalog
        .cursor(&config.mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    require(
        stage.as_ref() == Some(&evidence.stage)
            && cursor == evidence.target
            && cursor.epoch == evidence.cursor.epoch
            && cursor.through >= evidence.stage.publication.intent.cursor.through
            && catalog
                .pending(&config.mount_id, "", 1)
                .await
                .map_err(weft_file_host::Error::from)?
                .is_empty(),
        "preparation did not preserve and settle the original receipt",
    )?;
    Ok(cursor)
}

async fn verify_prepared(
    host: &TroveHost,
    config: &Config,
    evidence: &Evidence,
) -> Result<CatalogCursor> {
    let catalog = CatalogStore::new(&host.files().platform());
    let stage = catalog
        .staging(
            &config.mount_id,
            &evidence.stage.publication.intent.operation_id,
        )
        .await
        .map_err(weft_file_host::Error::from)?;
    let cursor = catalog
        .cursor(&config.mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    let pending = catalog
        .pending(&config.mount_id, "", 1)
        .await
        .map_err(weft_file_host::Error::from)?;
    eprintln!(
        "P18_PREPARE_DROP {}",
        serde_json::json!({
            "stage": "prepared_durable_state", "full_stage_unchanged": stage.as_ref() == Some(&evidence.stage),
            "same_epoch": cursor.epoch == evidence.cursor.epoch,
            "before_through": evidence.cursor.through, "current_through": cursor.through,
        "intent_through": evidence.stage.publication.intent.cursor.through,
        "mutation_through": evidence.target.through,
            "pending_empty": pending.is_empty(),
        })
    );
    // Preparation drains accepted work but stops admission of further bounded
    // reconcile rounds. Catchup is checked after a real remount below.
    require(
        stage.as_ref() == Some(&evidence.stage)
            && cursor.epoch == evidence.cursor.epoch
            && cursor.through >= evidence.cursor.through
            && cursor.through <= evidence.target.through
            && pending.is_empty(),
        "preparation changed the original receipt or durable cursor boundary",
    )?;
    Ok(cursor)
}

async fn resume(host: &TroveHost, config: &Config, evidence: &Evidence) -> Result<CatalogCursor> {
    host.open_mount(config.clone()).await?;
    let files = host.files();
    tokio::time::timeout(WAIT, async {
        loop {
            let cursor = verify_prepared(host, config, evidence).await?;
            if cursor == evidence.target {
                return verify_settled(host, config, evidence).await;
            }
            tokio::select! {
                failure = files.wait_failure() => return Err(Error::from(failure)),
                _ = tokio::time::sleep(Duration::from_millis(10)) => {},
            }
        }
    })
    .await
    .map_err(|_| Error::Invalid("remount did not settle the preserved cursor"))?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: actual FSKit reply, dropped prepare observer, normal unmount and reopen"]
async fn pending_complete_survives_dropped_prepare_observers_and_normal_close() {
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
    let scenario = async {
        directory.recheck().await?;
        filesystem::require_unmounted(&path).await?;
        filesystem::mount(&path, &listener.resource, CancellationToken::new()).await?;
        filesystem::require_owned(&path, &listener.resource).await?;
        mounted.attach_mounted(path.clone()).await?;
        hold_and_drop(&host, &mounted, &observed, &config, &listener).await
    }
    .await;
    // Always release and join the real accepted Complete, even on setup or
    // observation failure. No timeout or signal substitutes for owned cleanup.
    gate.release.cancel();
    let completed = gate.drain().await;
    let prepared = mounted.prepare_unmount().await;
    let prepared_again = mounted.prepare_unmount().await;
    let settled = match &scenario {
        Ok(evidence) => verify_prepared(&host, &config, evidence).await,
        Err(error) => Err(error.clone()),
    };
    let namespace = if let Ok(evidence) = &scenario {
        let path = path.clone();
        let inode = evidence
            .stage
            .publication
            .receipt
            .as_ref()
            .unwrap()
            .file_id
            .0;
        let temporary = evidence.stage.temporary.name.clone();
        Some(
            tokio::task::spawn_blocking(move || -> Result<()> {
                let meta = std::fs::symlink_metadata(path.join("callback-loss"))?;
                require(
                    meta.is_dir() && meta.ino() == inode,
                    "actual directory identity differs",
                )?;
                let names = std::fs::read_dir(&path)?
                    .map(|row| row.map(|row| row.file_name()))
                    .collect::<std::io::Result<Vec<_>>>()?;
                require(
                    !names.iter().any(|name| name == temporary.as_str()),
                    "temporary entry survived preparation",
                )
            })
            .await,
        )
    } else {
        None
    };
    let unmounted = filesystem::unmount_owned(&path, &listener.resource).await;
    let closed = mounted.close().await;
    let repeated = mounted.close().await;
    let listener_closed = listener.close().await;
    let drained = gate.drain().await;
    let host_closed = host.close().await;
    let host_repeated = host.close().await;
    let gone = filesystem::require_unmounted(&path).await;
    let reopened = TroveHost::open(library(&root)).await;
    let durable = if let Ok(reopened) = &reopened {
        let state = match &scenario {
            Ok(evidence) => verify_prepared(reopened, &config, evidence).await,
            Err(error) => Err(error.clone()),
        };
        let closed = reopened.close().await;
        let repeated = reopened.close().await;
        Some((state, closed, repeated))
    } else {
        None
    };
    eprintln!(
        "P18_PREPARE_DROP {}",
        serde_json::json!({
            "stage": "owned_closed", "scenario_ok": scenario.is_ok(),
            "complete_ok": completed.as_ref().is_some_and(|result| result.is_ok()),
            "prepared_ok": prepared.is_ok(), "prepared_again_ok": prepared_again.is_ok(),
            "ordinary_unmount": unmounted.is_ok(), "mount_close": closed.is_ok(),
            "mount_repeated_close": repeated.is_ok(), "listener_close": listener_closed.is_ok(),
            "host_close": host_closed.is_ok(), "host_repeated_close": host_repeated.is_ok(),
            "mount_absent": gone.is_ok(), "strict_reopen": reopened.is_ok(),
        })
    );
    // Assertion failures occur only after all admitted owners have drained.
    let evidence = scenario.unwrap();
    assert!(matches!(completed, Some(Ok(()))), "{completed:?}");
    assert_eq!(completed, drained);
    assert_eq!(gate.finished.borrow().as_ref(), completed.as_ref());
    assert_eq!(gate.arrived.borrow().as_ref(), Some(&evidence.complete));
    assert_eq!(
        observed.captured.borrow().as_ref(),
        Some(&evidence.complete.callback)
    );
    assert_eq!(gate.forwarded.load(Ordering::SeqCst), 1);
    assert!(!observed.changed_payload.load(Ordering::SeqCst));
    prepared.unwrap();
    prepared_again.unwrap();
    let settled = settled.unwrap();
    namespace.unwrap().unwrap().unwrap();
    unmounted.unwrap();
    closed.unwrap();
    repeated.unwrap();
    listener_closed.unwrap();
    host_closed.unwrap();
    host_repeated.unwrap();
    gone.unwrap();
    reopened.as_ref().map(|_| ()).unwrap();
    let (state, closed, repeated) = durable.unwrap();
    assert_eq!(state.unwrap(), settled);
    closed.unwrap();
    repeated.unwrap();
    exclusive_mount(None).await.unwrap();
    let host = TroveHost::open(library(&root)).await.unwrap();
    let recovered = resume(&host, &config, &evidence).await;
    let closed = host.close().await;
    let repeated = host.close().await;
    let gone = filesystem::require_unmounted(&path).await;
    let reopened = TroveHost::open(library(&root)).await;
    let durable = if let Ok(reopened) = &reopened {
        let state = verify_settled(reopened, &config, &evidence).await;
        let close = reopened.close().await;
        let repeated = reopened.close().await;
        Some((state, close, repeated))
    } else {
        None
    };
    let recovered = recovered.unwrap();
    closed.unwrap();
    repeated.unwrap();
    gone.unwrap();
    reopened.as_ref().map(|_| ()).unwrap();
    let (state, close, repeated) = durable.unwrap();
    assert_eq!(state.unwrap(), recovered);
    close.unwrap();
    repeated.unwrap();
    exclusive_mount(None).await.unwrap();
    eprintln!(
        "P18_PREPARE_DROP {}",
        serde_json::json!({
            "stage": "strict_reopen_verified", "same_intent_and_full_receipt": true,
            "normal_double_close": true, "pending_empty": true, "cursor_reached": true,
            "actual_directory_identity": true, "mount_absent": true,
        })
    );
}
