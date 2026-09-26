use super::*;
use std::os::unix::fs::MetadataExt;
use weft_mount_catalog::PublicationSettlement;

struct Recovered {
    original: StagedPublication,
    applied: StagedPublication,
}

async fn resume(host: &TroveHost, fixture: &Fixture, boundary: Boundary) -> Result<Recovered> {
    let config = &fixture.config;
    let before = &fixture.before;
    let files = host.files();
    let catalog = CatalogStore::new(&files.platform());
    let operation = &before.publication.intent.operation_id;
    require(
        catalog
            .staging(&config.mount_id, operation)
            .await
            .map_err(weft_file_host::Error::from)?
            .as_ref()
            == Some(before),
        "mixed recovery preimage differs",
    )?;
    host.open_mount(config.clone()).await?;
    let mut last = None;
    let result = tokio::time::timeout(WAIT, async {
        loop {
            let original = catalog
                .staging(&config.mount_id, operation)
                .await
                .map_err(weft_file_host::Error::from)?
                .ok_or(Error::Invalid("original mixed intent disappeared"))?;
            let cursor = catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?;
            require(
                original.publication.intent == before.publication.intent,
                "mixed recovery rewrote the original intent",
            )?;
            let candidate = match boundary {
                Boundary::Parked => {
                    if let Some(superseded) = &original.publication.superseded
                        && let Some(PublicationSettlement::Applied(receipt)) =
                            &superseded.settled_by
                    {
                        require(
                            original.phase == PublicationStagePhase::Reverted
                                && original.publication.receipt.is_none()
                                && original.publication.abandonment.is_none(),
                            "parked recovery did not preserve the real reversal",
                        )?;
                        let applied = catalog
                            .staging(&config.mount_id, &superseded.replacement_operation_id)
                            .await
                            .map_err(weft_file_host::Error::from)?
                            .ok_or(Error::Invalid("mixed successor disappeared"))?;
                        require(
                            applied.phase == PublicationStagePhase::Applied
                                && applied.publication.receipt.as_ref() == Some(receipt)
                                && applied.publication.intent.operation_id != *operation,
                            "mixed successor does not match the original settlement",
                        )?;
                        Some(applied)
                    } else {
                        None
                    }
                }
                Boundary::Installed => {
                    require(
                        original.publication.superseded.is_none()
                            && original.publication.abandonment.is_none()
                            && matches!(
                                original.phase,
                                PublicationStagePhase::Installed | PublicationStagePhase::Applied
                            )
                            && original.temporary.occurrence_id == before.temporary.occurrence_id
                            && original.temporary.native_incarnation
                                == before.temporary.native_incarnation,
                        "installed mixed operation was replaced or reversed",
                    )?;
                    (original.phase == PublicationStagePhase::Applied).then(|| original.clone())
                }
                _ => return Err(Error::Invalid("not a mixed recovery boundary")),
            };
            let reached =
                cursor.epoch == fixture.target.epoch && cursor.through >= fixture.target.through;
            last = Some(serde_json::json!({
                "stage": "remount_progress", "fault_phase": boundary.label(),
                "original_reverted": original.phase == PublicationStagePhase::Reverted,
                "original_applied": original.phase == PublicationStagePhase::Applied,
                "original_receipt": original.publication.receipt.is_some(),
                "superseded": original.publication.superseded.is_some(),
                "applied_candidate": candidate.is_some(), "cursor_reached": reached,
            }));
            if let Some(applied) = candidate
                && reached
            {
                return Ok(Recovered { original, applied });
            }
            tokio::select! {
                failure = files.wait_failure() => return Err(Error::from(failure)),
                _ = tokio::time::sleep(Duration::from_millis(10)) => {},
            }
        }
    })
    .await;
    if let Some(last) = last {
        eprintln!("P18_CALLBACK_MIXED {last}");
    }
    let result = result
        .map_err(|_| Error::Invalid("mixed remount did not settle its original intent"))??;
    let applied = &result.applied;
    let receipt = applied
        .publication
        .receipt
        .as_ref()
        .ok_or(Error::Invalid("mixed applied receipt absent"))?;
    require(
        applied.publication.superseded.is_none()
            && applied.publication.abandonment.is_none()
            && applied.publication.intent.mount_id == before.publication.intent.mount_id
            && applied.publication.intent.cursor.epoch == before.publication.intent.cursor.epoch
            && applied.publication.intent.cursor.through
                >= before.publication.intent.cursor.through
            && receipt.operation_id == applied.publication.intent.operation_id
            && receipt.occurrence_id == applied.temporary.occurrence_id
            && receipt.file_id == fixture.old.file_id
            && receipt.native_incarnation == applied.temporary.native_incarnation
            && receipt.native_incarnation != fixture.old.native_incarnation,
        "mixed final receipt lost its canonical or native identity",
    )?;
    let entry = catalog
        .get(&config.mount_id, receipt.occurrence_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    require(
        entry.parent == fixture.destination.occurrence_id
            && entry.name == NEW_NAME
            && entry.canonical_item_id == fixture.old.canonical_item_id
            && entry.entry_id == fixture.old.entry_id
            && entry.file.as_ref() == Some(&fixture.new_file)
            && entry.file_id == receipt.file_id
            && entry.native_incarnation == receipt.native_incarnation
            && entry.present,
        "mixed final entry differs from the exact desired version",
    )?;
    require(
        catalog
            .pending(&config.mount_id, "", 1)
            .await
            .map_err(weft_file_host::Error::from)?
            .is_empty(),
        "mixed recovery left a pending publication",
    )?;
    let path = config.path.clone();
    let inode = receipt.file_id.0;
    let temporary_names: Vec<_> = [before, applied]
        .into_iter()
        .flat_map(|stage| {
            std::iter::once(stage.temporary.name.clone())
                .chain(stage.old_temporary.as_ref().map(|old| old.name.clone()))
        })
        .collect();
    tokio::task::spawn_blocking(move || {
        let final_path = path.join(DESTINATION).join(NEW_NAME);
        require(
            std::fs::read(&final_path)? == NEW_BYTES,
            "mixed remount reads the wrong version",
        )?;
        require(
            std::fs::metadata(&final_path)?.ino() == inode,
            "mixed mounted inode differs from receipt",
        )?;
        require(
            std::fs::symlink_metadata(path.join(OLD_NAME))
                .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound),
            "mixed source name survived completed recovery",
        )?;
        for parent in [&path, &path.join(DESTINATION)] {
            let names = std::fs::read_dir(parent)?
                .map(|row| row.map(|row| row.file_name()))
                .collect::<std::io::Result<Vec<_>>>()?;
            require(
                !names.iter().any(|name| {
                    temporary_names
                        .iter()
                        .any(|temporary| name == temporary.as_str())
                }),
                "mixed recovery leaked a temporary slot",
            )?;
        }
        Ok::<_, Error>(())
    })
    .await??;
    Ok(result)
}

async fn run(boundary: Boundary) {
    let fixture = fixture(boundary).await;
    let config = &fixture.config;
    let root = config.path.parent().unwrap().join("library");
    let host = TroveHost::open(library(&root)).await.unwrap();
    let result = resume(&host, &fixture, boundary).await;
    let closed = host.close().await;
    let repeated = host.close().await;
    let gone = filesystem::require_unmounted(&config.path).await;
    let reopened = TroveHost::open(library(&root)).await;
    let durable = if let Ok(reopened) = &reopened {
        let catalog = CatalogStore::new(&reopened.files().platform());
        let original = catalog
            .staging(
                &config.mount_id,
                &fixture.before.publication.intent.operation_id,
            )
            .await;
        let applied = match &result {
            Ok(result) => {
                catalog
                    .staging(
                        &config.mount_id,
                        &result.applied.publication.intent.operation_id,
                    )
                    .await
            }
            Err(_) => Ok(None),
        };
        let close = reopened.close().await;
        Some((original, applied, close))
    } else {
        None
    };
    eprintln!(
        "P18_CALLBACK_MIXED {}",
        serde_json::json!({
            "stage": "remount_owned_closed", "fault_phase": boundary.label(),
            "normal_close": closed.is_ok(), "repeated_close": repeated.is_ok(),
            "mount_absent": gone.is_ok(), "library_reopened": reopened.is_ok(),
            "reopened_close": durable.as_ref().is_some_and(|(_, _, close)| close.is_ok()),
        })
    );
    let result = result.unwrap();
    closed.unwrap();
    repeated.unwrap();
    gone.unwrap();
    let (original, applied, close) = durable.unwrap();
    assert_eq!(original.unwrap(), Some(result.original));
    assert_eq!(applied.unwrap(), Some(result.applied));
    close.unwrap();
    exclusive_mount(None).await.unwrap();
    eprintln!(
        "P18_CALLBACK_MIXED {}",
        serde_json::json!({
            "stage": "recovery_verified", "fault_phase": boundary.label(),
            "reverse_and_successor": matches!(boundary, Boundary::Parked),
            "same_intent_forward_retirement": matches!(boundary, Boundary::Installed),
            "exact_receipt": true, "actual_new_bytes": true, "same_file_id": true,
            "new_incarnation": true, "actual_namespace": true, "pending_empty": true,
            "temporary_absent": true, "cursor_reached": true,
            "normal_double_close": true, "durable_after_reopen": true, "mount_absent": true,
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: exact extension fault at mixed Parked and real remount recovery"]
async fn parked_mixed_put_recovers_through_real_reverse_and_successor() {
    run(Boundary::Parked).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: exact extension fault at mixed Installed and forward retirement"]
async fn installed_mixed_put_finishes_forward_retirement_after_reply_loss() {
    run(Boundary::Installed).await;
}
