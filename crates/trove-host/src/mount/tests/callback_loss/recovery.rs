//! Resume the exact durable operation left by the actual native process fault.
use super::*;
use weft_mount_catalog::PublicationSettlement;

#[derive(Debug, PartialEq, Eq)]
struct Recovered {
    original: StagedPublication,
    successor: StagedPublication,
}

async fn resume(
    host: &TroveHost,
    config: &Config,
    before: &StagedPublication,
) -> Result<Recovered> {
    let files = host.files();
    let catalog = CatalogStore::new(&files.platform());
    let operation = &before.publication.intent.operation_id;
    let saved = catalog
        .staging(&config.mount_id, operation)
        .await
        .map_err(weft_file_host::Error::from)?;
    require(saved.as_ref() == Some(before), "recovery preimage differs")?;
    host.open_mount(config.clone()).await?;
    let mut observed = None;
    let settled = tokio::time::timeout(WAIT, async {
        loop {
            let stage = catalog
                .staging(&config.mount_id, operation)
                .await
                .map_err(weft_file_host::Error::from)?
                .ok_or(Error::Invalid("original operation disappeared on remount"))?;
            let cursor = catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?;
            let superseded = stage.publication.superseded.as_ref();
            let settlement = superseded.and_then(|value| value.settled_by.as_ref());
            observed = Some(serde_json::json!({
                "stage": "remount_settlement",
                "reverted": stage.phase == PublicationStagePhase::Reverted,
                "original_receipt": stage.publication.receipt.is_some(),
                "original_abandonment": stage.publication.abandonment.is_some(),
                "superseded": superseded.is_some(),
                "successor_applied": matches!(settlement, Some(PublicationSettlement::Applied(_))),
                "successor_abandoned": matches!(settlement, Some(PublicationSettlement::Abandoned(_))),
                "cursor_same_epoch": cursor.epoch == before.publication.intent.cursor.epoch,
                "cursor_reached": cursor.through >= before.publication.intent.cursor.through,
            }));
            if matches!(settlement, Some(PublicationSettlement::Applied(_)))
                && cursor.epoch == before.publication.intent.cursor.epoch
                && cursor.through >= before.publication.intent.cursor.through
            {
                return Ok(stage);
            }
            tokio::select! {
                failure = files.wait_failure() => return Err(Error::from(failure)),
                _ = tokio::time::sleep(Duration::from_millis(10)) => {},
            }
        }
    })
    .await;
    if let Some(observed) = observed {
        eprintln!("P18_CALLBACK_LOSS {observed}");
    }
    let settled = settled
        .map_err(|_| Error::Invalid("original operation did not settle after actual remount"))??;
    require(
        settled.publication.intent == before.publication.intent
            && settled.phase == PublicationStagePhase::Reverted
            && settled.publication.receipt.is_none()
            && settled.publication.abandonment.is_none()
            && settled.temporary.occurrence_id == before.temporary.occurrence_id,
        "recovery changed the original identity or invented an applied receipt",
    )?;
    let superseded = settled
        .publication
        .superseded
        .as_ref()
        .ok_or(Error::Invalid("recovery lacks a successor"))?;
    let Some(PublicationSettlement::Applied(receipt)) = &superseded.settled_by else {
        return Err(Error::Invalid(
            "recovery lacks an applied successor receipt",
        ));
    };
    let successor = catalog
        .staging(&config.mount_id, &superseded.replacement_operation_id)
        .await
        .map_err(weft_file_host::Error::from)?
        .ok_or(Error::Invalid("recovery successor disappeared"))?;
    require(
        successor.phase == PublicationStagePhase::Applied
            && successor.publication.intent.operation_id == receipt.operation_id
            && receipt.operation_id != *operation
            && successor.publication.intent.mount_id == before.publication.intent.mount_id
            && successor.publication.intent.change == before.publication.intent.change
            && successor.publication.intent.cursor.epoch == before.publication.intent.cursor.epoch
            && successor.publication.intent.cursor.through
                >= before.publication.intent.cursor.through
            && successor.publication.receipt.as_ref() == Some(receipt)
            && successor.publication.abandonment.is_none()
            && successor.publication.superseded.is_none(),
        "recovery does not retain the exact terminal successor",
    )?;
    let entry = catalog
        .get(&config.mount_id, receipt.occurrence_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    require(
        receipt.occurrence_id == successor.temporary.occurrence_id
            && receipt.occurrence_id != before.temporary.occurrence_id
            && receipt.file_id == successor.temporary.file_id
            && receipt.native_incarnation == successor.temporary.native_incarnation
            && entry.file_id == receipt.file_id
            && entry.native_incarnation == receipt.native_incarnation
            && entry.parent == weft_mount_catalog::OccurrenceId::ROOT
            && entry.canonical_item_id == before.temporary.canonical_item_id
            && entry.name == "callback-loss"
            && entry.present,
        "successor receipt does not identify the installed directory",
    )?;
    require(
        catalog
            .pending(&config.mount_id, "", 1)
            .await
            .map_err(weft_file_host::Error::from)?
            .is_empty(),
        "recovery left an unsettled publication",
    )?;
    let path = config.path.clone();
    let temporary_names = [
        before.temporary.name.clone(),
        successor.temporary.name.clone(),
    ];
    // These reads go through the real remounted FSKit namespace. Always join
    // the blocking reader; neither its observer nor a timeout owns the syscall.
    tokio::task::spawn_blocking(move || {
        let metadata = std::fs::symlink_metadata(path.join("callback-loss"))?;
        require(
            metadata.is_dir() && !metadata.file_type().is_symlink(),
            "installed directory missing",
        )?;
        let names = std::fs::read_dir(&path)?
            .map(|row| row.map(|row| row.file_name()))
            .collect::<std::io::Result<Vec<_>>>()?;
        require(
            !names.iter().any(|name| {
                temporary_names
                    .iter()
                    .any(|temporary| name == temporary.as_str())
            }),
            "temporary namespace leaked",
        )
    })
    .await??;
    Ok(Recovered {
        original: settled,
        successor,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: real extension fault followed by strict same-library FSKit remount"]
async fn original_sql_accepted_operation_recovers_after_actual_extension_exit() {
    let (_temporary, config, before) = lost_callback_fixture().await;
    exclusive_mount(None).await.unwrap();
    let root = config.path.parent().unwrap().join("library");
    let host = TroveHost::open(library(&root)).await.unwrap();
    let result = resume(&host, &config, &before).await;
    let closed = host.close().await;
    let repeated = host.close().await;
    let gone = filesystem::require_unmounted(&config.path).await;
    // A new owner proves the recovered receipt is durable after normal close.
    let reopened = TroveHost::open(library(&root)).await;
    let durable = if let Ok(reopened) = &reopened {
        let catalog = CatalogStore::new(&reopened.files().platform());
        let value = catalog
            .staging(&config.mount_id, &before.publication.intent.operation_id)
            .await;
        let successor = match &result {
            Ok(recovered) => Some(
                catalog
                    .staging(
                        &config.mount_id,
                        &recovered.successor.publication.intent.operation_id,
                    )
                    .await,
            ),
            Err(_) => None,
        };
        let close = reopened.close().await;
        Some((value, successor, close))
    } else {
        None
    };
    eprintln!(
        "P18_CALLBACK_LOSS {}",
        serde_json::json!({
            "stage": "remount_owned_close",
            "normal_close": closed.is_ok(), "repeated_close": repeated.is_ok(),
            "mount_absent": gone.is_ok(), "library_reopened": reopened.is_ok(),
            "reopened_close": durable.as_ref().is_some_and(|(_, _, close)| close.is_ok()),
        })
    );
    let recovered = result.unwrap();
    closed.unwrap();
    repeated.unwrap();
    gone.unwrap();
    let (durable, successor, close) = durable.unwrap();
    assert_eq!(durable.unwrap(), Some(recovered.original));
    assert_eq!(successor.unwrap().unwrap(), Some(recovered.successor));
    close.unwrap();
    exclusive_mount(None).await.unwrap();
    eprintln!(
        "P18_CALLBACK_LOSS {}",
        serde_json::json!({
            "stage": "original_operation_recovered", "original_phase": "reverted",
            "successor_phase": "applied", "original_receipt": false,
            "same_intent": true, "exact_successor_receipt": true, "cursor_reached": true,
            "actual_directory": true, "temporary_absent": true,
            "normal_double_close": true, "durable_after_reopen": true, "mount_absent": true,
        })
    );
}
