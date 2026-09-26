//! Resume the unchanged reservation after a real SQL negative reply and close.
use super::*;
use std::os::unix::fs::MetadataExt;

async fn resume(
    host: &TroveHost,
    config: &Config,
    before: &StagedPublication,
) -> Result<StagedPublication> {
    let files = host.files();
    let catalog = CatalogStore::new(&files.platform());
    let operation = &before.publication.intent.operation_id;
    require(
        before.phase == PublicationStagePhase::Reserved
            && before.publication.receipt.is_none()
            && before.publication.superseded.is_none()
            && before.publication.abandonment.is_none()
            && catalog
                .staging(&config.mount_id, operation)
                .await
                .map_err(weft_file_host::Error::from)?
                .as_ref()
                == Some(before),
        "SQL recovery requires the exact unchanged reservation",
    )?;
    host.open_mount(config.clone()).await?;
    let mut last = None;
    let settled = tokio::time::timeout(WAIT, async {
        loop {
            let stage = catalog
                .staging(&config.mount_id, operation)
                .await
                .map_err(weft_file_host::Error::from)?
                .ok_or(Error::Invalid("original SQL reservation disappeared"))?;
            let cursor = catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?;
            require(
                stage.publication.intent == before.publication.intent
                    && stage.temporary.occurrence_id == before.temporary.occurrence_id
                    && stage.temporary.file_id == before.temporary.file_id
                    && stage.temporary.native_incarnation == before.temporary.native_incarnation
                    && stage.publication.superseded.is_none()
                    && stage.publication.abandonment.is_none(),
                "SQL recovery replaced the original reservation",
            )?;
            last = Some(serde_json::json!({
                "stage": "sql_remount_progress",
                "applied": stage.phase == PublicationStagePhase::Applied,
                "receipt": stage.publication.receipt.is_some(),
                "same_intent": true, "same_occurrence": true, "superseded": false,
                "cursor_same_epoch": cursor.epoch == before.publication.intent.cursor.epoch,
                "cursor_reached": cursor.through >= before.publication.intent.cursor.through,
            }));
            if stage.phase == PublicationStagePhase::Applied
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
    if let Some(last) = last {
        eprintln!("P18_CALLBACK_SQL {last}");
    }
    let settled = settled
        .map_err(|_| Error::Invalid("original SQL reservation did not settle on remount"))??;
    let receipt = settled
        .publication
        .receipt
        .as_ref()
        .ok_or(Error::Invalid("recovered SQL reservation lacks a receipt"))?;
    let entry = catalog
        .get(&config.mount_id, receipt.occurrence_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    require(
        receipt.operation_id == *operation
            && receipt.occurrence_id == before.temporary.occurrence_id
            && receipt.file_id == before.temporary.file_id
            && receipt.native_incarnation == before.temporary.native_incarnation
            && entry.file_id == receipt.file_id
            && entry.native_incarnation == receipt.native_incarnation
            && entry.parent == weft_mount_catalog::OccurrenceId::ROOT
            && entry.canonical_item_id == before.temporary.canonical_item_id
            && entry.name == "callback-loss"
            && entry.present,
        "recovered SQL receipt does not identify the original directory",
    )?;
    require(
        catalog
            .pending(&config.mount_id, "", 1)
            .await
            .map_err(weft_file_host::Error::from)?
            .is_empty(),
        "SQL recovery left a pending publication",
    )?;
    let path = config.path.clone();
    let temporary = before.temporary.name.clone();
    let inode = receipt.file_id.0;
    tokio::task::spawn_blocking(move || {
        let metadata = std::fs::symlink_metadata(path.join("callback-loss"))?;
        require(
            metadata.is_dir() && metadata.ino() == inode,
            "SQL recovery mounted directory identity differs",
        )?;
        let names = std::fs::read_dir(&path)?
            .map(|row| row.map(|row| row.file_name()))
            .collect::<std::io::Result<Vec<_>>>()?;
        require(
            !names.iter().any(|name| name == temporary.as_str()),
            "SQL recovery temporary name leaked",
        )
    })
    .await??;
    Ok(settled)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: actual SQL negative reply and same-library FSKit remount"]
async fn reserved_intent_recovers_after_real_sql_negative_reply() {
    let (_temporary, config, before) = sql_failure::failed_sql_fixture().await;
    exclusive_mount(None).await.unwrap();
    let root = config.path.parent().unwrap().join("library");
    let host = TroveHost::open(library(&root)).await.unwrap();
    let result = resume(&host, &config, &before).await;
    let closed = host.close().await;
    let repeated = host.close().await;
    let gone = filesystem::require_unmounted(&config.path).await;
    let reopened = TroveHost::open(library(&root)).await;
    let durable = if let Ok(reopened) = &reopened {
        let catalog = CatalogStore::new(&reopened.files().platform());
        let stage = catalog
            .staging(&config.mount_id, &before.publication.intent.operation_id)
            .await;
        let close = reopened.close().await;
        Some((stage, close))
    } else {
        None
    };
    eprintln!(
        "P18_CALLBACK_SQL {}",
        serde_json::json!({
            "stage": "sql_remount_owned_closed", "normal_close": closed.is_ok(),
            "repeated_close": repeated.is_ok(), "mount_absent": gone.is_ok(),
            "library_reopened": reopened.is_ok(),
            "reopened_close": durable.as_ref().is_some_and(|(_, close)| close.is_ok()),
        })
    );
    let result = result.unwrap();
    closed.unwrap();
    repeated.unwrap();
    gone.unwrap();
    let (stage, close) = durable.unwrap();
    assert_eq!(stage.unwrap(), Some(result));
    close.unwrap();
    exclusive_mount(None).await.unwrap();
    eprintln!(
        "P18_CALLBACK_SQL {}",
        serde_json::json!({
            "stage": "sql_reservation_recovered", "same_intent": true,
            "same_occurrence": true, "same_file_id": true, "same_incarnation": true,
            "phase_applied": true, "receipt": true, "superseded": false,
            "cursor_reached": true, "actual_directory_identity": true,
            "temporary_absent": true, "pending_empty": true,
            "normal_double_close": true, "durable_after_reopen": true,
            "mount_absent": true,
        })
    );
}
