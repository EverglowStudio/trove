//! An already committed terminal receipt survives the missing native reply.
use super::*;
use std::os::unix::fs::MetadataExt;

async fn resume(host: &TroveHost, config: &Config, before: &StagedPublication) -> Result<()> {
    let files = host.files();
    let catalog = CatalogStore::new(&files.platform());
    let operation = &before.publication.intent.operation_id;
    require(
        before.phase == PublicationStagePhase::Applied
            && before.publication.abandonment.is_none()
            && before.publication.superseded.is_none(),
        "terminal recovery requires the original applied stage",
    )?;
    let receipt = before
        .publication
        .receipt
        .as_ref()
        .ok_or(Error::Invalid("terminal callback lacks its SQL receipt"))?;
    host.open_mount(config.clone()).await?;
    tokio::time::timeout(WAIT, async {
        loop {
            let stage = catalog
                .staging(&config.mount_id, operation)
                .await
                .map_err(weft_file_host::Error::from)?;
            require(
                stage.as_ref() == Some(before),
                "terminal receipt changed on remount",
            )?;
            let cursor = catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?;
            if cursor.epoch == before.publication.intent.cursor.epoch
                && cursor.through >= before.publication.intent.cursor.through
            {
                return Ok(());
            }
            tokio::select! {
                failure = files.wait_failure() => return Err(Error::from(failure)),
                _ = tokio::time::sleep(Duration::from_millis(10)) => {},
            }
        }
    })
    .await
    .map_err(|_| Error::Invalid("terminal receipt did not unblock the remount cursor"))??;
    let entry = catalog
        .get(&config.mount_id, receipt.occurrence_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    require(
        receipt.operation_id == *operation
            && entry.file_id == receipt.file_id
            && entry.native_incarnation == receipt.native_incarnation
            && entry.parent == weft_mount_catalog::OccurrenceId::ROOT
            && entry.canonical_item_id == before.temporary.canonical_item_id
            && entry.name == "callback-loss"
            && entry.present,
        "terminal receipt does not identify the current directory",
    )?;
    require(
        catalog
            .pending(&config.mount_id, "", 1)
            .await
            .map_err(weft_file_host::Error::from)?
            .is_empty(),
        "terminal recovery has pending work",
    )?;
    let path = config.path.clone();
    let temporary_name = before.temporary.name.clone();
    let inode = receipt.file_id.0;
    // Real FSKit namespace reads are owned and joined before host shutdown.
    tokio::task::spawn_blocking(move || {
        let metadata = std::fs::symlink_metadata(path.join("callback-loss"))?;
        require(
            metadata.is_dir() && metadata.ino() == inode,
            "mounted identity differs from receipt",
        )?;
        let names = std::fs::read_dir(&path)?
            .map(|row| row.map(|row| row.file_name()))
            .collect::<std::io::Result<Vec<_>>>()?;
        require(
            !names.iter().any(|name| name == temporary_name.as_str()),
            "terminal temporary name leaked",
        )
    })
    .await??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: real extension exit after terminal SQL and same-library FSKit remount"]
async fn terminal_sql_receipt_survives_actual_extension_exit_and_remount() {
    let (_temporary, config, before) = lost_reply_fixture(Boundary::Applied).await;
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
        let value = catalog
            .staging(&config.mount_id, &before.publication.intent.operation_id)
            .await;
        let close = reopened.close().await;
        Some((value, close))
    } else {
        None
    };
    eprintln!(
        "P18_CALLBACK_LOSS {}",
        serde_json::json!({
            "stage": "terminal_remount_closed", "normal_close": closed.is_ok(),
            "repeated_close": repeated.is_ok(), "mount_absent": gone.is_ok(),
            "library_reopened": reopened.is_ok(),
            "reopened_close": durable.as_ref().is_some_and(|(_, close)| close.is_ok()),
        })
    );
    result.unwrap();
    closed.unwrap();
    repeated.unwrap();
    gone.unwrap();
    let (durable, close) = durable.unwrap();
    assert_eq!(durable.unwrap(), Some(before));
    close.unwrap();
    exclusive_mount(None).await.unwrap();
    eprintln!(
        "P18_CALLBACK_LOSS {}",
        serde_json::json!({
            "stage": "terminal_receipt_recovered", "phase": "applied", "same_intent": true,
            "same_full_receipt": true, "superseded": false, "cursor_reached": true,
            "actual_directory_identity": true, "temporary_absent": true,
            "normal_double_close": true, "durable_after_reopen": true, "mount_absent": true,
        })
    );
}
