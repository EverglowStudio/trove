use super::*;

pub(super) async fn same_mount(
    mounted: &MountHost,
    catalog: &CatalogStore,
    config: &Config,
    input: &input::Input,
    reverted: &StagedPublication,
    restored: &Entry,
    target: &CatalogCursor,
) -> Result<recovery::Recovered> {
    let operation = &reverted.publication.intent.operation_id;
    let mut last = None;
    let settled = tokio::time::timeout(WAIT, async {
        loop {
            let original = stage(catalog, config, operation).await?;
            let mut unchanged = original.clone();
            unchanged.publication.superseded = None;
            require(
                unchanged == *reverted && original.phase == PublicationStagePhase::Reverted,
                "terminal successor changed the exact original Reverted stage",
            )?;
            let cursor = catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?;
            last = Some(serde_json::json!({
                "stage": "same_mount_progress", "original_phase": "reverted",
                "superseded": original.publication.superseded.is_some(),
                "cursor": cursor, "target": target,
            }));
            if let Some(superseded) = &original.publication.superseded
                && let Some(PublicationSettlement::Applied(receipt)) = &superseded.settled_by
                && cursor == *target
            {
                let applied = stage(catalog, config, &superseded.replacement_operation_id).await?;
                require(
                    applied.phase == PublicationStagePhase::Applied
                        && applied.publication.receipt.as_ref() == Some(receipt)
                        && applied.publication.intent.operation_id != *operation
                        && applied.publication.superseded.is_none()
                        && applied.publication.abandonment.is_none(),
                    "terminal original was not settled by its exact Applied successor receipt",
                )?;
                return Ok::<_, Error>((original, applied, cursor));
            }
            tokio::select! {
                failure = mounted.wait_failure() => return Err(Error::from(failure)),
                _ = tokio::time::sleep(Duration::from_millis(10)) => {},
            }
        }
    })
    .await;
    if let Some(last) = last {
        eprintln!("P18_CALLBACK_OBSOLETE_TERMINAL {last}");
    }
    let (original, applied, cursor) =
        settled.map_err(|_| Error::Invalid("terminal same-mount successor did not settle"))??;
    let PublicationChange::Put {
        expected: Some(expected),
        desired,
        replace: None,
    } = &applied.publication.intent.change
    else {
        return Err(Error::Invalid(
            "terminal successor is not the actual updated File Put",
        ));
    };
    let receipt = applied
        .publication
        .receipt
        .as_ref()
        .ok_or(Error::Invalid("terminal successor receipt disappeared"))?;
    require(
        applied.publication.intent.mount_id == config.mount_id
            && applied.publication.intent.cursor == *target
            && *expected == restored.stamp()
            && applied.source.as_ref() == Some(restored)
            && desired.parent == restored.parent
            && desired.name == NEW_NAME
            && desired.kind == EntryKind::File
            && desired.entry_id == input.edge
            && desired.canonical_item_id == input.item
            && desired.file.as_ref() == Some(&input.new_file)
            && desired.link_target.is_none()
            && receipt.operation_id == applied.publication.intent.operation_id
            && receipt.occurrence_id == applied.temporary.occurrence_id
            && receipt.occurrence_id != restored.occurrence_id
            && receipt.file_id == restored.file_id
            && receipt.native_incarnation == applied.temporary.native_incarnation
            && receipt.native_incarnation != restored.native_incarnation
            && receipt.catalog_revision > restored.revision,
        "terminal successor lost the exact restored preimage, new content or native identity",
    )?;
    let entry = catalog
        .get(&config.mount_id, receipt.occurrence_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    require(
        entry.present
            && entry.kind == EntryKind::File
            && entry.parent == restored.parent
            && entry.name == NEW_NAME
            && entry.canonical_item_id == restored.canonical_item_id
            && entry.entry_id == restored.entry_id
            && entry.file.as_ref() == Some(&input.new_file)
            && entry.file_id == receipt.file_id
            && entry.native_incarnation == receipt.native_incarnation
            && entry.revision == receipt.catalog_revision
            && !catalog
                .get(&config.mount_id, restored.occurrence_id)
                .await
                .map_err(weft_file_host::Error::from)?
                .present
            && catalog
                .pending(&config.mount_id, "", 1)
                .await
                .map_err(weft_file_host::Error::from)?
                .is_empty(),
        "terminal successor did not install the exact file and retire the old namespace",
    )?;
    let path = config.path.clone();
    let inode = receipt.file_id.0;
    tokio::task::spawn_blocking(move || {
        let installed = path.join(NEW_NAME);
        require(
            std::fs::read(&installed)? == NEW_BYTES
                && std::fs::metadata(&installed)?.ino() == inode
                && std::fs::symlink_metadata(path.join(OLD_NAME))
                    .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound),
            "terminal successor final bytes, inode or path differ",
        )?;
        let names = std::fs::read_dir(&path)?
            .map(|row| row.map(|row| row.file_name()))
            .collect::<std::io::Result<Vec<_>>>()?;
        require(
            names.len() == 1
                && names[0] == NEW_NAME
                && names.iter().all(|name| {
                    name.to_str()
                        .is_some_and(|name| temporary_operation(name).is_none())
                }),
            "terminal successor left a temporary or unexpected mounted name",
        )
    })
    .await??;
    eprintln!(
        "P18_CALLBACK_OBSOLETE_TERMINAL {}",
        serde_json::json!({
            "stage": "same_mount_successor_verified", "original_intent_unchanged": true,
            "original_phase": "reverted", "original_receipt": false,
            "full_successor_receipt": receipt, "cursor": cursor,
            "actual_new_bytes": true, "actual_final_path": true, "same_file_id": true,
            "new_native_incarnation": true, "pending_empty": true, "no_temporary": true,
            "observable_boundary": "actual_reverse_complete_and_successor_settlement",
            "syscall_errno_directly_observed": false,
        })
    );
    Ok(recovery::Recovered {
        original,
        applied,
        entry,
        cursor,
    })
}
