use super::*;

pub(super) async fn observe(
    catalog: &CatalogStore,
    config: &Config,
    observed: &Observed,
    forward: &BeginCallbackRequest,
    materialized: &StagedPublication,
    old: &Entry,
    before: &CatalogCursor,
) -> Result<(StagedPublication, Entry)> {
    let terminal = observed.terminal.as_ref().expect("terminal observations");
    let gate = &terminal.completion;
    let complete = observation(
        &gate.arrived,
        "real reverse Complete never reached its hold",
    )
    .await?;
    let reverse = &complete.callback;
    eprintln!(
        "P18_CALLBACK_OBSOLETE_TERMINAL {}",
        serde_json::json!({
            "stage": "actual_reverse_reply",
            "actual_begin": format!("{:?}", reverse.begin),
            "actual_delivery": format!("{:?}", reverse.delivery),
            "native_outcome": format!("{:?}", complete.request.outcome),
        })
    );
    require(
        terminal.reverse.borrow().as_ref() == Some(reverse)
            && complete.request.begin == reverse.begin
            && complete.request.outcome == NativeReplyOutcome::Replied
            && reverse.begin.session == forward.session
            && reverse.begin.ticket.session_id == forward.ticket.session_id
            && reverse.begin.ticket.operation_id == forward.ticket.operation_id
            && reverse.begin.ticket.direction == CallbackDirection::Revert
            && reverse.begin.ticket.step > forward.ticket.step
            && reverse.begin.reply_id != forward.reply_id,
        "reverse was not the original operation's actual distinct Revert Begin and Replied",
    )?;
    let temporary = &materialized.temporary;
    require(
        reverse.begin.actual
            == (ActualCallback::Rename {
                file_id: temporary.file_id.0,
                native_incarnation: temporary.native_incarnation,
                source_parent: temporary.parent.0,
                source_name: temporary.name.clone(),
                destination_parent: old.parent.0,
                destination_name: old.name.clone(),
                over_file_id: None,
                over_native_incarnation: None,
            }),
        "real reverse operands do not restore the exact original namespace",
    )?;
    let reverted = stage(catalog, config, &forward.ticket.operation_id).await?;
    let mut expected = materialized.clone();
    expected.phase = PublicationStagePhase::Reverted;
    expected.temporary.present = false;
    require(
        reverted == expected,
        "reverse did not produce exact Reverted without receipt or supersession",
    )?;
    let restored = catalog
        .get(&config.mount_id, old.occurrence_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    let mut unchanged = old.clone();
    unchanged.revision = restored.revision;
    require(
        restored == unchanged && restored.revision > temporary.revision,
        "reverse changed bytes or identity instead of restoring only the old namespace",
    )?;
    let CallbackDelivery::Applied {
        entry: Some(snapshot),
        receipt: None,
        mutation,
    } = &reverse.delivery
    else {
        return Err(Error::Invalid(
            "reverse did not actually return Applied without receipt",
        ));
    };
    require(
        snapshot.as_ref() == &mutation.item
            && snapshot.entry.occurrence_id == restored.occurrence_id.0
            && snapshot.entry.file_id == restored.file_id.0
            && snapshot.native_incarnation == restored.native_incarnation
            && snapshot.entry.parent == restored.parent.0
            && snapshot.entry.name == restored.name
            && snapshot.entry.entry_id == restored.entry_id
            && snapshot.entry.canonical_item_id == restored.canonical_item_id
            && snapshot.entry.kind == weft_mount_bridge::EntryKind::File
            && snapshot.entry.link_target == restored.link_target
            && snapshot.entry.revision == restored.revision
            && snapshot.entry.content_revision == restored.content_revision
            && snapshot.entry.present == restored.present
            && snapshot.entry.file.as_ref().is_some_and(|file| {
                restored.file.as_ref().is_some_and(|expected| {
                    file.hash == expected.hash
                        && file.size == expected.size
                        && file.media_type == expected.media_type
                })
            }),
        "reverse Applied DTO does not contain the actual restored entry and native identity",
    )?;
    require(
        !gate.release.is_cancelled()
            && gate.forwarded.load(Ordering::SeqCst) == 0
            && gate.finished.borrow().is_none(),
        "reverse Complete escaped before restored namespace observation",
    )?;
    require(
        catalog
            .cursor(&config.mount_id)
            .await
            .map_err(weft_file_host::Error::from)?
            == *before,
        "reverse advanced the cursor before restored namespace observation",
    )?;
    // Swift's real reply block and its captures have finished before Replied.
    // B released its mutation lock before the DTO; mount publisher still awaits this exact
    // Complete, so ordinary reads can inspect the restored path without racing
    // the successor or issuing a publication callback from the test.
    let path = config.path.clone();
    let inode = old.file_id.0;
    let temporary_name = temporary.name.clone();
    tokio::task::spawn_blocking(move || {
        let old = path.join(OLD_NAME);
        require(
            std::fs::read(&old)? == OLD_BYTES
                && std::fs::metadata(&old)?.ino() == inode
                && std::fs::symlink_metadata(path.join(NEW_NAME))
                    .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
                && std::fs::symlink_metadata(path.join(temporary_name))
                    .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound),
            "real reverse did not restore old bytes/inode/path and remove the temporary",
        )?;
        let names = std::fs::read_dir(&path)?
            .map(|row| row.map(|row| row.file_name()))
            .collect::<std::io::Result<Vec<_>>>()?;
        require(
            names.len() == 1 && names[0] == OLD_NAME,
            "restored mounted namespace is not exactly the old file",
        )
    })
    .await??;
    require(
        stage(catalog, config, &forward.ticket.operation_id).await? == reverted
            && !observed.changed_payload.load(Ordering::SeqCst),
        "original Reverted stage or reverse payload changed during namespace observation",
    )?;
    eprintln!(
        "P18_CALLBACK_OBSOLETE_TERMINAL {}",
        serde_json::json!({
            "stage": "restored_namespace_before_reverse_complete",
            "original_stage": reverted, "restored_entry": restored,
            "actual_old_bytes": true, "actual_old_path": true, "same_file_id": true,
            "same_native_incarnation": true, "no_temporary": true, "cursor_unchanged": true,
            "observable_boundary": "actual_revert_callback_with_original_negative_complete_ok",
            "syscall_errno_directly_observed": false,
        })
    );
    gate.release.cancel();
    let result = observation(
        &gate.finished,
        "real reverse Complete did not return from B",
    )
    .await?;
    let drained = gate.drain().await;
    eprintln!(
        "P18_CALLBACK_OBSOLETE_TERMINAL {}",
        serde_json::json!({
            "stage": "actual_reverse_complete", "result": format!("{result:?}"),
            "owned_drain": format!("{drained:?}"),
            "forwarded": gate.forwarded.load(Ordering::SeqCst),
        })
    );
    require(
        result.is_ok()
            && matches!(drained, Some(Ok(())))
            && gate.forwarded.load(Ordering::SeqCst) == 1,
        "original reverse Complete did not return Ok and fully drain once",
    )?;
    Ok((reverted, restored))
}
