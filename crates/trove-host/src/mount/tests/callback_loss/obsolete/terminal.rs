//! Desired content changes after an ordinary Single File reaches Materialized.
//! Same-path content replacement is deliberately excluded by production's
//! obsolete classifier. Materialize a name-only Put first, then hold its real
//! terminal Rename before B; never assume a callback step or fabricate a DTO.
use super::*;

mod restore;
mod successor;

fn terminal_rename(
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
        return Err(Error::Invalid("terminal Begin is not an ordinary File Put"));
    };
    require(
        staged.phase == PublicationStagePhase::Materialized,
        "terminal Begin did not enter at the actual Materialized stage",
    )?;
    require(
        staged.publication.receipt.is_none()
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
            && desired.link_target.is_none(),
        "terminal immutable Put is not the original name-only file publication",
    )?;
    let mut temporary = old.clone();
    temporary.name.clone_from(&staged.temporary.name);
    temporary.revision = staged.temporary.revision;
    require(
        staged.temporary == temporary
            && staged.temporary.present
            && staged.temporary.revision > old.revision
            && temporary_operation(&staged.temporary.name)
                == Some((begin.ticket.operation_id.clone(), TemporarySlot::Single))
            && begin.ticket.operation_id == staged.publication.intent.operation_id
            && begin.ticket.direction == CallbackDirection::Forward,
        "terminal temporary changed the exact Single slot or original native identity",
    )?;
    require(
        begin.actual
            == (ActualCallback::Rename {
                file_id: temporary.file_id.0,
                native_incarnation: temporary.native_incarnation,
                source_parent: temporary.parent.0,
                source_name: temporary.name,
                destination_parent: desired.parent.0,
                destination_name: desired.name.clone(),
                over_file_id: None,
                over_native_incarnation: None,
            }),
        "terminal Rename operands differ from the immutable Materialized stage",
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
    let gate = observed.sql_gate.as_ref().expect("terminal Begin hold");
    let terminal = observed.terminal.as_ref().expect("terminal observations");
    observed.armed.store(true, Ordering::SeqCst);
    // The first Rename is forwarded normally. Select the terminal destination,
    // then independently prove Materialized and every actual operand below.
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
    let begin = observation(&gate.begin, "terminal Rename did not enter the Begin hold").await?;
    let original = stage(&catalog, config, &begin.ticket.operation_id).await?;
    let desired = terminal_rename(&begin, &original, &old, input)?;
    require(
        original.publication.intent.mount_id == config.mount_id
            && original.publication.intent.cursor == renamed
            && catalog
                .get(&config.mount_id, old.occurrence_id)
                .await
                .map_err(weft_file_host::Error::from)?
                == original.temporary,
        "terminal intent cursor or live temporary differs from the captured stage",
    )?;
    let before = catalog
        .cursor(&config.mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    let (process, session) = observed
        .process
        .get()
        .ok_or(Error::Invalid("terminal Bootstrap absent"))?;
    require(
        begin.session == *session
            && extension_process_identity(process.pid, process.launch_nonce.clone())? == *process
            && !gate.release.is_cancelled()
            && observed.captured.borrow().is_none()
            && observed.completions.load(Ordering::SeqCst) == 0
            && terminal.reverse.borrow().is_none()
            && before == input.ready
            && before.epoch == renamed.epoch
            && before.through < renamed.through,
        "terminal Begin escaped its hold or the original cursor/process changed",
    )?;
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
        .ok_or(Error::Invalid("terminal desired edge disappeared"))?;
    let mut content_only = desired.clone();
    content_only.file = Some(input.new_file.clone());
    require(
        current == content_only && current.file != desired.file,
        "terminal invalidation changed more than exact desired.file",
    )?;
    require(
        target.epoch == renamed.epoch
            && target.through > renamed.through
            && stage(&catalog, config, &begin.ticket.operation_id).await? == original
            && catalog
                .get(&config.mount_id, old.occurrence_id)
                .await
                .map_err(weft_file_host::Error::from)?
                == original.temporary,
        "terminal SetFile changed the immutable stage or materialized native entry",
    )?;
    eprintln!(
        "P18_CALLBACK_OBSOLETE_TERMINAL {}",
        serde_json::json!({
            "stage": "before_terminal_begin_forward", "phase": "materialized", "slot": "single",
            "actual_begin": format!("{begin:?}"), "original_stage": original,
            "desired_content_only": true, "cursor_before": before,
            "rename_cursor": renamed, "content_cursor": target,
        })
    );
    gate.release.cancel();
    let captured = observation(&observed.captured, "terminal Begin did not return a DTO").await?;
    eprintln!(
        "P18_CALLBACK_OBSOLETE_TERMINAL {}",
        serde_json::json!({
            "stage": "actual_terminal_delivery", "original_begin_unchanged": captured.begin == begin,
            "actual_delivery": format!("{:?}", captured.delivery),
        })
    );
    require(
        captured.begin == begin,
        "terminal delivery changed the original Begin",
    )?;
    let CallbackDelivery::Failed {
        error: MountError::Failure { code, .. },
    } = &captured.delivery
    else {
        return Err(Error::Invalid(
            "terminal Begin did not return an actual Failed DTO",
        ));
    };
    // The wire text is redacted. Only the real Replied + Complete Ok, together
    // with the exact content-only preimage and unchanged phase, proves this
    // controlled rejection; generic Conflict/Database must still fail Complete.
    require(
        *code == FailureCode::Conflict,
        "terminal Failed code is not Conflict",
    )?;
    require(
        stage(&catalog, config, &begin.ticket.operation_id).await? == original,
        "terminal rejection changed the complete Materialized stage",
    )?;
    require(
        catalog
            .cursor(&config.mount_id)
            .await
            .map_err(weft_file_host::Error::from)?
            == before,
        "terminal rejection advanced the cursor before the negative reply",
    )?;
    require(
        observed.completions.load(Ordering::SeqCst) == 0 && terminal.reverse.borrow().is_none(),
        "terminal reply or reverse escaped while the Failed DTO was held",
    )?;
    observed.armed.store(false, Ordering::SeqCst);
    observed.release.cancel();
    let (complete, ok) = observation(
        &observed.completed,
        "terminal negative reply did not Complete",
    )
    .await?;
    eprintln!(
        "P18_CALLBACK_OBSOLETE_TERMINAL {}",
        serde_json::json!({
            "stage": "actual_negative_complete", "original_begin_unchanged": complete.begin == begin,
            "native_outcome": format!("{:?}", complete.outcome), "complete_ok": ok,
        })
    );
    require(
        complete.begin == begin && complete.outcome == NativeReplyOutcome::Replied && ok,
        "terminal negative reply did not actually finish Replied with Complete Ok",
    )?;
    let (reverted, restored) =
        restore::observe(&catalog, config, observed, &begin, &original, &old, &before).await?;
    let recovered = successor::same_mount(
        mounted, &catalog, config, input, &reverted, &restored, &target,
    )
    .await?;
    require(
        extension_process_identity(process.pid, process.launch_nonce.clone())? == *process
            && input::head(host, config).await? == target
            && !observed.changed_payload.load(Ordering::SeqCst),
        "terminal recovery changed the native process, payload or logical mutation head",
    )?;
    Ok(recovered)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: signed enabled FSKit and exclusive volume; no process fault"]
async fn materialized_terminal_content_rejection_reverses_and_recovers_on_same_mount() {
    assert_eq!(
        std::env::var("TROVE_P18_OBSOLETE_TERMINAL_CONTRACT").as_deref(),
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
        let observed = Observed::obsolete_terminal(mounted.clone(), NEW_NAME);
        let listener = transport::Listener::start(observed.clone(), &config.mount_id).await?;
        Ok::<_, Error>((input, directory, mounted, observed, listener))
    }
    .await;
    let (input, directory, mounted, observed, listener) = match setup {
        Ok(setup) => setup,
        Err(error) => {
            let close = host.close().await;
            let repeated = host.close().await;
            panic!("terminal setup failed: {error:?}; close: {close:?}; repeated: {repeated:?}");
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
    let reverse = &observed.terminal.as_ref().unwrap().completion;
    reverse.release.cancel();
    // Release every private hold before joining real owners, including on any
    // failed observation. The Complete task is owned by the existing gate.
    let reverse_drained = reverse.drain().await;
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
                "terminal recovery failed before strict comparison",
            )),
        };
        let close = reopened.close().await;
        let repeated = reopened.close().await;
        Some((checked, close, repeated))
    } else {
        None
    };
    eprintln!(
        "P18_CALLBACK_OBSOLETE_TERMINAL {}",
        serde_json::json!({
            "stage": "owned_closed", "scenario_ok": result.is_ok(),
            "reverse_owned_drain": matches!(reverse_drained, Some(Ok(()))),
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
    reverse_drained.unwrap().unwrap();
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
