//! Actual two-slot mixed file publication, with no hand-written catalog state.
use super::*;
use weft_core::items::ItemFile;
use weft_mount_catalog::{Entry, OccurrenceId, PublicationChange};

mod recovery;

pub(super) const OLD_NAME: &str = "before.bin";
pub(super) const NEW_NAME: &str = "after.bin";
const DESTINATION: &str = "destination";
const OLD_BYTES: &[u8] = &[b'o'; 78];
const NEW_BYTES: &[u8] = &[b'n'; 90];

struct Input {
    item: String,
    edge: String,
    destination: String,
    new_file: ItemFile,
    ready: CatalogCursor,
}

struct Fixture {
    _temporary: tempfile::TempDir,
    config: Config,
    before: StagedPublication,
    old: Entry,
    destination: Entry,
    new_file: ItemFile,
    target: CatalogCursor,
}

async fn import(host: &TroveHost, path: PathBuf, bytes: &'static [u8]) -> Result<ItemFile> {
    let path = tokio::task::spawn_blocking(move || {
        std::fs::write(&path, bytes)?;
        Ok::<_, std::io::Error>(path)
    })
    .await??;
    let manifest = host
        .files()
        .files()
        .import_file(path)
        .await
        .map_err(weft_file_host::Error::from)?;
    Ok(ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    })
}

async fn seed(host: &TroveHost, config: &Config, base: &Path) -> Result<Input> {
    let old_file = import(host, base.join("old-input"), OLD_BYTES).await?;
    let new_file = import(host, base.join("new-input"), NEW_BYTES).await?;
    let owner = host.files().owner();
    let created = owner
        .item_apply(ApplyItems {
            space: config.options().catalog.space.clone(),
            command_id: uuid::Uuid::now_v7().to_string(),
            expected_version: None,
            mutations: vec![
                ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "Mixed file".into(),
                    properties: Default::default(),
                    file: Some(old_file),
                },
                ItemMutation::Create {
                    temp_id: "destination".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                    title: "Destination".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    relation: weft_core::items::DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    temp_id: "file-edge".into(),
                    parent: ItemRef::Id(config.root_item_id.clone()),
                    child: ItemRef::Temp("file".into()),
                    name: OLD_NAME.into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    relation: weft_core::items::DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    temp_id: "destination-edge".into(),
                    parent: ItemRef::Id(config.root_item_id.clone()),
                    child: ItemRef::Temp("destination".into()),
                    name: DESTINATION.into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        })
        .await?;
    let item = created.created_items["file"].clone();
    owner
        .item_mark_local_ready(config.options().catalog.space, item.clone())
        .await?;
    let state = host
        .files()
        .platform()
        .item_state(&config.options().catalog.space)
        .await
        .map_err(weft_mount_catalog::CatalogError::from)
        .map_err(weft_file_host::Error::from)?;
    Ok(Input {
        item,
        edge: created.created_edges["file-edge"].clone(),
        destination: created.created_items["destination"].clone(),
        new_file,
        ready: CatalogCursor {
            epoch: state.epoch,
            through: state.change_head,
        },
    })
}

async fn await_seed(
    mounted: &MountHost,
    catalog: &CatalogStore,
    config: &Config,
    ready: &CatalogCursor,
) -> Result<()> {
    tokio::time::timeout(WAIT, async {
        loop {
            let cursor = catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?;
            if &cursor == ready
                && catalog
                    .pending(&config.mount_id, "", 1)
                    .await
                    .map_err(weft_file_host::Error::from)?
                    .is_empty()
            {
                eprintln!(
                    "P18_CALLBACK_MIXED {}",
                    serde_json::json!({
                        "stage": "seed_applied", "cursor_through": cursor.through,
                        "initial_publications_settled": true,
                    })
                );
                return Ok(());
            }
            tokio::select! {
                failure = mounted.wait_failure() => return Err(Error::from(failure)),
                _ = tokio::time::sleep(Duration::from_millis(10)) => {},
            }
        }
    })
    .await
    .map_err(|_| Error::Invalid("initial mounted publications did not settle"))?
}

async fn realized(catalog: &CatalogStore, config: &Config, item: &str) -> Result<Entry> {
    let rows = catalog
        .realized(&config.mount_id, Some(item), None, OccurrenceId(0), 2)
        .await
        .map_err(weft_file_host::Error::from)?;
    require(
        rows.len() == 1 && rows[0].present,
        "expected one actually realized entry",
    )?;
    Ok(rows[0].clone())
}

async fn fault(
    host: &TroveHost,
    mounted: &MountHost,
    observed: &Observed,
    config: &Config,
    listener: &transport::Listener,
    input: &Input,
    boundary: Boundary,
) -> Result<(Evidence, Entry, Entry, CatalogCursor)> {
    let catalog = CatalogStore::new(&host.files().platform());
    await_seed(mounted, &catalog, config, &input.ready).await?;
    let path = config.path.clone();
    tokio::task::spawn_blocking(move || {
        require(
            std::fs::read(path.join(OLD_NAME))? == OLD_BYTES,
            "initial mounted bytes differ",
        )?;
        require(
            std::fs::metadata(path.join(DESTINATION))?.is_dir(),
            "destination not realized",
        )
    })
    .await??;
    let old = realized(&catalog, config, &input.item).await?;
    let destination = realized(&catalog, config, &input.destination).await?;
    require(
        old.name == OLD_NAME
            && old.parent == OccurrenceId::ROOT
            && old.entry_id.as_deref() == Some(input.edge.as_str()),
        "initial occurrence differs",
    )?;
    let mut capture = observed.captured.subscribe();
    observed.armed.store(true, Ordering::SeqCst);
    host.files()
        .owner()
        .item_apply(ApplyItems {
            space: config.options().catalog.space.clone(),
            command_id: uuid::Uuid::now_v7().to_string(),
            expected_version: None,
            mutations: vec![
                ItemMutation::SetFile {
                    item: ItemRef::Id(input.item.clone()),
                    file: input.new_file.clone(),
                },
                ItemMutation::MoveEdge {
                    edge_id: input.edge.clone(),
                    parent: ItemRef::Id(input.destination.clone()),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::SetEdgeName {
                    edge_id: input.edge.clone(),
                    name: NEW_NAME.into(),
                },
            ],
        })
        .await?;
    host.files()
        .owner()
        .item_mark_local_ready(config.options().catalog.space, input.item.clone())
        .await?;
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
    let captured = tokio::time::timeout(WAIT, capture.wait_for(Option::is_some))
        .await
        .map_err(|_| Error::Invalid("mixed Rename did not reach its delivery barrier"))?
        .map_err(|_| Error::Invalid("mixed delivery observer closed"))?
        .clone()
        .ok_or(Error::Invalid("mixed delivery absent"))?;
    let operation = &captured.begin.ticket.operation_id;
    let staged = catalog
        .staging(&config.mount_id, operation)
        .await
        .map_err(weft_file_host::Error::from)?
        .ok_or(Error::Invalid("mixed stage absent"))?;
    let before = catalog
        .cursor(&config.mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    require(
        before.epoch == target.epoch && before.through < target.through,
        "mixed fault cursor already acknowledged the current graph update",
    )?;
    let PublicationChange::Put {
        expected: Some(expected),
        desired,
        ..
    } = &staged.publication.intent.change
    else {
        return Err(Error::Invalid("mixed callback was not a replacement Put"));
    };
    let slot = staged
        .old_temporary
        .as_ref()
        .ok_or(Error::Invalid("mixed old slot absent"))?;
    require(
        staged.phase == boundary.phase()
            && staged.publication.receipt.is_none()
            && expected.occurrence_id == old.occurrence_id
            && staged.source.as_ref() == Some(&old)
            && desired.parent == destination.occurrence_id
            && desired.name == NEW_NAME
            && desired.file.as_ref() == Some(&input.new_file)
            && staged.temporary.file_id == old.file_id
            && staged.temporary.native_incarnation != old.native_incarnation
            && slot.file_id == old.file_id
            && slot.native_incarnation == old.native_incarnation,
        "mixed stage does not match the original file and exact new content",
    )?;
    let CallbackDelivery::Applied {
        entry: Some(entry),
        receipt: None,
        ..
    } = &captured.delivery
    else {
        return Err(Error::Invalid(
            "mixed callback did not produce an actual nonterminal Applied DTO",
        ));
    };
    let delivery_identity = match boundary {
        Boundary::Parked => slot,
        Boundary::Installed => &staged.temporary,
        _ => return Err(Error::Invalid("not a mixed fault boundary")),
    };
    require(
        entry.entry.occurrence_id == delivery_identity.occurrence_id.0
            && entry.entry.file_id == delivery_identity.file_id.0
            && entry.native_incarnation == delivery_identity.native_incarnation,
        "mixed DTO native identity differs from its stage",
    )?;
    let (process, session) = observed
        .process
        .get()
        .ok_or(Error::Invalid("mixed Bootstrap absent"))?;
    require(
        session == &captured.begin.session
            && observed.completions.load(Ordering::SeqCst) == 0
            && !observed.changed_payload.load(Ordering::SeqCst),
        "mixed reply escaped or changed",
    )?;
    exclusive_mount(Some((&config.path, &listener.resource))).await?;
    require(
        extension_process_identity(process.pid, process.launch_nonce.clone())? == *process,
        "mixed extension identity changed before fault",
    )?;
    eprintln!(
        "P18_CALLBACK_MIXED {}",
        serde_json::json!({
            "stage": "before_process_fault", "phase": boundary.label(), "exact_begin": true,
            "two_slots": true, "mixed_content_parent_name": true, "same_file_id": true,
            "new_incarnation": true, "receipt": false, "complete_count": 0,
            "cursor_before": before.through, "intent_through": staged.publication.intent.cursor.through,
            "mutation_through": target.through,
        })
    );
    let mut signal = tokio::process::Command::new("/bin/kill");
    signal.args(["-KILL", &process.pid.to_string()]);
    command::run(signal, None)
        .await?
        .success("contract-mixed-extension-fault")?;
    let failure = tokio::time::timeout(WAIT, mounted.wait_failure())
        .await
        .map_err(|_| Error::Invalid("mixed extension exit did not become an owned failure"))?;
    let after = catalog
        .staging(&config.mount_id, operation)
        .await
        .map_err(weft_file_host::Error::from)?
        .ok_or(Error::Invalid("mixed fault lost its stage"))?;
    let cursor = catalog
        .cursor(&config.mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    Ok((
        Evidence {
            captured,
            before,
            staged,
            after,
            cursor,
            failure,
            process: process.clone(),
        },
        old,
        destination,
        target,
    ))
}

async fn fixture(boundary: Boundary) -> Fixture {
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
    let input = match seed(&host, &config, &base).await {
        Ok(input) => input,
        Err(error) => {
            let error = Error::combine::<Input>(Err(error), host.close().await)
                .err()
                .unwrap();
            panic!("mixed seed failed: {error:?}");
        }
    };
    let directory = filesystem::Directory::prepare(path.clone(), host.files().root().into())
        .await
        .unwrap();
    let mounted = host
        .files()
        .initialize_mount(config.options())
        .await
        .unwrap();
    let observed = Observed::new(mounted.clone(), boundary);
    let listener = transport::Listener::start(observed.clone(), &config.mount_id)
        .await
        .unwrap();
    let result = async {
        directory.recheck().await?;
        filesystem::require_unmounted(&path).await?;
        filesystem::mount(&path, &listener.resource, CancellationToken::new()).await?;
        filesystem::require_owned(&path, &listener.resource).await?;
        mounted.attach_mounted(path.clone()).await?;
        fault(
            &host, &mounted, &observed, &config, &listener, &input, boundary,
        )
        .await
    }
    .await;
    observed.release.cancel();
    let prepared = mounted.prepare_unmount().await;
    let unmounted = filesystem::unmount_owned(&path, &listener.resource).await;
    let closed = mounted.close().await;
    let repeated = mounted.close().await;
    let listener_closed = listener.close().await;
    let host_closed = host.close().await;
    let gone = filesystem::require_unmounted(&path).await;
    let reopened = TroveHost::open(library(&root)).await;
    let durable = if let Ok(reopened) = &reopened {
        let catalog = CatalogStore::new(&reopened.files().platform());
        let stage = match &result {
            Ok((e, _, _, _)) => {
                catalog
                    .staging(&config.mount_id, &e.after.publication.intent.operation_id)
                    .await
            }
            Err(_) => Ok(None),
        };
        let close = reopened.close().await;
        Some((stage, close))
    } else {
        None
    };
    eprintln!(
        "P18_CALLBACK_MIXED {}",
        serde_json::json!({
            "stage": "fault_owned_closed", "phase": boundary.label(),
            "prepared_failed": prepared.is_err(), "closed_failed": closed.is_err(),
            "repeated_failed": repeated.is_err(), "owner_failed": host_closed.is_err(),
            "ordinary_unmount": unmounted.is_ok(), "listener_closed": listener_closed.is_ok(),
            "mount_absent": gone.is_ok(), "library_reopened": reopened.is_ok(),
            "reopened_close": durable.as_ref().is_some_and(|(_, close)| close.is_ok()),
        })
    );
    let (evidence, old, destination, target) = result.unwrap();
    assert!(reply_lost(&evidence.failure));
    assert!(prepared.as_ref().is_err_and(reply_lost));
    assert!(closed.as_ref().is_err_and(reply_lost));
    assert!(repeated.as_ref().is_err_and(reply_lost));
    assert!(
        closed
            .as_ref()
            .is_err_and(|e| retains_first(&evidence.failure, e))
    );
    assert!(
        repeated
            .as_ref()
            .is_err_and(|e| retains_first(&evidence.failure, e))
    );
    assert!(host_closed.is_err());
    unmounted.unwrap();
    listener_closed.unwrap();
    gone.unwrap();
    assert!(
        extension_process_identity(evidence.process.pid, evidence.process.launch_nonce).is_err()
    );
    assert_eq!(observed.completions.load(Ordering::SeqCst), 0);
    assert!(!observed.changed_payload.load(Ordering::SeqCst));
    assert_eq!(evidence.staged, evidence.after);
    assert_eq!(evidence.before, evidence.cursor);
    assert_eq!(evidence.cursor.epoch, target.epoch);
    assert!(evidence.cursor.through < target.through);
    let (stage, close) = durable.unwrap();
    assert_eq!(stage.unwrap(), Some(evidence.after.clone()));
    close.unwrap();
    exclusive_mount(None).await.unwrap();
    eprintln!(
        "P18_CALLBACK_MIXED {}",
        serde_json::json!({
            "stage": "fault_verified", "phase": boundary.label(), "reply_lost": true,
            "first_cause_retained": true, "complete_count": 0, "receipt": false,
            "stage_retained": true, "cursor_advanced": false, "strict_reopen": true,
            "mount_absent": true,
        })
    );
    Fixture {
        _temporary: temporary,
        config,
        before: evidence.after,
        old,
        destination,
        new_file: input.new_file,
        target,
    }
}
