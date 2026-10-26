use super::*;

pub(super) struct Input {
    pub(super) item: String,
    pub(super) edge: String,
    pub(super) old_file: ItemFile,
    pub(super) new_file: ItemFile,
    pub(super) ready: CatalogCursor,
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

pub(super) async fn head(host: &TroveHost, config: &Config) -> Result<CatalogCursor> {
    let state = host
        .files()
        .platform()
        .item_state(&config.options().catalog.space)
        .await
        .map_err(weft_mount_catalog::CatalogError::from)
        .map_err(weft_file_host::Error::from)?;
    Ok(CatalogCursor {
        epoch: state.epoch,
        through: state.change_head,
    })
}

pub(super) async fn seed(host: &TroveHost, config: &Config, base: &Path) -> Result<Input> {
    let old_file = import(host, base.join("old-input"), OLD_BYTES).await?;
    let new_file = import(host, base.join("new-input"), NEW_BYTES).await?;
    let created = host
        .files()
        .owner()
        .item_apply(ApplyItems {
            space: config.options().catalog.space,
            command_id: uuid::Uuid::new_v4().to_string(),
            expected_version: None,
            mutations: vec![
                ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "Obsolete callback".into(),
                    properties: Default::default(),
                    file: Some(old_file.clone()),
                },
                ItemMutation::Link {
                    relation: weft_core::items::DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    temp_id: "edge".into(),
                    parent: ItemRef::Id(config.root_item_id.clone()),
                    child: ItemRef::Temp("file".into()),
                    name: OLD_NAME.into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        })
        .await?;
    let item = created.created_items["file"].clone();
    host.files()
        .owner()
        .item_mark_local_ready(config.options().catalog.space, item.clone())
        .await?;
    Ok(Input {
        item,
        edge: created.created_edges["edge"].clone(),
        old_file,
        new_file,
        ready: head(host, config).await?,
    })
}

pub(super) async fn apply(host: &TroveHost, config: &Config, mutation: ItemMutation) -> Result<()> {
    host.files()
        .owner()
        .item_apply(ApplyItems {
            space: config.options().catalog.space,
            command_id: uuid::Uuid::new_v4().to_string(),
            expected_version: None,
            mutations: vec![mutation],
        })
        .await?;
    Ok(())
}

pub(super) async fn await_seed(
    mounted: &MountHost,
    catalog: &CatalogStore,
    config: &Config,
    input: &Input,
) -> Result<Entry> {
    tokio::time::timeout(WAIT, async {
        loop {
            if catalog
                .cursor(&config.mount_id)
                .await
                .map_err(weft_file_host::Error::from)?
                == input.ready
                && catalog
                    .pending(&config.mount_id, "", 1)
                    .await
                    .map_err(weft_file_host::Error::from)?
                    .is_empty()
            {
                break;
            }
            tokio::select! {
                failure = mounted.wait_failure() => return Err(Error::from(failure)),
                _ = tokio::time::sleep(Duration::from_millis(10)) => {},
            }
        }
        Ok::<_, Error>(())
    })
    .await
    .map_err(|_| Error::Invalid("obsolete seed publications did not settle"))??;
    let rows = catalog
        .realized(
            &config.mount_id,
            Some(&input.item),
            None,
            OccurrenceId(0),
            2,
        )
        .await
        .map_err(weft_file_host::Error::from)?;
    require(
        rows.len() == 1
            && rows[0].present
            && rows[0].kind == EntryKind::File
            && rows[0].parent == OccurrenceId::ROOT
            && rows[0].name == OLD_NAME
            && rows[0].entry_id.as_deref() == Some(input.edge.as_str())
            && rows[0].canonical_item_id == input.item
            && rows[0].file.as_ref() == Some(&input.old_file),
        "obsolete seed does not have one exact realized file",
    )?;
    let path = config.path.join(OLD_NAME);
    let inode = rows[0].file_id.0;
    tokio::task::spawn_blocking(move || {
        require(
            std::fs::read(&path)? == OLD_BYTES && std::fs::metadata(&path)?.ino() == inode,
            "obsolete seed mounted bytes or inode differ",
        )
    })
    .await??;
    Ok(rows[0].clone())
}
