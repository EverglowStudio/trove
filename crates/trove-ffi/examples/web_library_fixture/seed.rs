use super::{
    Error, Result, check_stop, close_client, finish,
    input::{Input, MAX_SAFE_INTEGER, WORKSPACE},
};
use std::sync::Arc;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemMutationResult, ItemOrderTarget, ItemRef, Library,
};
use weft_core::{
    CancellationToken, ErrorCode,
    client::Client,
    items::{GetItem, LocalFileStatus},
    service::Owner,
};

pub struct Seed {
    pub folder: String,
    pub item_id: String,
    version_ids: [String; 2],
    pub original: ItemFile,
    pub replacement: ItemFile,
}

pub fn committed(result: &ItemMutationResult) -> Result<()> {
    if !result.receipt.durable || !result.receipt.applied {
        return Err(Error::new("Item 提交没有返回 durable/applied receipt"));
    }
    Ok(())
}

fn media_entry(key: &str, parent: &str, name: &str, file: &ItemFile) -> [ItemMutation; 2] {
    [
        ItemMutation::Create {
            temp_id: key.into(),
            kind: ItemContentKind::File,
            types: Vec::new(),
            title: name.into(),
            properties: Default::default(),
            file: Some(file.clone()),
        },
        ItemMutation::Link {
            relation: weft_core::items::DIRECTORY_RELATION.into(),
            types: Vec::new(),
            temp_id: format!("{key}-entry"),
            parent: ItemRef::Id(parent.into()),
            child: ItemRef::Temp(key.into()),
            name: name.into(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        },
    ]
}

pub async fn initialize(
    owner: &Arc<Owner>,
    config: &Input,
    stop: &CancellationToken,
) -> Result<Seed> {
    let files = owner.files().map_err(|_| Error::new("Owner CAS 不可用"))?;
    check_stop(stop)?;
    // Each future is held until the real managed import worker completes or drains cancellation.
    let original = files
        .import_file_cancellable(&config.original_path, stop.clone())
        .await
        .map_err(|_| Error::new("原片真实 CAS 导入失败或已取消"))?;
    check_stop(stop)?;
    let replacement = files
        .import_file_cancellable(&config.replacement_path, stop.clone())
        .await
        .map_err(|_| Error::new("替换版本真实 CAS 导入失败或已取消"))?;
    if original.hash == replacement.hash
        || original.size <= 8_388_608
        || original.size > MAX_SAFE_INTEGER
        || replacement.size == 0
        || replacement.size > MAX_SAFE_INTEGER
    {
        return Err(Error::new(
            "导入结果必须是两个不同 CAS 版本，且原片实际大于8MiB",
        ));
    }
    let original = ItemFile {
        hash: original.hash,
        size: original.size,
        media_type: config.media_type.clone(),
    };
    let replacement = ItemFile {
        hash: replacement.hash,
        size: replacement.size,
        media_type: config.media_type.clone(),
    };
    let client = Client::direct(owner.clone());
    let result = async {
        let library = Library::new(client.clone(), WORKSPACE);
        check_stop(stop)?;
        let roots = (0..65)
            .map(|index| ItemMutation::Create {
                temp_id: format!("root-{index}"),
                kind: ItemContentKind::Metadata,
                types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                title: format!("Library media folder {index:02}"),
                properties: Default::default(),
                file: None,
            })
            .collect();
        let created = library
            .apply("m12-web-roots".into(), None, roots)
            .await
            .map_err(|_| Error::new("65 个真实根目录创建失败"))?;
        committed(&created)?;
        check_stop(stop)?;
        let page = library
            .children(None, String::new(), 64)
            .await
            .map_err(|_| Error::new("真实根目录查询失败"))?;
        if page.entries.len() != 64 || !page.has_more || created.created_items.len() != 65 {
            return Err(Error::new("65 根目录分页事实不符"));
        }
        // Root ordering is by actual Item identity. Select a real first-page folder,
        // rather than relying on names or guessed/generated UUID ordering.
        let folder = page
            .entries
            .first()
            .filter(|entry| {
                entry.item.kind == ItemContentKind::Metadata
                    && entry
                        .item
                        .types
                        .iter()
                        .any(|t| t == weft_core::items::DIRECTORY_TYPE)
            })
            .map(|entry| entry.item.id.clone())
            .ok_or_else(|| Error::new("第一页没有真实 Folder"))?;
        check_stop(stop)?;
        // The selection changes version. Independent entries in another folder keep
        // both files readable for the pinned-playback test after each SetFile.
        let versions = &page.entries[1].item.id;
        let entries = [
            media_entry("media", &folder, "Library media original video", &original),
            media_entry("original", versions, "Original version", &original),
            media_entry("replacement", versions, "Replacement version", &replacement),
        ];
        let media = library
            .apply(
                "m12-web-media".into(),
                Some(created.state.applied_version),
                entries.into_iter().flatten().collect(),
            )
            .await
            .map_err(|_| Error::new("真实媒体 Item/Entry 创建失败"))?;
        committed(&media)?;
        let id = |key: &str| {
            media
                .created_items
                .get(key)
                .cloned()
                .ok_or_else(|| Error::new("提交未返回媒体 Item"))
        };
        let item_id = id("media")?;
        let version_ids = [id("original")?, id("replacement")?];
        if version_ids.contains(&item_id) || version_ids[0] == version_ids[1] {
            return Err(Error::new("媒体版本需要独立 Item"));
        }
        Ok(Seed {
            folder,
            item_id,
            version_ids,
            original,
            replacement,
        })
    }
    .await;
    finish(result, close_client(&client).await)
}

pub async fn verify(client: &Client, owner: &Owner, seed: &Seed) -> Result<()> {
    let library = Library::new(client.clone(), WORKSPACE);
    let roots = library
        .children(None, String::new(), 64)
        .await
        .map_err(|_| Error::new("认证根目录读取失败"))?;
    if roots.entries.len() != 64
        || !roots.has_more
        || !roots
            .entries
            .iter()
            .any(|entry| entry.item.id == seed.folder)
    {
        return Err(Error::new("认证第一页与实际 seed 不一致"));
    }
    let tail = library
        .children(None, roots.through, 64)
        .await
        .map_err(|_| Error::new("认证第二页读取失败"))?;
    if tail.entries.len() != 1 || tail.has_more {
        return Err(Error::new("认证根目录总数不是65"));
    }
    let children = library
        .children(Some(seed.folder.clone()), String::new(), 64)
        .await
        .map_err(|_| Error::new("认证子目录读取失败"))?;
    if children.entries.len() != 1
        || children.entries[0].item.id != seed.item_id
        || children.has_more
    {
        return Err(Error::new("认证子目录与实际媒体不一致"));
    }
    let current = client
        .item_get_file_meta(GetItem {
            space: library.space(),
            item_id: seed.item_id.clone(),
        })
        .await
        .map_err(|_| Error::new("认证媒体 metadata 读取失败"))?;
    if current != seed.original {
        return Err(Error::new("认证媒体固定版本不符"));
    }
    // An imported CAS object and Item metadata alone must not grant read access.
    for file in [&seed.original, &seed.replacement] {
        if !matches!(
            client.file_open_read(&file.hash, 60).await,
            Err(error) if error.code == ErrorCode::PermissionDenied
        ) {
            return Err(Error::new("未就绪的媒体版本应拒绝读取"));
        }
    }
    for (id, file) in [
        (&seed.item_id, &seed.original),
        (&seed.version_ids[0], &seed.original),
        (&seed.version_ids[1], &seed.replacement),
    ] {
        let ready = owner
            .item_mark_local_ready(library.space(), id.clone())
            .await
            .map_err(|_| Error::new("媒体版本本地校验失败"))?;
        if ready.item_id != *id
            || ready.status != LocalFileStatus::Ready
            || ready.hash != file.hash
            || ready.verified_bytes != file.size
        {
            return Err(Error::new("本地文件状态与实际版本不符"));
        }
    }
    verify_ticket(client, &seed.original).await?;
    verify_ticket(client, &seed.replacement).await
}

pub(super) async fn verify_ticket(client: &Client, file: &ItemFile) -> Result<()> {
    let ticket = client
        .file_open_read(&file.hash, 60)
        .await
        .map_err(|_| Error::new("真实 FileService 无法为已发布版本签发票据"))?;
    if ticket.hash != file.hash || ticket.size != file.size {
        return Err(Error::new("实际 ticket 版本不符"));
    }
    Ok(())
}
