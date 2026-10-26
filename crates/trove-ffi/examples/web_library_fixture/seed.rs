use super::{
    Error, Result, check_stop, close_client, finish,
    input::{Input, MAX_SAFE_INTEGER, WORKSPACE},
};
use std::sync::Arc;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemMutationResult, ItemOrderTarget, ItemRef, Library,
};
use weft_core::{CancellationToken, client::Client, items::GetItem, service::Owner};

pub struct Seed {
    pub folder: String,
    pub item_id: String,
    pub original: ItemFile,
    pub replacement: ItemFile,
}

pub fn committed(result: &ItemMutationResult) -> Result<()> {
    if !result.receipt.durable || !result.receipt.applied {
        return Err(Error::new("Item 提交没有返回 durable/applied receipt"));
    }
    Ok(())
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
        let media = library
            .apply(
                "m12-web-media".into(),
                Some(created.state.applied_version),
                vec![
                    ItemMutation::Create {
                        temp_id: "media".into(),
                        kind: ItemContentKind::File,
                        types: Vec::new(),
                        title: "Library media original video".into(),
                        properties: Default::default(),
                        file: Some(original.clone()),
                    },
                    ItemMutation::Link {
                        relation: weft_core::items::DIRECTORY_RELATION.into(),
                        types: Vec::new(),
                        temp_id: "media-entry".into(),
                        parent: ItemRef::Id(folder.clone()),
                        child: ItemRef::Temp("media".into()),
                        name: "Library media original video".into(),
                        properties: Default::default(),
                        order: ItemOrderTarget::End,
                    },
                ],
            )
            .await
            .map_err(|_| Error::new("真实媒体 Item/Entry 创建失败"))?;
        committed(&media)?;
        let item_id = media
            .created_items
            .get("media")
            .cloned()
            .ok_or_else(|| Error::new("提交未返回媒体 Item"))?;
        Ok(Seed {
            folder,
            item_id,
            original,
            replacement,
        })
    }
    .await;
    finish(result, close_client(&client).await)
}

pub async fn verify(client: &Client, seed: &Seed) -> Result<()> {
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
    for file in [&seed.original, &seed.replacement] {
        let ticket = client
            .file_open_read(&file.hash, 60)
            .await
            .map_err(|_| Error::new("真实 FileService 无法签发版本票据"))?;
        if ticket.hash != file.hash || ticket.size != file.size {
            return Err(Error::new("实际 ticket 版本不符"));
        }
    }
    Ok(())
}
