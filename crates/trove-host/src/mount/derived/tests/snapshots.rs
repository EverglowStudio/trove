use super::*;
use std::collections::BTreeMap;
use weft_mount_catalog::{CatalogStore, EntryKind};

#[derive(Debug, PartialEq, Eq)]
pub(super) struct TreeEntrySnapshot {
    pub(super) kind: EntryKind,
    pub(super) file: Option<ItemFile>,
    /// Semantic directory mtime when present (distinct from wall-clock compile time).
    pub(super) semantic_mtime_ns: Option<i64>,
}

/// Snapshot every directory and file under `root` in exact display order,
/// capturing semantic directory mtimes (strictly older than `compile_floor_ns`)
/// and canonical file payloads.
pub(super) async fn snapshot_tree(
    catalog: &CatalogStore,
    mount: &str,
    root: OccurrenceId,
    compile_floor_ns: i64,
) -> (Vec<String>, BTreeMap<String, TreeEntrySnapshot>) {
    let mut order = Vec::new();
    let mut entries = BTreeMap::new();
    let mut stack = vec![(String::new(), root)];
    while let Some((prefix, parent)) = stack.pop() {
        let mut after = String::new();
        let mut children = Vec::new();
        loop {
            let page = catalog.page(mount, parent, &after, 64).await.unwrap();
            children.extend(page.entries);
            if !page.has_more {
                break;
            }
            after = page.through;
        }
        for child in &children {
            let path = format!("{prefix}{}", child.name);
            order.push(path.clone());
            let semantic_mtime_ns = if child.kind == EntryKind::Directory {
                let attrs = catalog
                    .attributes_native(mount, child.occurrence_id, child.native_incarnation)
                    .await
                    .unwrap();
                (attrs.attributes.modify_time_ns < compile_floor_ns)
                    .then_some(attrs.attributes.modify_time_ns)
            } else {
                None
            };
            let prev = entries.insert(
                path,
                TreeEntrySnapshot {
                    kind: child.kind,
                    file: child.file.clone(),
                    semantic_mtime_ns,
                },
            );
            assert!(prev.is_none());
        }
        for child in children.into_iter().rev() {
            if child.kind == EntryKind::Directory {
                stack.push((format!("{prefix}{}/", child.name), child.occurrence_id));
            }
        }
    }
    (order, entries)
}

pub(super) fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64
}
