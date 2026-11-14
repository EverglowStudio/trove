//! Final Gallery titles through the normal Library command contract.
use super::{
    Entity, Failure, IMPORT_PAGE, Library, Record, Result, Source, check_receipt, digest,
    elapsed_ns, external,
};
use serde::Serialize;
use std::{collections::BTreeMap, path::Path, time::Instant};
use trove_core::library::catalog::WORK_TYPE;
use weft_core::items::{
    Item, ItemContentKind, ItemMutation, ItemRef, ItemSpaceKey, ItemVersion, MAX_ITEM_MUTATIONS,
    MAX_ITEM_TITLE_BYTES,
};

pub fn resolved_title(record: &Record) -> Result<String> {
    let raw = record.title.as_deref().unwrap_or_default();
    if record.entity != Entity::Gallery || !raw.trim().is_empty() {
        if raw.len() > MAX_ITEM_TITLE_BYTES || raw.contains('\0') {
            return Err(Failure("source_title_capacity"));
        }
        return Ok(raw.to_owned());
    }
    // Use the direct Gallery–File association, not member archives or file order.
    let mut primary = record.files.iter().filter(|file| file.primary);
    let file = primary
        .next()
        .ok_or(Failure("gallery_title_primary_missing"))?;
    if primary.next().is_some() {
        return Err(Failure("gallery_title_primary_ambiguous"));
    }
    let path = Path::new(&file.path);
    if file.zip_file_id.is_some()
        || file.folder_zip_file_id.is_some()
        || file.path.contains('\0')
        || !path
            .extension()
            .and_then(|value| value.to_str())
            .is_some_and(|value| value.eq_ignore_ascii_case("zip"))
    {
        return Err(Failure("gallery_title_primary_not_zip"));
    }
    let stem = path
        .file_stem()
        .and_then(|value| value.to_str())
        .ok_or(Failure("gallery_title_stem_invalid"))?;
    if stem.trim().is_empty() || stem.contains('\0') || stem.len() > MAX_ITEM_TITLE_BYTES {
        return Err(Failure("gallery_title_stem_invalid"));
    }
    Ok(stem.to_owned())
}

#[derive(Default, Serialize)]
pub struct TitleReport {
    pub galleries: u64,
    pub source_titles: u64,
    pub zip_titles: u64,
    pub already_desired: u64,
    pub updated: u64,
    pub commands: u64,
    pub items_before: u64,
    pub items_after: u64,
    pub edges_before: u64,
    pub edges_after: u64,
    pub gallery_metadata_before_sha256: String,
    pub gallery_metadata_after_sha256: String,
    pub metadata_without_titles_sha256: String,
    pub non_title_metadata_unchanged: bool,
    pub elapsed_ns: u64,
}

fn command_id(
    snapshot: &str,
    space: &ItemSpaceKey,
    expected_version: &Option<ItemVersion>,
    mutations: &[ItemMutation],
) -> Result<String> {
    // expected_version is part of ApplyItems' immutable payload, including on
    // retries. A newly planned version or different batch must get a new ID.
    Ok(format!(
        "stash-gallery-title-v1:{}",
        digest(&(snapshot, space, expected_version, mutations))?
    ))
}

fn without_titles(mut items: BTreeMap<String, Item>) -> BTreeMap<String, Item> {
    for item in items.values_mut() {
        item.summary.title.clear();
    }
    items
}

pub async fn repair_titles(source: &Source, library: &Library) -> Result<TitleReport> {
    let started = Instant::now();
    source.check()?;
    let before = library.state().await.map_err(|_| Failure("title_state"))?;
    if before.pending != 0 {
        return Err(Failure("title_pending"));
    }
    let mut report = TitleReport {
        items_before: before.item_count,
        edges_before: before.edge_count,
        ..TitleReport::default()
    };
    let mut old_items = BTreeMap::new();
    let mut expected_items = BTreeMap::new();
    let mut mutations = Vec::new();
    let mut after = 0;
    loop {
        let page = source.page(Entity::Gallery, after, IMPORT_PAGE).await?;
        if page.is_empty() {
            break;
        }
        for record in &page {
            let title = resolved_title(record)?;
            report.galleries += 1;
            if record
                .title
                .as_deref()
                .is_some_and(|value| !value.trim().is_empty())
            {
                report.source_titles += 1;
            } else {
                report.zip_titles += 1;
            }
            let found = library
                .catalog()
                .lookup(
                    Some(WORK_TYPE.into()),
                    external(source, record),
                    String::new(),
                    2,
                )
                .await
                .map_err(|_| Failure("title_work_lookup"))?;
            if found.entries.len() != 1 || found.has_more {
                return Err(Failure("title_work_missing_or_ambiguous"));
            }
            let item = library
                .get(found.entries[0].item.id.clone())
                .await
                .map_err(|_| Failure("title_work_read"))?;
            if item.summary != found.entries[0].item
                || !item.summary.alive
                || item.summary.kind != ItemContentKind::Metadata
                || item.summary.file.is_some()
            {
                return Err(Failure("title_work_mismatch"));
            }
            if item.summary.title == title {
                report.already_desired += 1;
            } else if item.summary.title.trim().is_empty() {
                mutations.push(ItemMutation::SetTitle {
                    item: ItemRef::Id(item.summary.id.clone()),
                    title: title.clone(),
                });
            } else {
                // Complete the preflight before any write; a user's nonblank
                // title never becomes a repair candidate, even on a retry.
                return Err(Failure("title_nonempty_conflict"));
            }
            old_items.insert(record.key(), item.clone());
            let mut expected = item;
            expected.summary.title = title;
            expected_items.insert(record.key(), expected);
        }
        after = page.last().ok_or(Failure("source_page"))?.id;
    }
    if library.state().await.map_err(|_| Failure("title_state"))? != before {
        return Err(Failure("title_state_changed"));
    }
    source.check()?;
    report.gallery_metadata_before_sha256 = digest(&old_items)?;
    report.metadata_without_titles_sha256 = digest(&without_titles(old_items))?;
    let mut state = before;
    for batch in mutations.chunks(MAX_ITEM_MUTATIONS) {
        let expected_version = Some(state.applied_version.clone());
        let id = command_id(
            source.snapshot(),
            &library.space(),
            &expected_version,
            batch,
        )?;
        let receipt = library
            .apply(id, expected_version, batch.to_vec())
            .await
            .map_err(|_| Failure("title_apply"))?;
        check_receipt(&receipt)?;
        if !receipt.created_items.is_empty() || !receipt.created_edges.is_empty() {
            return Err(Failure("title_receipt"));
        }
        state = receipt.state;
        report.updated += batch.len() as u64;
        report.commands += 1;
    }
    let mut actual_items = BTreeMap::new();
    for (key, expected) in &expected_items {
        let actual = library
            .get(expected.summary.id.clone())
            .await
            .map_err(|_| Failure("title_work_read"))?;
        if actual != *expected {
            return Err(Failure("title_metadata_changed"));
        }
        actual_items.insert(key.clone(), actual);
    }
    if library.state().await.map_err(|_| Failure("title_state"))? != state {
        return Err(Failure("title_state_changed"));
    }
    report.items_after = state.item_count;
    report.edges_after = state.edge_count;
    if report.items_before != report.items_after
        || report.edges_before != report.edges_after
        || state.pending != 0
    {
        return Err(Failure("title_counts_changed"));
    }
    report.gallery_metadata_after_sha256 = digest(&actual_items)?;
    report.non_title_metadata_unchanged =
        report.metadata_without_titles_sha256 == digest(&without_titles(actual_items))?;
    if !report.non_title_metadata_unchanged {
        return Err(Failure("title_metadata_changed"));
    }
    source.check()?;
    report.elapsed_ns = elapsed_ns(started);
    Ok(report)
}

#[cfg(test)]
#[path = "title_tests.rs"]
mod tests;
