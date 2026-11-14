//! Stable Library commands and exact source-to-Work audits; no importer tables.
use super::{
    Failure, Result, digest, elapsed_ns,
    source::{Entity, IMPORT_PAGE, Record, Source},
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Instant,
};
use trove_core::library::{
    Library,
    catalog::{
        self, CATALOG_TYPE, EXTERNAL_ID_PROPERTY, ExternalId, WORK_TYPE,
        facts::{MEDIA_KIND, SOURCE_KEY, SOURCE_PROVIDER},
    },
};
use weft_core::{client::Client, items::*, service::Owner};

#[path = "titles.rs"]
mod titles;
pub use titles::{TitleReport, repair_titles, resolved_title};

pub const RATING: &str = "stash:rating100";
pub const FILES: &str = "stash:files";
pub const SNAPSHOT: &str = "stash:snapshot";
use super::target::FORMAT;
pub use super::target::open_target;

pub fn external(source: &Source, record: &Record) -> ExternalId {
    ExternalId {
        namespace: format!("stash:{}", source.snapshot()),
        value: record.key(),
    }
}

pub fn mutation(source: &Source, record: &Record) -> Result<ItemMutation> {
    // Source Create receipts bind this exact raw payload. Final title resolution
    // is a separate SetTitle step shared by imports and explicit metadata repair.
    let title = record.title.clone().unwrap_or_default();
    if title.len() > MAX_ITEM_TITLE_BYTES || title.contains('\0') {
        return Err(Failure("source_title_capacity"));
    }
    let mut properties: ItemProperties = [
        (MEDIA_KIND.into(), json!(record.entity.media_kind())),
        (SOURCE_PROVIDER.into(), json!("stash")),
        (SOURCE_KEY.into(), json!(record.key())),
        (SNAPSHOT.into(), json!(source.snapshot())),
    ]
    .into();
    if let Some(rating) = record.rating {
        properties.insert(RATING.into(), json!(rating));
    }
    if matches!(record.entity, Entity::Scene | Entity::Gallery) {
        properties.insert(FILES.into(), json!(record.files));
    }
    let mutation = catalog::record_mutation(
        record.key(),
        catalog::Record {
            type_id: WORK_TYPE.into(),
            title,
            external_id: Some(external(source, record)),
            properties,
        },
    )
    .map_err(|_| Failure("record_mapping"))?;
    let ItemMutation::Create { properties, .. } = &mutation else {
        return Err(Failure("record_mapping"));
    };
    if serde_json::to_vec(properties)
        .map_err(|_| Failure("encode"))?
        .len()
        > MAX_ITEM_PROPERTIES_BYTES
    {
        return Err(Failure("work_properties_exceed_16k"));
    }
    Ok(mutation)
}

fn schema() -> Result<Vec<ItemMutation>> {
    let mut mutations = Vec::new();
    for (name, value_type, index) in [
        (RATING, ItemSchemaValueType::Integer, true),
        (FILES, ItemSchemaValueType::Array, false),
        (SNAPSHOT, ItemSchemaValueType::String, true),
    ] {
        let value = serde_json::to_value(ItemPropertyDefinition {
            name: name.into(),
            value_type,
            cardinality: ItemSchemaCardinality::One,
            ref_types: Vec::new(),
            value_index: index,
        })
        .map_err(|_| Failure("schema_encode"))?;
        mutations.push(ItemMutation::Create {
            temp_id: name.into(),
            kind: ItemContentKind::Metadata,
            types: vec![PROPERTY_SCHEMA_TYPE.into()],
            title: name.into(),
            properties: [(SCHEMA_DEFINITION_PROPERTY.into(), value.clone())].into(),
            file: None,
        });
        mutations.push(ItemMutation::EditProperties {
            item: ItemRef::Temp(name.into()),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: SCHEMA_DEFINITION_PROPERTY.into(),
                value: ItemPropertyValue::Atomic(value),
            }],
        });
    }
    Ok(mutations)
}

#[derive(Default, Serialize)]
pub struct ImportReport {
    pub created: u64,
    pub reused: u64,
    pub commands: u64,
    pub titles: TitleReport,
    pub elapsed_ns: u64,
}

pub async fn import(source: &Source, library: &Library) -> Result<ImportReport> {
    let started = Instant::now();
    let receipt = library
        .catalog()
        .initialize()
        .await
        .map_err(|_| Failure("catalog_initialize"))?;
    check_receipt(&receipt)?;
    let receipt = library
        .apply(format!("{FORMAT}:properties"), None, schema()?)
        .await
        .map_err(|_| Failure("schema_initialize"))?;
    check_receipt(&receipt)?;
    let mut report = ImportReport::default();
    for entity in Entity::ALL {
        let mut after = 0;
        loop {
            let records = source.page(entity, after, IMPORT_PAGE).await?;
            if records.is_empty() {
                break;
            }
            let mutations = records
                .iter()
                .map(|record| mutation(source, record))
                .collect::<Result<Vec<_>>>()?;
            // Fixed page boundaries belong to the mapping format, never CLI page size.
            // An unknown result is retried with this same snapshot, command and payload.
            let receipt = library
                .apply(
                    format!(
                        "{FORMAT}:{}:{}:{}",
                        source.snapshot(),
                        entity.table(),
                        records[0].id
                    ),
                    None,
                    mutations,
                )
                .await
                .map_err(|_| Failure("metadata_apply"))?;
            check_receipt(&receipt)?;
            if receipt.created_items.len() != records.len() {
                return Err(Failure("metadata_receipt"));
            }
            if receipt.receipt.duplicate {
                report.reused += records.len() as u64;
            } else {
                report.created += records.len() as u64;
            }
            report.commands += 1;
            after = records.last().ok_or(Failure("source_page"))?.id;
        }
    }
    report.titles = repair_titles(source, library).await?;
    source.check()?;
    report.elapsed_ns = elapsed_ns(started);
    Ok(report)
}
pub fn check_receipt(receipt: &ItemMutationResult) -> Result<()> {
    if !receipt.receipt.durable || !receipt.receipt.applied {
        return Err(Failure("nondurable_receipt"));
    }
    Ok(())
}

#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct AuditReport {
    pub works: u64,
    pub rated_works: u64,
    pub video_members: u64,
    pub scene_file_links: u64,
    pub gallery_file_links: u64,
    pub unrelated_schema_issues: u64,
    pub unrelated_schema_issues_sha256: String,
    pub source_id_rating_sha256: String,
    pub metadata_sha256: String,
    pub pending: u32,
}
pub struct Audit {
    pub report: AuditReport,
    pub video_ratings: BTreeMap<String, i64>,
}

pub async fn hydrate(
    client: &Client,
    library: &Library,
    ids: Vec<String>,
    paths: Vec<Vec<String>>,
    version: ItemReadVersion,
) -> Result<ItemPropertiesPage> {
    client
        .item_properties(ReadItemProperties {
            space: library.space(),
            request: ItemPropertyReadRequest {
                owners: ids
                    .into_iter()
                    .map(|id| ItemPropertyOwner::Item { id })
                    .collect(),
                paths,
                expected: version,
            },
        })
        .await
        .map_err(|_| Failure("properties_read"))
}

pub async fn audit(source: &Source, library: &Library, owner: &Arc<Owner>) -> Result<Audit> {
    let before = library.state().await.map_err(|_| Failure("audit_state"))?;
    if before.pending != 0 {
        return Err(Failure("audit_pending"));
    }
    let version = ItemReadVersion::from(&before);
    let client = Client::direct(owner.clone());
    let mut expected = BTreeMap::new();
    let mut video_source = BTreeMap::new();
    let mut rated = 0;
    let mut file_links = 0;
    let mut gallery_file_links = 0;
    for entity in Entity::ALL {
        let mut after = 0;
        loop {
            let page = source.page(entity, after, IMPORT_PAGE).await?;
            if page.is_empty() {
                break;
            }
            for record in &page {
                rated += u64::from(record.rating.is_some());
                match entity {
                    Entity::Scene => file_links += record.files.len() as u64,
                    Entity::Gallery => gallery_file_links += record.files.len() as u64,
                    Entity::Image => {}
                }
                if entity == Entity::Scene && record.rating.is_some_and(|rating| rating >= 60) {
                    video_source.insert(record.id, record.rating.ok_or(Failure("source_rating"))?);
                }
                let ItemMutation::Create { properties, .. } = mutation(source, record)? else {
                    return Err(Failure("record_mapping"));
                };
                if expected
                    .insert(record.key(), (resolved_title(record)?, properties))
                    .is_some()
                {
                    return Err(Failure("source_duplicate"));
                }
            }
            after = page.last().ok_or(Failure("source_page"))?.id;
        }
    }
    let metadata_sha256 = digest(&expected)?;
    let work_count = expected.len() as u64;
    let mut source_hash = sha2::Sha256::new();
    use sha2::Digest;
    for (id, rating) in &video_source {
        source_hash.update(format!("{id}:{rating}\n"));
    }
    let source_id_rating_sha256 = super::hex(&source_hash.finalize());
    let mut video_ratings = BTreeMap::new();
    let mut imported_ids = BTreeSet::new();
    let mut after = String::new();
    let paths = [
        MEDIA_KIND,
        SOURCE_PROVIDER,
        SOURCE_KEY,
        EXTERNAL_ID_PROPERTY,
        SNAPSHOT,
        RATING,
        FILES,
    ]
    .map(|path| vec![path.to_owned()])
    .to_vec();
    loop {
        let page = library
            .catalog()
            .works(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: snapshot_predicate(source.snapshot()),
                    order: Vec::new(),
                },
                after.clone(),
                128,
            )
            .await
            .map_err(|_| Failure("audit_query"))?;
        let properties = hydrate(
            &client,
            library,
            page.entries
                .iter()
                .map(|entry| entry.item.id.clone())
                .collect(),
            paths.clone(),
            version.clone(),
        )
        .await?;
        if properties.entries.len() != page.entries.len() || properties.version != version {
            return Err(Failure("audit_hydration"));
        }
        for (entry, properties) in page.entries.iter().zip(properties.entries) {
            imported_ids.insert(entry.item.id.clone());
            if properties.owner
                != (ItemPropertyOwner::Item {
                    id: entry.item.id.clone(),
                })
            {
                return Err(Failure("audit_owner"));
            }
            let mut actual = BTreeMap::new();
            for value in properties.values {
                if value.path.len() != 1 {
                    return Err(Failure("audit_property_path"));
                }
                if let Some(value_data) = value.value {
                    actual.insert(value.path[0].clone(), value_data);
                }
            }
            let key = actual
                .get(SOURCE_KEY)
                .and_then(Value::as_str)
                .ok_or(Failure("audit_source_identity"))?;
            let (title, expected_properties) = expected
                .remove(key)
                .ok_or(Failure("audit_extra_or_duplicate_work"))?;
            if entry.item.kind != ItemContentKind::Metadata
                || entry.item.file.is_some()
                || !entry.item.alive
                || !entry.item.types.iter().any(|kind| kind == CATALOG_TYPE)
                || entry.item.title != title
                || actual != expected_properties
            {
                return Err(Failure("audit_metadata_mismatch"));
            }
            if actual.get(MEDIA_KIND).and_then(Value::as_str) == Some("video") {
                if let Some(rating) = actual
                    .get(RATING)
                    .and_then(Value::as_i64)
                    .filter(|rating| *rating >= 60)
                {
                    if video_ratings
                        .insert(entry.item.id.clone(), rating)
                        .is_some()
                    {
                        return Err(Failure("audit_duplicate_work"));
                    }
                }
            }
        }
        if !page.has_more {
            break;
        }
        if page.through.is_empty() || page.through == after {
            return Err(Failure("audit_cursor"));
        }
        after = page.through;
    }
    if !expected.is_empty() || video_ratings.len() != video_source.len() {
        return Err(Failure("audit_missing_work"));
    }
    // Old unrelated schema issues remain evidence, not an admission failure for
    // a different source. New Stash definitions and selected Works must be valid.
    let mut unrelated_schema_issues = 0_u64;
    let mut issues_hash = sha2::Sha256::new();
    let mut after = String::new();
    loop {
        let issues = library
            .schema_issues(after.clone(), 128)
            .await
            .map_err(|_| Failure("audit_schema"))?;
        for issue in &issues.entries {
            if matches!(&issue.subject, ItemGraphRef::Item(id) if imported_ids.contains(id))
                || [RATING, FILES, SNAPSHOT].contains(&issue.schema_id.as_str())
            {
                return Err(Failure("audit_snapshot_schema"));
            }
            unrelated_schema_issues += 1;
            issues_hash.update(serde_json::to_vec(issue).map_err(|_| Failure("encode"))?);
            issues_hash.update(b"\n");
        }
        if !issues.has_more {
            break;
        }
        if issues.through.is_empty() || issues.through == after {
            return Err(Failure("audit_schema_cursor"));
        }
        after = issues.through;
    }
    if before != library.state().await.map_err(|_| Failure("audit_state"))? {
        return Err(Failure("audit_state_changed"));
    }
    source.check()?;
    Ok(Audit {
        report: AuditReport {
            works: work_count,
            rated_works: rated,
            video_members: video_ratings.len() as u64,
            scene_file_links: file_links,
            gallery_file_links,
            unrelated_schema_issues,
            unrelated_schema_issues_sha256: super::hex(&issues_hash.finalize()),
            source_id_rating_sha256,
            metadata_sha256,
            pending: before.pending,
        },
        video_ratings,
    })
}

/// Explicit generic indexed source restriction, shared by audits and saved views.
pub fn snapshot_predicate(snapshot: &str) -> ItemPredicate {
    ItemFilter {
        types: Vec::new(),
        properties: vec![ItemPropertyFilter {
            path: vec![SNAPSHOT.into()],
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::String(snapshot.into()),
        }],
    }
    .into()
}
