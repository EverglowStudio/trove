//! Stable Library commands and exact source-to-Work audits; no importer tables.
use super::{
    Failure, Result, digest, elapsed_ns,
    source::{Entity, IMPORT_PAGE, Record, Source},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use trove_core::library::{
    Library,
    catalog::{
        self, CATALOG_TYPE, EXTERNAL_ID_PROPERTY, ExternalId, WORK_TYPE,
        facts::{MEDIA_KIND, SOURCE_KEY, SOURCE_PROVIDER},
    },
};
use trove_host::{Config, TroveHost};
use weft_core::{client::Client, items::*, service::Owner};

pub const RATING: &str = "stash:rating100";
pub const FILES: &str = "stash:files";
const MARKER: &str = "stash-import.json";
const FORMAT: &str = "stash-schema45-v1";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Marker {
    format: String,
    snapshot_sha256: String,
    pub workspace: String,
}

pub fn config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: "off".into(),
            ingest: weft_ingest::Config {
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(300),
                max_staging_bytes: 64 * 1024 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

pub async fn open_target(
    root: &Path,
    source: &Source,
    allow_create: bool,
) -> Result<(Arc<TroveHost>, Marker)> {
    source.check()?;
    if !root.is_absolute() {
        return Err(Failure("absolute_target_required"));
    }
    let exists = match fs::symlink_metadata(root) {
        Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        _ => return Err(Failure("target_directory")),
    };
    if exists {
        let path = root.join(MARKER);
        let metadata = super::source::regular(&path).map_err(|_| Failure("target_marker"))?;
        if metadata.len() > 4096 {
            return Err(Failure("target_marker"));
        }
        let mut data = Vec::new();
        File::open(path)
            .and_then(|file| file.take(4097).read_to_end(&mut data))
            .map_err(|_| Failure("target_marker"))?;
        let marker: Marker = serde_json::from_slice(&data).map_err(|_| Failure("target_marker"))?;
        if marker.format != FORMAT
            || marker.snapshot_sha256 != source.snapshot()
            || marker.workspace != workspace(source)
        {
            return Err(Failure("source_binding_mismatch"));
        }
        let host = TroveHost::open(config(root))
            .await
            .map_err(|_| Failure("host_open"))?;
        Ok((host, marker))
    } else {
        if !allow_create {
            return Err(Failure("target_missing"));
        }
        let marker = Marker {
            format: FORMAT.into(),
            snapshot_sha256: source.snapshot().into(),
            workspace: workspace(source),
        };
        let host = TroveHost::initialize(config(root))
            .await
            .map_err(|_| Failure("host_initialize"))?;
        let result = (|| {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(root.join(MARKER))
                .map_err(|_| Failure("target_marker"))?;
            let bytes = serde_json::to_vec(&marker).map_err(|_| Failure("encode"))?;
            file.write_all(&bytes)
                .and_then(|()| file.sync_all())
                .map_err(|_| Failure("target_marker"))?;
            File::open(root)
                .and_then(|file| file.sync_all())
                .map_err(|_| Failure("target_marker"))
        })();
        if let Err(error) = result {
            return match host.close().await {
                Ok(()) => Err(error),
                Err(_) => Err(Failure("target_marker_and_host_close")),
            };
        }
        Ok((host, marker))
    }
}

fn workspace(source: &Source) -> String {
    format!("stash-{}", source.snapshot())
}
pub fn external(source: &Source, record: &Record) -> ExternalId {
    ExternalId {
        namespace: format!("stash:{}", source.snapshot()),
        value: record.key(),
    }
}

pub fn mutation(source: &Source, record: &Record) -> Result<ItemMutation> {
    let title = record.title.clone().unwrap_or_default();
    if title.len() > MAX_ITEM_TITLE_BYTES || title.contains('\0') {
        return Err(Failure("source_title_capacity"));
    }
    let mut properties: ItemProperties = [
        (MEDIA_KIND.into(), json!(record.entity.media_kind())),
        (SOURCE_PROVIDER.into(), json!("stash")),
        (SOURCE_KEY.into(), json!(record.key())),
    ]
    .into();
    if let Some(rating) = record.rating {
        properties.insert(RATING.into(), json!(rating));
    }
    if record.entity == Entity::Scene {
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
                    format!("{FORMAT}:{}:{}", entity.table(), records[0].id),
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
    for entity in Entity::ALL {
        let mut after = 0;
        loop {
            let page = source.page(entity, after, IMPORT_PAGE).await?;
            if page.is_empty() {
                break;
            }
            for record in &page {
                rated += u64::from(record.rating.is_some());
                file_links += record.files.len() as u64;
                if entity == Entity::Scene && record.rating.is_some_and(|rating| rating >= 60) {
                    video_source.insert(record.id, record.rating.ok_or(Failure("source_rating"))?);
                }
                let ItemMutation::Create {
                    title, properties, ..
                } = mutation(source, record)?
                else {
                    return Err(Failure("record_mapping"));
                };
                if expected.insert(record.key(), (title, properties)).is_some() {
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
    let mut after = String::new();
    let paths = [
        MEDIA_KIND,
        SOURCE_PROVIDER,
        SOURCE_KEY,
        EXTERNAL_ID_PROPERTY,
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
                    predicate: Default::default(),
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
    let issues = library
        .schema_issues(String::new(), 1)
        .await
        .map_err(|_| Failure("audit_schema"))?;
    if !issues.entries.is_empty() || issues.has_more {
        return Err(Failure("audit_schema"));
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
            source_id_rating_sha256,
            metadata_sha256,
            pending: before.pending,
        },
        video_ratings,
    })
}
