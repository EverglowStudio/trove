#![cfg(unix)]

use serde_json::{Map, json};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::Arc,
    time::Duration,
};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemQuery,
    ItemQueryScope, ItemReadVersion, ItemRef, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, ExternalId, FILE_TYPE, LOCATED_AT_RELATION, Record,
        SOURCE_LOCATION_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            self, IS_PREFERRED, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, SOURCE_PARENT_DIR,
            SOURCE_PROVIDER, SOURCE_REL_PATH, VARIANT_KEY,
        },
        projection::{
            PromotionOutcome, PromotionSourcePolicy, PublicationMetadata, PublishedFile,
            WorkMetadataPatch,
        },
        record_mutation,
    },
    views::{
        DirectoryKey, NativeRefreshPlan, ProviderViewSpec, QueryRegistry, ViewFootprint, ViewRef,
        Views, localize_native_refresh, presets,
    },
};
use trove_integration_protocol::{
    MIN_METADATA_RESPONSE_BYTES, MetadataCandidate, MetadataEntityKind, MetadataLookupAuthMode,
    MetadataLookupKey, MetadataLookupKeyKind, MetadataLookupStatus, MetadataProvenance,
    MetadataSourceTier, NormalizedMetadataAuthor, NormalizedMetadataPatch, NormalizedMetadataTag,
};
use trove_management::{
    Error, LocalPublicMetadataInput, MAX_LOCAL_COMPANION_BYTES, Management, ManagementStore,
    WorkPromotionOutcome, WorkPromotionRequest,
    api::*,
    enrichment::{
        AcceptThreshold, ApplyRequest, ApplyWorkOutcome, AuthScopeKey, ENRICHMENT_DB_FILENAME,
        ENRICHMENT_SCHEMA_VERSION, EnrichmentEngine, EnrichmentStore, FetchRequest,
        FieldRoutingPolicy, FixtureLookupEntry, FixtureMetadataLookup, ManualResolution,
        MetadataLookupProviderInfo, PreviewConflict, PreviewRequest, ResolveDecisionRequest,
        ScanRequest,
    },
    parse_local_public_metadata,
    recently_deleted::TrashScope,
    verify_local_observation_companion_hash,
};
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{Config, IngestRuntime};
use weft_plugin_host::Host;
use weft_storage::Store;

const WORKSPACE: &str = "synthetic.enrichment-contract";
const PROVIDER_A: &str = "trove.provider-a";
const PROVIDER_B: &str = "trove.provider-b";
const LEGACY_IMPORTER: &str = "trove.legacy-importer";

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn provider_a_view() -> ProviderViewSpec {
    serde_json::from_value(json!({
        "id": "provider-a",
        "short_code": "pa",
        "layout": "creator_flat"
    }))
    .unwrap()
}

struct TestHarness {
    owner: Arc<Owner>,
    platform: Arc<Store>,
    file_store: FileStore,
    files: Arc<ManagedFiles>,
    ingest: Arc<IngestRuntime>,
    host: Arc<Host>,
    logging: Arc<Logging>,
    management: Arc<Management>,
    enrichment_store: EnrichmentStore,
}

impl TestHarness {
    async fn open(root: &Path) -> Self {
        let db_url = format!("sqlite:{}", root.join("library.sqlite").display());
        let owner = Owner::open(&db_url).await.unwrap();
        let platform = Arc::new(Store::open(&db_url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let cas_dir = root.join("cas");
        let file_store = FileStore::open(&cas_dir).unwrap();
        let files = Arc::new(ManagedFiles::new(file_store.clone()));
        let host = Arc::new(Host::new());
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                files.clone(),
                root.join("staging"),
                Config {
                    provider_capacity: host.capacity(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(15),
                    max_staging_bytes: 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let logging = Arc::new(Logging::open(root.join("logs"), "info").unwrap());
        let management = Management::new(
            store,
            platform.clone(),
            ingest.clone(),
            host.clone(),
            None,
            logging.clone(),
        );
        let enrichment_store = EnrichmentStore::open_in_data_root(root).await.unwrap();
        let library = Library::local(owner.clone(), WORKSPACE);
        library.catalog().initialize().await.unwrap();
        Self {
            owner,
            platform,
            file_store,
            files,
            ingest,
            host,
            logging,
            management,
            enrichment_store,
        }
    }

    fn library(&self) -> Library {
        Library::local(self.owner.clone(), WORKSPACE)
    }

    async fn import_bytes(&self, root: &Path, name: &str, media_type: &str, bytes: &[u8]) -> ItemFile {
        let path = root.join(format!("{}-{name}", id()));
        std::fs::write(&path, bytes).unwrap();
        let manifest = self.files.import_file(&path).await.unwrap();
        ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: media_type.into(),
        }
    }

    async fn close(self) {
        self.enrichment_store.close().await.unwrap();
        self.management.close().await.unwrap();
        drop(self.management);
        drop(self.ingest);
        self.host.close().await.unwrap();
        self.owner.close().await.unwrap();
        self.files.close().await.unwrap();
        self.logging.close().await.unwrap();
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}

/// Build a valid uncompressed (Store) ZIP archive containing a single file entry.
/// Zero external crate dependencies; verified directly by `rc-zip` in `scan`.
fn build_store_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
    fn crc32(data: &[u8]) -> u32 {
        let mut crc = 0xffff_ffffu32;
        for &byte in data {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                let mask = (crc & 1).wrapping_neg();
                crc = (crc >> 1) ^ (0xedb8_8320 & mask);
            }
        }
        !crc
    }

    let mut out = Vec::new();
    let mut central = Vec::new();
    for (name, data) in entries {
        let offset = out.len() as u32;
        let name_bytes = name.as_bytes();
        let crc = crc32(data);
        let size = data.len() as u32;

        // Local file header
        out.extend_from_slice(&0x0403_4b50u32.to_le_bytes());
        out.extend_from_slice(&20u16.to_le_bytes()); // version needed
        out.extend_from_slice(&0u16.to_le_bytes()); // flags
        out.extend_from_slice(&0u16.to_le_bytes()); // method = Store
        out.extend_from_slice(&0u16.to_le_bytes()); // mod time
        out.extend_from_slice(&0u16.to_le_bytes()); // mod date
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&size.to_le_bytes());
        out.extend_from_slice(&size.to_le_bytes());
        out.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // extra len
        out.extend_from_slice(name_bytes);
        out.extend_from_slice(data);

        // Central directory header
        central.extend_from_slice(&0x0201_4b50u32.to_le_bytes());
        central.extend_from_slice(&20u16.to_le_bytes()); // version made by
        central.extend_from_slice(&20u16.to_le_bytes()); // version needed
        central.extend_from_slice(&0u16.to_le_bytes()); // flags
        central.extend_from_slice(&0u16.to_le_bytes()); // method = Store
        central.extend_from_slice(&0u16.to_le_bytes()); // mod time
        central.extend_from_slice(&0u16.to_le_bytes()); // mod date
        central.extend_from_slice(&crc.to_le_bytes());
        central.extend_from_slice(&size.to_le_bytes());
        central.extend_from_slice(&size.to_le_bytes());
        central.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
        central.extend_from_slice(&0u16.to_le_bytes()); // extra len
        central.extend_from_slice(&0u16.to_le_bytes()); // comment len
        central.extend_from_slice(&0u16.to_le_bytes()); // disk start
        central.extend_from_slice(&0u16.to_le_bytes()); // internal attrs
        central.extend_from_slice(&0u32.to_le_bytes()); // external attrs
        central.extend_from_slice(&offset.to_le_bytes());
        central.extend_from_slice(name_bytes);
    }

    let cd_offset = out.len() as u32;
    let cd_size = central.len() as u32;
    out.extend_from_slice(&central);

    // End of central directory record
    out.extend_from_slice(&0x0605_4b50u32.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes()); // disk num
    out.extend_from_slice(&0u16.to_le_bytes()); // cd start disk
    out.extend_from_slice(&(entries.len() as u16).to_le_bytes());
    out.extend_from_slice(&(entries.len() as u16).to_le_bytes());
    out.extend_from_slice(&cd_size.to_le_bytes());
    out.extend_from_slice(&cd_offset.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes()); // comment len
    out
}

struct SeededWork {
    work_id: String,
    artifact_ids: Vec<String>,
}

async fn seed_source_work(
    library: &Library,
    source_provider_slug: &str,
    work_namespace: &str,
    title: &str,
    work_props_extra: ItemProperties,
    artifacts: Vec<(&str, &str, &str, ItemFile)>, // (filename, kind, role, file)
) -> SeededWork {
    let mut work_props = ItemProperties::from([(
        SOURCE_PROVIDER.into(),
        source_provider_slug.into(),
    )]);
    for (k, v) in work_props_extra {
        work_props.insert(k, v);
    }
    let mut mutations = vec![
        record_mutation(
            "work".into(),
            Record {
                type_id: WORK_TYPE.into(),
                title: title.into(),
                external_id: Some(ExternalId {
                    namespace: work_namespace.into(),
                    value: format!("work:{}", id()),
                }),
                properties: work_props,
            },
        )
        .unwrap(),
    ];

    let mut art_temps = Vec::new();
    for (idx, (filename, kind, role, file)) in artifacts.into_iter().enumerate() {
        let art_t = format!("art-{idx}");
        let file_t = format!("file-{idx}");
        let loc_t = format!("loc-{idx}");
        art_temps.push(art_t.clone());
        mutations.push(
            record_mutation(
                art_t.clone(),
                Record {
                    type_id: ARTIFACT_TYPE.into(),
                    title: filename.into(),
                    external_id: Some(ExternalId {
                        namespace: work_namespace.into(),
                        value: format!("art:{}", id()),
                    }),
                    properties: [
                        (SOURCE_PROVIDER.into(), source_provider_slug.into()),
                        (MEDIA_KIND.into(), kind.into()),
                        (MEDIA_ROLE.into(), role.into()),
                        (MEDIA_MIME.into(), file.media_type.clone().into()),
                    ]
                    .into(),
                },
            )
            .unwrap(),
        );
        mutations.push(ItemMutation::Create {
            temp_id: file_t.clone(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: filename.into(),
            properties: Default::default(),
            file: Some(file),
        });
        mutations.push(
            record_mutation(
                loc_t.clone(),
                Record {
                    type_id: SOURCE_LOCATION_TYPE.into(),
                    title: filename.into(),
                    external_id: None,
                    properties: [
                        (SOURCE_PROVIDER.into(), source_provider_slug.into()),
                        (SOURCE_PARENT_DIR.into(), "imports".into()),
                        (SOURCE_REL_PATH.into(), format!("imports/{filename}").into()),
                    ]
                    .into(),
                },
            )
            .unwrap(),
        );
        mutations.push(ItemMutation::Link {
            temp_id: format!("wa-{idx}"),
            parent: ItemRef::Temp("work".into()),
            child: ItemRef::Temp(art_t.clone()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
        mutations.push(ItemMutation::Link {
            temp_id: format!("rep-{idx}"),
            parent: ItemRef::Temp(art_t.clone()),
            child: ItemRef::Temp(file_t),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: filename.into(),
            properties: [
                (VARIANT_KEY.into(), "original".into()),
                (IS_PREFERRED.into(), true.into()),
                (MEDIA_KIND.into(), kind.into()),
                (MEDIA_ROLE.into(), role.into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
        mutations.push(ItemMutation::Link {
            temp_id: format!("loc-edge-{idx}"),
            parent: ItemRef::Temp(art_t),
            child: ItemRef::Temp(loc_t),
            relation: LOCATED_AT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
    }

    let created = library.apply(id(), None, mutations).await.unwrap();
    SeededWork {
        work_id: created.created_items["work"].clone(),
        artifact_ids: art_temps
            .into_iter()
            .map(|t| created.created_items[&t].clone())
            .collect(),
    }
}

#[allow(clippy::too_many_arguments)]
async fn seed_canonical_work(
    library: &Library,
    provider: &str,
    work_value: &str,
    media_value: &str,
    title: &str,
    author_name: &str,
    published_at: &str,
    file: &ItemFile,
    filename: &str,
    view: Option<&ProviderViewSpec>,
) -> (String, String, String) {
    let file_id = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: filename.into(),
                properties: Default::default(),
                file: Some(file.clone()),
            }],
        )
        .await
        .unwrap()
        .created_items["file"]
        .clone();
    let meta = PublicationMetadata::parse(
        &serde_json::to_vec(&json!({
            "author": {
                "external_id": { "namespace": provider, "value": format!("creator:{author_name}") },
                "title": author_name,
                "role": "creator"
            },
            "work": {
                "external_id": { "namespace": provider, "value": work_value },
                "title": title,
                "published_at": published_at
            },
            "media": {
                "external_id": { "namespace": provider, "value": media_value },
                "name": filename,
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    library
        .catalog()
        .project_metadata(
            provider,
            PublishedFile {
                item_id: &file_id,
                file: Some(file),
                first_published_at_ms: Some(1_765_000_000_000),
                view,
                ..PublishedFile::default()
            },
            &meta,
        )
        .await
        .unwrap();
    let work_id = library
        .catalog()
        .lookup(
            Some(WORK_TYPE.into()),
            ExternalId {
                namespace: provider.into(),
                value: work_value.into(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let art_id = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work_id.clone(),
                    relation: WORK_ARTIFACT_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            8,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    (work_id, art_id, file_id)
}

fn provider_a_info(auth_mode: MetadataLookupAuthMode, max_batch_size: u32) -> MetadataLookupProviderInfo {
    MetadataLookupProviderInfo {
        provider_id: PROVIDER_A.into(),
        capability_version: 1,
        rule_version: "2026.12.10".into(),
        auth_mode,
        key_kinds: vec![
            MetadataLookupKeyKind::CanonicalExternalId,
            MetadataLookupKeyKind::Url,
            MetadataLookupKeyKind::ContentHash,
            MetadataLookupKeyKind::ReleaseCode,
            MetadataLookupKeyKind::TitleHints,
        ],
        max_batch_size,
        url_patterns: vec!["host:provider-a.example".into()],
    }
}

fn sample_candidate(
    provider_id: &str,
    canonical_ext_id: &str,
    matched_key: MetadataLookupKeyKind,
    tier: MetadataSourceTier,
    confidence_bps: u16,
    patch: NormalizedMetadataPatch,
) -> MetadataCandidate {
    MetadataCandidate {
        canonical_external_id: canonical_ext_id.into(),
        entity_kind: MetadataEntityKind::Work,
        confidence_bps,
        matched_key,
        source_tier: tier,
        provenance: MetadataProvenance {
            provider_id: provider_id.into(),
            endpoint_kind: "api".into(),
            fetched_at_ms: 1_765_000_000_000,
            canonical_url: Some(format!("https://provider-a.example/works/{canonical_ext_id}")),
            raw_ref: None,
        },
        metadata: patch,
        field_confidence_bps: BTreeMap::new(),
    }
}

// =============================================================================
// Contract 1: Independent EnrichmentStore alongside untouched ManagementStore v19
// =============================================================================
#[tokio::test]
async fn management_store_v19_remains_untouched_alongside_independent_enrichment_sqlite() {
    use sea_orm::{
        ConnectionTrait, Database,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };

    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;

    // Enrichment DB lives at `<data_root>/enrichment.sqlite` cleanly separated from `library.sqlite`.
    let enrich_db_path = dir.path().join(ENRICHMENT_DB_FILENAME);
    assert!(enrich_db_path.exists(), "enrichment.sqlite must be created under data_root");

    // Verify `library.sqlite` has schema_version == 19 and ZERO `trove_enrich_*` tables!
    let lib_conn = Database::connect(format!(
        "sqlite:{}?mode=ro",
        dir.path().join("library.sqlite").display()
    ))
    .await
    .unwrap();
    let mgmt_ver_query = Query::select()
        .column(Alias::new("schema_version"))
        .from(Alias::new("trove_management_metadata"))
        .and_where(Expr::col(Alias::new("id")).eq(1))
        .to_owned();
    let mgmt_ver: i32 = lib_conn
        .query_one(&mgmt_ver_query)
        .await
        .unwrap()
        .unwrap()
        .try_get("", "schema_version")
        .unwrap();
    assert_eq!(mgmt_ver, 19, "ManagementStore schema version MUST stay 19");

    let enrich_tables_query = Query::select()
        .column(Alias::new("name"))
        .from(Alias::new("sqlite_schema"))
        .and_where(Expr::col(Alias::new("type")).eq("table"))
        .and_where(Expr::col(Alias::new("name")).like("trove_enrich_%"))
        .order_by(Alias::new("name"), sea_orm::sea_query::Order::Asc)
        .to_owned();
    let enrich_tables_in_lib = lib_conn
        .query_all(&enrich_tables_query)
        .await
        .unwrap();
    assert!(
        enrich_tables_in_lib.is_empty(),
        "ManagementStore database must contain ZERO enrichment tables"
    );
    lib_conn.close().await.unwrap();

    // Verify `enrichment.sqlite` has schema_version == 1 and all 7 enrichment tables + metadata.
    let enrich_conn = Database::connect(format!(
        "sqlite:{}?mode=ro",
        enrich_db_path.display()
    ))
    .await
    .unwrap();
    let enrich_ver_query = Query::select()
        .column(Alias::new("schema_version"))
        .from(Alias::new("trove_enrich_metadata"))
        .and_where(Expr::col(Alias::new("id")).eq(1))
        .to_owned();
    let enrich_ver: i32 = enrich_conn
        .query_one(&enrich_ver_query)
        .await
        .unwrap()
        .unwrap()
        .try_get("", "schema_version")
        .unwrap();
    assert_eq!(enrich_ver, ENRICHMENT_SCHEMA_VERSION);
    let tables: Vec<String> = enrich_conn
        .query_all(&enrich_tables_query)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.try_get::<String>("", "name").unwrap())
        .collect();
    assert_eq!(
        tables,
        vec![
            "trove_enrich_apply_intent",
            "trove_enrich_candidate",
            "trove_enrich_decision",
            "trove_enrich_fetch_cache",
            "trove_enrich_field_owner",
            "trove_enrich_metadata",
            "trove_enrich_run",
            "trove_enrich_target",
        ]
    );
    enrich_conn.close().await.unwrap();

    // Reopen existing `enrichment.sqlite` cleanly without recreating.
    let reopened = EnrichmentStore::open_in_data_root(dir.path()).await.unwrap();
    reopened.close().await.unwrap();

    harness.close().await;

    // Offline verification of untouched `ManagementStore` v19 passes cleanly.
    let offline_conn = Database::connect(format!(
        "sqlite:{}?mode=ro",
        dir.path().join("library.sqlite").display()
    ))
    .await
    .unwrap();
    ManagementStore::check_offline(&offline_conn).await.unwrap();
    offline_conn.close().await.unwrap();
}

// =============================================================================
// Contract 2: `local_observation` 4 KiB ingestion, blake3 verification & fail-closed
// =============================================================================
#[tokio::test]
async fn local_observation_accepts_4kib_and_rejects_tampered_blake3_and_unknown_top_keys() {
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();

    let nfo_bytes = b"<movie><title>Verified NFO Title</title><plot>Verified NFO Plot</plot></movie>";
    let nfo_file = harness
        .import_bytes(dir.path(), "sample.nfo", "application/xml", nfo_bytes)
        .await;

    // 1. Valid payload > 1024 bytes and <= 4096 bytes succeeds.
    let payload = serde_json::to_vec(&json!({
        "companion": "metadata",
        "local_observation": {
            "schema_version": 1,
            "sidecar_format": "nfo",
            "sidecar_blake3": nfo_file.hash,
            "media_revision": "mtime:1234",
            "source_urls": ["https://provider-a.example/works/4042"],
            "download_client": "generic-dl",
            "downloaded_ms": 1_765_000_000_000_i64,
            "description": "d".repeat(1500)
        }
    }))
    .unwrap();
    assert!(payload.len() > 1024 && payload.len() <= MAX_LOCAL_COMPANION_BYTES);
    let parsed = parse_local_public_metadata(&payload).unwrap();
    let LocalPublicMetadataInput::Discovered {
        observation: Some(obs),
        ..
    } = parsed
    else {
        panic!("expected discovered local_observation");
    };
    verify_local_observation_companion_hash(&obs, &nfo_file.hash).unwrap();

    // 2. Tampered `sidecar_blake3` fails closed with Error::Evidence.
    let err = verify_local_observation_companion_hash(&obs, &"f".repeat(64)).unwrap_err();
    assert!(matches!(err, Error::Evidence(_)));

    // 3. Unknown top-level key fails closed.
    let bad_top = serde_json::to_vec(&json!({
        "local_observation": { "schema_version": 1, "sidecar_format": "nfo" },
        "rogue_key": 123
    }))
    .unwrap();
    assert!(parse_local_public_metadata(&bad_top).is_err());

    // 4. `scan` skips a companion sidecar blob when `local_observation.sidecar_blake3` does not match!
    let mut tampered_ext = Map::new();
    tampered_ext.insert(
        "local_observation".into(),
        json!({
            "schema_version": 1,
            "sidecar_format": "nfo",
            "sidecar_blake3": "a".repeat(64)
        }),
    );
    let media_file = harness
        .import_bytes(dir.path(), "sample.mp4", "video/mp4", b"video bytes")
        .await;
    let seeded = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Tampered Companion Work",
        ItemProperties::from([(facts::EXT_PROPERTY.into(), serde_json::Value::Object(tampered_ext))]),
        vec![
            ("sample.mp4", "video", "primary", media_file),
            ("sample.nfo", "document", "metadata", nfo_file),
        ],
    )
    .await;

    let engine = EnrichmentEngine::new(harness.enrichment_store.clone())
        .with_file_store(harness.file_store.clone());
    let scan = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![seeded.work_id],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(scan.skipped_tampered_sidecars, 1);
    assert_eq!(scan.sidecar_candidates, 0);

    harness.close().await;
}

// =============================================================================
// Contract 3a + 3b: Full scan -> fetch -> preview -> apply with sidecars,
// embedded ZIP ComicInfo.xml, `truncated`/`next_query_index` continuation,
// `auth_scope` isolation, and `covered_fields` superset check!
// =============================================================================
#[tokio::test]
async fn full_pipeline_sidecar_zip_continuation_and_fetch_cache_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();

    // Work 1: companion `.nfo` sidecar + `ext.clues` for provider-a lookup.
    let nfo_bytes = br#"<?xml version="1.0" encoding="UTF-8"?>
<movie>
  <title>NFO Fallback Title</title>
  <plot>Offline NFO summary text</plot>
  <tag>offline-tag</tag>
</movie>"#;
    let nfo_file = harness
        .import_bytes(dir.path(), "w1.nfo", "application/xml", nfo_bytes)
        .await;
    let media1 = harness
        .import_bytes(dir.path(), "w1.mp4", "video/mp4", b"media-one-bytes")
        .await;
    let w1 = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Raw Local W1",
        ItemProperties::from([(
            facts::EXT_PROPERTY.into(),
            json!({
                "clues": { "provider-a:work": "1001" },
                "local_observation": {
                    "schema_version": 1,
                    "sidecar_format": "nfo",
                    "sidecar_blake3": nfo_file.hash
                }
            }),
        )]),
        vec![
            ("w1.mp4", "video", "primary", media1),
            ("w1.nfo", "document", "metadata", nfo_file),
        ],
    )
    .await;

    // Work 2: embedded `ComicInfo.xml` inside a `.cbz` ZIP archive (zero disk extraction!).
    let comic_xml = br#"<?xml version="1.0" encoding="UTF-8"?>
<ComicInfo>
  <Title>Archive Comic Title</Title>
  <Summary>Embedded comic summary from zip</Summary>
  <Writer>Archive Author</Writer>
  <Genre>SciFi, Adventure</Genre>
</ComicInfo>"#;
    let cbz_bytes = build_store_zip(&[
        ("001.jpg", b"fake-jpeg-bytes"),
        ("ComicInfo.xml", comic_xml),
    ]);
    let cbz_file = harness
        .import_bytes(dir.path(), "w2.cbz", "application/zip", &cbz_bytes)
        .await;
    let w2 = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Raw Archive W2",
        ItemProperties::from([(
            facts::EXT_PROPERTY.into(),
            json!({ "clues": { "provider-a:work": "1002" } }),
        )]),
        vec![("w2.cbz", "archive", "primary", cbz_file)],
    )
    .await;

    // Work 3: third query in same batch so tight `max_response_bytes` forces `truncated` continuation!
    let media3 = harness
        .import_bytes(dir.path(), "w3.mp4", "video/mp4", b"media-three-bytes")
        .await;
    let w3 = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Raw Local W3",
        ItemProperties::from([(
            facts::EXT_PROPERTY.into(),
            json!({ "clues": { "provider-a:work": "1003" } }),
        )]),
        vec![("w3.mp4", "video", "primary", media3)],
    )
    .await;

    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(provider_a_info(MetadataLookupAuthMode::OptionalAccount, 20));
    // Force tight 16 KiB byte cap so 3 large-body entries MUST paginate via `truncated` + `next_query_index`!
    fixture.set_response_byte_cap_override(Some(MIN_METADATA_RESPONSE_BYTES));

    for (code, label) in [("work:1001", "One"), ("work:1002", "Two"), ("work:1003", "Three")] {
        let key = MetadataLookupKey::CanonicalExternalId {
            provider: "provider-a".into(),
            key: code.into(),
        };
        let big_body = format!("Long body for {label}. {}", "Narrative sentence. ".repeat(420));
        // Anonymous response
        fixture
            .insert_response(
                PROVIDER_A,
                Some(AuthScopeKey::Anonymous),
                &key,
                FixtureLookupEntry {
                    status: MetadataLookupStatus::Verified,
                    candidates: vec![sample_candidate(
                        PROVIDER_A,
                        code,
                        MetadataLookupKeyKind::CanonicalExternalId,
                        MetadataSourceTier::Official,
                        9_600,
                        NormalizedMetadataPatch {
                            title: Some(format!("Public Title {label}")),
                            summary: Some(format!("Public summary {label}")),
                            body_text: Some(big_body),
                            body_format: Some("markdown".into()),
                            tags: vec![NormalizedMetadataTag {
                                namespace: None,
                                key: format!("tag-{}", label.to_ascii_lowercase()),
                                display_name: Some(format!("Tag {label}")),
                                translated_name: None,
                                aliases: Vec::new(),
                            }],
                            authors: vec![NormalizedMetadataAuthor {
                                external_id: Some(format!("author-{label}")),
                                display_name: format!("Creator {label}"),
                                username: None,
                                role: "creator".into(),
                                aliases: Vec::new(),
                                source_url: None,
                                ext: None,
                            }],
                            ext: Some(json!({ "visibility_tier": "public" })),
                            ..Default::default()
                        },
                    )],
                    retry_after_ms: None,
                    auth_required: false,
                    diagnostic: None,
                },
            )
            .unwrap();
    }

    // Account A vs Account B differentiated responses on `work:1001` to prove strict auth_scope isolation!
    let key_1001 = MetadataLookupKey::CanonicalExternalId {
        provider: "provider-a".into(),
        key: "work:1001".into(),
    };
    let scope_a = AuthScopeKey::Account {
        library_id: WORKSPACE.into(),
        account_id: "acct-a".into(),
        credential_revision: 1,
    };
    let scope_b = AuthScopeKey::Account {
        library_id: WORKSPACE.into(),
        account_id: "acct-b".into(),
        credential_revision: 1,
    };
    fixture
        .insert_response(
            PROVIDER_A,
            Some(scope_a.clone()),
            &key_1001,
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:1001",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_800,
                    NormalizedMetadataPatch {
                        summary: Some("Account-A private summary".into()),
                        ext: Some(json!({ "account_marker": "acct-a" })),
                        ..Default::default()
                    },
                )],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();
    fixture
        .insert_response(
            PROVIDER_A,
            Some(scope_b.clone()),
            &key_1001,
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:1001",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_800,
                    NormalizedMetadataPatch {
                        summary: Some("Account-B private summary".into()),
                        ext: Some(json!({ "account_marker": "acct-b" })),
                        ..Default::default()
                    },
                )],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();

    let engine = EnrichmentEngine::new(harness.enrichment_store.clone())
        .with_lookup_backend(fixture.clone())
        .with_file_store(harness.file_store.clone());

    // 1. Scan (pure offline) picks up `.nfo` companion AND embedded `.cbz` `ComicInfo.xml`!
    let scan = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w1.work_id.clone(), w2.work_id.clone(), w3.work_id.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(scan.scanned_works, 3);
    assert_eq!(scan.sidecar_candidates, 1);
    assert_eq!(scan.archive_sidecar_candidates, 1);
    assert!(fixture.recorded_calls().is_empty(), "scan must make ZERO network calls");

    // 2. Fetch (anonymous) with tight response budget exercises `truncated` + `next_query_index` continuation!
    let fetch_anon = engine
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            requested_fields: Vec::new(), // wildcard "*"
            max_candidates: 4,
            max_response_bytes: Some(MIN_METADATA_RESPONSE_BYTES),
            short_circuit_settled_scalars: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        fetch_anon.continuations >= 1,
        "expected truncated continuation loop, got {fetch_anon:?}"
    );
    assert_eq!(fetch_anon.verified_entries, 3);
    assert_eq!(fetch_anon.cache_hits, 0);

    // 3. Re-fetch anonymous -> 100% cache hit, ZERO backend calls!
    fixture.clear_recorded_calls();
    let fetch_anon_cached = engine
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            requested_fields: vec!["summary".into()],
            max_candidates: 4,
            short_circuit_settled_scalars: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(fetch_anon_cached.cache_hits >= 3);
    assert_eq!(fetch_anon_cached.backend_calls, 0);

    // 4. Auth-scope isolation + narrow `covered_fields` miss vs superset hit on Account A vs Account B!
    let scan_iso = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w1.work_id.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Account A narrow fetch (`["summary"]`) MUST miss anonymous cache!
    fixture.clear_recorded_calls();
    let f_a_narrow = engine
        .fetch(FetchRequest {
            run_id: scan_iso.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            requested_fields: vec!["summary".into()],
            auth_scopes: BTreeMap::from([(PROVIDER_A.into(), scope_a.clone())]),
            max_candidates: 4,
            short_circuit_settled_scalars: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(f_a_narrow.cache_hits, 0);
    assert_eq!(f_a_narrow.backend_calls, 1);

    // Account A wide fetch (`["summary", "ext"]`) MUST miss narrow `["summary"]` cache!
    let f_a_wide = engine
        .fetch(FetchRequest {
            run_id: scan_iso.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            requested_fields: vec!["summary".into(), "ext".into()],
            auth_scopes: BTreeMap::from([(PROVIDER_A.into(), scope_a.clone())]),
            max_candidates: 4,
            short_circuit_settled_scalars: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(f_a_wide.cache_hits, 0);
    assert_eq!(f_a_wide.backend_calls, 1);

    // Account A subset fetch (`["ext"]`) MUST hit the wide `["ext", "summary"]` cache!
    let f_a_sub = engine
        .fetch(FetchRequest {
            run_id: scan_iso.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            requested_fields: vec!["ext".into()],
            auth_scopes: BTreeMap::from([(PROVIDER_A.into(), scope_a.clone())]),
            max_candidates: 4,
            short_circuit_settled_scalars: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(f_a_sub.cache_hits, 1);
    assert_eq!(f_a_sub.backend_calls, 0);

    // Account B fetch (`["ext"]`) MUST NOT hit Account A's cache!
    let f_b = engine
        .fetch(FetchRequest {
            run_id: scan_iso.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            requested_fields: vec!["ext".into()],
            auth_scopes: BTreeMap::from([(PROVIDER_A.into(), scope_b.clone())]),
            max_candidates: 4,
            short_circuit_settled_scalars: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(f_b.cache_hits, 0);
    assert_eq!(f_b.backend_calls, 1);

    // Verify Account B cached candidate carries `acct-b`, never `acct-a`!
    let hit_b = harness
        .enrichment_store
        .lookup_fetch_cache(
            PROVIDER_A,
            1,
            "2026.12.10",
            &scope_b,
            &serde_json::to_string(&key_1001).unwrap(),
            &["ext".into()],
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        hit_b.candidates[0].metadata.ext.as_ref().unwrap()["account_marker"],
        "acct-b"
    );

    // 5. Preview & Apply the anonymous run (pure_meta_only = false; note w1/w2/w3 are local works
    //    that get promoted cleanly to provider-a AND land metadata/body/tags!).
    let preview = engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(preview.conflicts.len(), 0);
    assert_eq!(preview.lane_b_promotions.len(), 3);

    let applied = engine
        .apply(
            &library,
            Some(&harness.management),
            ApplyRequest {
                run_id: scan.run_id.clone(),
                pure_meta_only: false,
                promotion_artifact_maps: BTreeMap::from([(
                    w1.work_id.clone(),
                    BTreeMap::from([
                        (w1.artifact_ids[0].clone(), "media:1001:primary".into()),
                        (w1.artifact_ids[1].clone(), "media:1001:nfo".into()),
                    ]),
                )]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(applied.promoted_works, 3);
    assert_eq!(applied.conflicted_works, 0);

    // Verify canonical work `work:1001` exists with landed Official title, body, and ext!
    let canon_1001 = library
        .catalog()
        .lookup(
            Some(WORK_TYPE.into()),
            ExternalId {
                namespace: PROVIDER_A.into(),
                value: "work:1001".into(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries;
    assert_eq!(canon_1001.len(), 1);
    let canon_work = library.get(canon_1001[0].item.id.clone()).await.unwrap();
    assert_eq!(canon_work.summary.title, "Public Title One");
    assert_eq!(
        canon_work.properties[facts::EXT_PROPERTY]["visibility_tier"],
        "public"
    );
    let body_text = library
        .catalog()
        .read_work_body_text(&canon_work.summary.id)
        .await
        .unwrap()
        .expect("long body must be persisted");
    assert!(body_text.starts_with("Long body for One."));

    harness.close().await;
}

// =============================================================================
// Contract 3c: Lane A pure-meta slow-batch packed via ChangeSummaryBudget
// guarantees `Some(ItemChangeSummary)` AND `ViewFootprint::matches_change_summary == false`
// AND `NativeRefreshPlan::Unchanged` across all preset views!
// =============================================================================
#[tokio::test]
async fn lane_a_pure_meta_slow_batch_preserves_bounded_summary_and_unchanged_views() {
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();
    let view = provider_a_view();

    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(provider_a_info(MetadataLookupAuthMode::Anonymous, 200));

    // Seed 35 canonical works so creating `trove:work_body` + `ext` + `summary` MUST split
    // across multiple `ChangeSummaryBudget` batches (each `work_body` create is ~400 bytes,
    // so 35 works exceeds the 10 KiB single-batch cap while every committed batch stays < 16 KiB!).
    let mut work_ids = Vec::new();
    for i in 0..35usize {
        let file = harness
            .import_bytes(
                dir.path(),
                &format!("clip-{i}.mp4"),
                "video/mp4",
                format!("video-bytes-{i}").as_bytes(),
            )
            .await;
        let work_val = format!("work:batch-{i}");
        let (work_id, _, _) = seed_canonical_work(
            &library,
            PROVIDER_A,
            &work_val,
            &format!("media:batch-{i}"),
            &format!("Batch Work {i}"),
            "Batch Creator",
            "2026-04-01T12:00:00Z",
            &file,
            &format!("clip-{i}.mp4"),
            Some(&view),
        )
        .await;
        work_ids.push(work_id);

        let key = MetadataLookupKey::CanonicalExternalId {
            provider: PROVIDER_A.into(),
            key: work_val.clone(),
        };
        let long_body = format!("Enriched body #{i}: {}", "Detail paragraph. ".repeat(160));
        fixture
            .insert_response(
                PROVIDER_A,
                Some(AuthScopeKey::Anonymous),
                &key,
                FixtureLookupEntry {
                    status: MetadataLookupStatus::Verified,
                    candidates: vec![sample_candidate(
                        PROVIDER_A,
                        &work_val,
                        MetadataLookupKeyKind::CanonicalExternalId,
                        MetadataSourceTier::Official,
                        9_500,
                        NormalizedMetadataPatch {
                            summary: Some(format!("Compact summary #{i}")),
                            body_text: Some(long_body),
                            body_format: Some("markdown".into()),
                            ext: Some(json!({ "batch_index": i, "enriched": true })),
                            ..Default::default()
                        },
                    )],
                    retry_after_ms: None,
                    auth_required: false,
                    diagnostic: None,
                },
            )
            .unwrap();
    }

    // Open all 3 preset views (`native`, `date-type`, `rated`) and compute their ViewFootprints.
    let views = library.views().unwrap();
    let native_plan = views
        .open(&ViewRef {
            id: presets::NATIVE_VIEW.into(),
            version: presets::VIEW_VERSION,
        })
        .await
        .unwrap();
    let date_plan = views
        .open(&ViewRef {
            id: presets::DATE_TYPE_VIEW.into(),
            version: presets::DATE_TYPE_VIEW_VERSION,
        })
        .await
        .unwrap();
    let (rated_def, _) = presets::rated_program().unwrap();
    let rated_reg = QueryRegistry::new(vec![presets::rated_query()]).unwrap();
    let rated_views = Views::new(&library, rated_reg, vec![rated_def.clone()]).unwrap();
    let rated_plan = rated_views.open(&rated_def.identity).await.unwrap();

    let native_fp = ViewFootprint::of(&native_plan, &native_plan.root).unwrap();
    let date_fp = ViewFootprint::of(&date_plan, &date_plan.root).unwrap();
    let rated_fp = ViewFootprint::of(&rated_plan, &rated_plan.root).unwrap();

    let engine = EnrichmentEngine::new(harness.enrichment_store.clone())
        .with_lookup_backend(fixture);

    let scan = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: work_ids.clone(),
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let preview = engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(preview.lane_a_pure_meta.len(), 35);
    assert!(preview.lane_b_view_fields.is_empty());
    assert!(preview.lane_b_promotions.is_empty());

    let v_before = ItemReadVersion::from(&library.state().await.unwrap());
    let applied = engine
        .apply(
            &library,
            None,
            ApplyRequest {
                run_id: scan.run_id.clone(),
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(applied.applied_works, 35);
    assert!(
        applied.lane_a_batches_committed >= 2,
        "35 work_body creations must be packed across multiple ChangeSummaryBudget batches, got {}",
        applied.lane_a_batches_committed
    );

    let v_after = ItemReadVersion::from(&library.state().await.unwrap());
    let space = library.space();
    let space_c = space.clone();
    let vb = v_before.clone();
    let va = v_after.clone();
    let page_summaries = harness
        .owner
        .storage(move |store| {
            Box::pin(async move {
                let mut cursor = vb;
                let mut pages = Vec::new();
                while cursor != va {
                    let page = store
                        .item_change_summary_page(&space_c, &cursor, &va)
                        .await
                        .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))?;
                    let Some(page) = page else {
                        panic!("ChangeSummaryBudget overflowed to None!");
                    };
                    assert_ne!(
                        page.through, cursor,
                        "paged change summary must make strictly forward progress"
                    );
                    cursor = page.through.clone();
                    pages.push(page);
                }
                assert!(!pages.is_empty());
                Ok(pages)
            })
        })
        .await
        .unwrap();

    for page in &page_summaries {
        assert!(
            !native_fp.matches_change_summary(&page.summary),
            "Lane A pure-meta must NOT match native ViewFootprint: {:?}",
            page.summary
        );
        assert!(
            !date_fp.matches_change_summary(&page.summary),
            "Lane A pure-meta must NOT match date-type ViewFootprint: {:?}",
            page.summary
        );
        assert!(
            !rated_fp.matches_change_summary(&page.summary),
            "Lane A pure-meta must NOT match rated ViewFootprint: {:?}",
            page.summary
        );

        let native_plan_c = native_plan.clone();
        let space_c = space.clone();
        let through_c = page.through.clone();
        let summary_c = page.summary.clone();
        let refresh = harness
            .owner
            .storage(move |store| {
                Box::pin(async move {
                    localize_native_refresh(
                        store,
                        &space_c,
                        &through_c,
                        &native_plan_c,
                        &native_plan_c.root,
                        &summary_c,
                        None,
                    )
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
                })
            })
            .await
            .unwrap();
        assert_eq!(refresh, NativeRefreshPlan::Unchanged);
    }

    harness.close().await;
}

// =============================================================================
// Contract 3d: Multi-source `Management::promote_work` across Local, GenericWebPage,
// LegacyImportShell — Branch 1, Branch 2, Branch 3 + metadata landing, canonical
// theft rejection, and ambiguous multi-artifact conflict!
// =============================================================================
#[tokio::test]
async fn multi_source_promote_work_covers_all_three_branches_and_safety_rejections() {
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();
    let view = provider_a_view();
    let policy = PromotionSourcePolicy::standard()
        .with_legacy_import_shell(LEGACY_IMPORTER)
        .unwrap();

    // --- 1. Branch 1: Deletion suppression NEVER revives a trashed canonical target ---
    let file_b1 = harness
        .import_bytes(dir.path(), "b1.mp4", "video/mp4", b"branch-1-bytes")
        .await;
    let (trashed_work_id, trashed_art_id, trashed_file_id) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:deleted-1",
        "media:deleted-1",
        "Trashed Canonical",
        "Author One",
        "2026-01-01T00:00:00Z",
        &file_b1,
        "b1.mp4",
        Some(&view),
    )
    .await;
    let binding_id = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: trashed_art_id.clone(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            8,
        )
        .await
        .unwrap()
        .entries[0]
        .edge
        .as_ref()
        .unwrap()
        .id
        .clone();
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    harness
        .management
        .delete_member(
            &scope,
            TrashMemberRequest {
                workspace_id: WORKSPACE.into(),
                command_id: id(),
                member: Some(TrashMember {
                    work_id: trashed_work_id,
                    artifact_id: trashed_art_id,
                    binding_id,
                    file_id: trashed_file_id,
                    file: Some(PublicationFile {
                        hash: file_b1.hash.clone(),
                        size: file_b1.size,
                        media_type: file_b1.media_type.clone(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .into(),
                origin: Some(TrashOrigin {
                    view_version: 1,
                    name: "b1.mp4".into(),
                    parent_json: serde_json::to_vec(&DirectoryKey {
                        library: library.space(),
                        view: presets::DATE_TYPE_VIEW.into(),
                        node: "fixture".into(),
                        groups: Vec::new(),
                    })
                    .unwrap(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let local_b1 = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Local Copy Of Deleted",
        ItemProperties::new(),
        vec![("b1.mp4", "video", "primary", file_b1)],
    )
    .await;
    let b1_out = harness
        .management
        .promote_work(WorkPromotionRequest {
            workspace_id: WORKSPACE,
            source_work_id: &local_b1.work_id,
            provider: PROVIDER_A,
            target_work_external_id: "work:deleted-1",
            artifact_media_map: &BTreeMap::from([(
                local_b1.artifact_ids[0].clone(),
                "media:deleted-1".into(),
            )]),
            work_title: Some("Should Not Revive"),
            artifact_metadata_json: None,
            post_promotion_patch: None,
            view: Some(&view),
            account_scope: None,
            policy: &policy,
            dry_run: false,
        })
        .await
        .unwrap();
    assert!(matches!(
        b1_out,
        WorkPromotionOutcome::SuppressedByDeletion { .. }
    ));

    // --- 2. Branch 2 (CreatedCanonical + metadata landing) on GenericWebPage (`browser`) AND LegacyImportShell ---
    let file_browser = harness
        .import_bytes(dir.path(), "web.mp4", "video/mp4", b"browser-video-bytes")
        .await;
    let browser_work = seed_source_work(
        &library,
        "browser",
        "trove.browser",
        "Captured Web Page",
        ItemProperties::new(),
        vec![("web.mp4", "video", "primary", file_browser)],
    )
    .await;
    let mut b2_ext = Map::new();
    b2_ext.insert("origin_class".into(), json!("browser"));
    let b2_patch = WorkMetadataPatch {
        summary: Some("Landed summary on Branch 2".into()),
        ext_set: b2_ext,
        ..Default::default()
    };
    let b2_out = harness
        .management
        .promote_work(WorkPromotionRequest {
            workspace_id: WORKSPACE,
            source_work_id: &browser_work.work_id,
            provider: PROVIDER_A,
            target_work_external_id: "work:from-browser",
            artifact_media_map: &BTreeMap::new(),
            work_title: Some("Canonical Browser Title"),
            artifact_metadata_json: None,
            post_promotion_patch: Some(&b2_patch),
            view: Some(&view),
            account_scope: None,
            policy: &policy,
            dry_run: false,
        })
        .await
        .unwrap();
    let WorkPromotionOutcome::Promoted {
        canonical_work_id: b2_canon_id,
        retired_source_work: true,
        metadata_applied_fields,
        ..
    } = b2_out
    else {
        panic!("expected Branch 2 Promoted, got {b2_out:?}");
    };
    assert!(metadata_applied_fields.contains(&"summary".to_owned()));
    let b2_canon = library.get(b2_canon_id).await.unwrap();
    assert_eq!(b2_canon.properties[facts::SUMMARY_PROPERTY], "Landed summary on Branch 2");
    assert_eq!(b2_canon.properties[facts::EXT_PROPERTY]["origin_class"], "browser");

    // --- 3. Branch 3 (MergedIntoExisting + candidate metadata landing respecting locked_fields!) ---
    let file_b3 = harness
        .import_bytes(dir.path(), "merge.mp4", "video/mp4", b"branch-3-identical")
        .await;
    let (existing_canon_id, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:existing-3",
        "media:existing-3",
        "User Locked Title",
        "Author Three",
        "2026-02-01T00:00:00Z",
        &file_b3,
        "merge.mp4",
        Some(&view),
    )
    .await;
    // Lock `title` on the existing canonical work!
    library
        .catalog()
        .patch_work_metadata(
            &existing_canon_id,
            &WorkMetadataPatch {
                lock_fields: vec!["title".into()],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();

    // Seed a `LegacyImportShell` (`trove.legacy-importer`) work holding the same file!
    let legacy_work = seed_source_work(
        &library,
        "legacy-importer",
        LEGACY_IMPORTER,
        "Legacy Importer Shell",
        ItemProperties::new(),
        vec![("merge.mp4", "video", "primary", file_b3)],
    )
    .await;
    let mut b3_ext = Map::new();
    b3_ext.insert("merged_from_legacy".into(), json!(true));
    let b3_patch = WorkMetadataPatch {
        title: Some("Attempted Overwrite Title".into()),
        summary: Some("Candidate summary landed on Branch 3!".into()),
        ext_set: b3_ext,
        ..Default::default()
    };
    let b3_out = harness
        .management
        .promote_work(WorkPromotionRequest {
            workspace_id: WORKSPACE,
            source_work_id: &legacy_work.work_id,
            provider: PROVIDER_A,
            target_work_external_id: "work:existing-3",
            artifact_media_map: &BTreeMap::from([(
                legacy_work.artifact_ids[0].clone(),
                "media:existing-3".into(),
            )]),
            work_title: None,
            artifact_metadata_json: None,
            post_promotion_patch: Some(&b3_patch),
            view: Some(&view),
            account_scope: None,
            policy: &policy,
            dry_run: false,
        })
        .await
        .unwrap();
    let WorkPromotionOutcome::Promoted {
        canonical_work_id: b3_canon_id,
        member_results,
        metadata_applied_fields,
        metadata_skipped_locked_fields,
        ..
    } = b3_out
    else {
        panic!("expected Branch 3 Promoted, got {b3_out:?}");
    };
    assert_eq!(b3_canon_id, existing_canon_id);
    assert!(matches!(
        member_results[0].outcome,
        PromotionOutcome::MergedIntoExisting { .. }
    ));
    assert!(metadata_applied_fields.contains(&"summary".to_owned()));
    assert!(metadata_skipped_locked_fields.contains(&"title".to_owned()));
    let merged_work = library.get(existing_canon_id).await.unwrap();
    assert_eq!(merged_work.summary.title, "User Locked Title");
    assert_eq!(
        merged_work.properties[facts::SUMMARY_PROPERTY],
        "Candidate summary landed on Branch 3!"
    );
    assert_eq!(
        merged_work.properties[facts::EXT_PROPERTY]["merged_from_legacy"],
        true
    );

    // --- 4. Canonical-to-canonical theft MUST be rejected fail-closed! ---
    let file_b = harness
        .import_bytes(dir.path(), "canon-b.mp4", "video/mp4", b"canon-b-bytes")
        .await;
    let (canon_b_work_id, _, _) = seed_canonical_work(
        &library,
        PROVIDER_B,
        "work:b-99",
        "media:b-99",
        "Canonical Provider B Work",
        "Author B",
        "2026-03-01T00:00:00Z",
        &file_b,
        "canon-b.mp4",
        None,
    )
    .await;
    let theft_err = harness
        .management
        .promote_work(WorkPromotionRequest {
            workspace_id: WORKSPACE,
            source_work_id: &canon_b_work_id,
            provider: PROVIDER_A,
            target_work_external_id: "work:stolen",
            artifact_media_map: &BTreeMap::new(),
            work_title: None,
            artifact_metadata_json: None,
            post_promotion_patch: None,
            view: Some(&view),
            account_scope: None,
            policy: &policy,
            dry_run: false,
        })
        .await
        .unwrap_err();
    assert!(matches!(theft_err, Error::Catalog(_)));

    // --- 5. Multi-artifact work without explicit `artifact_media_map` returns Conflict (NEVER guesses!) ---
    let f_m1 = harness
        .import_bytes(dir.path(), "part1.mp4", "video/mp4", b"part-1")
        .await;
    let f_m2 = harness
        .import_bytes(dir.path(), "part2.mp4", "video/mp4", b"part-2")
        .await;
    let multi = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Multi Artifact Local",
        ItemProperties::new(),
        vec![
            ("part1.mp4", "video", "primary", f_m1),
            ("part2.mp4", "video", "primary", f_m2),
        ],
    )
    .await;
    let ambiguous = harness
        .management
        .promote_work(WorkPromotionRequest {
            workspace_id: WORKSPACE,
            source_work_id: &multi.work_id,
            provider: PROVIDER_A,
            target_work_external_id: "work:multi-1",
            artifact_media_map: &BTreeMap::new(),
            work_title: Some("Multi Canonical"),
            artifact_metadata_json: None,
            post_promotion_patch: None,
            view: Some(&view),
            account_scope: None,
            policy: &policy,
            dry_run: false,
        })
        .await
        .unwrap();
    assert!(matches!(ambiguous, WorkPromotionOutcome::Conflict { .. }));

    // With explicit `artifact_media_map`, both artifacts promote cleanly to the same canonical Work!
    let explicit_map = BTreeMap::from([
        (multi.artifact_ids[0].clone(), "media:multi-1:p1".into()),
        (multi.artifact_ids[1].clone(), "media:multi-1:p2".into()),
    ]);
    let multi_ok = harness
        .management
        .promote_work(WorkPromotionRequest {
            workspace_id: WORKSPACE,
            source_work_id: &multi.work_id,
            provider: PROVIDER_A,
            target_work_external_id: "work:multi-1",
            artifact_media_map: &explicit_map,
            work_title: Some("Multi Canonical"),
            artifact_metadata_json: None,
            post_promotion_patch: None,
            view: Some(&view),
            account_scope: None,
            policy: &policy,
            dry_run: false,
        })
        .await
        .unwrap();
    let WorkPromotionOutcome::Promoted {
        member_results,
        retired_source_work: true,
        ..
    } = multi_ok
    else {
        panic!("expected multi-artifact promotion to succeed, got {multi_ok:?}");
    };
    assert_eq!(member_results.len(), 2);

    harness.close().await;
}

// =============================================================================
// Contract 3e: Reverse-index collision (2 works claiming same canonical ID)
// + manual `reject` memory!
// =============================================================================
#[tokio::test]
async fn reverse_index_collision_marks_both_works_conflict_and_manual_reject_remembers_digest() {
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();

    let f1 = harness
        .import_bytes(dir.path(), "dup1.mp4", "video/mp4", b"dup-one")
        .await;
    let f2 = harness
        .import_bytes(dir.path(), "dup2.mp4", "video/mp4", b"dup-two")
        .await;
    let w1 = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Dup Local 1",
        ItemProperties::from([(
            facts::EXT_PROPERTY.into(),
            json!({ "clues": { "provider-a:work": "colliding-99" } }),
        )]),
        vec![("dup1.mp4", "video", "primary", f1)],
    )
    .await;
    let w2 = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Dup Local 2",
        ItemProperties::from([(
            facts::EXT_PROPERTY.into(),
            json!({ "clues": { "provider-a:work": "colliding-99" } }),
        )]),
        vec![("dup2.mp4", "video", "primary", f2)],
    )
    .await;

    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(provider_a_info(MetadataLookupAuthMode::Anonymous, 20));
    fixture
        .insert_response(
            PROVIDER_A,
            Some(AuthScopeKey::Anonymous),
            &MetadataLookupKey::CanonicalExternalId {
                provider: "provider-a".into(),
                key: "work:colliding-99".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:colliding-99",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_500,
                    NormalizedMetadataPatch {
                        title: Some("Colliding Canonical Title".into()),
                        summary: Some("Colliding summary".into()),
                        ..Default::default()
                    },
                )],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();

    let engine = EnrichmentEngine::new(harness.enrichment_store.clone())
        .with_lookup_backend(fixture.clone());
    let scan = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w1.work_id.clone(), w2.work_id.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let preview = engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(preview.lane_b_promotions.len(), 0);
    assert!(preview.conflicts.iter().any(|c| matches!(
        c,
        PreviewConflict::ReverseIndexCollision { work_item_ids, .. }
            if work_item_ids.contains(&w1.work_id) && work_item_ids.contains(&w2.work_id)
    )));
    assert_eq!(
        harness
            .enrichment_store
            .get_target(&scan.run_id, &w1.work_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "conflict_pending"
    );
    assert_eq!(
        harness
            .enrichment_store
            .get_target(&scan.run_id, &w2.work_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "conflict_pending"
    );

    // Test manual `reject` memory across runs on a non-colliding single work!
    let f3 = harness
        .import_bytes(dir.path(), "solo.mp4", "video/mp4", b"solo-bytes")
        .await;
    let w3 = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Solo Original Title",
        ItemProperties::from([(
            facts::EXT_PROPERTY.into(),
            json!({ "clues": { "provider-a:work": "solo-7" } }),
        )]),
        vec![("solo.mp4", "video", "primary", f3)],
    )
    .await;
    fixture
        .insert_response(
            PROVIDER_A,
            Some(AuthScopeKey::Anonymous),
            &MetadataLookupKey::CanonicalExternalId {
                provider: "provider-a".into(),
                key: "work:solo-7".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:solo-7",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_400,
                    NormalizedMetadataPatch {
                        summary: Some("Rejected Summary".into()),
                        ..Default::default()
                    },
                )],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();

    let scan_r1 = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w3.work_id.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .fetch(FetchRequest {
            run_id: scan_r1.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap();
    engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan_r1.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
            },
        )
        .await
        .unwrap();
    engine
        .resolve_decision(ResolveDecisionRequest {
            run_id: scan_r1.run_id.clone(),
            work_item_id: w3.work_id.clone(),
            field_path: "summary".into(),
            resolution: ManualResolution::Reject,
            candidate_id: None,
        })
        .await
        .unwrap();

    // New run with identical evidence remembers manual_reject and never re-prompts/auto-applies!
    let scan_r2 = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w3.work_id.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .fetch(FetchRequest {
            run_id: scan_r2.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let preview_r2 = engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan_r2.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(preview_r2.manual_rejected_count, 1);
    assert!(preview_r2.lane_a_pure_meta.is_empty());

    harness.close().await;
}

// =============================================================================
// Contract 3f: CRDT `trove:locked_fields` respected by BOTH enrichment apply
// AND normal live publication (`Catalog::project_metadata`)!
// =============================================================================
#[tokio::test]
async fn crdt_locked_fields_respected_by_both_enrichment_apply_and_live_publication() {
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();

    let file = harness
        .import_bytes(dir.path(), "locked.mp4", "video/mp4", b"locked-bytes")
        .await;
    let (work_id, _, file_id) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:locked-1",
        "media:locked-1",
        "Hand-Edited Title",
        "Author Lock",
        "2026-03-10T00:00:00Z",
        &file,
        "locked.mp4",
        None,
    )
    .await;

    let mut init_ext = Map::new();
    init_ext.insert("curated".into(), json!("keep-me"));
    library
        .catalog()
        .patch_work_metadata(
            &work_id,
            &WorkMetadataPatch {
                summary: Some("Hand-Edited Summary".into()),
                ext_set: init_ext,
                lock_fields: vec!["title".into(), "summary".into(), "ext.curated".into()],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();

    // 1. Enrichment attempts to overwrite locked fields + add unlocked `ext.enriched_note`.
    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(provider_a_info(MetadataLookupAuthMode::Anonymous, 20));
    fixture
        .insert_response(
            PROVIDER_A,
            Some(AuthScopeKey::Anonymous),
            &MetadataLookupKey::CanonicalExternalId {
                provider: PROVIDER_A.into(),
                key: "work:locked-1".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:locked-1",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_900,
                    NormalizedMetadataPatch {
                        title: Some("Enriched Overwrite Title".into()),
                        summary: Some("Enriched Overwrite Summary".into()),
                        ext: Some(json!({
                            "curated": "clobbered-by-enrichment",
                            "enriched_note": "allowed"
                        })),
                        ..Default::default()
                    },
                )],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();

    let engine = EnrichmentEngine::new(harness.enrichment_store.clone())
        .with_lookup_backend(fixture);
    let scan = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![work_id.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let preview = engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(preview.locked_skipped_count, 3);

    engine
        .apply(
            &library,
            Some(&harness.management),
            ApplyRequest {
                run_id: scan.run_id.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let after_enrich = library.get(work_id.clone()).await.unwrap();
    assert_eq!(after_enrich.summary.title, "Hand-Edited Title");
    assert_eq!(
        after_enrich.properties[facts::SUMMARY_PROPERTY],
        "Hand-Edited Summary"
    );
    assert_eq!(
        after_enrich.properties[facts::EXT_PROPERTY]["curated"],
        "keep-me"
    );
    assert_eq!(
        after_enrich.properties[facts::EXT_PROPERTY]["enriched_note"],
        "allowed"
    );

    // 2. Normal live publication (`Catalog::project_metadata`) ALSO respects CRDT `trove:locked_fields`!
    let live_meta = PublicationMetadata::parse(
        &serde_json::to_vec(&json!({
            "author": {
                "external_id": { "namespace": PROVIDER_A, "value": "creator:Author Lock" },
                "title": "Author Lock",
                "role": "creator"
            },
            "work": {
                "external_id": { "namespace": PROVIDER_A, "value": "work:locked-1" },
                "title": "Live Overwrite Title",
                "summary": "Live Overwrite Summary",
                "ext": {
                    "curated": "clobbered-by-live",
                    "live_unlocked": "updated"
                }
            },
            "media": {
                "external_id": { "namespace": PROVIDER_A, "value": "media:locked-1" },
                "name": "locked.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    library
        .catalog()
        .project_metadata(
            PROVIDER_A,
            PublishedFile {
                item_id: &file_id,
                file: Some(&file),
                ..PublishedFile::default()
            },
            &live_meta,
        )
        .await
        .unwrap();

    let after_live = library.get(work_id).await.unwrap();
    assert_eq!(after_live.summary.title, "Hand-Edited Title");
    assert_eq!(
        after_live.properties[facts::SUMMARY_PROPERTY],
        "Hand-Edited Summary"
    );
    assert_eq!(
        after_live.properties[facts::EXT_PROPERTY]["curated"],
        "keep-me"
    );
    assert_eq!(
        after_live.properties[facts::EXT_PROPERTY]["live_unlocked"],
        "updated"
    );

    harness.close().await;
}

// =============================================================================
// Contract 3g: Simulated crash after `graph_committed` in `trove_enrich_apply_intent`
// followed by `apply(resume = true)` idempotently finishing `work_body` write!
// =============================================================================
#[tokio::test]
async fn simulated_crash_after_graph_committed_resumes_work_body_write_idempotently() {
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();

    let file = harness
        .import_bytes(dir.path(), "resume.mp4", "video/mp4", b"resume-bytes")
        .await;
    let (work_id, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:resume-1",
        "media:resume-1",
        "Resume Target Work",
        "Author Resume",
        "2026-05-01T00:00:00Z",
        &file,
        "resume.mp4",
        None,
    )
    .await;

    let expected_body = format!(
        "Crash-resumable full body text. {}",
        "Long paragraph line. ".repeat(180)
    );
    assert!(expected_body.len() > facts::MAX_SUMMARY_BYTES);
    let expected_blake3 = blake3::hash(expected_body.as_bytes()).to_hex().to_string();

    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(provider_a_info(MetadataLookupAuthMode::Anonymous, 20));
    fixture
        .insert_response(
            PROVIDER_A,
            Some(AuthScopeKey::Anonymous),
            &MetadataLookupKey::CanonicalExternalId {
                provider: PROVIDER_A.into(),
                key: "work:resume-1".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:resume-1",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_700,
                    NormalizedMetadataPatch {
                        body_text: Some(expected_body.clone()),
                        body_format: Some("markdown".into()),
                        ext: Some(json!({ "resume_test": true })),
                        ..Default::default()
                    },
                )],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();

    let engine = EnrichmentEngine::new(harness.enrichment_store.clone())
        .with_lookup_backend(fixture)
        .with_routing_policy(FieldRoutingPolicy::default());

    let scan = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![work_id.clone()],
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap();
    engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
            },
        )
        .await
        .unwrap();

    // 1. Simulate crash immediately AFTER `graph_committed` BEFORE writing `work_body` text!
    let crashed = engine
        .apply(
            &library,
            None,
            ApplyRequest {
                run_id: scan.run_id.clone(),
                pure_meta_only: true,
                simulate_crash_after_graph_commit: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(crashed.simulated_crash);
    assert_eq!(crashed.lane_a_batches_committed, 1);

    let intents_mid = harness
        .enrichment_store
        .list_apply_intents_by_phase(&scan.run_id, "graph_committed")
        .await
        .unwrap();
    assert_eq!(intents_mid.len(), 1);
    assert_eq!(
        intents_mid[0].body_payload_blake3.as_deref(),
        Some(expected_blake3.as_str())
    );
    assert!(intents_mid[0].target_body_item_id.is_some());
    // Body item exists in graph, but text is STILL empty because crash happened before body write!
    let pre_resume_body = library
        .catalog()
        .read_work_body_text(&work_id)
        .await
        .unwrap();
    assert!(pre_resume_body.as_deref().unwrap_or("").is_empty());

    let status_mid = engine.status(&scan.run_id).await.unwrap();
    assert_eq!(status_mid.pending_resume_intents, 1);

    // 2. Run `apply(resume = true)` -> idempotently finishes `work_body` write!
    let resumed = engine
        .apply(
            &library,
            None,
            ApplyRequest {
                run_id: scan.run_id.clone(),
                pure_meta_only: true,
                resume: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!resumed.simulated_crash);
    assert_eq!(resumed.resumed_intents_completed, 1);
    assert_eq!(resumed.conflicted_works, 0);
    assert!(resumed.work_outcomes.iter().any(|o| matches!(
        o,
        ApplyWorkOutcome::Applied { work_item_id, applied_fields }
            if work_item_id == &work_id && applied_fields.contains(&"body".to_owned())
    )));

    let post_resume_body = library
        .catalog()
        .read_work_body_text(&work_id)
        .await
        .unwrap()
        .expect("resumed work_body must have full text");
    assert_eq!(post_resume_body, expected_body);

    let intents_done = harness
        .enrichment_store
        .list_apply_intents_by_phase(&scan.run_id, "completed")
        .await
        .unwrap();
    assert_eq!(intents_done.len(), 1);

    // 3. Running `apply(resume = true)` a second time is a pure idempotent no-op!
    let resumed_again = engine
        .apply(
            &library,
            None,
            ApplyRequest {
                run_id: scan.run_id.clone(),
                pure_meta_only: true,
                resume: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(resumed_again.resumed_intents_completed, 0);
    assert_eq!(resumed_again.conflicted_works, 0);
    assert_eq!(
        library
            .catalog()
            .read_work_body_text(&work_id)
            .await
            .unwrap()
            .as_deref(),
        Some(expected_body.as_str())
    );

    harness.close().await;
}
