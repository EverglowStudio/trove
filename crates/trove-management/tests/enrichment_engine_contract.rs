#![cfg(unix)]

use serde_json::{Map, json};
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemQuery,
    ItemQueryScope, ItemReadVersion, ItemRef, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, ChangeSummaryBudgetLimits, ExternalId, FILE_TYPE,
        LOCATED_AT_RELATION, Record, SOURCE_LOCATION_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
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
    CapabilitySpec, DEFAULT_METADATA_RESPONSE_BYTES, Descriptor, ExecutionBinding, Format,
    MIN_METADATA_RESPONSE_BYTES, MetadataCandidate, MetadataEntityKind, MetadataLookupAuthMode,
    MetadataLookupEntry, MetadataLookupKey, MetadataLookupKeyKind, MetadataLookupRequest,
    MetadataLookupResponse, MetadataLookupStatus, MetadataProvenance, MetadataSourceTier,
    NormalizedMetadataAuthor, NormalizedMetadataPatch, NormalizedMetadataTag, ProviderIdentity,
    VERSION as INTEGRATION_VERSION,
};
use trove_management::{
    Error, LocalPublicMetadataInput, MAX_LOCAL_COMPANION_BYTES, Management, ManagementStore,
    WorkPromotionCrashPoint, WorkPromotionOutcome, WorkPromotionRequest,
    api::*,
    enrichment::{
        AcceptThreshold, ApplyRequest, ApplyWorkOutcome, AuthScopeKey, DerivedLookupKey,
        ENRICHMENT_DB_FILENAME, ENRICHMENT_SCHEMA_VERSION, EnrichmentEngine, EnrichmentStore,
        FetchRequest, FieldRoutingPolicy, FixtureLookupEntry, FixtureMetadataLookup,
        ManualResolution, MetadataLookupBackend, MetadataLookupInvocation,
        MetadataLookupProviderInfo, MetadataLookupResult, PluginMetadataLookup, PreviewConflict,
        PreviewRequest, ResolveDecisionRequest, ScanRequest,
    },
    parse_local_public_metadata,
    recently_deleted::TrashScope,
    verify_local_observation_companion_hash,
};
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{Config, IngestRuntime};
use weft_plugin_host::{Endpoint, Host, Registration};
use weft_plugin_sdk::{
    ActionRequest, ActionResponse, Call, ConnectError, DiscoverRequest, DiscoveryStream, Manifest,
    PROTOCOL_VERSION, Plugin, PluginStream, ReadRequest, Server as PluginServer,
};
use weft_route::{RouteRuntime, RouteSelection};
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

    async fn import_bytes(
        &self,
        root: &Path,
        name: &str,
        media_type: &str,
        bytes: &[u8],
    ) -> ItemFile {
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
    let mut work_props =
        ItemProperties::from([(SOURCE_PROVIDER.into(), source_provider_slug.into())]);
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

fn provider_a_info(
    auth_mode: MetadataLookupAuthMode,
    max_batch_size: u32,
) -> MetadataLookupProviderInfo {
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
            canonical_url: Some(format!(
                "https://provider-a.example/works/{canonical_ext_id}"
            )),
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
    assert!(
        enrich_db_path.exists(),
        "enrichment.sqlite must be created under data_root"
    );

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
    let enrich_tables_in_lib = lib_conn.query_all(&enrich_tables_query).await.unwrap();
    assert!(
        enrich_tables_in_lib.is_empty(),
        "ManagementStore database must contain ZERO enrichment tables"
    );
    lib_conn.close().await.unwrap();

    // Verify `enrichment.sqlite` has schema_version == 1 and all 7 enrichment tables + metadata.
    let enrich_conn = Database::connect(format!("sqlite:{}?mode=ro", enrich_db_path.display()))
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
            "trove_enrich_rejected_digest",
            "trove_enrich_run",
            "trove_enrich_target",
        ]
    );
    enrich_conn.close().await.unwrap();

    // Reopen existing `enrichment.sqlite` cleanly without recreating.
    let reopened = EnrichmentStore::open_in_data_root(dir.path())
        .await
        .unwrap();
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

    let nfo_bytes =
        b"<movie><title>Verified NFO Title</title><plot>Verified NFO Plot</plot></movie>";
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
        ItemProperties::from([(
            facts::EXT_PROPERTY.into(),
            serde_json::Value::Object(tampered_ext),
        )]),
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

    // Finish the scan and cache checks before polling a full promotion transaction.
    let (engine, request) = prepare_sidecar_promotion(dir.path(), &harness, &library).await;
    let applied = engine
        .apply(&library, Some(&harness.management), request)
        .await
        .unwrap();
    assert_eq!(applied.promoted_works, 3);
    assert_eq!(applied.conflicted_works, 0);
    verify_sidecar_publication(&library).await;
    harness.close().await;
}

async fn prepare_sidecar_promotion(
    root: &std::path::Path,
    harness: &TestHarness,
    library: &Library,
) -> (EnrichmentEngine, ApplyRequest) {
    // Work 1: companion `.nfo` sidecar + `ext.clues` for provider-a lookup.
    let nfo_bytes = br#"<?xml version="1.0" encoding="UTF-8"?>
<movie>
  <title>NFO Fallback Title</title>
  <plot>Offline NFO summary text</plot>
  <tag>offline-tag</tag>
</movie>"#;
    let nfo_file = harness
        .import_bytes(root, "w1.nfo", "application/xml", nfo_bytes)
        .await;
    let media1 = harness
        .import_bytes(root, "w1.mp4", "video/mp4", b"media-one-bytes")
        .await;
    let w1 = seed_source_work(
        library,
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
        .import_bytes(root, "w2.cbz", "application/zip", &cbz_bytes)
        .await;
    let w2 = seed_source_work(
        library,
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
        .import_bytes(root, "w3.mp4", "video/mp4", b"media-three-bytes")
        .await;
    let w3 = seed_source_work(
        library,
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

    for (code, label) in [
        ("work:1001", "One"),
        ("work:1002", "Two"),
        ("work:1003", "Three"),
    ] {
        let key = MetadataLookupKey::CanonicalExternalId {
            provider: "provider-a".into(),
            key: code.into(),
        };
        let big_body = format!(
            "Long body for {label}. {}",
            "Narrative sentence. ".repeat(420)
        );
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
            library,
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
    assert!(
        fixture.recorded_calls().is_empty(),
        "scan must make ZERO network calls"
    );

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
            library,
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
            library,
            PreviewRequest {
                run_id: scan.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(preview.conflicts.len(), 0);
    assert_eq!(preview.lane_b_promotions.len(), 3);

    let request = ApplyRequest {
        run_id: scan.run_id,
        pure_meta_only: false,
        promotion_artifact_maps: BTreeMap::from([(
            w1.work_id.clone(),
            BTreeMap::from([
                (w1.artifact_ids[0].clone(), "media:1001:primary".into()),
                (w1.artifact_ids[1].clone(), "media:1001:nfo".into()),
            ]),
        )]),
        ..Default::default()
    };
    (engine, request)
}

async fn verify_sidecar_publication(library: &Library) {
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

    let engine =
        EnrichmentEngine::new(harness.enrichment_store.clone()).with_lookup_backend(fixture);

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
                ..Default::default()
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

    // A batch is still reversible from an independent media client. The prior
    // body and other Works in the same budget unit must survive a field undo.
    let media = library.media();
    let first = &work_ids[0];
    let second = &work_ids[1];
    let credit = media
        .metadata_credits(first)
        .await
        .unwrap()
        .summary
        .unwrap();
    let other = media
        .metadata_credits(second)
        .await
        .unwrap()
        .summary
        .unwrap();
    assert_ne!(credit.command_id, other.command_id);
    assert_eq!(credit.provider, format!("provider:{PROVIDER_A}"));
    let body = library.catalog().read_work_body_text(first).await.unwrap();
    assert_eq!(
        media
            .undo_metadata(first, &credit.command_id)
            .await
            .unwrap()
            .restored,
        ["summary"]
    );
    assert_eq!(
        library.catalog().read_work_body_text(first).await.unwrap(),
        body
    );
    assert_eq!(
        media.metadata_credits(second).await.unwrap().summary,
        Some(other)
    );
    assert!(
        media
            .metadata_credits(first)
            .await
            .unwrap()
            .summary
            .is_none()
    );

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
    assert_eq!(
        b2_canon.properties[facts::SUMMARY_PROPERTY],
        "Landed summary on Branch 2"
    );
    assert_eq!(
        b2_canon.properties[facts::EXT_PROPERTY]["origin_class"],
        "browser"
    );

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
                ..Default::default()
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
                ..Default::default()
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
                ..Default::default()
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

    let engine =
        EnrichmentEngine::new(harness.enrichment_store.clone()).with_lookup_backend(fixture);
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
                ..Default::default()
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
                ..Default::default()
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

// =============================================================================
// P1-1: Account/library isolation across scan -> fetch -> preview
// =============================================================================
#[tokio::test]
async fn p1_1_account_and_library_isolation_across_scan_fetch_preview() {
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();

    // Seed an account-scoped canonical work (`trove.provider-a:acct-a` / `work:priv-1`).
    let file_priv = harness
        .import_bytes(dir.path(), "priv.mp4", "video/mp4", b"private-work-bytes")
        .await;
    let file_id = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "f".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: "priv.mp4".into(),
                properties: ItemProperties::new(),
                file: Some(file_priv.clone()),
            }],
        )
        .await
        .unwrap()
        .created_items["f"]
        .clone();
    let priv_meta_json = serde_json::to_vec(&json!({
        "work": {
            "external_id": { "namespace": PROVIDER_A, "value": "work:priv-1" },
            "title": "Private Scoped Work"
        },
        "media": {
            "external_id": { "namespace": PROVIDER_A, "value": "media:priv-1" },
            "kind": "video",
            "role": "primary",
            "name": "priv.mp4",
            "mime": "video/mp4"
        }
    }))
    .unwrap();
    let priv_meta = PublicationMetadata::parse(&priv_meta_json).unwrap();
    library
        .catalog()
        .project_metadata(
            PROVIDER_A,
            PublishedFile {
                item_id: &file_id,
                file: Some(&file_priv),
                account_scope: Some("acct-a"),
                ..Default::default()
            },
            &priv_meta,
        )
        .await
        .unwrap();
    let priv_work_id = library.catalog().works_for_file(&file_id).await.unwrap()[0]
        .summary
        .id
        .clone();

    // Also seed a shared canonical work to test candidate auth_scope isolation in `preview`.
    let file_shared = harness
        .import_bytes(dir.path(), "shared.mp4", "video/mp4", b"shared-work-bytes")
        .await;
    let (shared_work_id, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:shared-1",
        "media:shared-1",
        "Shared Work",
        "Author S",
        "2026-05-01T00:00:00Z",
        &file_shared,
        "shared.mp4",
        None,
    )
    .await;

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
    let scope_wrong_lib = AuthScopeKey::Account {
        library_id: "other.library".into(),
        account_id: "acct-a".into(),
        credential_revision: 1,
    };

    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(provider_a_info(MetadataLookupAuthMode::OptionalAccount, 20));
    fixture
        .insert_response(
            PROVIDER_A,
            Some(scope_a.clone()),
            &MetadataLookupKey::CanonicalExternalId {
                provider: PROVIDER_A.into(),
                key: "work:priv-1".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:priv-1",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_600,
                    NormalizedMetadataPatch {
                        summary: Some("Private Account A Summary".into()),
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
            Some(scope_a.clone()),
            &MetadataLookupKey::CanonicalExternalId {
                provider: PROVIDER_A.into(),
                key: "work:shared-1".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:shared-1",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_600,
                    NormalizedMetadataPatch {
                        summary: Some("Account A Only Summary".into()),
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
            &MetadataLookupKey::CanonicalExternalId {
                provider: PROVIDER_A.into(),
                key: "work:shared-1".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:shared-1",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_500,
                    NormalizedMetadataPatch {
                        summary: Some("Account B Summary".into()),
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
                work_ids: vec![priv_work_id.clone(), shared_work_id.clone()],
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // 1. Scan MUST preserve `required_account_scope = Some("acct-a")` on derived keys!
    let target_priv = harness
        .enrichment_store
        .get_target(&scan.run_id, &priv_work_id)
        .await
        .unwrap()
        .unwrap();
    let derived: Vec<DerivedLookupKey> =
        serde_json::from_str(&target_priv.derived_keys_json).unwrap();
    assert!(
        derived
            .iter()
            .all(|dk| dk.required_account_scope.as_deref() == Some("acct-a")),
        "account-scoped work keys must retain required_account_scope: {derived:?}"
    );

    // 2. Cross-library `AuthScopeKey::Account.library_id != run.library_id` MUST fail closed!
    let bad_lib = engine
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            auth_scopes: BTreeMap::from([(PROVIDER_A.into(), scope_wrong_lib)]),
            ..Default::default()
        })
        .await;
    assert!(matches!(bad_lib, Err(Error::Invalid(_))));

    // 3. Anonymous fetch MUST NOT query `work:priv-1` at all!
    fixture.clear_recorded_calls();
    engine
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap();
    for call in fixture.recorded_calls() {
        assert!(
            !call.lookup_keys.iter().any(|k| k.contains("work:priv-1")),
            "anonymous fetch leaked account-scoped work key: {call:?}"
        );
    }

    // 4. Fetch under Account A stages Account A candidates on BOTH works; then fetch under
    //    Account B stages Account B on `shared_work_id` (and still never queries `work:priv-1`).
    engine
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            auth_scopes: BTreeMap::from([(PROVIDER_A.into(), scope_a.clone())]),
            short_circuit_settled_scalars: false,
            ..Default::default()
        })
        .await
        .unwrap();
    fixture.clear_recorded_calls();
    engine
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            auth_scopes: BTreeMap::from([(PROVIDER_A.into(), scope_b.clone())]),
            short_circuit_settled_scalars: false,
            ..Default::default()
        })
        .await
        .unwrap();
    for call in fixture.recorded_calls() {
        assert!(!call.lookup_keys.iter().any(|k| k.contains("work:priv-1")));
    }

    // 5. Preview (active scope is now Account B!) MUST NEVER reuse Account A's staged
    //    candidates on EITHER `priv_work_id` or `shared_work_id`!
    let preview_b = engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        !preview_b
            .decisions
            .iter()
            .any(|d| d.work_item_id == priv_work_id),
        "Account A's candidate leaked into Account B preview for priv_work_id!"
    );
    let shared_dec = preview_b
        .decisions
        .iter()
        .find(|d| d.work_item_id == shared_work_id && d.field_path == "summary")
        .expect("expected Account B summary decision");
    assert_eq!(shared_dec.proposed_value_json, "\"Account B Summary\"");

    // Switching preview explicitly to Anonymous MUST NOT see Account A or Account B!
    let preview_anon = engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
                active_auth_scopes: Some(BTreeMap::from([(
                    PROVIDER_A.into(),
                    AuthScopeKey::Anonymous,
                )])),
            },
        )
        .await
        .unwrap();
    assert!(
        preview_anon.decisions.is_empty(),
        "anonymous preview leaked account-scoped staged candidates: {:?}",
        preview_anon.decisions
    );

    harness.close().await;
}

// =============================================================================
// P1-2 (+ P1-6 cancel): Live authenticated `PluginMetadataLookup` over real
// `PluginServer` + `RouteRuntime` + `ManagementStore` credentials + `ExecutionBinding::Account`!
// =============================================================================
type SeenBindings = Arc<std::sync::Mutex<Vec<(Option<String>, u64)>>>;

struct LiveAuthLookupPlugin {
    plugin_id: String,
    artifact: String,
    seen_bindings: SeenBindings,
}

impl Plugin for LiveAuthLookupPlugin {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: self.plugin_id.clone(),
            artifact: self.artifact.clone(),
            capabilities: vec!["discover".into(), "read".into(), "action".into()],
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        _call: Call,
        _request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        Err(ConnectError::unimplemented("discover unused"))
    }

    async fn read(
        &self,
        _call: Call,
        _request: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        Err(ConnectError::unimplemented("read unused"))
    }

    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> std::result::Result<ActionResponse, ConnectError> {
        trove_integration_sdk::dispatch(self, call, request).await
    }
}

impl trove_integration_sdk::Integration for LiveAuthLookupPlugin {
    fn descriptor(&self) -> Descriptor {
        let fmt = Format {
            name: "fixture.v1".into(),
            version: 1,
        };
        Descriptor {
            version: INTEGRATION_VERSION,
            provider: ProviderIdentity {
                provider_id: self.plugin_id.clone(),
                artifact: self.artifact.clone(),
            },
            identity_format: fmt.clone(),
            account_format: fmt.clone(),
            capabilities: vec![CapabilitySpec::MetadataLookup {
                version: INTEGRATION_VERSION,
                formats: vec![fmt],
                key_kinds: vec![MetadataLookupKeyKind::CanonicalExternalId],
                max_batch_size: 10,
                url_patterns: Vec::new(),
                auth_mode: MetadataLookupAuthMode::RequiredAccount,
                rule_version: "2026.12.10".into(),
            }],
        }
    }

    async fn lookup_metadata(
        &self,
        call: Call,
        request: MetadataLookupRequest,
        context: Vec<u8>,
    ) -> std::result::Result<MetadataLookupResponse, ConnectError> {
        let ExecutionBinding::Account(frozen) = request.binding else {
            return Err(ConnectError::unauthenticated("account binding required"));
        };
        let ctx_val: serde_json::Value = serde_json::from_slice(&context)
            .map_err(|_| ConnectError::invalid_argument("bad context json"))?;
        assert_eq!(
            ctx_val.get("token").and_then(|v| v.as_str()),
            Some("fixture-secret-token"),
            "credential token missing"
        );
        assert!(ctx_val.get("route").is_some(), "route missing");
        self.seen_bindings.lock().unwrap().push((
            call.account_ref().map(str::to_owned),
            frozen.credential_revision,
        ));
        let entries: Vec<MetadataLookupEntry> = request
            .queries
            .into_iter()
            .map(|q| {
                let key_val = match q.key {
                    MetadataLookupKey::CanonicalExternalId { key, .. } => key,
                    _ => "unknown".into(),
                };
                MetadataLookupEntry {
                    query_id: q.query_id,
                    status: MetadataLookupStatus::Verified,
                    candidates: vec![sample_candidate(
                        &self.plugin_id,
                        &key_val,
                        MetadataLookupKeyKind::CanonicalExternalId,
                        MetadataSourceTier::Official,
                        9_700,
                        NormalizedMetadataPatch {
                            summary: Some(format!(
                                "Live Auth Summary rev={}",
                                frozen.credential_revision
                            )),
                            ..Default::default()
                        },
                    )],
                    retry_after_ms: None,
                    auth_required: false,
                    diagnostic: None,
                    rule_version: "2026.12.10".into(),
                }
            })
            .collect();
        trove_integration_sdk::pack_lookup_response(entries, request.max_response_bytes)
            .map_err(|_| ConnectError::internal("pack failed"))
    }
}

#[tokio::test]
async fn p1_2_plugin_metadata_lookup_executes_authenticated_binding_and_propagates_cancel() {
    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let root = dir.path();
    let db_url = format!("sqlite:{}", root.join("library.sqlite").display());
    let owner = Owner::open(&db_url).await.unwrap();
    let platform = Arc::new(Store::open(&db_url).await.unwrap());
    let mut store = ManagementStore::open(&platform).await.unwrap();
    store.attach_owner(&owner);
    let file_store = FileStore::open(root.join("cas")).unwrap();
    let files = Arc::new(ManagedFiles::new(file_store.clone()));
    let host = Arc::new(Host::new());
    let routes: Arc<RouteRuntime> = weft_route::attach_routes(&owner, None, host.capacity())
        .await
        .unwrap();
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
        Some(routes.clone()),
        logging.clone(),
    );
    management
        .enable_route(RouteEnable {
            node_id: "direct".into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let enrichment_store = EnrichmentStore::open_in_data_root(root).await.unwrap();
    let library = Library::local(owner.clone(), WORKSPACE);
    library.catalog().initialize().await.unwrap();

    // Launch real in-process integration plugin over Unix socket.
    let socket = root.join("auth-meta.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let seen_bindings = Arc::new(std::sync::Mutex::new(Vec::new()));
    let plugin_stop = tokio_util::sync::CancellationToken::new();
    let server = PluginServer::new(LiveAuthLookupPlugin {
        plugin_id: PROVIDER_A.into(),
        artifact: "v1".into(),
        seen_bindings: seen_bindings.clone(),
    })
    .unwrap();
    let stop_clone = plugin_stop.clone();
    let plugin_task = tokio::spawn(async move { server.serve(listener, stop_clone).await });
    management
        .register(
            Registration {
                plugin_id: PROVIDER_A.into(),
                artifact: "v1".into(),
                endpoint: Endpoint::DevelopmentSocket(socket.clone()),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            },
            None,
        )
        .await
        .unwrap();

    // Provision a real ManagementStore account + credential (rev 1).
    let account_id = uuid::Uuid::now_v7().to_string();
    management
        .store
        .mutate(Mutation {
            command_id: id(),
            record: Some(trove_management::api::Record {
                value: Some(record::Value::Account(
                    Account {
                        id: account_id.clone(),
                        provider: PROVIDER_A.into(),
                        remote_id: "remote-u1".into(),
                        label: "Fixture Account 1".into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    management
        .store
        .put_credential(
            &account_id,
            0,
            br#"{"version":1,"token":"fixture-secret-token"}"#.to_vec(),
            &id(),
        )
        .await
        .unwrap();

    // Seed a local work pointing to `provider-a:work = "auth-77"`.
    let media_path = root.join("auth.mp4");
    std::fs::write(&media_path, b"auth-video-bytes").unwrap();
    let mf = files.import_file(&media_path).await.unwrap();
    let w = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Local For Auth Lookup",
        ItemProperties::from([(
            facts::EXT_PROPERTY.into(),
            json!({ "clues": { "provider-a:work": "auth-77" } }),
        )]),
        vec![(
            "auth.mp4",
            "video",
            "primary",
            ItemFile {
                hash: mf.hash,
                size: mf.size,
                media_type: "video/mp4".into(),
            },
        )],
    )
    .await;

    let plugin_backend = Arc::new(PluginMetadataLookup::new(
        management.clone(),
        RouteSelection::Direct,
        Duration::from_secs(10),
    ));
    let providers = plugin_backend.list_providers().await.unwrap();
    assert_eq!(providers.len(), 1);
    assert_eq!(
        providers[0].auth_mode,
        MetadataLookupAuthMode::RequiredAccount
    );

    let engine =
        EnrichmentEngine::new(enrichment_store.clone()).with_lookup_backend(plugin_backend.clone());
    let scan = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w.work_id.clone()],
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Execute LIVE authenticated lookup with credential_revision = 1!
    let live_scope = AuthScopeKey::Account {
        library_id: WORKSPACE.into(),
        account_id: account_id.clone(),
        credential_revision: 1,
    };
    let fetched = engine
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            auth_scopes: BTreeMap::from([(PROVIDER_A.into(), live_scope.clone())]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(fetched.backend_calls, 1);
    assert_eq!(fetched.verified_entries, 1);
    assert_eq!(
        seen_bindings.lock().unwrap().as_slice(),
        &[(Some(account_id.clone()), 1)]
    );

    // Pre-cancelled token MUST cancel immediately without calling plugin or leaking permit!
    let cancelled_token = tokio_util::sync::CancellationToken::new();
    cancelled_token.cancel();
    let cancel_res = plugin_backend
        .lookup_metadata(MetadataLookupInvocation {
            workspace_id: WORKSPACE.into(),
            provider_id: PROVIDER_A.into(),
            auth_scope: live_scope,
            queries: Vec::new(),
            max_response_bytes: MIN_METADATA_RESPONSE_BYTES,
            cancel: cancelled_token,
        })
        .await;
    assert!(matches!(
        cancel_res,
        Err(Error::Ingest(weft_ingest::Error::Cancelled))
    ));

    // Clean teardown.
    drop(engine);
    drop(plugin_backend);
    plugin_stop.cancel();
    let _ = plugin_task.await;
    enrichment_store.close().await.unwrap();
    management.close().await.unwrap();
    drop(management);
    drop(ingest);
    drop(routes);
    host.close().await.unwrap();
    owner.close().await.unwrap();
    files.close().await.unwrap();
    logging.close().await.unwrap();
    Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

// =============================================================================
// P1-3 + P1-4 + P1-5: Unverified sidecar CAS pointer ignored, private directory
// paths stripped from outbound TitleHints, unvalidated payloads rejected before
// cache write, and ZIP compressed-size DoS cap enforced!
// =============================================================================
#[tokio::test]
async fn p1_3_p1_4_p1_5_sidecar_isolation_public_hints_cache_validation_and_zip_caps() {
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();

    // P1-3: Store an UNATTACHED sensitive `.nfo` blob in CAS, then plant its hash inside
    // an unrelated Work's `trove:ext.local_observation.sidecar_blake3` WITHOUT attaching it.
    let secret_nfo =
        br#"<movie><title>Unattached Secret NFO</title><plot>Must never be read!</plot></movie>"#;
    let secret_nfo_file = harness
        .import_bytes(dir.path(), "other.nfo", "application/xml", secret_nfo)
        .await;
    let media = harness
        .import_bytes(dir.path(), "my-clip.mp4", "video/mp4", b"clip-bytes")
        .await;
    let work = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Safe Public Title",
        ItemProperties::from([(
            facts::EXT_PROPERTY.into(),
            json!({
                "local_observation": {
                    "schema_version": 1,
                    "sidecar_format": "nfo",
                    "sidecar_blake3": secret_nfo_file.hash
                },
                "clues": { "provider-a:work": "bad-cache-1" }
            }),
        )]),
        vec![("my-clip.mp4", "video", "primary", media)],
    )
    .await;

    // P1-4: Attach a `LOCATED_AT` node whose `trove:source_rel_path` contains private parent dirs!
    let loc_muts = vec![
        record_mutation(
            "loc".into(),
            Record {
                type_id: SOURCE_LOCATION_TYPE.into(),
                title: "my-clip.mp4".into(),
                external_id: None,
                properties: ItemProperties::from([
                    (
                        SOURCE_REL_PATH.into(),
                        json!("PrivateUsers/Alice/SecretFolder/my-clip.mp4"),
                    ),
                    (
                        SOURCE_PARENT_DIR.into(),
                        json!("PrivateUsers/Alice/SecretFolder"),
                    ),
                ]),
            },
        )
        .unwrap(),
        ItemMutation::Link {
            temp_id: "loc-edge".into(),
            parent: ItemRef::Id(work.artifact_ids[0].clone()),
            child: ItemRef::Temp("loc".into()),
            relation: LOCATED_AT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: ItemProperties::new(),
            order: ItemOrderTarget::End,
        },
    ];
    library.apply(id(), None, loc_muts).await.unwrap();

    // P1-5: Build a crafted ZIP whose Central Directory claims `compressed_size` = 16 MiB
    // (> 8 MiB hard cap) for `ComicInfo.xml`!
    let mut bad_zip =
        build_store_zip(&[("ComicInfo.xml", b"<ComicInfo><Title>X</Title></ComicInfo>")]);
    let spoofed_compressed: u32 = 16 * 1024 * 1024;
    bad_zip[18..22].copy_from_slice(&spoofed_compressed.to_le_bytes());
    if let Some(cd_pos) = bad_zip.windows(4).position(|w| w == b"PK\x01\x02") {
        bad_zip[cd_pos + 20..cd_pos + 24].copy_from_slice(&spoofed_compressed.to_le_bytes());
    }
    let bad_zip_file = harness
        .import_bytes(dir.path(), "crafted.cbz", "application/zip", &bad_zip)
        .await;
    let work_zip = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Crafted Archive Work",
        ItemProperties::new(),
        vec![("crafted.cbz", "archive", "primary", bad_zip_file)],
    )
    .await;

    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(provider_a_info(MetadataLookupAuthMode::Anonymous, 20));
    let mut bad_cand = sample_candidate(
        PROVIDER_A,
        "work:bad-cache-1",
        MetadataLookupKeyKind::CanonicalExternalId,
        MetadataSourceTier::Official,
        9_500,
        NormalizedMetadataPatch {
            title: Some("Valid Title".into()),
            source_url: Some("https://cdn.example/private.mp4?token=leak123".into()),
            ..Default::default()
        },
    );
    bad_cand.provenance.canonical_url = None;
    fixture
        .insert_response(
            PROVIDER_A,
            Some(AuthScopeKey::Anonymous),
            &MetadataLookupKey::CanonicalExternalId {
                provider: "provider-a".into(),
                key: "work:bad-cache-1".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![bad_cand],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();

    let engine = EnrichmentEngine::new(harness.enrichment_store.clone())
        .with_lookup_backend(fixture)
        .with_file_store(harness.file_store.clone());
    let scan = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![work.work_id.clone(), work_zip.work_id.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // P1-3: Unattached CAS sidecar MUST NOT have been read!
    assert_eq!(scan.sidecar_candidates, 0);
    // P1-5: Crafted oversized-compressed ZIP sidecar MUST NOT have been parsed!
    assert_eq!(scan.archive_sidecar_candidates, 0);

    // P1-4: Outbound `TitleHints.filename` MUST contain ONLY basename `"my-clip.mp4"`!
    let target = harness
        .enrichment_store
        .get_target(&scan.run_id, &work.work_id)
        .await
        .unwrap()
        .unwrap();
    let derived: Vec<DerivedLookupKey> = serde_json::from_str(&target.derived_keys_json).unwrap();
    let hint_filename = derived
        .iter()
        .find_map(|dk| match &dk.key {
            MetadataLookupKey::TitleHints { hints } => hints.filename.clone(),
            _ => None,
        })
        .expect("expected TitleHints filename");
    assert_eq!(hint_filename, "my-clip.mp4");
    assert!(!hint_filename.contains("PrivateUsers"));
    assert!(!hint_filename.contains("SecretFolder"));

    // P1-4: Fetch MUST reject the invalid private URL BEFORE writing `trove_enrich_fetch_cache`!
    let fetch_err = engine
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await;
    assert!(fetch_err.is_err());
    let cached = harness
        .enrichment_store
        .lookup_fetch_cache(
            PROVIDER_A,
            1,
            "2026.12.10",
            &AuthScopeKey::Anonymous,
            &serde_json::to_string(&MetadataLookupKey::CanonicalExternalId {
                provider: "provider-a".into(),
                key: "work:bad-cache-1".into(),
            })
            .unwrap(),
            &[],
        )
        .await
        .unwrap();
    assert!(
        cached.is_none(),
        "rejected payload MUST NOT be persisted into trove_enrich_fetch_cache!"
    );

    harness.close().await;
}

// =============================================================================
// P1-6 + P1-7: Multi-provider fetch cancel + resume skips ZERO queries, AND
// byte-trimmed / Phase-4 oversized responses NEVER poison wider fetch cache!
// =============================================================================
#[tokio::test]
async fn p1_6_p1_7_fetch_resume_never_skips_unfinished_providers_and_lossy_packing_isolated() {
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();

    let f1 = harness
        .import_bytes(dir.path(), "r1.mp4", "video/mp4", b"resume-1")
        .await;
    let f2 = harness
        .import_bytes(dir.path(), "r2.mp4", "video/mp4", b"resume-2")
        .await;
    let w1 = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Work One",
        ItemProperties::from([(
            facts::EXT_PROPERTY.into(),
            json!({ "clues": { "provider-a:work": "1", "provider-b:work": "1" } }),
        )]),
        vec![("r1.mp4", "video", "primary", f1)],
    )
    .await;
    let w2 = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Work Two",
        ItemProperties::from([(
            facts::EXT_PROPERTY.into(),
            json!({ "clues": { "provider-a:work": "2", "provider-b:work": "2" } }),
        )]),
        vec![("r2.mp4", "video", "primary", f2)],
    )
    .await;

    struct CancelAfterFirstProvider {
        inner: Arc<FixtureMetadataLookup>,
        stop: tokio_util::sync::CancellationToken,
        cancelled_once: std::sync::atomic::AtomicBool,
    }
    impl MetadataLookupBackend for CancelAfterFirstProvider {
        fn list_providers(
            &self,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = trove_management::Result<Vec<MetadataLookupProviderInfo>>,
                    > + Send
                    + '_,
            >,
        > {
            self.inner.list_providers()
        }
        fn lookup_metadata(
            &self,
            invocation: MetadataLookupInvocation,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = trove_management::Result<MetadataLookupResult>>
                    + Send
                    + '_,
            >,
        > {
            let is_prov_a = invocation.provider_id == PROVIDER_A;
            Box::pin(async move {
                let res = self.inner.lookup_metadata(invocation).await?;
                if is_prov_a
                    && !self
                        .cancelled_once
                        .swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    self.stop.cancel();
                }
                Ok(res)
            })
        }
    }

    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(provider_a_info(MetadataLookupAuthMode::Anonymous, 20));
    fixture.register_provider(MetadataLookupProviderInfo {
        provider_id: PROVIDER_B.into(),
        capability_version: 1,
        rule_version: "2026.12.10".into(),
        auth_mode: MetadataLookupAuthMode::Anonymous,
        key_kinds: vec![MetadataLookupKeyKind::CanonicalExternalId],
        max_batch_size: 20,
        url_patterns: Vec::new(),
    });
    for code in ["work:1", "work:2"] {
        fixture
            .insert_response(
                PROVIDER_A,
                Some(AuthScopeKey::Anonymous),
                &MetadataLookupKey::CanonicalExternalId {
                    provider: "provider-a".into(),
                    key: code.into(),
                },
                FixtureLookupEntry {
                    status: MetadataLookupStatus::Verified,
                    candidates: vec![sample_candidate(
                        PROVIDER_A,
                        code,
                        MetadataLookupKeyKind::CanonicalExternalId,
                        MetadataSourceTier::Community,
                        9_000,
                        NormalizedMetadataPatch {
                            summary: Some(format!("ProvA {code}")),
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
                PROVIDER_B,
                Some(AuthScopeKey::Anonymous),
                &MetadataLookupKey::CanonicalExternalId {
                    provider: "provider-b".into(),
                    key: code.into(),
                },
                FixtureLookupEntry {
                    status: MetadataLookupStatus::Verified,
                    candidates: vec![sample_candidate(
                        PROVIDER_B,
                        code,
                        MetadataLookupKeyKind::CanonicalExternalId,
                        MetadataSourceTier::Official,
                        9_500,
                        NormalizedMetadataPatch {
                            summary: Some(format!("ProvB {code}")),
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

    let stop1 = tokio_util::sync::CancellationToken::new();
    let cancel_backend = Arc::new(CancelAfterFirstProvider {
        inner: fixture.clone(),
        stop: stop1.clone(),
        cancelled_once: std::sync::atomic::AtomicBool::new(false),
    });
    let engine1 = EnrichmentEngine::new(harness.enrichment_store.clone())
        .with_lookup_backend(cancel_backend)
        .with_cancellation(stop1);
    let scan = engine1
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w1.work_id.clone(), w2.work_id.clone()],
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // First fetch finishes Provider A for w1 & w2, then cancels BEFORE Provider B!
    let f_cancelled = engine1
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into(), PROVIDER_B.into()],
            short_circuit_settled_scalars: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(f_cancelled.cancelled);
    assert_eq!(f_cancelled.backend_calls, 1);

    // Resume with a fresh token: Provider B MUST run for BOTH w1 AND w2 (zero skipped!),
    // while Provider A makes ZERO duplicate backend calls!
    fixture.clear_recorded_calls();
    let engine2 = EnrichmentEngine::new(harness.enrichment_store.clone())
        .with_lookup_backend(fixture.clone());
    let f_resumed = engine2
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into(), PROVIDER_B.into()],
            short_circuit_settled_scalars: false,
            resume: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!f_resumed.cancelled);
    assert_eq!(f_resumed.backend_calls, 1);
    let calls = fixture.recorded_calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].provider_id, PROVIDER_B);
    assert_eq!(calls[0].lookup_keys.len(), 2);

    // --- P1-7: Byte-trimmed 26 KiB body under 16 KiB budget MUST NOT poison wider cache! ---
    let f_big = harness
        .import_bytes(dir.path(), "big.mp4", "video/mp4", b"big-body-work")
        .await;
    let (big_work_id, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:huge-body",
        "media:huge-body",
        "Huge Body Work",
        "Author H",
        "2026-06-01T00:00:00Z",
        &f_big,
        "big.mp4",
        None,
    )
    .await;
    let full_body = format!("FULL_BODY_START: {}", "Long text segment. ".repeat(1400));
    let huge_key = MetadataLookupKey::CanonicalExternalId {
        provider: PROVIDER_A.into(),
        key: "work:huge-body".into(),
    };
    fixture
        .insert_response(
            PROVIDER_A,
            Some(AuthScopeKey::Anonymous),
            &huge_key,
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:huge-body",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_600,
                    NormalizedMetadataPatch {
                        title: Some("Huge Body Work".into()),
                        body_text: Some(full_body.clone()),
                        body_format: Some("markdown".into()),
                        ..Default::default()
                    },
                )],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();

    let scan_big = engine2
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![big_work_id.clone()],
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Tight 16 KiB fetch forces `pack_lookup_response` to byte-trim `body_text`!
    fixture.clear_recorded_calls();
    engine2
        .fetch(FetchRequest {
            run_id: scan_big.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            max_response_bytes: Some(MIN_METADATA_RESPONSE_BYTES),
            short_circuit_settled_scalars: false,
            ..Default::default()
        })
        .await
        .unwrap();

    // Lossy preview MUST NOT stage automatic `"body"` replacement!
    let preview_lossy = engine2
        .preview(
            &library,
            PreviewRequest {
                run_id: scan_big.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        !preview_lossy
            .decisions
            .iter()
            .any(|d| d.field_path == "body"),
        "lossy byte-trimmed entry must NEVER stage automatic body replacement!"
    );

    // Wider 384 KiB fetch MUST MISS the lossy cache and retrieve the full untrimmed body!
    fixture.clear_recorded_calls();
    let f_wide = engine2
        .fetch(FetchRequest {
            run_id: scan_big.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            max_response_bytes: Some(DEFAULT_METADATA_RESPONSE_BYTES),
            short_circuit_settled_scalars: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(f_wide.cache_hits, 0, "wider fetch MUST miss lossy cache!");
    assert_eq!(f_wide.backend_calls, 1);

    let preview_full = engine2
        .preview(
            &library,
            PreviewRequest {
                run_id: scan_big.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let body_dec = preview_full
        .decisions
        .iter()
        .find(|d| d.field_path == "body")
        .expect("full untrimmed fetch must stage body decision");
    let staged_body: String = serde_json::from_str(&body_dec.proposed_value_json).unwrap();
    assert_eq!(staged_body, full_body);

    // P1-7b: Phase-4 `OVERSIZED_ENTRY_DIAGNOSTIC` (an entry whose required non-trimmable fields
    // exceed `max_response_bytes`) MUST NOT be persisted into `trove_enrich_fetch_cache`!
    let f_over = harness
        .import_bytes(dir.path(), "over.mp4", "video/mp4", b"over-entry-work")
        .await;
    let (over_work_id, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:oversized-entry",
        "media:oversized-entry",
        "Oversized Entry Work",
        "Author O",
        "2026-06-02T00:00:00Z",
        &f_over,
        "over.mp4",
        None,
    )
    .await;
    let over_key = MetadataLookupKey::CanonicalExternalId {
        provider: PROVIDER_A.into(),
        key: "work:oversized-entry".into(),
    };
    let mut over_cand = sample_candidate(
        PROVIDER_A,
        "work:oversized-entry",
        MetadataLookupKeyKind::CanonicalExternalId,
        MetadataSourceTier::Official,
        9_500,
        NormalizedMetadataPatch {
            title: Some("X".repeat(20_000)),
            ..Default::default()
        },
    );
    over_cand.provenance.canonical_url = None;
    fixture
        .insert_response(
            PROVIDER_A,
            Some(AuthScopeKey::Anonymous),
            &over_key,
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![over_cand],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();
    let scan_over = engine2
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![over_work_id],
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine2
        .fetch(FetchRequest {
            run_id: scan_over.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            max_response_bytes: Some(MIN_METADATA_RESPONSE_BYTES),
            ..Default::default()
        })
        .await
        .unwrap();
    let over_cached = harness
        .enrichment_store
        .lookup_fetch_cache(
            PROVIDER_A,
            1,
            "2026.12.10",
            &AuthScopeKey::Anonymous,
            &serde_json::to_string(&over_key).unwrap(),
            &[],
        )
        .await
        .unwrap();
    assert!(
        over_cached.is_none(),
        "Phase-4 oversized-entry diagnostic MUST NOT poison fetch cache!"
    );

    harness.close().await;
}

// =============================================================================
// P1-8 + P1-9: Repeated preview is 100% idempotent (never double-penalizes),
// stale decisions purged across generations & conflicts, and non-Work / wrong-ID
// canonical candidates rejected in BOTH fetch and apply!
// =============================================================================
#[tokio::test]
async fn p1_8_p1_9_idempotent_preview_generation_cleanup_and_canonical_identity_guards() {
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();

    let f1 = harness
        .import_bytes(dir.path(), "idemp.mp4", "video/mp4", b"idemp-bytes")
        .await;
    let (work_id, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:idemp-1",
        "media:idemp-1",
        "Original Title",
        "Author I",
        "2026-07-01T00:00:00Z",
        &f1,
        "idemp.mp4",
        None,
    )
    .await;

    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(provider_a_info(MetadataLookupAuthMode::Anonymous, 20));
    fixture
        .insert_response(
            PROVIDER_A,
            Some(AuthScopeKey::Anonymous),
            &MetadataLookupKey::CanonicalExternalId {
                provider: PROVIDER_A.into(),
                key: "work:idemp-1".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:idemp-1",
                    MetadataLookupKeyKind::TitleHints,
                    MetadataSourceTier::Official,
                    9_300,
                    NormalizedMetadataPatch {
                        title: Some("Original Title".into()),
                        summary: Some("Idempotent Summary".into()),
                        source_url: Some("https://provider-a.example/works/idemp-1".into()),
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

    // P1-8a: Preview 3 times -> confidence_bps MUST stay identical (no cumulative penalty)!
    let p1 = engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let conf_1 = harness
        .enrichment_store
        .list_candidates_for_work(&scan.run_id, &work_id)
        .await
        .unwrap()[0]
        .confidence_bps;
    assert_eq!(p1.lane_b_view_fields.len(), 1);

    let _p2 = engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let conf_2 = harness
        .enrichment_store
        .list_candidates_for_work(&scan.run_id, &work_id)
        .await
        .unwrap()[0]
        .confidence_bps;
    assert_eq!(
        conf_1, conf_2,
        "repeated preview double-penalized candidate!"
    );

    // P1-8b: Re-preview with `pure_meta_only = true` MUST purge old Lane B `source_url` decision!
    let p3 = engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(p3.lane_b_view_fields.is_empty());
    let stored_decs = harness
        .enrichment_store
        .list_decisions(&scan.run_id)
        .await
        .unwrap();
    assert!(
        !stored_decs.iter().any(|d| d.field_path == "source_url"),
        "stale Lane B decision survived pure_meta_only preview generation!"
    );

    // P1-8c: When a second work introduces a reverse-index collision on the same canonical ID,
    // re-preview MUST clear the earlier work's active scalar decisions so `apply` executes ZERO
    // stale decisions on colliding works!
    let f_col_a = harness
        .import_bytes(dir.path(), "col-a.mp4", "video/mp4", b"col-a-bytes")
        .await;
    let f_col_b = harness
        .import_bytes(dir.path(), "col-b.mp4", "video/mp4", b"col-b-bytes")
        .await;
    let w_col_a = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Collide A",
        ItemProperties::from([(
            facts::EXT_PROPERTY.into(),
            json!({ "clues": { "provider-a:work": "gen-col-7" } }),
        )]),
        vec![("col-a.mp4", "video", "primary", f_col_a)],
    )
    .await;
    let w_col_b = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Collide B",
        ItemProperties::new(),
        vec![("col-b.mp4", "video", "primary", f_col_b)],
    )
    .await;
    fixture
        .insert_response(
            PROVIDER_A,
            Some(AuthScopeKey::Anonymous),
            &MetadataLookupKey::CanonicalExternalId {
                provider: "provider-a".into(),
                key: "work:gen-col-7".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:gen-col-7",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_500,
                    NormalizedMetadataPatch {
                        summary: Some("Should be purged on collision".into()),
                        ..Default::default()
                    },
                )],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();
    let scan_col = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w_col_a.work_id.clone(), w_col_b.work_id.clone()],
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .fetch(FetchRequest {
            run_id: scan_col.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let p_before_col = engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan_col.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(p_before_col.lane_a_pure_meta.len(), 1);
    // Now stage a colliding candidate on `w_col_b` claiming the exact same canonical ID!
    let target_col_b = harness
        .enrichment_store
        .get_target(&scan_col.run_id, &w_col_b.work_id)
        .await
        .unwrap()
        .unwrap();
    harness
        .enrichment_store
        .insert_candidate(
            &scan_col.run_id,
            &target_col_b.target_id,
            &w_col_b.work_id,
            "provider_lookup",
            &format!("provider:{PROVIDER_A}"),
            "anon",
            MetadataSourceTier::Official,
            "canonical_external_id",
            Some("trove.provider-a::work:gen-col-7"),
            9_500,
            500,
            9_500,
            false,
            "strong",
            "{}",
            &json!({ "summary": "Competing summary" }).to_string(),
            "col-b-digest",
        )
        .await
        .unwrap();
    let p_after_col = engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan_col.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(p_after_col.lane_a_pure_meta.is_empty());
    let applied_col = engine
        .apply(
            &library,
            None,
            ApplyRequest {
                run_id: scan_col.run_id.clone(),
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(applied_col.applied_works, 0);
    assert!(
        !library
            .get(w_col_a.work_id)
            .await
            .unwrap()
            .properties
            .contains_key(facts::SUMMARY_PROPERTY)
    );

    // P1-9a: Non-Work candidate (`MetadataEntityKind::Author`) rejected in `fetch`!
    let f2 = harness
        .import_bytes(dir.path(), "nonwork.mp4", "video/mp4", b"nonwork-bytes")
        .await;
    let (w_bad_kind, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:bad-kind",
        "media:bad-kind",
        "Bad Kind Work",
        "Author K",
        "2026-07-02T00:00:00Z",
        &f2,
        "nonwork.mp4",
        None,
    )
    .await;
    let mut author_cand = sample_candidate(
        PROVIDER_A,
        "work:bad-kind",
        MetadataLookupKeyKind::CanonicalExternalId,
        MetadataSourceTier::Official,
        9_500,
        NormalizedMetadataPatch {
            summary: Some("Author bio pretending to be work".into()),
            ..Default::default()
        },
    );
    author_cand.entity_kind = MetadataEntityKind::Author;
    fixture
        .insert_response(
            PROVIDER_A,
            Some(AuthScopeKey::Anonymous),
            &MetadataLookupKey::CanonicalExternalId {
                provider: PROVIDER_A.into(),
                key: "work:bad-kind".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![author_cand],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();
    let scan_bad_kind = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w_bad_kind.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        engine
            .fetch(FetchRequest {
                run_id: scan_bad_kind.run_id.clone(),
                providers: vec![PROVIDER_A.into()],
                ..Default::default()
            })
            .await
            .is_err()
    );

    // P1-9b: Exact CanonicalExternalId query returning wrong canonical_external_id rejected in `fetch`!
    let f3 = harness
        .import_bytes(dir.path(), "mismatch.mp4", "video/mp4", b"mismatch-bytes")
        .await;
    let (w_mismatch, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:expected-10",
        "media:expected-10",
        "Expected Ten",
        "Author M",
        "2026-07-03T00:00:00Z",
        &f3,
        "mismatch.mp4",
        None,
    )
    .await;
    fixture
        .insert_response(
            PROVIDER_A,
            Some(AuthScopeKey::Anonymous),
            &MetadataLookupKey::CanonicalExternalId {
                provider: PROVIDER_A.into(),
                key: "work:expected-10".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:wrong-999",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_500,
                    NormalizedMetadataPatch {
                        summary: Some("Wrong Work Summary".into()),
                        ..Default::default()
                    },
                )],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();
    let scan_mismatch = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w_mismatch.clone()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        engine
            .fetch(FetchRequest {
                run_id: scan_mismatch.run_id.clone(),
                providers: vec![PROVIDER_A.into()],
                ..Default::default()
            })
            .await
            .is_err()
    );

    // P1-9c: In `apply`, a canonical Work with a staged candidate claiming a DIFFERENT canonical
    // identity MUST be marked Conflicted and NOT mutated!
    let f4 = harness
        .import_bytes(dir.path(), "apply-id.mp4", "video/mp4", b"apply-id-bytes")
        .await;
    let (w_apply_id, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:real-canon",
        "media:real-canon",
        "Real Canonical Work",
        "Author R",
        "2026-07-04T00:00:00Z",
        &f4,
        "apply-id.mp4",
        None,
    )
    .await;
    let scan_apply_id = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w_apply_id.clone()],
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let target_row = harness
        .enrichment_store
        .get_target(&scan_apply_id.run_id, &w_apply_id)
        .await
        .unwrap()
        .unwrap();
    let foreign_patch = json!({
        "provider_id": PROVIDER_A,
        "canonical_work_external_id": "work:foreign-999",
        "summary": "Foreign work summary that must be rejected"
    });
    harness
        .enrichment_store
        .insert_candidate(
            &scan_apply_id.run_id,
            &target_row.target_id,
            &w_apply_id,
            "provider_lookup",
            &format!("provider:{PROVIDER_A}"),
            "anon",
            MetadataSourceTier::Official,
            "canonical_external_id",
            Some("trove.provider-a::work:foreign-999"),
            9_600,
            400,
            9_600,
            false,
            "strong",
            "{}",
            &foreign_patch.to_string(),
            "foreign-digest-1",
        )
        .await
        .unwrap();
    engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan_apply_id.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let applied = engine
        .apply(
            &library,
            None,
            ApplyRequest {
                run_id: scan_apply_id.run_id.clone(),
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(applied.conflicted_works, 1);
    assert_eq!(applied.applied_works, 0);
    let live_after = library.get(w_apply_id).await.unwrap();
    assert!(!live_after.properties.contains_key(facts::SUMMARY_PROPERTY));

    harness.close().await;
}

// =============================================================================
// P1-10 + P1-11 + P1-12 + P1-13: Guarded body writes (lock/detach/mid-flight race
// rollback), `pending` intent recovery after crash before intent update, and
// single oversized Work splitting/isolation without aborting sibling Works!
// =============================================================================
#[tokio::test]
async fn p1_10_p1_11_p1_12_p1_13_pending_resume_guarded_body_race_and_oversized_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();

    // --- P1-12: Simulated crash AFTER Library::apply while intent is STILL `pending`! ---
    let f1 = harness
        .import_bytes(dir.path(), "pend.mp4", "video/mp4", b"pending-resume-bytes")
        .await;
    let (w_pend, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:pending-1",
        "media:pending-1",
        "Pending Crash Work",
        "Author P",
        "2026-08-01T00:00:00Z",
        &f1,
        "pend.mp4",
        None,
    )
    .await;
    let pend_body = format!("Pending Crash Body: {}", "Segment. ".repeat(300));
    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(provider_a_info(MetadataLookupAuthMode::Anonymous, 20));
    fixture
        .insert_response(
            PROVIDER_A,
            Some(AuthScopeKey::Anonymous),
            &MetadataLookupKey::CanonicalExternalId {
                provider: PROVIDER_A.into(),
                key: "work:pending-1".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:pending-1",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_600,
                    NormalizedMetadataPatch {
                        summary: Some("Pending Crash Summary".into()),
                        body_text: Some(pend_body.clone()),
                        body_format: Some("markdown".into()),
                        ext: Some(json!({ "pending_flag": true })),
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
    let scan_p = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w_pend.clone()],
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .fetch(FetchRequest {
            run_id: scan_p.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap();
    engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan_p.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Crash right AFTER `Library::apply` while intent is STILL `phase = "pending"`!
    let crashed = engine
        .apply(
            &library,
            None,
            ApplyRequest {
                run_id: scan_p.run_id.clone(),
                pure_meta_only: true,
                simulate_crash_after_graph_apply_before_intent_update: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(crashed.simulated_crash);
    assert_eq!(
        harness
            .enrichment_store
            .list_apply_intents_by_phase(&scan_p.run_id, "pending")
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        library
            .catalog()
            .read_work_body_text(&w_pend)
            .await
            .unwrap()
            .as_deref(),
        Some("")
    );

    // Resume recovers `pending` -> replays `command_id` -> writes body -> completes atomically!
    let resumed = engine
        .apply(
            &library,
            None,
            ApplyRequest {
                run_id: scan_p.run_id.clone(),
                pure_meta_only: true,
                resume: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(resumed.resumed_intents_completed, 1);
    assert_eq!(resumed.conflicted_works, 0);
    assert_eq!(
        library
            .catalog()
            .read_work_body_text(&w_pend)
            .await
            .unwrap()
            .as_deref(),
        Some(pend_body.as_str())
    );
    let owners = harness
        .enrichment_store
        .get_field_owners_for_work(&w_pend)
        .await
        .unwrap();
    assert!(owners.contains_key("body"));
    assert!(owners.contains_key("ext.pending_flag"));

    // --- P1-11: Guarded body write rejects newly set `"body"` lock on resume AND
    //     rolls back cleanly if `"body"` lock races mid-flight! ---
    let f2 = harness
        .import_bytes(dir.path(), "lockbody.mp4", "video/mp4", b"lock-body-bytes")
        .await;
    let (w_lock_body, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:lock-body-1",
        "media:lock-body-1",
        "Lock Body Work",
        "Author L",
        "2026-08-02T00:00:00Z",
        &f2,
        "lockbody.mp4",
        None,
    )
    .await;
    let locked_body_text = format!("Should NOT land when locked: {}", "X".repeat(2400));
    fixture
        .insert_response(
            PROVIDER_A,
            Some(AuthScopeKey::Anonymous),
            &MetadataLookupKey::CanonicalExternalId {
                provider: PROVIDER_A.into(),
                key: "work:lock-body-1".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:lock-body-1",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_600,
                    NormalizedMetadataPatch {
                        body_text: Some(locked_body_text),
                        body_format: Some("markdown".into()),
                        ..Default::default()
                    },
                )],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();
    let scan_lb = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w_lock_body.clone()],
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .fetch(FetchRequest {
            run_id: scan_lb.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap();
    engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan_lb.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .apply(
            &library,
            None,
            ApplyRequest {
                run_id: scan_lb.run_id.clone(),
                pure_meta_only: true,
                simulate_crash_after_graph_commit: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // User locks `"body"` BEFORE `--resume` runs!
    library
        .catalog()
        .patch_work_metadata(
            &w_lock_body,
            &WorkMetadataPatch {
                lock_fields: vec!["body".into()],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    let resume_locked = engine
        .apply(
            &library,
            None,
            ApplyRequest {
                run_id: scan_lb.run_id.clone(),
                pure_meta_only: true,
                resume: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(resume_locked.conflicted_works, 1);
    assert_eq!(
        library
            .catalog()
            .read_work_body_text(&w_lock_body)
            .await
            .unwrap()
            .as_deref(),
        Some("")
    );

    // Mid-flight race test via `write_work_body_guarded_with_hook`: lock `"body"` right
    // between pre-write check and `item_body_edit` -> MUST roll back to exact prior content!
    library
        .catalog()
        .patch_work_metadata(
            &w_lock_body,
            &WorkMetadataPatch {
                unlock_fields: vec!["body".into()],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    let body_ver = library
        .catalog()
        .work_body_version(&w_lock_body)
        .await
        .unwrap();
    let body_id = body_ver.body_item_id.clone().unwrap();
    library
        .catalog()
        .write_work_body_text(
            &body_id,
            "Original User Body",
            body_ver.body_version.as_ref(),
        )
        .await
        .unwrap();
    let lib_for_hook = Library::local(harness.owner.clone(), WORKSPACE);
    let work_for_hook = w_lock_body.clone();
    let race_err = library
        .catalog()
        .write_work_body_guarded_with_hook(
            &w_lock_body,
            &body_id,
            "Raced Enrichment Overwrite",
            None,
            || async move {
                lib_for_hook
                    .catalog()
                    .patch_work_metadata(
                        &work_for_hook,
                        &WorkMetadataPatch {
                            lock_fields: vec!["body".into()],
                            ..Default::default()
                        },
                        None,
                        None,
                    )
                    .await
                    .unwrap();
            },
        )
        .await
        .unwrap_err();
    assert_eq!(race_err.code, connectrpc::ErrorCode::Aborted);
    assert_eq!(
        library
            .catalog()
            .read_work_body_text(&w_lock_body)
            .await
            .unwrap()
            .as_deref(),
        Some("Original User Body")
    );

    // P1-11b: Detached `trove:has_body` edge MUST ALSO be rejected by `write_work_body_guarded`!
    let other_body_id = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "b".into(),
                kind: ItemContentKind::Text,
                types: vec![trove_core::library::catalog::WORK_BODY_TYPE.into()],
                title: "Detached Body".into(),
                properties: ItemProperties::new(),
                file: None,
            }],
        )
        .await
        .unwrap()
        .created_items["b"]
        .clone();
    let detached_err = library
        .catalog()
        .write_work_body_guarded(&w_lock_body, &other_body_id, "Must Reject Detached", None)
        .await
        .unwrap_err();
    assert_eq!(detached_err.code, connectrpc::ErrorCode::Aborted);

    // --- P1-10: Concurrent drift on Work A between preview and apply marks ONLY Work A
    //     `conflicted` while unaffected sibling Work B in the SAME Lane A batch commits! ---
    let f_d1 = harness
        .import_bytes(dir.path(), "drift-a.mp4", "video/mp4", b"drift-a-bytes")
        .await;
    let f_d2 = harness
        .import_bytes(dir.path(), "drift-b.mp4", "video/mp4", b"drift-b-bytes")
        .await;
    let (w_drift_a, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:drift-a",
        "media:drift-a",
        "Drift A",
        "Author D",
        "2026-08-02T10:00:00Z",
        &f_d1,
        "drift-a.mp4",
        None,
    )
    .await;
    let (w_drift_b, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:drift-b",
        "media:drift-b",
        "Drift B",
        "Author D",
        "2026-08-02T11:00:00Z",
        &f_d2,
        "drift-b.mp4",
        None,
    )
    .await;
    for (code, sum) in [
        ("work:drift-a", "Enriched Drift A"),
        ("work:drift-b", "Enriched Drift B"),
    ] {
        fixture
            .insert_response(
                PROVIDER_A,
                Some(AuthScopeKey::Anonymous),
                &MetadataLookupKey::CanonicalExternalId {
                    provider: PROVIDER_A.into(),
                    key: code.into(),
                },
                FixtureLookupEntry {
                    status: MetadataLookupStatus::Verified,
                    candidates: vec![sample_candidate(
                        PROVIDER_A,
                        code,
                        MetadataLookupKeyKind::CanonicalExternalId,
                        MetadataSourceTier::Official,
                        9_500,
                        NormalizedMetadataPatch {
                            summary: Some(sum.into()),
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
    let scan_d = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w_drift_a.clone(), w_drift_b.clone()],
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .fetch(FetchRequest {
            run_id: scan_d.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap();
    engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan_d.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    // Concurrent user edit mutates `w_drift_a` AFTER preview, BEFORE apply!
    library
        .catalog()
        .patch_work_metadata(
            &w_drift_a,
            &WorkMetadataPatch {
                summary: Some("Concurrent User Summary".into()),
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    let applied_d = engine
        .apply(
            &library,
            None,
            ApplyRequest {
                run_id: scan_d.run_id.clone(),
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(applied_d.conflicted_works, 1);
    assert_eq!(applied_d.applied_works, 1);
    assert_eq!(
        library.get(w_drift_a).await.unwrap().properties[facts::SUMMARY_PROPERTY],
        "Concurrent User Summary"
    );
    assert_eq!(
        library.get(w_drift_b).await.unwrap().properties[facts::SUMMARY_PROPERTY],
        "Enriched Drift B"
    );

    // --- P1-13: Oversized single Work isolated/split without aborting sibling Works! ---
    let f_ok = harness
        .import_bytes(dir.path(), "ok-sib.mp4", "video/mp4", b"ok-sib-bytes")
        .await;
    let f_huge = harness
        .import_bytes(dir.path(), "huge-ext.mp4", "video/mp4", b"huge-ext-bytes")
        .await;
    let (w_ok, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:ok-sib",
        "media:ok-sib",
        "Normal Sibling",
        "Author N",
        "2026-08-03T00:00:00Z",
        &f_ok,
        "ok-sib.mp4",
        None,
    )
    .await;
    let (w_huge, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:huge-ext",
        "media:huge-ext",
        "Huge Ext Work",
        "Author E",
        "2026-08-04T00:00:00Z",
        &f_huge,
        "huge-ext.mp4",
        None,
    )
    .await;
    let mut nested = Map::new();
    for i in 0..25usize {
        nested.insert(format!("nested_key_{i:02}"), json!(i));
    }
    fixture
        .insert_response(
            PROVIDER_A,
            Some(AuthScopeKey::Anonymous),
            &MetadataLookupKey::CanonicalExternalId {
                provider: PROVIDER_A.into(),
                key: "work:ok-sib".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:ok-sib",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_500,
                    NormalizedMetadataPatch {
                        summary: Some("Normal sibling landed cleanly".into()),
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
            Some(AuthScopeKey::Anonymous),
            &MetadataLookupKey::CanonicalExternalId {
                provider: PROVIDER_A.into(),
                key: "work:huge-ext".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:huge-ext",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_500,
                    NormalizedMetadataPatch {
                        ext: Some(json!({ "giant_blob": nested })),
                        ..Default::default()
                    },
                )],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();

    let scan_ov = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![w_ok.clone(), w_huge.clone()],
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .fetch(FetchRequest {
            run_id: scan_ov.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            ..Default::default()
        })
        .await
        .unwrap();
    engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan_ov.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Tight limit (`max_property_paths = 10`) rejects ONLY `w_huge` (25+ nested paths) while
    // `w_ok` still commits cleanly!
    let applied_ov = engine
        .apply(
            &library,
            None,
            ApplyRequest {
                run_id: scan_ov.run_id.clone(),
                pure_meta_only: true,
                budget_limits: Some(ChangeSummaryBudgetLimits {
                    max_distinct_ids: 50,
                    max_property_paths: 10,
                    max_estimated_bytes: 4096,
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(applied_ov.applied_works, 1);
    assert_eq!(applied_ov.conflicted_works, 1);
    assert_eq!(
        library.get(w_ok).await.unwrap().properties[facts::SUMMARY_PROPERTY],
        "Normal sibling landed cleanly"
    );

    harness.close().await;
}

// =============================================================================
// P1-14 + P1-15 + P1-16: Upfront `artifact_metadata_json` cross-validation,
// crash-resumable `promote_work` across partial member moves & post-retirement
// metadata landing, and surviving-UUID ownership ledger excluding locked fields!
// =============================================================================
#[tokio::test]
async fn p1_14_p1_15_p1_16_work_promotion_validation_crash_recovery_and_canonical_owner_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();
    let view = provider_a_view();
    let policy = PromotionSourcePolicy::standard();

    // --- P1-14: `artifact_metadata_json` contradicting `artifact_media_map` or target Work
    //     MUST return Conflict UPFRONT before moving a single artifact! ---
    let fm1 = harness
        .import_bytes(dir.path(), "m1.mp4", "video/mp4", b"p14-m1")
        .await;
    let fm2 = harness
        .import_bytes(dir.path(), "m2.mp4", "video/mp4", b"p14-m2")
        .await;
    let w_p14 = seed_source_work(
        &library,
        "local",
        "trove.local",
        "P14 Work",
        ItemProperties::new(),
        vec![
            ("m1.mp4", "video", "primary", fm1),
            ("m2.mp4", "video", "primary", fm2),
        ],
    )
    .await;
    let media_map = BTreeMap::from([
        (w_p14.artifact_ids[0].clone(), "media:p14:1".into()),
        (w_p14.artifact_ids[1].clone(), "media:p14:2".into()),
    ]);
    let conflicting_explicit = BTreeMap::from([(
        w_p14.artifact_ids[1].clone(),
        serde_json::to_vec(&json!({
            "work": {
                "external_id": { "namespace": PROVIDER_A, "value": "work:p14-target" },
                "title": "P14"
            },
            "media": {
                "external_id": { "namespace": PROVIDER_A, "value": "media:p14:HIJACKED" },
                "kind": "video",
                "role": "primary",
                "name": "m2.mp4",
                "mime": "video/mp4"
            }
        }))
        .unwrap(),
    )]);
    let conflict = harness
        .management
        .promote_work(WorkPromotionRequest {
            workspace_id: WORKSPACE,
            source_work_id: &w_p14.work_id,
            provider: PROVIDER_A,
            target_work_external_id: "work:p14-target",
            artifact_media_map: &media_map,
            work_title: Some("P14 Target"),
            artifact_metadata_json: Some(&conflicting_explicit),
            post_promotion_patch: None,
            view: Some(&view),
            account_scope: None,
            policy: &policy,
            dry_run: false,
        })
        .await
        .unwrap();
    assert!(matches!(conflict, WorkPromotionOutcome::Conflict { .. }));
    assert!(
        library
            .get(w_p14.artifact_ids[0].clone())
            .await
            .unwrap()
            .summary
            .alive
    );
    assert!(
        library
            .get(w_p14.artifact_ids[1].clone())
            .await
            .unwrap()
            .summary
            .alive
    );

    // --- P1-15: Partial move crash (`AfterFirstMember`), then crash again right before
    //     `post_promotion_patch` (`BeforePostPromotionPatch`) after source Work is RETIRED,
    //     then final retry succeeds and lands metadata on surviving `canonical_work_id`! ---
    let mut patch_ext = Map::new();
    patch_ext.insert("recovered_post_patch".into(), json!(true));
    let p15_patch = WorkMetadataPatch {
        summary: Some("Recovered Post-Promotion Summary".into()),
        ext_set: patch_ext,
        ..Default::default()
    };
    let req_p15 = || WorkPromotionRequest {
        workspace_id: WORKSPACE,
        source_work_id: &w_p14.work_id,
        provider: PROVIDER_A,
        target_work_external_id: "work:p14-target",
        artifact_media_map: &media_map,
        work_title: Some("P14 Target"),
        artifact_metadata_json: None,
        post_promotion_patch: Some(&p15_patch),
        view: Some(&view),
        account_scope: None,
        policy: &policy,
        dry_run: false,
    };

    // Attempt 1: crash after promoting artifact 0!
    assert!(
        harness
            .management
            .promote_work_with_crash_for_test(req_p15(), WorkPromotionCrashPoint::AfterFirstMember)
            .await
            .is_err()
    );
    assert!(
        !library
            .get(w_p14.artifact_ids[0].clone())
            .await
            .unwrap()
            .summary
            .alive
    );
    assert!(
        library
            .get(w_p14.artifact_ids[1].clone())
            .await
            .unwrap()
            .summary
            .alive
    );

    // Attempt 2: replays artifact 0, promotes artifact 1, retires source work, crashes BEFORE patch!
    assert!(
        harness
            .management
            .promote_work_with_crash_for_test(
                req_p15(),
                WorkPromotionCrashPoint::BeforePostPromotionPatch
            )
            .await
            .is_err()
    );
    assert!(
        !library
            .get(w_p14.work_id.clone())
            .await
            .unwrap()
            .summary
            .alive
    );

    // Attempt 3: normal retry AFTER source work is retired STILL succeeds, replays receipts,
    // AND lands `post_promotion_patch` on `canonical_work_id`!
    let recovered = harness.management.promote_work(req_p15()).await.unwrap();
    let WorkPromotionOutcome::Promoted {
        canonical_work_id: p15_canon_id,
        member_results,
        retired_source_work: true,
        metadata_applied_fields,
        ..
    } = recovered
    else {
        panic!("expected post-retirement recovery to succeed, got {recovered:?}");
    };
    assert_eq!(member_results.len(), 2);
    assert!(metadata_applied_fields.contains(&"summary".to_owned()));
    let canon_after = library.get(p15_canon_id).await.unwrap();
    assert_eq!(
        canon_after.properties[facts::SUMMARY_PROPERTY],
        "Recovered Post-Promotion Summary"
    );
    assert_eq!(
        canon_after.properties[facts::EXT_PROPERTY]["recovered_post_patch"],
        true
    );

    // --- P1-16: After enrichment promotion (Branch 3 merge into canonical work with locked
    //     `"title"`), `trove_enrich_field_owner` MUST be keyed by SURVIVING `canonical_work_id`
    //     (ZERO rows on retired source UUID!) and MUST NOT record locked `"title"`! ---
    let f_b3 = harness
        .import_bytes(dir.path(), "owner-b3.mp4", "video/mp4", b"owner-b3-bytes")
        .await;
    let (existing_canon_id, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "work:owner-check",
        "work:owner-check",
        "Locked Canonical Title",
        "Author O",
        "2026-09-01T00:00:00Z",
        &f_b3,
        "owner-b3.mp4",
        Some(&view),
    )
    .await;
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

    let local_dup = seed_source_work(
        &library,
        "local",
        "trove.local",
        "Raw Local Dup",
        ItemProperties::from([(
            facts::EXT_PROPERTY.into(),
            json!({ "clues": { "provider-a:work": "owner-check" } }),
        )]),
        vec![("owner-b3.mp4", "video", "primary", f_b3)],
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
                key: "work:owner-check".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "work:owner-check",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_600,
                    NormalizedMetadataPatch {
                        title: Some("Attempted Overwrite Title".into()),
                        summary: Some("Landed Canonical Summary".into()),
                        ext: Some(json!({ "landed_marker": "yes" })),
                        ..Default::default()
                    },
                )],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();

    let engine =
        EnrichmentEngine::new(harness.enrichment_store.clone()).with_lookup_backend(fixture);
    let scan = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![local_dup.work_id.clone()],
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
                pure_meta_only: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let applied = engine
        .apply(
            &library,
            Some(&harness.management),
            ApplyRequest {
                run_id: scan.run_id.clone(),
                pure_meta_only: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(applied.promoted_works, 1);
    assert_eq!(applied.locked_fields_skipped, 1);

    let retired_owners = harness
        .enrichment_store
        .get_field_owners_for_work(&local_dup.work_id)
        .await
        .unwrap();
    assert!(
        retired_owners.is_empty(),
        "retired source work UUID must NOT receive field_owner rows: {retired_owners:?}"
    );
    let canon_owners = harness
        .enrichment_store
        .get_field_owners_for_work(&existing_canon_id)
        .await
        .unwrap();
    assert!(canon_owners.contains_key("summary"));
    assert!(canon_owners.contains_key("ext.landed_marker"));
    assert!(canon_owners.contains_key("promote"));
    assert!(
        !canon_owners.contains_key("title"),
        "locked title must NOT be recorded in field_owner: {canon_owners:?}"
    );

    harness.close().await;
}

#[tokio::test]
async fn account_scoped_lookup_refreshes_unscoped_canonical_work_and_blocks_cross_account() {
    let tmp = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(tmp.path()).await;
    let library = harness.library();

    // 1. Seed an unscoped canonical Work (`["trove.provider-a", "item:shared-1"]`)
    //    matching how subscription publications store canonical works.
    let f1 = harness
        .import_bytes(tmp.path(), "shared1.mp4", "video/mp4", b"shared-video-1")
        .await;
    let (shared_work_id, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "item:shared-1",
        "media:shared-1",
        "Unscoped Canonical Work",
        "Author Shared",
        "2026-05-01T00:00:00Z",
        &f1,
        "shared1.mp4",
        None,
    )
    .await;

    // 2. Seed an account-scoped canonical Work owned by `acct-b`.
    let f2 = harness
        .import_bytes(tmp.path(), "acctb.mp4", "video/mp4", b"acct-b-video-2")
        .await;
    let f2_item_id = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "acctb-file".into(),
                kind: ItemContentKind::File,
                types: vec![],
                title: "acctb.mp4".into(),
                properties: ItemProperties::new(),
                file: Some(f2.clone()),
            }],
        )
        .await
        .unwrap()
        .created_items["acctb-file"]
        .clone();
    let priv_meta_json = serde_json::to_vec(&json!({
        "work": {
            "external_id": { "namespace": PROVIDER_A, "value": "item:private-2" },
            "title": "Account B Private Work"
        },
        "media": {
            "external_id": { "namespace": PROVIDER_A, "value": "media:private-2" },
            "kind": "video",
            "role": "primary",
            "name": "acctb.mp4",
            "mime": "video/mp4"
        }
    }))
    .unwrap();
    let priv_meta = PublicationMetadata::parse(&priv_meta_json).unwrap();
    library
        .catalog()
        .project_metadata(
            PROVIDER_A,
            PublishedFile {
                item_id: &f2_item_id,
                file: Some(&f2),
                account_scope: Some("acct-b"),
                ..Default::default()
            },
            &priv_meta,
        )
        .await
        .unwrap();
    let other_acct_work_id = library.catalog().works_for_file(&f2_item_id).await.unwrap()[0]
        .summary
        .id
        .clone();

    // Register provider-a lookup responses authenticated as `acct-a`.
    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(provider_a_info(MetadataLookupAuthMode::OptionalAccount, 20));
    let scope_a = AuthScopeKey::Account {
        library_id: WORKSPACE.into(),
        account_id: "acct-a".into(),
        credential_revision: 1,
    };
    fixture
        .insert_response(
            PROVIDER_A,
            Some(scope_a.clone()),
            &MetadataLookupKey::CanonicalExternalId {
                provider: PROVIDER_A.into(),
                key: "item:shared-1".into(),
            },
            FixtureLookupEntry {
                status: MetadataLookupStatus::Verified,
                candidates: vec![sample_candidate(
                    PROVIDER_A,
                    "item:shared-1",
                    MetadataLookupKeyKind::CanonicalExternalId,
                    MetadataSourceTier::Official,
                    9_600,
                    NormalizedMetadataPatch {
                        summary: Some("Enriched by acct-a".into()),
                        ext: Some(json!({ "channel_note": "ok" })),
                        ..Default::default()
                    },
                )],
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
            },
        )
        .unwrap();
    // 3. Seed a second unscoped canonical work to test wrong-value rejection in `apply`.
    let f3 = harness
        .import_bytes(tmp.path(), "mismatch.mp4", "video/mp4", b"mismatch-video-3")
        .await;
    let (mismatch_work_id, _, _) = seed_canonical_work(
        &library,
        PROVIDER_A,
        "item:shared-3",
        "media:shared-3",
        "Mismatch Work",
        "Author M",
        "2026-05-03T00:00:00Z",
        &f3,
        "mismatch.mp4",
        None,
    )
    .await;

    let engine =
        EnrichmentEngine::new(harness.enrichment_store.clone()).with_lookup_backend(fixture);
    let scan = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![
                    shared_work_id.clone(),
                    other_acct_work_id.clone(),
                    mismatch_work_id.clone(),
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    engine
        .fetch(FetchRequest {
            run_id: scan.run_id.clone(),
            providers: vec![PROVIDER_A.into()],
            auth_scopes: BTreeMap::from([(PROVIDER_A.into(), scope_a.clone())]),
            ..Default::default()
        })
        .await
        .unwrap();

    // Stage a cross-account (`acct-a`) candidate onto `acct-b`'s private work, and a
    // wrong-value (`item:different-999`) `acct-a` candidate onto `mismatch_work_id`,
    // to exercise `verify_canonical_work_identity_match` in `apply` directly.
    let auth_scope_a_str = scope_a.canonical_string().unwrap();
    let other_target = harness
        .enrichment_store
        .get_target(&scan.run_id, &other_acct_work_id)
        .await
        .unwrap()
        .unwrap();
    harness
        .enrichment_store
        .insert_candidate(
            &scan.run_id,
            &other_target.target_id,
            &other_acct_work_id,
            "provider_lookup",
            &format!("provider:{PROVIDER_A}"),
            &auth_scope_a_str,
            MetadataSourceTier::Official,
            "canonical_external_id",
            Some("trove.provider-a:acct-a::item:private-2"),
            9_600,
            400,
            9_600,
            false,
            "strong",
            "{}",
            &json!({
                "provider_id": PROVIDER_A,
                "account_scope": "acct-a",
                "canonical_work_external_id": "item:private-2",
                "summary": "Cross-account summary that must conflict"
            })
            .to_string(),
            "cross-acct-digest-1",
        )
        .await
        .unwrap();

    let mismatch_target = harness
        .enrichment_store
        .get_target(&scan.run_id, &mismatch_work_id)
        .await
        .unwrap()
        .unwrap();
    harness
        .enrichment_store
        .insert_candidate(
            &scan.run_id,
            &mismatch_target.target_id,
            &mismatch_work_id,
            "provider_lookup",
            &format!("provider:{PROVIDER_A}"),
            &auth_scope_a_str,
            MetadataSourceTier::Official,
            "canonical_external_id",
            Some("trove.provider-a:acct-a::item:different-999"),
            9_600,
            400,
            9_600,
            false,
            "strong",
            "{}",
            &json!({
                "provider_id": PROVIDER_A,
                "account_scope": "acct-a",
                "canonical_work_external_id": "item:different-999",
                "summary": "Wrong canonical value summary that must conflict"
            })
            .to_string(),
            "wrong-val-digest-1",
        )
        .await
        .unwrap();

    engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let applied = engine
        .apply(
            &library,
            Some(&harness.management),
            ApplyRequest {
                run_id: scan.run_id.clone(),
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    assert_eq!(
        applied.applied_works, 1,
        "unscoped canonical work must accept account-authenticated refresh: {applied:?}"
    );
    assert_eq!(
        applied.conflicted_works, 2,
        "cross-account and wrong-value works must stay conflict_pending: {applied:?}"
    );
    let refreshed = library.get(shared_work_id).await.unwrap();
    assert_eq!(
        refreshed.properties.get(facts::SUMMARY_PROPERTY),
        Some(&json!("Enriched by acct-a"))
    );
    let untouched_other = library.get(other_acct_work_id.clone()).await.unwrap();
    assert_eq!(
        untouched_other.properties.get(facts::SUMMARY_PROPERTY),
        None
    );
    let untouched_mismatch = library.get(mismatch_work_id).await.unwrap();
    assert_eq!(
        untouched_mismatch.properties.get(facts::SUMMARY_PROPERTY),
        None
    );

    // 4. Verify an unauthenticated/shared candidate (`account_scope: None`) CANNOT
    //    overwrite an account-scoped (`acct-b`) canonical work.
    let scan_anon = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: vec![other_acct_work_id.clone()],
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let anon_target = harness
        .enrichment_store
        .get_target(&scan_anon.run_id, &other_acct_work_id)
        .await
        .unwrap()
        .unwrap();
    harness
        .enrichment_store
        .insert_candidate(
            &scan_anon.run_id,
            &anon_target.target_id,
            &other_acct_work_id,
            "provider_lookup",
            &format!("provider:{PROVIDER_A}"),
            "anon",
            MetadataSourceTier::Official,
            "canonical_external_id",
            Some("trove.provider-a::item:private-2"),
            9_600,
            400,
            9_600,
            false,
            "strong",
            "{}",
            &json!({
                "provider_id": PROVIDER_A,
                "canonical_work_external_id": "item:private-2",
                "summary": "Unauthenticated summary must not overwrite acct-b work"
            })
            .to_string(),
            "anon-over-scoped-digest-1",
        )
        .await
        .unwrap();
    engine
        .preview(
            &library,
            PreviewRequest {
                run_id: scan_anon.run_id.clone(),
                accept_threshold: AcceptThreshold::Strong,
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let applied_anon = engine
        .apply(
            &library,
            Some(&harness.management),
            ApplyRequest {
                run_id: scan_anon.run_id.clone(),
                pure_meta_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(applied_anon.applied_works, 0);
    assert_eq!(applied_anon.conflicted_works, 1);

    harness.close().await;
}

async fn seed_enrichment_batch(
    harness: &TestHarness,
    root: &Path,
    count: usize,
    patch: NormalizedMetadataPatch,
) -> (EnrichmentEngine, Vec<String>) {
    let library = harness.library();
    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(provider_a_info(MetadataLookupAuthMode::Anonymous, 20));
    let mut ids = Vec::new();
    for index in 0..count {
        let key = format!("work:shared-{index}");
        let filename = format!("shared-{index}.mp4");
        let file = harness
            .import_bytes(root, &filename, "video/mp4", key.as_bytes())
            .await;
        let (work_id, _, _) = seed_canonical_work(
            &library,
            PROVIDER_A,
            &key,
            &format!("media:shared-{index}"),
            &format!("Work {index}"),
            "Original Creator",
            "2026-04-01T12:00:00Z",
            &file,
            &filename,
            None,
        )
        .await;
        ids.push(work_id);
        fixture
            .insert_response(
                PROVIDER_A,
                Some(AuthScopeKey::Anonymous),
                &MetadataLookupKey::CanonicalExternalId {
                    provider: PROVIDER_A.into(),
                    key: key.clone(),
                },
                FixtureLookupEntry {
                    status: MetadataLookupStatus::Verified,
                    candidates: vec![sample_candidate(
                        PROVIDER_A,
                        &key,
                        MetadataLookupKeyKind::CanonicalExternalId,
                        MetadataSourceTier::Official,
                        9_900,
                        patch.clone(),
                    )],
                    retry_after_ms: None,
                    auth_required: false,
                    diagnostic: None,
                },
            )
            .unwrap();
    }
    (
        EnrichmentEngine::new(harness.enrichment_store.clone()).with_lookup_backend(fixture),
        ids,
    )
}

async fn preview_enrichment_batch(
    engine: &EnrichmentEngine,
    library: &Library,
    work_ids: &[String],
) -> trove_management::enrichment::PreviewReport {
    let scan = engine
        .scan(
            library,
            ScanRequest {
                work_ids: work_ids.to_vec(),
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
            library,
            PreviewRequest {
                run_id: scan.run_id,
                accept_threshold: AcceptThreshold::Strong,
                ..Default::default()
            },
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn lane_a_body_preserves_selected_summary_credit_and_undo() {
    use trove_core::library::media::{MediaMetadata, MetadataPriority};
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();
    let body = "New body paragraph. ".repeat(160);
    let (engine, ids) = seed_enrichment_batch(
        &harness,
        dir.path(),
        1,
        NormalizedMetadataPatch {
            summary: Some("Other summary".into()),
            body_text: Some(body.clone()),
            ..Default::default()
        },
    )
    .await;
    let work = &ids[0];
    let media = library.media();
    media
        .apply_metadata(
            work,
            &[MediaMetadata {
                provider: PROVIDER_B.into(),
                revision: "selected".into(),
                title: None,
                summary: Some("Selected summary".into()),
            }],
            &MetadataPriority {
                summary: vec![PROVIDER_B.into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let origin = media.metadata_credits(work).await.unwrap().summary.unwrap();
    let preview = preview_enrichment_batch(&engine, &library, &ids).await;
    for (field, action) in [("summary", "skip_owned"), ("body", "auto_apply")] {
        assert!(
            preview
                .decisions
                .iter()
                .any(|d| d.field_path == field && d.action == action)
        );
    }
    engine
        .apply(
            &library,
            Some(&harness.management),
            ApplyRequest {
                run_id: preview.run_id,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        library.catalog().read_work_body_text(work).await.unwrap(),
        Some(body)
    );
    assert_eq!(
        library.get(work.clone()).await.unwrap().properties[facts::SUMMARY_PROPERTY],
        "Selected summary"
    );
    assert_eq!(
        media.metadata_credits(work).await.unwrap().summary.as_ref(),
        Some(&origin)
    );
    assert_eq!(
        media
            .undo_metadata(work, &origin.command_id)
            .await
            .unwrap()
            .restored,
        ["summary"]
    );
    harness.close().await;
}

#[tokio::test]
async fn lane_b_reuses_author_within_batch_across_splits_and_on_next_run() {
    // Each atomic unit includes the Work, the author and an immutable revision.
    // Two IDs must reject the unit and three must allow exactly one per batch.
    for limit in [None, Some(2), Some(3)] {
        let dir = tempfile::tempdir().unwrap();
        let harness = TestHarness::open(dir.path()).await;
        let library = harness.library();
        let (engine, ids) = seed_enrichment_batch(
            &harness,
            dir.path(),
            3,
            NormalizedMetadataPatch {
                authors: vec![NormalizedMetadataAuthor {
                    external_id: Some("shared".into()),
                    display_name: "Shared Writer".into(),
                    username: None,
                    role: "writer".into(),
                    aliases: vec![],
                    source_url: None,
                    ext: None,
                }],
                ..Default::default()
            },
        )
        .await;
        for works in [&ids[..2], &ids[2..]] {
            let preview = preview_enrichment_batch(&engine, &library, works).await;
            let report = engine
                .apply(
                    &library,
                    Some(&harness.management),
                    ApplyRequest {
                        run_id: preview.run_id,
                        budget_limits: limit.map(|max_distinct_ids| ChangeSummaryBudgetLimits {
                            max_distinct_ids,
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            if limit == Some(2) {
                assert_eq!(report.lane_b_batches_committed, 0);
                assert_eq!(report.conflicted_works, works.len());
                continue;
            }
            assert_eq!(report.conflicted_works, 0);
            assert_eq!(
                report.lane_b_batches_committed,
                if limit.is_some() { works.len() } else { 1 }
            );
        }
        let mut writers = std::collections::BTreeSet::new();
        for work in &ids {
            let people = library.media().people(work).await.unwrap();
            let writers_for_work: Vec<_> = people.iter().filter(|p| p.role == "writer").collect();
            if limit == Some(2) {
                assert!(writers_for_work.is_empty());
                assert!(
                    library
                        .media()
                        .author_commands(work)
                        .await
                        .unwrap()
                        .is_empty()
                );
                continue;
            }
            assert_eq!(writers_for_work.len(), 1);
            writers.insert(writers_for_work[0].person_id.clone());
        }
        if limit != Some(2) {
            assert_eq!(writers.len(), 1);
        }
        harness.close().await;
    }
}

#[tokio::test]
async fn shared_author_survives_lane_b_packing_and_per_work_undo() {
    let dir = tempfile::tempdir().unwrap();
    let harness = TestHarness::open(dir.path()).await;
    let library = harness.library();
    let fixture = Arc::new(FixtureMetadataLookup::new());
    fixture.register_provider(provider_a_info(MetadataLookupAuthMode::Anonymous, 20));
    let mut works = vec![];
    for i in 0..3 {
        let name = format!("shared-{i}.mp4");
        let file = harness
            .import_bytes(dir.path(), &name, "video/mp4", name.as_bytes())
            .await;
        let key = format!("work:shared-{i}");
        let (work, _, _) = seed_canonical_work(
            &library,
            PROVIDER_A,
            &key,
            &format!("media:shared-{i}"),
            "Original",
            "Original author",
            "2026-07-01T00:00:00Z",
            &file,
            &name,
            None,
        )
        .await;
        works.push(work);
        let authors = ["actor", "director"]
            .into_iter()
            .map(|role| NormalizedMetadataAuthor {
                external_id: Some("shared-lee".into()),
                display_name: "Lee".into(),
                username: None,
                role: role.into(),
                aliases: vec![],
                source_url: None,
                ext: None,
            })
            .collect();
        fixture
            .insert_response(
                PROVIDER_A,
                Some(AuthScopeKey::Anonymous),
                &MetadataLookupKey::CanonicalExternalId {
                    provider: PROVIDER_A.into(),
                    key: key.clone(),
                },
                FixtureLookupEntry {
                    status: MetadataLookupStatus::Verified,
                    candidates: vec![sample_candidate(
                        PROVIDER_A,
                        &key,
                        MetadataLookupKeyKind::CanonicalExternalId,
                        MetadataSourceTier::Official,
                        10_000,
                        NormalizedMetadataPatch {
                            title: Some("Updated".into()),
                            authors,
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
    let engine =
        EnrichmentEngine::new(harness.enrichment_store.clone()).with_lookup_backend(fixture);
    let scan = engine
        .scan(
            &library,
            ScanRequest {
                work_ids: works.clone(),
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
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(preview.lane_b_view_fields.len(), 3);
    // Each standalone plan counts one Work, one new identity and one revision.
    let applied = engine
        .apply(
            &library,
            None,
            ApplyRequest {
                run_id: scan.run_id,
                budget_limits: Some(ChangeSummaryBudgetLimits {
                    max_distinct_ids: 6,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(applied.lane_b_batches_committed, 2);
    let media = library.media();
    let mut shared = None;
    for work in &works {
        let people = media.people(work).await.unwrap();
        let roles: Vec<_> = people.iter().filter(|p| p.name == "Lee").collect();
        assert_eq!(roles.len(), 2);
        assert_eq!(roles[0].role, "actor");
        assert_eq!(roles[1].role, "director");
        for role in roles {
            assert_eq!(
                role.person_id.as_str(),
                shared
                    .get_or_insert_with(|| role.person_id.clone())
                    .as_str()
            );
        }
    }
    let command = media
        .metadata_credits(&works[0])
        .await
        .unwrap()
        .title
        .unwrap()
        .command_id;
    assert!(media.undo_metadata(&works[1], &command).await.is_err());
    let undo = media.undo_metadata(&works[0], &command).await.unwrap();
    assert_eq!(undo.restored, ["title", "authors"]);
    let original = media.people(&works[0]).await.unwrap();
    assert_eq!(original.len(), 1);
    assert_eq!(original[0].name, "Original author");
    assert_eq!(media.people(&works[1]).await.unwrap().len(), 3);
    let person = shared.unwrap();
    assert!(library.get(person.clone()).await.unwrap().summary.alive);
    // A fresh lookup after the entire run must resolve a single persisted identity.
    let extra = trove_core::library::media::metadata::EnrichmentAuthor {
        external_id: Some("shared-lee".into()),
        display_name: "Lee".into(),
        role: "writer".into(),
        aliases: vec![],
        source_url: None,
    };
    let later = media
        .apply_metadata_authors(&works[0], PROVIDER_A, &[extra])
        .await
        .unwrap()
        .unwrap();
    let batches = media.author_commands(&works[0]).await.unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].command_id, later);
    assert_eq!(batches[0].authors.len(), 1);
    assert_eq!(batches[0].authors[0].person_id, person);
    assert_eq!(batches[0].authors[0].role, "writer");
    assert!(
        media
            .undo_metadata(&works[0], &command)
            .await
            .unwrap()
            .restored
            .is_empty()
    );
    assert!(
        media
            .undo_metadata_authors(&works[0], &later)
            .await
            .unwrap()
    );
    assert_eq!(media.people(&works[0]).await.unwrap(), original);
    harness.close().await;
}
