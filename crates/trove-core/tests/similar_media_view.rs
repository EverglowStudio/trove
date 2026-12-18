#![cfg(not(target_arch = "wasm32"))]

use std::sync::Arc;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemRef, Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, Assertion, CONFIRMED_PROPERTY, ExternalId,
        FILE_TYPE, MEDIA_SIMILARITY_SCHEMA_ID, MEDIA_SIMILARITY_SCHEMA_V2_ID,
        MEDIA_SIMILARITY_SCHEMA_V3_ID, Record, SIMILARITY_CANONICALIZE_NAMESPACE,
        SIMILARITY_CANONICALIZE_TYPE, SIMILARITY_CLUSTER_NAMESPACE, SIMILARITY_CLUSTER_TYPE,
        SIMILARITY_IGNORE_NAMESPACE, SIMILARITY_IGNORE_TYPE, SIMILARITY_MEMBER_RELATION,
        SOURCE_PROPERTY, WORK_ARTIFACT_RELATION, WORK_TYPE, assertion_mutation,
        facts::{
            self, MEDIA_ANALYSIS_VERSION, MEDIA_ANALYZED_HASH, MEDIA_BITRATE_BPS,
            MEDIA_CLARITY_FLAGS, MEDIA_CLARITY_GRADE, MEDIA_CLARITY_SCORE, MEDIA_CODEC,
            MEDIA_EFFECTIVE_RESOLUTION, MEDIA_FP_ALGO, MEDIA_FP_DIGEST, MEDIA_FPS_MILLI,
            MEDIA_MIME, MEDIA_PDQ_HEX, MEDIA_ROLE, MEDIA_VPDQ_SUMMARY, MediaRole,
            PRESENTATION_FACTS, PresentationFacts, SIM_ALGO_VERSION,
            SIM_CANONICALIZE_CREATED_AT_MS, SIM_CANONICALIZE_ID, SIM_CANONICALIZE_KEEP_FILE,
            SIM_CANONICALIZE_RECEIPT, SIM_CANONICALIZE_UNDONE, SIM_CLARITY_GRADE,
            SIM_CLARITY_SCORE, SIM_CLUSTER_KEY, SIM_CLUSTER_NUM, SIM_EFFECTIVE_RESOLUTION,
            SIM_IGNORE_SIGNATURE, SIM_IGNORED_AT_MS, SIM_MATCH_NOTE, SIM_MEDIA_KIND,
            SIM_MEMBER_COUNT, SIM_OVERLAP_MS, SIM_RANK, SIM_RECLAIMABLE_BYTES,
            SIM_SAVINGS_2GB_PLUS, SIM_SAVINGS_50MB_200MB, SIM_SAVINGS_200MB_500MB,
            SIM_SAVINGS_500MB_2GB, SIM_SAVINGS_BAND, SIM_SAVINGS_BANDS, SIM_SAVINGS_UNDER_50MB,
            SIM_SIMILARITY_BPS, SIM_SORT_ORDINAL, SIM_TIER, SIM_TIER_CLIP_OVERLAP,
            SIM_TIER_EDIT_MATCH, SIM_TIER_EXACT, SIM_TIER_HIGH_SIMILAR, SIM_TIERS,
            sim_ignore_signature, sim_savings_band,
        },
        record_mutation, schema,
    },
    views::{
        EntryIdentity, GroupValue, QueryRegistry, RENDERER_VERSION, SimilarMediaRefreshPlan,
        ViewFootprint, ViewLookupRequest, ViewPageRequest, ViewSpec, ViewTarget, Views,
        date_layout::{self, SimilarMediaNameInputs},
        localize_similar_media_refresh, parse_cluster_key_num,
        presets::{self, SIMILAR_MEDIA_QUERY, SIMILAR_MEDIA_VIEW, SIMILAR_MEDIA_VIEW_VERSION},
    },
};
use weft_core::{
    client::Client,
    items::{
        ItemChangeDelta, ItemChangeSummary, ItemPropertyDefinition, ItemPropertyMutation,
        ItemPropertyValue, ItemReadVersion, ItemSchemaCardinality, ItemSchemaValueType,
        PROPERTY_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY,
    },
    service::Owner,
};

fn new_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

async fn open_library(dir: &tempfile::TempDir, name: &str) -> (Arc<Owner>, Library) {
    let url = format!("sqlite:{}", dir.path().join(format!("{name}.db")).display());
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), name);
    library.catalog().initialize().await.unwrap();
    (owner, library)
}

async fn version_of(library: &Library) -> ItemReadVersion {
    ItemReadVersion::from(&library.state().await.unwrap())
}

async fn change_summary(
    owner: &Arc<Owner>,
    library: &Library,
    from: &ItemReadVersion,
    to: &ItemReadVersion,
) -> ItemChangeSummary {
    let space = library.space();
    let from = from.clone();
    let to = to.clone();
    let delta = owner
        .storage(move |store| {
            Box::pin(async move {
                store
                    .item_change_summary(&space, &from, &to)
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
            })
        })
        .await
        .unwrap();
    match delta {
        ItemChangeDelta::Summary(summary) => *summary,
        other => panic!("expected bounded ItemChangeSummary, got {other:?}"),
    }
}

struct SeededMedia {
    work_id: String,
    artifact_id: String,
    binding_id: String,
    file_id: String,
}

async fn seed_work_file_with_size(
    library: &Library,
    title: &str,
    original_name: &str,
    media_type: &str,
    hash_seed: &[u8],
    size: u64,
) -> SeededMedia {
    let hash = blake3::hash(hash_seed).to_hex().to_string();
    let presentation = serde_json::to_value(PresentationFacts {
        original_name: Some(original_name.into()),
        ..Default::default()
    })
    .unwrap();
    let created = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "work".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: title.into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "artifact".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: original_name.into(),
                    properties: [
                        (MEDIA_ROLE.into(), "primary".into()),
                        (MEDIA_MIME.into(), media_type.into()),
                        (PRESENTATION_FACTS.into(), presentation.clone()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: original_name.into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash,
                        size,
                        media_type: media_type.into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("work".into()),
                    child: ItemRef::Temp("artifact".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SOURCE_PROPERTY.into(), "fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "rep".into(),
                    parent: ItemRef::Temp("artifact".into()),
                    child: ItemRef::Temp("file".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SOURCE_PROPERTY.into(), "fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (MEDIA_MIME.into(), media_type.into()),
                        (PRESENTATION_FACTS.into(), presentation),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    SeededMedia {
        work_id: created.created_items["work"].clone(),
        artifact_id: created.created_items["artifact"].clone(),
        binding_id: created.created_edges["rep"].clone(),
        file_id: created.created_items["file"].clone(),
    }
}

async fn seed_work_file(
    library: &Library,
    title: &str,
    original_name: &str,
    media_type: &str,
    hash_seed: &[u8],
) -> SeededMedia {
    seed_work_file_with_size(library, title, original_name, media_type, hash_seed, 4096).await
}

struct MemberSpec<'a> {
    file_id: &'a str,
    cluster_key: &'a str,
    rank: i64,
    sort_ordinal: i64,
    clarity_score: i64,
    clarity_grade: &'a str,
    effective_resolution: i64,
    similarity_bps: i64,
    media_kind: &'a str,
    overlap_ms: Option<i64>,
    match_note: Option<&'a str>,
}

async fn create_cluster_with_savings(
    library: &Library,
    tier: &str,
    media_kind: &str,
    cluster_key: &str,
    member_count: i64,
    reclaimable_bytes: u64,
    members: &[MemberSpec<'_>],
) -> (String, Vec<String>) {
    let cluster_num = parse_cluster_key_num(cluster_key).expect("canonical cluster key") as i64;
    let savings_band = sim_savings_band(reclaimable_bytes);
    let mut cluster_props = ItemProperties::new();
    cluster_props.insert(SIM_TIER.into(), tier.into());
    cluster_props.insert(SIM_MEDIA_KIND.into(), media_kind.into());
    cluster_props.insert(SIM_CLUSTER_KEY.into(), cluster_key.into());
    cluster_props.insert(SIM_CLUSTER_NUM.into(), cluster_num.into());
    cluster_props.insert(SIM_MEMBER_COUNT.into(), member_count.into());
    cluster_props.insert(
        SIM_RECLAIMABLE_BYTES.into(),
        (reclaimable_bytes as i64).into(),
    );
    cluster_props.insert(SIM_SAVINGS_BAND.into(), savings_band.into());
    cluster_props.insert(SIM_ALGO_VERSION.into(), 1.into());

    let mut mutations = vec![
        record_mutation(
            "cluster".into(),
            Record {
                type_id: SIMILARITY_CLUSTER_TYPE.into(),
                title: cluster_key.into(),
                external_id: Some(ExternalId {
                    namespace: SIMILARITY_CLUSTER_NAMESPACE.into(),
                    value: format!("{tier}:{cluster_key}"),
                }),
                properties: cluster_props,
            },
        )
        .unwrap(),
    ];

    for (idx, member) in members.iter().enumerate() {
        let mut edge_props = ItemProperties::new();
        edge_props.insert(SIM_CLUSTER_KEY.into(), member.cluster_key.into());
        edge_props.insert(SIM_RANK.into(), member.rank.into());
        edge_props.insert(SIM_SORT_ORDINAL.into(), member.sort_ordinal.into());
        edge_props.insert(SIM_CLARITY_SCORE.into(), member.clarity_score.into());
        edge_props.insert(SIM_CLARITY_GRADE.into(), member.clarity_grade.into());
        edge_props.insert(
            SIM_EFFECTIVE_RESOLUTION.into(),
            member.effective_resolution.into(),
        );
        edge_props.insert(SIM_SIMILARITY_BPS.into(), member.similarity_bps.into());
        edge_props.insert(SIM_MEDIA_KIND.into(), member.media_kind.into());
        if let Some(overlap_ms) = member.overlap_ms {
            edge_props.insert(SIM_OVERLAP_MS.into(), overlap_ms.into());
        }
        if let Some(note) = member.match_note {
            edge_props.insert(SIM_MATCH_NOTE.into(), note.into());
        }
        mutations.push(
            assertion_mutation(
                format!("member-{idx}"),
                SIMILARITY_MEMBER_RELATION.into(),
                ItemRef::Temp("cluster".into()),
                ItemRef::Id(member.file_id.to_owned()),
                Assertion {
                    source: "trove:media-similarity".into(),
                    confirmed: true,
                    role: None,
                    properties: edge_props,
                },
            )
            .unwrap(),
        );
    }

    let created = library.apply(new_id(), None, mutations).await.unwrap();
    let cluster_id = created.created_items["cluster"].clone();
    let edge_ids = (0..members.len())
        .map(|idx| created.created_edges[&format!("member-{idx}")].clone())
        .collect();
    (cluster_id, edge_ids)
}

async fn create_cluster(
    library: &Library,
    tier: &str,
    media_kind: &str,
    cluster_key: &str,
    member_count: i64,
    members: &[MemberSpec<'_>],
) -> (String, Vec<String>) {
    create_cluster_with_savings(
        library,
        tier,
        media_kind,
        cluster_key,
        member_count,
        4096,
        members,
    )
    .await
}

#[tokio::test]
async fn media_similarity_schema_is_additive_v4_compatible_and_isolated_from_hydration_paths() {
    // 1. Contract constants are exported identically from both `facts` and `schema`.
    assert_eq!(
        MEDIA_SIMILARITY_SCHEMA_ID,
        schema::MEDIA_SIMILARITY_SCHEMA_ID
    );
    assert_eq!(
        MEDIA_SIMILARITY_SCHEMA_ID,
        facts::MEDIA_SIMILARITY_SCHEMA_ID
    );
    assert_eq!(
        MEDIA_SIMILARITY_SCHEMA_V2_ID,
        schema::MEDIA_SIMILARITY_SCHEMA_V2_ID
    );
    assert_eq!(
        MEDIA_SIMILARITY_SCHEMA_V2_ID,
        facts::MEDIA_SIMILARITY_SCHEMA_V2_ID
    );
    assert_eq!(
        MEDIA_SIMILARITY_SCHEMA_V3_ID,
        schema::MEDIA_SIMILARITY_SCHEMA_V3_ID
    );
    assert_eq!(
        MEDIA_SIMILARITY_SCHEMA_V3_ID,
        facts::MEDIA_SIMILARITY_SCHEMA_V3_ID
    );
    assert_eq!(SIMILARITY_CLUSTER_TYPE, schema::SIMILARITY_CLUSTER_TYPE);
    assert_eq!(SIMILARITY_CLUSTER_TYPE, facts::SIMILARITY_CLUSTER_TYPE);
    assert_eq!(SIMILARITY_IGNORE_TYPE, schema::SIMILARITY_IGNORE_TYPE);
    assert_eq!(
        SIMILARITY_CANONICALIZE_TYPE,
        schema::SIMILARITY_CANONICALIZE_TYPE
    );
    assert_eq!(
        SIMILARITY_MEMBER_RELATION,
        schema::SIMILARITY_MEMBER_RELATION
    );
    assert_eq!(
        SIMILARITY_MEMBER_RELATION,
        facts::SIMILARITY_MEMBER_RELATION
    );
    assert_eq!(MEDIA_VPDQ_SUMMARY, schema::MEDIA_VPDQ_SUMMARY);
    assert_eq!(SIM_SORT_ORDINAL, schema::SIM_SORT_ORDINAL);
    assert_eq!(SIM_CLUSTER_NUM, schema::SIM_CLUSTER_NUM);
    assert_eq!(SIM_RECLAIMABLE_BYTES, schema::SIM_RECLAIMABLE_BYTES);
    assert_eq!(SIM_SAVINGS_BAND, schema::SIM_SAVINGS_BAND);

    // Savings band boundaries & deterministic ignore signatures.
    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;
    assert_eq!(sim_savings_band(2 * GIB), SIM_SAVINGS_2GB_PLUS);
    assert_eq!(sim_savings_band(2 * GIB - 1), SIM_SAVINGS_500MB_2GB);
    assert_eq!(sim_savings_band(500 * MIB), SIM_SAVINGS_500MB_2GB);
    assert_eq!(sim_savings_band(200 * MIB), SIM_SAVINGS_200MB_500MB);
    assert_eq!(sim_savings_band(50 * MIB), SIM_SAVINGS_50MB_200MB);
    assert_eq!(sim_savings_band(50 * MIB - 1), SIM_SAVINGS_UNDER_50MB);
    assert_eq!(
        sim_ignore_signature(SIM_TIER_EXACT, ["BBBB", "aaaa", "AAAA"]),
        sim_ignore_signature(SIM_TIER_EXACT, ["aaaa", "bbbb"])
    );

    // 2. Base Catalog v4 schema remains untouched, while `RENDERER_VERSION`
    //    tracks renderer/naming rules and `trove:similar_media` stays at v3.
    assert_eq!(RENDERER_VERSION, 4);
    assert_eq!(SIMILAR_MEDIA_VIEW_VERSION, 3);
    assert_eq!(
        catalog::schema()
            .mutations()
            .unwrap()
            .iter()
            .filter(|m| matches!(m, ItemMutation::Create { .. }))
            .count(),
        82
    );

    // 3. ZERO `trove:media:*` or `trove:sim:*` property may enter HYDRATION_PATHS,
    //    and canonical schema builders are exported identically for downstream crates.
    assert_eq!(
        catalog::media_similarity().mutations().unwrap(),
        catalog::media_similarity_schema().mutations().unwrap()
    );
    assert_eq!(
        catalog::media_similarity().mutations().unwrap(),
        trove_core::library::catalog::Catalog::media_similarity_schema()
            .mutations()
            .unwrap()
    );
    assert_eq!(
        catalog::media_similarity_v2().mutations().unwrap(),
        catalog::media_similarity_schema_v2().mutations().unwrap()
    );
    assert_eq!(
        catalog::media_similarity_v2().mutations().unwrap(),
        trove_core::library::catalog::Catalog::media_similarity_schema_v2()
            .mutations()
            .unwrap()
    );
    assert_eq!(
        catalog::media_similarity_v3().mutations().unwrap(),
        catalog::media_similarity_schema_v3().mutations().unwrap()
    );
    assert_eq!(
        catalog::media_similarity_v3().mutations().unwrap(),
        trove_core::library::catalog::Catalog::media_similarity_schema_v3()
            .mutations()
            .unwrap()
    );
    let mut unindexed_checked = 0usize;
    let mut pdq_hex_checked = false;
    for mutation in catalog::schema::media_similarity().mutations().unwrap() {
        if let ItemMutation::Create {
            types, properties, ..
        } = mutation
            && types.iter().any(|ty| ty == PROPERTY_SCHEMA_TYPE)
        {
            let def: ItemPropertyDefinition =
                serde_json::from_value(properties[SCHEMA_DEFINITION_PROPERTY].clone()).unwrap();
            assert_eq!(def.cardinality, ItemSchemaCardinality::One);
            assert_ne!(
                def.name, SIM_CLUSTER_NUM,
                "immutable media-similarity-schema:v1 must not contain v2 trove:sim:cluster_num"
            );
            match def.name.as_str() {
                MEDIA_PDQ_HEX => {
                    assert_eq!(def.value_type, ItemSchemaValueType::String);
                    assert!(def.value_index, "trove:media:pdq_hex must be indexed");
                    pdq_hex_checked = true;
                }
                MEDIA_VPDQ_SUMMARY => {
                    assert_eq!(def.value_type, ItemSchemaValueType::Object);
                    assert!(
                        !def.value_index,
                        "trove:media:vpdq_summary must be unindexed"
                    );
                    unindexed_checked += 1;
                }
                SIM_OVERLAP_MS => {
                    assert_eq!(def.value_type, ItemSchemaValueType::Integer);
                    assert!(!def.value_index, "trove:sim:overlap_ms must be unindexed");
                    unindexed_checked += 1;
                }
                SIM_MATCH_NOTE => {
                    assert_eq!(def.value_type, ItemSchemaValueType::String);
                    assert!(!def.value_index, "trove:sim:match_note must be unindexed");
                    unindexed_checked += 1;
                }
                _ => {
                    assert!(
                        def.value_index,
                        "expected {} to be indexed in EAV",
                        def.name
                    );
                }
            }
        }
    }
    assert!(pdq_hex_checked);
    assert_eq!(unindexed_checked, 3);

    let v2_defs: Vec<ItemPropertyDefinition> = catalog::schema::media_similarity_v2()
        .mutations()
        .unwrap()
        .into_iter()
        .filter_map(|mutation| match mutation {
            ItemMutation::Create {
                types, properties, ..
            } if types.iter().any(|ty| ty == PROPERTY_SCHEMA_TYPE) => Some(
                serde_json::from_value(properties[SCHEMA_DEFINITION_PROPERTY].clone()).unwrap(),
            ),
            _ => None,
        })
        .collect();
    assert_eq!(v2_defs.len(), 1);
    assert_eq!(v2_defs[0].name, SIM_CLUSTER_NUM);
    assert_eq!(v2_defs[0].value_type, ItemSchemaValueType::Integer);
    assert_eq!(v2_defs[0].cardinality, ItemSchemaCardinality::One);
    assert!(v2_defs[0].value_index);

    let v3_defs: Vec<ItemPropertyDefinition> = catalog::schema::media_similarity_v3()
        .mutations()
        .unwrap()
        .into_iter()
        .filter_map(|mutation| match mutation {
            ItemMutation::Create {
                types, properties, ..
            } if types.iter().any(|ty| ty == PROPERTY_SCHEMA_TYPE) => Some(
                serde_json::from_value(properties[SCHEMA_DEFINITION_PROPERTY].clone()).unwrap(),
            ),
            _ => None,
        })
        .collect();
    assert_eq!(v3_defs.len(), 9);
    assert!(
        v3_defs
            .iter()
            .any(|d| d.name == SIM_RECLAIMABLE_BYTES && d.value_index)
    );
    assert!(
        v3_defs
            .iter()
            .any(|d| d.name == SIM_SAVINGS_BAND && d.value_index)
    );
    assert!(
        v3_defs
            .iter()
            .any(|d| d.name == SIM_CANONICALIZE_RECEIPT && !d.value_index)
    );

    // 4. Edge allowlist accepts all similarity member properties and rejects foreign keys.
    let mut allowed = ItemProperties::new();
    allowed.insert(SOURCE_PROPERTY.into(), "trove:media-similarity".into());
    allowed.insert(CONFIRMED_PROPERTY.into(), true.into());
    allowed.insert(SIM_CLUSTER_KEY.into(), "G00001".into());
    allowed.insert(SIM_RANK.into(), 1.into());
    allowed.insert(SIM_SORT_ORDINAL.into(), 10_001.into());
    allowed.insert(SIM_CLARITY_SCORE.into(), 9600.into());
    allowed.insert(SIM_CLARITY_GRADE.into(), "S".into());
    allowed.insert(SIM_EFFECTIVE_RESOLUTION.into(), 2160.into());
    allowed.insert(SIM_SIMILARITY_BPS.into(), 10_000.into());
    allowed.insert(SIM_MEDIA_KIND.into(), "video".into());
    allowed.insert(SIM_OVERLAP_MS.into(), 12_500.into());
    allowed.insert(SIM_MATCH_NOTE.into(), "CLIP".into());
    facts::validate_edge_properties(SIMILARITY_MEMBER_RELATION, &allowed).unwrap();

    let mut bad = allowed.clone();
    bad.insert(facts::VARIANT_KEY.into(), "original".into());
    assert!(facts::validate_edge_properties(SIMILARITY_MEMBER_RELATION, &bad).is_err());

    // 5. Catalog::initialize() is idempotent and passes assert_v4_compatible on re-init.
    let tmp = tempfile::tempdir().unwrap();
    let (owner, library) = open_library(&tmp, "schema-v4-compat").await;
    library.catalog().initialize().await.unwrap();
    library.catalog().initialize().await.unwrap();
    drop(library);
    owner.close().await.unwrap();
}

#[test]
fn similar_media_filename_rendering_formats_video_image_notes_zero_res_and_truncation() {
    assert_eq!(date_layout::format_similar_media_size(0), None);
    assert_eq!(
        date_layout::format_similar_media_size(512).as_deref(),
        Some("512B")
    );
    assert_eq!(
        date_layout::format_similar_media_size(850 * 1024).as_deref(),
        Some("850KB")
    );
    assert_eq!(
        date_layout::format_similar_media_size(482 * 1024 * 1024).as_deref(),
        Some("482MB")
    );
    assert_eq!(
        date_layout::format_similar_media_size((1.42 * 1024.0 * 1024.0 * 1024.0) as u64).as_deref(),
        Some("1.42GB")
    );
    assert_eq!(
        date_layout::format_similar_media_size((12.3 * 1024.0 * 1024.0 * 1024.0) as u64).as_deref(),
        Some("12.3GB")
    );

    // Video with resolution, file size, and no note.
    let video = date_layout::render_similar_media_name(&SimilarMediaNameInputs {
        cluster_key: "G00012",
        rank: 1,
        clarity_score: 9100,
        clarity_grade: "S",
        effective_resolution: 1080,
        file_size: 482 * 1024 * 1024,
        media_kind: "video",
        match_note: None,
        title: "Video Title",
        original_name: Some("clip.mp4"),
        mime: Some("video/mp4"),
        role: Some(MediaRole::Primary),
    })
    .unwrap();
    assert_eq!(video, "G00012 #01 [S 1080p Q91 482MB] Video Title.mp4");

    // EXACT note is omitted cleanly; duplicate extension in title is stripped.
    let exact = date_layout::render_similar_media_name(&SimilarMediaNameInputs {
        cluster_key: "G00001",
        rank: 2,
        clarity_score: 8100,
        clarity_grade: "A",
        effective_resolution: 1080,
        file_size: (1.42 * 1024.0 * 1024.0 * 1024.0) as u64,
        media_kind: "video",
        match_note: Some("EXACT"),
        title: "Video Title.mp4",
        original_name: Some("raw.mp4"),
        mime: Some("video/mp4"),
        role: Some(MediaRole::Primary),
    })
    .unwrap();
    assert_eq!(exact, "G00001 #02 [A 1080p Q81 1.42GB] Video Title.mp4");

    // Non-EXACT note (CLIP@04m12s) appears after size inside brackets.
    let clip = date_layout::render_similar_media_name(&SimilarMediaNameInputs {
        cluster_key: "G00001",
        rank: 3,
        clarity_score: 5200,
        clarity_grade: "C",
        effective_resolution: 720,
        file_size: 850 * 1024,
        media_kind: "video",
        match_note: Some("CLIP@04m12s"),
        title: "Video Title",
        original_name: Some("clip.mp4"),
        mime: Some("video/mp4"),
        role: Some(MediaRole::Primary),
    })
    .unwrap();
    assert_eq!(
        clip,
        "G00001 #03 [C 720p Q52 850KB CLIP@04m12s] Video Title.mp4"
    );

    // Image uses `px` suffix and corrects mismatched same-family MIME extension.
    let image = date_layout::render_similar_media_name(&SimilarMediaNameInputs {
        cluster_key: "G00002",
        rank: 1,
        clarity_score: 9400,
        clarity_grade: "S",
        effective_resolution: 2400,
        file_size: 512,
        media_kind: "image",
        match_note: Some("FLIP"),
        title: "Mountain View",
        original_name: Some("photo.jpg"),
        mime: Some("image/webp"),
        role: Some(MediaRole::Primary),
    })
    .unwrap();
    assert_eq!(
        image,
        "G00002 #01 [S 2400px Q94 512B FLIP] Mountain View.webp"
    );

    // Zero effective resolution omits the resolution token cleanly; zero file_size omits size.
    let no_res = date_layout::render_similar_media_name(&SimilarMediaNameInputs {
        cluster_key: "G00003",
        rank: 1,
        clarity_score: 9600,
        clarity_grade: "S",
        effective_resolution: 0,
        file_size: 0,
        media_kind: "video",
        match_note: None,
        title: "Unknown Res",
        original_name: Some("movie.mkv"),
        mime: Some("video/x-matroska"),
        role: Some(MediaRole::Primary),
    })
    .unwrap();
    assert_eq!(no_res, "G00003 #01 [S Q96] Unknown Res.mkv");

    // Overlong title truncates strictly within 245 bytes NFC while preserving extension FIRST.
    let long_title = "高清视频测试标题".repeat(40);
    let truncated = date_layout::render_similar_media_name(&SimilarMediaNameInputs {
        cluster_key: "G00004",
        rank: 1,
        clarity_score: 9100,
        clarity_grade: "S",
        effective_resolution: 2160,
        file_size: (12.3 * 1024.0 * 1024.0 * 1024.0) as u64,
        media_kind: "video",
        match_note: Some("EDITx2"),
        title: &long_title,
        original_name: Some("long.mp4"),
        mime: Some("video/mp4"),
        role: Some(MediaRole::Primary),
    })
    .unwrap();
    assert!(truncated.len() <= date_layout::DATE_LEAF_BUDGET_BYTES);
    assert!(truncated.starts_with("G00004 #01 [S 2160p Q91 12.3GB EDITx2] "));
    assert!(truncated.ends_with(".mp4"));
}

#[tokio::test]
async fn similar_media_view_renders_four_tiers_orders_by_sort_ordinal_and_requires_live_representations()
 {
    let tmp = tempfile::tempdir().unwrap();
    let (owner, library) = open_library(&tmp, "similar-media-render").await;

    let v1 = seed_work_file(&library, "Video Title", "v1.mp4", "video/mp4", b"v1-4k").await;
    let v2 = seed_work_file(&library, "Video Title", "v2.mp4", "video/mp4", b"v2-1080p").await;
    let v3 = seed_work_file(&library, "Clip Title", "v3.mp4", "video/mp4", b"v3-720p").await;
    let v4 = seed_work_file(
        &library,
        "Clip Backup",
        "v4.mkv",
        "video/x-matroska",
        b"v4-mkv",
    )
    .await;
    let img1 = seed_work_file(&library, "Poster Art", "img1.png", "image/png", b"img1").await;
    let img2 = seed_work_file(&library, "Poster Art", "img2.png", "image/png", b"img2").await;

    // Bare unrepresented file with NO visible Work/Artifact representation MUST be excluded
    // from `similar-media` (never rendered as a bare file).
    let unrepresented_file = library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "orphan-file".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: "Orphan Clip.mkv".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: blake3::hash(b"orphan-mkv").to_hex().to_string(),
                    size: 2048,
                    media_type: "video/x-matroska".into(),
                }),
            }],
        )
        .await
        .unwrap()
        .created_items["orphan-file"]
        .clone();

    // Cluster G00002 inserted BEFORE G00001 with higher sort_ordinal to prove SQL sort_ordinal order.
    let (_, g2_edges) = create_cluster(
        &library,
        SIM_TIER_EXACT,
        "image",
        "G00002",
        2,
        &[
            MemberSpec {
                file_id: &img2.file_id,
                cluster_key: "G00002",
                rank: 2,
                sort_ordinal: 20_002,
                clarity_score: 7800,
                clarity_grade: "B",
                effective_resolution: 1200,
                similarity_bps: 10_000,
                media_kind: "image",
                overlap_ms: None,
                match_note: Some("EXACT"),
            },
            MemberSpec {
                file_id: &img1.file_id,
                cluster_key: "G00002",
                rank: 1,
                sort_ordinal: 20_001,
                clarity_score: 9500,
                clarity_grade: "S",
                effective_resolution: 2400,
                similarity_bps: 10_000,
                media_kind: "image",
                overlap_ms: None,
                match_note: None,
            },
        ],
    )
    .await;

    // Cluster G00001 in `01-exact` with lower sort_ordinals (10_001, 10_002).
    let (_, g1_edges) = create_cluster(
        &library,
        SIM_TIER_EXACT,
        "video",
        "G00001",
        2,
        &[
            MemberSpec {
                file_id: &v2.file_id,
                cluster_key: "G00001",
                rank: 2,
                sort_ordinal: 10_002,
                clarity_score: 8100,
                clarity_grade: "A",
                effective_resolution: 1080,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: Some("EXACT"),
            },
            MemberSpec {
                file_id: &v1.file_id,
                cluster_key: "G00001",
                rank: 1,
                sort_ordinal: 10_001,
                clarity_score: 9600,
                clarity_grade: "S",
                effective_resolution: 2160,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
        ],
    )
    .await;

    // Singleton cluster (`member_count == 1`) MUST be filtered out by `SIM_MEMBER_COUNT >= 2`.
    create_cluster(
        &library,
        SIM_TIER_EXACT,
        "video",
        "G99999",
        1,
        &[MemberSpec {
            file_id: &v3.file_id,
            cluster_key: "G99999",
            rank: 1,
            sort_ordinal: 99_001,
            clarity_score: 5000,
            clarity_grade: "C",
            effective_resolution: 720,
            similarity_bps: 10_000,
            media_kind: "video",
            overlap_ms: None,
            match_note: None,
        }],
    )
    .await;

    // Cluster in `03-clip-overlap` with CLIP note + an unrepresented file that MUST be skipped.
    let (_, clip_edges) = create_cluster(
        &library,
        SIM_TIER_CLIP_OVERLAP,
        "video",
        "G00003",
        3,
        &[
            MemberSpec {
                file_id: &v3.file_id,
                cluster_key: "G00003",
                rank: 1,
                sort_ordinal: 30_001,
                clarity_score: 5200,
                clarity_grade: "C",
                effective_resolution: 720,
                similarity_bps: 8800,
                media_kind: "video",
                overlap_ms: Some(15_000),
                match_note: Some("CLIP"),
            },
            MemberSpec {
                file_id: &unrepresented_file,
                cluster_key: "G00003",
                rank: 2,
                sort_ordinal: 30_002,
                clarity_score: 4900,
                clarity_grade: "D",
                effective_resolution: 0,
                similarity_bps: 8300,
                media_kind: "video",
                overlap_ms: Some(15_000),
                match_note: Some("CLIP"),
            },
            MemberSpec {
                file_id: &v4.file_id,
                cluster_key: "G00003",
                rank: 3,
                sort_ordinal: 30_003,
                clarity_score: 4800,
                clarity_grade: "D",
                effective_resolution: 0,
                similarity_bps: 8200,
                media_kind: "video",
                overlap_ms: Some(15_000),
                match_note: Some("CLIP"),
            },
        ],
    )
    .await;

    // Cluster in `04-edit-match` with a deliberate rank tie to verify clean NFC disambiguation.
    create_cluster(
        &library,
        SIM_TIER_EDIT_MATCH,
        "video",
        "G00004",
        2,
        &[
            MemberSpec {
                file_id: &v1.file_id,
                cluster_key: "G00004",
                rank: 1,
                sort_ordinal: 40_001,
                clarity_score: 9000,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 9100,
                media_kind: "video",
                overlap_ms: None,
                match_note: Some("REENCODE"),
            },
            MemberSpec {
                file_id: &v2.file_id,
                cluster_key: "G00004",
                rank: 1,
                sort_ordinal: 40_002,
                clarity_score: 9000,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 9100,
                media_kind: "video",
                overlap_ms: None,
                match_note: Some("REENCODE"),
            },
        ],
    )
    .await;

    // Save & open via ViewStore to verify full `trove:view` round-trip.
    let store = library.view_store();
    store.initialize().await.unwrap();
    let (def, matching) = presets::similar_media_program().unwrap();
    assert_eq!(def.identity.id, SIMILAR_MEDIA_VIEW);
    assert_eq!(def.identity.version, SIMILAR_MEDIA_VIEW_VERSION);
    assert_eq!(def.query.id, SIMILAR_MEDIA_QUERY);
    let spec = ViewSpec::for_mount("similar-media", def, matching, Vec::new(), true);
    let view_item = store
        .create("similar-media".into(), None, spec, true)
        .await
        .unwrap()
        .created_items["view"]
        .clone();

    let plan = store.open_mount(view_item.clone()).await.unwrap();
    assert!(plan.has_partitioned_similar_media(&plan.root));
    assert!(plan.is_partitioned(&plan.root));

    // Root lists all 4 fixed tiers in exact order.
    let root_page = store
        .page_mount(
            view_item.clone(),
            ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory: plan.root.clone(),
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 16,
            },
        )
        .await
        .unwrap();
    let root_names: Vec<&str> = root_page.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(root_names, SIM_TIERS);

    let tier_key = |tier: &str| {
        let entry = root_page
            .entries
            .iter()
            .find(|e| e.name == tier)
            .expect("tier folder");
        let ViewTarget::Directory { key } = &entry.target else {
            panic!("expected tier directory");
        };
        key.clone()
    };

    // Tier `01-exact` lists non-empty savings band `05-under-50MB` (singleton `G99999` is excluded, empty bands omitted).
    let exact_tier_dir = tier_key(SIM_TIER_EXACT);
    let exact_bands_page = store
        .page_mount(
            view_item.clone(),
            ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory: exact_tier_dir.clone(),
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 16,
            },
        )
        .await
        .unwrap();
    let exact_band_names: Vec<&str> = exact_bands_page
        .entries
        .iter()
        .map(|e| e.name.as_str())
        .collect();
    assert_eq!(exact_band_names, vec![SIM_SAVINGS_UNDER_50MB]);
    let ViewTarget::Directory {
        key: exact_band_dir,
    } = exact_bands_page.entries[0].target.clone()
    else {
        panic!("expected savings band directory");
    };

    // Lookup inside `01-exact` matches `05-under-50MB` and rejects empty/unknown bands.
    let looked_band = store
        .lookup_mount(
            view_item.clone(),
            ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: exact_tier_dir.clone(),
                generation: plan.generation.clone(),
                name: SIM_SAVINGS_UNDER_50MB.into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        looked_band.entry.as_ref(),
        Some(&exact_bands_page.entries[0])
    );
    for absent in [
        SIM_SAVINGS_2GB_PLUS,
        SIM_SAVINGS_500MB_2GB,
        SIM_SAVINGS_200MB_500MB,
        SIM_SAVINGS_50MB_200MB,
        "G00001-G00100",
    ] {
        let missing = store
            .lookup_mount(
                view_item.clone(),
                ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: exact_tier_dir.clone(),
                    generation: plan.generation.clone(),
                    name: absent.into(),
                },
            )
            .await
            .unwrap();
        assert!(missing.entry.is_none(), "expected {absent} to be absent");
    }

    // Band `01-exact/05-under-50MB`: ordered by `sort_ordinal` (`G00001 #01`, `G00001 #02`, `G00002 #01`, `G00002 #02`).
    let exact_page = store
        .page_mount(
            view_item.clone(),
            ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory: exact_band_dir.clone(),
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 16,
            },
        )
        .await
        .unwrap();
    let exact_names: Vec<&str> = exact_page.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(
        exact_names,
        vec![
            "G00001 #01 [S 2160p Q96 4KB] Video Title.mp4",
            "G00001 #02 [A 1080p Q81 4KB] Video Title.mp4",
            "G00002 #01 [S 2400px Q95 4KB] Poster Art.png",
            "G00002 #02 [B 1200px Q78 4KB] Poster Art.png",
        ]
    );
    assert_eq!(
        exact_page.entries[0].identity,
        EntryIdentity::Representation {
            work: v1.work_id.clone(),
            artifact: v1.artifact_id.clone(),
            binding: v1.binding_id.clone(),
            file: v1.file_id.clone(),
            alias: Some(g1_edges[1].clone()),
        }
    );
    assert_eq!(
        exact_page.entries[2].identity,
        EntryIdentity::Representation {
            work: img1.work_id.clone(),
            artifact: img1.artifact_id.clone(),
            binding: img1.binding_id.clone(),
            file: img1.file_id.clone(),
            alias: Some(g2_edges[1].clone()),
        }
    );

    // Lookup inside `01-exact/05-under-50MB` matches paged entry exactly.
    let looked = store
        .lookup_mount(
            view_item.clone(),
            ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: exact_band_dir,
                generation: plan.generation.clone(),
                name: "G00001 #02 [A 1080p Q81 4KB] Video Title.mp4".into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(looked.entry.as_ref(), Some(&exact_page.entries[1]));

    // Tier `02-high-similar`: empty (0 bands).
    let high_page = store
        .page_mount(
            view_item.clone(),
            ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory: tier_key(SIM_TIER_HIGH_SIMILAR),
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 16,
            },
        )
        .await
        .unwrap();
    assert!(high_page.entries.is_empty());

    // Tier `03-clip-overlap`: `05-under-50MB` holds CLIP note, `eff_res == 0` omission, and bare unrepresented file skipped.
    let clip_bands = store
        .page_mount(
            view_item.clone(),
            ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory: tier_key(SIM_TIER_CLIP_OVERLAP),
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 16,
            },
        )
        .await
        .unwrap();
    assert_eq!(clip_bands.entries.len(), 1);
    assert_eq!(clip_bands.entries[0].name, SIM_SAVINGS_UNDER_50MB);
    let ViewTarget::Directory { key: clip_band_dir } = clip_bands.entries[0].target.clone() else {
        panic!("expected clip savings band directory");
    };
    let clip_page = store
        .page_mount(
            view_item.clone(),
            ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory: clip_band_dir,
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 16,
            },
        )
        .await
        .unwrap();
    let clip_names: Vec<&str> = clip_page.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(
        clip_names,
        vec![
            "G00003 #01 [C 720p Q52 4KB CLIP] Clip Title.mp4",
            "G00003 #03 [D Q48 4KB CLIP] Clip Backup.mkv",
        ]
    );
    assert_eq!(
        clip_page.entries[1].identity,
        EntryIdentity::Representation {
            work: v4.work_id.clone(),
            artifact: v4.artifact_id.clone(),
            binding: v4.binding_id.clone(),
            file: v4.file_id.clone(),
            alias: Some(clip_edges[2].clone()),
        }
    );

    // Tier `04-edit-match`: `05-under-50MB` rank tie disambiguated cleanly with ` (2)` before `.mp4`.
    let edit_bands = store
        .page_mount(
            view_item.clone(),
            ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory: tier_key(SIM_TIER_EDIT_MATCH),
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 16,
            },
        )
        .await
        .unwrap();
    assert_eq!(edit_bands.entries.len(), 1);
    assert_eq!(edit_bands.entries[0].name, SIM_SAVINGS_UNDER_50MB);
    let ViewTarget::Directory { key: edit_band_dir } = edit_bands.entries[0].target.clone() else {
        panic!("expected edit savings band directory");
    };
    let edit_page = store
        .page_mount(
            view_item.clone(),
            ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory: edit_band_dir,
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 16,
            },
        )
        .await
        .unwrap();
    let edit_names: Vec<&str> = edit_page.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(
        edit_names,
        vec![
            "G00004 #01 [S 1080p Q90 4KB REENCODE] Video Title.mp4",
            "G00004 #01 [S 1080p Q90 4KB REENCODE] Video Title (2).mp4",
        ]
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn similar_media_savings_bands_partition_clusters_and_filter_zero_byte_files() {
    let tmp = tempfile::tempdir().unwrap();
    let (owner, library) = open_library(&tmp, "similar-media-savings-bands").await;

    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;

    let a1 =
        seed_work_file_with_size(&library, "Huge A", "a1.mp4", "video/mp4", b"a1", 3 * GIB).await;
    let a2 = seed_work_file_with_size(
        &library,
        "Huge B",
        "a2.mp4",
        "video/mp4",
        b"a2",
        2 * GIB + 512 * MIB,
    )
    .await;
    let zero_stub =
        seed_work_file_with_size(&library, "Empty Stub", "empty.mp4", "video/mp4", b"", 0).await;
    let zero_stub_2 =
        seed_work_file_with_size(&library, "Empty Stub 2", "empty2.mp4", "video/mp4", b"", 0).await;
    let b1 = seed_work_file_with_size(
        &library,
        "Large A",
        "b1.mp4",
        "video/mp4",
        b"b1",
        1200 * MIB,
    )
    .await;
    let b2 = seed_work_file_with_size(&library, "Large B", "b2.mp4", "video/mp4", b"b2", 800 * MIB)
        .await;
    let c1 =
        seed_work_file_with_size(&library, "Med A", "c1.mp4", "video/mp4", b"c1", 400 * MIB).await;
    let c2 =
        seed_work_file_with_size(&library, "Med B", "c2.mp4", "video/mp4", b"c2", 350 * MIB).await;
    let d1 = seed_work_file_with_size(&library, "Small A", "d1.mp4", "video/mp4", b"d1", 100 * MIB)
        .await;
    let d2 =
        seed_work_file_with_size(&library, "Small B", "d2.mp4", "video/mp4", b"d2", 80 * MIB).await;
    let e1 =
        seed_work_file_with_size(&library, "Tiny A", "e1.mp4", "video/mp4", b"e1", 20 * MIB).await;
    let e2 =
        seed_work_file_with_size(&library, "Tiny B", "e2.mp4", "video/mp4", b"e2", 10 * MIB).await;
    let m1 = seed_work_file_with_size(&library, "Moved A", "m1.mp4", "video/mp4", b"m1", 600 * MIB)
        .await;
    let m2 = seed_work_file_with_size(&library, "Moved B", "m2.mp4", "video/mp4", b"m2", 550 * MIB)
        .await;

    // Band 01-2GB+: G00001 with 2 real videos + 1 represented 0-byte empty stub (stub MUST be filtered out).
    create_cluster_with_savings(
        &library,
        SIM_TIER_EXACT,
        "video",
        "G00001",
        3,
        2 * GIB + 512 * MIB,
        &[
            MemberSpec {
                file_id: &a1.file_id,
                cluster_key: "G00001",
                rank: 1,
                sort_ordinal: 1_001,
                clarity_score: 9600,
                clarity_grade: "S",
                effective_resolution: 2160,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
            MemberSpec {
                file_id: &zero_stub.file_id,
                cluster_key: "G00001",
                rank: 2,
                sort_ordinal: 1_002,
                clarity_score: 8500,
                clarity_grade: "A",
                effective_resolution: 1080,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
            MemberSpec {
                file_id: &a2.file_id,
                cluster_key: "G00001",
                rank: 3,
                sort_ordinal: 1_003,
                clarity_score: 8000,
                clarity_grade: "A",
                effective_resolution: 1080,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
        ],
    )
    .await;

    // Band 02-500MB-2GB: G00002 (800MB reclaimable).
    create_cluster_with_savings(
        &library,
        SIM_TIER_EXACT,
        "video",
        "G00002",
        2,
        800 * MIB,
        &[
            MemberSpec {
                file_id: &b1.file_id,
                cluster_key: "G00002",
                rank: 1,
                sort_ordinal: 2_001,
                clarity_score: 9200,
                clarity_grade: "S",
                effective_resolution: 2160,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
            MemberSpec {
                file_id: &b2.file_id,
                cluster_key: "G00002",
                rank: 2,
                sort_ordinal: 2_002,
                clarity_score: 7900,
                clarity_grade: "B",
                effective_resolution: 1080,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
        ],
    )
    .await;

    // Band 03-200MB-500MB: G00003 (350MB reclaimable).
    create_cluster_with_savings(
        &library,
        SIM_TIER_EXACT,
        "video",
        "G00003",
        2,
        350 * MIB,
        &[
            MemberSpec {
                file_id: &c1.file_id,
                cluster_key: "G00003",
                rank: 1,
                sort_ordinal: 3_001,
                clarity_score: 9100,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
            MemberSpec {
                file_id: &c2.file_id,
                cluster_key: "G00003",
                rank: 2,
                sort_ordinal: 3_002,
                clarity_score: 7700,
                clarity_grade: "B",
                effective_resolution: 720,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
        ],
    )
    .await;

    // Band 04-50MB-200MB: G00004 (80MB reclaimable).
    create_cluster_with_savings(
        &library,
        SIM_TIER_EXACT,
        "video",
        "G00004",
        2,
        80 * MIB,
        &[
            MemberSpec {
                file_id: &d1.file_id,
                cluster_key: "G00004",
                rank: 1,
                sort_ordinal: 4_001,
                clarity_score: 9000,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
            MemberSpec {
                file_id: &d2.file_id,
                cluster_key: "G00004",
                rank: 2,
                sort_ordinal: 4_002,
                clarity_score: 8000,
                clarity_grade: "A",
                effective_resolution: 720,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
        ],
    )
    .await;

    // Band 05-under-50MB: G00005 (10MB reclaimable).
    create_cluster_with_savings(
        &library,
        SIM_TIER_EXACT,
        "video",
        "G00005",
        2,
        10 * MIB,
        &[
            MemberSpec {
                file_id: &e1.file_id,
                cluster_key: "G00005",
                rank: 1,
                sort_ordinal: 5_001,
                clarity_score: 9000,
                clarity_grade: "S",
                effective_resolution: 720,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
            MemberSpec {
                file_id: &e2.file_id,
                cluster_key: "G00005",
                rank: 2,
                sort_ordinal: 5_002,
                clarity_score: 8000,
                clarity_grade: "A",
                effective_resolution: 480,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
        ],
    )
    .await;

    // A cluster containing ONLY 0-byte empty stubs produces 0 visible files cleanly.
    create_cluster_with_savings(
        &library,
        SIM_TIER_HIGH_SIMILAR,
        "video",
        "G00201",
        2,
        0,
        &[
            MemberSpec {
                file_id: &zero_stub.file_id,
                cluster_key: "G00201",
                rank: 1,
                sort_ordinal: 201_001,
                clarity_score: 5000,
                clarity_grade: "C",
                effective_resolution: 720,
                similarity_bps: 9900,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
            MemberSpec {
                file_id: &zero_stub_2.file_id,
                cluster_key: "G00201",
                rank: 2,
                sort_ordinal: 201_002,
                clarity_score: 4900,
                clarity_grade: "C",
                effective_resolution: 720,
                similarity_bps: 9900,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
        ],
    )
    .await;

    let views = library.views().unwrap();
    let plan = views
        .open(&presets::similar_media().identity)
        .await
        .unwrap();
    let root_page = views
        .page(ViewPageRequest {
            view: plan.definition.identity.clone(),
            directory: plan.root.clone(),
            generation: Some(plan.generation.clone()),
            after: String::new(),
            limit: 16,
        })
        .await
        .unwrap();
    let tier_dir = |tier: &str| {
        let entry = root_page
            .entries
            .iter()
            .find(|e| e.name == tier)
            .expect("tier dir");
        let ViewTarget::Directory { key } = &entry.target else {
            panic!("expected tier dir");
        };
        key.clone()
    };

    // Paginate `01-exact` savings bands with `limit = 1` and `limit = 2` to verify exact
    // descending savings order (`01-2GB+` .. `05-under-50MB`), `through`, and `has_more`.
    let exact_dir = tier_dir(SIM_TIER_EXACT);
    let mut band_entries = Vec::new();
    for page_limit in [1u32, 2u32] {
        let mut collected = Vec::new();
        let mut after = String::new();
        let mut pages_seen = 0usize;
        loop {
            let page = views
                .page(ViewPageRequest {
                    view: plan.definition.identity.clone(),
                    directory: exact_dir.clone(),
                    generation: Some(plan.generation.clone()),
                    after: after.clone(),
                    limit: page_limit,
                })
                .await
                .unwrap();
            pages_seen += 1;
            assert!(page.entries.len() <= page_limit as usize);
            collected.extend(page.entries);
            if !page.has_more {
                assert!(page.through.is_empty());
                break;
            }
            assert!(!page.through.is_empty());
            after = page.through;
        }
        let names: Vec<&str> = collected.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(names, SIM_SAVINGS_BANDS);
        assert_eq!(
            pages_seen,
            SIM_SAVINGS_BANDS.len().div_ceil(page_limit as usize)
        );
        band_entries = collected;
    }

    let band_members = |label: &str| {
        let entry = band_entries
            .iter()
            .find(|e| e.name == label)
            .expect("band dir");
        let ViewTarget::Directory { key } = entry.target.clone() else {
            panic!("expected band dir");
        };
        key
    };

    // Cold lookup for `"01-2GB+"` succeeds with `+` preserved cleanly.
    let top_lookup = views
        .lookup(ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: exact_dir.clone(),
            generation: plan.generation.clone(),
            name: SIM_SAVINGS_2GB_PLUS.into(),
        })
        .await
        .unwrap()
        .entry
        .expect("01-2GB+ must be discoverable via cold lookup");
    assert_eq!(top_lookup.name, SIM_SAVINGS_2GB_PLUS);

    // Band `01-2GB+` contains G00001 (#01 3.00GB, #03 2.50GB — 0-byte #02 skipped!).
    let b1_page = views
        .page(ViewPageRequest {
            view: plan.definition.identity.clone(),
            directory: band_members(SIM_SAVINGS_2GB_PLUS),
            generation: Some(plan.generation.clone()),
            after: String::new(),
            limit: 16,
        })
        .await
        .unwrap();
    let b1_names: Vec<&str> = b1_page.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(
        b1_names,
        vec![
            "G00001 #01 [S 2160p Q96 3.00GB] Huge A.mp4",
            "G00001 #03 [A 1080p Q80 2.50GB] Huge B.mp4",
        ]
    );
    assert!(
        b1_names.iter().all(|name| !name.contains("Empty Stub")),
        "0-byte empty stubs must never appear in similar-media: {b1_names:?}"
    );

    // Band `02-500MB-2GB` contains ONLY G00002 (1.17GB & 800MB).
    let b2_page = views
        .page(ViewPageRequest {
            view: plan.definition.identity.clone(),
            directory: band_members(SIM_SAVINGS_500MB_2GB),
            generation: Some(plan.generation.clone()),
            after: String::new(),
            limit: 16,
        })
        .await
        .unwrap();
    let b2_names: Vec<&str> = b2_page.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(
        b2_names,
        vec![
            "G00002 #01 [S 2160p Q92 1.17GB] Large A.mp4",
            "G00002 #02 [B 1080p Q79 800MB] Large B.mp4",
        ]
    );

    // Band `03-200MB-500MB` contains ONLY G00003.
    let b3_page = views
        .page(ViewPageRequest {
            view: plan.definition.identity.clone(),
            directory: band_members(SIM_SAVINGS_200MB_500MB),
            generation: Some(plan.generation.clone()),
            after: String::new(),
            limit: 16,
        })
        .await
        .unwrap();
    let b3_names: Vec<&str> = b3_page.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(
        b3_names,
        vec![
            "G00003 #01 [S 1080p Q91 400MB] Med A.mp4",
            "G00003 #02 [B 720p Q77 350MB] Med B.mp4",
        ]
    );

    // Regression: editing ONLY parent cluster's `SIM_SAVINGS_BAND` (`05-under-50MB` -> `02-500MB-2GB`)
    // moves BOTH live members cleanly into `02-500MB-2GB` and removes them from `05-under-50MB`.
    let (moved_cluster_id, _) = create_cluster_with_savings(
        &library,
        SIM_TIER_EXACT,
        "video",
        "G00010",
        2,
        10 * MIB,
        &[
            MemberSpec {
                file_id: &m1.file_id,
                cluster_key: "G00010",
                rank: 1,
                sort_ordinal: 10_001,
                clarity_score: 9000,
                clarity_grade: "S",
                effective_resolution: 2160,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
            MemberSpec {
                file_id: &m2.file_id,
                cluster_key: "G00010",
                rank: 2,
                sort_ordinal: 10_002,
                clarity_score: 8000,
                clarity_grade: "A",
                effective_resolution: 1080,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
        ],
    )
    .await;
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(moved_cluster_id),
                mutations: vec![
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: SIM_RECLAIMABLE_BYTES.into(),
                        value: ItemPropertyValue::Atomic((550 * MIB as i64).into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: SIM_SAVINGS_BAND.into(),
                        value: ItemPropertyValue::Atomic(SIM_SAVINGS_500MB_2GB.into()),
                    },
                ],
            }],
        )
        .await
        .unwrap();
    let moved_plan = views
        .open(&presets::similar_media().identity)
        .await
        .unwrap();
    let b5_after_move = views
        .page(ViewPageRequest {
            view: moved_plan.definition.identity.clone(),
            directory: band_members(SIM_SAVINGS_UNDER_50MB),
            generation: Some(moved_plan.generation.clone()),
            after: String::new(),
            limit: 16,
        })
        .await
        .unwrap();
    assert!(
        b5_after_move
            .entries
            .iter()
            .all(|e| !e.name.contains("Moved")),
        "moved cluster must vanish from source band 05-under-50MB: {:?}",
        b5_after_move
            .entries
            .iter()
            .map(|e| &e.name)
            .collect::<Vec<_>>()
    );
    let b2_after_move = views
        .page(ViewPageRequest {
            view: moved_plan.definition.identity.clone(),
            directory: band_members(SIM_SAVINGS_500MB_2GB),
            generation: Some(moved_plan.generation.clone()),
            after: String::new(),
            limit: 16,
        })
        .await
        .unwrap();
    let b2_after_move_names: Vec<&str> = b2_after_move
        .entries
        .iter()
        .map(|e| e.name.as_str())
        .collect();
    assert!(
        b2_after_move_names.contains(&"G00010 #01 [S 2160p Q90 600MB] Moved A.mp4")
            && b2_after_move_names.contains(&"G00010 #02 [A 1080p Q80 550MB] Moved B.mp4"),
        "both moved cluster members must appear in destination band 02-500MB-2GB: {b2_after_move_names:?}"
    );

    // Band `02-high-similar/05-under-50MB` has only 0-byte stubs -> opens cleanly with 0 files.
    let high_bands = views
        .page(ViewPageRequest {
            view: moved_plan.definition.identity.clone(),
            directory: tier_dir(SIM_TIER_HIGH_SIMILAR),
            generation: Some(moved_plan.generation.clone()),
            after: String::new(),
            limit: 16,
        })
        .await
        .unwrap();
    assert_eq!(high_bands.entries.len(), 1);
    assert_eq!(high_bands.entries[0].name, SIM_SAVINGS_UNDER_50MB);
    let ViewTarget::Directory {
        key: zero_only_band,
    } = high_bands.entries[0].target.clone()
    else {
        panic!("expected high-similar band dir");
    };
    let zero_only_page = views
        .page(ViewPageRequest {
            view: moved_plan.definition.identity.clone(),
            directory: zero_only_band,
            generation: Some(moved_plan.generation),
            after: String::new(),
            limit: 16,
        })
        .await
        .unwrap();
    assert!(zero_only_page.entries.is_empty());

    drop(library);
    owner.close().await.unwrap();
}

async fn localize_step(
    owner: &Arc<Owner>,
    library: &Library,
    plan: &trove_core::library::views::ViewPlan,
    from: &ItemReadVersion,
    to: &ItemReadVersion,
) -> (SimilarMediaRefreshPlan, ItemChangeSummary) {
    let summary = change_summary(owner, library, from, to).await;
    let space = library.space();
    let plan = plan.clone();
    let to_cloned = to.clone();
    let summary_cloned = summary.clone();
    let res = owner
        .storage(move |store| {
            Box::pin(async move {
                localize_similar_media_refresh(
                    store,
                    &space,
                    &to_cloned,
                    &plan,
                    &plan.root,
                    &summary_cloned,
                )
                .await
                .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
            })
        })
        .await
        .unwrap();
    (res, summary)
}

#[tokio::test]
async fn similar_media_refresh_localization_is_tier_scoped_and_isolated_from_media_fingerprints() {
    let tmp = tempfile::tempdir().unwrap();
    let (owner, library) = open_library(&tmp, "similar-media-refresh").await;

    let v1 = seed_work_file(&library, "Alpha", "a.mp4", "video/mp4", b"a").await;
    let v2 = seed_work_file(&library, "Beta", "b.mp4", "video/mp4", b"b").await;
    let unclustered = seed_work_file(&library, "Gamma", "c.mp4", "video/mp4", b"c").await;

    let views = library.views().unwrap();
    let sim_plan = views
        .open(&presets::similar_media().identity)
        .await
        .unwrap();
    let date_plan = views.open(&presets::date_type().identity).await.unwrap();
    let native_plan = views.open(&presets::native().identity).await.unwrap();
    let date_fp = ViewFootprint::of(&date_plan, &date_plan.root).unwrap();
    let native_fp = ViewFootprint::of(&native_plan, &native_plan.root).unwrap();
    let rated_def = presets::rated();
    let rated_views = Views::new(
        &library,
        QueryRegistry::new(vec![presets::rated_query()]).unwrap(),
        vec![rated_def.clone()],
    )
    .unwrap();
    let rated_plan = rated_views.open(&rated_def.identity).await.unwrap();
    let rated_fp = ViewFootprint::of(&rated_plan, &rated_plan.root).unwrap();
    for fp in [&date_fp, &native_fp, &rated_fp] {
        assert!(
            fp.properties
                .iter()
                .all(|key| !key.starts_with("trove:media:") && !key.starts_with("trove:sim:")),
            "existing view footprint must never hydrate trove:media:* or trove:sim:*"
        );
    }

    // 1. Writing per-file `trove:media:*` properties (including unindexed `MEDIA_VPDQ_SUMMARY`)
    //    MUST leave ALL views (`date-type`, `native`, `rated`, `similar-media`) Unchanged.
    let v_before_fp = version_of(&library).await;
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(v1.file_id.clone()),
                mutations: vec![
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_ANALYZED_HASH.into(),
                        value: ItemPropertyValue::Atomic("abcd".into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_ANALYSIS_VERSION.into(),
                        value: ItemPropertyValue::Atomic(1.into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_FP_ALGO.into(),
                        value: ItemPropertyValue::Atomic("vpdq".into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_FP_DIGEST.into(),
                        value: ItemPropertyValue::Atomic("deadbeef".into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_PDQ_HEX.into(),
                        value: ItemPropertyValue::Atomic("00".repeat(32).into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_VPDQ_SUMMARY.into(),
                        value: ItemPropertyValue::Atomic(serde_json::json!({
                            "frames": 64,
                            "duration_ms": 120_000,
                        })),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_CLARITY_SCORE.into(),
                        value: ItemPropertyValue::Atomic(9400.into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_CLARITY_GRADE.into(),
                        value: ItemPropertyValue::Atomic("S".into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_CLARITY_FLAGS.into(),
                        value: ItemPropertyValue::Atomic(0.into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_EFFECTIVE_RESOLUTION.into(),
                        value: ItemPropertyValue::Atomic(2160.into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_CODEC.into(),
                        value: ItemPropertyValue::Atomic("h265".into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_BITRATE_BPS.into(),
                        value: ItemPropertyValue::Atomic(12_000_000.into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: MEDIA_FPS_MILLI.into(),
                        value: ItemPropertyValue::Atomic(60_000.into()),
                    },
                ],
            }],
        )
        .await
        .unwrap();
    let v_after_fp = version_of(&library).await;
    let (res, fp_summary) =
        localize_step(&owner, &library, &sim_plan, &v_before_fp, &v_after_fp).await;
    assert_eq!(res, SimilarMediaRefreshPlan::Unchanged);
    assert!(!date_fp.matches_change_summary(&fp_summary));
    assert!(!native_fp.matches_change_summary(&fp_summary));
    assert!(!rated_fp.matches_change_summary(&fp_summary));

    // 1b. Creating `trove:similarity_ignore` and `trove:similarity_canonicalize_receipt` items
    //     MUST also leave ALL views (`date-type`, `native`, `rated`, `similar-media`) Unchanged.
    let ignore_sig = sim_ignore_signature(SIM_TIER_EXACT, ["aa".repeat(32), "bb".repeat(32)]);
    library
        .apply(
            new_id(),
            None,
            vec![
                record_mutation(
                    "ignore".into(),
                    Record {
                        type_id: SIMILARITY_IGNORE_TYPE.into(),
                        title: format!("ignore:{ignore_sig}"),
                        external_id: Some(ExternalId {
                            namespace: SIMILARITY_IGNORE_NAMESPACE.into(),
                            value: ignore_sig.clone(),
                        }),
                        properties: [
                            (SIM_IGNORE_SIGNATURE.into(), ignore_sig.into()),
                            (SIM_IGNORED_AT_MS.into(), 1_780_000_000_000i64.into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "receipt".into(),
                    Record {
                        type_id: SIMILARITY_CANONICALIZE_TYPE.into(),
                        title: "canon-1".into(),
                        external_id: Some(ExternalId {
                            namespace: SIMILARITY_CANONICALIZE_NAMESPACE.into(),
                            value: "canon-1".into(),
                        }),
                        properties: [
                            (SIM_CANONICALIZE_ID.into(), "canon-1".into()),
                            (SIM_CANONICALIZE_KEEP_FILE.into(), v1.file_id.clone().into()),
                            (SIM_CANONICALIZE_UNDONE.into(), false.into()),
                            (
                                SIM_CANONICALIZE_CREATED_AT_MS.into(),
                                1_780_000_000_001i64.into(),
                            ),
                            (
                                SIM_CANONICALIZE_RECEIPT.into(),
                                serde_json::json!({"dropped": []}),
                            ),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();
    let v_after_v3_aux = version_of(&library).await;
    let (res, aux_summary) =
        localize_step(&owner, &library, &sim_plan, &v_after_fp, &v_after_v3_aux).await;
    assert_eq!(res, SimilarMediaRefreshPlan::Unchanged);
    assert!(!date_fp.matches_change_summary(&aux_summary));
    assert!(!native_fp.matches_change_summary(&aux_summary));
    assert!(!rated_fp.matches_change_summary(&aux_summary));

    let assert_band_partial =
        |partial: &trove_core::library::views::SimilarMediaPartitionedRefresh,
         tier: &str,
         band: &str| {
            assert_eq!(partial.dirty_directories.len(), 1);
            assert_eq!(
                partial.dirty_directories[0].node,
                format!("similar_media:{tier}:bands")
            );
            assert_eq!(
                partial.dirty_directories[0].groups.last().map(|g| &g.value),
                Some(&GroupValue::Branch { id: tier.into() })
            );
            assert_eq!(partial.dirty_subtrees.len(), 1);
            assert_eq!(
                partial.dirty_subtrees[0].node,
                format!("similar_media:{tier}:{band}:members")
            );
            assert_eq!(partial.dirty_subtrees[0].groups.len(), 2);
            assert_eq!(
                partial.dirty_subtrees[0].groups[0].value,
                GroupValue::Branch { id: tier.into() }
            );
            assert_eq!(
                partial.dirty_subtrees[0].groups[1].value,
                GroupValue::Branch { id: band.into() }
            );
        };

    // 2. Creating a cluster `G00001` in `01-exact` / `05-under-50MB` dirties ONLY `01-exact`
    //    (dirty_directories) and `01-exact/05-under-50MB` (dirty_subtrees) for `similar-media`,
    //    leaving `date-type`, `native`, `rated` completely untouched!
    let (cluster_id, edges) = create_cluster(
        &library,
        SIM_TIER_EXACT,
        "video",
        "G00001",
        2,
        &[
            MemberSpec {
                file_id: &v1.file_id,
                cluster_key: "G00001",
                rank: 1,
                sort_ordinal: 10_001,
                clarity_score: 9600,
                clarity_grade: "S",
                effective_resolution: 2160,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
            MemberSpec {
                file_id: &v2.file_id,
                cluster_key: "G00001",
                rank: 2,
                sort_ordinal: 10_002,
                clarity_score: 8100,
                clarity_grade: "A",
                effective_resolution: 1080,
                similarity_bps: 10_000,
                media_kind: "video",
                overlap_ms: None,
                match_note: None,
            },
        ],
    )
    .await;
    let v_after_cluster = version_of(&library).await;
    let (res, cluster_summary) = localize_step(
        &owner,
        &library,
        &sim_plan,
        &v_after_v3_aux,
        &v_after_cluster,
    )
    .await;
    assert!(!date_fp.matches_change_summary(&cluster_summary));
    assert!(!native_fp.matches_change_summary(&cluster_summary));
    assert!(!rated_fp.matches_change_summary(&cluster_summary));
    let SimilarMediaRefreshPlan::Partial(partial) = res else {
        panic!("expected band-scoped Partial refresh, got {res:?}");
    };
    assert_band_partial(&partial, SIM_TIER_EXACT, SIM_SAVINGS_UNDER_50MB);

    // 3. Updating an edge rank/ordinal in `01-exact` dirties ONLY `01-exact/05-under-50MB`.
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::EditEdgeProperties {
                edge_id: edges[0].clone(),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: SIM_CLARITY_SCORE.into(),
                    value: ItemPropertyValue::Atomic(9700.into()),
                }],
            }],
        )
        .await
        .unwrap();
    let v_after_edge_edit = version_of(&library).await;
    let (res, edge_summary) = localize_step(
        &owner,
        &library,
        &sim_plan,
        &v_after_cluster,
        &v_after_edge_edit,
    )
    .await;
    assert!(!date_fp.matches_change_summary(&edge_summary));
    assert!(!native_fp.matches_change_summary(&edge_summary));
    assert!(!rated_fp.matches_change_summary(&edge_summary));
    let SimilarMediaRefreshPlan::Partial(partial) = res else {
        panic!("expected Partial on edge edit, got {res:?}");
    };
    assert_band_partial(&partial, SIM_TIER_EXACT, SIM_SAVINGS_UNDER_50MB);

    // 4. Renaming an unclustered Work yields Unchanged for `similar-media`;
    //    renaming a clustered Work dirties ONLY its cluster's savings band!
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(unclustered.work_id.clone()),
                title: "Gamma Renamed".into(),
            }],
        )
        .await
        .unwrap();
    let v_after_unclustered = version_of(&library).await;
    let (res, _) = localize_step(
        &owner,
        &library,
        &sim_plan,
        &v_after_edge_edit,
        &v_after_unclustered,
    )
    .await;
    assert_eq!(res, SimilarMediaRefreshPlan::Unchanged);

    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(v1.work_id.clone()),
                title: "Alpha Renamed".into(),
            }],
        )
        .await
        .unwrap();
    let v_after_clustered_rename = version_of(&library).await;
    let (res, _) = localize_step(
        &owner,
        &library,
        &sim_plan,
        &v_after_unclustered,
        &v_after_clustered_rename,
    )
    .await;
    let SimilarMediaRefreshPlan::Partial(partial) = res else {
        panic!("expected Partial on clustered work rename, got {res:?}");
    };
    assert_band_partial(&partial, SIM_TIER_EXACT, SIM_SAVINGS_UNDER_50MB);

    // 5. Removing a member's representation binding and deleting empty Artifact/Work dirties
    //    ONLY its savings band, immediately removes it from `similar-media`, and even adding a
    //    brand-new live `trove:similarity_member` edge while unrepresented NEVER resurrects it.
    library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Unlink {
                    edge_id: v2.binding_id.clone(),
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(v2.artifact_id.clone()),
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(v2.work_id.clone()),
                },
            ],
        )
        .await
        .unwrap();
    let v_after_soft_hide = version_of(&library).await;
    let (res, _) = localize_step(
        &owner,
        &library,
        &sim_plan,
        &v_after_clustered_rename,
        &v_after_soft_hide,
    )
    .await;
    let SimilarMediaRefreshPlan::Partial(partial) = res else {
        panic!("expected Partial on hiding member representation, got {res:?}");
    };
    assert_band_partial(&partial, SIM_TIER_EXACT, SIM_SAVINGS_UNDER_50MB);

    // Adding a brand-new live `trove:similarity_member` edge (plus updating `SIM_MEMBER_COUNT`
    // and `SIM_RECLAIMABLE_BYTES` within the SAME band) stays band-scoped and must NOT make
    // the hidden file reappear in `similar-media`.
    let mut new_sim_props = ItemProperties::new();
    new_sim_props.insert(SOURCE_PROPERTY.into(), "trove:media-similarity".into());
    new_sim_props.insert(CONFIRMED_PROPERTY.into(), true.into());
    new_sim_props.insert(SIM_CLUSTER_KEY.into(), "G00001".into());
    new_sim_props.insert(SIM_RANK.into(), 3.into());
    new_sim_props.insert(SIM_SORT_ORDINAL.into(), 10_003.into());
    new_sim_props.insert(SIM_CLARITY_SCORE.into(), 8000.into());
    new_sim_props.insert(SIM_CLARITY_GRADE.into(), "A".into());
    new_sim_props.insert(SIM_EFFECTIVE_RESOLUTION.into(), 1080.into());
    new_sim_props.insert(SIM_SIMILARITY_BPS.into(), 10_000.into());
    new_sim_props.insert(SIM_MEDIA_KIND.into(), "video".into());
    library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::EditProperties {
                    item: ItemRef::Id(cluster_id.clone()),
                    mutations: vec![
                        ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key: SIM_MEMBER_COUNT.into(),
                            value: ItemPropertyValue::Atomic(3.into()),
                        },
                        ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key: SIM_RECLAIMABLE_BYTES.into(),
                            value: ItemPropertyValue::Atomic(8192.into()),
                        },
                    ],
                },
                ItemMutation::Link {
                    temp_id: "new-sim-edge".into(),
                    parent: ItemRef::Id(cluster_id.clone()),
                    child: ItemRef::Id(v2.file_id.clone()),
                    relation: SIMILARITY_MEMBER_RELATION.into(),
                    types: Vec::new(),
                    name: "G00001#03".into(),
                    properties: new_sim_props,
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let v_after_new_edge = version_of(&library).await;
    let (res, _) = localize_step(
        &owner,
        &library,
        &sim_plan,
        &v_after_soft_hide,
        &v_after_new_edge,
    )
    .await;
    let SimilarMediaRefreshPlan::Partial(reconcile_partial) = res else {
        panic!("expected band-scoped Partial on cluster reconciliation, got {res:?}");
    };
    assert_band_partial(&reconcile_partial, SIM_TIER_EXACT, SIM_SAVINGS_UNDER_50MB);

    let reopened = views
        .open(&presets::similar_media().identity)
        .await
        .unwrap();
    let exact_page = views
        .page(ViewPageRequest {
            view: reopened.definition.identity.clone(),
            directory: partial.dirty_subtrees[0].clone(),
            generation: Some(reopened.generation),
            after: String::new(),
            limit: 16,
        })
        .await
        .unwrap();
    assert_eq!(exact_page.entries.len(), 1);
    assert!(exact_page.entries[0].name.contains("Alpha Renamed"));

    // 6. Deleting ONLY the Work item (lifecycle change on Work without touching
    //    `ARTIFACT_FILE_RELATION`) ALSO dirties only its cluster's savings band cleanly.
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(v1.work_id.clone()),
            }],
        )
        .await
        .unwrap();
    let v_after_work_hide = version_of(&library).await;
    let (res, _) = localize_step(
        &owner,
        &library,
        &sim_plan,
        &v_after_new_edge,
        &v_after_work_hide,
    )
    .await;
    let SimilarMediaRefreshPlan::Partial(partial) = res else {
        panic!("expected Partial on hiding clustered Work, got {res:?}");
    };
    assert_band_partial(&partial, SIM_TIER_EXACT, SIM_SAVINGS_UNDER_50MB);

    // 7. Regression: moving an existing cluster's `trove:sim:savings_band` from `05-under-50MB`
    //    to `02-500MB-2GB` AND editing a member edge in the SAME commit MUST still fall back to
    //    recompiling the cluster's whole tier (dirty_subtrees = [tier], dirty_directories = [])
    //    so the source band cannot retain stale CoW entries!
    library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::EditProperties {
                    item: ItemRef::Id(cluster_id.clone()),
                    mutations: vec![
                        ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key: SIM_RECLAIMABLE_BYTES.into(),
                            value: ItemPropertyValue::Atomic((600 * 1024 * 1024i64).into()),
                        },
                        ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key: SIM_SAVINGS_BAND.into(),
                            value: ItemPropertyValue::Atomic(SIM_SAVINGS_500MB_2GB.into()),
                        },
                    ],
                },
                ItemMutation::EditEdgeProperties {
                    edge_id: edges[0].clone(),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: SIM_CLARITY_SCORE.into(),
                        value: ItemPropertyValue::Atomic(9800.into()),
                    }],
                },
            ],
        )
        .await
        .unwrap();
    let v_after_band_move = version_of(&library).await;
    let (res, _) = localize_step(
        &owner,
        &library,
        &sim_plan,
        &v_after_work_hide,
        &v_after_band_move,
    )
    .await;
    let SimilarMediaRefreshPlan::Partial(tier_fallback) = res else {
        panic!("expected tier-level Partial on savings_band move + edge edit, got {res:?}");
    };
    assert!(tier_fallback.dirty_directories.is_empty());
    assert_eq!(tier_fallback.dirty_subtrees.len(), 1);
    assert_eq!(
        tier_fallback.dirty_subtrees[0].node,
        format!("similar_media:{SIM_TIER_EXACT}:bands")
    );

    // 8. Editing `trove:sim:tier` on an existing cluster safely falls back to Full.
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(cluster_id),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: SIM_TIER.into(),
                    value: ItemPropertyValue::Atomic(SIM_TIER_HIGH_SIMILAR.into()),
                }],
            }],
        )
        .await
        .unwrap();
    let v_after_tier_move = version_of(&library).await;
    let (res, _) = localize_step(
        &owner,
        &library,
        &sim_plan,
        &v_after_band_move,
        &v_after_tier_move,
    )
    .await;
    assert_eq!(res, SimilarMediaRefreshPlan::Full);

    drop(library);
    owner.close().await.unwrap();
}
