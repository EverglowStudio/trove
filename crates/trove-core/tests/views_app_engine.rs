#![cfg(not(target_arch = "wasm32"))]

use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemRef,
    ItemSpaceKey, Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION,
        COLLECTION_TYPE, CONFIRMED_PROPERTY, FILE_TYPE, IN_COLLECTION_RELATION,
        SIMILARITY_CLUSTER_TYPE, SIMILARITY_MEMBER_RELATION, SOURCE_PROPERTY, TAG_TYPE,
        WORK_ARTIFACT_RELATION, WORK_TAG_RELATION, WORK_TYPE,
        facts::{
            IS_PREFERRED, MEDIA_ANALYSIS_VERSION, MEDIA_BITRATE_BPS, MEDIA_CLARITY_GRADE,
            MEDIA_CLARITY_SCORE, MEDIA_EFFECTIVE_RESOLUTION, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE,
            PAGE_ORDINAL, PRESENTATION_FACTS, PresentationFacts, RATING100, SIM_ALGO_VERSION,
            SIM_CLARITY_GRADE, SIM_CLARITY_SCORE, SIM_CLUSTER_KEY, SIM_CLUSTER_NUM,
            SIM_EFFECTIVE_RESOLUTION, SIM_MEDIA_KIND, SIM_RANK, SIM_RECLAIMABLE_BYTES,
            SIM_SAVINGS_2GB_PLUS, SIM_SAVINGS_50MB_200MB, SIM_SAVINGS_200MB_500MB,
            SIM_SAVINGS_500MB_2GB, SIM_SAVINGS_UNDER_50MB, SIM_SORT_ORDINAL, SIM_TIER,
            SIM_TIER_CLIP_OVERLAP, SIM_TIER_EDIT_MATCH, SIM_TIER_EXACT, SIM_TIER_HIGH_SIMILAR,
            SOURCE_PROVIDER, TimeField, VARIANT_KEY,
        },
        projection::{RatingPatch, WorkMetadataPatch},
    },
    views::{
        ActionScope, AppPredicate, AppViewQuery, CREATED_VIEW, DEFAULT_PAGE_SIZE, FieldFormat,
        FieldOp, FieldPredicate, OrderDirection, OrderKind, ScopedOrder, VIEW_SPEC_VERSION,
        ViewActionSpec, ViewFieldDisplay, ViewLayout, ViewPresentation, ViewSource, ViewSpec,
        engine::{
            AggregatedWork, SimilarMemberRow, ViewAnchor, ViewCursor, ViewQueryRequest,
            ViewRowPayload, canonical_random_key_hex, cursor_binding_digest, scope_binding_digest,
        },
        presets,
    },
};
use weft_core::{
    ErrorCode,
    client::Client,
    items::{DIRECTORY_RELATION, DIRECTORY_TYPE, ItemQueryScope},
    service::Owner,
};

const OBJECTS_DIR_NAME: &str = "_objects";

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;

fn new_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn ts_shanghai(iso: &str) -> i64 {
    iso.parse::<jiff::Timestamp>().unwrap().as_millisecond()
}

async fn open_library(dir: &tempfile::TempDir, name: &str) -> (Arc<Owner>, Library) {
    let url = format!("sqlite:{}", dir.path().join(format!("{name}.db")).display());
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), name);
    library.catalog().initialize().await.unwrap();
    library.view_store().initialize().await.unwrap();
    (owner, library)
}

fn unwrap_work(payload: &ViewRowPayload) -> &AggregatedWork {
    match payload {
        ViewRowPayload::Work(w) => w,
        other => panic!("expected Work row, got {other:?}"),
    }
}

fn unwrap_similar(payload: &ViewRowPayload) -> &SimilarMemberRow {
    match payload {
        ViewRowPayload::SimilarMember(m) => m,
        other => panic!("expected SimilarMember row, got {other:?}"),
    }
}

struct SeededArtifactSpec<'a> {
    title: &'a str,
    media_kind: &'a str,
    media_mime: &'a str,
    page_ordinal: i64,
    latest_import_ms: Option<i64>,
    first_import_ms: Option<i64>,
    representations: Vec<(&'a str, &'a str, bool, u64)>, // (name, variant_key, is_preferred, size)
}

async fn seed_work_with_artifacts(
    library: &Library,
    title: &str,
    rating100: Option<i64>,
    artifacts: Vec<SeededArtifactSpec<'_>>,
) -> (String, Vec<String>, Vec<String>) {
    let mut work_props: ItemProperties = [(SOURCE_PROVIDER.into(), "fixture".into())].into();
    if let Some(r) = rating100 {
        work_props.insert(RATING100.into(), r.into());
    }
    let mut muts = vec![ItemMutation::Create {
        temp_id: "w".into(),
        kind: ItemContentKind::Metadata,
        types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
        title: title.into(),
        properties: work_props,
        file: None,
    }];
    let mut art_temps = Vec::new();
    let mut file_temps = Vec::new();
    for (ai, art) in artifacts.into_iter().enumerate() {
        let a_tmp = format!("a{ai}");
        let mut a_props: ItemProperties = [
            (MEDIA_KIND.into(), art.media_kind.into()),
            (MEDIA_MIME.into(), art.media_mime.into()),
            (MEDIA_ROLE.into(), "primary".into()),
            (PAGE_ORDINAL.into(), art.page_ordinal.into()),
        ]
        .into();
        if let Some(ms) = art.latest_import_ms {
            a_props.insert(TimeField::LatestImport.property().into(), ms.into());
        }
        if let Some(ms) = art.first_import_ms {
            a_props.insert(TimeField::FirstImport.property().into(), ms.into());
        }
        muts.push(ItemMutation::Create {
            temp_id: a_tmp.clone(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
            title: art.title.into(),
            properties: a_props,
            file: None,
        });
        muts.push(ItemMutation::Link {
            temp_id: format!("wa{ai}"),
            parent: ItemRef::Temp("w".into()),
            child: ItemRef::Temp(a_tmp.clone()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (SOURCE_PROPERTY.into(), "fixture".into()),
                (CONFIRMED_PROPERTY.into(), true.into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
        art_temps.push(a_tmp.clone());

        for (fi, (fname, vkey, pref, size)) in art.representations.into_iter().enumerate() {
            let f_tmp = format!("f{ai}_{fi}");
            let hash = blake3::hash(format!("{title}:{ai}:{fi}:{fname}").as_bytes())
                .to_hex()
                .to_string();
            let pres = serde_json::to_value(PresentationFacts {
                original_name: Some(fname.into()),
                ..Default::default()
            })
            .unwrap();
            muts.push(ItemMutation::Create {
                temp_id: f_tmp.clone(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: fname.into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash,
                    size,
                    media_type: art.media_mime.into(),
                }),
            });
            muts.push(ItemMutation::Link {
                temp_id: format!("af{ai}_{fi}"),
                parent: ItemRef::Temp(a_tmp.clone()),
                child: ItemRef::Temp(f_tmp.clone()),
                relation: ARTIFACT_FILE_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                properties: [
                    (SOURCE_PROPERTY.into(), "fixture".into()),
                    (CONFIRMED_PROPERTY.into(), true.into()),
                    (MEDIA_ROLE.into(), "primary".into()),
                    (VARIANT_KEY.into(), vkey.into()),
                    (IS_PREFERRED.into(), pref.into()),
                    (PRESENTATION_FACTS.into(), pres),
                ]
                .into(),
                order: ItemOrderTarget::End,
            });
            file_temps.push(f_tmp);
        }
    }
    let res = library.apply(new_id(), None, muts).await.unwrap();
    let work_id = res.created_items["w"].clone();
    let art_ids = art_temps
        .into_iter()
        .map(|t| res.created_items[&t].clone())
        .collect();
    let file_ids = file_temps
        .into_iter()
        .map(|t| res.created_items[&t].clone())
        .collect();
    (work_id, art_ids, file_ids)
}

struct SeededSimFile {
    work_id: String,
    file_id: String,
}

#[allow(clippy::too_many_arguments)]
async fn seed_sim_file(
    library: &Library,
    title: &str,
    size: u64,
    clarity_score: i64,
    clarity_grade: &str,
    eff_res: i64,
    bitrate: i64,
    import_ms: Option<i64>,
    rating100: Option<i64>,
) -> SeededSimFile {
    let hash = blake3::hash(format!("sim:{title}:{size}:{clarity_score}:{eff_res}:{bitrate}").as_bytes())
        .to_hex()
        .to_string();
    let mut work_props = ItemProperties::new();
    if let Some(r) = rating100 {
        work_props.insert(RATING100.into(), r.into());
    }
    let mut art_props: ItemProperties = [
        (MEDIA_KIND.into(), "video".into()),
        (MEDIA_MIME.into(), "video/mp4".into()),
        (MEDIA_ROLE.into(), "primary".into()),
    ]
    .into();
    if let Some(ms) = import_ms {
        art_props.insert(TimeField::LatestImport.property().into(), ms.into());
    }
    let file_props: ItemProperties = [
        (MEDIA_CLARITY_SCORE.into(), clarity_score.into()),
        (MEDIA_CLARITY_GRADE.into(), clarity_grade.into()),
        (MEDIA_EFFECTIVE_RESOLUTION.into(), eff_res.into()),
        (MEDIA_BITRATE_BPS.into(), bitrate.into()),
        (MEDIA_ANALYSIS_VERSION.into(), 2.into()),
    ]
    .into();
    let res = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: format!("Work {title}"),
                    properties: work_props,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: format!("Art {title}"),
                    properties: art_props,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: title.into(),
                    properties: file_props,
                    file: Some(ItemFile {
                        hash,
                        size,
                        media_type: "video/mp4".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("w".into()),
                    child: ItemRef::Temp("a".into()),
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
                    temp_id: "af".into(),
                    parent: ItemRef::Temp("a".into()),
                    child: ItemRef::Temp("f".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SOURCE_PROPERTY.into(), "fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    SeededSimFile {
        work_id: res.created_items["w"].clone(),
        file_id: res.created_items["f"].clone(),
    }
}

struct ClusterMemberSeed<'a> {
    file_id: String,
    rank: i64,
    ordinal: i64,
    clarity_score: i64,
    clarity_grade: &'a str,
    eff_res: i64,
}

async fn seed_cluster(
    library: &Library,
    cluster_key: &str,
    cluster_num: i64,
    tier: &str,
    reclaimable_bytes: u64,
    members: Vec<ClusterMemberSeed<'_>>,
) -> String {
    let mut muts = vec![ItemMutation::Create {
        temp_id: "c".into(),
        kind: ItemContentKind::Metadata,
        types: vec![SIMILARITY_CLUSTER_TYPE.into()],
        title: cluster_key.into(),
        properties: [
            (SIM_TIER.into(), tier.into()),
            (
                SIM_RECLAIMABLE_BYTES.into(),
                i64::try_from(reclaimable_bytes).unwrap().into(),
            ),
            (SIM_CLUSTER_KEY.into(), cluster_key.into()),
            (SIM_CLUSTER_NUM.into(), cluster_num.into()),
            (SIM_ALGO_VERSION.into(), 3.into()),
            (SIM_MEDIA_KIND.into(), "video".into()),
        ]
        .into(),
        file: None,
    }];
    for (idx, m) in members.into_iter().enumerate() {
        muts.push(ItemMutation::Link {
            temp_id: format!("m{idx}"),
            parent: ItemRef::Temp("c".into()),
            child: ItemRef::Id(m.file_id),
            relation: SIMILARITY_MEMBER_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (SIM_RANK.into(), m.rank.into()),
                (SIM_SORT_ORDINAL.into(), m.ordinal.into()),
                (SIM_CLARITY_SCORE.into(), m.clarity_score.into()),
                (SIM_CLARITY_GRADE.into(), m.clarity_grade.into()),
                (SIM_EFFECTIVE_RESOLUTION.into(), m.eff_res.into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
    }
    library.apply(new_id(), None, muts).await.unwrap().created_items["c"].clone()
}

fn find_seed_ordering_first_before_second(
    parent_scope: &[&str],
    first_id: &str,
    second_id: &str,
) -> String {
    for i in 0..10_000u32 {
        let seed = format!("seed-{i:04}");
        let h1 = canonical_random_key_hex(&seed, parent_scope, first_id);
        let h2 = canonical_random_key_hex(&seed, parent_scope, second_id);
        if h1 < h2 {
            return seed;
        }
    }
    panic!("failed to find deterministic ordering seed");
}

// ============================================================================
// A03: Cross-day Work merge, Asia/Shanghai day boundaries, multi-encoding
//      Artifact dedupe, scope filtering BEFORE merge, video deletion revert
// ============================================================================

#[tokio::test]
async fn a03_work_aggregation_cross_day_merge_scope_and_deletion_revert() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_library(&dir, "a03").await;

    // Work W_mixed: 2 images on 2026-03-10 (+08:00), 1 video at exact midnight 2026-03-11T00:00:00+08:00!
    // Image #1 has TWO encodings (orig preferred + webp) -> counts as ONE logical Artifact!
    let (w_mixed, w_mixed_arts, w_mixed_files) = seed_work_with_artifacts(
        &library,
        "Mixed Work",
        Some(80),
        vec![
            SeededArtifactSpec {
                title: "img-1",
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 1,
                latest_import_ms: Some(ts_shanghai("2026-03-10T10:00:00+08:00")),
                first_import_ms: None,
                representations: vec![
                    ("img1.jpg", "orig", true, 5000),
                    ("img1.webp", "webp", false, 2000),
                ],
            },
            SeededArtifactSpec {
                title: "img-2",
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 2,
                latest_import_ms: Some(ts_shanghai("2026-03-10T18:00:00+08:00")),
                first_import_ms: None,
                representations: vec![("img2.jpg", "orig", true, 4000)],
            },
            SeededArtifactSpec {
                title: "vid-3",
                media_kind: "video",
                media_mime: "video/mp4",
                page_ordinal: 3,
                latest_import_ms: Some(ts_shanghai("2026-03-11T00:00:00+08:00")),
                first_import_ms: None,
                representations: vec![("vid3.mp4", "orig", true, 90_000)],
            },
        ],
    )
    .await;

    // Work W_midnight_prev: 2026-03-10T23:59:59+08:00 -> MUST stay in 2026-03-10!
    let (w_prev_sec, _, _) = seed_work_with_artifacts(
        &library,
        "Just Before Midnight",
        None,
        vec![SeededArtifactSpec {
            title: "p1",
            media_kind: "image",
            media_mime: "image/png",
            page_ordinal: 1,
            latest_import_ms: Some(ts_shanghai("2026-03-10T23:59:59+08:00")),
            first_import_ms: None,
            representations: vec![("p1.png", "orig", true, 1000)],
        }],
    )
    .await;

    // Two Works with identical timestamp and title -> deterministic `work_id ASC` tie-break!
    let tie_ts = ts_shanghai("2026-03-10T15:00:00+08:00");
    let (w_tie1, _, _) = seed_work_with_artifacts(
        &library,
        "Identical Title",
        None,
        vec![SeededArtifactSpec {
            title: "t1",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(tie_ts),
            first_import_ms: None,
            representations: vec![("t1.jpg", "orig", true, 800)],
        }],
    )
    .await;
    let (w_tie2, _, _) = seed_work_with_artifacts(
        &library,
        "Identical Title",
        None,
        vec![SeededArtifactSpec {
            title: "t2",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(tie_ts),
            first_import_ms: None,
            representations: vec![("t2.jpg", "orig", true, 800)],
        }],
    )
    .await;

    // Work with ONLY `FirstImport` (no `LatestImport`) -> falls back cleanly to `FirstImport`.
    let (w_first_only, _, _) = seed_work_with_artifacts(
        &library,
        "First Import Only",
        None,
        vec![SeededArtifactSpec {
            title: "f1",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: None,
            first_import_ms: Some(ts_shanghai("2026-03-09T12:00:00+08:00")),
            representations: vec![("f1.jpg", "orig", true, 900)],
        }],
    )
    .await;

    // Work with NO import date -> lands in final `unknown-date` group (never mtime/clock!).
    let (w_undated, _, _) = seed_work_with_artifacts(
        &library,
        "Undated Work",
        None,
        vec![SeededArtifactSpec {
            title: "u1",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: None,
            first_import_ms: None,
            representations: vec![("u1.jpg", "orig", true, 500)],
        }],
    )
    .await;

    // Also create a raw `_objects` file to guarantee it never appears in Work queries.
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "obj".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: OBJECTS_DIR_NAME.into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: blake3::hash(b"raw-obj").to_hex().to_string(),
                    size: 42,
                    media_type: "application/octet-stream".into(),
                }),
            }],
        )
        .await
        .unwrap();

    let recent_spec = presets::app_builtin_views()
        .into_iter()
        .find(|p| p.id == "recent_imports")
        .unwrap()
        .spec;

    let page = library
        .view_engine()
        .query_spec(&recent_spec, ViewQueryRequest::default())
        .await
        .unwrap();

    let section_keys: Vec<&str> = page.sections.iter().map(|s| s.group_key.as_str()).collect();
    assert_eq!(
        section_keys,
        vec!["2026-03-11", "2026-03-10", "2026-03-09", "unknown-date"]
    );
    assert_eq!(page.rows.len(), 6);

    // Row 0: W_mixed in 2026-03-11 with complete 3 logical Artifacts (NOT 4 files!).
    let r0 = unwrap_work(&page.rows[0].payload);
    assert_eq!(r0.work_id, w_mixed);
    assert_eq!(r0.import_day.as_deref(), Some("2026-03-11"));
    assert_eq!(r0.media_count, 3);
    assert_eq!(r0.members.len(), 3);
    assert!(r0.has_video && r0.has_image);
    assert_eq!(r0.rating100, Some(80));
    assert_eq!(r0.members[0].representations.len(), 2);
    assert_eq!(
        r0.members[0].primary_representation.variant_key.as_deref(),
        Some("orig")
    );

    // Row 1: W_prev_sec in 2026-03-10 (23:59:59+08:00).
    let r1 = unwrap_work(&page.rows[1].payload);
    assert_eq!(r1.work_id, w_prev_sec);
    assert_eq!(r1.import_day.as_deref(), Some("2026-03-10"));

    // Rows 2 & 3: same timestamp tie-broken strictly by `work_id ASC`.
    let mut expected_ties = [w_tie1.clone(), w_tie2.clone()];
    expected_ties.sort();
    assert_eq!(unwrap_work(&page.rows[2].payload).work_id, expected_ties[0]);
    assert_eq!(unwrap_work(&page.rows[3].payload).work_id, expected_ties[1]);

    // Row 4: W_first_only via FirstImport fallback in 2026-03-09.
    let r4 = unwrap_work(&page.rows[4].payload);
    assert_eq!(r4.work_id, w_first_only);
    assert_eq!(r4.import_day.as_deref(), Some("2026-03-09"));

    // Row 5: W_undated in final `unknown-date` group with `None` timestamps.
    let r5 = unwrap_work(&page.rows[5].payload);
    assert_eq!(r5.work_id, w_undated);
    assert_eq!(r5.latest_import_ms, None);
    assert_eq!(r5.import_day, None);
    assert_eq!(page.rows[5].group_path, vec!["unknown-date"]);

    // Post-aggregation filter `work.hasVideo == true`: returns ONLY W_mixed with ALL 3 members!
    let mut has_video_spec = recent_spec.clone();
    has_video_spec.query.predicate = Some(AppPredicate::Field(FieldPredicate {
        field: "work.hasVideo".into(),
        op: FieldOp::Eq,
        value: Some(json!(true)),
    }));
    let vid_page = library
        .view_engine()
        .query_spec(&has_video_spec, ViewQueryRequest::default())
        .await
        .unwrap();
    assert_eq!(vid_page.rows.len(), 1);
    let vid_work = unwrap_work(&vid_page.rows[0].payload);
    assert_eq!(vid_work.work_id, w_mixed);
    assert_eq!(vid_work.members.len(), 3);
    assert!(vid_work.has_image && vid_work.has_video);

    // Scope admission BEFORE aggregation: link W_mixed + its 2 image Artifacts & their 3 Files
    // inside `scope_dir`, intentionally OMITTING the video Artifact/File from `scope_dir`.
    let scope_dir = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "sd".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "Scoped".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "l0".into(),
                    parent: ItemRef::Temp("sd".into()),
                    child: ItemRef::Id(w_mixed.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "w".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l1".into(),
                    parent: ItemRef::Temp("sd".into()),
                    child: ItemRef::Id(w_mixed_arts[0].clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "a0".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l2".into(),
                    parent: ItemRef::Temp("sd".into()),
                    child: ItemRef::Id(w_mixed_arts[1].clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "a1".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l3".into(),
                    parent: ItemRef::Temp("sd".into()),
                    child: ItemRef::Id(w_mixed_files[0].clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "f0".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l4".into(),
                    parent: ItemRef::Temp("sd".into()),
                    child: ItemRef::Id(w_mixed_files[1].clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "f1".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l5".into(),
                    parent: ItemRef::Temp("sd".into()),
                    child: ItemRef::Id(w_mixed_files[2].clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "f2".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap()
        .created_items["sd"]
        .clone();

    let scoped_page = library
        .view_engine()
        .query_spec(
            &recent_spec,
            ViewQueryRequest {
                scope: ItemQueryScope::Children {
                    parent: scope_dir,
                    relation: DIRECTORY_RELATION.into(),
                },
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(scoped_page.rows.len(), 1);
    let scoped_work = unwrap_work(&scoped_page.rows[0].payload);
    assert_eq!(scoped_work.work_id, w_mixed);
    assert!(!scoped_work.has_video, "unauthorized video must not leak into Work aggregation");
    assert_eq!(scoped_work.media_count, 2);
    assert_eq!(scoped_work.import_day.as_deref(), Some("2026-03-10"));

    // Delete the video Artifact from W_mixed -> W_mixed reverts to 2026-03-10, exits `hasVideo`,
    // and keeps `rating100 == Some(80)` intact!
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(w_mixed_arts[2].clone()),
            }],
        )
        .await
        .unwrap();

    let after_del = library
        .view_engine()
        .query_spec(&recent_spec, ViewQueryRequest::default())
        .await
        .unwrap();
    let w_mixed_after = after_del
        .rows
        .iter()
        .map(|r| unwrap_work(&r.payload))
        .find(|w| w.work_id == w_mixed)
        .unwrap();
    assert_eq!(w_mixed_after.import_day.as_deref(), Some("2026-03-10"));
    assert_eq!(w_mixed_after.media_count, 2);
    assert!(!w_mixed_after.has_video);
    assert_eq!(w_mixed_after.rating100, Some(80));

    let after_del_vid = library
        .view_engine()
        .query_spec(&has_video_spec, ViewQueryRequest::default())
        .await
        .unwrap();
    assert!(after_del_vid.rows.is_empty());
}

// ============================================================================
// A06: Explicit Work Rating Clear (0 / Clear deletes property), 1..=5 stars ->
//      20..=100, historical 0 stays Present, 79 != >= 80, locks & OCC
// ============================================================================

#[tokio::test]
async fn a06_explicit_rating_clear_star_semantics_locks_and_occ() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_library(&dir, "a06").await;
    let catalog = library.catalog();

    let (w_star, _, _) = seed_work_with_artifacts(&library, "Star Work", None, vec![]).await;
    let (w_hist_zero, _, _) =
        seed_work_with_artifacts(&library, "Hist Zero", Some(0), vec![]).await;
    let (w_hist_79, _, _) = seed_work_with_artifacts(&library, "Hist 79", Some(79), vec![]).await;
    let (w_hist_80, _, _) = seed_work_with_artifacts(&library, "Hist 80", Some(80), vec![]).await;

    // 1..=5 stars map strictly to 20, 40, 60, 80, 100.
    for stars in 1u8..=5 {
        let patch = WorkMetadataPatch::for_stars(stars).unwrap();
        catalog
            .patch_work_metadata(&w_star, &patch, None, None)
            .await
            .unwrap();
        let raw = library.get(w_star.clone()).await.unwrap();
        assert_eq!(
            raw.properties.get(RATING100).and_then(|v| v.as_i64()),
            Some(i64::from(stars) * 20)
        );
    }
    assert_eq!(
        WorkMetadataPatch::for_stars(6).unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    // Ambiguous patch (`rating100: Some(40)` + `clear_rating100: true`) rejected before writes.
    let ambiguous = WorkMetadataPatch {
        rating100: Some(40),
        clear_rating100: true,
        ..Default::default()
    };
    assert_eq!(
        catalog
            .patch_work_metadata(&w_star, &ambiguous, None, None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    // Lock `rating100` -> Clear without `force_locked` skips cleanly without deleting property.
    let lock_patch = WorkMetadataPatch {
        lock_fields: vec!["rating100".into()],
        ..Default::default()
    };
    catalog
        .patch_work_metadata(&w_star, &lock_patch, None, None)
        .await
        .unwrap();

    let clear_patch = WorkMetadataPatch::for_stars(0).unwrap();
    assert_eq!(clear_patch.rating_patch().unwrap(), RatingPatch::Clear);
    let skipped = catalog
        .patch_work_metadata(&w_star, &clear_patch, None, None)
        .await
        .unwrap();
    assert!(skipped.skipped_locked_fields.contains(&"rating100".to_owned()));
    assert_eq!(
        library
            .get(w_star.clone())
            .await
            .unwrap()
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        Some(100)
    );

    // Stale expected_graph_version aborts with `ErrorCode::Aborted`.
    let stale_ver = library.state().await.unwrap().applied_version;
    let bump = WorkMetadataPatch {
        user_note: Some("bump version".into()),
        ..Default::default()
    };
    catalog
        .patch_work_metadata(&w_star, &bump, None, None)
        .await
        .unwrap();
    let force_clear = WorkMetadataPatch {
        clear_rating100: true,
        force_locked: true,
        ..Default::default()
    };
    assert_eq!(
        catalog
            .patch_work_metadata(&w_star, &force_clear, Some(stale_ver), None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );

    // Force-clear with current version explicitly removes `trove:rating100`!
    let cur_ver = library.state().await.unwrap().applied_version;
    let cleared = catalog
        .patch_work_metadata(&w_star, &force_clear, Some(cur_ver), None)
        .await
        .unwrap();
    assert!(cleared.applied_fields.contains(&"rating100".to_owned()));
    assert!(
        !library
            .get(w_star.clone())
            .await
            .unwrap()
            .properties
            .contains_key(RATING100),
        "Clear must remove trove:rating100 property completely"
    );

    // Verify rated (`Present`), unrated (`Missing`), and 4-star (`>= 80`) filters in AppViewEngine:
    let rated_preset = presets::app_builtin_views()
        .into_iter()
        .find(|p| p.id == "rated")
        .unwrap()
        .spec;
    let rated_page = library
        .view_engine()
        .query_spec(&rated_preset, ViewQueryRequest::default())
        .await
        .unwrap();
    let rated_ids: BTreeSet<String> = rated_page
        .rows
        .iter()
        .map(|r| unwrap_work(&r.payload).work_id.clone())
        .collect();
    // Historical 0, 79, and 80 are ALL Present (rated); cleared `w_star` is Missing (unrated)!
    assert_eq!(
        rated_ids,
        BTreeSet::from([w_hist_zero.clone(), w_hist_79.clone(), w_hist_80.clone()])
    );

    // Missing filter returns ONLY `w_star`.
    let mut unrated_spec = rated_preset.clone();
    unrated_spec.query.predicate = Some(AppPredicate::Field(FieldPredicate {
        field: "work.rating100".into(),
        op: FieldOp::Missing,
        value: None,
    }));
    let unrated_page = library
        .view_engine()
        .query_spec(&unrated_spec, ViewQueryRequest::default())
        .await
        .unwrap();
    assert_eq!(unrated_page.rows.len(), 1);
    assert_eq!(unwrap_work(&unrated_page.rows[0].payload).work_id, w_star);

    // 4-star filter (`>= 80`): `79` MUST NOT match, ONLY `80` matches!
    let mut four_star_spec = rated_preset.clone();
    four_star_spec.query.predicate = Some(AppPredicate::Field(FieldPredicate {
        field: "work.rating100".into(),
        op: FieldOp::Gte,
        value: Some(json!(80)),
    }));
    let four_page = library
        .view_engine()
        .query_spec(&four_star_spec, ViewQueryRequest::default())
        .await
        .unwrap();
    assert_eq!(four_page.rows.len(), 1);
    assert_eq!(unwrap_work(&four_page.rows[0].payload).work_id, w_hist_80);
}

// ============================================================================
// G01: 4 tiers, 5 savings-band thresholds, skip empty bands, intra-band shuffle
//      without cross-band leakage, invalid cluster/member exclusion, clarity ties
// ============================================================================

#[tokio::test]
async fn g01_similar_four_levels_savings_bands_dedupe_exclusions_and_clarity_order() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_library(&dir, "g01").await;

    // 1. Group A (95, 70) and Group B (90, 80) in SAME (01-exact, 01-2GB+),
    //    and Group C (97, 91) in DIFFERENT band (01-exact, 02-500MB-2GB).
    let a95 = seed_sim_file(&library, "A-95", 5000, 95, "A", 2160, 8_000_000, None, Some(100)).await;
    let a70 = seed_sim_file(&library, "A-70", 4000, 70, "C", 1080, 4_000_000, None, None).await;
    let b90 = seed_sim_file(&library, "B-90", 5000, 90, "A", 2160, 8_000_000, None, Some(80)).await;
    let b80 = seed_sim_file(&library, "B-80", 4000, 80, "B", 1080, 4_000_000, None, None).await;
    let c97 = seed_sim_file(&library, "C-97", 5000, 97, "A", 2160, 9_000_000, None, None).await;
    let c91 = seed_sim_file(&library, "C-91", 4000, 91, "A", 2160, 8_500_000, None, None).await;

    // Bind a95 to a SECOND Work so we verify multi-work binding preservation!
    let extra_w = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w2".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Second Work Binding".into(),
                    properties: [(RATING100.into(), 60.into())].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a2".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Second Art".into(),
                    properties: [(MEDIA_ROLE.into(), "attachment".into())].into(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("w2".into()),
                    child: ItemRef::Temp("a2".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "af".into(),
                    parent: ItemRef::Temp("a2".into()),
                    child: ItemRef::Id(a95.file_id.clone()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(MEDIA_ROLE.into(), "attachment".into())].into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap()
        .created_items["w2"]
        .clone();

    let cluster_a = seed_cluster(
        &library,
        "G00001",
        1,
        SIM_TIER_EXACT,
        2 * GIB, // exact boundary -> 01-2GB+
        vec![
            ClusterMemberSeed {
                file_id: a70.file_id.clone(),
                rank: 2,
                ordinal: 2,
                clarity_score: 70,
                clarity_grade: "C",
                eff_res: 1080,
            },
            ClusterMemberSeed {
                file_id: a95.file_id.clone(),
                rank: 1,
                ordinal: 1,
                clarity_score: 95,
                clarity_grade: "A",
                eff_res: 2160,
            },
            // Duplicate edge to same File ID `a95` -> MUST deduplicate cleanly!
            ClusterMemberSeed {
                file_id: a95.file_id.clone(),
                rank: 99,
                ordinal: 99,
                clarity_score: 95,
                clarity_grade: "A",
                eff_res: 2160,
            },
        ],
    )
    .await;
    let cluster_b = seed_cluster(
        &library,
        "G00002",
        2,
        SIM_TIER_EXACT,
        2 * GIB + 10,
        vec![
            ClusterMemberSeed {
                file_id: b80.file_id.clone(),
                rank: 2,
                ordinal: 2,
                clarity_score: 80,
                clarity_grade: "B",
                eff_res: 1080,
            },
            ClusterMemberSeed {
                file_id: b90.file_id.clone(),
                rank: 1,
                ordinal: 1,
                clarity_score: 90,
                clarity_grade: "A",
                eff_res: 2160,
            },
        ],
    )
    .await;
    let _cluster_c = seed_cluster(
        &library,
        "G00003",
        3,
        SIM_TIER_EXACT,
        2 * GIB - 1, // exact boundary -> 02-500MB-2GB
        vec![
            ClusterMemberSeed {
                file_id: c97.file_id.clone(),
                rank: 1,
                ordinal: 1,
                clarity_score: 97,
                clarity_grade: "A",
                eff_res: 2160,
            },
            ClusterMemberSeed {
                file_id: c91.file_id.clone(),
                rank: 2,
                ordinal: 2,
                clarity_score: 91,
                clarity_grade: "A",
                eff_res: 2160,
            },
        ],
    )
    .await;

    // 2. Remaining exact band boundaries across other tiers (skip empty bands in tier 4!):
    let band_cases = [
        ("B500", SIM_TIER_HIGH_SIMILAR, 500 * MIB, SIM_SAVINGS_500MB_2GB),
        ("B499", SIM_TIER_HIGH_SIMILAR, 500 * MIB - 1, SIM_SAVINGS_200MB_500MB),
        ("B200", SIM_TIER_CLIP_OVERLAP, 200 * MIB, SIM_SAVINGS_200MB_500MB),
        ("B199", SIM_TIER_CLIP_OVERLAP, 200 * MIB - 1, SIM_SAVINGS_50MB_200MB),
        ("B050", SIM_TIER_EDIT_MATCH, 50 * MIB, SIM_SAVINGS_50MB_200MB),
        ("B049", SIM_TIER_EDIT_MATCH, 50 * MIB - 1, SIM_SAVINGS_UNDER_50MB),
    ];
    for (idx, (tag, tier, bytes, _expected_band)) in band_cases.iter().enumerate() {
        let f1 = seed_sim_file(&library, &format!("{tag}-1"), 2000, 85, "B", 1080, 3_000_000, None, None).await;
        let f2 = seed_sim_file(&library, &format!("{tag}-2"), 1500, 75, "C", 720, 2_000_000, None, None).await;
        seed_cluster(
            &library,
            &format!("G0001{idx}"),
            10 + idx as i64,
            tier,
            *bytes,
            vec![
                ClusterMemberSeed {
                    file_id: f1.file_id,
                    rank: 1,
                    ordinal: 1,
                    clarity_score: 85,
                    clarity_grade: "B",
                    eff_res: 1080,
                },
                ClusterMemberSeed {
                    file_id: f2.file_id,
                    rank: 2,
                    ordinal: 2,
                    clarity_score: 75,
                    clarity_grade: "C",
                    eff_res: 720,
                },
            ],
        )
        .await;
    }

    // 3. Invalid clusters that MUST ALL be hidden:
    //    - Singleton cluster
    //    - Duplicate-File-ID-only cluster (2 edges -> 1 file)
    //    - 0-byte member cluster
    //    - Orphan/unrepresented file cluster (no Work binding)
    let solo = seed_sim_file(&library, "Solo", 3000, 90, "A", 1080, 3_000_000, None, None).await;
    let zero_file = seed_sim_file(&library, "Zero", 0, 90, "A", 1080, 3_000_000, None, None).await;
    let orphan_file_id = library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "of".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: "Orphan".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: blake3::hash(b"orphan-sim").to_hex().to_string(),
                    size: 5000,
                    media_type: "video/mp4".into(),
                }),
            }],
        )
        .await
        .unwrap()
        .created_items["of"]
        .clone();

    let hidden_singleton = seed_cluster(
        &library,
        "G99001",
        99001,
        SIM_TIER_EXACT,
        5 * GIB,
        vec![ClusterMemberSeed {
            file_id: solo.file_id.clone(),
            rank: 1,
            ordinal: 1,
            clarity_score: 90,
            clarity_grade: "A",
            eff_res: 1080,
        }],
    )
    .await;
    let hidden_dup_only = seed_cluster(
        &library,
        "G99002",
        99002,
        SIM_TIER_EXACT,
        5 * GIB,
        vec![
            ClusterMemberSeed {
                file_id: solo.file_id.clone(),
                rank: 1,
                ordinal: 1,
                clarity_score: 90,
                clarity_grade: "A",
                eff_res: 1080,
            },
            ClusterMemberSeed {
                file_id: solo.file_id.clone(),
                rank: 2,
                ordinal: 2,
                clarity_score: 90,
                clarity_grade: "A",
                eff_res: 1080,
            },
        ],
    )
    .await;
    let hidden_zero = seed_cluster(
        &library,
        "G99003",
        99003,
        SIM_TIER_EXACT,
        5 * GIB,
        vec![
            ClusterMemberSeed {
                file_id: solo.file_id.clone(),
                rank: 1,
                ordinal: 1,
                clarity_score: 90,
                clarity_grade: "A",
                eff_res: 1080,
            },
            ClusterMemberSeed {
                file_id: zero_file.file_id,
                rank: 2,
                ordinal: 2,
                clarity_score: 90,
                clarity_grade: "A",
                eff_res: 1080,
            },
        ],
    )
    .await;
    let hidden_orphan = seed_cluster(
        &library,
        "G99004",
        99004,
        SIM_TIER_EXACT,
        5 * GIB,
        vec![
            ClusterMemberSeed {
                file_id: solo.file_id,
                rank: 1,
                ordinal: 1,
                clarity_score: 90,
                clarity_grade: "A",
                eff_res: 1080,
            },
            ClusterMemberSeed {
                file_id: orphan_file_id,
                rank: 2,
                ordinal: 2,
                clarity_score: 90,
                clarity_grade: "A",
                eff_res: 1080,
            },
        ],
    )
    .await;

    // 4. Equal-clarity tie-break cluster (clarity_score=80 for all 5 files):
    //    t1: res 2160
    //    t2: res 1080, bitrate 8M
    //    t3: res 1080, bitrate 4M, size 9000
    //    t4 & t5: res 1080, bitrate 4M, size 5000 -> tie-broken by file_id ASC!
    let t1 = seed_sim_file(&library, "Tie-1-res", 5000, 80, "B", 2160, 2_000_000, None, None).await;
    let t2 = seed_sim_file(&library, "Tie-2-br", 5000, 80, "B", 1080, 8_000_000, None, None).await;
    let t3 = seed_sim_file(&library, "Tie-3-sz", 9000, 80, "B", 1080, 4_000_000, None, None).await;
    let t4 = seed_sim_file(&library, "Tie-4-id", 5000, 80, "B", 1080, 4_000_000, None, None).await;
    let t5 = seed_sim_file(&library, "Tie-5-id", 5000, 80, "B", 1080, 4_000_000, None, None).await;
    let tie_cluster = seed_cluster(
        &library,
        "G00050",
        50,
        SIM_TIER_EDIT_MATCH,
        10 * MIB, // 05-under-50MB
        vec![
            ClusterMemberSeed { file_id: t5.file_id.clone(), rank: 5, ordinal: 5, clarity_score: 80, clarity_grade: "B", eff_res: 1080 },
            ClusterMemberSeed { file_id: t3.file_id.clone(), rank: 3, ordinal: 3, clarity_score: 80, clarity_grade: "B", eff_res: 1080 },
            ClusterMemberSeed { file_id: t1.file_id.clone(), rank: 1, ordinal: 1, clarity_score: 80, clarity_grade: "B", eff_res: 2160 },
            ClusterMemberSeed { file_id: t4.file_id.clone(), rank: 4, ordinal: 4, clarity_score: 80, clarity_grade: "B", eff_res: 1080 },
            ClusterMemberSeed { file_id: t2.file_id.clone(), rank: 2, ordinal: 2, clarity_score: 80, clarity_grade: "B", eff_res: 1080 },
        ],
    )
    .await;

    // Pick deterministic seed putting Cluster B BEFORE Cluster A in (01-exact, 01-2GB+).
    let seed_b_before_a = find_seed_ordering_first_before_second(
        &[SIM_TIER_EXACT, SIM_SAVINGS_2GB_PLUS],
        &cluster_b,
        &cluster_a,
    );
    let mut sim_spec = presets::app_builtin_views()
        .into_iter()
        .find(|p| p.id == "similar")
        .unwrap()
        .spec;
    for order in &mut sim_spec.query.orders {
        if let OrderKind::Random { seed } = &mut order.kind {
            *seed = seed_b_before_a.clone();
        }
    }

    let page = library
        .view_engine()
        .query_spec(
            &sim_spec,
            ViewQueryRequest {
                limit: 128,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Hidden clusters must NEVER appear.
    let hidden_set = BTreeSet::from([
        hidden_singleton,
        hidden_dup_only,
        hidden_zero,
        hidden_orphan,
    ]);
    for row in &page.rows {
        let m = unwrap_similar(&row.payload);
        assert!(
            !hidden_set.contains(&m.cluster.cluster_id),
            "invalid cluster leaked: {}",
            m.cluster.cluster_key
        );
    }

    // Check exact order of first 6 rows in `01-exact`:
    // `01-2GB+`: [B-90, B-80, A-95, A-70]
    // `02-500MB-2GB`: [C-97, C-91] — C NEVER crosses into 01-2GB+!
    let first6: Vec<(&str, &str)> = page.rows[..6]
        .iter()
        .map(|r| {
            let m = unwrap_similar(&r.payload);
            (m.cluster.savings_band.as_str(), m.file_title.as_str())
        })
        .collect();
    assert_eq!(
        first6,
        vec![
            (SIM_SAVINGS_2GB_PLUS, "B-90"),
            (SIM_SAVINGS_2GB_PLUS, "B-80"),
            (SIM_SAVINGS_2GB_PLUS, "A-95"),
            (SIM_SAVINGS_2GB_PLUS, "A-70"),
            (SIM_SAVINGS_500MB_2GB, "C-97"),
            (SIM_SAVINGS_500MB_2GB, "C-91"),
        ]
    );

    // Check preserved metadata + deduplication + multi-work binding on A-95!
    let a95_row = unwrap_similar(&page.rows[2].payload);
    assert_eq!(a95_row.cluster.cluster_key, "G00001");
    assert_eq!(a95_row.cluster.valid_member_count, 2);
    assert_eq!(a95_row.original_rank, 1);
    assert_eq!(a95_row.clarity_rank, 1);
    assert_eq!(a95_row.analysis_version.as_deref(), Some("2"));
    let bound_work_ids: BTreeSet<&str> = a95_row
        .work_bindings
        .iter()
        .map(|b| b.work_id.as_str())
        .collect();
    assert_eq!(
        bound_work_ids,
        BTreeSet::from([a95.work_id.as_str(), extra_w.as_str()])
    );

    // Check all 4 tiers appear in canonical order and empty bands are skipped!
    let tier_sections: Vec<&str> = page
        .sections
        .iter()
        .filter(|s| s.level == 0)
        .map(|s| s.group_key.as_str())
        .collect();
    assert_eq!(
        tier_sections,
        vec![
            SIM_TIER_EXACT,
            SIM_TIER_HIGH_SIMILAR,
            SIM_TIER_CLIP_OVERLAP,
            SIM_TIER_EDIT_MATCH
        ]
    );
    let exact_bands: Vec<&str> = page
        .sections
        .iter()
        .filter(|s| s.level == 1 && s.path[0] == SIM_TIER_EXACT)
        .map(|s| s.group_key.as_str())
        .collect();
    assert_eq!(exact_bands, vec![SIM_SAVINGS_2GB_PLUS, SIM_SAVINGS_500MB_2GB]);

    // Check equal-clarity tie-breaks inside `tie_cluster`!
    let tie_ids: Vec<String> = page
        .rows
        .iter()
        .map(|r| unwrap_similar(&r.payload))
        .filter(|m| m.cluster.cluster_id == tie_cluster)
        .map(|m| m.file_id.clone())
        .collect();
    let mut last_two = [t4.file_id.clone(), t5.file_id.clone()];
    last_two.sort();
    assert_eq!(
        tie_ids,
        vec![t1.file_id, t2.file_id, t3.file_id, last_two[0].clone(), last_two[1].clone()]
    );
}

// ============================================================================
// G02: Persistent random seed stability across pagination, reopen & insertion;
//      re-randomize changes order cleanly without mutating original_rank
// ============================================================================

#[tokio::test]
async fn g02_persistent_random_seed_stability_and_rerandomize() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("g02.db");
    let url = format!("sqlite:{}", db_path.display());

    let (view_id, cluster_ids, initial_order) = {
        let owner = Owner::open(&url).await.unwrap();
        let library = Library::new(Client::direct(owner), "g02");
        library.catalog().initialize().await.unwrap();
        library.view_store().initialize().await.unwrap();

        let mut cluster_ids = Vec::new();
        for i in 0..8usize {
            let f1 = seed_sim_file(&library, &format!("C{i}-hi"), 4000, 95, "A", 2160, 8_000_000, None, None).await;
            let f2 = seed_sim_file(&library, &format!("C{i}-lo"), 3000, 75, "C", 1080, 4_000_000, None, None).await;
            let cid = seed_cluster(
                &library,
                &format!("G{:05}", i + 1),
                (i + 1) as i64,
                SIM_TIER_EXACT,
                3 * GIB,
                vec![
                    ClusterMemberSeed { file_id: f1.file_id, rank: 1, ordinal: 1, clarity_score: 95, clarity_grade: "A", eff_res: 2160 },
                    ClusterMemberSeed { file_id: f2.file_id, rank: 2, ordinal: 2, clarity_score: 75, clarity_grade: "C", eff_res: 1080 },
                ],
            )
            .await;
            cluster_ids.push(cid);
        }

        let mut spec = presets::app_builtin_views()
            .into_iter()
            .find(|p| p.id == "similar")
            .unwrap()
            .spec;
        for o in &mut spec.query.orders {
            if let OrderKind::Random { seed } = &mut o.kind {
                *seed = "g02-seed-alpha".into();
            }
        }
        let view_id = library
            .view_store()
            .create(new_id(), None, spec, true)
            .await
            .unwrap()
            .created_items[CREATED_VIEW]
            .clone();

        // Collect order across small 5-row pages.
        let mut cursor = None;
        let mut seen_clusters = Vec::new();
        loop {
            let page = library
                .view_engine()
                .query_view(
                    view_id.clone(),
                    ViewQueryRequest {
                        cursor: cursor.clone(),
                        limit: 5,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            for row in &page.rows {
                let cid = unwrap_similar(&row.payload).cluster.cluster_id.clone();
                if seen_clusters.last() != Some(&cid) {
                    seen_clusters.push(cid);
                }
            }
            if !page.has_more {
                break;
            }
            cursor = page.next_cursor;
        }
        assert_eq!(seen_clusters.len(), 8);
        (view_id, cluster_ids, seen_clusters)
    };

    // Reopen SQLite from disk, insert a 9th cluster into the same band, and verify the
    // relative order of the original 8 clusters is 100% preserved!
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::new(Client::direct(owner), "g02");

    let f9a = seed_sim_file(&library, "C9-hi", 4000, 95, "A", 2160, 8_000_000, None, None).await;
    let f9b = seed_sim_file(&library, "C9-lo", 3000, 75, "C", 1080, 4_000_000, None, None).await;
    let c9 = seed_cluster(
        &library,
        "G00009",
        9,
        SIM_TIER_EXACT,
        3 * GIB,
        vec![
            ClusterMemberSeed { file_id: f9a.file_id, rank: 1, ordinal: 1, clarity_score: 95, clarity_grade: "A", eff_res: 2160 },
            ClusterMemberSeed { file_id: f9b.file_id, rank: 2, ordinal: 2, clarity_score: 75, clarity_grade: "C", eff_res: 1080 },
        ],
    )
    .await;

    let page_after_insert = library
        .view_engine()
        .query_view(
            view_id.clone(),
            ViewQueryRequest {
                limit: 64,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let orig_set: BTreeSet<&str> = cluster_ids.iter().map(String::as_str).collect();
    let mut order_after_insert = Vec::new();
    for row in &page_after_insert.rows {
        let cid = unwrap_similar(&row.payload).cluster.cluster_id.clone();
        if orig_set.contains(cid.as_str()) && order_after_insert.last() != Some(&cid) {
            order_after_insert.push(cid);
        }
    }
    assert_eq!(
        order_after_insert, initial_order,
        "persistent seed order must survive reload and sibling insertion"
    );

    // Re-randomize with a seed guaranteed to invert the first two clusters!
    let new_seed = find_seed_ordering_first_before_second(
        &[SIM_TIER_EXACT, SIM_SAVINGS_2GB_PLUS],
        &initial_order[1],
        &initial_order[0],
    );
    let mut rec = library.view_store().get(view_id.clone()).await.unwrap();
    for o in &mut rec.spec.query.orders {
        if let OrderKind::Random { seed } = &mut o.kind {
            *seed = new_seed.clone();
        }
    }
    library
        .view_store()
        .replace(new_id(), None, rec)
        .await
        .unwrap();

    let rerand_page = library
        .view_engine()
        .query_view(
            view_id,
            ViewQueryRequest {
                limit: 64,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mut rerand_order = Vec::new();
    for row in &rerand_page.rows {
        let m = unwrap_similar(&row.payload);
        // Intra-cluster clarity_rank and original_rank stay intact after re-randomize!
        if rerand_order.last() != Some(&m.cluster.cluster_id) {
            assert_eq!(m.clarity_rank, 1);
            assert_eq!(m.original_rank, 1);
            rerand_order.push(m.cluster.cluster_id.clone());
        }
    }
    assert!(rerand_order.contains(&c9));
    let pos0 = rerand_order.iter().position(|id| id == &initial_order[0]).unwrap();
    let pos1 = rerand_order.iter().position(|id| id == &initial_order[1]).unwrap();
    assert!(pos1 < pos0, "re-randomization must permute cluster order");
}

// ============================================================================
// G03: Multi-key Work sorting, independent Similar member order vs outer cluster
//      order, moving Random to savingsBand level, registry validation rejections
// ============================================================================

#[tokio::test]
async fn g03_multikey_and_multilevel_scoped_sorting_and_registry_rejections() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_library(&dir, "g03").await;

    // Seed Works for multi-key sort: rating100 DESC, latestImport DESC, title ASC (missing last).
    let t_early = ts_shanghai("2026-03-10T10:00:00+08:00");
    let t_late = ts_shanghai("2026-03-10T20:00:00+08:00");
    let (w1, _, _) = seed_work_with_artifacts(
        &library,
        "Beta",
        Some(100),
        vec![SeededArtifactSpec {
            title: "a",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(t_late),
            first_import_ms: None,
            representations: vec![("a.jpg", "orig", true, 100)],
        }],
    )
    .await;
    let (w2, _, _) = seed_work_with_artifacts(
        &library,
        "Alpha",
        Some(100),
        vec![SeededArtifactSpec {
            title: "b",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(t_late),
            first_import_ms: None,
            representations: vec![("b.jpg", "orig", true, 100)],
        }],
    )
    .await;
    let (w3, _, _) = seed_work_with_artifacts(
        &library,
        "Zero",
        Some(100),
        vec![SeededArtifactSpec {
            title: "c",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(t_early),
            first_import_ms: None,
            representations: vec![("c.jpg", "orig", true, 100)],
        }],
    )
    .await;
    let (w4, _, _) = seed_work_with_artifacts(
        &library,
        "Mid",
        Some(60),
        vec![SeededArtifactSpec {
            title: "d",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(t_late),
            first_import_ms: None,
            representations: vec![("d.jpg", "orig", true, 100)],
        }],
    )
    .await;
    let (w5, _, _) = seed_work_with_artifacts(
        &library,
        "Unrated",
        None,
        vec![SeededArtifactSpec {
            title: "e",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(t_late),
            first_import_ms: None,
            representations: vec![("e.jpg", "orig", true, 100)],
        }],
    )
    .await;

    let work_spec = ViewSpec {
        version: VIEW_SPEC_VERSION,
        name: "MultiKey Works".into(),
        source: ViewSource::Works,
        query: AppViewQuery {
            groups: Vec::new(),
            group_tz: None,
            predicate: None,
            orders: vec![
                ScopedOrder {
                    scope: Vec::new(),
                    kind: OrderKind::Field {
                        field: "work.rating100".into(),
                        direction: OrderDirection::Desc,
                    },
                },
                ScopedOrder {
                    scope: Vec::new(),
                    kind: OrderKind::Field {
                        field: "work.latestImport".into(),
                        direction: OrderDirection::Desc,
                    },
                },
                ScopedOrder {
                    scope: Vec::new(),
                    kind: OrderKind::Field {
                        field: "work.title".into(),
                        direction: OrderDirection::Asc,
                    },
                },
            ],
        },
        presentation: ViewPresentation {
            layout: ViewLayout::List,
            fields: Vec::new(),
            inspector: Vec::new(),
        },
        actions: Vec::new(),
        mount: None,
    };
    let page = library
        .view_engine()
        .query_spec(&work_spec, ViewQueryRequest::default())
        .await
        .unwrap();
    let got_works: Vec<String> = page
        .rows
        .iter()
        .map(|r| unwrap_work(&r.payload).work_id.clone())
        .collect();
    assert_eq!(got_works, vec![w2, w1, w3, w4, w5]);

    // Similar view: 2 clusters in band1 (01-2GB+) and 1 cluster in band2 (05-under-50MB).
    // Give lower-clarity member a LATER import timestamp so switching leaf order to
    // `file.latestImport DESC` reverses intra-cluster order while keeping outer cluster order fixed!
    let c1_hi = seed_sim_file(&library, "C1-hi-old", 5000, 95, "A", 2160, 8_000_000, Some(t_early), None).await;
    let c1_lo = seed_sim_file(&library, "C1-lo-new", 4000, 70, "C", 1080, 4_000_000, Some(t_late), None).await;
    let c2_hi = seed_sim_file(&library, "C2-hi-old", 5000, 95, "A", 2160, 8_000_000, Some(t_early), None).await;
    let c2_lo = seed_sim_file(&library, "C2-lo-new", 4000, 70, "C", 1080, 4_000_000, Some(t_late), None).await;
    let c3_a = seed_sim_file(&library, "C3-a", 2000, 90, "A", 1080, 4_000_000, Some(t_early), None).await;
    let c3_b = seed_sim_file(&library, "C3-b", 1500, 80, "B", 720, 3_000_000, Some(t_late), None).await;

    let cid1 = seed_cluster(
        &library,
        "G00001",
        1,
        SIM_TIER_EXACT,
        3 * GIB,
        vec![
            ClusterMemberSeed { file_id: c1_hi.file_id, rank: 1, ordinal: 1, clarity_score: 95, clarity_grade: "A", eff_res: 2160 },
            ClusterMemberSeed { file_id: c1_lo.file_id, rank: 2, ordinal: 2, clarity_score: 70, clarity_grade: "C", eff_res: 1080 },
        ],
    )
    .await;
    let cid2 = seed_cluster(
        &library,
        "G00002",
        2,
        SIM_TIER_EXACT,
        3 * GIB,
        vec![
            ClusterMemberSeed { file_id: c2_hi.file_id, rank: 1, ordinal: 1, clarity_score: 95, clarity_grade: "A", eff_res: 2160 },
            ClusterMemberSeed { file_id: c2_lo.file_id, rank: 2, ordinal: 2, clarity_score: 70, clarity_grade: "C", eff_res: 1080 },
        ],
    )
    .await;
    let _cid3 = seed_cluster(
        &library,
        "G00003",
        3,
        SIM_TIER_EXACT,
        10 * MIB,
        vec![
            ClusterMemberSeed { file_id: c3_a.file_id, rank: 1, ordinal: 1, clarity_score: 90, clarity_grade: "A", eff_res: 1080 },
            ClusterMemberSeed { file_id: c3_b.file_id, rank: 2, ordinal: 2, clarity_score: 80, clarity_grade: "B", eff_res: 720 },
        ],
    )
    .await;

    let seed_c2_first = find_seed_ordering_first_before_second(
        &[SIM_TIER_EXACT, SIM_SAVINGS_2GB_PLUS],
        &cid2,
        &cid1,
    );
    let mut sim_spec = presets::app_builtin_views()
        .into_iter()
        .find(|p| p.id == "similar")
        .unwrap()
        .spec;
    for o in &mut sim_spec.query.orders {
        if let OrderKind::Random { seed } = &mut o.kind {
            *seed = seed_c2_first.clone();
        }
    }
    let before = library
        .view_engine()
        .query_spec(&sim_spec, ViewQueryRequest::default())
        .await
        .unwrap();
    let titles_before: Vec<&str> = before.rows[..4]
        .iter()
        .map(|r| unwrap_similar(&r.payload).file_title.as_str())
        .collect();
    assert_eq!(titles_before, vec!["C2-hi-old", "C2-lo-new", "C1-hi-old", "C1-lo-new"]);

    // Change ONLY leaf order to `file.latestImport DESC` -> outer order stays [C2, C1]!
    for o in &mut sim_spec.query.orders {
        if o.scope == vec!["similarity", "savingsBand", "cluster"] {
            o.kind = OrderKind::Field {
                field: "file.latestImport".into(),
                direction: OrderDirection::Desc,
            };
        }
    }
    let after_leaf = library
        .view_engine()
        .query_spec(&sim_spec, ViewQueryRequest::default())
        .await
        .unwrap();
    let titles_after: Vec<&str> = after_leaf.rows[..4]
        .iter()
        .map(|r| unwrap_similar(&r.payload).file_title.as_str())
        .collect();
    assert_eq!(titles_after, vec!["C2-lo-new", "C2-hi-old", "C1-lo-new", "C1-hi-old"]);

    // Move Random rule to `["similarity"]` (ordering savings bands) with a seed placing
    // `05-under-50MB` BEFORE `01-2GB+`!
    let band_seed = find_seed_ordering_first_before_second(
        &[SIM_TIER_EXACT],
        SIM_SAVINGS_UNDER_50MB,
        SIM_SAVINGS_2GB_PLUS,
    );
    sim_spec.query.orders = vec![
        ScopedOrder {
            scope: Vec::new(),
            kind: OrderKind::Field {
                field: "tierOrder".into(),
                direction: OrderDirection::Asc,
            },
        },
        ScopedOrder {
            scope: vec!["similarity".into()],
            kind: OrderKind::Random { seed: band_seed },
        },
    ];
    let band_rand_page = library
        .view_engine()
        .query_spec(&sim_spec, ViewQueryRequest::default())
        .await
        .unwrap();
    let band_order: Vec<&str> = band_rand_page
        .sections
        .iter()
        .filter(|s| s.level == 1)
        .map(|s| s.group_key.as_str())
        .collect();
    assert_eq!(band_order, vec![SIM_SAVINGS_UNDER_50MB, SIM_SAVINGS_2GB_PLUS]);

    // Registry validation rejections: live fields (`run.progress`, `run.rate`, `run.eta`),
    // non-prefix scope, >4 sort keys, unregistered action.
    for live_field in ["run.progress", "run.rate", "run.eta"] {
        let bad_sort = ViewSpec {
            version: VIEW_SPEC_VERSION,
            name: "Bad Live Sort".into(),
            source: ViewSource::Jobs,
            query: AppViewQuery {
                groups: Vec::new(),
                group_tz: None,
                predicate: None,
                orders: vec![ScopedOrder {
                    scope: Vec::new(),
                    kind: OrderKind::Field {
                        field: live_field.into(),
                        direction: OrderDirection::Desc,
                    },
                }],
            },
            presentation: ViewPresentation {
                layout: ViewLayout::List,
                fields: Vec::new(),
                inspector: Vec::new(),
            },
            actions: Vec::new(),
            mount: None,
        };
        let err = bad_sort.validate().unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidArgument);
        assert!(err.message.as_deref().unwrap_or("").contains("query.orders[0]"));
    }

    let mut bad_action = work_spec.clone();
    bad_action.actions.push(ViewActionSpec {
        key: "totally.unregistered.action".into(),
        scope: ActionScope::Row,
        input: None,
        params: BTreeMap::new(),
    });
    let err = bad_action.validate().unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidArgument);
    assert!(err.message.as_deref().unwrap_or("").contains("actions[0]"));
}

// ============================================================================
// G04: 129-file cluster across 3 × 64-row pages, zero duplicate headers,
//      reverse paging parity, cursor invalidation, and locate_anchor relocation
// ============================================================================

#[tokio::test]
async fn g04_large_cluster_keyset_pagination_reverse_invalidation_and_anchor_relocation() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_library(&dir, "g04").await;

    // Seed one 129-file cluster + one 2-file neighbor cluster in the same (01-exact, 01-2GB+) band.
    // Batch-create the 129 Work/Artifact/File triples cleanly in small commits.
    let mut big_members = Vec::with_capacity(129);
    for i in 0..129usize {
        let f = seed_sim_file(
            &library,
            &format!("Big-{i:03}"),
            10_000 - (i as u64),
            100 - ((i / 2) as i64),
            "A",
            2160,
            8_000_000 - (i as i64 * 1000),
            None,
            None,
        )
        .await;
        big_members.push(ClusterMemberSeed {
            file_id: f.file_id,
            rank: (i + 1) as i64,
            ordinal: (i + 1) as i64,
            clarity_score: 100 - ((i / 2) as i64),
            clarity_grade: "A",
            eff_res: 2160,
        });
    }
    let big_cluster = seed_cluster(
        &library,
        "G00129",
        129,
        SIM_TIER_EXACT,
        4 * GIB,
        big_members,
    )
    .await;

    let n1 = seed_sim_file(&library, "Nbr-1", 5000, 90, "A", 1080, 4_000_000, None, None).await;
    let n2 = seed_sim_file(&library, "Nbr-2", 4000, 80, "B", 1080, 3_000_000, None, None).await;
    let nbr_cluster = seed_cluster(
        &library,
        "G00002",
        2,
        SIM_TIER_EXACT,
        4 * GIB,
        vec![
            ClusterMemberSeed { file_id: n1.file_id.clone(), rank: 1, ordinal: 1, clarity_score: 90, clarity_grade: "A", eff_res: 1080 },
            ClusterMemberSeed { file_id: n2.file_id.clone(), rank: 2, ordinal: 2, clarity_score: 80, clarity_grade: "B", eff_res: 1080 },
        ],
    )
    .await;

    let seed_big_first = find_seed_ordering_first_before_second(
        &[SIM_TIER_EXACT, SIM_SAVINGS_2GB_PLUS],
        &big_cluster,
        &nbr_cluster,
    );
    let mut spec = presets::app_builtin_views()
        .into_iter()
        .find(|p| p.id == "similar")
        .unwrap()
        .spec;
    for o in &mut spec.query.orders {
        if let OrderKind::Random { seed } = &mut o.kind {
            *seed = seed_big_first.clone();
        }
    }

    // Forward pagination across 3 × 64-row pages (64 + 64 + 3 = 131 rows).
    let p1 = library
        .view_engine()
        .query_spec(&spec, ViewQueryRequest::default())
        .await
        .unwrap();
    assert_eq!(DEFAULT_PAGE_SIZE, 64);
    assert_eq!(p1.rows.len(), 64);
    assert_eq!(p1.total_rows, 131);
    assert!(p1.has_more && !p1.has_previous);
    assert!(p1.next_cursor.is_some() && p1.prev_cursor.is_none());

    let p2 = library
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                cursor: p1.next_cursor.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(p2.rows.len(), 64);
    assert!(p2.has_more && p2.has_previous);
    assert!(p2.next_cursor.is_some() && p2.prev_cursor.is_some());
    // Page 2 continues the 129-file cluster without duplicating its header!
    let p2_cluster_hdr = p2.sections.iter().find(|s| s.level == 2).unwrap();
    assert_eq!(p2_cluster_hdr.group_key, big_cluster);
    assert!(p2_cluster_hdr.continued_from_previous);

    let p3 = library
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                cursor: p2.next_cursor.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(p3.rows.len(), 3); // 129th file of big_cluster + 2 files of nbr_cluster!
    assert!(!p3.has_more && p3.has_previous);
    assert!(p3.next_cursor.is_none() && p3.prev_cursor.is_some());

    // Stitching non-continued cluster headers across all 3 pages yields EXACTLY 2 headers (ZERO duplicates)!
    let stitched_cluster_headers: Vec<&str> = [&p1, &p2, &p3]
        .iter()
        .flat_map(|p| p.sections.iter())
        .filter(|s| s.level == 2 && !s.continued_from_previous)
        .map(|s| s.group_key.as_str())
        .collect();
    assert_eq!(stitched_cluster_headers, vec![big_cluster.as_str(), nbr_cluster.as_str()]);

    // Verify all 129 big_cluster rows are strictly contiguous with zero interleaving and zero duplicates.
    let all_rows: Vec<_> = [&p1, &p2, &p3]
        .iter()
        .flat_map(|p| p.rows.iter())
        .collect();
    assert_eq!(all_rows.len(), 131);
    let distinct_row_ids: BTreeSet<&str> = all_rows.iter().map(|r| r.row_id.as_str()).collect();
    assert_eq!(distinct_row_ids.len(), 131);
    assert!(
        all_rows[..129]
            .iter()
            .all(|r| unwrap_similar(&r.payload).cluster.cluster_id == big_cluster)
    );
    assert!(
        all_rows[129..]
            .iter()
            .all(|r| unwrap_similar(&r.payload).cluster.cluster_id == nbr_cluster)
    );

    // Reverse paging: Page 3 -> Page 2 -> Page 1 MUST match forward pages 100% identically!
    let back_p2 = library
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                cursor: p3.prev_cursor.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        back_p2.rows.iter().map(|r| &r.row_id).collect::<Vec<_>>(),
        p2.rows.iter().map(|r| &r.row_id).collect::<Vec<_>>()
    );
    let back_p1 = library
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                cursor: back_p2.prev_cursor.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        back_p1.rows.iter().map(|r| &r.row_id).collect::<Vec<_>>(),
        p1.rows.iter().map(|r| &r.row_id).collect::<Vec<_>>()
    );

    // Cursor invalidation on re-randomize (`InvalidArgument`).
    let seed_nbr_first = find_seed_ordering_first_before_second(
        &[SIM_TIER_EXACT, SIM_SAVINGS_2GB_PLUS],
        &nbr_cluster,
        &big_cluster,
    );
    let mut rerand_spec = spec.clone();
    for o in &mut rerand_spec.query.orders {
        if let OrderKind::Random { seed } = &mut o.kind {
            *seed = seed_nbr_first.clone();
        }
    }
    let err_seed = library
        .view_engine()
        .query_spec(
            &rerand_spec,
            ViewQueryRequest {
                cursor: p1.next_cursor.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err_seed.code, ErrorCode::InvalidArgument);

    // Anchor relocation after re-randomize finds exact surviving row!
    let target_row = &p2.rows[10];
    let relocated = library
        .view_engine()
        .locate_anchor(
            &rerand_spec,
            ItemQueryScope::All,
            ViewAnchor {
                row_id: target_row.row_id.clone(),
                last_known_keys: Some(target_row.sort_keys.clone()),
            },
            DEFAULT_PAGE_SIZE,
        )
        .await
        .unwrap();
    assert_eq!(relocated.anchor_exact, Some(true));
    let idx = relocated.anchor_index.unwrap();
    assert_eq!(relocated.rows[idx].row_id, target_row.row_id);

    // Cursor invalidation on library version mutation (`Aborted`) + fallback anchor relocation
    // when the anchored item itself is deleted (`anchor_exact == Some(false)`).
    let deleted_row = &p3.rows[1]; // n1 inside nbr_cluster
    let deleted_file_id = unwrap_similar(&deleted_row.payload).file_id.clone();
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(deleted_file_id),
            }],
        )
        .await
        .unwrap();

    let err_ver = library
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                cursor: p1.next_cursor.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err_ver.code, ErrorCode::Aborted);

    // Deleted row (and its now-singleton nbr_cluster) gracefully relocates to nearest surviving neighbor!
    let fallback = library
        .view_engine()
        .locate_anchor(
            &spec,
            ItemQueryScope::All,
            ViewAnchor {
                row_id: deleted_row.row_id.clone(),
                last_known_keys: Some(deleted_row.sort_keys.clone()),
            },
            DEFAULT_PAGE_SIZE,
        )
        .await
        .unwrap();
    assert_eq!(fallback.anchor_exact, Some(false));
    assert!(fallback.anchor_index.is_some());
    assert_eq!(fallback.total_rows, 129);
}

// ============================================================================
// P0-04: Out-of-scope Files, Artifacts, Authors, Tags, and Collections NEVER leak
// ============================================================================

#[tokio::test]
async fn p0_04_similar_and_works_exclude_out_of_scope_files_artifacts_and_relations() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_library(&dir, "p0_04").await;

    let t1 = ts_shanghai("2026-03-10T10:00:00+08:00");
    let (work_id, art_ids, file_ids) = seed_work_with_artifacts(
        &library,
        "Scoped Work",
        Some(80),
        vec![
            SeededArtifactSpec {
                title: "Visible Image",
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 1,
                latest_import_ms: Some(t1),
                first_import_ms: None,
                representations: vec![
                    ("visible.jpg", "original", true, 5000),
                    ("secret-alt.jpg", "transcode", false, 3000),
                ],
            },
            SeededArtifactSpec {
                title: "Secret Artifact",
                media_kind: "video",
                media_mime: "video/mp4",
                page_ordinal: 2,
                latest_import_ms: Some(t1 + 60_000),
                first_import_ms: None,
                representations: vec![("secret-video.mp4", "original", true, 9000)],
            },
        ],
    )
    .await;

    // Attach visible + out-of-scope Authors, Tags, and Collections to `work_id`.
    let rels = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "auth_vis".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "Visible Author".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "auth_sec".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "Secret Author".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "tag_vis".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![TAG_TYPE.into()],
                    title: "visible-tag".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "tag_sec".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![TAG_TYPE.into()],
                    title: "secret-tag".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "col_vis".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![COLLECTION_TYPE.into()],
                    title: "Z-Visible Collection".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "col_sec".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![COLLECTION_TYPE.into()],
                    title: "A-Secret Collection".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "l_av".into(),
                    parent: ItemRef::Temp("auth_vis".into()),
                    child: ItemRef::Id(work_id.clone()),
                    relation: AUTHORED_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l_as".into(),
                    parent: ItemRef::Temp("auth_sec".into()),
                    child: ItemRef::Id(work_id.clone()),
                    relation: AUTHORED_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l_tv".into(),
                    parent: ItemRef::Id(work_id.clone()),
                    child: ItemRef::Temp("tag_vis".into()),
                    relation: WORK_TAG_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l_ts".into(),
                    parent: ItemRef::Id(work_id.clone()),
                    child: ItemRef::Temp("tag_sec".into()),
                    relation: WORK_TAG_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l_cv".into(),
                    parent: ItemRef::Temp("col_vis".into()),
                    child: ItemRef::Id(work_id.clone()),
                    relation: IN_COLLECTION_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "l_cs".into(),
                    parent: ItemRef::Temp("col_sec".into()),
                    child: ItemRef::Id(work_id.clone()),
                    relation: IN_COLLECTION_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();

    // Seed Similar clusters testing out-of-scope Files AND out-of-scope Artifacts!
    // Cluster 1: 3 files: f1 (visible work+art+file), f2 (visible work+art+file),
    //            f3 (visible work+art, OUT-OF-SCOPE file!).
    //            Additionally f1 has a SECOND binding via an OUT-OF-SCOPE Artifact to a visible Work!
    // Cluster 2: 2 files: g1 (visible work+art+file), g2 (visible work+file, OUT-OF-SCOPE artifact!).
    //            With g2's artifact out of scope, g2 loses its visible binding so Cluster 2 becomes
    //            singleton and MUST be completely hidden!
    let f1 = seed_sim_file(&library, "Sim-Vis-1", 6000, 95, "A", 2160, 8_000_000, Some(t1), Some(100)).await;
    let f2 = seed_sim_file(&library, "Sim-Vis-2", 5000, 85, "B", 1080, 6_000_000, Some(t1), Some(80)).await;
    let f3 = seed_sim_file(&library, "Sim-Secret-File", 7000, 99, "A", 2160, 9_000_000, Some(t1), Some(100)).await;
    let g1 = seed_sim_file(&library, "Sim-Drop-1", 6000, 90, "A", 1080, 5_000_000, Some(t1), None).await;
    let g2 = seed_sim_file(&library, "Sim-Secret-Art", 5500, 80, "B", 1080, 4_000_000, Some(t1), None).await;

    // Look up the Artifact IDs for f1, f2, f3, g1, g2.
    async fn artifact_for(lib: &Library, wid: String) -> String {
        lib.query(
            trove_core::library::ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: wid,
                    relation: WORK_ARTIFACT_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap()
        .entries
        .into_iter()
        .next()
        .unwrap()
        .item
        .id
    }
    let f1_art = artifact_for(&library, f1.work_id.clone()).await;
    let f2_art = artifact_for(&library, f2.work_id.clone()).await;
    let f3_art = artifact_for(&library, f3.work_id.clone()).await;
    let g1_art = artifact_for(&library, g1.work_id.clone()).await;
    let _g2_art = artifact_for(&library, g2.work_id.clone()).await; // deliberately NOT added to scope!

    // Link f1 to a second VISIBLE Work (`work_id`) through an OUT-OF-SCOPE Artifact!
    let secret_art_for_f1 = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "sa".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Out-Of-Scope Bridge Artifact".into(),
                    properties: [(MEDIA_ROLE.into(), "primary".into())].into(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "swa".into(),
                    parent: ItemRef::Id(work_id.clone()),
                    child: ItemRef::Temp("sa".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "saf".into(),
                    parent: ItemRef::Temp("sa".into()),
                    child: ItemRef::Id(f1.file_id.clone()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(MEDIA_ROLE.into(), "primary".into())].into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap()
        .created_items["sa"]
        .clone();

    let cluster_1 = seed_cluster(
        &library,
        "G00001",
        1,
        SIM_TIER_EXACT,
        3 * GIB,
        vec![
            ClusterMemberSeed { file_id: f1.file_id.clone(), rank: 1, ordinal: 1, clarity_score: 95, clarity_grade: "A", eff_res: 2160 },
            ClusterMemberSeed { file_id: f2.file_id.clone(), rank: 2, ordinal: 2, clarity_score: 85, clarity_grade: "B", eff_res: 1080 },
            ClusterMemberSeed { file_id: f3.file_id.clone(), rank: 3, ordinal: 3, clarity_score: 99, clarity_grade: "A", eff_res: 2160 },
        ],
    )
    .await;
    let cluster_2 = seed_cluster(
        &library,
        "G00002",
        2,
        SIM_TIER_EXACT,
        2 * GIB,
        vec![
            ClusterMemberSeed { file_id: g1.file_id.clone(), rank: 1, ordinal: 1, clarity_score: 90, clarity_grade: "A", eff_res: 1080 },
            ClusterMemberSeed { file_id: g2.file_id.clone(), rank: 2, ordinal: 2, clarity_score: 80, clarity_grade: "B", eff_res: 1080 },
        ],
    )
    .await;

    // Build a restricted scope directory containing ONLY the authorized items:
    // - work_id, art_ids[0], file_ids[0] (NOT file_ids[1], NOT art_ids[1], NOT file_ids[2])
    // - auth_vis, tag_vis, col_vis (NOT auth_sec, NOT tag_sec, NOT col_sec)
    // - cluster_1, cluster_2
    // - f1 (work+art+file), f2 (work+art+file), f3 (work+art ONLY, NO file!),
    //   g1 (work+art+file), g2 (work+file ONLY, NO artifact!), and NOT secret_art_for_f1!
    let in_scope_ids = vec![
        work_id.clone(),
        art_ids[0].clone(),
        file_ids[0].clone(),
        rels.created_items["auth_vis"].clone(),
        rels.created_items["tag_vis"].clone(),
        rels.created_items["col_vis"].clone(),
        cluster_1.clone(),
        cluster_2.clone(),
        f1.work_id.clone(),
        f1_art.clone(),
        f1.file_id.clone(),
        f2.work_id.clone(),
        f2_art.clone(),
        f2.file_id.clone(),
        f3.work_id.clone(),
        f3_art.clone(),
        g1.work_id.clone(),
        g1_art.clone(),
        g1.file_id.clone(),
        g2.work_id.clone(),
        g2.file_id.clone(),
    ];
    let mut scope_muts = vec![ItemMutation::Create {
        temp_id: "sd".into(),
        kind: ItemContentKind::Metadata,
        types: vec![DIRECTORY_TYPE.into()],
        title: "Restricted Scope".into(),
        properties: Default::default(),
        file: None,
    }];
    for (idx, id) in in_scope_ids.into_iter().enumerate() {
        scope_muts.push(ItemMutation::Link {
            temp_id: format!("sl{idx}"),
            parent: ItemRef::Temp("sd".into()),
            child: ItemRef::Id(id),
            relation: DIRECTORY_RELATION.into(),
            types: Vec::new(),
            name: format!("m{idx}"),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
    }
    let scope_dir = library
        .apply(new_id(), None, scope_muts)
        .await
        .unwrap()
        .created_items["sd"]
        .clone();
    let restricted_scope = ItemQueryScope::Children {
        parent: scope_dir,
        relation: DIRECTORY_RELATION.into(),
    };

    // 1. Works query with authors/tags/collection predicates & display:
    //    Out-of-scope Author/Tag/Collection/Artifact/File MUST NEVER appear or match predicates!
    let work_spec = ViewSpec {
        version: VIEW_SPEC_VERSION,
        name: "Scoped Works".into(),
        source: ViewSource::Works,
        query: AppViewQuery {
            predicate: Some(AppPredicate::field("work.id", FieldOp::Eq, json!(work_id))),
            groups: Vec::new(),
            orders: Vec::new(),
            group_tz: None,
        },
        presentation: ViewPresentation {
            layout: ViewLayout::List,
            fields: vec![
                ViewFieldDisplay::new("work.title", FieldFormat::Text),
                ViewFieldDisplay::new("work.authors", FieldFormat::Text),
                ViewFieldDisplay::new("work.tags", FieldFormat::Badge),
                ViewFieldDisplay::new("work.collection", FieldFormat::Badge),
            ],
            inspector: Vec::new(),
        },
        actions: Vec::new(),
        mount: None,
    };
    let works_page = library
        .view_engine()
        .query_spec(
            &work_spec,
            ViewQueryRequest {
                scope: restricted_scope.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(works_page.rows.len(), 1);
    let w = unwrap_work(&works_page.rows[0].payload);
    assert_eq!(w.authors, vec!["Visible Author"]);
    assert_eq!(w.tags, vec!["visible-tag"]);
    assert_eq!(w.collection.as_deref(), Some("Z-Visible Collection"));
    assert_eq!(w.media_count, 1);
    assert!(!w.has_video);
    assert_eq!(w.members.len(), 1);
    assert_eq!(w.members[0].representations.len(), 1);
    assert_eq!(w.members[0].primary_representation.file_id, file_ids[0]);

    // Predicate matching ONLY an out-of-scope author/tag/collection MUST return 0 rows!
    for (field, secret_val) in [
        ("work.authors", "Secret Author"),
        ("work.tags", "secret-tag"),
        ("work.collection", "A-Secret Collection"),
    ] {
        let mut secret_spec = work_spec.clone();
        secret_spec.query.predicate = Some(AppPredicate::field(field, FieldOp::Eq, json!(secret_val)));
        let page = library
            .view_engine()
            .query_spec(
                &secret_spec,
                ViewQueryRequest {
                    scope: restricted_scope.clone(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(
            page.rows.is_empty(),
            "out-of-scope {field}={secret_val} must not match under restricted scope"
        );
    }

    // 2. Similar query under restricted scope:
    //    - f3 (out-of-scope File) MUST NEVER appear!
    //    - Cluster 1 has valid_member_count == 2 (ONLY f1 and f2)!
    //    - f1's work_bindings MUST NOT include `secret_art_for_f1`!
    //    - Cluster 2 (g2 has out-of-scope Artifact) MUST be completely hidden!
    let sim_spec = presets::app_builtin_views()
        .into_iter()
        .find(|p| p.id == "similar")
        .unwrap()
        .spec;
    let sim_page = library
        .view_engine()
        .query_spec(
            &sim_spec,
            ViewQueryRequest {
                scope: restricted_scope,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let returned_files: Vec<&str> = sim_page
        .rows
        .iter()
        .map(|r| unwrap_similar(&r.payload).file_id.as_str())
        .collect();
    assert_eq!(returned_files, vec![f1.file_id.as_str(), f2.file_id.as_str()]);
    for row in &sim_page.rows {
        let m = unwrap_similar(&row.payload);
        assert_eq!(m.cluster.cluster_id, cluster_1);
        assert_eq!(m.cluster.valid_member_count, 2);
        assert_ne!(m.file_id, f3.file_id);
        assert_ne!(m.file_id, g1.file_id);
        assert_ne!(m.file_id, g2.file_id);
        for binding in &m.work_bindings {
            assert_ne!(
                binding.artifact_id, secret_art_for_f1,
                "out-of-scope artifact binding must never leak into SimilarWorkBinding"
            );
        }
    }
    let f1_row = unwrap_similar(&sim_page.rows[0].payload);
    assert_eq!(f1_row.work_bindings.len(), 1);
    assert_eq!(f1_row.work_bindings[0].artifact_id, f1_art);
}

// ============================================================================
// P1-01: Deep pagination parity, version-bound index cache hits, LRU eviction,
//        and immediate invalidation on version advance
// ============================================================================

#[tokio::test]
async fn p1_01_deep_pagination_parity_cache_hits_and_version_invalidation() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_library(&dir, "p1_01").await;

    // Seed 140 rated Works in a single atomic batch (crossing 3 × 64-row pages).
    let mut muts = Vec::with_capacity(140);
    for i in 0..140u32 {
        muts.push(ItemMutation::Create {
            temp_id: format!("w{i}"),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
            title: format!("Work-{i:03}"),
            properties: [
                (SOURCE_PROVIDER.into(), "fixture".into()),
                (RATING100.into(), i64::from((i % 5 + 1) * 20).into()),
            ]
            .into(),
            file: None,
        });
    }
    let seeded = library.apply(new_id(), None, muts).await.unwrap();
    let first_work_id = seeded.created_items["w0"].clone();

    let spec = ViewSpec {
        version: VIEW_SPEC_VERSION,
        name: "Deep Rated Works".into(),
        source: ViewSource::Works,
        query: AppViewQuery {
            predicate: Some(AppPredicate::present("work.rating100")),
            groups: vec!["work.rating100".into()],
            orders: vec![
                ScopedOrder::field(
                    std::iter::empty::<&str>(),
                    "work.rating100",
                    OrderDirection::Desc,
                ),
                ScopedOrder::field(["work.rating100"], "work.title", OrderDirection::Asc),
            ],
            group_tz: None,
        },
        presentation: ViewPresentation {
            layout: ViewLayout::List,
            fields: vec![
                ViewFieldDisplay::new("work.title", FieldFormat::Text),
                ViewFieldDisplay::new("work.rating100", FieldFormat::Rating),
            ],
            inspector: Vec::new(),
        },
        actions: Vec::new(),
        mount: None,
    };

    let stats_0 = library.view_engine().cache_stats();
    assert_eq!(stats_0.hits, 0);
    assert_eq!(stats_0.misses, 0);

    // Page 1 (64 rows): cache miss builds version-bound index.
    let p1 = library
        .view_engine()
        .query_spec(&spec, ViewQueryRequest::default())
        .await
        .unwrap();
    assert_eq!(p1.rows.len(), 64);
    assert_eq!(p1.total_rows, 140);
    assert!(p1.has_more && !p1.has_previous);
    let stats_1 = library.view_engine().cache_stats();
    assert_eq!(stats_1.misses, 1);
    assert_eq!(stats_1.hits, 0);
    assert_eq!(stats_1.entries, 1);

    // Page 2 (64 rows): MUST hit the version-bound index cache!
    let p2 = library
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                cursor: p1.next_cursor.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(p2.rows.len(), 64);
    assert!(p2.has_more && p2.has_previous);
    let stats_2 = library.view_engine().cache_stats();
    assert_eq!(stats_2.misses, 1);
    assert_eq!(stats_2.hits, 1);

    // Page 3 (12 rows): MUST hit the version-bound index cache!
    let p3 = library
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                cursor: p2.next_cursor.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(p3.rows.len(), 12);
    assert!(!p3.has_more && p3.has_previous);
    let stats_3 = library.view_engine().cache_stats();
    assert_eq!(stats_3.misses, 1);
    assert_eq!(stats_3.hits, 2);

    // Backward continuations (Page 3 -> Page 2 -> Page 1) MUST hit cache AND match forward pages identically!
    let back_p2 = library
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                cursor: p3.prev_cursor.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        back_p2.rows.iter().map(|r| &r.row_id).collect::<Vec<_>>(),
        p2.rows.iter().map(|r| &r.row_id).collect::<Vec<_>>()
    );
    let back_p1 = library
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                cursor: back_p2.prev_cursor.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        back_p1.rows.iter().map(|r| &r.row_id).collect::<Vec<_>>(),
        p1.rows.iter().map(|r| &r.row_id).collect::<Vec<_>>()
    );
    let stats_back = library.view_engine().cache_stats();
    assert_eq!(stats_back.misses, 1);
    assert_eq!(stats_back.hits, 4);

    // Verify exact parity with full unpaginated ordering: rating100 DESC then title ASC across all 140 rows.
    let all_forward: Vec<(&str, Option<i64>, &str)> = [&p1, &p2, &p3]
        .iter()
        .flat_map(|p| p.rows.iter())
        .map(|r| {
            let w = unwrap_work(&r.payload);
            (w.work_id.as_str(), w.rating100, w.title.as_str())
        })
        .collect();
    assert_eq!(all_forward.len(), 140);
    let distinct: BTreeSet<&str> = all_forward.iter().map(|(id, _, _)| *id).collect();
    assert_eq!(distinct.len(), 140);
    for pair in all_forward.windows(2) {
        let (_, r_a, t_a) = pair[0];
        let (_, r_b, t_b) = pair[1];
        assert!(
            (std::cmp::Reverse(r_a), t_a) <= (std::cmp::Reverse(r_b), t_b),
            "ordering violation between {:?} and {:?}",
            pair[0],
            pair[1]
        );
    }

    // Advance library version -> cache MUST invalidate immediately (miss + stale eviction)!
    library
        .catalog()
        .patch_work_metadata(
            &first_work_id,
            &WorkMetadataPatch {
                title: Some("AAA-Updated-Work".into()),
                rating100: Some(100),
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();

    let after_edit = library
        .view_engine()
        .query_spec(&spec, ViewQueryRequest::default())
        .await
        .unwrap();
    assert_eq!(unwrap_work(&after_edit.rows[0].payload).work_id, first_work_id);
    assert_eq!(unwrap_work(&after_edit.rows[0].payload).title, "AAA-Updated-Work");
    let stats_after = library.view_engine().cache_stats();
    assert_eq!(stats_after.misses, 2, "version advance must miss cache immediately");
    assert!(stats_after.evictions >= 1, "stale version entry must be evicted");
    assert_eq!(stats_after.entries, 1);

    // Bounded capacity check: issuing 36 distinct random seeds at the same version MUST keep
    // cached entries bounded (`<= 32`) and record LRU evictions!
    let evictions_before = stats_after.evictions;
    for i in 0..36u32 {
        let mut seeded_spec = spec.clone();
        seeded_spec.query.orders = vec![
            ScopedOrder::field(
                std::iter::empty::<&str>(),
                "work.rating100",
                OrderDirection::Desc,
            ),
            ScopedOrder::random(["work.rating100"], format!("bound-seed-{i:02}")),
        ];
        let p = library
            .view_engine()
            .query_spec(&seeded_spec, ViewQueryRequest { limit: 16, ..Default::default() })
            .await
            .unwrap();
        assert_eq!(p.rows.len(), 16);
    }
    let stats_bounded = library.view_engine().cache_stats();
    assert!(
        stats_bounded.entries <= 32,
        "cache must stay strictly bounded <= 32 entries, got {}",
        stats_bounded.entries
    );
    assert!(
        stats_bounded.evictions > evictions_before,
        "LRU eviction must trigger when distinct queries exceed cache capacity"
    );
}

// ============================================================================
// P1-02: View cursors are strictly bound to canonical ItemQueryScope and Library space
// ============================================================================

#[tokio::test]
async fn p1_02_view_cursors_bind_authorization_scope_and_library_space() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("p1_02.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let lib_a = Library::new(Client::direct(owner.clone()), "space-alpha");
    lib_a.catalog().initialize().await.unwrap();
    lib_a.view_store().initialize().await.unwrap();

    let lib_b = Library::new(Client::direct(owner.clone()), "space-beta");
    lib_b.catalog().initialize().await.unwrap();
    lib_b.view_store().initialize().await.unwrap();

    // Seed 4 Works into lib_a, and create two distinct scope directories `dir_1` and `dir_2`.
    let mut muts = vec![
        ItemMutation::Create {
            temp_id: "d1".into(),
            kind: ItemContentKind::Metadata,
            types: vec![DIRECTORY_TYPE.into()],
            title: "Scope One".into(),
            properties: Default::default(),
            file: None,
        },
        ItemMutation::Create {
            temp_id: "d2".into(),
            kind: ItemContentKind::Metadata,
            types: vec![DIRECTORY_TYPE.into()],
            title: "Scope Two".into(),
            properties: Default::default(),
            file: None,
        },
    ];
    for i in 0..4u32 {
        let w = format!("w{i}");
        muts.push(ItemMutation::Create {
            temp_id: w.clone(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
            title: format!("Item-{i}"),
            properties: Default::default(),
            file: None,
        });
        for d in ["d1", "d2"] {
            muts.push(ItemMutation::Link {
                temp_id: format!("l_{d}_{i}"),
                parent: ItemRef::Temp(d.into()),
                child: ItemRef::Temp(w.clone()),
                relation: DIRECTORY_RELATION.into(),
                types: Vec::new(),
                name: format!("n{i}"),
                properties: Default::default(),
                order: ItemOrderTarget::End,
            });
        }
    }
    let seeded = lib_a.apply(new_id(), None, muts).await.unwrap();
    let dir_1 = seeded.created_items["d1"].clone();
    let dir_2 = seeded.created_items["d2"].clone();

    let spec = ViewSpec {
        version: VIEW_SPEC_VERSION,
        name: "Scoped Paging".into(),
        source: ViewSource::Works,
        query: AppViewQuery {
            predicate: None,
            groups: Vec::new(),
            orders: vec![ScopedOrder::field(
                std::iter::empty::<&str>(),
                "work.title",
                OrderDirection::Asc,
            )],
            group_tz: None,
        },
        presentation: ViewPresentation {
            layout: ViewLayout::List,
            fields: vec![ViewFieldDisplay::new("work.title", FieldFormat::Text)],
            inspector: Vec::new(),
        },
        actions: Vec::new(),
        mount: None,
    };

    let scope_1 = ItemQueryScope::Children {
        parent: dir_1.clone(),
        relation: DIRECTORY_RELATION.into(),
    };
    let scope_2 = ItemQueryScope::Children {
        parent: dir_2,
        relation: DIRECTORY_RELATION.into(),
    };

    // Produce cursor under `scope_1` at fixed `read_version`.
    let page_1 = lib_a
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                scope: scope_1.clone(),
                limit: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let cursor_scope_1 = page_1.next_cursor.clone().expect("expected next_cursor");

    // 1. Replaying `cursor_scope_1` under `scope_2` at the EXACT SAME library version -> REJECTED!
    let err_other_scope = lib_a
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                scope: scope_2,
                cursor: Some(cursor_scope_1.clone()),
                limit: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err_other_scope.code, ErrorCode::InvalidArgument);

    // 2. Replaying `cursor_scope_1` under `ItemQueryScope::All` at the EXACT SAME library version -> REJECTED!
    let err_all_scope = lib_a
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                scope: ItemQueryScope::All,
                cursor: Some(cursor_scope_1.clone()),
                limit: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err_all_scope.code, ErrorCode::InvalidArgument);

    // 3. Replaying cursor from `lib_a` ("space-alpha") against `lib_b` ("space-beta") -> REJECTED with InvalidArgument!
    let page_all_a = lib_a
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                scope: ItemQueryScope::All,
                limit: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let cursor_space_a = page_all_a.next_cursor.clone().expect("expected next_cursor");
    let err_other_space = lib_b
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                scope: ItemQueryScope::All,
                cursor: Some(cursor_space_a.clone()),
                limit: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err_other_space.code, ErrorCode::InvalidArgument);

    // 4. Direct validation at the EXACT SAME `ItemReadVersion` proves BOTH `workspace_id` AND `app_id`
    //    changes invalidate the cursor binding digest!
    let decoded = ViewCursor::decode(&cursor_space_a).unwrap();
    let structural = spec.query.query_digest(&spec.source).unwrap();
    let seed = spec.query.seed_digest().unwrap();

    let other_ws_space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "space-beta".into(),
    };
    let other_ws_scope_digest = scope_binding_digest(&other_ws_space, &ItemQueryScope::All).unwrap();
    let other_ws_query_digest = cursor_binding_digest(&structural, &other_ws_scope_digest);
    assert_eq!(
        decoded
            .validate_against(
                &other_ws_query_digest,
                &other_ws_scope_digest,
                &seed,
                &decoded.read_version,
            )
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    let other_app_space = ItemSpaceKey {
        app_id: "other-app".into(),
        workspace_id: "space-alpha".into(),
    };
    let other_app_scope_digest =
        scope_binding_digest(&other_app_space, &ItemQueryScope::All).unwrap();
    let other_app_query_digest = cursor_binding_digest(&structural, &other_app_scope_digest);
    assert_eq!(
        decoded
            .validate_against(
                &other_app_query_digest,
                &other_app_scope_digest,
                &seed,
                &decoded.read_version,
            )
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    // 5. Same scope at the same library version succeeds cleanly!
    let page_2 = lib_a
        .view_engine()
        .query_spec(
            &spec,
            ViewQueryRequest {
                scope: scope_1,
                cursor: Some(cursor_scope_1),
                limit: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page_2.rows.len(), 2);
}

// ============================================================================
// P1-03: Display-only work.authors, work.tags, work.collection return populated scoped values
// ============================================================================

#[tokio::test]
async fn p1_03_display_only_authors_tags_and_collection_hydrate_scoped_values() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_library(&dir, "p1_03").await;

    let (work_id, _, _) = seed_work_with_artifacts(&library, "Display Relations Work", None, vec![]).await;
    let rels = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "a1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "Author Alpha".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a2".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![AUTHOR_TYPE.into()],
                    title: "Author Hidden".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "t1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![TAG_TYPE.into()],
                    title: "landscape".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "t2".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![TAG_TYPE.into()],
                    title: "private-tag".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "c1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![COLLECTION_TYPE.into()],
                    title: "Favorites".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "c2".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![COLLECTION_TYPE.into()],
                    title: "AAA-Hidden-Collection".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "la1".into(),
                    parent: ItemRef::Temp("a1".into()),
                    child: ItemRef::Id(work_id.clone()),
                    relation: AUTHORED_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "la2".into(),
                    parent: ItemRef::Temp("a2".into()),
                    child: ItemRef::Id(work_id.clone()),
                    relation: AUTHORED_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "lt1".into(),
                    parent: ItemRef::Id(work_id.clone()),
                    child: ItemRef::Temp("t1".into()),
                    relation: WORK_TAG_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "lt2".into(),
                    parent: ItemRef::Id(work_id.clone()),
                    child: ItemRef::Temp("t2".into()),
                    relation: WORK_TAG_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "lc1".into(),
                    parent: ItemRef::Temp("c1".into()),
                    child: ItemRef::Id(work_id.clone()),
                    relation: IN_COLLECTION_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "lc2".into(),
                    parent: ItemRef::Temp("c2".into()),
                    child: ItemRef::Id(work_id.clone()),
                    relation: IN_COLLECTION_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();

    // Case 1: Display-only via `spec.presentation.fields` (NOT referenced in predicate/groups/orders!).
    let fields_spec = ViewSpec {
        version: VIEW_SPEC_VERSION,
        name: "Display Fields Only".into(),
        source: ViewSource::Works,
        query: AppViewQuery::default(),
        presentation: ViewPresentation {
            layout: ViewLayout::List,
            fields: vec![
                ViewFieldDisplay::new("work.title", FieldFormat::Text),
                ViewFieldDisplay::new("work.authors", FieldFormat::Text),
                ViewFieldDisplay::new("work.tags", FieldFormat::Badge),
                ViewFieldDisplay::new("work.collection", FieldFormat::Badge),
            ],
            inspector: Vec::new(),
        },
        actions: Vec::new(),
        mount: None,
    };
    let page = library
        .view_engine()
        .query_spec(&fields_spec, ViewQueryRequest::default())
        .await
        .unwrap();
    let w = unwrap_work(&page.rows[0].payload);
    assert_eq!(w.authors, vec!["Author Alpha", "Author Hidden"]);
    assert_eq!(w.tags, vec!["landscape", "private-tag"]);
    assert_eq!(w.collection.as_deref(), Some("AAA-Hidden-Collection"));

    // Case 2: Display-only via `spec.presentation.inspector`.
    let inspector_spec = ViewSpec {
        version: VIEW_SPEC_VERSION,
        name: "Inspector Only".into(),
        source: ViewSource::Works,
        query: AppViewQuery::default(),
        presentation: ViewPresentation {
            layout: ViewLayout::List,
            fields: vec![ViewFieldDisplay::new("work.title", FieldFormat::Text)],
            inspector: vec![
                "work.authors".into(),
                "work.tags".into(),
                "work.collection".into(),
            ],
        },
        actions: Vec::new(),
        mount: None,
    };
    let insp_page = library
        .view_engine()
        .query_spec(&inspector_spec, ViewQueryRequest::default())
        .await
        .unwrap();
    let w_insp = unwrap_work(&insp_page.rows[0].payload);
    assert_eq!(w_insp.authors, vec!["Author Alpha", "Author Hidden"]);
    assert_eq!(w_insp.tags, vec!["landscape", "private-tag"]);
    assert_eq!(w_insp.collection.as_deref(), Some("AAA-Hidden-Collection"));

    // Case 3: Display-only via explicit `extra_display_fields` on the query request, combined
    //         with restricted scope (P0-04 filtering applied!).
    let scope_dir = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "sd".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "Scoped Display Dir".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "lw".into(),
                    parent: ItemRef::Temp("sd".into()),
                    child: ItemRef::Id(work_id.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "w".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "la".into(),
                    parent: ItemRef::Temp("sd".into()),
                    child: ItemRef::Id(rels.created_items["a1"].clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "a1".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "lt".into(),
                    parent: ItemRef::Temp("sd".into()),
                    child: ItemRef::Id(rels.created_items["t1"].clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "t1".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "lc".into(),
                    parent: ItemRef::Temp("sd".into()),
                    child: ItemRef::Id(rels.created_items["c1"].clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "c1".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap()
        .created_items["sd"]
        .clone();

    let minimal_spec = ViewSpec {
        version: VIEW_SPEC_VERSION,
        name: "Minimal".into(),
        source: ViewSource::Works,
        query: AppViewQuery::default(),
        presentation: ViewPresentation {
            layout: ViewLayout::List,
            fields: vec![ViewFieldDisplay::new("work.title", FieldFormat::Text)],
            inspector: Vec::new(),
        },
        actions: Vec::new(),
        mount: None,
    };
    let explicit_page = library
        .view_engine()
        .query_spec_with_display_fields(
            &minimal_spec,
            ViewQueryRequest {
                scope: ItemQueryScope::Children {
                    parent: scope_dir,
                    relation: DIRECTORY_RELATION.into(),
                },
                ..Default::default()
            },
            &[
                "work.authors".into(),
                "work.tags".into(),
                "work.collection".into(),
            ],
        )
        .await
        .unwrap();
    let w_scoped = unwrap_work(&explicit_page.rows[0].payload);
    assert_eq!(w_scoped.authors, vec!["Author Alpha"]);
    assert_eq!(w_scoped.tags, vec!["landscape"]);
    assert_eq!(w_scoped.collection.as_deref(), Some("Favorites"));
}

// ============================================================================
// P1-14: Authoritative caller-supplied command_id on Work rating mutations,
//        idempotent replay after disconnect/version drift, and durable receipt queries
// ============================================================================

#[tokio::test]
async fn p1_14_work_rating_command_id_durability_idempotency_and_receipt_check() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("p1_14.db");
    let url = format!("sqlite:{}", db_path.display());

    let (work_id, patch_4_star, cmd_rate, cmd_locked) = {
        let owner = Owner::open(&url).await.unwrap();
        let library = Library::new(Client::direct(owner.clone()), "p1_14");
        library.catalog().initialize().await.unwrap();
        library.view_store().initialize().await.unwrap();

        let (work_id, _, _) = seed_work_with_artifacts(&library, "Rated Work", None, vec![]).await;
        let catalog = library.catalog();
        let v0 = library.state().await.unwrap().applied_version;
        let patch_4_star = WorkMetadataPatch::for_stars(4).unwrap();
        let cmd_rate = "ui:rate:work:0001".to_owned();

        // 1. Before submission, durable receipt lookup returns `Ok(None)`.
        assert!(
            catalog
                .work_metadata_patch_receipt(&cmd_rate, &work_id, &patch_4_star)
                .await
                .unwrap()
                .is_none()
        );

        // 2. Apply with caller-supplied `command_id` and expected version `v0`.
        let applied = catalog
            .patch_work_metadata_with_command_id(
                &work_id,
                &patch_4_star,
                Some(v0.clone()),
                None,
                Some(cmd_rate.clone()),
            )
            .await
            .unwrap();
        assert_eq!(applied.command_id, cmd_rate);
        assert!(applied.changed);
        assert!(!applied.duplicate);
        assert_eq!(applied.applied_fields, vec!["rating100"]);
        assert_eq!(
            library
                .get(work_id.clone())
                .await
                .unwrap()
                .properties
                .get(RATING100)
                .and_then(|v| v.as_i64()),
            Some(80)
        );

        // 3. Durable receipt check confirms commit authoritatively.
        let receipt = catalog
            .work_metadata_patch_receipt(&cmd_rate, &work_id, &patch_4_star)
            .await
            .unwrap()
            .expect("expected durable receipt");
        assert_eq!(receipt.command_id, cmd_rate);
        assert!(receipt.receipt.durable && receipt.receipt.applied);
        assert_eq!(receipt.result.command_id, cmd_rate);
        assert_eq!(receipt.result.applied_fields, vec!["rating100"]);
        assert!(receipt.result.changed);

        // 4. Advance library version with an unrelated edit, then replay `cmd_rate` with the
        //    original stale `v0`: MUST replay idempotently without Aborted or overwriting later edits!
        let note_res = catalog
            .patch_work_metadata(
                &work_id,
                &WorkMetadataPatch {
                    user_note: Some("subsequent edit".into()),
                    ..Default::default()
                },
                None,
                None,
            )
            .await
            .unwrap();
        assert!(!note_res.command_id.is_empty());
        let replay = catalog
            .patch_work_metadata_with_command_id(
                &work_id,
                &patch_4_star,
                Some(v0),
                None,
                Some(cmd_rate.clone()),
            )
            .await
            .unwrap();
        assert_eq!(replay.command_id, cmd_rate);
        assert!(replay.duplicate);
        assert_eq!(replay.applied_fields, vec!["rating100"]);
        assert!(replay.changed);

        // 5. Reusing `cmd_rate` with a DIFFERENT patch (5 stars) MUST fail with conflict (`Aborted`)!
        let patch_5_star = WorkMetadataPatch::for_stars(5).unwrap();
        assert_eq!(
            catalog
                .work_metadata_patch_receipt(&cmd_rate, &work_id, &patch_5_star)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Aborted
        );
        assert_eq!(
            catalog
                .patch_work_metadata_with_command_id(
                    &work_id,
                    &patch_5_star,
                    None,
                    None,
                    Some(cmd_rate.clone()),
                )
                .await
                .unwrap_err()
                .code,
            ErrorCode::Aborted
        );

        // 6. Lock `rating100`, then submit a caller-supplied `command_id` that gets skipped as a no-op:
        //    MUST STILL persist a durable receipt preserving `skipped_locked_fields`!
        catalog
            .patch_work_metadata(
                &work_id,
                &WorkMetadataPatch {
                    lock_fields: vec!["rating100".into()],
                    ..Default::default()
                },
                None,
                None,
            )
            .await
            .unwrap();
        let clear_patch = WorkMetadataPatch::for_rating(RatingPatch::Clear);
        let cmd_locked = "ui:rate:locked:0002".to_owned();
        let locked_res = catalog
            .patch_work_metadata_with_command_id(
                &work_id,
                &clear_patch,
                None,
                None,
                Some(cmd_locked.clone()),
            )
            .await
            .unwrap();
        assert_eq!(locked_res.command_id, cmd_locked);
        assert!(!locked_res.changed);
        assert_eq!(locked_res.skipped_locked_fields, vec!["rating100"]);

        let locked_receipt = catalog
            .work_metadata_patch_receipt(&cmd_locked, &work_id, &clear_patch)
            .await
            .unwrap()
            .expect("expected durable no-op receipt");
        assert!(locked_receipt.receipt.durable && locked_receipt.receipt.applied);
        assert!(!locked_receipt.result.changed);
        assert_eq!(locked_receipt.result.skipped_locked_fields, vec!["rating100"]);

        drop(library);
        owner.close().await.unwrap();
        (work_id, patch_4_star, cmd_rate, cmd_locked)
    };

    // 7. Reopen SQLite from disk (simulating full reconnect/restart) and verify receipts remain durable!
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "p1_14");
    let catalog = library.catalog();
    let reopened = catalog
        .work_metadata_patch_receipt(&cmd_rate, &work_id, &patch_4_star)
        .await
        .unwrap()
        .expect("durable receipt must survive reopen");
    assert!(reopened.receipt.durable && reopened.receipt.applied);
    assert_eq!(reopened.result.command_id, cmd_rate);

    let reopened_locked = catalog
        .work_metadata_patch_receipt(
            &cmd_locked,
            &work_id,
            &WorkMetadataPatch::for_rating(RatingPatch::Clear),
        )
        .await
        .unwrap()
        .expect("durable no-op receipt must survive reopen");
    assert_eq!(reopened_locked.result.skipped_locked_fields, vec!["rating100"]);

    drop(library);
    owner.close().await.unwrap();
}
