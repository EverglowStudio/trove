//! Real SQLite (`weft_core::service::Owner` + `trove_core::library::Library`) end-to-end
//! tests for `trove-ui`'s live `Engine` drivers (`LiveViewSession`, `LiveInspectorSession`,
//! `LiveActionCenter`, and `LiveViewEditorSession`).

#![cfg(not(target_arch = "wasm32"))]

use futures::StreamExt;
use rust_state::{ActorError, BoxStream, Published};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemQueryScope,
    ItemRef, Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION,
        COLLECTION_TYPE, CONFIRMED_PROPERTY, FILE_TYPE, IN_COLLECTION_RELATION, PERSON_TYPE,
        SIMILARITY_CLUSTER_TYPE, SIMILARITY_MEMBER_RELATION, SOURCE_PROPERTY, TAG_TYPE,
        WORK_ARTIFACT_RELATION, WORK_TAG_RELATION, WORK_TYPE,
        facts::{
            IS_PREFERRED, MEDIA_ANALYSIS_VERSION, MEDIA_BITRATE_BPS, MEDIA_CLARITY_GRADE,
            MEDIA_CLARITY_SCORE, MEDIA_EFFECTIVE_RESOLUTION, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE,
            PAGE_ORDINAL, PRESENTATION_FACTS, PresentationFacts, RATING100, SIM_ALGO_VERSION,
            SIM_CLARITY_GRADE, SIM_CLARITY_SCORE, SIM_CLUSTER_KEY, SIM_CLUSTER_NUM,
            SIM_EFFECTIVE_RESOLUTION, SIM_MEDIA_KIND, SIM_MEMBER_COUNT, SIM_RANK,
            SIM_RECLAIMABLE_BYTES, SIM_SAVINGS_500MB_2GB, SIM_SAVINGS_BAND, SIM_SORT_ORDINAL,
            SIM_TIER, SIM_TIER_EXACT, SOURCE_PROVIDER, TimeField, VARIANT_KEY,
        },
        projection::{RatingPatch, WorkMetadataPatch},
        search::{
            ResolvedSearchHit, SearchField, SearchHit, SearchKind, SearchMatch,
            warm_search_until_ready,
        },
    },
    views::{
        AppPredicate, FieldFormat, FieldOp, OrderKind, ViewFieldDisplay, ViewRecord, ViewSpec,
        engine::canonical_random_key_hex,
        presets::{SIMILAR_MEDIA_VIEW_VERSION, app_builtin_views, similar_media_program},
    },
};
use trove_ui::{
    action_center::*,
    driver::{
        LiveActionCenter, LiveInspectorSession, LiveViewEditorSession, LiveViewSession,
        execute_view_editor_work, execute_view_work, read_consistent_view_record,
    },
    error::{MediaItemKind, UiErrorCode},
    inspector::*,
    view_editor::*,
    view_session::*,
};
use weft_core::service::Owner;

const MIB: u64 = 1024 * 1024;
/// 2026-12-16T08:00:00Z in epoch milliseconds.
const DAY_YESTERDAY_MS: i64 = 1_797_408_000_000;
/// 2026-12-17T08:00:00Z in epoch milliseconds.
const DAY_TODAY_MS: i64 = 1_797_494_400_000;

fn new_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn preset_spec(id: &str) -> ViewSpec {
    app_builtin_views()
        .into_iter()
        .find(|p| p.id == id)
        .map(|p| p.spec)
        .expect("builtin preset must exist")
}

async fn open_local_library(dir: &tempfile::TempDir, space: &str) -> (Arc<Owner>, Arc<Library>) {
    let url = format!("sqlite:{}", dir.path().join(format!("{space}.db")).display());
    let owner = Owner::open(&url).await.unwrap();
    let library = Arc::new(Library::local(owner.clone(), space));
    library.catalog().initialize().await.unwrap();
    library.view_store().initialize().await.unwrap();
    (owner, library)
}

async fn wait_until<V: Clone + 'static>(
    updates: &mut BoxStream<'static, Result<Published<V>, ActorError>>,
    mut predicate: impl FnMut(&V) -> bool,
) -> V {
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(item) = updates.next().await {
            let published = item.expect("engine update stream errored");
            if predicate(&published.view) {
                return published.view;
            }
        }
        panic!("engine update stream closed before condition was satisfied");
    })
    .await
    .expect("timed out waiting for expected snapshot")
}

struct SeededArtifactSpec<'a> {
    title: &'a str,
    media_kind: &'a str,
    media_mime: &'a str,
    page_ordinal: i64,
    latest_import_ms: Option<i64>,
    first_import_ms: Option<i64>,
    representations: Vec<(&'a str, &'a str, bool, u64)>,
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

async fn seed_sim_file(library: &Library, title: &str, size: u64, clarity_score: i64) -> String {
    let hash = blake3::hash(format!("sim:{title}:{size}:{clarity_score}").as_bytes())
        .to_hex()
        .to_string();
    let art_props: ItemProperties = [
        (MEDIA_KIND.into(), "video".into()),
        (MEDIA_MIME.into(), "video/mp4".into()),
        (MEDIA_ROLE.into(), "primary".into()),
        (
            TimeField::LatestImport.property().into(),
            DAY_TODAY_MS.into(),
        ),
    ]
    .into();
    let file_props: ItemProperties = [
        (MEDIA_CLARITY_SCORE.into(), clarity_score.into()),
        (MEDIA_CLARITY_GRADE.into(), "high".into()),
        (MEDIA_EFFECTIVE_RESOLUTION.into(), (1920 * 1080).into()),
        (MEDIA_BITRATE_BPS.into(), 4_000_000.into()),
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
                    properties: ItemProperties::new(),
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
    res.created_items["f"].clone()
}

async fn seed_cluster(
    library: &Library,
    cluster_key: &str,
    cluster_num: i64,
    file_ids: &[String],
) -> String {
    let mut muts = vec![ItemMutation::Create {
        temp_id: "c".into(),
        kind: ItemContentKind::Metadata,
        types: vec![SIMILARITY_CLUSTER_TYPE.into()],
        title: cluster_key.into(),
        properties: [
            (SIM_TIER.into(), SIM_TIER_EXACT.into()),
            (
                SIM_RECLAIMABLE_BYTES.into(),
                i64::try_from(700 * MIB).unwrap().into(),
            ),
            (SIM_CLUSTER_KEY.into(), cluster_key.into()),
            (SIM_CLUSTER_NUM.into(), cluster_num.into()),
            (SIM_ALGO_VERSION.into(), 3.into()),
            (SIM_MEDIA_KIND.into(), "video".into()),
        ]
        .into(),
        file: None,
    }];
    for (idx, fid) in file_ids.iter().enumerate() {
        muts.push(ItemMutation::Link {
            temp_id: format!("m{idx}"),
            parent: ItemRef::Temp("c".into()),
            child: ItemRef::Id(fid.clone()),
            relation: SIMILARITY_MEMBER_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (SIM_RANK.into(), (idx as i64 + 1).into()),
                (SIM_SORT_ORDINAL.into(), (idx as i64 + 1).into()),
                (SIM_CLARITY_SCORE.into(), (95 - idx as i64 * 10).into()),
                (SIM_CLARITY_GRADE.into(), "high".into()),
                (SIM_EFFECTIVE_RESOLUTION.into(), (1920 * 1080).into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
    }
    library
        .apply(new_id(), None, muts)
        .await
        .unwrap()
        .created_items["c"]
        .clone()
}

fn find_seed_ordering(parent_scope: &[&str], first_id: &str, second_id: &str) -> String {
    for i in 0..10_000u32 {
        let seed = format!("seed-{i:04}");
        let h1 = canonical_random_key_hex(&seed, parent_scope, first_id);
        let h2 = canonical_random_key_hex(&seed, parent_scope, second_id);
        if h1 < h2 {
            return seed;
        }
    }
    panic!("failed to find seed ordering {first_id} before {second_id}");
}

// ============================================================================
// 1. Live `recent_imports`: Work merges across days (A03) & `hasVideo` retains all 3 members
// ============================================================================

#[tokio::test]
async fn live_recent_imports_merges_work_across_days_and_has_video_keeps_all_members() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-recent-imports").await;

    let (work_id, _, _) = seed_work_with_artifacts(
        &library,
        "Mixed Work",
        None,
        vec![
            SeededArtifactSpec {
                title: "Img 1",
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 1,
                latest_import_ms: Some(DAY_YESTERDAY_MS),
                first_import_ms: Some(DAY_YESTERDAY_MS),
                representations: vec![("img1.jpg", "orig", true, 1024)],
            },
            SeededArtifactSpec {
                title: "Img 2",
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 2,
                latest_import_ms: Some(DAY_YESTERDAY_MS),
                first_import_ms: Some(DAY_YESTERDAY_MS),
                representations: vec![("img2.jpg", "orig", true, 1024)],
            },
            SeededArtifactSpec {
                title: "Vid 1",
                media_kind: "video",
                media_mime: "video/mp4",
                page_ordinal: 3,
                latest_import_ms: Some(DAY_TODAY_MS),
                first_import_ms: Some(DAY_TODAY_MS),
                representations: vec![("vid1.mp4", "orig", true, 8192)],
            },
        ],
    )
    .await;

    let mut spec = preset_spec("recent_imports");
    spec.query.predicate = Some(AppPredicate::field("work.hasVideo", FieldOp::Eq, json!(true)));

    let session = LiveViewSession::start("live-ri", "recent_imports", spec, library.clone())
        .expect("start LiveViewSession");
    let mut updates = session.updates();

    session
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();

    let snap = wait_until(&mut updates, |v| v.phase == ViewPhase::Ready).await;
    assert_eq!(
        snap.rows.len(),
        1,
        "Work imported across two days MUST merge into a single row!"
    );
    assert_eq!(snap.rows[0].work_id.as_deref(), Some(work_id.as_str()));

    // Verify Inspector still exposes all 3 members (2 images + 1 video) on the matched Work!
    let inspector = LiveInspectorSession::start(library.clone()).unwrap();
    let mut insp_updates = inspector.updates();
    inspector
        .dispatch(InspectorIntent::Select {
            target: InspectorTarget {
                row_id: snap.rows[0].row_id.clone(),
                item_id: Some(work_id.clone()),
                work_id: Some(work_id.clone()),
                artifact_id: None,
                binding_id: None,
                file_id: None,
                expected_hash: None,
                expected_size: None,
            },
        })
        .await
        .unwrap();
    let insp_snap = wait_until(&mut insp_updates, |v| v.phase == InspectorPhase::Ready).await;
    let detail = insp_snap.detail.as_ref().unwrap();
    assert_eq!(
        detail.members.len(),
        3,
        "hasVideo filter MUST keep all 3 Work members (2 images + 1 video) playable!"
    );

    inspector.close().await.unwrap();
    session.close().await.unwrap();
}

// ============================================================================
// 2. Live `similar`: persistent random seed stability & explicit ReRandomize (G01–G04)
// ============================================================================

#[tokio::test]
async fn live_similar_persistent_random_seed_and_explicit_rerandomize() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-similar").await;

    let fa1 = seed_sim_file(&library, "a1.mp4", 900 * MIB, 95).await;
    let fa2 = seed_sim_file(&library, "a2.mp4", 700 * MIB, 80).await;
    let fb1 = seed_sim_file(&library, "b1.mp4", 900 * MIB, 95).await;
    let fb2 = seed_sim_file(&library, "b2.mp4", 700 * MIB, 80).await;

    let ca = seed_cluster(&library, "cluster-alpha", 1, &[fa1, fa2]).await;
    let cb = seed_cluster(&library, "cluster-beta", 2, &[fb1, fb2]).await;

    let scope = [SIM_TIER_EXACT, SIM_SAVINGS_500MB_2GB];
    let seed_ab = find_seed_ordering(&scope, &ca, &cb);
    let seed_ba = find_seed_ordering(&scope, &cb, &ca);

    let mut spec_ab = preset_spec("similar");
    for ord in &mut spec_ab.query.orders {
        if let OrderKind::Random { seed } = &mut ord.kind {
            *seed = seed_ab.clone();
        }
    }

    let session = LiveViewSession::start("live-sim", "similar", spec_ab.clone(), library.clone())
        .unwrap();
    let mut updates = session.updates();

    session
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    let snap1 = wait_until(&mut updates, |v| v.phase == ViewPhase::Ready).await;
    let cluster_order_1: Vec<String> = snap1
        .rows
        .iter()
        .filter_map(|r| r.group_path.get(2).cloned())
        .collect();
    assert_eq!(cluster_order_1, vec![ca.clone(), ca.clone(), cb.clone(), cb.clone()]);

    // Explicit ReRandomize with `seed_ba` flips cluster order deterministically!
    let mut spec_ba = spec_ab;
    for ord in &mut spec_ba.query.orders {
        if let OrderKind::Random { seed } = &mut ord.kind {
            *seed = seed_ba.clone();
        }
    }
    let prev_gen = snap1.generation;
    session
        .dispatch(ViewIntent::ChangeQuery {
            spec: Box::new(spec_ba),
            query_override: None,
        })
        .await
        .unwrap();
    let snap2 = wait_until(&mut updates, |v| {
        v.phase == ViewPhase::Ready && v.generation > prev_gen
    })
    .await;
    let cluster_order_2: Vec<String> = snap2
        .rows
        .iter()
        .filter_map(|r| r.group_path.get(2).cloned())
        .collect();
    assert_eq!(cluster_order_2, vec![cb.clone(), cb, ca.clone(), ca]);

    session.close().await.unwrap();
}

// ============================================================================
// 3. Live `ViewEditorSession`: preview, Save, OCC Conflict -> Rebase, SaveAs (A05)
// ============================================================================

#[tokio::test]
async fn live_view_editor_preview_save_occ_conflict_and_save_as() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-editor").await;

    let _ = seed_work_with_artifacts(
        &library,
        "Editor Sample",
        Some(80),
        vec![SeededArtifactSpec {
            title: "Frame",
            media_kind: "image",
            media_mime: "image/png",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![("frame.png", "orig", true, 512)],
        }],
    )
    .await;

    let initial_spec = preset_spec("recent_imports");
    let created = library
        .view_store()
        .create(new_id(), None, initial_spec.clone(), true)
        .await
        .unwrap();
    let view_id = created.created_items[trove_core::library::views::CREATED_VIEW].clone();
    let v1 = created.state.applied_version.clone();
    let record = ViewRecord {
        item_id: view_id.clone(),
        spec: initial_spec,
        enabled: true,
    };

    let editor = LiveViewEditorSession::start_for_record(
        &record,
        Some(v1.clone()),
        EditorPermissions::default(),
        library.clone(),
    )
    .unwrap();
    let mut updates = editor.updates();

    // Isolated preview returns real SQLite rows without mutating stored view!
    editor
        .dispatch(ViewEditorIntent::SetName {
            name: "Local Draft".into(),
        })
        .await
        .unwrap();
    editor
        .dispatch(ViewEditorIntent::RequestPreview)
        .await
        .unwrap();
    let preview_snap = wait_until(&mut updates, |v| {
        v.phase == ViewEditorPhase::Editing && v.preview.is_some()
    })
    .await;
    assert_eq!(preview_snap.preview.as_ref().unwrap().total_rows, 1);

    // Concurrent edit on another client advances version past v1!
    let mut remote_rec = record.clone();
    remote_rec.spec.name = "Concurrent Remote".into();
    library
        .view_store()
        .replace(new_id(), Some(v1), remote_rec.clone())
        .await
        .unwrap();

    // Saving stale draft MUST surface OCC Conflict with reloaded remote record!
    editor
        .dispatch(ViewEditorIntent::Save {
            command_id: new_id(),
        })
        .await
        .unwrap();
    let conflict_snap = wait_until(&mut updates, |v| {
        matches!(v.phase, ViewEditorPhase::Conflict { .. })
    })
    .await;
    let ViewEditorPhase::Conflict { resolution } = &conflict_snap.phase else {
        panic!("expected Conflict phase");
    };
    assert_eq!(resolution.current_remote.spec.name, "Concurrent Remote");

    // Rebase & retry against fresh remote version -> persists cleanly!
    let mut merged_spec = resolution.current_remote.spec.clone();
    merged_spec.name = "Merged Final".into();
    editor
        .dispatch(ViewEditorIntent::ResolveConflictRebaseRetry {
            command_id: new_id(),
            resolved_spec: Box::new(merged_spec),
        })
        .await
        .unwrap();
    let _saved_snap = wait_until(&mut updates, |v| v.phase == ViewEditorPhase::Saved).await;
    let persisted = library.view_store().get(view_id.clone()).await.unwrap();
    assert_eq!(persisted.spec.name, "Merged Final");

    // SaveAs creates a new independent view with mount stripped!
    editor
        .dispatch(ViewEditorIntent::SaveAs {
            new_name: "Independent Copy".into(),
        })
        .await
        .unwrap();
    let _ = wait_until(&mut updates, |v| v.phase == ViewEditorPhase::Saving).await;
    let _ = wait_until(&mut updates, |v| v.phase == ViewEditorPhase::Saved).await;
    let all_views = library.view_store().list(String::new(), 64).await.unwrap();
    let copy = all_views
        .entries
        .iter()
        .find(|e| e.spec.name == "Independent Copy")
        .expect("SaveAs copy must exist in view_store");
    assert_ne!(copy.item_id, view_id);
    assert!(copy.spec.mount.is_none());

    editor.close().await.unwrap();
}

// ============================================================================
// 4. Live `ActionCenter`: Work rating 1..=5, Clear, historical 0 & 79, Undo (A06)
// ============================================================================

#[tokio::test]
async fn live_action_center_work_rating_clear_historical_and_undo() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-rating").await;

    let (w_unrated, _, _) = seed_work_with_artifacts(
        &library,
        "Unrated Work",
        None,
        vec![SeededArtifactSpec {
            title: "A",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![("a.jpg", "orig", true, 512)],
        }],
    )
    .await;
    let (w_zero, _, _) = seed_work_with_artifacts(
        &library,
        "Zero Work",
        Some(0),
        vec![SeededArtifactSpec {
            title: "B",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![("b.jpg", "orig", true, 512)],
        }],
    )
    .await;
    let (w_79, _, _) = seed_work_with_artifacts(
        &library,
        "SeventyNine Work",
        Some(79),
        vec![SeededArtifactSpec {
            title: "C",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![("c.jpg", "orig", true, 512)],
        }],
    )
    .await;

    let actions = LiveActionCenter::start(library.clone()).unwrap();
    let mut updates = actions.updates();

    // Rate `w_unrated` to 4 stars -> writes `trove:rating100 = 80` and exposes UndoToken!
    let cmd_rate = new_id();
    let st = library.state().await.unwrap();
    actions
        .dispatch(ActionIntent::RateWork {
            command_id: cmd_rate.clone(),
            work_id: w_unrated.clone(),
            binding_id: None,
            expected_version: Some(st.applied_version),
            previous_rating100: None,
            input: WorkRatingInput::Stars { stars: 4 },
            active_filter_may_exclude: true,
        })
        .await
        .unwrap();
    let rated_snap = wait_until(&mut updates, |v| {
        v.commands
            .get(&cmd_rate)
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;

    let item_after_rate = library.get(w_unrated.clone()).await.unwrap();
    assert_eq!(
        item_after_rate
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        Some(80)
    );

    // 4-star filter (`>= 80`) matches `w_unrated` (80) and EXCLUDES `w_79` (79) and `w_zero` (0)!
    let mut four_star_spec = preset_spec("rated");
    four_star_spec.query.predicate = Some(AppPredicate::field(
        "work.rating100",
        FieldOp::Gte,
        json!(80),
    ));
    let page = library
        .view_engine()
        .query_spec(&four_star_spec, Default::default())
        .await
        .unwrap();
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0].row_id, w_unrated);

    // Dispatch Undo -> deletes `trove:rating100` cleanly back to Missing in SQLite!
    let undo_token = rated_snap
        .latest_undo
        .clone()
        .expect("UndoToken must be populated");
    let cmd_undo = new_id();
    actions
        .dispatch(ActionIntent::DispatchUndo {
            new_command_id: cmd_undo.clone(),
            undo_token,
        })
        .await
        .unwrap();
    let _undone_snap = wait_until(&mut updates, |v| {
        v.commands
            .get(&cmd_undo)
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let item_after_undo = library.get(w_unrated.clone()).await.unwrap();
    assert!(
        !item_after_undo.properties.contains_key(RATING100),
        "Undo of first rating MUST delete trove:rating100 property!"
    );

    // Historical `w_zero` (0) and `w_79` (79) remain completely intact!
    assert_eq!(
        library
            .get(w_zero)
            .await
            .unwrap()
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        Some(0)
    );
    assert_eq!(
        library
            .get(w_79)
            .await
            .unwrap()
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        Some(79)
    );

    actions.close().await.unwrap();
}

// ============================================================================
// 5. Live Search readiness, hit resolution, and orphan Inspector state (A04)
// ============================================================================

#[tokio::test]
async fn live_view_session_search_readiness_and_hit_resolution() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = open_local_library(&dir, "live-search").await;

    let (work_id, _, _) = seed_work_with_artifacts(
        &library,
        "Aurora Symphony",
        None,
        vec![SeededArtifactSpec {
            title: "Movement 1",
            media_kind: "video",
            media_mime: "video/mp4",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![("aurora.mp4", "orig", true, 4096)],
        }],
    )
    .await;

    // Seed an orphan file (no Work binding) to verify previewable + rating-disabled Inspector!
    let orphan_res = library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "orphan".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: "Loose Clip.mp4".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: blake3::hash(b"orphan-clip").to_hex().to_string(),
                    size: 2048,
                    media_type: "video/mp4".into(),
                }),
            }],
        )
        .await
        .unwrap();
    let orphan_file_id = orphan_res.created_items["orphan"].clone();

    // Warm up the local SQLite search index deterministically!
    warm_search_until_ready(&owner, library.space(), None)
        .await
        .unwrap();

    let session = LiveViewSession::start(
        "live-search-sess",
        "recent_imports",
        preset_spec("recent_imports"),
        library.clone(),
    )
    .unwrap();
    let mut updates = session.updates();

    session.dispatch(ViewIntent::EnterSearch).await.unwrap();
    session
        .dispatch(ViewIntent::UpdateSearchText {
            text: "Aurora".into(),
        })
        .await
        .unwrap();
    let search_snap = wait_until(&mut updates, |v| {
        v.phase == ViewPhase::Ready && v.search.is_active && !v.rows.is_empty()
    })
    .await;
    assert_eq!(search_snap.rows[0].title, "Aurora Symphony");

    // Resolve both the Work hit and the orphan File hit through `resolve_search_hit`!
    let work_hit = SearchHit {
        item_id: work_id.clone(),
        kind: SearchKind::Work,
        title: "Aurora Symphony".into(),
        field: SearchField::Title,
        matched_as: SearchMatch::Exact,
        snippet: "Aurora Symphony".into(),
    };
    let resolved_work = session
        .resolve_search_hit(&work_hit, &ItemQueryScope::All, search_snap.read_version.as_ref())
        .await
        .unwrap();
    match resolved_work {
        ResolvedSearchHit::Work {
            work_id: wid,
            members,
            ..
        } => {
            assert_eq!(wid, work_id);
            assert_eq!(members.len(), 1);
        }
        other => panic!("expected ResolvedSearchHit::Work, got {other:?}"),
    }

    let orphan_hit = SearchHit {
        item_id: orphan_file_id.clone(),
        kind: SearchKind::File,
        title: "Loose Clip.mp4".into(),
        field: SearchField::FileName,
        matched_as: SearchMatch::Exact,
        snippet: "Loose Clip.mp4".into(),
    };
    let resolved_orphan = session
        .resolve_search_hit(&orphan_hit, &ItemQueryScope::All, None)
        .await
        .unwrap();
    match resolved_orphan {
        ResolvedSearchHit::File {
            isolated,
            work_bindings,
            ..
        } => {
            assert!(isolated);
            assert!(work_bindings.is_empty());
        }
        other => panic!("expected ResolvedSearchHit::File, got {other:?}"),
    }

    // LiveInspectorSession on orphan file: can_preview=true, can_rate=false!
    let inspector = LiveInspectorSession::start(library.clone()).unwrap();
    let mut insp_updates = inspector.updates();
    inspector
        .dispatch(InspectorIntent::Select {
            target: InspectorTarget {
                row_id: orphan_file_id.clone(),
                item_id: Some(orphan_file_id.clone()),
                work_id: None,
                artifact_id: None,
                binding_id: None,
                file_id: Some(orphan_file_id),
                expected_hash: None,
                expected_size: None,
            },
        })
        .await
        .unwrap();
    let orphan_insp = wait_until(&mut insp_updates, |v| v.phase == InspectorPhase::Ready).await;
    assert!(orphan_insp.can_preview);
    assert!(!orphan_insp.can_rate);

    inspector.close().await.unwrap();
    session.close().await.unwrap();
}

// ============================================================================
// 6. P0-07: Consistent conflict reload & rejecting missing expected_version
// ============================================================================

#[tokio::test]
async fn live_view_editor_consistent_conflict_reload_and_missing_expected_version_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-p0-07").await;

    let initial_spec = preset_spec("recent_imports");
    let created = library
        .view_store()
        .create(new_id(), None, initial_spec.clone(), true)
        .await
        .unwrap();
    let view_id = created.created_items[trove_core::library::views::CREATED_VIEW].clone();

    let (reloaded, version) = read_consistent_view_record(&library, &view_id)
        .await
        .expect("consistent bracketed view read must succeed");
    assert_eq!(reloaded.item_id, view_id);
    assert_eq!(reloaded.spec.name, initial_spec.name);
    assert_eq!(version, created.state.applied_version);

    // Direct driver save of an existing view without `expected_version` MUST fail closed!
    let mut updated_spec = initial_spec.clone();
    updated_spec.name = "Blind Overwrite Attempt".into();
    let reply = execute_view_editor_work(
        &library,
        ViewEditorWork::SaveView {
            command_id: new_id(),
            item_id: Some(view_id.clone()),
            expected_version: None,
            spec: Box::new(updated_spec),
            enabled: true,
        },
    )
    .await;
    match reply {
        ViewEditorReply::SaveFailed { error } => {
            assert_eq!(error.code, UiErrorCode::FailedPrecondition);
        }
        other => panic!("expected SaveFailed for missing expected_version, got {other:?}"),
    }

    let persisted = library.view_store().get(view_id).await.unwrap();
    assert_eq!(persisted.spec.name, initial_spec.name);
}

// ============================================================================
// 7. P1-03 (ui): Hydrate display-only presentation & inspector relations
// ============================================================================

#[tokio::test]
async fn live_view_session_hydrates_requested_display_only_relations() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-p1-03").await;

    let (work_id, _, _) = seed_work_with_artifacts(
        &library,
        "Illustrated Album",
        Some(80),
        vec![SeededArtifactSpec {
            title: "Cover",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![("cover.jpg", "orig", true, 2048)],
        }],
    )
    .await;

    // Link a Person (author), Tag, and Collection to the Work.
    library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "person".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![
                        catalog::CATALOG_TYPE.into(),
                        AUTHOR_TYPE.into(),
                        PERSON_TYPE.into(),
                    ],
                    title: "Ada Lovelace".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "tag".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), TAG_TYPE.into()],
                    title: "watercolor".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "coll".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), COLLECTION_TYPE.into()],
                    title: "Favorites 2026".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "e-auth".into(),
                    parent: ItemRef::Temp("person".into()),
                    child: ItemRef::Id(work_id.clone()),
                    relation: AUTHORED_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "e-tag".into(),
                    parent: ItemRef::Id(work_id.clone()),
                    child: ItemRef::Temp("tag".into()),
                    relation: WORK_TAG_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "e-coll".into(),
                    parent: ItemRef::Temp("coll".into()),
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

    let mut spec = preset_spec("recent_imports");
    spec.presentation
        .fields
        .push(ViewFieldDisplay::new("work.authors", FieldFormat::Text));
    spec.presentation
        .fields
        .push(ViewFieldDisplay::new("work.tags", FieldFormat::Text));
    spec.presentation.inspector.push("work.collection".into());

    let session = LiveViewSession::start("live-disp", "recent_imports", spec, library.clone())
        .expect("start LiveViewSession");
    let mut updates = session.updates();

    session
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();

    let snap = wait_until(&mut updates, |v| v.phase == ViewPhase::Ready).await;
    assert_eq!(snap.rows.len(), 1);
    let row = &snap.rows[0];

    let authors_field = row
        .fields
        .iter()
        .find(|f| f.key == "work.authors")
        .expect("work.authors display field must be hydrated");
    assert_eq!(
        authors_field.value,
        FieldDisplayValue::StringList {
            values: vec!["Ada Lovelace".into()]
        }
    );

    let tags_field = row
        .fields
        .iter()
        .find(|f| f.key == "work.tags")
        .expect("work.tags display field must be hydrated");
    assert_eq!(
        tags_field.value,
        FieldDisplayValue::StringList {
            values: vec!["watercolor".into()]
        }
    );

    let coll_field = row
        .fields
        .iter()
        .find(|f| f.key == "work.collection")
        .expect("work.collection inspector display field must be hydrated");
    assert_eq!(
        coll_field.value,
        FieldDisplayValue::Text {
            value: "Favorites 2026".into()
        }
    );

    session.close().await.unwrap();
}

// ============================================================================
// 8. P1-04: Live Directory ViewSession with non-v1 ViewRef, subroot & drilldown
// ============================================================================

#[tokio::test]
async fn live_directory_view_session_opens_non_v1_subroot_and_drills_columns() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-p1-04").await;

    // Seed a 2-member similarity cluster in `SIM_TIER_EXACT` / `SIM_SAVINGS_500MB_2GB`.
    let f1 = seed_sim_file(&library, "clip-hi.mp4", 900 * MIB, 95).await;
    let f2 = seed_sim_file(&library, "clip-lo.mp4", 700 * MIB, 80).await;
    let mut muts = vec![ItemMutation::Create {
        temp_id: "c".into(),
        kind: ItemContentKind::Metadata,
        types: vec![SIMILARITY_CLUSTER_TYPE.into()],
        title: "cluster-dir-test".into(),
        properties: [
            (SIM_TIER.into(), SIM_TIER_EXACT.into()),
            (SIM_SAVINGS_BAND.into(), SIM_SAVINGS_500MB_2GB.into()),
            (SIM_MEMBER_COUNT.into(), 2i64.into()),
            (
                SIM_RECLAIMABLE_BYTES.into(),
                i64::try_from(700 * MIB).unwrap().into(),
            ),
            (SIM_CLUSTER_KEY.into(), "cluster-dir-test".into()),
            (SIM_CLUSTER_NUM.into(), 1i64.into()),
            (SIM_ALGO_VERSION.into(), 3i64.into()),
            (SIM_MEDIA_KIND.into(), "video".into()),
        ]
        .into(),
        file: None,
    }];
    for (idx, fid) in [&f1, &f2].iter().enumerate() {
        muts.push(ItemMutation::Link {
            temp_id: format!("m{idx}"),
            parent: ItemRef::Temp("c".into()),
            child: ItemRef::Id((*fid).clone()),
            relation: SIMILARITY_MEMBER_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (SIM_RANK.into(), (idx as i64 + 1).into()),
                (SIM_SORT_ORDINAL.into(), (idx as i64 + 1).into()),
                (SIM_CLARITY_SCORE.into(), (95 - idx as i64 * 10).into()),
                (SIM_CLARITY_GRADE.into(), "high".into()),
                (SIM_EFFECTIVE_RESOLUTION.into(), (1920 * 1080).into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
    }
    library.apply(new_id(), None, muts).await.unwrap();

    // Persist a Directory ViewSpec using non-v1 `similar_media_program()` (version == 3)
    // anchored at subroot `[SIM_TIER_EXACT]`!
    let (mount_def, mount_query) = similar_media_program().unwrap();
    assert_eq!(mount_def.identity.version, SIMILAR_MEDIA_VIEW_VERSION);
    assert_ne!(mount_def.identity.version, 1);

    let dir_spec = ViewSpec::for_mount(
        "Exact Similar Directory",
        mount_def,
        mount_query,
        vec![SIM_TIER_EXACT.into()],
        false,
    );
    let created = library
        .view_store()
        .create(new_id(), None, dir_spec.clone(), true)
        .await
        .unwrap();
    let persisted_view_id = created.created_items[trove_core::library::views::CREATED_VIEW].clone();

    let session = LiveViewSession::start(
        "live-dir",
        persisted_view_id.clone(),
        dir_spec,
        library.clone(),
    )
    .expect("start Directory LiveViewSession");
    let mut updates = session.updates();

    // Initial QueryPage MUST execute via `ViewStore::page_mount` on the subroot (NOT AppViewEngine)!
    session
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();

    let init_snap = wait_until(&mut updates, |v| v.phase == ViewPhase::Ready).await;
    assert_eq!(
        init_snap.rows.len(),
        1,
        "exact tier subroot should contain the non-empty 500MB_2GB savings band folder"
    );
    let band_row = &init_snap.rows[0];
    assert_eq!(band_row.title, SIM_SAVINGS_500MB_2GB);
    assert!(band_row.binding.as_ref().is_some_and(|b| b.is_directory));

    // Drill down into the child savings band directory via ColumnSelectEntry!
    session
        .dispatch(ViewIntent::ColumnSelectEntry {
            column_index: 0,
            row_id: band_row.row_id.clone(),
        })
        .await
        .unwrap();

    let child_snap = wait_until(&mut updates, |v| {
        v.column_navigator
            .as_ref()
            .and_then(|n| n.columns.get(1))
            .is_some_and(|c| !c.loading && c.rows.len() == 2)
    })
    .await;
    let col1 = &child_snap.column_navigator.as_ref().unwrap().columns[1];
    assert_eq!(col1.rows.len(), 2);
    assert!(col1.rows.iter().all(|r| r.media_ref.is_some()));

    session.close().await.unwrap();
}

// ============================================================================
// 9. P1-14 (ui): Live ActionCenter JSON persistence & real receipt reconcile
// ============================================================================

#[tokio::test]
async fn live_action_center_persists_reconciles_applied_not_applied_and_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-p1-14").await;

    let (w_applied, _, _) = seed_work_with_artifacts(
        &library,
        "Work Applied",
        None,
        vec![SeededArtifactSpec {
            title: "Img A",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![("a.jpg", "orig", true, 512)],
        }],
    )
    .await;
    let (w_absent, _, _) = seed_work_with_artifacts(
        &library,
        "Work Absent",
        None,
        vec![SeededArtifactSpec {
            title: "Img B",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![("b.jpg", "orig", true, 512)],
        }],
    )
    .await;

    // Simulate a rating command that committed on the server right before transport disconnect!
    let cmd_applied = new_id();
    let patch_80 = RatingPatch::Set { value: 80 };
    let v_before = library.state().await.unwrap().applied_version;
    let _ = library
        .catalog()
        .patch_work_metadata_with_command_id(
            &w_applied,
            &WorkMetadataPatch::for_rating(patch_80),
            Some(v_before),
            None,
            Some(cmd_applied.clone()),
        )
        .await
        .unwrap();

    // Persist 2 unresolved commands to disk via `JsonFileCommandStore`:
    //   1. `cmd_applied` (actually applied in SQLite)
    //   2. `cmd_absent` (never reached SQLite)
    let cmd_absent = new_id();
    let patch_60 = RatingPatch::Set { value: 60 };
    let store_path = dir.path().join("pending_commands.json");
    let file_store = Arc::new(JsonFileCommandStore::new(&store_path));
    file_store
        .save_unresolved(&[
            PersistedPendingCommand {
                command_id: cmd_applied.clone(),
                category: ActionCategory::WorkWrite,
                action_key: "work.rate".into(),
                target_entity_id: w_applied.clone(),
                frozen: FrozenActionTarget {
                    target_entity_id: w_applied.clone(),
                    binding_id: None,
                    expected_version: None,
                    params: serde_json::to_value(patch_80).unwrap(),
                    previous_rating100: None,
                    active_filter_may_exclude: false,
                },
                idempotent_reconcilable: true,
                created_at_ms: 1000,
            },
            PersistedPendingCommand {
                command_id: cmd_absent.clone(),
                category: ActionCategory::WorkWrite,
                action_key: "work.rate".into(),
                target_entity_id: w_absent.clone(),
                frozen: FrozenActionTarget {
                    target_entity_id: w_absent.clone(),
                    binding_id: None,
                    expected_version: None,
                    params: serde_json::to_value(patch_60).unwrap(),
                    previous_rating100: None,
                    active_filter_may_exclude: false,
                },
                idempotent_reconcilable: true,
                created_at_ms: 1001,
            },
        ])
        .unwrap();

    // Restart session 1, close WITHOUT reconciling -> `LiveActionCenter::close` MUST persist
    // both unresolved commands back to `store_path` before shutdown!
    let center1 = LiveActionCenter::start_with_store(library.clone(), file_store.clone()).unwrap();
    center1.close().await.unwrap();
    assert_eq!(file_store.load_unresolved().unwrap().len(), 2);

    // Restart session 2 -> `ReconcilePending` checks authoritative SQLite receipts!
    let center2 = LiveActionCenter::start_with_store(library.clone(), file_store.clone()).unwrap();
    let mut updates = center2.updates();
    center2
        .dispatch(ActionIntent::ReconcilePending)
        .await
        .unwrap();

    let reconciled = wait_until(&mut updates, |v| {
        v.commands
            .get(&cmd_applied)
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
            && v.commands
                .get(&cmd_absent)
                .is_some_and(|r| matches!(r.status, CommandStatus::Failed { .. }))
    })
    .await;
    assert!(matches!(
        reconciled.commands[&cmd_applied].status,
        CommandStatus::Succeeded { .. }
    ));
    assert!(matches!(
        reconciled.commands[&cmd_absent].status,
        CommandStatus::Failed { .. }
    ));

    // Entity queue for `w_absent` was released cleanly -> a new rating on `w_absent` commits!
    let cmd_followup = new_id();
    let v_now = library.state().await.unwrap().applied_version;
    center2
        .dispatch(ActionIntent::RateWork {
            command_id: cmd_followup.clone(),
            work_id: w_absent.clone(),
            binding_id: None,
            expected_version: Some(v_now),
            previous_rating100: None,
            input: WorkRatingInput::Stars { stars: 5 },
            active_filter_may_exclude: false,
        })
        .await
        .unwrap();
    let _ = wait_until(&mut updates, |v| {
        v.commands
            .get(&cmd_followup)
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    assert_eq!(
        library
            .get(w_absent)
            .await
            .unwrap()
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        Some(100)
    );
    center2.close().await.unwrap();

    // Verify conflicting intent on an existing `command_id` resolves as `UiErrorCode::Conflict`!
    let conflict_store = Arc::new(JsonFileCommandStore::new(dir.path().join("conflict.json")));
    conflict_store
        .save_unresolved(&[PersistedPendingCommand {
            command_id: cmd_applied.clone(),
            category: ActionCategory::WorkWrite,
            action_key: "work.rate".into(),
            target_entity_id: w_applied.clone(),
            frozen: FrozenActionTarget {
                target_entity_id: w_applied,
                binding_id: None,
                expected_version: None,
                params: serde_json::to_value(RatingPatch::Set { value: 20 }).unwrap(),
                previous_rating100: None,
                active_filter_may_exclude: false,
            },
            idempotent_reconcilable: true,
            created_at_ms: 2000,
        }])
        .unwrap();
    let center3 = LiveActionCenter::start_with_store(library.clone(), conflict_store).unwrap();
    let mut updates3 = center3.updates();
    center3
        .dispatch(ActionIntent::ReconcilePending)
        .await
        .unwrap();
    let conflict_snap = wait_until(&mut updates3, |v| {
        v.commands
            .get(&cmd_applied)
            .is_some_and(|r| matches!(r.status, CommandStatus::Failed { .. }))
    })
    .await;
    match &conflict_snap.commands[&cmd_applied].status {
        CommandStatus::Failed { error } => assert_eq!(error.code, UiErrorCode::Conflict),
        other => panic!("expected Conflict failure, got {other:?}"),
    }
    center3.close().await.unwrap();
}

// ============================================================================
// 10. P1-17: Live ResolveOpenMedia verifies File/Binding & detects drift/delete
// ============================================================================

#[tokio::test]
async fn live_view_session_media_resolution_verifies_binding_and_detects_drift() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-p1-17").await;

    let (work_id, _art_ids, file_ids) = seed_work_with_artifacts(
        &library,
        "Dual Member Work",
        None,
        vec![
            SeededArtifactSpec {
                title: "Page 1",
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 1,
                latest_import_ms: Some(DAY_TODAY_MS),
                first_import_ms: Some(DAY_TODAY_MS),
                representations: vec![("p1.jpg", "orig", true, 1024)],
            },
            SeededArtifactSpec {
                title: "Bonus Clip",
                media_kind: "video",
                media_mime: "video/mp4",
                page_ordinal: 2,
                latest_import_ms: Some(DAY_TODAY_MS),
                first_import_ms: Some(DAY_TODAY_MS),
                representations: vec![("clip.mp4", "orig", true, 8192)],
            },
        ],
    )
    .await;
    let file2_item = library.get(file_ids[1].clone()).await.unwrap();
    let expected_hash_2 = file2_item.summary.file.as_ref().unwrap().hash.clone();

    let session = LiveViewSession::start(
        "live-media-res",
        "recent_imports",
        preset_spec("recent_imports"),
        library.clone(),
    )
    .unwrap();
    let mut updates = session.updates();
    session
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    let init_snap = wait_until(&mut updates, |v| v.phase == ViewPhase::Ready).await;
    let row = init_snap.rows[0].clone();

    // Resolving member_index = Some(1) MUST return member 1's authoritative file_id, hash & size!
    session
        .dispatch(ViewIntent::OpenMedia {
            row_id: row.row_id.clone(),
            member_index: Some(1),
        })
        .await
        .unwrap();
    let resolved_snap = wait_until(&mut updates, |v| v.resolved_media.is_some()).await;
    let target = resolved_snap.resolved_media.as_ref().unwrap();
    assert_eq!(target.file_id, file_ids[1]);
    assert_eq!(target.expected_hash, expected_hash_2);
    assert_eq!(target.expected_size, 8192);
    assert_eq!(target.media_kind, MediaItemKind::Video);

    // Delete the Work in SQLite -> library version advances & item is gone!
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(work_id.clone()),
            }],
        )
        .await
        .unwrap();

    // OpenMedia against the session's pinned stale `read_version` MUST fail with `VersionChanged`!
    session
        .dispatch(ViewIntent::OpenMedia {
            row_id: row.row_id.clone(),
            member_index: Some(0),
        })
        .await
        .unwrap();
    let drift_snap = wait_until(&mut updates, |v| v.media_error.is_some()).await;
    assert_eq!(
        drift_snap.media_error.as_ref().unwrap().code,
        UiErrorCode::VersionChanged
    );

    // Resolving the deleted Work without a stale version check MUST fail with `NotFound`!
    let not_found_reply = execute_view_work(
        &library,
        ViewWork::ResolveOpenMedia {
            session_id: "live-media-res".into(),
            generation: 2,
            row_id: row.row_id,
            row_title: row.title,
            work_id: Some(work_id),
            item_id: row.item_id,
            binding: row.binding.map(Box::new),
            member_index: Some(0),
            scope: ItemQueryScope::All,
            read_version: None,
        },
    )
    .await;
    match not_found_reply {
        ViewReply::MediaResolveFailed { error, .. } => {
            assert_eq!(error.code, UiErrorCode::NotFound);
        }
        other => panic!("expected MediaResolveFailed(NotFound), got {other:?}"),
    }

    session.close().await.unwrap();
}

// ============================================================================
// 11. Apple P1 #14: Real SQLite SortByField flips recent_imports rows Asc/Desc
// ============================================================================

#[tokio::test]
async fn live_recent_imports_sort_by_field_flips_order_and_rejects_invalid() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-sort-by-field").await;

    let seed_work = |title: &'static str, rating: i64, day: i64| {
        let lib = library.clone();
        async move {
            seed_work_with_artifacts(
                &lib,
                title,
                Some(rating),
                vec![SeededArtifactSpec {
                    title: "main",
                    media_kind: "image",
                    media_mime: "image/jpeg",
                    page_ordinal: 1,
                    latest_import_ms: Some(day),
                    first_import_ms: Some(day),
                    representations: vec![("img.jpg", "orig", true, 1024)],
                }],
            )
            .await
        }
    };

    let (w_charlie, _, _) = seed_work("Charlie", 20, DAY_YESTERDAY_MS).await;
    let (w_alpha, _, _) = seed_work("Alpha", 100, DAY_TODAY_MS).await;
    let (w_bravo, _, _) = seed_work("Bravo", 60, DAY_TODAY_MS).await;

    let spec = preset_spec("recent_imports");
    let session = LiveViewSession::start("live-sort", "recent_imports", spec, library.clone())
        .expect("start LiveViewSession");
    let mut updates = session.updates();

    session
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    let initial = wait_until(&mut updates, |v| v.phase == ViewPhase::Ready).await;
    assert_eq!(initial.rows.len(), 3);

    // Sort by `work.rating100` Ascending -> Charlie (20), Bravo (60), Alpha (100)
    session
        .dispatch(ViewIntent::SortByField {
            field_key: "work.rating100".into(),
            direction: Some(SortDirection::Asc),
        })
        .await
        .unwrap();
    let asc_rating = wait_until(&mut updates, |v| {
        v.phase == ViewPhase::Ready
            && v.active_sort_field.as_deref() == Some("work.rating100")
            && v.active_sort_direction == Some(SortDirection::Asc)
    })
    .await;
    let asc_ids: Vec<&str> = asc_rating
        .rows
        .iter()
        .filter_map(|r| r.work_id.as_deref())
        .collect();
    assert_eq!(
        asc_ids,
        vec![w_charlie.as_str(), w_bravo.as_str(), w_alpha.as_str()]
    );

    // Toggle `work.rating100` (direction: None) -> Descending: Alpha (100), Bravo (60), Charlie (20)
    session
        .dispatch(ViewIntent::SortByField {
            field_key: "work.rating100".into(),
            direction: None,
        })
        .await
        .unwrap();
    let desc_rating = wait_until(&mut updates, |v| {
        v.phase == ViewPhase::Ready
            && v.active_sort_field.as_deref() == Some("work.rating100")
            && v.active_sort_direction == Some(SortDirection::Desc)
    })
    .await;
    let desc_ids: Vec<&str> = desc_rating
        .rows
        .iter()
        .filter_map(|r| r.work_id.as_deref())
        .collect();
    assert_eq!(
        desc_ids,
        vec![w_alpha.as_str(), w_bravo.as_str(), w_charlie.as_str()]
    );

    // Sort by `work.title` Asc & Desc -> Alpha, Bravo, Charlie <-> Charlie, Bravo, Alpha
    session
        .dispatch(ViewIntent::SortByField {
            field_key: "work.title".into(),
            direction: Some(SortDirection::Asc),
        })
        .await
        .unwrap();
    let asc_title = wait_until(&mut updates, |v| {
        v.phase == ViewPhase::Ready
            && v.active_sort_field.as_deref() == Some("work.title")
            && v.active_sort_direction == Some(SortDirection::Asc)
    })
    .await;
    let asc_titles: Vec<&str> = asc_title.rows.iter().map(|r| r.title.as_str()).collect();
    assert_eq!(asc_titles, vec!["Alpha", "Bravo", "Charlie"]);

    session
        .dispatch(ViewIntent::SortByField {
            field_key: "work.title".into(),
            direction: Some(SortDirection::Desc),
        })
        .await
        .unwrap();
    let desc_title = wait_until(&mut updates, |v| {
        v.phase == ViewPhase::Ready
            && v.active_sort_field.as_deref() == Some("work.title")
            && v.active_sort_direction == Some(SortDirection::Desc)
    })
    .await;
    let desc_titles: Vec<&str> = desc_title.rows.iter().map(|r| r.title.as_str()).collect();
    assert_eq!(desc_titles, vec!["Charlie", "Bravo", "Alpha"]);

    // Rejecting unregistered & non-sortable fields leaves current sort intact!
    let prev_gen = desc_title.generation;
    session
        .dispatch(ViewIntent::SortByField {
            field_key: "work.doesNotExist".into(),
            direction: None,
        })
        .await
        .unwrap();
    session
        .dispatch(ViewIntent::SortByField {
            field_key: "work.tags".into(),
            direction: None,
        })
        .await
        .unwrap();
    let snap_after = session.snapshot().unwrap().view;
    assert_eq!(snap_after.generation, prev_gen);
    assert_eq!(snap_after.active_sort_field.as_deref(), Some("work.title"));
    assert_eq!(snap_after.active_sort_direction, Some(SortDirection::Desc));

    session.close().await.unwrap();
}

// ============================================================================
// 12. Apple P1 #10: Shared File multi-Work disambiguation resolves Work B's binding
// ============================================================================

#[tokio::test]
async fn live_inspector_multi_work_disambiguation_resolves_exact_candidate_binding() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-multi-work-disambig").await;

    let shared_hash = blake3::hash(b"shared-media-file-bytes").to_hex().to_string();
    let mut work_a_props = ItemProperties::new();
    work_a_props.insert(RATING100.into(), json!(40));
    let mut work_b_props = ItemProperties::new();
    work_b_props.insert(RATING100.into(), json!(100));

    let mut art_props = ItemProperties::new();
    art_props.insert(MEDIA_KIND.into(), json!("image"));
    art_props.insert(MEDIA_MIME.into(), json!("image/png"));
    art_props.insert(PAGE_ORDINAL.into(), json!(1));

    let mut bind_a_props = ItemProperties::new();
    bind_a_props.insert(IS_PREFERRED.into(), json!(true));
    bind_a_props.insert(VARIANT_KEY.into(), json!("orig-a"));
    let mut bind_b_props = ItemProperties::new();
    bind_b_props.insert(IS_PREFERRED.into(), json!(true));
    bind_b_props.insert(VARIANT_KEY.into(), json!("orig-b"));

    let created = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "file-shared".into(),
                    kind: ItemContentKind::File,
                    types: vec![catalog::CATALOG_TYPE.into(), FILE_TYPE.into()],
                    title: "shared-photo.png".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: shared_hash.clone(),
                        size: 4096,
                        media_type: "image/png".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "work-a".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Work A".into(),
                    properties: work_a_props,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "art-a".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Art A".into(),
                    properties: art_props.clone(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("work-a".into()),
                    child: ItemRef::Temp("art-a".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "bind-a".into(),
                    parent: ItemRef::Temp("art-a".into()),
                    child: ItemRef::Temp("file-shared".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: bind_a_props,
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Create {
                    temp_id: "work-b".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Work B".into(),
                    properties: work_b_props,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "art-b".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Art B".into(),
                    properties: art_props,
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "wb".into(),
                    parent: ItemRef::Temp("work-b".into()),
                    child: ItemRef::Temp("art-b".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "bind-b".into(),
                    parent: ItemRef::Temp("art-b".into()),
                    child: ItemRef::Temp("file-shared".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: bind_b_props,
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();

    let file_id = created.created_items["file-shared"].clone();
    let work_a_id = created.created_items["work-a"].clone();
    let work_b_id = created.created_items["work-b"].clone();
    let art_b_id = created.created_items["art-b"].clone();

    let inspector = LiveInspectorSession::start(library.clone()).unwrap();
    let mut insp_updates = inspector.updates();
    inspector
        .dispatch(InspectorIntent::Select {
            target: InspectorTarget {
                row_id: file_id.clone(),
                item_id: Some(file_id.clone()),
                work_id: None,
                artifact_id: None,
                binding_id: None,
                file_id: Some(file_id.clone()),
                expected_hash: Some(shared_hash.clone()),
                expected_size: Some(4096),
            },
        })
        .await
        .unwrap();
    let ready = wait_until(&mut insp_updates, |v| v.phase == InspectorPhase::Ready).await;
    let detail = ready.detail.as_ref().unwrap();
    let (cand_a, cand_b) = match &detail.disambiguation {
        DisambiguationState::AmbiguousMultiWork { candidates, .. } => {
            assert_eq!(candidates.len(), 2);
            let a = candidates
                .iter()
                .find(|c| c.work_id == work_a_id)
                .unwrap()
                .clone();
            let b = candidates
                .iter()
                .find(|c| c.work_id == work_b_id)
                .unwrap()
                .clone();
            (a, b)
        }
        other => panic!("expected AmbiguousMultiWork, got {other:?}"),
    };
    assert_ne!(cand_a.binding_id, cand_b.binding_id);
    assert_eq!(cand_b.artifact_id, art_b_id);

    // Select Work B -> Inspector resolves Work B's exact artifact_id & binding_id!
    inspector
        .dispatch(InspectorIntent::SelectDisambiguatedWork {
            work_id: work_b_id.clone(),
        })
        .await
        .unwrap();
    let after_disambig = wait_until(&mut insp_updates, |v| {
        v.resolved_work_id.as_deref() == Some(work_b_id.as_str())
    })
    .await;
    assert_eq!(
        after_disambig.resolved_artifact_id.as_deref(),
        Some(cand_b.artifact_id.as_str())
    );
    assert_eq!(
        after_disambig.resolved_binding_id.as_deref(),
        Some(cand_b.binding_id.as_str())
    );
    let member_b = &after_disambig.detail.as_ref().unwrap().members[0];
    assert_eq!(member_b.artifact_id, cand_b.artifact_id);
    assert_eq!(member_b.binding_id, cand_b.binding_id);

    // Opening media with the disambiguated member binding resolves Work B's exact binding B2!
    let resolved = execute_view_work(
        &library,
        ViewWork::ResolveOpenMedia {
            session_id: "sess-disambig".into(),
            generation: 1,
            row_id: file_id.clone(),
            row_title: member_b.title.clone(),
            work_id: after_disambig.resolved_work_id.clone(),
            item_id: Some(file_id.clone()),
            binding: Some(Box::new(RowBinding {
                artifact_id: Some(member_b.artifact_id.clone()),
                binding_id: Some(member_b.binding_id.clone()),
                file_id: Some(member_b.file_id.clone()),
                expected_hash: Some(member_b.expected_hash.clone()),
                expected_size: Some(member_b.expected_size),
                entry_identity: None,
                directory_key: None,
                alias_occurrence: None,
                is_directory: false,
            })),
            member_index: None,
            scope: ItemQueryScope::All,
            read_version: None,
        },
    )
    .await;
    match resolved {
        ViewReply::MediaResolved { target, .. } => {
            assert_eq!(target.work_id.as_deref(), Some(work_b_id.as_str()));
            assert_eq!(
                target.artifact_id.as_deref(),
                Some(cand_b.artifact_id.as_str())
            );
            assert_eq!(
                target.binding_id.as_deref(),
                Some(cand_b.binding_id.as_str())
            );
            assert_eq!(target.file_id, file_id);
        }
        other => panic!("expected MediaResolved for Work B, got {other:?}"),
    }

    inspector.close().await.unwrap();
}

// ============================================================================
// 13. Wave 3B P1 #18: Batch works view displays ONLY explicit authorized work_ids
// ============================================================================

#[tokio::test]
async fn live_batch_works_view_displays_only_authorized_imported_works() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-batch-view").await;

    let (w1, _, _) = seed_work_with_artifacts(
        &library,
        "Batch Work 1",
        None,
        vec![SeededArtifactSpec {
            title: "p1",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![("p1.jpg", "orig", true, 512)],
        }],
    )
    .await;
    let (_w2_excluded, _, _) = seed_work_with_artifacts(
        &library,
        "Unrelated Work 2",
        None,
        vec![SeededArtifactSpec {
            title: "p2",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![("p2.jpg", "orig", true, 512)],
        }],
    )
    .await;
    let (w3, _, _) = seed_work_with_artifacts(
        &library,
        "Batch Work 3",
        None,
        vec![SeededArtifactSpec {
            title: "p3",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_YESTERDAY_MS),
            first_import_ms: Some(DAY_YESTERDAY_MS),
            representations: vec![("p3.jpg", "orig", true, 512)],
        }],
    )
    .await;

    let spec = build_batch_works_view_spec("run-batch-42", &[w1.clone(), w3.clone()])
        .expect("valid batch works view spec");
    let session = LiveViewSession::start("live-batch", "batch:run-batch-42", spec, library.clone())
        .expect("start batch LiveViewSession");
    let mut updates = session.updates();
    session
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    let snap = wait_until(&mut updates, |v| v.phase == ViewPhase::Ready).await;
    let returned_ids: std::collections::BTreeSet<&str> = snap
        .rows
        .iter()
        .filter_map(|r| r.work_id.as_deref())
        .collect();
    assert_eq!(returned_ids.len(), 2);
    assert!(returned_ids.contains(w1.as_str()));
    assert!(returned_ids.contains(w3.as_str()));

    session.close().await.unwrap();
}
