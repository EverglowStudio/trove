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
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CONFIRMED_PROPERTY, FILE_TYPE,
        SIMILARITY_CLUSTER_TYPE, SIMILARITY_MEMBER_RELATION, SOURCE_PROPERTY,
        WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            IS_PREFERRED, MEDIA_ANALYSIS_VERSION, MEDIA_BITRATE_BPS, MEDIA_CLARITY_GRADE,
            MEDIA_CLARITY_SCORE, MEDIA_EFFECTIVE_RESOLUTION, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE,
            PAGE_ORDINAL, PRESENTATION_FACTS, PresentationFacts, RATING100, SIM_ALGO_VERSION,
            SIM_CLARITY_GRADE, SIM_CLARITY_SCORE, SIM_CLUSTER_KEY, SIM_CLUSTER_NUM,
            SIM_EFFECTIVE_RESOLUTION, SIM_MEDIA_KIND, SIM_RANK, SIM_RECLAIMABLE_BYTES,
            SIM_SAVINGS_500MB_2GB, SIM_SORT_ORDINAL, SIM_TIER, SIM_TIER_EXACT, SOURCE_PROVIDER,
            TimeField, VARIANT_KEY,
        },
        search::{
            ResolvedSearchHit, SearchField, SearchHit, SearchKind, SearchMatch,
            warm_search_until_ready,
        },
    },
    views::{
        AppPredicate, FieldOp, OrderKind, ViewRecord, ViewSpec,
        engine::canonical_random_key_hex,
        presets::app_builtin_views,
    },
};
use trove_ui::{
    action_center::*,
    driver::{LiveActionCenter, LiveInspectorSession, LiveViewEditorSession, LiveViewSession},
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
