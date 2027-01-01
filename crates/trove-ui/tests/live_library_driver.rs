//! Real SQLite (`weft_core::service::Owner` + `trove_core::library::Library`) end-to-end
//! tests for `trove-ui`'s live `Engine` drivers (`LiveViewSession`, `LiveInspectorSession`,
//! `LiveActionCenter`, and `LiveViewEditorSession`).

#![cfg(not(target_arch = "wasm32"))]

use futures::StreamExt;
use rust_state::{ActorError, BoxStream, Effect, Feature, Published};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use trove_core::ItemPeerVersion;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemQueryScope,
    ItemRef, Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION,
        COLLECTION_TYPE, CONFIRMED_PROPERTY, FILE_TYPE, IN_COLLECTION_RELATION,
        LOCATED_AT_RELATION, PERSON_TYPE, SIMILARITY_CLUSTER_TYPE, SIMILARITY_MEMBER_RELATION,
        SOURCE_LOCATION_TYPE, SOURCE_PROPERTY, TAG_TYPE, WORK_ARTIFACT_RELATION, WORK_TAG_RELATION,
        WORK_TYPE,
        facts::{
            IS_PREFERRED, MEDIA_ANALYSIS_VERSION, MEDIA_BITRATE_BPS, MEDIA_CLARITY_GRADE,
            MEDIA_CLARITY_SCORE, MEDIA_EFFECTIVE_RESOLUTION, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE,
            PAGE_ORDINAL, PRESENTATION_FACTS, PresentationFacts, RATING100, SIM_ALGO_VERSION,
            SIM_CLARITY_GRADE, SIM_CLARITY_SCORE, SIM_CLUSTER_KEY, SIM_CLUSTER_NUM,
            SIM_EFFECTIVE_RESOLUTION, SIM_MEDIA_KIND, SIM_MEMBER_COUNT, SIM_RANK,
            SIM_RECLAIMABLE_BYTES, SIM_SAVINGS_500MB_2GB, SIM_SAVINGS_BAND, SIM_SORT_ORDINAL,
            SIM_TIER, SIM_TIER_EXACT, SOURCE_PARENT_DIR, SOURCE_PROVIDER, SOURCE_REL_PATH,
            TimeField, VARIANT_KEY,
        },
        projection::{RatingPatch, WorkMetadataPatch},
        search::{
            ResolvedSearchHit, SearchField, SearchHit, SearchKind, SearchMatch,
            warm_search_until_ready,
        },
    },
    views::{
        AppPredicate, CREATED_VIEW, FieldFormat, FieldOp, NativeViewLayout, OrderDirection,
        OrderKind, ProviderViewSpec, ScopedOrder, ViewFieldDisplay, ViewLayout, ViewQueryRequest,
        ViewRecord, ViewSpec,
        engine::canonical_random_key_hex,
        presets::{self, SIMILAR_MEDIA_VIEW_VERSION, app_builtin_views, similar_media_program},
    },
};
use trove_ui::{
    action_center::*,
    connection::*,
    driver::{
        CANONICAL_BUILTIN_SIMILAR_SEED, LiveActionCenter, LiveConnectionSession,
        LiveInspectorSession, LiveViewEditorSession, LiveViewSession, SyncWatermarkSnapshot,
        builtin_view_external_id, check_commit_settled, classify_reconcile_connect_error,
        confirm_remote_watermark_snapshot, execute_view_editor_work, execute_view_work,
        fulfill_media_stage_boundary_request, item_version_dominates, list_persisted_views,
        propagate_rerandomize_to_sibling_views,
        propagate_rerandomize_to_sibling_views_with_version, propagate_work_rating_to_views,
        propagate_work_rating_with_version_to_views, query_library_sync_watermark,
        query_view_page_prefer_store, read_consistent_view_record,
        resolve_media_sequence_for_source, resolve_similar_cluster_members_prefer_store,
        resolve_view_reference, resolve_work_members_prefer_store,
        try_hydrate_search_page_to_resident,
    },
    error::{MediaItemKind, UiError, UiErrorCode},
    inspector::*,
    media_stage::*,
    view_editor::*,
    view_session::*,
};
use weft_core::{ConnectError, service::Owner};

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
    let url = format!(
        "sqlite:{}",
        dir.path().join(format!("{space}.db")).display()
    );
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
    spec.query.predicate = Some(AppPredicate::field(
        "work.hasVideo",
        FieldOp::Eq,
        json!(true),
    ));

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

    let session =
        LiveViewSession::start("live-sim", "similar", spec_ab.clone(), library.clone()).unwrap();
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
    assert_eq!(
        cluster_order_1,
        vec![ca.clone(), ca.clone(), cb.clone(), cb.clone()]
    );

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
            command_id: None,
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

fn assert_search_rating(snapshot: &ViewSnapshot, row_id: &str, expected: Option<i64>) {
    let row = snapshot.rows.iter().find(|r| r.row_id == row_id).unwrap();
    assert_eq!(row.current_rating100, expected);
    let column = snapshot
        .list_columns
        .visible_columns
        .iter()
        .find(|col| col.field_key == "search.rating100")
        .expect("search must display its own rating column");
    assert!(!column.sortable);
    let field = row
        .fields
        .iter()
        .find(|f| f.key == column.field_key)
        .unwrap();
    assert_eq!(field.format, FieldFormat::Rating);
    assert_eq!(
        field.value,
        expected.map_or(FieldDisplayValue::Empty, |value| {
            FieldDisplayValue::Rating100 { value }
        })
    );
}

#[tokio::test]
async fn live_search_projects_exact_work_and_file_ratings_in_wide_and_compact_lists() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = open_local_library(&dir, "live-search-exact-rating").await;
    let mut expected = Vec::new();
    for (name, rating) in [
        ("Zero", Some(0)),
        ("Historical", Some(79)),
        ("Unrated", None),
    ] {
        let title = format!("Mountain Lake {name}");
        let file = format!("{title}.jpg");
        let (work_id, _, files) = seed_work_with_artifacts(
            &library,
            &title,
            rating,
            vec![SeededArtifactSpec {
                title: &file,
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 1,
                latest_import_ms: Some(DAY_TODAY_MS),
                first_import_ms: Some(DAY_TODAY_MS),
                representations: vec![(&file, "orig", true, 4096)],
            }],
        )
        .await;
        expected.push((format!("search:Work:{work_id}"), rating));
        expected.push((format!("search:File:{}", files[0]), rating));
    }
    warm_search_until_ready(&owner, library.space(), None)
        .await
        .unwrap();
    let mut spec = preset_spec("recent_imports");
    spec.presentation.fields = vec![ViewFieldDisplay::new("work.title", FieldFormat::Text)];
    let session = LiveViewSession::start("search-exact", "titles", spec, library).unwrap();
    let mut updates = session.updates();
    session
        .dispatch(ViewIntent::UpdateSearchText {
            text: "Mountain Lake".into(),
        })
        .await
        .unwrap();
    let wide = wait_until(&mut updates, |s| {
        s.search.is_active && s.phase == ViewPhase::Ready
    })
    .await;
    assert!(!wide.list_columns.is_compact);
    session
        .dispatch(ViewIntent::ResizeListColumn {
            field_key: "search.rating100".into(),
            width: 155.0,
        })
        .await
        .unwrap();
    session
        .dispatch(ViewIntent::SetAvailableWidth { width: 220.0 })
        .await
        .unwrap();
    let compact = wait_until(&mut updates, |s| s.list_columns.is_compact).await;
    assert!(
        compact
            .list_columns
            .visible_columns
            .iter()
            .any(|c| c.field_key == "search.rating100" && c.width == 155.0)
    );
    for snapshot in [&wide, &compact] {
        for (id, rating) in &expected {
            assert_search_rating(snapshot, id, *rating);
        }
    }
    session.dispatch(ViewIntent::ExitSearch).await.unwrap();
    let restored = wait_until(&mut updates, |s| !s.search.is_active).await;
    assert_eq!(restored.list_columns.visible_columns.len(), 1);
    assert_eq!(
        restored.list_columns.visible_columns[0].field_key,
        "work.title"
    );
    session.close().await.unwrap();
}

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
        .resolve_search_hit(
            &work_hit,
            &ItemQueryScope::All,
            search_snap.read_version.as_ref(),
        )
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

    // The first directory page must respect the effective mount subroot.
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

    // Persist 2 unresolved commands via `DualClassCommandJournal`:
    //   1. `cmd_applied` (actually applied in SQLite)
    //   2. `cmd_absent` (never reached SQLite)
    let cmd_absent = new_id();
    let patch_60 = RatingPatch::Set { value: 60 };
    let journal = trove_ui::DualClassCommandJournal::new(Arc::new(
        trove_ui::InMemoryJournalStoragePort::new(),
    ));
    let file_store = Arc::new(journal.workspace_command_store("ws-live-reconcile"));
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
        .await
        .unwrap();

    // Restart session 1, close WITHOUT reconciling -> `LiveActionCenter::close` MUST persist
    // both unresolved commands back to `store_path` before shutdown!
    let center1 = LiveActionCenter::start_with_store(library.clone(), file_store.clone())
        .await
        .unwrap();
    center1.close().await.unwrap();
    assert_eq!(file_store.load_unresolved().await.unwrap().len(), 2);

    // Restart session 2 -> `ReconcilePending` checks authoritative SQLite receipts!
    let center2 = LiveActionCenter::start_with_store(library.clone(), file_store.clone())
        .await
        .unwrap();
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
    let conflict_journal = trove_ui::DualClassCommandJournal::new(Arc::new(
        trove_ui::InMemoryJournalStoragePort::new(),
    ));
    let conflict_store = Arc::new(conflict_journal.workspace_command_store("ws-live-conflict"));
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
        .await
        .unwrap();
    let center3 = LiveActionCenter::start_with_store(library.clone(), conflict_store)
        .await
        .unwrap();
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

    let shared_hash = blake3::hash(b"shared-media-file-bytes")
        .to_hex()
        .to_string();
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

// ============================================================================
// 14. Built-in Directory & Preset Alias Resolution (native, imported-file, stash, similar)
// ============================================================================

#[allow(clippy::too_many_arguments)]
async fn seed_located_work_file(
    library: &Library,
    title: &str,
    provider: &str,
    import_ms: i64,
    rating100: Option<i64>,
    (file_name, mime): (&str, &str),
    source_rel_path: Option<(&str, &str)>,
) -> (String, String, String) {
    let hash = blake3::hash(format!("loc:{provider}:{title}:{file_name}").as_bytes())
        .to_hex()
        .to_string();
    let mut work_props: ItemProperties = [
        (SOURCE_PROVIDER.into(), provider.into()),
        (TimeField::Published.property().into(), import_ms.into()),
    ]
    .into();
    if let Some(r) = rating100 {
        work_props.insert(RATING100.into(), r.into());
    }
    let pres = serde_json::to_value(PresentationFacts {
        original_name: Some(file_name.into()),
        ..Default::default()
    })
    .unwrap();
    let art_props: ItemProperties = [
        (SOURCE_PROVIDER.into(), provider.into()),
        (MEDIA_KIND.into(), "image".into()),
        (MEDIA_MIME.into(), "image/jpeg".into()),
        (MEDIA_ROLE.into(), "primary".into()),
        (TimeField::LatestImport.property().into(), import_ms.into()),
        (PRESENTATION_FACTS.into(), pres.clone()),
    ]
    .into();
    let mut muts = vec![
        ItemMutation::Create {
            temp_id: "w".into(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
            title: title.into(),
            properties: work_props,
            file: None,
        },
        ItemMutation::Create {
            temp_id: "a".into(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
            title: file_name.into(),
            properties: art_props,
            file: None,
        },
        ItemMutation::Create {
            temp_id: "f".into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: file_name.into(),
            properties: Default::default(),
            file: Some(ItemFile {
                hash,
                size: 4096,
                media_type: mime.into(),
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
                (VARIANT_KEY.into(), "original".into()),
                (IS_PREFERRED.into(), true.into()),
                (PRESENTATION_FACTS.into(), pres),
            ]
            .into(),
            order: ItemOrderTarget::End,
        },
    ];
    if let Some((parent_dir, rel_path)) = source_rel_path {
        muts.push(ItemMutation::Create {
            temp_id: "loc".into(),
            kind: ItemContentKind::Metadata,
            types: vec![SOURCE_LOCATION_TYPE.into()],
            title: file_name.into(),
            properties: [
                (SOURCE_PROVIDER.into(), provider.into()),
                (SOURCE_PARENT_DIR.into(), parent_dir.into()),
                (SOURCE_REL_PATH.into(), rel_path.into()),
            ]
            .into(),
            file: None,
        });
        muts.push(ItemMutation::Link {
            temp_id: "aloc".into(),
            parent: ItemRef::Temp("a".into()),
            child: ItemRef::Temp("loc".into()),
            relation: LOCATED_AT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
    }
    let res = library.apply(new_id(), None, muts).await.unwrap();
    (
        res.created_items["w"].clone(),
        res.created_items["a"].clone(),
        res.created_items["f"].clone(),
    )
}

#[tokio::test]
async fn live_sidebar_uses_published_import_root_and_unregistered_source_group() {
    use trove_core::library::views::{
        Node, Operation,
        names::{NameTemplate, NameToken},
    };

    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "sidebar-mounts").await;
    seed_located_work_file(
        &library,
        "Photo",
        "local",
        DAY_TODAY_MS,
        None,
        ("photo.jpg", "image/jpeg"),
        Some(("Trips", "Trips/photo.jpg")),
    )
    .await;
    seed_located_work_file(
        &library,
        "Archive",
        "stash",
        DAY_TODAY_MS,
        None,
        ("archive.jpg", "image/jpeg"),
        Some(("set", "set/archive.jpg")),
    )
    .await;

    let native = presets::native();
    let matching = presets::registry().unwrap().compile(&native.query).unwrap();
    library
        .view_store()
        .create(
            new_id(),
            None,
            ViewSpec::for_mount(
                "imported-file",
                native.clone(),
                matching.clone(),
                vec![],
                true,
            ),
            true,
        )
        .await
        .unwrap();
    let mut imported = native;
    imported.identity.id = "trove:imported_file".into();
    imported.tree = Node {
        id: "imported-file:locations".into(),
        operation: Operation::LocationTree {
            tree: presets::location_tree_spec(),
            name: NameTemplate {
                tokens: vec![NameToken::OriginalName],
                separator: " ".into(),
            },
        },
    };
    let created = library
        .view_store()
        .create(
            new_id(),
            None,
            ViewSpec::for_mount("Renamed import", imported, matching, vec![], true),
            true,
        )
        .await
        .unwrap();
    let resolved = resolve_view_reference(&library, "imported-file")
        .await
        .unwrap();
    assert_eq!(resolved.view_id, created.created_items[CREATED_VIEW]);
    for alias in ["imported-file", "stash"] {
        let session =
            LiveViewSession::start_by_ref(format!("alias-{alias}"), alias, library.clone())
                .await
                .unwrap();
        let mut updates = session.updates();
        session
            .dispatch(ViewIntent::RequestPage {
                direction: PageRequestDirection::Initial,
            })
            .await
            .unwrap();
        let snap = wait_until(&mut updates, |v| {
            !matches!(v.phase, ViewPhase::Idle | ViewPhase::Loading)
        })
        .await;
        assert_eq!(snap.phase, ViewPhase::Ready, "{alias}");
        if alias == "imported-file" {
            assert!(snap.rows.iter().any(|row| row.title == "Trips"));
        } else {
            assert!(!snap.rows.is_empty());
            assert!(
                snap.rows
                    .iter()
                    .all(|row| row.title != "local" && row.title != "stash")
            );
        }
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn live_builtin_alias_resolution_native_imported_file_stash_and_similar() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-aliases").await;

    let providers = vec![ProviderViewSpec {
        id: "stash".into(),
        label: "Stash %2F".into(),
        short_code: None,
        layout: NativeViewLayout::SourceTree,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_source_label: None,
        date_creator_split_at: None,
    }];
    let native_def = presets::native_with_providers(&providers);
    let native_query = presets::registry()
        .unwrap()
        .compile(&native_def.query)
        .unwrap();

    // Seed local imported-files entry, Stash %2F/data entry, and a Similar cluster.
    let _ = seed_located_work_file(
        &library,
        "Imported Clip",
        "local",
        DAY_TODAY_MS,
        Some(80),
        ("clip.jpg", "image/jpeg"),
        Some(("imported-files/2025", "imported-files/2025/clip.jpg")),
    )
    .await;
    let _ = seed_located_work_file(
        &library,
        "Stash Archive",
        "stash",
        DAY_TODAY_MS + 1_000,
        None,
        ("archive.jpg", "image/jpeg"),
        Some(("data", "data/archive.jpg")),
    )
    .await;
    let sf1 = seed_sim_file(&library, "alias-sim-1.mp4", 900 * MIB, 95).await;
    let sf2 = seed_sim_file(&library, "alias-sim-2.mp4", 700 * MIB, 80).await;
    let mut c_muts = vec![ItemMutation::Create {
        temp_id: "c".into(),
        kind: ItemContentKind::Metadata,
        types: vec![SIMILARITY_CLUSTER_TYPE.into()],
        title: "alias-cluster".into(),
        properties: [
            (SIM_TIER.into(), SIM_TIER_EXACT.into()),
            (SIM_SAVINGS_BAND.into(), SIM_SAVINGS_500MB_2GB.into()),
            (SIM_MEMBER_COUNT.into(), 2i64.into()),
            (
                SIM_RECLAIMABLE_BYTES.into(),
                i64::try_from(700 * MIB).unwrap().into(),
            ),
            (SIM_CLUSTER_KEY.into(), "alias-cluster".into()),
            (SIM_CLUSTER_NUM.into(), 1i64.into()),
            (SIM_ALGO_VERSION.into(), 3i64.into()),
            (SIM_MEDIA_KIND.into(), "video".into()),
        ]
        .into(),
        file: None,
    }];
    for (idx, fid) in [&sf1, &sf2].iter().enumerate() {
        c_muts.push(ItemMutation::Link {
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
    library.apply(new_id(), None, c_muts).await.unwrap();

    // Persist ONLY `native` mount (`subroot = []`) and verify `native`, `imported-file`,
    // `stash` (`Stash %2F/data`), `rated`, `recent_imports`, and `similar` ALL open cleanly
    // by ACTUAL built-in alias strings (NEVER failing with `InvalidArgument`!).
    let native_spec = ViewSpec::for_mount(
        "native",
        native_def.clone(),
        native_query.clone(),
        Vec::new(),
        false,
    );
    library
        .view_store()
        .create(new_id(), None, native_spec, true)
        .await
        .unwrap();

    // 1. Open `native` by alias string
    let native_sess = LiveViewSession::start_by_ref("s-native", "native", library.clone())
        .await
        .expect("resolve & start `native` alias");
    let mut nu = native_sess.updates();
    native_sess
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    let n_snap = wait_until(&mut nu, |v| v.phase == ViewPhase::Ready).await;
    assert!(n_snap.rows.iter().any(|r| r.title == "local"));
    assert!(n_snap.rows.iter().any(|r| r.title == "Stash %2F"));
    native_sess.close().await.unwrap();

    // 2. Open `imported-file` directly with non-UUID alias `view_id = "imported-file"`!
    let imp_sess = LiveViewSession::start(
        "s-imported",
        "imported-file",
        preset_spec("imported_file"),
        library.clone(),
    )
    .unwrap();
    let mut iu = imp_sess.updates();
    imp_sess
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    let i_snap = wait_until(&mut iu, |v| v.phase == ViewPhase::Ready).await;
    assert!(
        i_snap.rows.iter().any(|r| r.title == "2025"),
        "imported-file alias must resolve to `imported-files` subroot containing `2025`, got {:?}",
        i_snap.rows.iter().map(|r| &r.title).collect::<Vec<_>>()
    );
    imp_sess.close().await.unwrap();

    // 3. Open `stash` by alias -> resolves `Stash %2F/data` containing `archive.jpg`!
    let stash_sess = LiveViewSession::start_by_ref("s-stash", "stash", library.clone())
        .await
        .expect("resolve & start `stash` alias");
    let mut su = stash_sess.updates();
    stash_sess
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    let s_snap = wait_until(&mut su, |v| v.phase == ViewPhase::Ready).await;
    assert!(
        s_snap.rows.iter().any(|r| r.title == "archive.jpg"),
        "stash alias must resolve to `Stash %2F/data` containing `archive.jpg`, got {:?}",
        s_snap.rows.iter().map(|r| &r.title).collect::<Vec<_>>()
    );
    stash_sess.close().await.unwrap();

    // 4. Persist a dedicated `stash` view with `mount.subroot = ["Stash %2F", "data"]` and confirm
    // opening via `"stash"` does NOT double-walk the subroot!
    let stash_mount_spec = ViewSpec::for_mount(
        "stash",
        native_def,
        native_query,
        vec!["Stash %2F".into(), "data".into()],
        false,
    );
    library
        .view_store()
        .create(new_id(), None, stash_mount_spec, true)
        .await
        .unwrap();
    let stash_dedup = LiveViewSession::start(
        "s-stash-dedup",
        "stash",
        preset_spec("stash"),
        library.clone(),
    )
    .unwrap();
    let mut sdu = stash_dedup.updates();
    stash_dedup
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    let sd_snap = wait_until(&mut sdu, |v| v.phase == ViewPhase::Ready).await;
    assert!(sd_snap.rows.iter().any(|r| r.title == "archive.jpg"));
    stash_dedup.close().await.unwrap();

    // 5. Open `similar` and `rated` by alias strings!
    let sim_sess = LiveViewSession::start_by_ref("s-similar", "similar", library.clone())
        .await
        .expect("resolve & start `similar` alias");
    let mut simu = sim_sess.updates();
    sim_sess
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    let sim_snap = wait_until(&mut simu, |v| v.phase == ViewPhase::Ready).await;
    assert_eq!(sim_snap.rows.len(), 2);
    sim_sess.close().await.unwrap();

    let rated_res = resolve_view_reference(&library, "rated").await.unwrap();
    assert_eq!(
        rated_res.reference,
        ViewReference::BuiltinAlias {
            alias: BuiltinViewAlias::Rated
        }
    );
}

// ============================================================================
// 15. Unified First-Member (Opposite Import vs Artifact-ID Order) & Search `media_ref`
// ============================================================================

#[tokio::test]
async fn live_opposite_import_vs_artifact_order_open_media_and_search_media_ref() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = open_local_library(&dir, "live-first-member").await;

    // Create a Work with TWO unpaged images where the LATER-created artifact (larger UUIDv7
    // Artifact ID!) has an EARLIER `LatestImport` timestamp than the earlier-created artifact!
    // Unified `order_work_artifacts` / `select_primary_work_member` MUST pick the earlier import
    // consistently in BOTH Works view row projection AND `ResolveOpenMedia` (NEVER `VersionChanged`!).
    let hash_late_id = blake3::hash(b"earlier-import-larger-uuid")
        .to_hex()
        .to_string();
    let hash_early_id = blake3::hash(b"later-import-smaller-uuid")
        .to_hex()
        .to_string();
    let res1 = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Opposite Order Gallery".into(),
                    properties: [(SOURCE_PROVIDER.into(), "fixture".into())].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a_smaller_uuid".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Later Import Smaller ID".into(),
                    properties: [
                        (MEDIA_KIND.into(), "image".into()),
                        (MEDIA_MIME.into(), "image/jpeg".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (
                            TimeField::LatestImport.property().into(),
                            (DAY_TODAY_MS + 5_000).into(),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f_later_import".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "later_import.jpg".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: hash_early_id,
                        size: 1111,
                        media_type: "image/jpeg".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: "wa1".into(),
                    parent: ItemRef::Temp("w".into()),
                    child: ItemRef::Temp("a_smaller_uuid".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "af1".into(),
                    parent: ItemRef::Temp("a_smaller_uuid".into()),
                    child: ItemRef::Temp("f_later_import".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (IS_PREFERRED.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let work_id = res1.created_items["w"].clone();
    let a_smaller_uuid = res1.created_items["a_smaller_uuid"].clone();

    // Second apply creates a strictly larger UUIDv7 Artifact ID with an EARLIER import timestamp!
    tokio::time::sleep(Duration::from_millis(5)).await;
    let res2 = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "a_larger_uuid".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Earlier Import Larger ID".into(),
                    properties: [
                        (MEDIA_KIND.into(), "image".into()),
                        (MEDIA_MIME.into(), "image/png".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (
                            TimeField::LatestImport.property().into(),
                            DAY_YESTERDAY_MS.into(),
                        ),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f_earlier_import".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "earlier_import.png".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: hash_late_id.clone(),
                        size: 2222,
                        media_type: "image/png".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: "wa2".into(),
                    parent: ItemRef::Id(work_id.clone()),
                    child: ItemRef::Temp("a_larger_uuid".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "af2".into(),
                    parent: ItemRef::Temp("a_larger_uuid".into()),
                    child: ItemRef::Temp("f_earlier_import".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "earlier_import.png".into(),
                    properties: [
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (IS_PREFERRED.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let a_larger_uuid = res2.created_items["a_larger_uuid"].clone();
    let f_earlier_import = res2.created_items["f_earlier_import"].clone();
    assert!(
        a_larger_uuid > a_smaller_uuid,
        "artifact UUIDs must be opposite to import-time order"
    );

    let session = LiveViewSession::start(
        "s-opposite",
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
    let snap = wait_until(&mut updates, |v| v.phase == ViewPhase::Ready).await;
    let row = snap
        .rows
        .iter()
        .find(|r| r.work_id.as_deref() == Some(work_id.as_str()))
        .unwrap();
    assert_eq!(
        row.binding.as_ref().and_then(|b| b.file_id.as_deref()),
        Some(f_earlier_import.as_str()),
        "row primary member must follow unified order_work_artifacts (earlier import wins)"
    );

    // Double-click the Work title -> MUST resolve cleanly without false VersionChanged!
    session
        .dispatch(ViewIntent::OpenMedia {
            row_id: row.row_id.clone(),
            member_index: None,
        })
        .await
        .unwrap();
    let opened = wait_until(&mut updates, |v| {
        v.resolved_media.is_some() || v.media_error.is_some()
    })
    .await;
    assert_eq!(
        opened.media_error, None,
        "must NEVER false-report VersionChanged"
    );
    let target = opened.resolved_media.expect("MediaOpenReady target");
    assert_eq!(target.file_id, f_earlier_import);
    assert_eq!(target.artifact_id.as_deref(), Some(a_larger_uuid.as_str()));
    assert_eq!(target.expected_hash, hash_late_id);

    // Search hits for both the Work AND the File MUST populate `media_ref`!
    warm_search_until_ready(&owner, library.space(), None)
        .await
        .unwrap();
    session.dispatch(ViewIntent::EnterSearch).await.unwrap();
    session
        .dispatch(ViewIntent::UpdateSearchText {
            text: "Opposite Order Gallery".into(),
        })
        .await
        .unwrap();
    let search_work = wait_until(&mut updates, |v| {
        v.search.is_active && v.phase == ViewPhase::Ready && !v.rows.is_empty()
    })
    .await;
    let work_hit = search_work
        .rows
        .iter()
        .find(|r| r.work_id.as_deref() == Some(work_id.as_str()))
        .expect("Work search hit must appear");
    let work_media_ref = work_hit
        .media_ref
        .as_ref()
        .expect("Work search hit MUST populate media_ref");
    assert_eq!(work_media_ref.media_kind, MediaItemKind::Image);
    assert!(!work_media_ref.expected_hash.is_empty());

    session
        .dispatch(ViewIntent::UpdateSearchText {
            text: "earlier_import.png".into(),
        })
        .await
        .unwrap();
    let search_file = wait_until(&mut updates, |v| {
        v.search.is_active
            && v.phase == ViewPhase::Ready
            && v.rows
                .iter()
                .any(|r| r.item_id.as_deref() == Some(f_earlier_import.as_str()))
    })
    .await;
    let file_hit = search_file
        .rows
        .iter()
        .find(|r| r.item_id.as_deref() == Some(f_earlier_import.as_str()))
        .unwrap();
    let file_media_ref = file_hit
        .media_ref
        .as_ref()
        .expect("File search hit MUST populate media_ref");
    assert_eq!(file_media_ref.file_id, f_earlier_import);
    assert_eq!(file_media_ref.expected_hash, hash_late_id);

    session.close().await.unwrap();
}

// ============================================================================
// 16. Continuous Rust Media Sequences: 2-Image+1-Video Work, Cross-Page, Search, Alias, Similar
// ============================================================================

#[tokio::test]
async fn live_continuous_media_sequence_across_work_members_pages_search_alias_and_similar() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = open_local_library(&dir, "live-sequences").await;

    // Work 1: 2 images + 1 video (3 visible content members!)
    let (w1, _, w1_files) = seed_work_with_artifacts(
        &library,
        "Alpha Mixed Work",
        Some(100),
        vec![
            SeededArtifactSpec {
                title: "Page 1 Image",
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 1,
                latest_import_ms: Some(DAY_TODAY_MS),
                first_import_ms: Some(DAY_TODAY_MS),
                representations: vec![("alpha-1.jpg", "orig", true, 1000)],
            },
            SeededArtifactSpec {
                title: "Page 2 Image",
                media_kind: "image",
                media_mime: "image/png",
                page_ordinal: 2,
                latest_import_ms: Some(DAY_TODAY_MS + 100),
                first_import_ms: Some(DAY_TODAY_MS + 100),
                representations: vec![("alpha-2.png", "orig", true, 2000)],
            },
            SeededArtifactSpec {
                title: "Page 3 Video",
                media_kind: "video",
                media_mime: "video/mp4",
                page_ordinal: 3,
                latest_import_ms: Some(DAY_TODAY_MS + 200),
                first_import_ms: Some(DAY_TODAY_MS + 200),
                representations: vec![("alpha-3.mp4", "orig", true, 9000)],
            },
        ],
    )
    .await;
    // Work 2: 1 image
    let (w2, _, w2_files) = seed_work_with_artifacts(
        &library,
        "Beta Single Work",
        Some(80),
        vec![SeededArtifactSpec {
            title: "Beta Image",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS - 1_000),
            first_import_ms: Some(DAY_TODAY_MS - 1_000),
            representations: vec![("beta-1.jpg", "orig", true, 1500)],
        }],
    )
    .await;
    // Work 3: 2 images (will sit on page 2 when page_limit = 2!)
    let (w3, _, w3_files) = seed_work_with_artifacts(
        &library,
        "Gamma Page2 Work",
        Some(60),
        vec![
            SeededArtifactSpec {
                title: "Gamma Image 1",
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 1,
                latest_import_ms: Some(DAY_YESTERDAY_MS),
                first_import_ms: Some(DAY_YESTERDAY_MS),
                representations: vec![("gamma-1.jpg", "orig", true, 1200)],
            },
            SeededArtifactSpec {
                title: "Gamma Image 2",
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 2,
                latest_import_ms: Some(DAY_YESTERDAY_MS + 100),
                first_import_ms: Some(DAY_YESTERDAY_MS + 100),
                representations: vec![("gamma-2.jpg", "orig", true, 1300)],
            },
        ],
    )
    .await;

    // Deterministic title-ASC Works view: [Alpha, Beta] on page 1, [Gamma] on page 2!
    let mut rated_spec = preset_spec("rated");
    rated_spec.query.orders = vec![ScopedOrder::field(
        std::iter::empty::<&str>(),
        "work.title",
        OrderDirection::Asc,
    )];

    // 1. Work View with page_limit = 2: step forward across members, across Work boundary,
    // AND across page boundary (Next) then back (Prev)!
    let anchor = resolve_media_sequence_for_source(
        &library,
        "seq-view",
        1,
        MediaSequenceSource::View {
            view_id: "rated".into(),
            spec: Box::new(rated_spec.clone()),
            scope: ItemQueryScope::All,
            read_version: None,
            batch_member_ids: Vec::new(),
        },
        Some(&w1),
        None,
        None,
        2,
    )
    .await
    .expect("resolve page-1 sequence");
    assert_eq!((anchor.group_index, anchor.member_index), (0, 0));
    assert!(anchor.window.has_next_page);
    assert!(!anchor.window.has_prev_page);

    let mut stage = rust_state::Store::new(MediaStageSession::new("pane-seq"));
    let _ = stage.send(MediaStageIntent::OpenPagedSequence {
        window: Box::new(anchor.window),
        group_index: anchor.group_index,
        member_index: anchor.member_index,
    });
    assert_eq!(stage.state().current_target().unwrap().file_id, w1_files[0]);

    // Step within Work 1: img1 -> img2 -> vid1 (media_kind == Video)!
    let _ = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(stage.state().current_target().unwrap().file_id, w1_files[1]);
    let _ = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(stage.state().current_target().unwrap().file_id, w1_files[2]);
    assert_eq!(
        stage.state().current_target().unwrap().media_kind,
        MediaItemKind::Video
    );

    // Step across Work boundary into Work 2's first member:
    let _ = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(stage.state().current_target().unwrap().file_id, w2_files[0]);
    assert_eq!(
        stage.state().current_target().unwrap().work_id.as_deref(),
        Some(w2.as_str())
    );

    // Step past page-1 boundary -> SequenceBoundaryRequested(Next) -> fulfill -> lands on Work 3 member 0!
    let at_edge = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: stage.state().view().open_id,
    });
    let req_fact = at_edge
        .step
        .facts
        .iter()
        .find(|f| matches!(f, MediaStageFact::SequenceBoundaryRequested { .. }))
        .expect("must request next page at window boundary");
    let boundary_intent =
        fulfill_media_stage_boundary_request(&library, "seq-view", 1, req_fact, 2)
            .await
            .expect("must return ApplySequenceBoundary");
    let _ = stage.send(boundary_intent);
    assert_eq!(stage.state().current_target().unwrap().file_id, w3_files[0]);
    assert_eq!(
        stage.state().current_target().unwrap().work_id.as_deref(),
        Some(w3.as_str())
    );
    let _ = stage.send(MediaStageIntent::NavigateNextItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(stage.state().current_target().unwrap().file_id, w3_files[1]);

    // Step backward across Work boundaries: Gamma[1] -> Gamma[0] -> Beta[0] -> Alpha[2] (LAST member of Work 1)!
    let _ = stage.send(MediaStageIntent::NavigatePrevItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(stage.state().current_target().unwrap().file_id, w3_files[0]);
    let _ = stage.send(MediaStageIntent::NavigatePrevItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(stage.state().current_target().unwrap().file_id, w2_files[0]);
    let _ = stage.send(MediaStageIntent::NavigatePrevItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(
        stage.state().current_target().unwrap().file_id,
        w1_files[2],
        "Left across Work boundary MUST land on previous Work's LAST member (video)"
    );

    // Up/Down jumps directly between adjacent Works' first members!
    let _ = stage.send(MediaStageIntent::NavigateNextWork {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(stage.state().current_target().unwrap().file_id, w2_files[0]);
    let _ = stage.send(MediaStageIntent::NavigatePrevWork {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(stage.state().current_target().unwrap().file_id, w1_files[0]);

    // 2. Backward cross-page fetch: open anchored on page 2 (Work 3), press Up/Left -> fetches Prev page!
    let page2_anchor = resolve_media_sequence_for_source(
        &library,
        "seq-prev",
        2,
        MediaSequenceSource::View {
            view_id: "rated".into(),
            spec: Box::new(rated_spec),
            scope: ItemQueryScope::All,
            read_version: None,
            batch_member_ids: Vec::new(),
        },
        Some(&w3),
        None,
        None,
        2,
    )
    .await
    .expect("resolve page-2 sequence");
    assert!(page2_anchor.window.has_prev_page);
    let mut stage_prev = rust_state::Store::new(MediaStageSession::new("pane-seq-prev"));
    let _ = stage_prev.send(MediaStageIntent::OpenPagedSequence {
        window: Box::new(page2_anchor.window),
        group_index: page2_anchor.group_index,
        member_index: page2_anchor.member_index,
    });
    let prev_edge = stage_prev.send(MediaStageIntent::NavigatePrevItem {
        expected_open_id: stage_prev.state().view().open_id,
    });
    let prev_fact = prev_edge
        .step
        .facts
        .iter()
        .find(|f| matches!(f, MediaStageFact::SequenceBoundaryRequested { .. }))
        .expect("must request prev page at window start");
    let prev_intent = fulfill_media_stage_boundary_request(&library, "seq-prev", 2, prev_fact, 2)
        .await
        .unwrap();
    let _ = stage_prev.send(prev_intent);
    assert_eq!(
        stage_prev.state().current_target().unwrap().file_id,
        w2_files[0],
        "Prev boundary fetch must land on previous Work's last member"
    );

    // 3. Search source anchored on Alpha Mixed Work includes ALL 3 content members!
    warm_search_until_ready(&owner, library.space(), None)
        .await
        .unwrap();
    let search_seq = resolve_media_sequence_for_source(
        &library,
        "seq-search",
        3,
        MediaSequenceSource::Search {
            query_text: "Alpha Mixed Work".into(),
            scope: ItemQueryScope::All,
        },
        Some(&w1),
        None,
        None,
        16,
    )
    .await
    .expect("resolve search media sequence");
    match &search_seq.window.sequence {
        MediaSequence::Works { groups } => {
            let g = groups.iter().find(|g| g.work_id == w1).unwrap();
            assert_eq!(g.members.len(), 3);
            assert_eq!(g.members[2].media_kind, MediaItemKind::Video);
        }
        other => panic!("expected Works sequence for search hits, got {other:?}"),
    }

    // 4. SimilarCluster source resolves all cluster members in canonical clarity order!
    let sf_hi = seed_sim_file(&library, "cluster-hi.mp4", 900 * MIB, 98).await;
    let sf_lo = seed_sim_file(&library, "cluster-lo.mp4", 600 * MIB, 75).await;
    let c_res = library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "cl".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                    title: "seq-sim-cluster".into(),
                    properties: [
                        (SIM_TIER.into(), SIM_TIER_EXACT.into()),
                        (SIM_SAVINGS_BAND.into(), SIM_SAVINGS_500MB_2GB.into()),
                        (SIM_MEMBER_COUNT.into(), 2i64.into()),
                        (
                            SIM_RECLAIMABLE_BYTES.into(),
                            i64::try_from(600 * MIB).unwrap().into(),
                        ),
                        (SIM_CLUSTER_KEY.into(), "seq-sim-cluster".into()),
                        (SIM_CLUSTER_NUM.into(), 1i64.into()),
                        (SIM_ALGO_VERSION.into(), 3i64.into()),
                        (SIM_MEDIA_KIND.into(), "video".into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "m0".into(),
                    parent: ItemRef::Temp("cl".into()),
                    child: ItemRef::Id(sf_hi.clone()),
                    relation: SIMILARITY_MEMBER_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SIM_RANK.into(), 1i64.into()),
                        (SIM_SORT_ORDINAL.into(), 1i64.into()),
                        (SIM_CLARITY_SCORE.into(), 98i64.into()),
                        (SIM_CLARITY_GRADE.into(), "high".into()),
                        (SIM_EFFECTIVE_RESOLUTION.into(), (1920 * 1080).into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "m1".into(),
                    parent: ItemRef::Temp("cl".into()),
                    child: ItemRef::Id(sf_lo.clone()),
                    relation: SIMILARITY_MEMBER_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SIM_RANK.into(), 2i64.into()),
                        (SIM_SORT_ORDINAL.into(), 2i64.into()),
                        (SIM_CLARITY_SCORE.into(), 75i64.into()),
                        (SIM_CLARITY_GRADE.into(), "medium".into()),
                        (SIM_EFFECTIVE_RESOLUTION.into(), (1280 * 720).into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let cluster_id = c_res.created_items["cl"].clone();
    let sim_seq = resolve_media_sequence_for_source(
        &library,
        "seq-sim",
        4,
        MediaSequenceSource::SimilarCluster {
            cluster_id,
            scope: ItemQueryScope::All,
            read_version: None,
        },
        None,
        None,
        Some(&sf_hi),
        16,
    )
    .await
    .expect("resolve similar cluster sequence");
    match &sim_seq.window.sequence {
        MediaSequence::SimilarClusters { clusters } => {
            assert_eq!(clusters.len(), 1);
            assert_eq!(clusters[0].members.len(), 2);
            assert_eq!(clusters[0].members[0].target.file_id, sf_hi);
            assert_eq!(clusters[0].members[1].target.file_id, sf_lo);
        }
        other => panic!("expected SimilarClusters sequence, got {other:?}"),
    }

    // 5. Directory/Alias source: open directory mount with two files via `MediaSequenceSource::View`
    // using a built-in directory alias!
    let (mount_def, mount_query) = similar_media_program().unwrap();
    let dir_spec = ViewSpec::for_mount(
        "Exact Similar Dir",
        mount_def,
        mount_query,
        vec![SIM_TIER_EXACT.into(), SIM_SAVINGS_500MB_2GB.into()],
        false,
    );
    let dir_created = library
        .view_store()
        .create(new_id(), None, dir_spec.clone(), true)
        .await
        .unwrap();
    let dir_view_id = dir_created.created_items[CREATED_VIEW].clone();
    let dir_seq = resolve_media_sequence_for_source(
        &library,
        "seq-dir",
        5,
        MediaSequenceSource::View {
            view_id: dir_view_id,
            spec: Box::new(dir_spec),
            scope: ItemQueryScope::All,
            read_version: None,
            batch_member_ids: Vec::new(),
        },
        None,
        None,
        Some(&sf_hi),
        16,
    )
    .await
    .expect("resolve directory media sequence");
    match &dir_seq.window.sequence {
        MediaSequence::Flat { items } => {
            assert_eq!(items.len(), 2);
        }
        other => panic!("expected Flat sequence for directory mount, got {other:?}"),
    }
}

// ============================================================================
// 17. End-to-End `view.rerandomize` Persistence (G02/E05) & Dual-View Rating Refilter (A06/F02)
// ============================================================================

#[tokio::test]
async fn live_view_rerandomize_persists_seed_refreshes_sibling_and_rejects_old_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-rerand-e2e").await;

    // Seed 6 similar clusters so page_size=2 yields multiple cursors and distinct random orders!
    let mut first_file = String::new();
    for i in 1..=6u32 {
        let f1 = seed_sim_file(&library, &format!("rr-{i}-a.mp4"), 900 * MIB, 95).await;
        let f2 = seed_sim_file(&library, &format!("rr-{i}-b.mp4"), 700 * MIB, 80).await;
        if i == 1 {
            first_file = f1.clone();
        }
        let mut muts = vec![ItemMutation::Create {
            temp_id: "c".into(),
            kind: ItemContentKind::Metadata,
            types: vec![SIMILARITY_CLUSTER_TYPE.into()],
            title: format!("rr-cluster-{i}"),
            properties: [
                (SIM_TIER.into(), SIM_TIER_EXACT.into()),
                (SIM_SAVINGS_BAND.into(), SIM_SAVINGS_500MB_2GB.into()),
                (SIM_MEMBER_COUNT.into(), 2i64.into()),
                (
                    SIM_RECLAIMABLE_BYTES.into(),
                    i64::try_from(700 * MIB).unwrap().into(),
                ),
                (SIM_CLUSTER_KEY.into(), format!("rr-cluster-{i}").into()),
                (SIM_CLUSTER_NUM.into(), i64::from(i).into()),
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
    }

    let mut sim_spec = preset_spec("similar");
    for rule in &mut sim_spec.query.orders {
        if let OrderKind::Random { seed } = &mut rule.kind {
            *seed = "seed-initial-001".into();
        }
    }
    let created = library
        .view_store()
        .create(new_id(), None, sim_spec.clone(), true)
        .await
        .unwrap();
    let view_id = created.created_items[CREATED_VIEW].clone();

    // Capture an old cursor under the initial seed (`seed-initial-001`).
    let old_page = query_view_page_prefer_store(
        &library,
        &sim_spec,
        ViewQueryRequest {
            limit: 4,
            ..Default::default()
        },
        &[],
    )
    .await
    .unwrap();
    let old_cursor = old_page.next_cursor.clone().expect("must have next cursor");

    // Open TWO sibling LiveViewSessions on the same persisted view + an active MediaStageSession!
    let sess_a =
        LiveViewSession::start("sim-a", view_id.clone(), sim_spec.clone(), library.clone())
            .unwrap();
    let sess_b =
        LiveViewSession::start("sim-b", view_id.clone(), sim_spec.clone(), library.clone())
            .unwrap();
    let mut ua = sess_a.updates();
    let mut ub = sess_b.updates();
    for s in [&sess_a, &sess_b] {
        s.dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    }
    let init_a = wait_until(&mut ua, |v| v.phase == ViewPhase::Ready).await;
    let init_b = wait_until(&mut ub, |v| v.phase == ViewPhase::Ready).await;
    assert_eq!(init_a.rows.len(), 12);
    assert_eq!(init_b.rows.len(), 12);

    // MediaStageSession actively playing `first_file`!
    let mut stage = rust_state::Store::new(MediaStageSession::new("pane-rr"));
    let _ = stage.send(MediaStageIntent::OpenTarget {
        target: MediaOpenTarget {
            session_id: "sim-a".into(),
            query_generation: init_a.generation,
            row_id: init_a.rows[0].row_id.clone(),
            title: "Active Playing Video".into(),
            work_id: None,
            artifact_id: None,
            binding_id: None,
            file_id: first_file.clone(),
            expected_hash: "h".into(),
            expected_size: 100,
            alias_occurrence: None,
            media_kind: MediaItemKind::Video,
        },
    });
    let _ = stage.send(MediaStageIntent::Play);
    let playing_gen = stage.state().media_generation();

    // Trigger end-to-end `view.rerandomize` on Session A!
    let prev_gen_a = init_a.generation;
    sess_a
        .dispatch(ViewIntent::RunAction {
            action_key: "view.rerandomize".into(),
            row_id: None,
            command_id: "cmd-rerand-e2e".into(),
            payload: json!({ "new_seed": "seed-updated-999" }),
        })
        .await
        .unwrap();
    let after_a = wait_until(&mut ua, |v| {
        v.generation > prev_gen_a && v.pending_actions.is_empty() && v.phase == ViewPhase::Ready
    })
    .await;
    assert_eq!(after_a.rows.len(), 12);

    // Persisted `trove:view` MUST now store `seed-updated-999`!
    let reloaded = library.view_store().get(view_id.clone()).await.unwrap();
    let persisted_seed = reloaded
        .spec
        .query
        .orders
        .iter()
        .find_map(|o| match &o.kind {
            OrderKind::Random { seed } => Some(seed.as_str()),
            _ => None,
        })
        .unwrap();
    assert_eq!(persisted_seed, "seed-updated-999");

    // Old cursor from `seed-initial-001` MUST be rejected under the new persisted spec!
    let stale_cursor_err = query_view_page_prefer_store(
        &library,
        &reloaded.spec,
        ViewQueryRequest {
            cursor: Some(old_cursor),
            limit: 4,
            ..Default::default()
        },
        &[],
    )
    .await
    .expect_err("old cursor from previous random seed must be rejected");
    assert_eq!(stale_cursor_err.code, weft_core::ErrorCode::InvalidArgument);
    assert!(
        stale_cursor_err
            .message
            .as_deref()
            .is_some_and(|m| m.contains("random seed change")),
        "expected random seed change cursor rejection, got: {:?}",
        stale_cursor_err.message
    );

    // Propagate to sibling Session B -> Session B refreshes to exact same order as Session A!
    let prev_gen_b = init_b.generation;
    propagate_rerandomize_to_sibling_views(
        &[&sess_a, &sess_b],
        "sim-a",
        &view_id,
        &reloaded.spec,
        vec!["similarity".into(), "savingsBand".into()],
    )
    .await
    .unwrap();
    let after_b = wait_until(&mut ub, |v| {
        v.generation > prev_gen_b && v.phase == ViewPhase::Ready
    })
    .await;
    let ids_a: Vec<&str> = after_a.rows.iter().map(|r| r.row_id.as_str()).collect();
    let ids_b: Vec<&str> = after_b.rows.iter().map(|r| r.row_id.as_str()).collect();
    assert_eq!(
        ids_a, ids_b,
        "sibling view session must converge to identical re-randomized order"
    );

    // Active playback in MediaStageSession remained completely undisturbed!
    assert_eq!(stage.state().media_generation(), playing_gen);
    assert_eq!(stage.state().current_target().unwrap().file_id, first_file);
    assert_eq!(stage.state().view().playback_state, PlaybackState::Playing);

    sess_a.close().await.unwrap();
    sess_b.close().await.unwrap();
}

#[tokio::test]
async fn live_authoritative_rating_refilter_resort_unrated_and_rated_open_simultaneously() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-rating-dual").await;

    let (w1, _, _) = seed_work_with_artifacts(
        &library,
        "Work Unrated One",
        None,
        vec![SeededArtifactSpec {
            title: "u1",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS + 2_000),
            first_import_ms: Some(DAY_TODAY_MS + 2_000),
            representations: vec![("u1.jpg", "orig", true, 512)],
        }],
    )
    .await;
    let (w2, _, _) = seed_work_with_artifacts(
        &library,
        "Work Unrated Two",
        None,
        vec![SeededArtifactSpec {
            title: "u2",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS + 1_000),
            first_import_ms: Some(DAY_TODAY_MS + 1_000),
            representations: vec![("u2.jpg", "orig", true, 512)],
        }],
    )
    .await;
    let (w3, _, _) = seed_work_with_artifacts(
        &library,
        "Work Already Rated",
        Some(60),
        vec![SeededArtifactSpec {
            title: "r3",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_YESTERDAY_MS),
            first_import_ms: Some(DAY_YESTERDAY_MS),
            representations: vec![("r3.jpg", "orig", true, 512)],
        }],
    )
    .await;

    // Build BOTH `unrated` (`work.rating100 Missing`) AND `rated` (`work.rating100 Present`,
    // sorted by `work.rating100 Desc`) open simultaneously!
    let mut unrated_spec = preset_spec("rated");
    unrated_spec.name = "Unrated".into();
    unrated_spec.query.predicate = Some(AppPredicate::missing("work.rating100"));
    unrated_spec.query.orders = vec![ScopedOrder::field(
        std::iter::empty::<&str>(),
        "work.latestImport",
        OrderDirection::Desc,
    )];

    let mut rated_spec = preset_spec("rated");
    rated_spec.query.predicate = Some(AppPredicate::present("work.rating100"));
    rated_spec.query.orders = vec![ScopedOrder::field(
        std::iter::empty::<&str>(),
        "work.rating100",
        OrderDirection::Desc,
    )];

    let unrated_sess =
        LiveViewSession::start("s-unrated", "unrated", unrated_spec, library.clone()).unwrap();
    let rated_sess =
        LiveViewSession::start("s-rated", "rated", rated_spec, library.clone()).unwrap();
    let actions = LiveActionCenter::start(library.clone()).unwrap();

    let mut u_unrated = unrated_sess.updates();
    let mut u_rated = rated_sess.updates();
    let mut u_actions = actions.updates();

    unrated_sess
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    rated_sess
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    let init_unrated = wait_until(&mut u_unrated, |v| v.phase == ViewPhase::Ready).await;
    let init_rated = wait_until(&mut u_rated, |v| v.phase == ViewPhase::Ready).await;
    assert_eq!(init_unrated.rows.len(), 2);
    assert_eq!(init_rated.rows.len(), 1);
    assert_eq!(init_rated.rows[0].work_id.as_deref(), Some(w3.as_str()));

    // Anchor unrated view on W1 so we verify neighbor anchor preservation when W1 leaves unrated!
    unrated_sess
        .dispatch(ViewIntent::Select {
            row_id: Some(w1.clone()),
        })
        .await
        .unwrap();
    let _ = wait_until(&mut u_unrated, |v| {
        v.selection.as_deref() == Some(w1.as_str())
    })
    .await;

    // Rate W1 to 5 stars (100) via LiveActionCenter!
    actions
        .dispatch(ActionIntent::RateWork {
            command_id: "cmd-rate-dual-1".into(),
            work_id: w1.clone(),
            binding_id: None,
            input: WorkRatingInput::Stars { stars: 5 },
            previous_rating100: None,
            expected_version: None,
            active_filter_may_exclude: true,
        })
        .await
        .unwrap();
    let act_done = wait_until(&mut u_actions, |v| {
        v.commands
            .get("cmd-rate-dual-1")
            .is_some_and(|c| matches!(c.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let undo_token = act_done
        .latest_undo
        .clone()
        .expect("rating must produce undo token");

    // Propagate rating commit to BOTH open views:
    propagate_work_rating_to_views(&[&unrated_sess, &rated_sess], &w1, Some(100))
        .await
        .unwrap();

    // 1. W1 MUST be removed from `unrated`, preserving anchor on surviving neighbor W2!
    let unrated_after = wait_until(&mut u_unrated, |v| {
        v.phase == ViewPhase::Ready && v.rows.len() == 1
    })
    .await;
    assert_eq!(unrated_after.rows[0].work_id.as_deref(), Some(w2.as_str()));
    assert_eq!(
        unrated_after.anchor.as_ref().map(|a| a.row_id.as_str()),
        Some(w2.as_str()),
        "anchor must preserve surviving neighbor W2 when W1 leaves `unrated`"
    );

    // 2. W1 MUST be inserted and resorted to position 0 (100 > 60) in `rated`!
    let rated_after = wait_until(&mut u_rated, |v| {
        v.phase == ViewPhase::Ready && v.rows.len() == 2
    })
    .await;
    assert_eq!(rated_after.rows[0].work_id.as_deref(), Some(w1.as_str()));
    assert_eq!(rated_after.rows[1].work_id.as_deref(), Some(w3.as_str()));

    // 3. Undo rating -> W1 returns to `unrated` and leaves `rated` cleanly!
    actions
        .dispatch(ActionIntent::DispatchUndo {
            new_command_id: "cmd-undo-dual-1".into(),
            undo_token,
        })
        .await
        .unwrap();
    let _ = wait_until(&mut u_actions, |v| {
        v.commands
            .get("cmd-undo-dual-1")
            .is_some_and(|c| matches!(c.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    propagate_work_rating_to_views(&[&unrated_sess, &rated_sess], &w1, None)
        .await
        .unwrap();

    let unrated_undone = wait_until(&mut u_unrated, |v| {
        v.phase == ViewPhase::Ready && v.rows.len() == 2
    })
    .await;
    assert!(
        unrated_undone
            .rows
            .iter()
            .any(|r| r.work_id.as_deref() == Some(w1.as_str()))
    );
    let rated_undone = wait_until(&mut u_rated, |v| {
        v.phase == ViewPhase::Ready && v.rows.len() == 1
    })
    .await;
    assert_eq!(rated_undone.rows[0].work_id.as_deref(), Some(w3.as_str()));

    unrated_sess.close().await.unwrap();
    rated_sess.close().await.unwrap();
    actions.close().await.unwrap();
}

// ============================================================================
// 18. Offline Sync Status (E01), Reconcile Unknown Classification, & Save-As Retry Idempotency
// ============================================================================

#[tokio::test]
async fn live_offline_sync_watermark_reconcile_unknown_and_save_as_retry_idempotency() {
    let dir = tempfile::tempdir().unwrap();
    let (owner_local, local_lib) = open_local_library(&dir, "live-sync-local").await;
    let (_owner_unsynced, unsynced_remote_lib) = open_local_library(&dir, "live-sync-remote").await;
    let same_name_dir = tempfile::tempdir().unwrap();
    let (_owner_diff_epoch, diff_epoch_remote_lib) =
        open_local_library(&same_name_dir, "live-sync-local").await;

    let (w1, _, _) = seed_work_with_artifacts(
        &local_lib,
        "Offline Rated Work",
        None,
        vec![SeededArtifactSpec {
            title: "o1",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![("o1.jpg", "orig", true, 512)],
        }],
    )
    .await;

    // 1. Offline Sync Status (E01): rating receipt feeds LiveConnectionSession, stays PendingSync
    // against an unsynced remote library, and settles truthfully once watermark dominates!
    let actions = LiveActionCenter::start(local_lib.clone()).unwrap();
    let conn = LiveConnectionSession::start(
        "node-local",
        "live-sync-local",
        Capabilities {
            local_library: true,
            search_ready: true,
            ..Capabilities::none()
        },
        local_lib.clone(),
    )
    .unwrap();
    let mut act_u = actions.updates();
    let mut conn_u = conn.updates();

    actions
        .dispatch(ActionIntent::RateWork {
            command_id: "cmd-offline-rate".into(),
            work_id: w1.clone(),
            binding_id: None,
            input: WorkRatingInput::Stars { stars: 4 },
            previous_rating100: None,
            expected_version: None,
            active_filter_may_exclude: false,
        })
        .await
        .unwrap();
    let act_snap = wait_until(&mut act_u, |v| {
        v.commands
            .get("cmd-offline-rate")
            .is_some_and(|c| matches!(c.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let receipt = match &act_snap.commands["cmd-offline-rate"].status {
        CommandStatus::Succeeded { receipt } => receipt.as_ref().clone(),
        _ => unreachable!(),
    };
    assert!(conn.record_action_receipt(&receipt, true).await.unwrap());
    let recorded = wait_until(&mut conn_u, |v| {
        v.sync_commits.contains_key("cmd-offline-rate")
    })
    .await;
    assert!(matches!(
        recorded.sync_commits["cmd-offline-rate"].state,
        SyncCommitState::PendingSync { .. }
    ));

    // Against an unsynced remote peer (different workspace) -> `settled == false` & empty confirm!
    let check_unsynced = conn
        .check_commit_settled("cmd-offline-rate", Some(&unsynced_remote_lib))
        .await
        .unwrap();
    assert!(!check_unsynced.settled);
    assert!(
        conn.poll_remote_watermarks("node-nas-remote", &unsynced_remote_lib)
            .await
            .unwrap()
            .is_empty()
    );

    // Same workspace name in an unrelated DB (distinct peer/epoch without local peer's version) -> MUST NOT confirm!
    assert!(
        conn.poll_remote_watermarks("node-nas-remote", &diff_epoch_remote_lib)
            .await
            .unwrap()
            .is_empty()
    );

    // Negative: local library MUST NEVER self-confirm remote sync (even if caller passes another node_id)!
    let self_err = conn
        .poll_remote_watermarks("node-nas-remote", &local_lib)
        .await
        .expect_err("local library must NEVER self-confirm remote sync");
    assert_eq!(self_err.code, UiErrorCode::FailedPrecondition);
    let same_node_err = conn
        .poll_remote_watermarks("node-local", &unsynced_remote_lib)
        .await
        .expect_err("same node_id must NEVER self-confirm remote sync");
    assert_eq!(same_node_err.code, UiErrorCode::FailedPrecondition);

    let local_wm = query_library_sync_watermark("node-local", &local_lib)
        .await
        .unwrap();
    let self_wm_err = conn
        .confirm_from_remote_watermark(&local_wm)
        .await
        .expect_err("same node_id SyncWatermarkSnapshot must be rejected");
    assert_eq!(self_wm_err.code, UiErrorCode::FailedPrecondition);

    // Empty remote epoch or mismatched workspace_id -> MUST NOT confirm!
    let empty_epoch_wm = SyncWatermarkSnapshot {
        node_id: "node-nas-remote".into(),
        workspace_id: local_wm.workspace_id.clone(),
        epoch: String::new(),
        change_head: local_wm.change_head,
        applied_version: local_wm.applied_version.clone(),
    };
    assert!(
        conn.confirm_from_remote_watermark(&empty_epoch_wm)
            .await
            .unwrap()
            .is_empty()
    );
    let wrong_ws_wm = SyncWatermarkSnapshot {
        node_id: "node-nas-remote".into(),
        workspace_id: "other-workspace".into(),
        epoch: "remote-node-epoch-v1".into(),
        change_head: local_wm.change_head,
        applied_version: local_wm.applied_version.clone(),
    };
    assert!(
        conn.confirm_from_remote_watermark(&wrong_ws_wm)
            .await
            .unwrap()
            .is_empty()
    );

    // Genuine distinct remote peer watermark (with distinct node-local projection epoch!) while
    // `ConnectionSession` is `Unauthorized` -> reducer rejects it even when the commit IS tracked,
    // so `confirm_from_remote_watermark` MUST truthfully return empty!
    let remote_wm = SyncWatermarkSnapshot {
        node_id: "node-nas-remote".into(),
        workspace_id: local_wm.workspace_id.clone(),
        epoch: "remote-node-distinct-epoch".into(),
        change_head: local_wm.change_head,
        applied_version: local_wm.applied_version.clone(),
    };
    let unauth_conn = LiveConnectionSession::start(
        "node-local",
        "live-sync-local",
        Capabilities {
            local_library: true,
            search_ready: true,
            ..Capabilities::none()
        },
        local_lib.clone(),
    )
    .unwrap();
    let mut unauth_u = unauth_conn.updates();
    unauth_conn
        .dispatch(ConnectionIntent::RevokeAuthorization {
            reason: "token expired".into(),
        })
        .await
        .unwrap();
    let _ = wait_until(&mut unauth_u, |v| v.phase == ConnectionPhase::Unauthorized).await;
    assert!(
        unauth_conn
            .record_action_receipt(&receipt, true)
            .await
            .unwrap()
    );
    let _ = wait_until(&mut unauth_u, |v| {
        v.sync_commits.contains_key("cmd-offline-rate")
    })
    .await;
    assert!(
        unauth_conn
            .confirm_from_remote_watermark(&remote_wm)
            .await
            .unwrap()
            .is_empty(),
        "poll/confirm MUST ONLY return commits actually transitioned by ConnectionSession reducer"
    );
    assert!(matches!(
        unauth_conn.snapshot().unwrap().view.sync_commits["cmd-offline-rate"].state,
        SyncCommitState::PendingSync { .. }
    ));
    unauth_conn.close().await.unwrap();

    // Authorized session polling a genuinely separate synced SQLite peer DB
    // (`node-nas-remote`, distinct `Owner` & `Library`, same `(workspace_id, epoch)`, synced version)!
    conn.dispatch(ConnectionIntent::Connect).await.unwrap();
    let _ = wait_until(&mut conn_u, |v| v.phase == ConnectionPhase::Connected).await;
    let check_settled = check_commit_settled(
        &local_lib,
        "cmd-offline-rate",
        receipt.confirmed_version.as_ref(),
    )
    .await
    .unwrap();
    assert!(check_settled.settled);

    // Distinct-epoch remote peer confirmation (matching real paired Weft nodes where
    // `weft_item_space.epoch` is node-local while `applied_version` is shared globally)!
    let distinct_epoch_confirmed = conn
        .confirm_from_remote_watermark(&remote_wm)
        .await
        .unwrap();
    assert_eq!(
        distinct_epoch_confirmed,
        vec!["cmd-offline-rate".to_owned()],
        "distinct node-local remote epoch with matching workspace and dominating applied_version MUST confirm"
    );
    let synced_snap = wait_until(&mut conn_u, |v| {
        matches!(
            v.sync_commits["cmd-offline-rate"].state,
            SyncCommitState::RemoteConfirmed { .. }
        )
    })
    .await;
    assert!(
        synced_snap
            .remote_confirmed_watermark
            .as_deref()
            .is_some_and(|w| w.starts_with("node-nas-remote:remote-node-distinct-epoch:"))
    );

    // Also verify `poll_remote_watermarks` against a separate synced SQLite peer DB (`node-nas-replica`)!
    let replica_dir = tempfile::tempdir().unwrap();
    let src_db = dir.path().join("live-sync-local.db");
    let dst_db = replica_dir.path().join("remote-synced.db");
    let _ = &owner_local;
    std::fs::copy(&src_db, &dst_db).unwrap();
    for suffix in ["-wal", "-shm"] {
        let src_side = dir.path().join(format!("live-sync-local.db{suffix}"));
        if src_side.exists() {
            let _ = std::fs::copy(
                &src_side,
                replica_dir.path().join(format!("remote-synced.db{suffix}")),
            );
        }
    }
    let remote_url = format!("sqlite:{}", dst_db.display());
    let _remote_owner = Owner::open(&remote_url).await.unwrap();
    let synced_remote_lib = Arc::new(Library::local(_remote_owner.clone(), "live-sync-local"));
    // Already confirmed commit is not double-confirmed; record a second local write and poll replica!
    conn.record_view_save("cmd-offline-view-2", local_wm.applied_version.clone(), true)
        .await
        .unwrap();
    let _ = wait_until(&mut conn_u, |v| {
        v.sync_commits.contains_key("cmd-offline-view-2")
    })
    .await;
    let confirmed = conn
        .poll_remote_watermarks("node-nas-replica", &synced_remote_lib)
        .await
        .unwrap();
    assert_eq!(confirmed, vec!["cmd-offline-view-2".to_owned()]);
    let synced_snap_2 = wait_until(&mut conn_u, |v| {
        matches!(
            v.sync_commits["cmd-offline-view-2"].state,
            SyncCommitState::RemoteConfirmed { .. }
        )
    })
    .await;
    assert!(
        synced_snap_2
            .remote_confirmed_watermark
            .as_deref()
            .is_some_and(|w| w.starts_with("node-nas-replica:"))
    );

    // 2. Transient reconciliation errors classify as `ReconcileOutcome::Unknown` (NOT Failed)!
    assert!(matches!(
        classify_reconcile_connect_error(ConnectError::unavailable("transient drop")),
        ReconcileOutcome::Unknown { .. }
    ));
    assert!(matches!(
        classify_reconcile_connect_error(ConnectError::deadline_exceeded("rpc timeout")),
        ReconcileOutcome::Unknown { .. }
    ));
    assert!(matches!(
        classify_reconcile_connect_error(ConnectError::aborted("conflict")),
        ReconcileOutcome::Conflict { .. }
    ));
    assert!(matches!(
        classify_reconcile_connect_error(ConnectError::permission_denied("denied")),
        ReconcileOutcome::ConfirmedFailed { .. }
    ));

    // 3. Save-As retry idempotency: disconnect after DB write + retry with same `command_id`
    // creates strictly ONE saved view (exact same UUID, zero duplicates)!
    let base_spec = preset_spec("rated");
    let created = local_lib
        .view_store()
        .create(new_id(), None, base_spec.clone(), true)
        .await
        .unwrap();
    let source_id = created.created_items[CREATED_VIEW].clone();

    let first_reply = execute_view_editor_work(
        &local_lib,
        ViewEditorWork::SaveAsView {
            command_id: "cmd-save-as-retry-42".into(),
            source_item_id: Some(source_id.clone()),
            new_name: "Unique Retry Copy".into(),
            spec: Box::new(base_spec.clone()),
        },
    )
    .await;
    let first_id = match first_reply {
        ViewEditorReply::SavedAs { record, .. } => record.item_id,
        other => panic!("expected SavedAs, got {other:?}"),
    };

    // Simulate client disconnect before receiving receipt, then retrying with exact same command_id!
    let retry_reply = execute_view_editor_work(
        &local_lib,
        ViewEditorWork::SaveAsView {
            command_id: "cmd-save-as-retry-42".into(),
            source_item_id: Some(source_id),
            new_name: "Unique Retry Copy".into(),
            spec: Box::new(base_spec),
        },
    )
    .await;
    let retry_id = match retry_reply {
        ViewEditorReply::SavedAs { record, .. } => record.item_id,
        other => panic!("expected idempotent SavedAs on retry, got {other:?}"),
    };
    assert_eq!(
        first_id, retry_id,
        "Save-As retry must return the exact same UUID"
    );

    let all_views = local_lib
        .view_store()
        .list(String::new(), 64)
        .await
        .unwrap();
    let matching_count = all_views
        .entries
        .iter()
        .filter(|e| e.spec.name == "Unique Retry Copy")
        .count();
    assert_eq!(
        matching_count, 1,
        "Save-As retry MUST create strictly ONE saved view"
    );

    actions.close().await.unwrap();
    conn.close().await.unwrap();
}
// ============================================================================
// 19. D06 Batch View: Newly Added Member Highlight on Existing Work & Pending-Sync Context
// ============================================================================

#[tokio::test]
async fn live_batch_view_highlights_newly_added_member_on_existing_work_and_surfaces_pending_sync()
{
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-batch-d06").await;

    // Existing Work gained 1 new image (`f_new`) alongside pre-existing image (`f_old`).
    let (w1, _, files) = seed_work_with_artifacts(
        &library,
        "Existing Work With New Member",
        None,
        vec![
            SeededArtifactSpec {
                title: "Pre-existing Image",
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 1,
                latest_import_ms: Some(DAY_YESTERDAY_MS),
                first_import_ms: Some(DAY_YESTERDAY_MS),
                representations: vec![("old.jpg", "orig", true, 512)],
            },
            SeededArtifactSpec {
                title: "Newly Added Batch Image",
                media_kind: "image",
                media_mime: "image/png",
                page_ordinal: 2,
                latest_import_ms: Some(DAY_TODAY_MS),
                first_import_ms: Some(DAY_TODAY_MS),
                representations: vec![("new-batch.png", "orig", true, 1024)],
            },
        ],
    )
    .await;
    let f_new = files[1].clone();

    let (spec, ctx) = build_batch_view_context(
        "run-batch-d06",
        std::slice::from_ref(&w1),
        std::slice::from_ref(&f_new),
        &["file-still-syncing".into()],
    )
    .unwrap();
    assert!(ctx.has_pending_sync);

    let session = LiveViewSession::start_with_batch_context(
        "live-batch-d06",
        spec.clone(),
        ctx.clone(),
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
    let snap = wait_until(&mut updates, |v| v.phase == ViewPhase::Ready).await;
    assert_eq!(snap.rows.len(), 1);
    let row = &snap.rows[0];
    assert_eq!(row.highlighted_member_ids, vec![f_new.clone()]);
    assert!(row.badges.iter().any(|b| b.key == "batch.new_member"));
    let snap_ctx = snap
        .batch_context
        .as_ref()
        .expect("batch_context must be surfaced");
    assert!(snap_ctx.has_pending_sync);
    assert_eq!(
        snap_ctx.pending_sync_file_ids,
        vec!["file-still-syncing".to_owned()]
    );

    // Opening the Batch media sequence on W1 automatically focuses the newly added member `f_new`!
    let batch_seq = resolve_media_sequence_for_source(
        &library,
        "live-batch-d06",
        1,
        MediaSequenceSource::Batch {
            context: Box::new(ctx),
            spec: Box::new(spec),
            scope: ItemQueryScope::All,
            read_version: None,
        },
        Some(&w1),
        None,
        None,
        16,
    )
    .await
    .unwrap();
    assert_eq!(batch_seq.group_index, 0);
    assert_eq!(
        batch_seq.member_index, 1,
        "batch sequence anchor must highlight newly added member index 1"
    );
    assert_eq!(
        batch_seq
            .window
            .sequence
            .get(batch_seq.group_index, batch_seq.member_index)
            .unwrap()
            .file_id,
        f_new
    );

    session.close().await.unwrap();
}

// ============================================================================
// 20. Review Regression Tests: Built-In Identity, Stable Seed, Mount Strip,
//     Read-Only Reject, Page-9 Anchor Resolution, and Missing/Deleted Anchors
// ============================================================================

#[tokio::test]
async fn live_builtin_similar_identity_stable_seed_mount_strip_and_readonly_reject() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-builtin-hardening").await;

    // Seed 4 similar clusters so random ordering is observable.
    for i in 1..=4u32 {
        let f1 = seed_sim_file(&library, &format!("bh-{i}-a.mp4"), 900 * MIB, 95).await;
        let f2 = seed_sim_file(&library, &format!("bh-{i}-b.mp4"), 700 * MIB, 80).await;
        let mut muts = vec![ItemMutation::Create {
            temp_id: "c".into(),
            kind: ItemContentKind::Metadata,
            types: vec![SIMILARITY_CLUSTER_TYPE.into()],
            title: format!("bh-cluster-{i}"),
            properties: [
                (SIM_TIER.into(), SIM_TIER_EXACT.into()),
                (SIM_SAVINGS_BAND.into(), SIM_SAVINGS_500MB_2GB.into()),
                (SIM_MEMBER_COUNT.into(), 2i64.into()),
                (
                    SIM_RECLAIMABLE_BYTES.into(),
                    i64::try_from(700 * MIB).unwrap().into(),
                ),
                (SIM_CLUSTER_KEY.into(), format!("bh-cluster-{i}").into()),
                (SIM_CLUSTER_NUM.into(), i64::from(i).into()),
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
    }

    // 1. Create a user-saved Similar view literally named `"similar"` with custom seed!
    let mut user_sim = preset_spec("similar");
    user_sim.name = "similar".into();
    for o in &mut user_sim.query.orders {
        if let OrderKind::Random { seed } = &mut o.kind {
            *seed = "user-custom-seed-do-not-touch".into();
        }
    }
    let user_created = library
        .view_store()
        .create(new_id(), None, user_sim, true)
        .await
        .unwrap();
    let user_view_id = user_created.created_items[CREATED_VIEW].clone();

    // 2. Resolving built-in `"similar"` MUST NOT hijack the user's saved view AND MUST return
    //    the fixed deterministic `CANONICAL_BUILTIN_SIMILAR_SEED` across repeated reopens!
    let r1 = resolve_view_reference(&library, "similar").await.unwrap();
    let r2 = resolve_view_reference(&library, "similar").await.unwrap();
    assert_eq!(
        r1.persisted_item_id, None,
        "user-saved similar view must NOT hijack built-in alias"
    );
    assert_eq!(
        r1.spec, r2.spec,
        "unpersisted built-in similar must be deterministic across reopens"
    );
    let seed1 = r1
        .spec
        .query
        .orders
        .iter()
        .find_map(|o| match &o.kind {
            OrderKind::Random { seed } => Some(seed.as_str()),
            _ => None,
        })
        .unwrap();
    assert_eq!(seed1, CANONICAL_BUILTIN_SIMILAR_SEED);

    let p1 = query_view_page_prefer_store(&library, &r1.spec, ViewQueryRequest::default(), &[])
        .await
        .unwrap();
    let p2 = query_view_page_prefer_store(&library, &r2.spec, ViewQueryRequest::default(), &[])
        .await
        .unwrap();
    let ids1: Vec<&str> = p1.rows.iter().map(|r| r.row_id.as_str()).collect();
    let ids2: Vec<&str> = p2.rows.iter().map(|r| r.row_id.as_str()).collect();
    assert_eq!(
        ids1, ids2,
        "reopening built-in similar without re-randomize must keep exact order"
    );

    // 3. Re-randomizing built-in `"similar"` with a malicious caller-supplied `mount` (publish: true)
    //    MUST strip the mount, NEVER publish a mount, NEVER modify the user's saved view, and tag
    //    the newly created built-in record with its canonical built-in external_id!
    let mut caller_spec_with_mount = r1.spec.clone();
    let native_def = presets::native_with_providers(&[]);
    let native_query = presets::registry()
        .unwrap()
        .compile(&native_def.query)
        .unwrap();
    caller_spec_with_mount.mount = Some(trove_core::library::views::ViewMountSpec {
        definition: native_def,
        matching: native_query,
        subroot: Vec::new(),
        publish: true,
    });
    let random_idx = r1
        .spec
        .query
        .orders
        .iter()
        .position(|o| matches!(o.kind, OrderKind::Random { .. }))
        .unwrap();
    let reply = execute_view_work(
        &library,
        ViewWork::ReRandomizeView {
            session_id: "s-evil".into(),
            view_id: "similar".into(),
            generation: 1,
            command_id: new_id(),
            spec: Box::new(caller_spec_with_mount),
            order_index: random_idx,
            target_rule_key: None,
            target_scope: None,
            expected_seed: None,
            expected_version: None,
            new_seed: "builtin-persisted-seed-42".into(),
            scope: ItemQueryScope::All,
            limit: 64,
            display_fields: Vec::new(),
        },
    )
    .await;
    let builtin_item_id = match reply {
        ViewReply::ReRandomized {
            persisted_view_id,
            updated_spec,
            refresh_error,
            ..
        } => {
            assert!(refresh_error.is_none());
            assert!(
                updated_spec.mount.is_none(),
                "caller-supplied mount spec MUST NEVER be persisted or published via re-randomize"
            );
            persisted_view_id.expect("built-in similar must persist its own item_id")
        }
        other => panic!("expected ReRandomized, got {other:?}"),
    };
    assert_ne!(
        builtin_item_id, user_view_id,
        "built-in re-randomize must NOT mutate unrelated user-saved similar view"
    );

    // Verify stored built-in record has mount == None and canonical external_id tag.
    let stored_builtin = library
        .view_store()
        .get(builtin_item_id.clone())
        .await
        .unwrap();
    assert!(stored_builtin.spec.mount.is_none());
    let raw_item = library.get(builtin_item_id.clone()).await.unwrap();
    assert_eq!(
        raw_item
            .properties
            .get(catalog::EXTERNAL_ID_PROPERTY)
            .and_then(|v| v.as_str()),
        Some(builtin_view_external_id(BuiltinViewAlias::Similar).as_str())
    );

    // Verify user-saved view was completely untouched!
    let stored_user = library.view_store().get(user_view_id).await.unwrap();
    let user_seed = stored_user
        .spec
        .query
        .orders
        .iter()
        .find_map(|o| match &o.kind {
            OrderKind::Random { seed } => Some(seed.as_str()),
            _ => None,
        })
        .unwrap();
    assert_eq!(user_seed, "user-custom-seed-do-not-touch");

    // Re-resolving `"similar"` now resolves the canonical persisted built-in record with `"builtin-persisted-seed-42"`!
    let r3 = resolve_view_reference(&library, "similar").await.unwrap();
    assert_eq!(
        r3.persisted_item_id.as_deref(),
        Some(builtin_item_id.as_str())
    );

    // 4. Nonexistent UUID MUST fail with NotFound (NEVER creating a new view)!
    let missing_uuid = new_id();
    let missing_reply = execute_view_work(
        &library,
        ViewWork::ReRandomizeView {
            session_id: "s-missing".into(),
            view_id: missing_uuid,
            generation: 1,
            command_id: new_id(),
            spec: Box::new(r3.spec.clone()),
            order_index: random_idx,
            target_rule_key: None,
            target_scope: None,
            expected_seed: None,
            expected_version: None,
            new_seed: "should-not-create".into(),
            scope: ItemQueryScope::All,
            limit: 64,
            display_fields: Vec::new(),
        },
    )
    .await;
    assert!(matches!(
        missing_reply,
        ViewReply::ReRandomizeFailed { error, .. } if error.code == UiErrorCode::NotFound
    ));

    // 5. LiveViewSession in read-only mode rejects view.rerandomize without modifying persisted seed!
    let sess = LiveViewSession::start_by_ref("s-ro-live", "similar", library.clone())
        .await
        .unwrap();
    sess.set_read_only_ceiling(true).await.unwrap();
    sess.dispatch(ViewIntent::RunAction {
        action_key: "view.rerandomize".into(),
        row_id: None,
        command_id: "cmd-ro-live".into(),
        payload: json!({ "new_seed": "must-never-persist" }),
    })
    .await
    .unwrap();
    let ro_snap = sess.snapshot().unwrap().view;
    assert!(ro_snap.read_only_ceiling);
    assert!(!ro_snap.capabilities.can_rerandomize);
    assert!(ro_snap.pending_actions.is_empty());
    let still_stored = library.view_store().get(builtin_item_id).await.unwrap();
    let still_seed = still_stored
        .spec
        .query
        .orders
        .iter()
        .find_map(|o| match &o.kind {
            OrderKind::Random { seed } => Some(seed.as_str()),
            _ => None,
        })
        .unwrap();
    assert_eq!(still_seed, "builtin-persisted-seed-42");
    sess.close().await.unwrap();
}

async fn create_stash_mount(library: &Library) {
    let providers = vec![ProviderViewSpec {
        id: "stash".into(),
        label: "Stash %2F".into(),
        short_code: None,
        layout: NativeViewLayout::SourceTree,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_source_label: None,
        date_creator_split_at: None,
    }];
    let native_def = presets::native_with_providers(&providers);
    let native_query = presets::registry()
        .unwrap()
        .compile(&native_def.query)
        .unwrap();
    let native_spec = ViewSpec::for_mount("native", native_def, native_query, Vec::new(), false);
    library
        .view_store()
        .create(new_id(), None, native_spec, true)
        .await
        .unwrap();
}

#[tokio::test]
async fn live_directory_media_sequence_uses_video_suffix_only_for_generic_mime() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-dir-video").await;
    let mut expected = Vec::new();
    for (name, mime, kind) in [
        ("clip.mp4", "application/octet-stream", MediaItemKind::Video),
        (
            "movie.MKV",
            "application/octet-stream",
            MediaItemKind::Video,
        ),
        (
            "unknown.mp4.bin",
            "application/octet-stream",
            MediaItemKind::Other,
        ),
        ("photo.mp4", "image/jpeg", MediaItemKind::Image),
        ("sound.mkv", "audio/mp4", MediaItemKind::Audio),
        ("document.mp4", "text/plain", MediaItemKind::Other),
    ] {
        let (_, _, id) = seed_located_work_file(
            &library,
            name,
            "stash",
            DAY_TODAY_MS,
            None,
            (name, mime),
            Some(("data", &format!("data/{name}"))),
        )
        .await;
        expected.push((id, name, kind));
    }
    create_stash_mount(&library).await;
    let stash = resolve_view_reference(&library, "stash").await.unwrap();
    let result = resolve_media_sequence_for_source(
        &library,
        "dir-video",
        1,
        MediaSequenceSource::View {
            view_id: stash.view_id,
            spec: Box::new(stash.spec),
            scope: ItemQueryScope::All,
            read_version: None,
            batch_member_ids: Vec::new(),
        },
        None,
        None,
        Some(&expected[0].0),
        16,
    )
    .await
    .unwrap();
    let MediaSequence::Flat { items } = result.window.sequence else {
        panic!("expected a flat directory sequence");
    };
    assert_eq!(items.len(), expected.len());
    for (id, name, kind) in expected {
        let target = items.iter().find(|item| item.file_id == id).unwrap();
        assert_eq!(target.title, name);
        assert_eq!(target.media_kind, kind, "{name}");
        if kind == MediaItemKind::Video {
            assert!(target.media_kind.supports_audio());
        }
    }
}

#[tokio::test]
async fn live_media_sequence_resolves_page_9_anchor_and_rejects_missing_deleted_anchor() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = open_local_library(&dir, "live-seq-page9").await;

    // Seed 10 Works + 10 Files in a directory mount so with `page_limit = 1`, item #9 sits on
    // PAGE 9 (strictly beyond the old 8-page cap)!
    let mut work_ids = Vec::new();
    let mut file_ids = Vec::new();
    for i in 1..=10u32 {
        let title = format!("PageNine Item {i:02}");
        let fname = format!("p9-{i:02}.jpg");
        let rel_path = format!("data/{fname}");
        let (wid, _, fid) = seed_located_work_file(
            &library,
            &title,
            "stash",
            DAY_TODAY_MS + i64::from(i) * 1_000,
            Some(100 - i64::from(i) * 5),
            (&fname, "image/jpeg"),
            Some(("data", &rel_path)),
        )
        .await;
        work_ids.push(wid);
        file_ids.push(fid);
    }

    create_stash_mount(&library).await;
    warm_search_until_ready(&owner, library.space(), None)
        .await
        .unwrap();

    let target_work = &work_ids[8]; // 9th item -> strictly on page 9 when page_limit = 1!
    let target_file = &file_ids[8];

    // 1. View source with page_limit = 1 resolves page-9 anchor cleanly!
    let mut rated_spec = preset_spec("rated");
    rated_spec.query.orders = vec![ScopedOrder::field(
        std::iter::empty::<&str>(),
        "work.rating100",
        OrderDirection::Desc,
    )];
    let view_res = resolve_media_sequence_for_source(
        &library,
        "s-p9-view",
        1,
        MediaSequenceSource::View {
            view_id: "rated".into(),
            spec: Box::new(rated_spec.clone()),
            scope: ItemQueryScope::All,
            read_version: None,
            batch_member_ids: Vec::new(),
        },
        Some(target_work),
        None,
        None,
        1,
    )
    .await
    .expect("View source must resolve page-9 anchor cleanly");
    assert_eq!(
        view_res
            .window
            .sequence
            .get(view_res.group_index, view_res.member_index)
            .unwrap()
            .file_id,
        *target_file
    );

    // 2. Search source with page_limit = 1 resolves page-9 anchor (NO 8-page cap)!
    let search_res = resolve_media_sequence_for_source(
        &library,
        "s-p9-search",
        2,
        MediaSequenceSource::Search {
            query_text: "PageNine Item".into(),
            scope: ItemQueryScope::All,
        },
        Some(target_work),
        None,
        None,
        1,
    )
    .await
    .expect("Search source must resolve page-9 anchor beyond old 8-page cap");
    assert_eq!(
        search_res
            .window
            .sequence
            .get(search_res.group_index, search_res.member_index)
            .unwrap()
            .file_id,
        *target_file
    );

    // 3. Directory source (`stash`) with page_limit = 1 resolves page-9 anchor (NO 8-page cap)!
    let stash_resolved = resolve_view_reference(&library, "stash").await.unwrap();
    let dir_res = resolve_media_sequence_for_source(
        &library,
        "s-p9-dir",
        3,
        MediaSequenceSource::View {
            view_id: stash_resolved.view_id.clone(),
            spec: Box::new(stash_resolved.spec.clone()),
            scope: ItemQueryScope::All,
            read_version: None,
            batch_member_ids: Vec::new(),
        },
        None,
        None,
        Some(target_file),
        1,
    )
    .await
    .expect("Directory source must resolve page-9 anchor beyond old 8-page cap");
    assert_eq!(
        dir_res
            .window
            .sequence
            .get(dir_res.group_index, dir_res.member_index)
            .unwrap()
            .file_id,
        *target_file
    );

    // 4. Missing / deleted anchor MUST return NotFound / VersionChanged and NEVER fall back to item 0!
    let missing_id = new_id();
    let err_view = resolve_media_sequence_for_source(
        &library,
        "s-miss-view",
        4,
        MediaSequenceSource::View {
            view_id: "rated".into(),
            spec: Box::new(rated_spec),
            scope: ItemQueryScope::All,
            read_version: None,
            batch_member_ids: Vec::new(),
        },
        Some(&missing_id),
        None,
        None,
        2,
    )
    .await
    .expect_err("missing View anchor must NOT fall back to item 0");
    assert!(
        matches!(
            err_view.code,
            UiErrorCode::NotFound | UiErrorCode::VersionChanged
        ),
        "expected NotFound or VersionChanged, got {:?}",
        err_view.code
    );

    let err_search = resolve_media_sequence_for_source(
        &library,
        "s-miss-search",
        5,
        MediaSequenceSource::Search {
            query_text: "PageNine Item".into(),
            scope: ItemQueryScope::All,
        },
        Some(&missing_id),
        None,
        None,
        2,
    )
    .await
    .expect_err("missing Search anchor must NOT fall back to item 0");
    assert_eq!(err_search.code, UiErrorCode::NotFound);

    let err_dir = resolve_media_sequence_for_source(
        &library,
        "s-miss-dir",
        6,
        MediaSequenceSource::View {
            view_id: stash_resolved.view_id,
            spec: Box::new(stash_resolved.spec),
            scope: ItemQueryScope::All,
            read_version: None,
            batch_member_ids: Vec::new(),
        },
        None,
        None,
        Some(&missing_id),
        2,
    )
    .await
    .expect_err("missing Directory anchor must NOT fall back to item 0");
    assert_eq!(err_dir.code, UiErrorCode::NotFound);
}

#[tokio::test]
async fn zero_counter_and_empty_versions_rejected_from_remote_watermark_confirmation() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, local_lib) = open_local_library(&dir, "zero-counter-ws").await;

    let empty_ver = Vec::new();
    let zero_only = vec![ItemPeerVersion {
        peer_id: 1,
        counter: 0,
    }];
    let mixed_zero = vec![
        ItemPeerVersion {
            peer_id: 1,
            counter: 2,
        },
        ItemPeerVersion {
            peer_id: 2,
            counter: 0,
        },
    ];
    let positive_wm = vec![
        ItemPeerVersion {
            peer_id: 1,
            counter: 10,
        },
        ItemPeerVersion {
            peer_id: 2,
            counter: 10,
        },
    ];
    let valid_target = vec![ItemPeerVersion {
        peer_id: 1,
        counter: 2,
    }];

    // 1) `item_version_dominates` MUST reject empty or any counter==0 target,
    //    even against both empty and arbitrarily large watermarks!
    assert!(!item_version_dominates(&empty_ver, &zero_only));
    assert!(!item_version_dominates(&positive_wm, &zero_only));
    assert!(!item_version_dominates(&empty_ver, &empty_ver));
    assert!(!item_version_dominates(&positive_wm, &empty_ver));
    assert!(!item_version_dominates(&positive_wm, &mixed_zero));
    assert!(item_version_dominates(&positive_wm, &valid_target));

    // 2) `confirm_remote_watermark_snapshot` MUST reject malformed zero-counter or empty
    //    `local_version` commits even when present directly inside a `ConnectionSnapshot`!
    let local_wm = SyncWatermarkSnapshot {
        node_id: "node-local".into(),
        workspace_id: "zero-counter-ws".into(),
        epoch: "epoch-local".into(),
        change_head: 1,
        applied_version: positive_wm.clone(),
    };
    let remote_empty_wm = SyncWatermarkSnapshot {
        node_id: "node-remote".into(),
        workspace_id: "zero-counter-ws".into(),
        epoch: "epoch-remote".into(),
        change_head: 0,
        applied_version: Vec::new(),
    };
    let remote_positive_wm = SyncWatermarkSnapshot {
        node_id: "node-remote".into(),
        workspace_id: "zero-counter-ws".into(),
        epoch: "epoch-remote".into(),
        change_head: 5,
        applied_version: positive_wm.clone(),
    };

    let mut malformed_snap = ConnectionSnapshot {
        node_id: "node-local".into(),
        workspace_id: "zero-counter-ws".into(),
        phase: ConnectionPhase::Connected,
        route_generation: 1,
        capabilities: Capabilities::none(),
        capability_ceiling: Capabilities::all(),
        reconciling_commands: Default::default(),
        sync_commits: Default::default(),
        remote_confirmed_watermark: None,
        last_error: None,
        closed: false,
    };
    malformed_snap.sync_commits.insert(
        "cmd-zero-only".into(),
        SyncCommitRecord {
            commit_id: "cmd-zero-only".into(),
            state: SyncCommitState::PendingSync {
                local_version: zero_only.clone(),
            },
            updated_at_ms: 1,
        },
    );
    malformed_snap.sync_commits.insert(
        "cmd-mixed-zero".into(),
        SyncCommitRecord {
            commit_id: "cmd-mixed-zero".into(),
            state: SyncCommitState::PendingSync {
                local_version: mixed_zero.clone(),
            },
            updated_at_ms: 2,
        },
    );
    malformed_snap.sync_commits.insert(
        "cmd-empty".into(),
        SyncCommitRecord {
            commit_id: "cmd-empty".into(),
            state: SyncCommitState::PendingSync {
                local_version: Vec::new(),
            },
            updated_at_ms: 3,
        },
    );

    assert_eq!(
        confirm_remote_watermark_snapshot(&local_wm, &remote_empty_wm, &malformed_snap).unwrap(),
        None,
        "malformed zero-counter/empty commits must NEVER confirm against an empty remote watermark"
    );
    assert_eq!(
        confirm_remote_watermark_snapshot(&local_wm, &remote_positive_wm, &malformed_snap).unwrap(),
        None,
        "malformed zero-counter/empty commits must NEVER confirm even against a positive remote watermark"
    );

    // 3) LiveConnectionSession / ConnectionSession reducer rejects `RecordLocalWrite` with
    //    `[{peer_id: 1, counter: 0}]` and `[]` so they can never be tracked or promoted!
    let conn = LiveConnectionSession::start(
        "node-local",
        "zero-counter-ws",
        Capabilities {
            local_library: true,
            ..Capabilities::none()
        },
        local_lib,
    )
    .unwrap();
    let mut updates = conn.updates();
    conn.dispatch(ConnectionIntent::Connect).await.unwrap();
    let _ = wait_until(&mut updates, |v| v.phase == ConnectionPhase::Connected).await;

    conn.dispatch(ConnectionIntent::RecordLocalWrite {
        commit_id: "cmd-malformed-zero".into(),
        local_version: zero_only.clone(),
        remote_sync_configured: true,
    })
    .await
    .unwrap();
    conn.dispatch(ConnectionIntent::RecordLocalWrite {
        commit_id: "cmd-malformed-empty".into(),
        local_version: Vec::new(),
        remote_sync_configured: true,
    })
    .await
    .unwrap();
    let snap = conn.snapshot().unwrap().view;
    assert!(
        !snap.sync_commits.contains_key("cmd-malformed-zero"),
        "zero-counter local_version must be rejected at RecordLocalWrite"
    );
    assert!(
        !snap.sync_commits.contains_key("cmd-malformed-empty"),
        "empty local_version must be rejected at RecordLocalWrite"
    );
    assert!(
        conn.confirm_from_remote_watermark(&remote_empty_wm)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        conn.confirm_from_remote_watermark(&remote_positive_wm)
            .await
            .unwrap()
            .is_empty()
    );
    conn.close().await.unwrap();
}

// ============================================================================
// Remediation Regression Suite (Live SQLite & Connect Drivers)
// ============================================================================

#[tokio::test]
async fn live_action_center_double_undo_prevention_and_occ_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-double-undo").await;

    fn mk_art<'a>(name: &'a str) -> Vec<SeededArtifactSpec<'a>> {
        vec![SeededArtifactSpec {
            title: name,
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![(name, "image/jpeg", true, 4096)],
        }]
    }

    let (w_79, _, _) =
        seed_work_with_artifacts(&library, "History 79", Some(79), mk_art("h79.jpg")).await;
    let (w_0, _, _) =
        seed_work_with_artifacts(&library, "Zero Rated", Some(0), mk_art("z0.jpg")).await;
    let (w_none, _, _) =
        seed_work_with_artifacts(&library, "Unrated Work", None, mk_art("u.jpg")).await;
    let (w_occ, _, _) =
        seed_work_with_artifacts(&library, "OCC Work", Some(50), mk_art("occ.jpg")).await;

    let ac = LiveActionCenter::start(library.clone()).unwrap();
    let mut updates = ac.updates();

    let read_rating = |wid: String, lib: Arc<Library>| async move {
        let item = lib.get(wid).await.unwrap();
        item.properties.get(RATING100).and_then(|v| v.as_i64())
    };
    fn find_cmd<'a>(s: &'a ActionCenterSnapshot, id: &str) -> Option<&'a ActionRecord> {
        s.commands.get(id)
    }

    // (a) History 79 -> rate 100 -> Undo restores 79 -> latest_undo is None & 2nd Undo rejected!
    let v0 = library.state().await.unwrap().applied_version;
    ac.dispatch(ActionIntent::RateWork {
        command_id: "cmd-a-rate".into(),
        work_id: w_79.clone(),
        binding_id: None,
        input: WorkRatingInput::Stars { stars: 5 },
        previous_rating100: Some(79),
        expected_version: Some(v0),
        active_filter_may_exclude: false,
    })
    .await
    .unwrap();
    let snap_rated = wait_until(&mut updates, |s| {
        find_cmd(s, "cmd-a-rate")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    assert_eq!(read_rating(w_79.clone(), library.clone()).await, Some(100));
    let undo_a = snap_rated
        .latest_undo
        .clone()
        .expect("undo token must be minted for rate");
    assert_eq!(undo_a.restore_rating100, Some(79));

    ac.dispatch(ActionIntent::DispatchUndo {
        new_command_id: "cmd-a-undo-1".into(),
        undo_token: undo_a.clone(),
    })
    .await
    .unwrap();
    let snap_undone = wait_until(&mut updates, |s| {
        find_cmd(s, "cmd-a-undo-1")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    assert_eq!(
        read_rating(w_79.clone(), library.clone()).await,
        Some(79),
        "first Undo MUST restore historical rating 79"
    );
    assert!(
        snap_undone.latest_undo.is_none(),
        "Undo MUST consume token and NEVER mint an Undo-of-Undo token!"
    );
    if let CommandStatus::Succeeded { receipt } =
        &find_cmd(&snap_undone, "cmd-a-undo-1").unwrap().status
    {
        assert!(receipt.undo_token.is_none());
    }

    // Second Undo with the SAME consumed token MUST be rejected deterministically without deleting 79!
    ac.dispatch(ActionIntent::DispatchUndo {
        new_command_id: "cmd-a-undo-2".into(),
        undo_token: undo_a,
    })
    .await
    .unwrap();
    // Give the actor a turn to process the rejected duplicate undo and confirm no command is added.
    let v_check = library.state().await.unwrap().applied_version;
    ac.dispatch(ActionIntent::RateWork {
        command_id: "cmd-b-rate".into(),
        work_id: w_0.clone(),
        binding_id: None,
        input: WorkRatingInput::Stars { stars: 4 },
        previous_rating100: Some(0),
        expected_version: Some(v_check),
        active_filter_may_exclude: false,
    })
    .await
    .unwrap();
    let snap_b_rated = wait_until(&mut updates, |s| {
        find_cmd(s, "cmd-b-rate")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    assert!(
        matches!(
            find_cmd(&snap_b_rated, "cmd-a-undo-2").map(|r| &r.status),
            Some(CommandStatus::Failed { error }) if error.code == UiErrorCode::FailedPrecondition
        ),
        "already-consumed Undo token MUST be rejected deterministically with FailedPrecondition"
    );
    assert_eq!(
        read_rating(w_79.clone(), library.clone()).await,
        Some(79),
        "duplicate Undo MUST NEVER clear restored rating 79!"
    );

    // (b) History 0 -> rate 80 -> Undo restores 0 (NOT unrated!) -> second Undo rejected!
    assert_eq!(read_rating(w_0.clone(), library.clone()).await, Some(80));
    let undo_b = snap_b_rated.latest_undo.clone().unwrap();
    assert_eq!(undo_b.restore_rating100, Some(0));

    ac.dispatch(ActionIntent::DispatchUndo {
        new_command_id: "cmd-b-undo-1".into(),
        undo_token: undo_b.clone(),
    })
    .await
    .unwrap();
    let snap_b_undone = wait_until(&mut updates, |s| {
        find_cmd(s, "cmd-b-undo-1")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    assert_eq!(
        read_rating(w_0.clone(), library.clone()).await,
        Some(0),
        "Undo of rating 0 MUST restore 0 (not unrated None)"
    );
    assert!(snap_b_undone.latest_undo.is_none());

    ac.dispatch(ActionIntent::DispatchUndo {
        new_command_id: "cmd-b-undo-2".into(),
        undo_token: undo_b,
    })
    .await
    .unwrap();

    // (c) Unrated (None) -> rate 60 -> Undo clears rating (None) -> second Undo rejected!
    let v_c0 = library.state().await.unwrap().applied_version;
    ac.dispatch(ActionIntent::RateWork {
        command_id: "cmd-c-rate".into(),
        work_id: w_none.clone(),
        binding_id: None,
        input: WorkRatingInput::Stars { stars: 3 },
        previous_rating100: None,
        expected_version: Some(v_c0),
        active_filter_may_exclude: false,
    })
    .await
    .unwrap();
    let snap_c_rated = wait_until(&mut updates, |s| {
        find_cmd(s, "cmd-c-rate")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    assert!(matches!(
        find_cmd(&snap_c_rated, "cmd-b-undo-2").map(|r| &r.status),
        Some(CommandStatus::Failed { error }) if error.code == UiErrorCode::FailedPrecondition
    ));
    assert_eq!(read_rating(w_0.clone(), library.clone()).await, Some(0));
    assert_eq!(read_rating(w_none.clone(), library.clone()).await, Some(60));
    let undo_c = snap_c_rated.latest_undo.clone().unwrap();
    assert_eq!(undo_c.restore_rating100, None);

    ac.dispatch(ActionIntent::DispatchUndo {
        new_command_id: "cmd-c-undo-1".into(),
        undo_token: undo_c.clone(),
    })
    .await
    .unwrap();
    let snap_c_undone = wait_until(&mut updates, |s| {
        find_cmd(s, "cmd-c-undo-1")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    assert_eq!(read_rating(w_none.clone(), library.clone()).await, None);
    assert!(snap_c_undone.latest_undo.is_none());

    ac.dispatch(ActionIntent::DispatchUndo {
        new_command_id: "cmd-c-undo-2".into(),
        undo_token: undo_c,
    })
    .await
    .unwrap();

    // (d) OCC version conflict during Undo -> fails with Conflict without silently deleting!
    let v_d0 = library.state().await.unwrap().applied_version;
    ac.dispatch(ActionIntent::RateWork {
        command_id: "cmd-d-rate".into(),
        work_id: w_occ.clone(),
        binding_id: None,
        input: WorkRatingInput::Stars { stars: 5 },
        previous_rating100: Some(50),
        expected_version: Some(v_d0),
        active_filter_may_exclude: false,
    })
    .await
    .unwrap();
    let snap_d_rated = wait_until(&mut updates, |s| {
        find_cmd(s, "cmd-d-rate")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    assert!(matches!(
        find_cmd(&snap_d_rated, "cmd-c-undo-2").map(|r| &r.status),
        Some(CommandStatus::Failed { error }) if error.code == UiErrorCode::FailedPrecondition
    ));
    let stale_version = library.state().await.unwrap().applied_version;
    let undo_d = snap_d_rated.latest_undo.clone().unwrap();

    // Concurrent external write advances the Work's version to rating 90.
    library
        .catalog()
        .patch_work_metadata_with_command_id(
            &w_occ,
            &WorkMetadataPatch::for_rating(RatingPatch::Set { value: 90 }),
            Some(stale_version),
            None,
            Some(new_id()),
        )
        .await
        .unwrap();

    ac.dispatch(ActionIntent::DispatchUndo {
        new_command_id: "cmd-d-undo-occ".into(),
        undo_token: undo_d,
    })
    .await
    .unwrap();
    let snap_d_conflict = wait_until(&mut updates, |s| {
        find_cmd(s, "cmd-d-undo-occ").is_some_and(|r| {
            matches!(
                &r.status,
                CommandStatus::Failed { error } if error.code == UiErrorCode::Conflict
            )
        })
    })
    .await;
    assert!(matches!(
        &find_cmd(&snap_d_conflict, "cmd-d-undo-occ").unwrap().status,
        CommandStatus::Failed { error } if error.code == UiErrorCode::Conflict
    ));
    assert_eq!(
        read_rating(w_occ.clone(), library.clone()).await,
        Some(90),
        "OCC conflict during Undo MUST NOT overwrite concurrent rating 90"
    );

    ac.close().await.unwrap();
}

#[tokio::test]
async fn live_dual_unrated_views_search_preserves_order_and_updates_rating_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = open_local_library(&dir, "live-search-rating").await;

    fn mk_art<'a>(name: &'a str) -> Vec<SeededArtifactSpec<'a>> {
        vec![SeededArtifactSpec {
            title: name,
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![(name, "image/jpeg", true, 4096)],
        }]
    }

    let (w1, _, _) = seed_work_with_artifacts(&library, "Aurora One", None, mk_art("a1.jpg")).await;
    let (w2, _, _) = seed_work_with_artifacts(&library, "Aurora Two", None, mk_art("a2.jpg")).await;
    let (w3, _, _) =
        seed_work_with_artifacts(&library, "Aurora Three", None, mk_art("a3.jpg")).await;
    warm_search_until_ready(&owner, library.space(), None)
        .await
        .unwrap();

    // Build an Unrated view spec (filter: work.rating100 missing).
    let mut unrated_spec = preset_spec("rated");
    unrated_spec.name = "Unrated".into();
    unrated_spec.query.predicate = Some(AppPredicate::missing("work.rating100"));

    // Open TWO instances of the same Unrated view: A and B!
    let view_a =
        LiveViewSession::start("vs-a", "unrated", unrated_spec.clone(), library.clone()).unwrap();
    let view_b = LiveViewSession::start("vs-b", "unrated", unrated_spec, library.clone()).unwrap();
    let mut updates_a = view_a.updates();
    let mut updates_b = view_b.updates();

    for v in [&view_a, &view_b] {
        v.dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    }
    let snap_a0 = wait_until(&mut updates_a, |s| {
        s.phase == ViewPhase::Ready && s.rows.len() == 3
    })
    .await;
    let _ = wait_until(&mut updates_b, |s| {
        s.phase == ViewPhase::Ready && s.rows.len() == 3
    })
    .await;
    assert_eq!(snap_a0.rows.len(), 3);

    // View B searches full library for "Aurora" and focuses Work W2 (with active playback).
    view_b
        .dispatch(ViewIntent::UpdateSearchText {
            text: "Aurora".into(),
        })
        .await
        .unwrap();
    let snap_b_search = wait_until(&mut updates_b, |s| {
        s.search.is_active && s.phase == ViewPhase::Ready && s.rows.len() >= 3
    })
    .await;
    let original_search_order: Vec<String> = snap_b_search
        .rows
        .iter()
        .map(|r| r.row_id.clone())
        .collect();
    let w2_search_row_id = snap_b_search
        .rows
        .iter()
        .find(|r| r.work_id.as_deref() == Some(w2.as_str()))
        .expect("Work W2 must appear in B's search results")
        .row_id
        .clone();
    view_b
        .dispatch(ViewIntent::Select {
            row_id: Some(w2_search_row_id.clone()),
        })
        .await
        .unwrap();
    let _ = wait_until(&mut updates_b, |s| {
        s.selection.as_deref() == Some(w2_search_row_id.as_str())
    })
    .await;

    // Open playback on W2 from B's search results to verify playback stays intact!
    let anchor = resolve_media_sequence_for_source(
        &library,
        "vs-b",
        1,
        MediaSequenceSource::Search {
            query_text: "Aurora".into(),
            scope: ItemQueryScope::All,
        },
        Some(&w2_search_row_id),
        None,
        None,
        64,
    )
    .await
    .unwrap();
    let mut stage = rust_state::Store::new(MediaStageSession::new("stage-b"));
    let _ = stage.send(MediaStageIntent::OpenPagedSequence {
        window: Box::new(anchor.window),
        group_index: anchor.group_index,
        member_index: anchor.member_index,
    });
    assert_eq!(
        stage
            .state()
            .view()
            .current_target
            .as_ref()
            .and_then(|t| t.work_id.as_deref()),
        Some(w2.as_str())
    );

    // View A rates W2 to 5 stars (100) via LiveActionCenter and propagates to BOTH A & B!
    let ac = LiveActionCenter::start(library.clone()).unwrap();
    let mut ac_updates = ac.updates();
    let ver0 = library.state().await.unwrap().applied_version;
    ac.dispatch(ActionIntent::RateWork {
        command_id: "cmd-rate-w2".into(),
        work_id: w2.clone(),
        binding_id: None,
        input: WorkRatingInput::Stars { stars: 5 },
        previous_rating100: None,
        expected_version: Some(ver0),
        active_filter_may_exclude: true,
    })
    .await
    .unwrap();
    let ac_snap = wait_until(&mut ac_updates, |s| {
        s.commands
            .get("cmd-rate-w2")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let undo_tok = ac_snap.latest_undo.clone().unwrap();

    propagate_work_rating_to_views(&[&view_a, &view_b], &w2, Some(100))
        .await
        .unwrap();

    // View A MUST remove W2 per its Unrated query!
    let snap_a_after_rate = wait_until(&mut updates_a, |s| {
        s.phase == ViewPhase::Ready
            && s.rows.len() == 2
            && !s
                .rows
                .iter()
                .any(|r| r.work_id.as_deref() == Some(w2.as_str()))
    })
    .await;
    assert_eq!(snap_a_after_rate.rows.len(), 2);

    // View B MUST keep W2 in EXACT search order with updated `rating100 == 100` & focus intact!
    let snap_b_after_rate = wait_until(&mut updates_b, |s| {
        s.rows
            .iter()
            .find(|r| r.row_id == w2_search_row_id)
            .and_then(ViewRow::current_rating100)
            == Some(100)
    })
    .await;
    assert_search_rating(&snap_b_after_rate, &w2_search_row_id, Some(100));
    let order_after_rate: Vec<String> = snap_b_after_rate
        .rows
        .iter()
        .map(|r| r.row_id.clone())
        .collect();
    assert_eq!(
        order_after_rate, original_search_order,
        "rating during active search MUST NOT remove rows or alter search order"
    );
    assert_eq!(
        snap_b_after_rate.selection.as_deref(),
        Some(w2_search_row_id.as_str()),
        "focus/selection on W2 in search MUST remain intact"
    );
    assert_eq!(
        stage
            .state()
            .view()
            .current_target
            .as_ref()
            .and_then(|t| t.work_id.as_deref()),
        Some(w2.as_str()),
        "playback on W2 MUST remain intact"
    );

    // View A Undoes the rating (back to None) and propagates to BOTH A & B!
    ac.dispatch(ActionIntent::DispatchUndo {
        new_command_id: "cmd-undo-w2".into(),
        undo_token: undo_tok,
    })
    .await
    .unwrap();
    let _ = wait_until(&mut ac_updates, |s| {
        s.commands
            .get("cmd-undo-w2")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    propagate_work_rating_to_views(&[&view_a, &view_b], &w2, None)
        .await
        .unwrap();

    // View A restores W2!
    let snap_a_restored = wait_until(&mut updates_a, |s| {
        s.phase == ViewPhase::Ready
            && s.rows.len() == 3
            && s.rows
                .iter()
                .any(|r| r.work_id.as_deref() == Some(w2.as_str()))
    })
    .await;
    assert!(
        snap_a_restored
            .rows
            .iter()
            .any(|r| r.work_id.as_deref() == Some(w1.as_str()))
    );
    assert!(
        snap_a_restored
            .rows
            .iter()
            .any(|r| r.work_id.as_deref() == Some(w3.as_str()))
    );

    // View B keeps exact search order and updates W2 rating back to None!
    let snap_b_after_undo = wait_until(&mut updates_b, |s| {
        s.rows
            .iter()
            .find(|r| r.row_id == w2_search_row_id)
            .is_some_and(|r| r.current_rating100().is_none())
    })
    .await;
    assert_search_rating(&snap_b_after_undo, &w2_search_row_id, None);
    let order_after_undo: Vec<String> = snap_b_after_undo
        .rows
        .iter()
        .map(|r| r.row_id.clone())
        .collect();
    assert_eq!(order_after_undo, original_search_order);

    // Rate W2 again while B is still searching -> exit search on B -> B refreshes underlying Unrated view!
    let ver2 = library.state().await.unwrap().applied_version;
    ac.dispatch(ActionIntent::RateWork {
        command_id: "cmd-rate-w2-again".into(),
        work_id: w2.clone(),
        binding_id: None,
        input: WorkRatingInput::Stars { stars: 4 },
        previous_rating100: None,
        expected_version: Some(ver2),
        active_filter_may_exclude: true,
    })
    .await
    .unwrap();
    let _ = wait_until(&mut ac_updates, |s| {
        s.commands
            .get("cmd-rate-w2-again")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    propagate_work_rating_to_views(&[&view_b], &w2, Some(80))
        .await
        .unwrap();
    let _ = wait_until(&mut updates_b, |s| {
        s.rows
            .iter()
            .find(|r| r.row_id == w2_search_row_id)
            .and_then(ViewRow::current_rating100)
            == Some(80)
    })
    .await;

    view_b.dispatch(ViewIntent::ExitSearch).await.unwrap();
    let snap_b_exited = wait_until(&mut updates_b, |s| {
        !s.search.is_active && s.phase == ViewPhase::Ready && s.rows.len() == 2
    })
    .await;
    assert!(
        !snap_b_exited
            .rows
            .iter()
            .any(|r| r.work_id.as_deref() == Some(w2.as_str())),
        "exiting search MUST refresh the underlying Unrated view cleanly"
    );

    ac.close().await.unwrap();
    view_a.close().await.unwrap();
    view_b.close().await.unwrap();
}

#[tokio::test]
async fn live_multi_layer_random_view_occ_conflict_and_targeted_layer_rerandomize() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-multilayer-random").await;

    fn mk_art<'a>(name: &'a str, day_ms: i64) -> Vec<SeededArtifactSpec<'a>> {
        vec![SeededArtifactSpec {
            title: name,
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(day_ms),
            first_import_ms: Some(day_ms),
            representations: vec![(name, "image/jpeg", true, 4096)],
        }]
    }
    let _ = seed_work_with_artifacts(
        &library,
        "Day1 A",
        None,
        mk_art("d1a.jpg", DAY_YESTERDAY_MS),
    )
    .await;
    let _ =
        seed_work_with_artifacts(&library, "Day2 B", None, mk_art("d2b.jpg", DAY_TODAY_MS)).await;

    // Persist a 2-layer random view:
    // Layer 1 (index 0): scope [] (group level) with seed "seed-layer-1"
    // Layer 2 (index 1): scope ["work.importDay"] (within-group level) with seed "seed-layer-2"
    let mut two_layer_spec = preset_spec("recent_imports");
    two_layer_spec.name = "Two-Layer Random".into();
    two_layer_spec.query.groups = vec!["work.importDay".into()];
    two_layer_spec.query.orders = vec![
        ScopedOrder::random(Vec::<String>::new(), "seed-layer-1"),
        ScopedOrder::random(["work.importDay"], "seed-layer-2"),
    ];
    two_layer_spec.validate().unwrap();

    let created = library
        .view_store()
        .create(new_id(), None, two_layer_spec.clone(), true)
        .await
        .unwrap();
    let view_id = created.created_items[CREATED_VIEW].clone();

    // Open Client 1 and Client 2 on the same 2-layer random view.
    let client1 = LiveViewSession::start_by_ref("c1", &view_id, library.clone())
        .await
        .unwrap();
    let mut updates1 = client1.updates();
    client1
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    let snap1 = wait_until(&mut updates1, |s| s.phase == ViewPhase::Ready).await;
    assert_eq!(snap1.random_order_rules.len(), 2);
    assert!(snap1.definition_version.is_some());
    let layer1_rule = snap1.random_order_rules[0].clone();
    assert!(layer1_rule.scope.is_empty());

    // Client 2 swaps the order of the two random rules and saves a newer version!
    let (mut rec, ver_before_swap) = read_consistent_view_record(&library, &view_id)
        .await
        .unwrap();
    rec.spec.query.orders.swap(0, 1);
    rec.spec.validate().unwrap();
    library
        .view_store()
        .replace(new_id(), Some(ver_before_swap), rec)
        .await
        .unwrap();

    // Client 1 attempts to re-randomize Layer 1 from its STALE snapshot -> MUST fail with Conflict
    // and NEVER corrupt Layer 2's seed!
    client1
        .dispatch(ViewIntent::ReRandomizeRule {
            command_id: "cmd-stale-rr".into(),
            rule_key: Some(layer1_rule.rule_key.clone()),
            scope: Some(layer1_rule.scope.clone()),
            order_index: Some(layer1_rule.order_index),
            new_seed: Some("must-not-apply".into()),
            expected_version: None,
        })
        .await
        .unwrap();
    let after_conflict = wait_until(&mut updates1, |s| {
        s.pending_actions.is_empty()
            && matches!(s.refresh_notice, Some(RefreshNotice::CursorInvalidated))
    })
    .await;
    assert_eq!(after_conflict.pending_actions.len(), 0);

    // Verify persisted seeds on server are STILL untouched!
    let (after_conflict_rec, _) = read_consistent_view_record(&library, &view_id)
        .await
        .unwrap();
    assert_eq!(
        after_conflict_rec.spec.query.orders[0],
        ScopedOrder::random(["work.importDay"], "seed-layer-2"),
        "stale re-randomize MUST NOT corrupt Layer 2 after concurrent reorder"
    );
    assert_eq!(
        after_conflict_rec.spec.query.orders[1],
        ScopedOrder::random(Vec::<String>::new(), "seed-layer-1"),
    );

    // Client 1 reloads definition -> now sees swapped order with fresh definition_version!
    let _ = client1.reload_definition(&view_id).await.unwrap();
    let snap1_reloaded = wait_until(&mut updates1, |s| {
        s.phase == ViewPhase::Ready
            && s.random_order_rules.len() == 2
            && s.random_order_rules[0].scope == vec!["work.importDay".to_owned()]
    })
    .await;
    let layer2_descriptor = snap1_reloaded
        .random_order_rules
        .iter()
        .find(|r| r.scope == vec!["work.importDay".to_owned()])
        .unwrap()
        .clone();

    // Client 1 explicitly targets Layer 2 -> ONLY Layer 2's seed changes; Layer 1 stays identical!
    client1
        .dispatch(ViewIntent::ReRandomizeRule {
            command_id: "cmd-layer2-rr".into(),
            rule_key: Some(layer2_descriptor.rule_key.clone()),
            scope: Some(layer2_descriptor.scope.clone()),
            order_index: Some(layer2_descriptor.order_index),
            new_seed: Some("seed-layer-2-updated".into()),
            expected_version: None,
        })
        .await
        .unwrap();
    let _ = wait_until(&mut updates1, |s| {
        s.pending_actions.is_empty()
            && s.random_order_rules
                .iter()
                .any(|r| r.seed_fingerprint == random_seed_fingerprint("seed-layer-2-updated"))
    })
    .await;

    let (final_rec, _) = read_consistent_view_record(&library, &view_id)
        .await
        .unwrap();
    assert_eq!(
        final_rec.spec.query.orders[0],
        ScopedOrder::random(["work.importDay"], "seed-layer-2-updated"),
        "targeted Layer 2 seed MUST be updated"
    );
    assert_eq!(
        final_rec.spec.query.orders[1],
        ScopedOrder::random(Vec::<String>::new(), "seed-layer-1"),
        "untargeted Layer 1 seed MUST remain untouched"
    );

    client1.close().await.unwrap();
}

#[tokio::test]
async fn live_directory_deep_column_list_gallery_and_search_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = open_local_library(&dir, "live-dir-crossmode").await;

    // Seed a deep directory tree using `similar_media_program()`:
    // root (`SIM_TIER_EXACT`) -> `SIM_SAVINGS_500MB_2GB` -> `cluster-deep-nav` -> `clip-nested.mp4`
    let f1 = seed_sim_file(&library, "clip-nested.mp4", 900 * MIB, 95).await;
    let f2 = seed_sim_file(&library, "clip-nested-2.mp4", 700 * MIB, 80).await;
    let mut muts = vec![ItemMutation::Create {
        temp_id: "c".into(),
        kind: ItemContentKind::Metadata,
        types: vec![SIMILARITY_CLUSTER_TYPE.into()],
        title: "cluster-deep-nav".into(),
        properties: [
            (SIM_TIER.into(), SIM_TIER_EXACT.into()),
            (SIM_SAVINGS_BAND.into(), SIM_SAVINGS_500MB_2GB.into()),
            (SIM_MEMBER_COUNT.into(), 2i64.into()),
            (
                SIM_RECLAIMABLE_BYTES.into(),
                i64::try_from(700 * MIB).unwrap().into(),
            ),
            (SIM_CLUSTER_KEY.into(), "cluster-deep-nav".into()),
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

    // Seed an unrelated file in another part of the library to hit via full-library search!
    let _ = seed_work_with_artifacts(
        &library,
        "Distant Galaxy Archive",
        None,
        vec![SeededArtifactSpec {
            title: "distant_galaxy_clip.mp4",
            media_kind: "video",
            media_mime: "video/mp4",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![("distant_galaxy_clip.mp4", "video/mp4", true, 8192)],
        }],
    )
    .await;
    warm_search_until_ready(&owner, library.space(), None)
        .await
        .unwrap();

    let (mount_def, mount_query) = similar_media_program().unwrap();
    // Root mount gives a 3-level hierarchy:
    // col 0 (`SIM_TIER_EXACT`) -> col 1 (`SIM_SAVINGS_500MB_2GB`) -> col 2 (`clip-nested.mp4`, `clip-nested-2.mp4`)!
    let dir_spec = ViewSpec::for_mount("Similar Dir", mount_def, mount_query, Vec::new(), false);
    let created = library
        .view_store()
        .create(new_id(), None, dir_spec.clone(), true)
        .await
        .unwrap();
    let view_id = created.created_items[CREATED_VIEW].clone();

    let session =
        LiveViewSession::start("live-dir-cm", view_id, dir_spec, library.clone()).unwrap();
    let mut updates = session.updates();

    session
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    let root_snap = wait_until(&mut updates, |s| {
        s.phase == ViewPhase::Ready && !s.rows.is_empty()
    })
    .await;
    let tier_row_id = root_snap.rows[0].row_id.clone();

    // Drill into column 1 (`SIM_TIER_EXACT` -> contains `500MB_2GB` band).
    session
        .dispatch(ViewIntent::ColumnSelectEntry {
            column_index: 0,
            row_id: tier_row_id,
        })
        .await
        .unwrap();
    let col1_snap = wait_until(&mut updates, |s| {
        s.column_navigator.as_ref().is_some_and(|n| {
            n.columns.len() == 2 && !n.columns[1].loading && !n.columns[1].rows.is_empty()
        })
    })
    .await;
    let band_row_id = col1_snap.column_navigator.as_ref().unwrap().columns[1].rows[0]
        .row_id
        .clone();

    // Drill into column 2 (`500MB_2GB` -> contains the 2 nested video files).
    session
        .dispatch(ViewIntent::ColumnSelectEntry {
            column_index: 1,
            row_id: band_row_id,
        })
        .await
        .unwrap();
    let col2_snap = wait_until(&mut updates, |s| {
        s.column_navigator.as_ref().is_some_and(|n| {
            n.columns.len() == 3 && !n.columns[2].loading && n.columns[2].rows.len() == 2
        })
    })
    .await;
    let deep_path = col2_snap.path.clone();
    assert_eq!(deep_path.len(), 2);
    let nested_file_row_id = col2_snap.column_navigator.as_ref().unwrap().columns[2].rows[0]
        .row_id
        .clone();
    session
        .dispatch(ViewIntent::ColumnSelectEntry {
            column_index: 2,
            row_id: nested_file_row_id.clone(),
        })
        .await
        .unwrap();
    let selected_col2 = wait_until(&mut updates, |s| {
        s.selection.as_deref() == Some(nested_file_row_id.as_str())
    })
    .await;
    let deep_row_ids: Vec<String> = selected_col2.column_navigator.as_ref().unwrap().columns[2]
        .rows
        .iter()
        .map(|r| r.row_id.clone())
        .collect();

    // Switch Column -> List: MUST show exact deep subdirectory contents, NOT root!
    session
        .dispatch(ViewIntent::SetLayout {
            layout: ViewLayout::List,
        })
        .await
        .unwrap();
    let list_snap = wait_until(&mut updates, |s| s.layout == ViewLayout::List).await;
    assert_eq!(list_snap.path, deep_path);
    assert_eq!(
        list_snap
            .rows
            .iter()
            .map(|r| r.row_id.clone())
            .collect::<Vec<_>>(),
        deep_row_ids,
        "switching Column -> List MUST project the active deep subdirectory, not root"
    );
    assert_eq!(
        list_snap.selection.as_deref(),
        Some(nested_file_row_id.as_str())
    );

    // Switch List -> Gallery: preserves exact deep subdirectory & selection!
    session
        .dispatch(ViewIntent::SetLayout {
            layout: ViewLayout::Gallery,
        })
        .await
        .unwrap();
    let gallery_snap = wait_until(&mut updates, |s| s.layout == ViewLayout::Gallery).await;
    assert_eq!(gallery_snap.path, deep_path);
    assert_eq!(
        gallery_snap
            .rows
            .iter()
            .map(|r| r.row_id.clone())
            .collect::<Vec<_>>(),
        deep_row_ids
    );

    // Switch Gallery -> Column: restores full 3-column ancestor chain!
    session
        .dispatch(ViewIntent::SetLayout {
            layout: ViewLayout::Column,
        })
        .await
        .unwrap();
    let back_col_snap = wait_until(&mut updates, |s| s.layout == ViewLayout::Column).await;
    assert_eq!(back_col_snap.path, deep_path);
    assert_eq!(
        back_col_snap
            .column_navigator
            .as_ref()
            .unwrap()
            .columns
            .len(),
        3
    );

    // Search for a file in another directory while in Column mode -> search hit projected cleanly!
    session
        .dispatch(ViewIntent::UpdateSearchText {
            text: "distant_galaxy".into(),
        })
        .await
        .unwrap();
    let search_snap = wait_until(&mut updates, |s| {
        s.search.is_active && s.phase == ViewPhase::Ready && !s.rows.is_empty()
    })
    .await;
    assert!(
        search_snap
            .rows
            .iter()
            .any(|r| r.title.contains("distant_galaxy")),
        "search rows must contain distant_galaxy hit"
    );
    let search_col = search_snap
        .column_navigator
        .as_ref()
        .expect("Column mode during search must project search column");
    assert_eq!(search_col.columns.len(), 1);
    assert!(
        search_col.columns[0]
            .rows
            .iter()
            .any(|r| r.title.contains("distant_galaxy")),
        "Column UI snapshot MUST project live search hits instead of stale directory columns"
    );

    // Exit search -> restores exact deep subdirectory path, 3 ancestor columns, & selection anchor!
    session.dispatch(ViewIntent::ExitSearch).await.unwrap();
    let restored_snap = wait_until(&mut updates, |s| {
        !s.search.is_active && s.phase == ViewPhase::Ready && s.path == deep_path
    })
    .await;
    assert_eq!(restored_snap.layout, ViewLayout::Column);
    assert_eq!(restored_snap.path, deep_path);
    assert_eq!(
        restored_snap
            .column_navigator
            .as_ref()
            .unwrap()
            .columns
            .len(),
        3
    );
    assert_eq!(
        restored_snap.selection.as_deref(),
        Some(nested_file_row_id.as_str())
    );
    assert_eq!(
        restored_snap.anchor.as_ref().map(|a| a.row_id.as_str()),
        Some(nested_file_row_id.as_str())
    );
    assert_eq!(
        restored_snap
            .rows
            .iter()
            .map(|r| r.row_id.clone())
            .collect::<Vec<_>>(),
        deep_row_ids
    );

    session.close().await.unwrap();
}

#[tokio::test]
async fn live_file_search_hit_opens_full_work_sequence_anchored_at_matched_video() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = open_local_library(&dir, "live-file-search-work-seq").await;

    // Work 1 has 2 images + 1 video; ONLY the video filename matches `"zulu_beacon"`!
    let (w1, _, w1_files) = seed_work_with_artifacts(
        &library,
        "Mixed Gallery Work",
        Some(80),
        vec![
            SeededArtifactSpec {
                title: "page_one.jpg",
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 1,
                latest_import_ms: Some(DAY_TODAY_MS),
                first_import_ms: Some(DAY_TODAY_MS),
                representations: vec![("page_one.jpg", "image/jpeg", true, 4096)],
            },
            SeededArtifactSpec {
                title: "page_two.jpg",
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 2,
                latest_import_ms: Some(DAY_TODAY_MS),
                first_import_ms: Some(DAY_TODAY_MS),
                representations: vec![("page_two.jpg", "image/jpeg", true, 4096)],
            },
            SeededArtifactSpec {
                title: "zulu_beacon_clip.mp4",
                media_kind: "video",
                media_mime: "video/mp4",
                page_ordinal: 3,
                latest_import_ms: Some(DAY_TODAY_MS),
                first_import_ms: Some(DAY_TODAY_MS),
                representations: vec![("zulu_beacon_clip.mp4", "video/mp4", true, 65536)],
            },
        ],
    )
    .await;
    let img1_id = w1_files[0].clone();
    let img2_id = w1_files[1].clone();
    let vid_id = w1_files[2].clone();

    // Adjacent Work 2 also has a matching file so ↑/↓ moves to another Work!
    let (w2, _, w2_files) = seed_work_with_artifacts(
        &library,
        "Second Matching Work",
        None,
        vec![SeededArtifactSpec {
            title: "zulu_beacon_second.mp4",
            media_kind: "video",
            media_mime: "video/mp4",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_YESTERDAY_MS),
            first_import_ms: Some(DAY_YESTERDAY_MS),
            representations: vec![("zulu_beacon_second.mp4", "video/mp4", true, 32768)],
        }],
    )
    .await;
    let w2_vid_id = w2_files[0].clone();
    warm_search_until_ready(&owner, library.space(), None)
        .await
        .unwrap();

    // Open playback anchored strictly on the file-level search hit `search:File:<vid_id>`!
    let vid_row_id = format!("search:File:{vid_id}");
    let anchor = resolve_media_sequence_for_source(
        &library,
        "s-file-search",
        1,
        MediaSequenceSource::Search {
            query_text: "zulu_beacon".into(),
            scope: ItemQueryScope::All,
        },
        Some(&vid_row_id),
        None,
        None,
        64,
    )
    .await
    .unwrap();

    let mut stage = rust_state::Store::new(MediaStageSession::new("stage-file-search"));
    let opened = stage.send(MediaStageIntent::OpenPagedSequence {
        window: Box::new(anchor.window),
        group_index: anchor.group_index,
        member_index: anchor.member_index,
    });

    // Current member MUST be the matched video (index 2 of 3) inside Work 1!
    assert_eq!(opened.view.current_target.as_ref().unwrap().file_id, vid_id);
    assert_eq!(
        opened
            .view
            .current_target
            .as_ref()
            .unwrap()
            .work_id
            .as_deref(),
        Some(w1.as_str())
    );
    assert_eq!(opened.view.member_index, Some(2));

    // Press `←` -> steps back to image 2!
    let back_to_img2 = stage.send(MediaStageIntent::NavigatePrevItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(
        back_to_img2.view.current_target.as_ref().unwrap().file_id,
        img2_id
    );
    assert_eq!(back_to_img2.view.member_index, Some(1));

    // Press `←` again -> steps back to image 1!
    let back_to_img1 = stage.send(MediaStageIntent::NavigatePrevItem {
        expected_open_id: stage.state().view().open_id,
    });
    assert_eq!(
        back_to_img1.view.current_target.as_ref().unwrap().file_id,
        img1_id
    );
    assert_eq!(back_to_img1.view.member_index, Some(0));

    // Press `↑` or `↓` -> switches cleanly to adjacent Work 2!
    let moved_work = if opened.view.group_index == Some(0) {
        stage.send(MediaStageIntent::NavigateNextWork {
            expected_open_id: stage.state().view().open_id,
        })
    } else {
        stage.send(MediaStageIntent::NavigatePrevWork {
            expected_open_id: stage.state().view().open_id,
        })
    };
    assert_eq!(
        moved_work
            .view
            .current_target
            .as_ref()
            .unwrap()
            .work_id
            .as_deref(),
        Some(w2.as_str())
    );
    assert_eq!(
        moved_work.view.current_target.as_ref().unwrap().file_id,
        w2_vid_id
    );
}

#[tokio::test]
async fn live_remote_unimplemented_fails_closed_without_client_scan() {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Mutex;

    // Spin up a real loopback HTTP Connect server that returns `unimplemented` for
    // `ViewQueryService` and records EVERY incoming HTTP request path!
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let seen_paths: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let server_paths = seen_paths.clone();

    let server_thread = std::thread::spawn(move || {
        // Expect 5 RPCs:
        // 1. query_view_page_prefer_store -> ViewQuery
        // 2. resolve_work_members_prefer_store -> ViewQuery
        // 3. resolve_similar_cluster_members_prefer_store -> ViewQuery
        // 4. execute_view_work(QueryPage) -> 1 state probe + 1 ViewQuery
        for _ in 0..5 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = [0u8; 4096];
            let n = stream.read(&mut buf).unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            if let Some(first_line) = req.lines().next()
                && let Some(path) = first_line.split_whitespace().nth(1)
            {
                server_paths.lock().unwrap().push(path.to_owned());
            }
            let body = r#"{"code":"unimplemented","message":"ViewQueryService not supported"}"#;
            let resp = format!(
                "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        }
    });

    let remote_client = weft_core::client::Client::http(&format!("http://{addr}")).unwrap();
    let remote_lib = Library::new(remote_client, "ws-remote-g04");
    let spec = preset_spec("rated");

    // 1. `query_view_page_prefer_store` MUST fail closed with Unimplemented (NO client scan fallback!).
    let q_err = query_view_page_prefer_store(&remote_lib, &spec, ViewQueryRequest::default(), &[])
        .await
        .expect_err("remote Unimplemented MUST fail closed");
    assert_eq!(q_err.code, weft_core::ErrorCode::Unimplemented);

    // 2. `resolve_work_members_prefer_store` MUST fail closed with Unimplemented.
    let w_err =
        resolve_work_members_prefer_store(&remote_lib, "w-1", &ItemQueryScope::All, None, None)
            .await
            .expect_err("remote Unimplemented MUST fail closed");
    assert_eq!(w_err.code, weft_core::ErrorCode::Unimplemented);

    // 3. `resolve_similar_cluster_members_prefer_store` MUST fail closed with Unimplemented.
    let s_err = resolve_similar_cluster_members_prefer_store(
        &remote_lib,
        "c-1",
        &ItemQueryScope::All,
        None,
        None,
    )
    .await
    .expect_err("remote Unimplemented MUST fail closed");
    assert_eq!(s_err.code, weft_core::ErrorCode::Unimplemented);

    // 4. `execute_view_work` MUST surface `UiErrorCode::Unsupported`!
    let reply = execute_view_work(
        &remote_lib,
        ViewWork::QueryPage {
            session_id: "s-remote".into(),
            view_id: "rated".into(),
            generation: 1,
            spec: Box::new(spec),
            scope: ItemQueryScope::All,
            direction: PageRequestDirection::Initial,
            cursor: None,
            expected_read_version: None,
            limit: 64,
            display_fields: Vec::new(),
            directory_mount: None,
            directory_key: None,
            batch_member_ids: Vec::new(),
        },
    )
    .await;
    assert!(
        matches!(
            reply,
            ViewReply::Failed { ref error, .. } if error.code == UiErrorCode::Unsupported
        ),
        "expected ViewReply::Failed(Unsupported), got {reply:?}"
    );

    server_thread.join().unwrap();

    // Assert ZERO full-library `ListItems` / `QueryItems` requests were ever sent!
    let recorded = seen_paths.lock().unwrap();
    assert_eq!(recorded.len(), 5);
    assert_eq!(
        recorded.iter().filter(|p| p.contains("ViewQuery")).count(),
        4,
        "expected exactly 4 ViewQuery RPCs without fallback scans: {recorded:?}"
    );
    for path in recorded.iter() {
        assert!(
            !path.contains("ListItems") && !path.contains("QueryItems"),
            "unexpected fallback scan RPC path `{path}` — remote client MUST NEVER scan library items!"
        );
    }
}

#[tokio::test]
async fn live_custom_view_hides_source_column_and_executes_row_rating_action() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-custom-columns-actions").await;

    let (work_id, _, _) = seed_work_with_artifacts(
        &library,
        "Custom View Work",
        None,
        vec![SeededArtifactSpec {
            title: "art.jpg",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![("art.jpg", "image/jpeg", true, 4096)],
        }],
    )
    .await;

    // View A: explicitly shows `work.source`.
    let mut view_with_source = preset_spec("recent_imports");
    view_with_source.name = "With Source".into();
    view_with_source
        .presentation
        .fields
        .push(ViewFieldDisplay::new("work.source", FieldFormat::Badge));
    view_with_source.validate().unwrap();

    // View B: hides `work.source` from BOTH `fields` and `inspector`, and declares a row-level
    // quick-rate action (`work.rate` with input `"stars"`).
    let mut view_without_source = preset_spec("recent_imports");
    view_without_source.name = "Without Source + Quick Rate".into();
    view_without_source.presentation.fields = vec![
        ViewFieldDisplay::new("work.title", FieldFormat::Text),
        ViewFieldDisplay::new("work.rating100", FieldFormat::Rating),
        ViewFieldDisplay::new("work.mediaCount", FieldFormat::Number),
    ];
    view_without_source.presentation.inspector = vec!["work.latestImport".into()];
    view_without_source.actions = vec![
        trove_core::library::views::ViewActionSpec::new(
            "work.rate",
            trove_core::library::views::ActionScope::Row,
        )
        .with_input("stars"),
    ];
    view_without_source.validate().unwrap();

    let id_a = library
        .view_store()
        .create(new_id(), None, view_with_source, true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let id_b = library
        .view_store()
        .create(new_id(), None, view_without_source, true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    // Reopen BOTH views via LiveViewSession::start_by_ref!
    let sess_a = LiveViewSession::start_by_ref("s-a", &id_a, library.clone())
        .await
        .unwrap();
    let sess_b = LiveViewSession::start_by_ref("s-b", &id_b, library.clone())
        .await
        .unwrap();
    let mut upd_a = sess_a.updates();
    let mut upd_b = sess_b.updates();

    for s in [&sess_a, &sess_b] {
        s.dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    }
    let snap_a = wait_until(&mut upd_a, |s| {
        s.phase == ViewPhase::Ready && !s.rows.is_empty()
    })
    .await;
    let snap_b = wait_until(&mut upd_b, |s| {
        s.phase == ViewPhase::Ready && !s.rows.is_empty()
    })
    .await;

    // View A includes `work.source` in columns, fields, and subtitle.
    assert!(
        snap_a
            .list_columns
            .visible_columns
            .iter()
            .any(|c| c.field_key == "work.source")
    );
    assert!(snap_a.rows[0].fields.iter().any(|f| f.key == "work.source"));
    assert_eq!(snap_a.rows[0].subtitle.as_deref(), Some("fixture"));

    // View B strictly HIDES `work.source` from columns, fields, AND subtitle!
    assert!(
        !snap_b
            .list_columns
            .visible_columns
            .iter()
            .any(|c| c.field_key == "work.source"),
        "custom view hiding work.source MUST NOT display work.source column"
    );
    assert!(
        !snap_b.rows[0].fields.iter().any(|f| f.key == "work.source"),
        "custom view hiding work.source MUST NOT project work.source row field"
    );
    assert_eq!(
        snap_b.rows[0].subtitle, None,
        "custom view hiding work.source MUST NOT leak source_provider via subtitle"
    );
    assert!(
        snap_b.rows[0]
            .available_actions
            .iter()
            .any(|a| a.key == "work.rate" && a.enabled)
    );

    // Execute View B's row-level `work.rate` action directly through LiveActionCenter!
    let ac = LiveActionCenter::start(library.clone()).unwrap();
    let mut ac_updates = ac.updates();
    let row_id = snap_b.rows[0].row_id.clone();
    ac.dispatch_view_row_action(
        &library,
        &snap_b,
        &row_id,
        "work.rate",
        "cmd-row-quick-rate",
        json!({ "stars": 4 }),
    )
    .await
    .unwrap();

    let ac_snap = wait_until(&mut ac_updates, |s| {
        s.commands
            .get("cmd-row-quick-rate")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let rec = ac_snap.commands.get("cmd-row-quick-rate").unwrap();
    let CommandStatus::Succeeded { receipt } = &rec.status else {
        panic!("expected Succeeded receipt");
    };
    assert_eq!(receipt.new_rating100, Some(80));
    assert!(receipt.undo_token.is_some());

    let persisted = library.get(work_id).await.unwrap();
    assert_eq!(
        persisted.properties.get(RATING100).and_then(|v| v.as_i64()),
        Some(80)
    );

    ac.close().await.unwrap();
    sess_a.close().await.unwrap();
    sess_b.close().await.unwrap();
}

#[tokio::test]
async fn live_view_editor_save_as_timeout_close_reopen_reconciles_strictly_one_view() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-save-as-reconcile").await;

    let base_spec = preset_spec("rated");
    let mut editor = rust_state::Store::new(ViewEditorSession::for_new_spec(
        base_spec,
        EditorPermissions::full_local(),
    ));

    // Step 1: User triggers Save-As -> generates Work with `orig_cmd_id`.
    let orig_cmd_id = new_id();
    let save_as = editor.send(ViewEditorIntent::SaveAs {
        new_name: "Unique Timeout Copy".into(),
        command_id: Some(orig_cmd_id.clone()),
    });
    let (save_tid, first_work) = save_as
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: w @ ViewEditorWork::SaveAsView { .. },
            } => Some((*id, w.clone())),
            _ => None,
        })
        .expect("expected SaveAsView work");

    // Step 2: Server COMMITS the Save-As write, then transport drops the response (timeout)!
    let server_reply = execute_view_editor_work(&library, first_work).await;
    let first_created_id = match server_reply {
        ViewEditorReply::SavedAs { record, .. } => record.item_id,
        other => panic!("expected server SavedAs commit, got {other:?}"),
    };
    let _ = editor.receive(
        save_tid,
        ViewEditorReply::SaveFailed {
            error: UiError::new(UiErrorCode::OutcomeUnknown, "connection timed out"),
        },
    );

    // Step 3: User closes/cancels editor, then reopens and reconciles upon reconnect!
    // Reconciliation MUST emit read-only `ReconcileSaveAsReceipt` (NEVER auto-issuing `SaveAsView`).
    let _ = editor.send(ViewEditorIntent::Cancel);
    let _ = editor.send(ViewEditorIntent::Reopen);
    let reconcile = editor.send(ViewEditorIntent::ReconcilePendingSaveAs);
    let (rec_tid, receipt_work) = reconcile
        .step
        .effects
        .iter()
        .find_map(|e| match e {
            Effect::Run {
                id,
                work: w @ ViewEditorWork::ReconcileSaveAsReceipt { command_id, .. },
            } if command_id == &orig_cmd_id => Some((*id, w.clone())),
            _ => None,
        })
        .expect("ReconcilePendingSaveAs MUST issue receipt-only ReconcileSaveAsReceipt with exact original command_id");

    let reconciled_reply = execute_view_editor_work(&library, receipt_work).await;
    let reconciled_id = match &reconciled_reply {
        ViewEditorReply::SaveAsReceiptReconciled {
            outcome: trove_ui::SaveAsReconcileOutcome::ConfirmedApplied { record, .. },
            ..
        } => record.item_id.clone(),
        other => panic!("expected confirmed SaveAsReceiptReconciled, got {other:?}"),
    };
    assert_eq!(
        reconciled_id, first_created_id,
        "idempotent Save-As reconciliation MUST return the exact original view UUID"
    );

    let final_snap = editor.receive(rec_tid, reconciled_reply);
    assert!(final_snap.view.pending_save_as.is_none());

    // Strictly ONE view named "Unique Timeout Copy" exists in the library!
    let matching: Vec<_> = list_persisted_views(&library)
        .await
        .unwrap()
        .into_iter()
        .filter(|v| v.spec.name == "Unique Timeout Copy")
        .collect();
    assert_eq!(
        matching.len(),
        1,
        "timeout + close + reopen + reconcile MUST create strictly ONE view"
    );
    assert_eq!(matching[0].item_id, first_created_id);
}

#[tokio::test]
async fn live_row_rating_action_hidden_rating_column_preserves_undo_and_enforces_snapshot_occ() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-p0-hidden-rating-occ").await;

    fn mk_art<'a>(name: &'a str) -> Vec<SeededArtifactSpec<'a>> {
        vec![SeededArtifactSpec {
            title: name,
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![(name, "image/jpeg", true, 4096)],
        }]
    }

    let (work_id, _, _) =
        seed_work_with_artifacts(&library, "Hidden Rating Work", Some(79), mk_art("hr.jpg")).await;

    // Custom view HIDES `work.rating100` from BOTH `fields` and `inspector`, yet exposes row action `work.rate`!
    let mut custom_spec = preset_spec("recent_imports");
    custom_spec.name = "Hidden Rating Quick Rate".into();
    custom_spec.presentation.fields = vec![
        ViewFieldDisplay::new("work.title", FieldFormat::Text),
        ViewFieldDisplay::new("work.mediaCount", FieldFormat::Number),
    ];
    custom_spec.presentation.inspector = vec!["work.latestImport".into()];
    custom_spec.actions = vec![
        trove_core::library::views::ViewActionSpec::new(
            "work.rate",
            trove_core::library::views::ActionScope::Row,
        )
        .with_input("stars"),
    ];
    custom_spec.validate().unwrap();
    let view_id = library
        .view_store()
        .create(new_id(), None, custom_spec, true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    let sess = LiveViewSession::start_by_ref("s-hidden-rating", &view_id, library.clone())
        .await
        .unwrap();
    let mut updates = sess.updates();
    sess.dispatch(ViewIntent::RequestPage {
        direction: PageRequestDirection::Initial,
    })
    .await
    .unwrap();
    let snap = wait_until(&mut updates, |s| {
        s.phase == ViewPhase::Ready && !s.rows.is_empty()
    })
    .await;
    let row = &snap.rows[0];
    assert!(
        !row.fields.iter().any(|f| f.key == "work.rating100"),
        "visual fields MUST hide work.rating100"
    );
    assert_eq!(
        row.current_rating100(),
        Some(79),
        "authoritative row metadata MUST preserve persisted rating 79 even when column is hidden"
    );
    assert!(
        row.work_version.is_some(),
        "row MUST carry authoritative snapshot work_version for OCC"
    );

    // Part 1: Rate 79 -> 100 via row action, then Undo -> MUST restore 79 (NOT delete to None)!
    let ac = LiveActionCenter::start(library.clone()).unwrap();
    let mut ac_updates = ac.updates();
    ac.dispatch_view_row_action(
        &library,
        &snap,
        &row.row_id,
        "work.rate",
        "cmd-hidden-rate-100",
        json!({ "stars": 5 }),
    )
    .await
    .unwrap();
    let rated_snap = wait_until(&mut ac_updates, |s| {
        s.commands
            .get("cmd-hidden-rate-100")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let undo_tok = rated_snap
        .latest_undo
        .clone()
        .expect("undo token must be minted");
    assert_eq!(
        undo_tok.restore_rating100,
        Some(79),
        "Undo token MUST record persisted rating 79 even though rating column was hidden!"
    );

    ac.dispatch(ActionIntent::DispatchUndo {
        new_command_id: "cmd-hidden-undo".into(),
        undo_token: undo_tok,
    })
    .await
    .unwrap();
    let _ = wait_until(&mut ac_updates, |s| {
        s.commands
            .get("cmd-hidden-undo")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let after_undo_item = library.get(work_id.clone()).await.unwrap();
    assert_eq!(
        after_undo_item
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        Some(79),
        "Undo MUST restore 79, never clear to None!"
    );

    // Part 2: Refresh Peer A's snapshot at rating 79, then Peer B concurrently updates 79 -> 90.
    // Peer A triggers row-level rate action from its STALE snapshot -> MUST fail with OCC Conflict!
    sess.dispatch(ViewIntent::ApplyRefresh).await.unwrap();
    let stale_peer_a_snap = wait_until(&mut updates, |s| {
        s.phase == ViewPhase::Ready
            && s.rows.first().is_some_and(|r| {
                r.work_version != row.work_version && r.current_rating100() == Some(79)
            })
    })
    .await;
    let stale_row_id = stale_peer_a_snap.rows[0].row_id.clone();

    let peer_b_ver = library.state().await.unwrap().applied_version;
    library
        .catalog()
        .patch_work_metadata_with_command_id(
            &work_id,
            &WorkMetadataPatch::for_rating(RatingPatch::Set { value: 90 }),
            Some(peer_b_ver),
            None,
            Some(new_id()),
        )
        .await
        .unwrap();

    ac.dispatch_view_row_action(
        &library,
        &stale_peer_a_snap,
        &stale_row_id,
        "work.rate",
        "cmd-stale-peer-a",
        json!({ "stars": 2 }),
    )
    .await
    .unwrap();
    let conflict_snap = wait_until(&mut ac_updates, |s| {
        s.commands
            .get("cmd-stale-peer-a")
            .is_some_and(|r| matches!(r.status, CommandStatus::Failed { .. }))
    })
    .await;
    assert!(matches!(
        &conflict_snap.commands["cmd-stale-peer-a"].status,
        CommandStatus::Failed { error } if error.code == UiErrorCode::Conflict
    ));
    let final_item = library.get(work_id).await.unwrap();
    assert_eq!(
        final_item
            .properties
            .get(RATING100)
            .and_then(|v| v.as_i64()),
        Some(90),
        "stale row snapshot MUST fail with OCC Conflict and NEVER overwrite Peer B's rating 90!"
    );

    ac.close().await.unwrap();
    sess.close().await.unwrap();
}

#[tokio::test]
async fn live_view_editor_save_as_ledger_survives_full_session_teardown_and_recreation() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-editor-ledger").await;

    let base_spec = preset_spec("rated");
    let ledger = PendingSaveAsLedger::new();
    let orig_cmd_id = new_id();

    // 1. First LiveViewEditorSession commits Save-As on the server, simulates uncertain outcome /
    //    timeout, then COMPLETELY closes & drops the session!
    let editor1 = LiveViewEditorSession::start_new_with_ledger(
        base_spec.clone(),
        EditorPermissions::full_local(),
        library.clone(),
        ledger.clone(),
    )
    .unwrap();
    let mut copy_spec = base_spec.clone();
    copy_spec.name = "Ledger Reconciled Copy".into();
    copy_spec.mount = None;
    let first_reply = execute_view_editor_work(
        &library,
        ViewEditorWork::SaveAsView {
            command_id: orig_cmd_id.clone(),
            source_item_id: None,
            new_name: "Ledger Reconciled Copy".into(),
            spec: Box::new(copy_spec.clone()),
        },
    )
    .await;
    let first_created_id = match first_reply {
        ViewEditorReply::SavedAs { record, .. } => record.item_id,
        other => panic!("expected server SavedAs commit, got {other:?}"),
    };
    // Record the uncertain timed-out Save-As in the ledger, then shut down & drop editor1 completely!
    let ledger_key = PendingSaveAsKey::new(library.space().workspace_id.clone(), None);
    ledger.record(
        ledger_key.clone(),
        PendingSaveAsCommand {
            command_id: orig_cmd_id.clone(),
            source_item_id: None,
            new_name: "Ledger Reconciled Copy".into(),
            spec: copy_spec,
            awaiting_reconcile: true,
            reason: Some("timeout waiting for Save-As receipt".into()),
        },
    );
    editor1.close().await.unwrap();
    assert!(
        ledger.get(&ledger_key).is_some(),
        "ledger MUST retain uncertain Save-As command after full editor session teardown"
    );

    // Simulate process/runtime restart round-tripping the ledger through JSON persistence too!
    let persisted_json = ledger.to_json().unwrap();
    let restored_ledger = PendingSaveAsLedger::from_json(&persisted_json).unwrap();

    // 2. Construct a BRAND-NEW LiveViewEditorSession backed by the restored ledger ->
    //    auto-reconciles the exact original `command_id` upon open!
    let editor2 = LiveViewEditorSession::start_new_with_ledger(
        base_spec,
        EditorPermissions::full_local(),
        library.clone(),
        restored_ledger.clone(),
    )
    .unwrap();
    let mut updates2 = editor2.updates();
    let reconciled_snap = wait_until(&mut updates2, |s| {
        matches!(s.phase, ViewEditorPhase::Saved) && s.pending_save_as.is_none()
    })
    .await;
    assert_eq!(reconciled_snap.phase, ViewEditorPhase::Saved);
    assert!(
        restored_ledger.get(&ledger_key).is_none(),
        "confirmed reconciliation MUST clear ledger entry"
    );

    // Strictly ONE view exists in the library!
    let matching: Vec<_> = list_persisted_views(&library)
        .await
        .unwrap()
        .into_iter()
        .filter(|v| v.spec.name == "Ledger Reconciled Copy")
        .collect();
    assert_eq!(matching.len(), 1);
    assert_eq!(matching[0].item_id, first_created_id);

    editor2.close().await.unwrap();
}

#[tokio::test]
async fn live_sibling_views_rerandomize_propagates_definition_version_and_rejects_ambiguous_multilayer()
 {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "live-sibling-multilayer").await;

    let mut two_layer_spec = preset_spec("recent_imports");
    two_layer_spec.name = "Sibling Multi-Layer".into();
    two_layer_spec.query.groups = vec!["work.importDay".into()];
    two_layer_spec.query.orders = vec![
        ScopedOrder::random(Vec::<String>::new(), "sib-seed-1"),
        ScopedOrder::random(["work.importDay"], "sib-seed-2"),
    ];
    two_layer_spec.validate().unwrap();
    let view_id = library
        .view_store()
        .create(new_id(), None, two_layer_spec.clone(), true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    // 1. Direct persisted ReRandomizeView with `expected_version: None` MUST fail closed!
    let no_ver_reply = execute_view_work(
        &library,
        ViewWork::ReRandomizeView {
            session_id: "s-nover".into(),
            view_id: view_id.clone(),
            generation: 1,
            command_id: new_id(),
            spec: Box::new(two_layer_spec.clone()),
            order_index: 0,
            target_rule_key: None,
            target_scope: None,
            expected_seed: None,
            expected_version: None,
            new_seed: "must-not-write".into(),
            scope: ItemQueryScope::All,
            limit: 64,
            display_fields: Vec::new(),
        },
    )
    .await;
    assert!(matches!(
        no_ver_reply,
        ViewReply::ReRandomizeFailed { error, .. } if error.code == UiErrorCode::FailedPrecondition
    ));

    // 2. Open TWO sibling instances via `start_by_ref`!
    let inst_a = LiveViewSession::start_by_ref("sib-a", &view_id, library.clone())
        .await
        .unwrap();
    let inst_b = LiveViewSession::start_by_ref("sib-b", &view_id, library.clone())
        .await
        .unwrap();
    let mut upd_a = inst_a.updates();
    let mut upd_b = inst_b.updates();
    for s in [&inst_a, &inst_b] {
        s.dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    }
    let snap_a0 = wait_until(&mut upd_a, |s| {
        s.phase == ViewPhase::Empty || s.phase == ViewPhase::Ready
    })
    .await;
    let snap_b0 = wait_until(&mut upd_b, |s| {
        s.phase == ViewPhase::Empty || s.phase == ViewPhase::Ready
    })
    .await;
    assert!(snap_a0.definition_version.is_some());
    assert_eq!(snap_a0.definition_version, snap_b0.definition_version);

    // 3. Un-targeted `ReRandomizeRule` on a 2-layer view MUST fail closed without mutating!
    inst_a
        .dispatch(ViewIntent::ReRandomizeRule {
            command_id: "cmd-ambiguous".into(),
            rule_key: None,
            scope: None,
            order_index: None,
            new_seed: Some("ambiguous-seed".into()),
            expected_version: None,
        })
        .await
        .unwrap();
    // Verify persisted seeds are unchanged!
    let (still_rec, _) = read_consistent_view_record(&library, &view_id)
        .await
        .unwrap();
    assert_eq!(
        still_rec.spec.query.orders[0],
        ScopedOrder::random(Vec::<String>::new(), "sib-seed-1")
    );
    assert_eq!(
        still_rec.spec.query.orders[1],
        ScopedOrder::random(["work.importDay"], "sib-seed-2")
    );

    // 4. Instance A explicitly re-randomizes Layer 1 -> propagate to Instance B -> Instance B
    //    receives updated `definition_version` and immediately re-randomizes Layer 2 cleanly!
    let layer1 = snap_a0.random_order_rules[0].clone();
    inst_a
        .dispatch(ViewIntent::ReRandomizeRule {
            command_id: "cmd-sib-l1".into(),
            rule_key: Some(layer1.rule_key.clone()),
            scope: Some(layer1.scope.clone()),
            order_index: Some(layer1.order_index),
            new_seed: Some("sib-seed-1-v2".into()),
            expected_version: None,
        })
        .await
        .unwrap();
    let snap_a1 = wait_until(&mut upd_a, |s| {
        s.pending_actions.is_empty()
            && s.random_order_rules
                .iter()
                .any(|r| r.seed_fingerprint == random_seed_fingerprint("sib-seed-1-v2"))
    })
    .await;
    assert_ne!(snap_a1.definition_version, snap_a0.definition_version);

    let (rec_after_l1, ver_after_l1) = read_consistent_view_record(&library, &view_id)
        .await
        .unwrap();
    propagate_rerandomize_to_sibling_views_with_version(
        &[&inst_a, &inst_b],
        "sib-a",
        &view_id,
        &rec_after_l1.spec,
        Vec::new(),
        Some(ver_after_l1.clone()),
    )
    .await
    .unwrap();

    let snap_b1 = wait_until(&mut upd_b, |s| {
        s.definition_version.as_ref() == Some(&ver_after_l1)
    })
    .await;
    let layer2 = snap_b1
        .random_order_rules
        .iter()
        .find(|r| r.scope == vec!["work.importDay".to_owned()])
        .unwrap()
        .clone();

    // Instance B re-randomizes Layer 2 WITHOUT false OCC conflict!
    inst_b
        .dispatch(ViewIntent::ReRandomizeRule {
            command_id: "cmd-sib-l2".into(),
            rule_key: Some(layer2.rule_key.clone()),
            scope: Some(layer2.scope.clone()),
            order_index: Some(layer2.order_index),
            new_seed: Some("sib-seed-2-v2".into()),
            expected_version: None,
        })
        .await
        .unwrap();
    let _ = wait_until(&mut upd_b, |s| {
        s.pending_actions.is_empty()
            && s.random_order_rules
                .iter()
                .any(|r| r.seed_fingerprint == random_seed_fingerprint("sib-seed-2-v2"))
    })
    .await;

    let (final_rec, _) = read_consistent_view_record(&library, &view_id)
        .await
        .unwrap();
    assert_eq!(
        final_rec.spec.query.orders[0],
        ScopedOrder::random(Vec::<String>::new(), "sib-seed-1-v2")
    );
    assert_eq!(
        final_rec.spec.query.orders[1],
        ScopedOrder::random(["work.importDay"], "sib-seed-2-v2")
    );

    inst_a.close().await.unwrap();
    inst_b.close().await.unwrap();
}

#[tokio::test]
async fn live_column_mode_search_paginates_beyond_64_hits() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = open_local_library(&dir, "live-col-search-page2").await;

    // Seed 70 Works matching `"nebula"` (> 64 VIEW_PAGE_SIZE).
    for i in 0..70u32 {
        let mut muts = vec![ItemMutation::Create {
            temp_id: "w".into(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
            title: format!("Nebula Entry {i:03}"),
            properties: [(SOURCE_PROVIDER.into(), "fixture".into())].into(),
            file: None,
        }];
        let fname = format!("neb-{i:03}.jpg");
        let hash = blake3::hash(fname.as_bytes()).to_hex().to_string();
        muts.push(ItemMutation::Create {
            temp_id: "a".into(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
            title: fname.clone(),
            properties: [
                (MEDIA_KIND.into(), "image".into()),
                (MEDIA_MIME.into(), "image/jpeg".into()),
                (MEDIA_ROLE.into(), "primary".into()),
                (
                    TimeField::LatestImport.property().into(),
                    (DAY_TODAY_MS + i64::from(i)).into(),
                ),
            ]
            .into(),
            file: None,
        });
        muts.push(ItemMutation::Create {
            temp_id: "f".into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: fname,
            properties: Default::default(),
            file: Some(ItemFile {
                hash,
                size: 1024,
                media_type: "image/jpeg".into(),
            }),
        });
        muts.push(ItemMutation::Link {
            temp_id: "wa".into(),
            parent: ItemRef::Temp("w".into()),
            child: ItemRef::Temp("a".into()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
            order: ItemOrderTarget::End,
        });
        muts.push(ItemMutation::Link {
            temp_id: "af".into(),
            parent: ItemRef::Temp("a".into()),
            child: ItemRef::Temp("f".into()),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (CONFIRMED_PROPERTY.into(), true.into()),
                (IS_PREFERRED.into(), true.into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
        library.apply(new_id(), None, muts).await.unwrap();
    }
    warm_search_until_ready(&owner, library.space(), None)
        .await
        .unwrap();

    let (mount_def, mount_query) = similar_media_program().unwrap();
    let dir_spec = ViewSpec::for_mount("Similar Dir", mount_def, mount_query, Vec::new(), false);
    let session =
        LiveViewSession::start("s-col-search-p2", "similar-dir", dir_spec, library.clone())
            .unwrap();
    let mut updates = session.updates();
    session
        .dispatch(ViewIntent::SetLayout {
            layout: ViewLayout::Column,
        })
        .await
        .unwrap();
    session
        .dispatch(ViewIntent::UpdateSearchText {
            text: "Nebula".into(),
        })
        .await
        .unwrap();

    let page1 = wait_until(&mut updates, |s| {
        s.search.is_active && s.phase == ViewPhase::Ready && s.rows.len() == 64 && s.has_next
    })
    .await;
    assert_eq!(page1.layout, ViewLayout::Column);
    assert!(page1.column_navigator.as_ref().unwrap().columns[0].has_more);

    // Paginate search using `ColumnRequestPage` in Column mode -> page 2 MUST load all 70 hits!
    session
        .dispatch(ViewIntent::ColumnRequestPage { column_index: 0 })
        .await
        .unwrap();
    let page2 = wait_until(&mut updates, |s| s.rows.len() == 70 && !s.has_next).await;
    assert_eq!(
        page2.column_navigator.as_ref().unwrap().columns[0]
            .rows
            .len(),
        70
    );
    assert!(!page2.column_navigator.as_ref().unwrap().columns[0].has_more);

    session.close().await.unwrap();
}

#[tokio::test]
async fn live_rating_while_searching_keeps_hit_openable_and_page_2_paginatable() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = open_local_library(&dir, "live-rate-search-open-p2").await;

    let mut work_ids = Vec::new();
    for i in 0..70u32 {
        let mut muts = vec![ItemMutation::Create {
            temp_id: "w".into(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
            title: format!("Solstice Record {i:03}"),
            properties: [(SOURCE_PROVIDER.into(), "fixture".into())].into(),
            file: None,
        }];
        let fname = format!("sol-{i:03}.jpg");
        let hash = blake3::hash(fname.as_bytes()).to_hex().to_string();
        muts.push(ItemMutation::Create {
            temp_id: "a".into(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
            title: fname.clone(),
            properties: [
                (MEDIA_KIND.into(), "image".into()),
                (MEDIA_MIME.into(), "image/jpeg".into()),
                (MEDIA_ROLE.into(), "primary".into()),
                (
                    TimeField::LatestImport.property().into(),
                    (DAY_TODAY_MS + i64::from(i)).into(),
                ),
            ]
            .into(),
            file: None,
        });
        muts.push(ItemMutation::Create {
            temp_id: "f".into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: fname,
            properties: Default::default(),
            file: Some(ItemFile {
                hash,
                size: 2048,
                media_type: "image/jpeg".into(),
            }),
        });
        muts.push(ItemMutation::Link {
            temp_id: "wa".into(),
            parent: ItemRef::Temp("w".into()),
            child: ItemRef::Temp("a".into()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
            order: ItemOrderTarget::End,
        });
        muts.push(ItemMutation::Link {
            temp_id: "af".into(),
            parent: ItemRef::Temp("a".into()),
            child: ItemRef::Temp("f".into()),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (CONFIRMED_PROPERTY.into(), true.into()),
                (IS_PREFERRED.into(), true.into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
        let res = library.apply(new_id(), None, muts).await.unwrap();
        work_ids.push(res.created_items["w"].clone());
    }
    warm_search_until_ready(&owner, library.space(), None)
        .await
        .unwrap();

    let session = LiveViewSession::start(
        "s-rate-search",
        "rated",
        preset_spec("rated"),
        library.clone(),
    )
    .unwrap();
    let mut updates = session.updates();
    session
        .dispatch(ViewIntent::UpdateSearchText {
            text: "Solstice".into(),
        })
        .await
        .unwrap();
    let page1 = wait_until(&mut updates, |s| {
        s.search.is_active && s.phase == ViewPhase::Ready && s.rows.len() == 64 && s.has_next
    })
    .await;
    let page1_order: Vec<String> = page1.rows.iter().map(|r| r.row_id.clone()).collect();
    let target_row = page1
        .rows
        .iter()
        .find(|r| r.work_id.is_some())
        .unwrap()
        .clone();
    let target_work_id = target_row.work_id.clone().unwrap();
    session
        .dispatch(ViewIntent::Select {
            row_id: Some(target_row.row_id.clone()),
        })
        .await
        .unwrap();
    let _ = wait_until(&mut updates, |s| {
        s.selection.as_deref() == Some(target_row.row_id.as_str())
    })
    .await;

    // Rate hit W -> advances library head & search index version!
    let ac = LiveActionCenter::start(library.clone()).unwrap();
    let mut ac_updates = ac.updates();
    ac.dispatch_view_row_action(
        &library,
        &page1,
        &target_row.row_id,
        "work.rate",
        "cmd-search-rate",
        json!({ "stars": 5 }),
    )
    .await
    .unwrap();
    let ac_snap = wait_until(&mut ac_updates, |s| {
        s.commands
            .get("cmd-search-rate")
            .is_some_and(|r| matches!(r.status, CommandStatus::Succeeded { .. }))
    })
    .await;
    let confirmed_ver = match &ac_snap.commands["cmd-search-rate"].status {
        CommandStatus::Succeeded { receipt } => receipt.confirmed_version.clone(),
        _ => None,
    };
    propagate_work_rating_with_version_to_views(
        &[&session],
        &target_work_id,
        Some(100),
        confirmed_ver,
    )
    .await
    .unwrap();
    let rated = wait_until(&mut updates, |s| {
        s.rows
            .iter()
            .find(|r| r.row_id == target_row.row_id)
            .and_then(ViewRow::current_rating100)
            == Some(100)
    })
    .await;
    assert_search_rating(&rated, &target_row.row_id, Some(100));
    // Let search index catch up to the post-rating change_head so the original page-1 cursor is now stale!
    warm_search_until_ready(&owner, library.space(), None)
        .await
        .unwrap();

    // (a) Opening media on rated hit W MUST succeed cleanly (NO VersionChanged error!)
    session
        .dispatch(ViewIntent::OpenMedia {
            row_id: target_row.row_id.clone(),
            member_index: None,
        })
        .await
        .unwrap();
    let opened = wait_until(&mut updates, |s| {
        s.resolved_media.is_some() || s.media_error.is_some()
    })
    .await;
    assert!(
        opened.media_error.is_none(),
        "opening search hit after in-place rating must NOT fail: {:?}",
        opened.media_error
    );
    assert_eq!(
        opened.resolved_media.as_ref().unwrap().work_id.as_deref(),
        Some(target_work_id.as_str())
    );

    // (b) Requesting page 2 of search MUST seamlessly re-anchor & load the remaining 6 hits
    //     while preserving page-1 order and focus!
    session
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Next,
        })
        .await
        .unwrap();
    let page2 = wait_until(&mut updates, |s| s.rows.len() == 70 && !s.has_next).await;
    let first_64_after: Vec<String> = page2
        .rows
        .iter()
        .take(64)
        .map(|r| r.row_id.clone())
        .collect();
    assert_eq!(
        first_64_after, page1_order,
        "page-1 search order must remain identical after loading page 2"
    );
    assert_eq!(page2.selection.as_deref(), Some(target_row.row_id.as_str()));

    ac.close().await.unwrap();
    session.close().await.unwrap();
}

#[tokio::test]
async fn live_deep_directory_refresh_and_search_exit_after_library_mutation_uses_fresh_mount_generation()
 {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = open_local_library(&dir, "live-deep-dir-fresh-gen").await;

    let f1 = seed_sim_file(&library, "fresh-a.mp4", 900 * MIB, 95).await;
    let f2 = seed_sim_file(&library, "fresh-b.mp4", 700 * MIB, 80).await;
    let mut muts = vec![ItemMutation::Create {
        temp_id: "c".into(),
        kind: ItemContentKind::Metadata,
        types: vec![SIMILARITY_CLUSTER_TYPE.into()],
        title: "cluster-fresh-gen".into(),
        properties: [
            (SIM_TIER.into(), SIM_TIER_EXACT.into()),
            (SIM_SAVINGS_BAND.into(), SIM_SAVINGS_500MB_2GB.into()),
            (SIM_MEMBER_COUNT.into(), 2i64.into()),
            (
                SIM_RECLAIMABLE_BYTES.into(),
                i64::try_from(700 * MIB).unwrap().into(),
            ),
            (SIM_CLUSTER_KEY.into(), "cluster-fresh-gen".into()),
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

    let (w_other, _, _) = seed_work_with_artifacts(
        &library,
        "External Mutation Target",
        None,
        vec![SeededArtifactSpec {
            title: "ext.jpg",
            media_kind: "image",
            media_mime: "image/jpeg",
            page_ordinal: 1,
            latest_import_ms: Some(DAY_TODAY_MS),
            first_import_ms: Some(DAY_TODAY_MS),
            representations: vec![("ext.jpg", "image/jpeg", true, 4096)],
        }],
    )
    .await;
    warm_search_until_ready(&owner, library.space(), None)
        .await
        .unwrap();

    let (mount_def, mount_query) = similar_media_program().unwrap();
    let dir_spec = ViewSpec::for_mount("Similar Root", mount_def, mount_query, Vec::new(), false);
    let view_id = library
        .view_store()
        .create(new_id(), None, dir_spec.clone(), true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    let session =
        LiveViewSession::start("s-fresh-gen", view_id, dir_spec, library.clone()).unwrap();
    let mut updates = session.updates();
    session
        .dispatch(ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        })
        .await
        .unwrap();
    let root = wait_until(&mut updates, |s| {
        s.phase == ViewPhase::Ready && !s.rows.is_empty()
    })
    .await;
    session
        .dispatch(ViewIntent::ColumnSelectEntry {
            column_index: 0,
            row_id: root.rows[0].row_id.clone(),
        })
        .await
        .unwrap();
    let col1 = wait_until(&mut updates, |s| {
        s.column_navigator.as_ref().is_some_and(|n| {
            n.columns.len() == 2 && !n.columns[1].loading && !n.columns[1].rows.is_empty()
        })
    })
    .await;
    session
        .dispatch(ViewIntent::ColumnSelectEntry {
            column_index: 1,
            row_id: col1.column_navigator.as_ref().unwrap().columns[1].rows[0]
                .row_id
                .clone(),
        })
        .await
        .unwrap();
    let col2 = wait_until(&mut updates, |s| {
        s.column_navigator.as_ref().is_some_and(|n| {
            n.columns.len() == 3 && !n.columns[2].loading && n.columns[2].rows.len() == 2
        })
    })
    .await;
    let initial_read_head = col2.read_version.as_ref().unwrap().change_head;

    // Enter search, perform a library mutation advancing change_head, then ExitSearch!
    session
        .dispatch(ViewIntent::UpdateSearchText {
            text: "External Mutation".into(),
        })
        .await
        .unwrap();
    let _ = wait_until(&mut updates, |s| {
        s.search.is_active && s.phase == ViewPhase::Ready
    })
    .await;

    let ver = library.state().await.unwrap().applied_version;
    library
        .catalog()
        .patch_work_metadata_with_command_id(
            &w_other,
            &WorkMetadataPatch::for_rating(RatingPatch::Set { value: 100 }),
            Some(ver),
            None,
            Some(new_id()),
        )
        .await
        .unwrap();

    // Exiting search MUST open a fresh mount generation (NOT fail on stale mount generation)!
    session.dispatch(ViewIntent::ExitSearch).await.unwrap();
    let exited = wait_until(&mut updates, |s| {
        !s.search.is_active
            && matches!(
                s.phase,
                ViewPhase::Ready | ViewPhase::Error { .. } | ViewPhase::Stale
            )
    })
    .await;
    assert_eq!(
        exited.phase,
        ViewPhase::Ready,
        "deep directory exit-search refresh after library mutation MUST succeed with fresh mount generation"
    );
    assert_eq!(exited.rows.len(), 2);
    assert!(
        exited.read_version.as_ref().unwrap().change_head > initial_read_head,
        "mount generation must advance to post-mutation change_head"
    );

    session.close().await.unwrap();
}

#[tokio::test]
async fn live_search_sequence_opens_both_file_and_work_rows_when_file_hit_precedes_work_hit() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = open_local_library(&dir, "live-file-before-work-anchor").await;

    // Work title & 3rd member video filename BOTH match `"zephyr_anchor"` so search returns BOTH
    // `SearchKind::File` (video) and `SearchKind::Work` (w1)!
    let (w1, _, files) = seed_work_with_artifacts(
        &library,
        "zephyr_anchor collection",
        Some(60),
        vec![
            SeededArtifactSpec {
                title: "img_first.jpg",
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 1,
                latest_import_ms: Some(DAY_TODAY_MS),
                first_import_ms: Some(DAY_TODAY_MS),
                representations: vec![("img_first.jpg", "image/jpeg", true, 4096)],
            },
            SeededArtifactSpec {
                title: "zephyr_anchor_exact.mp4",
                media_kind: "video",
                media_mime: "video/mp4",
                page_ordinal: 2,
                latest_import_ms: Some(DAY_TODAY_MS),
                first_import_ms: Some(DAY_TODAY_MS),
                representations: vec![("zephyr_anchor_exact.mp4", "video/mp4", true, 65536)],
            },
        ],
    )
    .await;
    let img1_id = files[0].clone();
    let vid_id = files[1].clone();
    warm_search_until_ready(&owner, library.space(), None)
        .await
        .unwrap();

    // Open by `search:File:<vid_id>` -> anchors on member 1 (`vid_id`) with full Work sequence!
    let file_anchor = resolve_media_sequence_for_source(
        &library,
        "s-both",
        1,
        MediaSequenceSource::Search {
            query_text: "zephyr_anchor".into(),
            scope: ItemQueryScope::All,
        },
        Some(&format!("search:File:{vid_id}")),
        None,
        None,
        64,
    )
    .await
    .expect("file hit row must resolve cleanly");
    assert_eq!(file_anchor.member_index, 1);
    assert_eq!(
        file_anchor
            .window
            .sequence
            .get(file_anchor.group_index, file_anchor.member_index)
            .unwrap()
            .file_id,
        vid_id
    );

    // Open by `search:Work:<w1>` -> MUST ALSO resolve cleanly (even if File hit preceded Work hit)!
    let work_anchor = resolve_media_sequence_for_source(
        &library,
        "s-both",
        2,
        MediaSequenceSource::Search {
            query_text: "zephyr_anchor".into(),
            scope: ItemQueryScope::All,
        },
        Some(&format!("search:Work:{w1}")),
        None,
        None,
        64,
    )
    .await
    .expect("search:Work:<id> anchor MUST resolve even when file hit preceded work hit");
    assert_eq!(work_anchor.member_index, 0);
    assert_eq!(
        work_anchor
            .window
            .sequence
            .get(work_anchor.group_index, work_anchor.member_index)
            .unwrap()
            .file_id,
        img1_id
    );
}

#[tokio::test]
async fn live_remote_search_media_path_propagates_unsupported_without_swallowing() {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Mutex;

    fn encode_proto_bytes_field1(payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(payload.len() + 8);
        out.push(0x0a); // field 1, wire type 2 (length-delimited)
        let mut len = payload.len();
        loop {
            let mut byte = (len & 0x7f) as u8;
            len >>= 7;
            if len != 0 {
                byte |= 0x80;
            }
            out.push(byte);
            if len == 0 {
                break;
            }
        }
        out.extend_from_slice(payload);
        out
    }

    let synthetic_search_page = trove_core::library::catalog::search::SearchPage {
        version: trove_core::library::ItemReadVersion {
            epoch: "ep-1".into(),
            change_head: 7,
        },
        total: 1,
        hits: vec![SearchHit {
            kind: SearchKind::Work,
            item_id: "work-remote-1".into(),
            title: "Remote Work".into(),
            snippet: "Remote Work".into(),
            field: SearchField::Title,
            matched_as: SearchMatch::Exact,
        }],
        next: None,
    };
    let search_proto =
        encode_proto_bytes_field1(&serde_json::to_vec(&synthetic_search_page).unwrap());

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let seen_paths: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let server_paths = seen_paths.clone();

    // Expect strictly 4 RPCs total:
    // 1. try_hydrate_search_page_to_resident -> 1 state probe + 1 ResolveWorkMembers (unimplemented, NO retry!)
    // 2. resolve_media_sequence_for_source(Search) -> 1 CatalogSearch/Search (200) + 1 ResolveWorkMembers (unimplemented, NO retry!)
    let server_thread = std::thread::spawn(move || {
        for _ in 0..4 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = [0u8; 4096];
            let n = stream.read(&mut buf).unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            let path = req
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().nth(1))
                .unwrap_or("")
                .to_owned();
            server_paths.lock().unwrap().push(path.clone());

            if path.contains("CatalogSearch/Search") {
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/proto\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    search_proto.len()
                );
                let _ = stream.write_all(header.as_bytes());
                let _ = stream.write_all(&search_proto);
            } else {
                let body = r#"{"code":"unimplemented","message":"ViewQueryService not supported"}"#;
                let resp = format!(
                    "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes());
            }
            let _ = stream.flush();
        }
    });

    let remote_client = weft_core::client::Client::http(&format!("http://{addr}")).unwrap();
    let remote_lib = Library::new(remote_client, "ws-remote-search-g04");

    // 1. `try_hydrate_search_page_to_resident` MUST fail closed immediately with Unsupported!
    let hyd_err = try_hydrate_search_page_to_resident(
        &remote_lib,
        &ItemQueryScope::All,
        &synthetic_search_page,
        false,
    )
    .await
    .expect_err("remote Unimplemented in search hydration must NOT be swallowed");
    assert_eq!(hyd_err.code, UiErrorCode::Unsupported);

    // 2. `resolve_media_sequence_for_source(Search)` MUST fail closed immediately with Unsupported!
    let seq_err = resolve_media_sequence_for_source(
        &remote_lib,
        "s-remote-search",
        1,
        MediaSequenceSource::Search {
            query_text: "Remote".into(),
            scope: ItemQueryScope::All,
        },
        None,
        None,
        None,
        64,
    )
    .await
    .expect_err("remote Unimplemented in search media sequence must NOT be swallowed");
    assert_eq!(seq_err.code, UiErrorCode::Unsupported);

    server_thread.join().unwrap();

    // Verify strictly 1 ResolveWorkMembers per call (ZERO retries, ZERO ListItems/QueryItems scans!).
    let paths = seen_paths.lock().unwrap();
    assert_eq!(
        paths.len(),
        4,
        "expected strictly 4 RPCs (no retry on Unimplemented): {paths:?}"
    );
    assert!(
        paths.iter().filter(|p| p.contains("ViewQuery")).count() == 2,
        "must invoke ViewQuery strictly once per call without retrying Unimplemented: {paths:?}"
    );
    assert!(
        !paths
            .iter()
            .any(|p| p.contains("ListItems") || p.contains("QueryItems")),
        "must never fall back to library scan RPCs: {paths:?}"
    );
}

#[tokio::test]
async fn recent_imports_relocates_stale_list_cursor_before_gallery_continuation() {
    async fn insert(library: &Library, i: i64) -> String {
        let title = format!("scroll-{i}");
        seed_work_with_artifacts(
            library,
            &title,
            None,
            vec![SeededArtifactSpec {
                title: &title,
                media_kind: "image",
                media_mime: "image/jpeg",
                page_ordinal: 1,
                latest_import_ms: Some(DAY_TODAY_MS + i),
                first_import_ms: Some(DAY_TODAY_MS + i),
                representations: vec![("scroll.jpg", "orig", true, 1024)],
            }],
        )
        .await
        .0
    }
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "scroll-recovery").await;
    let mut expected = Vec::new();
    for i in 0..195 {
        expected.push(insert(&library, i).await);
    }
    expected.reverse();
    let mut store = rust_state::Store::new(ViewSession::new(
        "scroll",
        "recent_imports",
        preset_spec("recent_imports"),
    ));
    let mut failed = 0;
    let mut original = None;
    let mut snapshot = None;
    // Compare every published window, including the partial second page and fourth-page eviction.
    use PageRequestDirection::{Initial, Next, Relocate};
    use ViewIntent::{ColumnRequestPage, ColumnRequestPrevPage, RequestPage};
    for (intent, start, end) in [
        (RequestPage { direction: Initial }, 0, 64),
        (RequestPage { direction: Next }, 0, 125),
        (RequestPage { direction: Next }, 0, 189),
        (ColumnRequestPage { column_index: 0 }, 61, 195),
        (ColumnRequestPrevPage { column_index: 0 }, 0, 189),
    ] {
        let mut step = store.send(intent);
        assert!(!step.step.effects.is_empty());
        while !step.step.effects.is_empty() {
            let runs: Vec<_> = step
                .step
                .effects
                .iter()
                .filter_map(|effect| match effect {
                    Effect::Run { id, work } => Some((*id, work)),
                    Effect::Cancel { .. } => None,
                    other => panic!("unexpected effect: {other:?}"),
                })
                .collect();
            let [(id, work)] = runs.as_slice() else {
                panic!(
                    "expected a single page request, got {:?}",
                    step.step.effects
                );
            };
            let id = *id;
            let work = (*work).clone();
            if matches!(
                work,
                ViewWork::QueryPage {
                    direction: Relocate { .. },
                    ..
                }
            ) {
                let switched = store.send(ViewIntent::SetLayout {
                    layout: ViewLayout::Column,
                });
                assert_eq!(switched.view.rows.len(), 64);
                assert_eq!(switched.view.read_version, original);
                assert!(switched.view.column_navigator.unwrap().columns[0].loading);
            }
            let reply = execute_view_work(&library, work.clone()).await;
            if let ViewReply::Failed { error, .. } = &reply {
                assert_eq!(error.code, UiErrorCode::VersionChanged);
                failed += 1;
            }
            step = store.receive(id, reply);
            assert_eq!(step.view.phase, ViewPhase::Ready);
            assert!(step.view.resident_page_count <= MAX_RESIDENT_PAGES);
            if !step.step.effects.is_empty() {
                assert_eq!(step.view.rows.len(), 64);
                assert_eq!(step.view.read_version, original);
            }
        }
        let view = &step.view;
        if view.layout == ViewLayout::Column {
            let column = &view.column_navigator.as_ref().unwrap().columns[0];
            assert!(!column.loading);
            assert_eq!(column.rows, view.rows);
            assert_eq!(column.selection, view.selection);
            assert_eq!(column.anchor, view.anchor);
            assert_eq!(column.has_prev, view.has_previous);
            assert_eq!(column.has_more, view.has_next);
            assert_eq!(column.resident_page_count, view.resident_page_count);
        }
        assert_eq!(
            view.rows
                .iter()
                .map(|r| r.work_id.clone().unwrap())
                .collect::<Vec<_>>(),
            expected[start..end]
        );
        if end == 64 {
            original = view.read_version.clone();
            let _ = store.send(ViewIntent::Select {
                row_id: Some(view.rows[63].row_id.clone()),
            });
            let _ = store.send(ViewIntent::SetVisible {
                first_visible_row_id: Some(view.rows[54].row_id.clone()),
                visible_row_ids: view.rows[54..].iter().map(|r| r.row_id.clone()).collect(),
            });
            for i in 195..198 {
                insert(&library, i).await;
            }
            let state = library.state().await.unwrap();
            snapshot = Some(state.applied_version);
            let _ = store.send(ViewIntent::ExternalChangeObserved {
                new_version: trove_core::library::ItemReadVersion {
                    epoch: state.epoch,
                    change_head: state.change_head,
                },
            });
        } else {
            assert_ne!(view.read_version, original);
            assert!(view.rows.iter().all(|r| r.work_version == snapshot));
            assert!(matches!(
                view.refresh_notice,
                Some(RefreshNotice::NewItemsAvailable { .. })
            ));
            if end == 125 {
                assert_eq!(view.layout, ViewLayout::Column);
                let list = store.send(ViewIntent::SetLayout {
                    layout: ViewLayout::List,
                });
                assert_eq!(list.view.rows, view.rows);
                assert_eq!(list.view.read_version, view.read_version);
                let gallery = store.send(ViewIntent::SetLayout {
                    layout: ViewLayout::Gallery,
                });
                assert_eq!(gallery.view.phase, ViewPhase::Ready);
                assert_eq!(gallery.view.layout, ViewLayout::Gallery);
                assert_eq!(gallery.view.anchor.unwrap().row_id, view.rows[54].row_id);
                assert_eq!(gallery.view.selection.as_ref(), Some(&view.rows[63].row_id));
            } else if end == 189 && view.layout == ViewLayout::Gallery {
                let column = store.send(ViewIntent::SetLayout {
                    layout: ViewLayout::Column,
                });
                assert_eq!(column.view.layout, ViewLayout::Column);
                assert_eq!(column.view.rows, view.rows);
            }
        }
    }
    assert_eq!(failed, 1);
    assert!(
        store
            .send(ViewIntent::ApplyRefresh)
            .view
            .refresh_notice
            .is_none()
    );
}

#[tokio::test]
async fn live_directory_column_rebuilds_both_page_boundaries_after_import() {
    use PageRequestDirection::Initial;
    use ViewIntent::{ColumnRequestPage, ColumnRequestPrevPage, ColumnSelectEntry, RequestPage};

    async fn insert(library: &Library, year: &str, i: usize) {
        let name = format!("{year}-{i}.jpg");
        let parent = format!("imported-files/{year}");
        seed_located_work_file(
            library,
            &name,
            "local",
            DAY_TODAY_MS,
            None,
            (&name, "image/jpeg"),
            Some((&parent, &format!("{parent}/{name}"))),
        )
        .await;
    }

    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "column-import").await;
    for i in 0..10 {
        insert(&library, "2025", i).await;
    }
    create_stash_mount(&library).await;
    let mut store = rust_state::Store::new(ViewSession::new(
        "column-import",
        "imported-file",
        preset_spec("imported_file"),
    ));
    let _ = store.send(ViewIntent::SetLayout {
        layout: ViewLayout::Column,
    });
    let root = store.send(RequestPage { direction: Initial });
    let [Effect::Run { id, work }] = root.step.effects.as_slice() else {
        panic!()
    };
    let root = store.receive(*id, execute_view_work(&library, work.clone()).await);
    let parent = root
        .view
        .rows
        .iter()
        .find(|r| r.title == "2025")
        .unwrap()
        .row_id
        .clone();
    let open = store.send(ColumnSelectEntry {
        column_index: 0,
        row_id: parent.clone(),
    });
    let [Effect::Run { id, work }] = open.step.effects.as_slice() else {
        panic!()
    };
    assert_eq!(open.view.phase, ViewPhase::Loading);
    assert!(open.view.rows.is_empty());
    assert!(
        open.view.column_navigator.as_ref().unwrap().columns[0]
            .selection
            .is_some()
    );
    let ViewReply::ColumnPageLoaded { rows, .. } = execute_view_work(&library, work.clone()).await
    else {
        panic!()
    };
    let expected: Vec<_> = rows.into_iter().map(|r| r.row_id).collect();
    assert_eq!(expected.len(), 10);
    // Exercise the actual mount cursor with small pages and a deterministic mutation
    // between dispatch and execution, without polling a background import.
    let mut first = work.clone();
    let ViewWork::LoadColumnPage { limit, .. } = &mut first else {
        panic!()
    };
    *limit = 2;
    let loaded = store.receive(*id, execute_view_work(&library, first).await);
    assert_eq!(loaded.view.rows.len(), 2);
    let path = loaded.view.path;
    let next = || ColumnRequestPage { column_index: 1 };
    for (n, intent, start, end) in [
        (0, next(), 0, 4),
        (1, next(), 0, 6),
        (2, next(), 2, 8),
        (3, ColumnRequestPrevPage { column_index: 1 }, 0, 6),
        (4, next(), 2, 8),
    ] {
        if n == 1 {
            let _ = store.send(ColumnSelectEntry {
                column_index: 1,
                row_id: expected[3].clone(),
            });
        }
        let mut step = store.send(intent);
        let before = step.view.clone();
        let import = n == 2 || n == 3;
        if import {
            insert(&library, "2026", n).await;
        }
        let mut reads = 0;
        let mut invalidations = 0;
        while !step.step.effects.is_empty() {
            reads += 1;
            assert!(reads <= 12);
            let [Effect::Run { id, work }] = step.step.effects.as_slice() else {
                panic!()
            };
            let mut work = work.clone();
            match &mut work {
                ViewWork::QueryPage { limit, .. } | ViewWork::LoadColumnPage { limit, .. } => {
                    *limit = 2
                }
                _ => panic!(),
            }
            if n == 2 && reads == 3 {
                // Invalidate the replacement after its root was read.
                insert(&library, "2026", 10).await;
            }
            let reply = execute_view_work(&library, work).await;
            if let ViewReply::ColumnFailed { error, .. } | ViewReply::Failed { error, .. } = &reply
            {
                assert_eq!(error.code, UiErrorCode::VersionChanged);
                invalidations += 1;
            }
            step = store.receive(*id, reply);
            assert_eq!(step.view.phase, ViewPhase::Ready);
            if !step.step.effects.is_empty() {
                assert_eq!(step.view.rows, before.rows);
                assert_eq!(step.view.read_version, before.read_version);
                assert!(store.send(next()).step.effects.is_empty());
            }
        }
        assert_eq!(
            invalidations,
            match n {
                2 => 2,
                3 => 1,
                _ => 0,
            }
        );
        let view = step.view;
        assert_eq!(view.path, path);
        assert_eq!(
            view.read_version.unwrap().change_head,
            library.state().await.unwrap().change_head
        );
        let nav = view.column_navigator.unwrap();
        assert_eq!(nav.columns[0].selection.as_ref(), Some(&parent));
        assert_eq!(nav.columns[1].rows, view.rows);
        assert_eq!(nav.columns[1].has_prev, start > 0);
        assert_eq!(nav.columns[1].has_more, end < expected.len());
        assert_eq!(
            view.rows.into_iter().map(|r| r.row_id).collect::<Vec<_>>(),
            expected[start..end]
        );
        if n >= 1 {
            assert_eq!(nav.columns[1].selection.as_ref(), Some(&expected[3]));
            assert_eq!(nav.inspector_file.unwrap().row_id, expected[3]);
        }
    }
}

#[tokio::test]
async fn live_column_duplicate_titles_keep_distinct_keys_and_numbered_mount_names() {
    use trove_core::library::views::{
        MemberOpen, Node, Operation, ViewLookupRequest, ViewPageRequest,
        names::{NameTemplate, NameToken},
    };

    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_local_library(&dir, "column-titles").await;
    for file in ["one.jpg", "two.jpg"] {
        seed_located_work_file(
            &library,
            "Cafe\u{301}",
            "local",
            DAY_TODAY_MS,
            None,
            (file, "image/jpeg"),
            None,
        )
        .await;
    }
    let mut definition = presets::native();
    definition.identity.id = "trove:test:column_titles".into();
    definition.tree = Node {
        id: "test:works".into(),
        operation: Operation::Members {
            name: NameTemplate {
                tokens: vec![NameToken::Title],
                separator: " ".into(),
            },
            open: MemberOpen::Directory {
                next: Box::new(Node {
                    id: "test:files".into(),
                    operation: Operation::ExpandWork {
                        policy: presets::representations(),
                        name: NameTemplate {
                            tokens: vec![NameToken::WorkLeaf],
                            separator: " ".into(),
                        },
                    },
                }),
            },
        },
    };
    let matching = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let spec = ViewSpec::for_mount("Work titles", definition, matching, vec![], false);
    let views = library.view_store();
    let id = views
        .create(new_id(), None, spec.clone(), true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let mut store = rust_state::Store::new(ViewSession::new("titles", id.clone(), spec));
    let (plan, root) = views
        .open_mount_effective_root(id.clone(), None)
        .await
        .unwrap();
    let mut after = String::new();
    let mut names = Vec::new();
    for (index, intent) in [
        ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        },
        ViewIntent::ColumnRequestPage { column_index: 0 },
    ]
    .into_iter()
    .enumerate()
    {
        let step = store.send(intent);
        let [Effect::Run { id: task, work }] = step.step.effects.as_slice() else {
            panic!()
        };
        let mut work = work.clone();
        match &mut work {
            ViewWork::QueryPage { limit, .. } | ViewWork::LoadColumnPage { limit, .. } => {
                *limit = 1
            }
            _ => panic!(),
        }
        let view = store
            .receive(*task, execute_view_work(&library, work).await)
            .view;
        assert_eq!(view.rows.len(), index + 1);
        let row = &view.rows[index];
        assert_eq!(row.title, "Café");
        let binding = row.binding.as_ref().unwrap();
        if index == 1 {
            assert_ne!(view.rows[0].row_id, row.row_id);
            assert_ne!(
                view.rows[0].binding.as_ref().unwrap().directory_key,
                binding.directory_key
            );
            let selected = store.send(ViewIntent::ColumnSelectEntry {
                column_index: 0,
                row_id: row.row_id.clone(),
            });
            let columns = selected.view.column_navigator.unwrap().columns;
            assert_eq!(columns[0].selection.as_ref(), Some(&row.row_id));
            assert_eq!(columns[0].anchor.as_ref().unwrap().row_id, row.row_id);
            assert_eq!(columns[1].directory_key, binding.directory_key);
        }

        let page = views
            .page_mount(
                id.clone(),
                ViewPageRequest {
                    view: plan.definition.identity.clone(),
                    directory: root.clone(),
                    generation: Some(plan.generation.clone()),
                    after,
                    limit: 1,
                },
            )
            .await
            .unwrap();
        after = page.through;
        let entry = &page.entries[0];
        assert_eq!(binding.entry_identity.as_ref(), Some(&entry.identity));
        let cold = views
            .lookup_mount(
                id.clone(),
                ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: root.clone(),
                    generation: plan.generation.clone(),
                    name: entry.name.clone(),
                },
            )
            .await
            .unwrap();
        assert_eq!(cold.entry.as_ref(), Some(entry));
        names.push(entry.name.clone());
    }
    names.sort();
    assert_eq!(names, ["Café", "Café (2)"]);
}
