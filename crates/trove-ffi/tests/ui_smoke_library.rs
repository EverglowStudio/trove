//! Native SQLite and live Rust drivers only. GUI evidence comes from the platform runners.
#![cfg(all(unix, feature = "ui-smoke"))]

use futures::StreamExt;
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use trove_core::library::{Library, catalog::facts::RATING100};
use trove_ffi::{LibraryError, LibraryLocation, TroveLibrary, library::smoke::seed_native};
use trove_ui::{
    action_center::{ActionIntent, CommandReceipt, CommandStatus, WorkRatingInput},
    driver::{LiveActionCenter, LiveViewSession},
    view_session::{SearchReadinessPhase, ViewIntent, ViewPhase, ViewRow},
};

const WORKSPACE: &str = "ui-smoke-sqlite";
const TARGET: &str = "Sunset 01";
const HITS: [&str; 3] = [TARGET, "Sunset 02", "Sunset 03"];
const DEADLINE: Duration = Duration::from_secs(10);

#[derive(Deserialize)]
struct Fixture {
    works: BTreeMap<String, String>,
}

#[tokio::test]
async fn seeding_requires_a_fresh_root_and_an_isolated_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("library");
    for workspace in [
        "local",
        "xui-smoke-test",
        "ui-smoke-",
        "ui-smoke-test/other",
    ] {
        assert_eq!(
            seed_native(root.to_str().unwrap().into(), workspace.into()).await,
            Err(LibraryError::InvalidInput)
        );
        assert!(!root.try_exists().unwrap());
    }
    assert_eq!(
        seed_native(dir.path().to_str().unwrap().into(), WORKSPACE.into()).await,
        Err(LibraryError::InvalidInput)
    );
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

async fn open(root: &str) -> (Arc<TroveLibrary>, Arc<Library>) {
    let app = TroveLibrary::open_existing(root.into(), WORKSPACE.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let owner = app.native_host().unwrap().files().owner();
    (app, Arc::new(Library::local(owner, WORKSPACE)))
}

async fn close(app: Arc<TroveLibrary>, core: Arc<Library>) {
    drop(core);
    let report = app.close().await;
    assert_eq!(report.first_error, None);
    assert!(report.cleanup_errors.is_empty());
    assert!(report.media_drained && report.cache_closed);
    assert!(report.client_local_drained && report.client_cleanup_acknowledged);
    assert_eq!(report.host_closed, Some(true));
}

async fn search(core: &Arc<Library>, fixture: &Fixture, rating: Option<i64>) -> ViewRow {
    let view = LiveViewSession::start_by_ref("smoke", "recent_imports", core.clone())
        .await
        .unwrap();
    let mut updates = view.updates();
    view.dispatch(ViewIntent::UpdateSearchText {
        text: "sunset".into(),
    })
    .await
    .unwrap();
    let snapshot = tokio::time::timeout(DEADLINE, async {
        while let Some(update) = updates.next().await {
            let s = update.unwrap().view;
            if s.search.is_active
                && s.search.query_text == "sunset"
                && s.phase == ViewPhase::Ready
                && s.search.readiness == SearchReadinessPhase::Ready
            {
                return s;
            }
            assert!(!matches!(
                s.phase,
                ViewPhase::Error { .. } | ViewPhase::PermissionDenied | ViewPhase::Closed
            ));
        }
        panic!("search stream ended before results were ready")
    })
    .await;
    drop(updates);
    view.close().await.unwrap();
    let snapshot = snapshot.expect("search did not reach Ready");
    assert_eq!(snapshot.total_rows, 3);
    assert!(!snapshot.has_previous && !snapshot.has_next);
    assert_eq!(snapshot.rows.len(), HITS.len());
    for title in HITS {
        let row = snapshot
            .rows
            .iter()
            .find(|row| row.title == title)
            .expect("missing search hit");
        assert_eq!(row.work_id.as_ref(), Some(&fixture.works[title]));
        assert!(row.work_version.is_some(), "unhydrated search hit");
        assert_eq!(
            row.current_rating100,
            if title == TARGET { rating } else { None }
        );
    }
    // Check the stored property separately, including the work excluded by the query.
    for (title, id) in &fixture.works {
        let item = core.get(id.clone()).await.unwrap();
        let stored = item
            .properties
            .get(RATING100)
            .map(|value| value.as_i64().unwrap());
        assert_eq!(stored, if title == TARGET { rating } else { None });
    }
    snapshot
        .rows
        .into_iter()
        .find(|row| row.title == TARGET)
        .unwrap()
}

async fn execute(
    core: &Arc<Library>,
    intent: ActionIntent,
    id: &str,
    work_id: &str,
) -> CommandReceipt {
    let actions = LiveActionCenter::start(core.clone()).unwrap();
    let mut updates = actions.updates();
    actions.dispatch(intent).await.unwrap();
    let result = tokio::time::timeout(DEADLINE, async {
        while let Some(update) = updates.next().await {
            let snapshot = update.unwrap().view;
            if let Some(record) = snapshot.commands.get(id) {
                assert_eq!(snapshot.commands.len(), 1);
                assert_eq!(record.target_entity_id, work_id);
                match &record.status {
                    CommandStatus::Queued | CommandStatus::Pending => continue,
                    status => return status.clone(),
                }
            }
        }
        panic!("action stream ended before a command outcome")
    })
    .await;
    drop(updates);
    actions.close().await.unwrap();
    let CommandStatus::Succeeded { receipt } = result.expect("command timeout") else {
        panic!("command did not succeed");
    };
    assert_eq!(receipt.command_id, id);
    assert!(
        receipt
            .confirmed_version
            .as_ref()
            .is_some_and(|v| !v.is_empty())
    );
    assert!(receipt.skipped_locked_fields.is_empty());
    *receipt
}

#[tokio::test]
async fn seed_once_search_rate_reopen_and_undo_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("library");
    let root = root.to_str().unwrap();
    let json = seed_native(root.into(), WORKSPACE.into()).await.unwrap();
    let fixture: Fixture = serde_json::from_str(&json).unwrap();
    assert_eq!(fixture.works.len(), 4);
    assert!(fixture.works.contains_key("Forest 01"));
    assert_eq!(fixture.works.values().collect::<BTreeSet<_>>().len(), 4);
    assert_eq!(
        seed_native(root.into(), WORKSPACE.into()).await,
        Err(LibraryError::InvalidInput)
    );

    let (app, core) = open(root).await;
    let row = search(&core, &fixture, None).await;
    let work_id = row.work_id.unwrap();
    let id = uuid::Uuid::now_v7().to_string();
    let rating = execute(
        &core,
        ActionIntent::RateWork {
            command_id: id.clone(),
            work_id: work_id.clone(),
            binding_id: row.binding.and_then(|binding| binding.binding_id),
            previous_rating100: row.current_rating100,
            expected_version: row.work_version,
            input: WorkRatingInput::Stars { stars: 4 },
            active_filter_may_exclude: false,
        },
        &id,
        &work_id,
    )
    .await;
    assert_eq!(rating.new_rating100, Some(80));
    assert!(!rating.rating_cleared);
    close(app, core).await;

    let (app, core) = open(root).await;
    search(&core, &fixture, Some(80)).await;

    // Retain the actual receipt in the test, without assuming the UI restores an undo stack.
    let undo_token = rating.undo_token.unwrap();
    assert_eq!(undo_token.original_command_id, id);
    assert_eq!(undo_token.work_id, work_id);
    assert_eq!(undo_token.restore_rating100, None);
    assert_eq!(
        Some(&undo_token.confirmed_version),
        rating.confirmed_version.as_ref()
    );
    let undo_id = uuid::Uuid::now_v7().to_string();
    let undone = execute(
        &core,
        ActionIntent::DispatchUndo {
            new_command_id: undo_id.clone(),
            undo_token,
        },
        &undo_id,
        &work_id,
    )
    .await;
    assert!(undone.rating_cleared);
    assert_eq!(undone.new_rating100, None);
    assert!(undone.undo_token.is_none());
    close(app, core).await;

    let (app, core) = open(root).await;
    search(&core, &fixture, None).await;
    close(app, core).await;
}
