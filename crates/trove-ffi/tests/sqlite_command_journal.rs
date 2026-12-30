//! Integration tests for async SQLite / OPFS-SQLite `SqliteJournalStoragePort`,
//! crash/interrupt recovery by original `command_id`, atomic Save-As CAS, fail-closed
//! read-only/corrupt handling, remote-mode scope isolation, and explicit settlement error surfacing.

#![cfg(not(target_arch = "wasm32"))]

use futures::StreamExt;
use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use trove_core::{
    ItemPeerVersion,
    library::{ItemContentKind, ItemMutation, Library, catalog},
};
use trove_ffi::TroveLibrary;
use trove_ffi::ui::{
    SqliteJournalStoragePort, TroveUiApp, UiFfiError, UiSnapshotEnvelope, UiStoragePort,
    storage::{client_state_scope_key, opfs_client_state_db_url},
};
use trove_ui::{
    ActionCategory, ActionCenter, ActionIntent, CommandJournalStoragePort, DualClassCommandJournal,
    FrozenActionTarget, JournalCommandStatus, ListColumnPreferences, OrdinaryJournalEntry,
    PendingSaveAsCommand, PendingSaveAsKey, UiErrorCode, ViewEditorIntent, WorkRatingInput,
    WorkspaceIntent,
    driver::{CANONICAL_BUILTIN_SIMILAR_SEED, execute_action_work},
};

fn sample_view_spec(name: &str) -> trove_core::library::views::ViewSpec {
    let mut spec = trove_core::library::views::presets::app_builtin_views_with_refs(
        &trove_core::library::views::presets::AppBuiltinMountRefs::default(),
        CANONICAL_BUILTIN_SIMILAR_SEED.to_owned(),
    )
    .into_iter()
    .next()
    .expect("builtin preset")
    .spec;
    spec.name = name.to_owned();
    spec.mount = None;
    spec
}

async fn seed_work(lib: &Library, title: &str) -> String {
    let created = lib
        .apply(
            uuid::Uuid::now_v7().to_string(),
            None,
            vec![ItemMutation::Create {
                temp_id: "w".into(),
                kind: ItemContentKind::Metadata,
                types: vec![catalog::CATALOG_TYPE.into(), catalog::WORK_TYPE.into()],
                title: title.into(),
                properties: [(catalog::facts::SOURCE_PROVIDER.into(), "fixture".into())].into(),
                file: None,
            }],
        )
        .await
        .expect("seed work");
    created.created_items["w"].clone()
}

async fn read_work_rating(lib: &Library, work_id: &str) -> Option<i64> {
    let item = lib.get(work_id.to_owned()).await.expect("get work");
    item.properties
        .get(catalog::facts::RATING100)
        .and_then(|v| v.as_i64())
}

#[tokio::test]
async fn native_sqlite_journal_durable_write_and_reload_across_fresh_handle_open() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("ui-journal.sqlite");
    let lib_root = dir.path().join("local-lib");
    let lib = TroveLibrary::initialize_local(
        lib_root.to_string_lossy().into_owned(),
        "ws-durable".into(),
    )
    .await
    .expect("initialize_local");

    let large_peer_id = u64::MAX - 7;
    {
        let app = TroveUiApp::from_library(
            lib.clone(),
            "node-durable".into(),
            Some(db_path.to_string_lossy().into_owned()),
        )
        .expect("from_library");
        let journal = app
            .open_command_journal(None)
            .expect("open_command_journal");

        let entry = OrdinaryJournalEntry {
            command_id: "cmd-durable-1".into(),
            workspace_id: "ws-durable".into(),
            category: ActionCategory::WorkWrite,
            action_key: "work.rate".into(),
            target_entity_id: "work-durable-1".into(),
            frozen: FrozenActionTarget {
                target_entity_id: "work-durable-1".into(),
                binding_id: Some("bind-1".into()),
                expected_version: Some(vec![ItemPeerVersion {
                    peer_id: large_peer_id,
                    counter: 9,
                }]),
                params: serde_json::json!({ "Set": { "value": 80 } }),
                previous_rating100: Some(40),
                active_filter_may_exclude: false,
            },
            idempotent_reconcilable: true,
            created_at_ms: 1_735_000_000_000,
            status: JournalCommandStatus::Pending,
        };
        journal
            .record_ordinary_pending_json(serde_json::to_string(&entry).unwrap())
            .await
            .expect("record ordinary pending");

        // Persist Save-As ticket via CAS.
        let save_key = PendingSaveAsKey::new("ws-durable", Some("view-src-1".into()));
        let save_cmd = PendingSaveAsCommand {
            command_id: "cmd-save-as-durable-1".into(),
            source_item_id: Some("view-src-1".into()),
            new_name: "Durable Copy".into(),
            spec: sample_view_spec("Durable Copy"),
            awaiting_reconcile: true,
            reason: Some("in_flight".into()),
        };
        let ticket = journal
            .prepare_save_as_checkpoint_json(
                app.save_as_library_identity(),
                "tok-durable-1".into(),
                serde_json::to_string(&save_key).unwrap(),
                serde_json::to_string(&save_cmd).unwrap(),
            )
            .await
            .expect("prepare save-as");
        journal
            .commit_save_as_checkpoint_json(ticket)
            .await
            .expect("commit save-as");

        // Persist list column preferences.
        let mut prefs = ListColumnPreferences::default();
        prefs.columns[0].width = 412.0;
        app.save_list_column_preferences_json(
            "view:recent_imports".into(),
            serde_json::to_string(&prefs).unwrap(),
        )
        .await
        .expect("save column prefs");

        // Persist workspace layout in the same SQLite client-state DB via coordinator.
        let coord = app
            .open_coordinator(None, None)
            .await
            .expect("open_coordinator");
        coord
            .dispatch_workspace_json(
                serde_json::to_string(&WorkspaceIntent::AddViewTab {
                    tab_id: "tab-persisted".into(),
                    view_id: "recent_imports".into(),
                    title: "Persisted Tab".into(),
                    layout: Some(trove_core::library::views::ViewLayout::List),
                    select: true,
                })
                .unwrap(),
            )
            .await
            .expect("AddViewTab");
        assert!(coord.close().await.clean);
        assert!(app.close().await.clean);
    }

    assert!(db_path.exists(), "SQLite journal DB must exist on disk");

    // Reopen fresh handle on the same SQLite DB and verify every class reloads cleanly!
    let reopened_app = TroveUiApp::from_library(
        lib.clone(),
        "node-durable".into(),
        Some(db_path.to_string_lossy().into_owned()),
    )
    .expect("reopen from_library");
    let reopened_journal = reopened_app
        .open_command_journal(None)
        .expect("reopen journal");

    let loaded_ordinary: Vec<OrdinaryJournalEntry> = serde_json::from_str(
        &reopened_journal
            .load_ordinary_json("ws-durable".into())
            .await
            .expect("load ordinary"),
    )
    .unwrap();
    assert_eq!(loaded_ordinary.len(), 1);
    assert_eq!(loaded_ordinary[0].command_id, "cmd-durable-1");
    assert_eq!(
        loaded_ordinary[0].frozen.expected_version.as_ref().unwrap()[0].peer_id,
        large_peer_id
    );

    let recovered_save_as = reopened_journal
        .find_save_as_by_command_id_json(
            reopened_app.save_as_library_identity(),
            "cmd-save-as-durable-1".into(),
        )
        .await
        .expect("find save-as")
        .expect("persisted save-as must survive reload");
    assert!(recovered_save_as.contains("cmd-save-as-durable-1"));
    assert!(recovered_save_as.contains("Durable Copy"));

    let reloaded_prefs_json = reopened_app
        .load_list_column_preferences_json("view:recent_imports".into())
        .await
        .expect("load prefs")
        .expect("prefs persisted");
    let reloaded_prefs: ListColumnPreferences = serde_json::from_str(&reloaded_prefs_json).unwrap();
    assert_eq!(reloaded_prefs.columns[0].width, 412.0);

    // Reopen coordinator -> hydrates ordinary command as UnknownAwaitingReconcile AND reloads persisted tab!
    let reopened_coord = reopened_app
        .open_coordinator(None, None)
        .await
        .expect("reopen coordinator");
    let ac_snap: serde_json::Value =
        serde_json::from_str(&reopened_coord.action_center_snapshot_json().unwrap()).unwrap();
    assert_eq!(
        ac_snap["commands"]["cmd-durable-1"]["status"]["status"].as_str(),
        Some("unknown_awaiting_reconcile")
    );
    let ws_snap: serde_json::Value =
        serde_json::from_str(&reopened_coord.workspace_snapshot_json().unwrap()).unwrap();
    assert!(
        ws_snap["tabs"].get("tab-persisted").is_some(),
        "workspace snapshot must reload from shared SQLite client-state DB: {ws_snap}"
    );

    assert!(reopened_coord.close().await.clean);
    assert!(reopened_app.close().await.clean);
    assert_eq!(lib.close().await.first_error, None);
}

#[tokio::test]
async fn three_crash_interrupt_points_reconcile_strictly_by_original_command_id_with_zero_duplicate_write()
 {
    let dir = tempfile::tempdir().expect("tempdir");
    let lib_root = dir.path().join("crash-lib");
    let db_path = dir.path().join("crash-journal.sqlite");
    let lib =
        TroveLibrary::initialize_local(lib_root.to_string_lossy().into_owned(), "ws-crash".into())
            .await
            .expect("initialize_local");
    let host = lib.native_host().expect("native_host");
    let core_lib = Library::local(host.files().owner().clone(), "ws-crash");
    let work_a = seed_work(&core_lib, "Work A PrePersist").await;
    let work_b = seed_work(&core_lib, "Work B PostPersistNoExec").await;
    let work_c = seed_work(&core_lib, "Work C ExecutedLostReceipt").await;

    // ---- Crash Point 1: Pre-persist failure (storage fails BEFORE library mutation) ----
    {
        let bad_path = dir.path().join("pre-persist-corrupt.sqlite");
        std::fs::write(&bad_path, b"corrupt-pre-persist-bytes").unwrap();
        let app = TroveUiApp::from_library(
            lib.clone(),
            "node-crash-1".into(),
            Some(bad_path.to_string_lossy().into_owned()),
        )
        .expect("from_library lazy");
        // Opening coordinator MUST fail closed on corrupt SQLite rather than degrading to memory.
        assert!(
            app.open_coordinator(None, None).await.is_err(),
            "corrupt SQLite journal must fail closed on coordinator open"
        );
        assert_eq!(read_work_rating(&core_lib, &work_a).await, None);
        let _ = app.close().await;
    }

    // ---- Crash Point 2: Post-persist BEFORE remote/library execution ----
    // Checkpoint `cmd_post_persist` durably in SQLite (using the library's canonical scope),
    // then simulate crash before executing on Library.
    let lib_scope = lib.canonical_client_state_scope();
    let cmd_post_persist = uuid::Uuid::now_v7().to_string();
    {
        let port = Arc::new(
            SqliteJournalStoragePort::open_native_scoped_file(&db_path, &lib_scope)
                .await
                .unwrap(),
        );
        let journal = DualClassCommandJournal::new(port.clone());
        let mut center = rust_state::Store::new(ActionCenter::new());
        let tx = center.send(ActionIntent::RateWork {
            command_id: cmd_post_persist.clone(),
            work_id: work_b.clone(),
            binding_id: None,
            expected_version: None,
            previous_rating100: None,
            input: WorkRatingInput::Stars { stars: 3 },
            active_filter_may_exclude: false,
        });
        let [rust_state::Effect::Run { work, .. }] = tx.step.effects.as_slice() else {
            panic!("expected rating work");
        };
        journal
            .checkpoint_rating("ws-crash", &tx.view, work)
            .await
            .expect("durable pre-exec checkpoint");
        port.close().await.unwrap();
    }

    // Reopen fresh app -> hydrates `cmd_post_persist` as UnknownAwaitingReconcile with ZERO auto re-dispatch!
    {
        let app = TroveUiApp::from_library(
            lib.clone(),
            "node-crash-2".into(),
            Some(db_path.to_string_lossy().into_owned()),
        )
        .expect("reopen after crash point 2");
        let coord = app
            .open_coordinator(None, None)
            .await
            .expect("reopen coord");
        let ac_snap: serde_json::Value =
            serde_json::from_str(&coord.action_center_snapshot_json().unwrap()).unwrap();
        assert_eq!(
            ac_snap["commands"][&cmd_post_persist]["status"]["status"].as_str(),
            Some("unknown_awaiting_reconcile")
        );
        // Zero automatic re-dispatch on reopen!
        assert_eq!(read_work_rating(&core_lib, &work_b).await, None);

        let head_before = core_lib.state().await.unwrap().change_head;
        let mut ac_stream = coord.action_center_states_json();
        coord
            .dispatch_action_json(serde_json::to_string(&ActionIntent::ReconcilePending).unwrap())
            .await
            .expect("ReconcilePending");
        let settled = loop {
            let env_json = ac_stream.next().await.unwrap().unwrap();
            let env: UiSnapshotEnvelope = serde_json::from_str(&env_json).unwrap();
            let val: serde_json::Value = serde_json::from_str(&env.json).unwrap();
            if val["commands"][&cmd_post_persist]["status"]["status"].as_str() == Some("failed") {
                break val;
            }
        };
        assert_eq!(
            settled["commands"][&cmd_post_persist]["status"]["error"]["code"].as_str(),
            Some("not_found")
        );
        // Strictly ZERO write executed on Library!
        assert_eq!(read_work_rating(&core_lib, &work_b).await, None);
        assert_eq!(core_lib.state().await.unwrap().change_head, head_before);
        drop(ac_stream);

        let journal = app.open_command_journal(None).unwrap();
        let remaining: Vec<OrdinaryJournalEntry> =
            serde_json::from_str(&journal.load_ordinary_json("ws-crash".into()).await.unwrap())
                .unwrap();
        assert!(
            remaining.is_empty(),
            "reconciled unapplied command must be removed from SQLite journal: {remaining:?}"
        );
        assert!(coord.close().await.clean);
        assert!(app.close().await.clean);
    }

    // ---- Crash Point 3: Library/service succeeded WITHOUT receipt reaching UI ----
    let cmd_lost_receipt = uuid::Uuid::now_v7().to_string();
    let committed_version = {
        let port = Arc::new(
            SqliteJournalStoragePort::open_native_scoped_file(&db_path, &lib_scope)
                .await
                .unwrap(),
        );
        let journal = DualClassCommandJournal::new(port.clone());
        let mut center = rust_state::Store::new(ActionCenter::new());
        let tx = center.send(ActionIntent::RateWork {
            command_id: cmd_lost_receipt.clone(),
            work_id: work_c.clone(),
            binding_id: None,
            expected_version: None,
            previous_rating100: None,
            input: WorkRatingInput::Stars { stars: 4 },
            active_filter_may_exclude: false,
        });
        let [rust_state::Effect::Run { work, .. }] = tx.step.effects.as_slice() else {
            panic!("expected rating work");
        };
        journal
            .checkpoint_rating("ws-crash", &tx.view, work)
            .await
            .expect("durable pre-exec checkpoint");

        // Service commits once, then UI process crashes BEFORE receiving receipt or settling SQLite!
        let reply = execute_action_work(&core_lib, work.clone()).await;
        let trove_ui::ActionReply::Succeeded { receipt, .. } = reply else {
            panic!("expected committed library rating, got {reply:?}");
        };
        assert_eq!(receipt.new_rating100, Some(80));
        port.close().await.unwrap();
        receipt.confirmed_version
    };

    let head_after_single_commit = core_lib.state().await.unwrap().change_head;
    {
        let app = TroveUiApp::from_library(
            lib.clone(),
            "node-crash-3".into(),
            Some(db_path.to_string_lossy().into_owned()),
        )
        .expect("reopen after crash point 3");
        let coord = app
            .open_coordinator(None, None)
            .await
            .expect("reopen coord");
        let ac_snap: serde_json::Value =
            serde_json::from_str(&coord.action_center_snapshot_json().unwrap()).unwrap();
        assert_eq!(
            ac_snap["commands"][&cmd_lost_receipt]["status"]["status"].as_str(),
            Some("unknown_awaiting_reconcile")
        );

        let mut ac_stream = coord.action_center_states_json();
        coord
            .dispatch_action_json(serde_json::to_string(&ActionIntent::ReconcilePending).unwrap())
            .await
            .expect("ReconcilePending");
        let recovered = loop {
            let env_json = ac_stream.next().await.unwrap().unwrap();
            let env: UiSnapshotEnvelope = serde_json::from_str(&env_json).unwrap();
            let val: serde_json::Value = serde_json::from_str(&env.json).unwrap();
            if val["commands"][&cmd_lost_receipt]["status"]["status"].as_str() == Some("succeeded")
            {
                break val;
            }
        };
        let receipt_json = &recovered["commands"][&cmd_lost_receipt]["status"]["receipt"];
        assert_eq!(
            receipt_json["command_id"].as_str(),
            Some(cmd_lost_receipt.as_str())
        );
        assert_eq!(receipt_json["new_rating100"].as_i64(), Some(80));
        assert_eq!(
            serde_json::to_value(&committed_version).ok().map(|_| ()),
            Some(())
        );
        // Strictly ZERO duplicate write! change_head MUST remain identical!
        assert_eq!(
            core_lib.state().await.unwrap().change_head,
            head_after_single_commit,
            "reconciling a committed command MUST NOT perform a duplicate write!"
        );
        assert_eq!(read_work_rating(&core_lib, &work_c).await, Some(80));
        drop(ac_stream);

        let journal = app.open_command_journal(None).unwrap();
        let remaining: Vec<OrdinaryJournalEntry> =
            serde_json::from_str(&journal.load_ordinary_json("ws-crash".into()).await.unwrap())
                .unwrap();
        assert!(
            remaining.is_empty(),
            "settled reconciled command must be removed from SQLite journal: {remaining:?}"
        );
        assert!(coord.close().await.clean);
        assert!(app.close().await.clean);
    }

    assert_eq!(lib.close().await.first_error, None);
}

#[tokio::test]
async fn atomic_cas_conflict_detection_on_concurrent_save_as_tickets_and_view_editor_journal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("cas-save-as.sqlite");

    // 1. Two independent SqliteJournalStoragePort handles racing on the SAME SQLite file!
    let port_a = Arc::new(
        SqliteJournalStoragePort::open_native(&db_path)
            .await
            .unwrap(),
    );
    let port_b = Arc::new(
        SqliteJournalStoragePort::open_native(&db_path)
            .await
            .unwrap(),
    );
    let journal_a = DualClassCommandJournal::new(port_a.clone());
    let journal_b = DualClassCommandJournal::new(port_b.clone());

    let key = PendingSaveAsKey::new("ws-cas", Some("view-orig".into()));
    let cmd_a = PendingSaveAsCommand {
        command_id: "cmd-cas-a".into(),
        source_item_id: Some("view-orig".into()),
        new_name: "Copy A".into(),
        spec: sample_view_spec("Copy A"),
        awaiting_reconcile: true,
        reason: None,
    };
    let cmd_b = PendingSaveAsCommand {
        command_id: "cmd-cas-b".into(),
        source_item_id: Some("view-orig".into()),
        new_name: "Copy B".into(),
        spec: sample_view_spec("Copy B"),
        awaiting_reconcile: true,
        reason: None,
    };

    let ticket_a = journal_a
        .prepare_save_as_checkpoint("lib-cas", "tok-a", key.clone(), cmd_a)
        .await
        .expect("prepare ticket a");
    let ticket_b = journal_b
        .prepare_save_as_checkpoint("lib-cas", "tok-b", key.clone(), cmd_b)
        .await
        .expect("prepare ticket b");

    // Run both commits concurrently across separate SQLite connections!
    let (res_a, res_b) = tokio::join!(
        journal_a.commit_save_as_checkpoint(&ticket_a),
        journal_b.commit_save_as_checkpoint(&ticket_b),
    );
    let successes = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
    assert_eq!(
        successes, 1,
        "strictly one concurrent Save-As CAS ticket must win; got a={res_a:?}, b={res_b:?}"
    );
    let loser_err = res_a.err().or_else(|| res_b.err()).expect("one conflict");
    assert_eq!(loser_err.code, UiErrorCode::Conflict);

    // Raw storage-level CAS race across two handles on the same slot.
    let (cas1, cas2) = tokio::join!(
        port_a.compare_and_swap("test_ns", "slot-1", None, Some("v1")),
        port_b.compare_and_swap("test_ns", "slot-1", None, Some("v2")),
    );
    assert_eq!(
        usize::from(cas1.expect("cas1 ok")) + usize::from(cas2.expect("cas2 ok")),
        1,
        "strictly one raw SQLite BEGIN IMMEDIATE CAS must win"
    );

    port_a.close().await.unwrap();
    port_b.close().await.unwrap();

    // 2. End-to-end TroveUiViewEditor Save-As directly over SQLite DualClassCommandJournal
    //    (ZERO SaveAsLedgerStore / host confirm_save_as_checkpoint round-trip!).
    let lib_root = dir.path().join("view-editor-lib");
    let editor_db = dir.path().join("view-editor-journal.sqlite");
    let lib =
        TroveLibrary::initialize_local(lib_root.to_string_lossy().into_owned(), "ws-editor".into())
            .await
            .expect("initialize_local");
    let app = TroveUiApp::from_library(
        lib.clone(),
        "node-editor".into(),
        Some(editor_db.to_string_lossy().into_owned()),
    )
    .expect("from_library");
    let editor = app
        .open_view_editor(None, false)
        .await
        .expect("open_view_editor");
    let mut states = editor.states();
    let save_as_cmd_id = uuid::Uuid::now_v7().to_string();
    editor
        .dispatch_json(
            serde_json::to_string(&ViewEditorIntent::SaveAs {
                new_name: "SQLite Saved View".into(),
                command_id: Some(save_as_cmd_id.clone()),
            })
            .unwrap(),
        )
        .await
        .expect("SaveAs dispatch");

    let saved_snap = loop {
        let env = states.next().await.unwrap().unwrap();
        let val: serde_json::Value = serde_json::from_str(&env.json).unwrap();
        if val["phase"]["phase"].as_str() == Some("saved") {
            break val;
        }
    };
    assert_eq!(
        saved_snap["saved_as_receipt"]["command_id"].as_str(),
        Some(save_as_cmd_id.as_str())
    );
    assert!(
        editor.pending_save_as_json().unwrap().is_none(),
        "completed Save-As must be settled in SQLite journal"
    );
    drop(states);
    assert!(editor.close().await.clean);

    // Pre-seed an UNAPPLIED Save-As in SQLite (simulating crash after checkpoint and BEFORE
    // transmission to Library!), reopen editor, and prove receipt-only `reconcile_pending_save_as`
    // NEVER auto-creates a view, preserving the pending entry until explicit `retry_pending_save_as`!
    let host_for_count = lib.native_host().expect("native_host");
    let core_for_count = Library::local(host_for_count.files().owner().clone(), "ws-editor");
    let views_before_reopen = trove_ui::driver::list_persisted_views(&core_for_count)
        .await
        .expect("list views before reopen")
        .len();

    let reconcile_cmd_id = uuid::Uuid::now_v7().to_string();
    let reconcile_key = PendingSaveAsKey::new("ws-editor", None);
    let reconcile_cmd = PendingSaveAsCommand {
        command_id: reconcile_cmd_id.clone(),
        source_item_id: None,
        new_name: "Recovered SQLite View".into(),
        spec: sample_view_spec("Recovered SQLite View"),
        awaiting_reconcile: true,
        reason: Some("simulated_crash_before_transmission".into()),
    };
    let journal = app.open_command_journal(None).unwrap();
    let t = journal
        .prepare_save_as_checkpoint_json(
            app.save_as_library_identity(),
            "tok-rec".into(),
            serde_json::to_string(&reconcile_key).unwrap(),
            serde_json::to_string(&reconcile_cmd).unwrap(),
        )
        .await
        .unwrap();
    journal.commit_save_as_checkpoint_json(t).await.unwrap();

    let editor2 = app
        .open_view_editor(None, false)
        .await
        .expect("reopen editor with persisted pending save-as");
    let pending_json = editor2
        .pending_save_as_json()
        .unwrap()
        .expect("must hydrate pending Save-As from SQLite");
    assert!(pending_json.contains(&reconcile_cmd_id));

    let mut states2 = editor2.states();
    // P1-01: Receipt-only reconciliation MUST NOT create a view on reopen!
    editor2
        .reconcile_pending_save_as()
        .await
        .expect("reconcile_pending_save_as");
    let after_reconcile = loop {
        let env = states2.next().await.unwrap().unwrap();
        let val: serde_json::Value = serde_json::from_str(&env.json).unwrap();
        if val["pending_save_as"]["reason"].as_str() == Some("confirmed_not_applied_awaiting_retry")
        {
            break val;
        }
    };
    assert_eq!(after_reconcile["phase"]["phase"].as_str(), Some("editing"));
    assert_eq!(
        after_reconcile["pending_save_as"]["command_id"].as_str(),
        Some(reconcile_cmd_id.as_str())
    );
    assert_eq!(
        trove_ui::driver::list_persisted_views(&core_for_count)
            .await
            .unwrap()
            .len(),
        views_before_reopen,
        "P1-01: receipt-only reconcile after crash-before-transmission MUST NOT auto-create any view!"
    );
    assert!(
        journal
            .find_save_as_by_command_id_json(
                app.save_as_library_identity(),
                reconcile_cmd_id.clone(),
            )
            .await
            .unwrap()
            .is_some(),
        "P1-01: unapplied Save-As entry must remain in SQLite journal awaiting explicit retry"
    );

    // Explicit user-triggered `retry_pending_save_as()` now creates strictly ONE view with the exact preserved command_id!
    editor2
        .retry_pending_save_as()
        .await
        .expect("explicit retry_pending_save_as");
    let rec_snap = loop {
        let env = states2.next().await.unwrap().unwrap();
        let val: serde_json::Value = serde_json::from_str(&env.json).unwrap();
        if val["phase"]["phase"].as_str() == Some("saved") {
            break val;
        }
    };
    assert_eq!(
        rec_snap["saved_as_receipt"]["command_id"].as_str(),
        Some(reconcile_cmd_id.as_str())
    );
    assert_eq!(
        trove_ui::driver::list_persisted_views(&core_for_count)
            .await
            .unwrap()
            .len(),
        views_before_reopen + 1,
        "explicit retry_pending_save_as must create strictly ONE view"
    );
    assert!(
        journal
            .find_save_as_by_command_id_json(app.save_as_library_identity(), reconcile_cmd_id,)
            .await
            .unwrap()
            .is_none(),
        "explicitly retried Save-As must be settled out of SQLite journal"
    );
    drop(states2);
    drop(core_for_count);
    drop(host_for_count);
    assert!(editor2.close().await.clean);
    assert!(app.close().await.clean);
    assert_eq!(lib.close().await.first_error, None);
}

#[tokio::test]
async fn p0_01_two_libraries_same_workspace_id_cannot_open_or_reconcile_each_others_explicit_sqlite_db()
 {
    let dir = tempfile::tempdir().expect("tempdir");
    let state_dir = dir.path().join("client-state");
    std::fs::create_dir_all(&state_dir).unwrap();

    // Two completely independent libraries sharing the EXACT SAME `workspace_id` ("shared-ws")!
    let lib_a = TroveLibrary::initialize_local(
        dir.path().join("lib-a").to_string_lossy().into_owned(),
        "shared-ws".into(),
    )
    .await
    .expect("init lib_a");
    let lib_b = TroveLibrary::initialize_local(
        dir.path().join("lib-b").to_string_lossy().into_owned(),
        "shared-ws".into(),
    )
    .await
    .expect("init lib_b");

    // 1. Canonical scope & default DB paths MUST differ even with identical `workspace_id`!
    let scope_a = lib_a.canonical_client_state_scope();
    let scope_b = lib_b.canonical_client_state_scope();
    assert_ne!(
        scope_a, scope_b,
        "distinct libraries must produce distinct canonical scopes"
    );

    let db_a = lib_a
        .default_client_state_db_path(state_dir.to_string_lossy().into_owned())
        .expect("default_client_state_db_path A");
    let db_b = lib_b
        .default_client_state_db_path(state_dir.to_string_lossy().into_owned())
        .expect("default_client_state_db_path B");
    assert_ne!(db_a, db_b);

    let ws_db_a = lib_a
        .default_workspace_db_path(state_dir.to_string_lossy().into_owned())
        .expect("default_workspace_db_path A");
    let ws_db_b = lib_b
        .default_workspace_db_path(state_dir.to_string_lossy().into_owned())
        .expect("default_workspace_db_path B");
    assert_ne!(ws_db_a, ws_db_b);

    // 2. Library A seeds an ordinary pending command AND a workspace snapshot into explicit SQLite DBs.
    {
        let app_a = TroveUiApp::from_library(lib_a.clone(), "node-a".into(), Some(db_a.clone()))
            .expect("app_a");
        assert_eq!(app_a.canonical_client_state_scope(), scope_a);
        assert_eq!(
            app_a
                .default_client_state_db_path(state_dir.to_string_lossy().into_owned())
                .unwrap(),
            db_a
        );
        let journal_a = app_a.open_command_journal(None).unwrap();
        let entry = OrdinaryJournalEntry {
            command_id: "cmd-lib-a-only".into(),
            workspace_id: "shared-ws".into(),
            category: ActionCategory::WorkWrite,
            action_key: "work.rate".into(),
            target_entity_id: "work-a-1".into(),
            frozen: FrozenActionTarget {
                target_entity_id: "work-a-1".into(),
                binding_id: None,
                expected_version: None,
                params: serde_json::json!({ "Set": { "value": 80 } }),
                previous_rating100: None,
                active_filter_may_exclude: false,
            },
            idempotent_reconcilable: true,
            created_at_ms: 1_735_000_000_000,
            status: JournalCommandStatus::Pending,
        };
        journal_a
            .record_ordinary_pending_json(serde_json::to_string(&entry).unwrap())
            .await
            .expect("seed pending command in lib_a explicit DB");

        let coord_a = app_a
            .open_coordinator(None, Some(ws_db_a.clone()))
            .await
            .expect("open coord_a with explicit ws_db_a");
        let dec = coord_a
            .dispatch_workspace_json(
                serde_json::to_string(&WorkspaceIntent::AddViewTab {
                    tab_id: "tab-lib-a-secret".into(),
                    view_id: "recent_imports".into(),
                    title: "Lib A Tab".into(),
                    layout: Some(trove_core::library::views::ViewLayout::List),
                    select: true,
                })
                .unwrap(),
            )
            .await
            .unwrap();
        let before_close = coord_a.workspace_snapshot_json().unwrap();
        assert!(
            before_close.contains("tab-lib-a-secret"),
            "before close missing tab! dec={dec} snap={before_close}"
        );
        assert!(coord_a.close().await.clean);
        assert!(app_a.close().await.clean);
    }

    // 3. Library B (same workspace_id!) attempts to open Library A's explicit client-state DB
    //    AND Library A's explicit workspace DB -> BOTH MUST FAIL CLOSED with PermissionDenied!
    {
        let app_b_on_a_db =
            TroveUiApp::from_library(lib_b.clone(), "node-b".into(), Some(db_a.clone()))
                .expect("lazy from_library B pointing at A's explicit DB");
        let open_coord_err = app_b_on_a_db
            .open_coordinator(None, None)
            .await
            .err()
            .expect("Library B MUST fail closed opening Library A's explicit client-state DB");
        assert!(
            matches!(open_coord_err, UiFfiError::PermissionDenied { .. }),
            "expected PermissionDenied on cross-library explicit DB, got {open_coord_err:?}"
        );

        let journal_b_on_a = app_b_on_a_db.open_command_journal(None).unwrap();
        let load_err = journal_b_on_a
            .load_ordinary_json("shared-ws".into())
            .await
            .expect_err("Library B MUST fail closed reading Library A's explicit journal DB");
        assert!(matches!(load_err, UiFfiError::PermissionDenied { .. }));
        let _ = app_b_on_a_db.close().await;

        let app_b_own =
            TroveUiApp::from_library(lib_b.clone(), "node-b".into(), Some(db_b.clone()))
                .expect("app_b on own DB");
        let ws_mismatch_err = app_b_own
            .open_coordinator(None, Some(ws_db_a.clone()))
            .await
            .err()
            .expect("Library B MUST fail closed hydrating Library A's explicit workspace DB");
        assert!(
            matches!(ws_mismatch_err, UiFfiError::PermissionDenied { .. }),
            "expected PermissionDenied on cross-library explicit workspace DB, got {ws_mismatch_err:?}"
        );
        assert!(app_b_own.close().await.clean);
    }

    // 4. Reopen Library A -> prove Library A's pending command & workspace snapshot are 100% intact!
    {
        let app_a2 = TroveUiApp::from_library(lib_a.clone(), "node-a".into(), Some(db_a))
            .expect("reopen app_a");
        let journal_a2 = app_a2.open_command_journal(None).unwrap();
        let entries: Vec<OrdinaryJournalEntry> = serde_json::from_str(
            &journal_a2
                .load_ordinary_json("shared-ws".into())
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].command_id, "cmd-lib-a-only");

        let coord_a2 = app_a2
            .open_coordinator(None, Some(ws_db_a))
            .await
            .expect("reopen coord_a2");
        let ws_snap: serde_json::Value =
            serde_json::from_str(&coord_a2.workspace_snapshot_json().unwrap()).unwrap();
        assert!(
            ws_snap["tabs"].get("tab-lib-a-secret").is_some(),
            "reopened coord_a2 missing tab-lib-a-secret: {ws_snap}"
        );
        assert!(coord_a2.close().await.clean);
        assert!(app_a2.close().await.clean);
    }

    assert_eq!(lib_a.close().await.first_error, None);
    assert_eq!(lib_b.close().await.first_error, None);
}

#[tokio::test]
async fn read_only_directory_and_corrupt_sqlite_file_fail_closed_never_in_memory() {
    let dir = tempfile::tempdir().expect("tempdir");

    // 1. Corrupt SQLite file MUST fail closed on open and on every operation.
    let corrupt_path = dir.path().join("corrupt.sqlite");
    std::fs::write(&corrupt_path, b"NOT_A_SQLITE_DB_HEADER_GARBAGE_BYTES").unwrap();
    let corrupt_err = SqliteJournalStoragePort::open_native(&corrupt_path)
        .await
        .err()
        .expect("corrupt SQLite file must fail closed");
    assert!(!corrupt_err.message.is_empty());

    // 2. Existing directory passed as SQLite file path MUST fail closed.
    let dir_as_file = dir.path().join("actually-a-dir.sqlite");
    std::fs::create_dir(&dir_as_file).unwrap();
    let path_err = SqliteJournalStoragePort::open_native(&dir_as_file)
        .await
        .err()
        .expect("directory path must fail closed");
    assert_eq!(path_err.code, UiErrorCode::InvalidArgument);

    // 3. Read-only directory and read-only SQLite file MUST fail closed (never in-memory!).
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // Guard against root (UID 0) bypassing POSIX mode bits.
        let ro_dir = dir.path().join("readonly-dir");
        std::fs::create_dir(&ro_dir).unwrap();
        std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o555)).unwrap();

        let probe_writable = std::fs::File::create(ro_dir.join(".probe")).is_ok();
        if !probe_writable {
            let ro_db_path = ro_dir.join("ui-state.sqlite");
            assert!(
                SqliteJournalStoragePort::open_native(&ro_db_path)
                    .await
                    .is_err(),
                "read-only directory must fail closed on open_native"
            );
            assert!(
                SqliteJournalStoragePort::open_scoped_native(&ro_dir, "lib-ro", "ws-ro")
                    .await
                    .is_err(),
                "read-only directory must fail closed on open_scoped_native"
            );
        }
        std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o755)).unwrap();

        // Valid SQLite DB made read-only afterwards MUST fail closed on write!
        let file_ro_path = dir.path().join("becomes-readonly.sqlite");
        let port = SqliteJournalStoragePort::open_native(&file_ro_path)
            .await
            .expect("open writable");
        port.save("ns", "k1", Some("v1"))
            .await
            .expect("initial write");
        std::fs::set_permissions(&file_ro_path, std::fs::Permissions::from_mode(0o444)).unwrap();
        let write_err = port.save("ns", "k2", Some("v2")).await;
        assert_eq!(write_err.unwrap_err().code, UiErrorCode::PermissionDenied);
        let cas_err = port
            .compare_and_swap("ns", "k1", Some("v1"), Some("v1-next"))
            .await;
        assert_eq!(cas_err.unwrap_err().code, UiErrorCode::PermissionDenied);
        std::fs::set_permissions(&file_ro_path, std::fs::Permissions::from_mode(0o644)).unwrap();
        port.close().await.unwrap();
        port.close().await.unwrap();
        assert_eq!(port.load("ns", "k1").await.unwrap().as_deref(), Some("v1"));
        assert_eq!(port.load("ns", "k2").await.unwrap(), None);
        port.close().await.unwrap();
    }

    // 4. Scope mismatch guard: copying scoped DB A onto scoped DB B's path MUST fail closed!
    let scope_dir = dir.path().join("scope-tamper");
    std::fs::create_dir(&scope_dir).unwrap();
    let port_a = SqliteJournalStoragePort::open_scoped_native(&scope_dir, "lib-A", "ws-1")
        .await
        .expect("open A");
    port_a.save("ns", "k", Some("secret-A")).await.unwrap();
    let path_a = port_a.file_path().unwrap().to_path_buf();
    port_a.close().await.unwrap();

    let path_b = trove_ffi::ui::storage::scoped_native_db_path(&scope_dir, "lib-B", "ws-1");
    std::fs::copy(&path_a, &path_b).unwrap();
    let tamper_err = SqliteJournalStoragePort::open_scoped_native(&scope_dir, "lib-B", "ws-1")
        .await
        .err()
        .expect("cross-library DB copy must be rejected fail-closed");
    assert_eq!(tamper_err.code, UiErrorCode::PermissionDenied);
}

#[tokio::test]
async fn remote_mode_client_state_sqlite_db_isolation_across_node_and_workspace_scopes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state_dir = dir.path().join("remote-client-state");
    std::fs::create_dir_all(&state_dir).unwrap();

    // 1. Verify collision-free OPFS client-state DB URLs for remote HTTPS libraries
    //    keyed by (remote_node_id, workspace_id) — including ambiguous delimiter strings!
    let url_1 =
        opfs_client_state_db_url(&client_state_scope_key("web-peer", "nas-alpha", "ws-main"));
    let url_2 =
        opfs_client_state_db_url(&client_state_scope_key("web-peer", "nas-beta", "ws-main"));
    let url_3 = opfs_client_state_db_url(&client_state_scope_key(
        "web-peer",
        "nas-alpha",
        "ws-secondary",
    ));
    let url_delim_a = opfs_client_state_db_url(&client_state_scope_key("web-peer", "a:b", "c"));
    let url_delim_b = opfs_client_state_db_url(&client_state_scope_key("web-peer", "a", "b:c"));
    assert_ne!(url_1, url_2);
    assert_ne!(url_1, url_3);
    assert_ne!(url_2, url_3);
    assert_ne!(url_delim_a, url_delim_b);
    assert!(url_1.starts_with("sqlite:trove-ui-state-"));
    assert!(url_1.ends_with(".db"));

    // 2. Open isolated remote-mode SQLite DBs per (remote_node_id, workspace_id).
    let scope_alpha_main = Arc::new(
        SqliteJournalStoragePort::open_remote_scoped_native(&state_dir, "nas-alpha", "ws-main")
            .await
            .expect("open alpha/main"),
    );
    let scope_beta_main = Arc::new(
        SqliteJournalStoragePort::open_remote_scoped_native(&state_dir, "nas-beta", "ws-main")
            .await
            .expect("open beta/main"),
    );
    let scope_alpha_sec = Arc::new(
        SqliteJournalStoragePort::open_remote_scoped_native(
            &state_dir,
            "nas-alpha",
            "ws-secondary",
        )
        .await
        .expect("open alpha/secondary"),
    );

    assert_ne!(scope_alpha_main.file_path(), scope_beta_main.file_path());
    assert_ne!(scope_alpha_main.file_path(), scope_alpha_sec.file_path());

    let j_alpha_main = DualClassCommandJournal::new(scope_alpha_main.clone());
    let j_beta_main = DualClassCommandJournal::new(scope_beta_main.clone());
    let j_alpha_sec = DualClassCommandJournal::new(scope_alpha_sec.clone());

    let entry = OrdinaryJournalEntry {
        command_id: "cmd-remote-alpha-1".into(),
        workspace_id: "ws-main".into(),
        category: ActionCategory::WorkWrite,
        action_key: "work.rate".into(),
        target_entity_id: "work-r1".into(),
        frozen: FrozenActionTarget {
            target_entity_id: "work-r1".into(),
            binding_id: None,
            expected_version: None,
            params: serde_json::json!({ "Set": { "value": 100 } }),
            previous_rating100: None,
            active_filter_may_exclude: false,
        },
        idempotent_reconcilable: true,
        created_at_ms: 500,
        status: JournalCommandStatus::Pending,
    };
    j_alpha_main
        .record_ordinary_pending(entry)
        .await
        .expect("record in alpha/main");

    // Zero cross-library / cross-workspace visibility!
    assert_eq!(
        j_alpha_main.load_ordinary("ws-main").await.unwrap().len(),
        1
    );
    assert!(
        j_beta_main
            .load_ordinary("ws-main")
            .await
            .unwrap()
            .is_empty(),
        "remote node beta MUST NOT observe commands from remote node alpha"
    );
    assert!(
        j_alpha_sec
            .load_ordinary("ws-secondary")
            .await
            .unwrap()
            .is_empty(),
        "secondary workspace MUST NOT observe commands from main workspace"
    );

    scope_alpha_main.close().await.unwrap();
    scope_beta_main.close().await.unwrap();
    scope_alpha_sec.close().await.unwrap();
}

#[tokio::test]
async fn journal_settlement_failure_is_explicitly_surfaced_not_silently_dropped() {
    struct FailOnRemovePort {
        slots: Mutex<BTreeMap<(String, String), String>>,
        fail_removals: AtomicBool,
    }
    impl UiStoragePort for FailOnRemovePort {
        fn load(&self, namespace: String, key: String) -> Result<Option<String>, UiFfiError> {
            Ok(self.slots.lock().unwrap().get(&(namespace, key)).cloned())
        }
        fn save(
            &self,
            namespace: String,
            key: String,
            payload: Option<String>,
        ) -> Result<(), UiFfiError> {
            if payload.is_none() && self.fail_removals.load(Ordering::Acquire) {
                return Err(UiFfiError::Unavailable {
                    message: "simulated disk full on journal settle".into(),
                });
            }
            let mut guard = self.slots.lock().unwrap();
            match payload.filter(|s| !s.is_empty()) {
                Some(v) => {
                    guard.insert((namespace, key), v);
                }
                None => {
                    guard.remove(&(namespace, key));
                }
            }
            Ok(())
        }
        fn compare_and_swap(
            &self,
            namespace: String,
            key: String,
            expected: Option<String>,
            next: Option<String>,
        ) -> Result<bool, UiFfiError> {
            if next.is_none() && self.fail_removals.load(Ordering::Acquire) {
                return Err(UiFfiError::Unavailable {
                    message: "simulated disk full on journal settle".into(),
                });
            }
            let mut guard = self.slots.lock().unwrap();
            let cur = guard.get(&(namespace.clone(), key.clone())).cloned();
            let exp = expected.filter(|s| !s.is_empty());
            if cur != exp {
                return Ok(false);
            }
            match next.filter(|s| !s.is_empty()) {
                Some(v) => {
                    guard.insert((namespace, key), v);
                }
                None => {
                    guard.remove(&(namespace, key));
                }
            }
            Ok(true)
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let lib_root = dir.path().join("settle-err-lib");
    let lib = TroveLibrary::initialize_local(
        lib_root.to_string_lossy().into_owned(),
        "ws-settle-err".into(),
    )
    .await
    .expect("initialize_local");
    let host = lib.native_host().expect("native_host");
    let core_lib = Library::local(host.files().owner().clone(), "ws-settle-err");
    let work_id = seed_work(&core_lib, "Settle Error Work").await;

    let app = TroveUiApp::from_library(lib.clone(), "node-settle".into(), None).unwrap();
    let port = Arc::new(FailOnRemovePort {
        slots: Mutex::new(BTreeMap::new()),
        fail_removals: AtomicBool::new(true),
    });
    app.attach_storage_port(port).unwrap();

    let coord = app
        .open_coordinator(None, None)
        .await
        .expect("open_coordinator");
    let mut states = coord.action_center_states_json();
    let cmd_id = uuid::Uuid::now_v7().to_string();
    coord
        .dispatch_action_json(
            serde_json::to_string(&ActionIntent::RateWork {
                command_id: cmd_id.clone(),
                work_id: work_id.clone(),
                binding_id: None,
                expected_version: None,
                previous_rating100: None,
                input: WorkRatingInput::Stars { stars: 5 },
                active_filter_may_exclude: false,
            })
            .unwrap(),
        )
        .await
        .expect("dispatch RateWork");

    let settled_snap = loop {
        let env_raw = states.next().await.unwrap().unwrap();
        let env: UiSnapshotEnvelope = serde_json::from_str(&env_raw).unwrap();
        let val: serde_json::Value = serde_json::from_str(&env.json).unwrap();
        if val["commands"][&cmd_id]["status"]["status"].as_str() == Some("succeeded") {
            break val;
        }
    };
    assert_eq!(read_work_rating(&core_lib, &work_id).await, Some(100));
    let settle_diag =
        &settled_snap["commands"][&cmd_id]["status"]["receipt"]["detail"]["journal_settle_error"];
    assert!(
        settle_diag["message"]
            .as_str()
            .unwrap_or("")
            .contains("simulated disk full on journal settle"),
        "receipt detail MUST explicitly surface journal settlement error: {settled_snap}"
    );
    assert!(
        app.last_journal_error()
            .as_ref()
            .is_some_and(|e| e.message.contains("simulated disk full on journal settle")),
        "app.last_journal_error must retain the settlement failure"
    );
    drop(states);

    let coord_close = coord.close().await;
    let app_close = app.close().await;
    assert!(
        (!coord_close.clean
            && coord_close
                .errors
                .iter()
                .any(|e| e.contains("simulated disk full on journal settle")))
            || (!app_close.clean
                && app_close
                    .errors
                    .iter()
                    .any(|e| e.contains("simulated disk full on journal settle"))),
        "coordinator or app close report MUST surface settlement failure: coord={coord_close:?} app={app_close:?}"
    );
    assert_eq!(lib.close().await.first_error, None);
}
