use super::*;
use tracing::instrument::WithSubscriber;
use weft_host_logging::{ACTIVE_FILE, Logging};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refresh_progress_tracks_real_plans_pages_and_catalog_completion() {
    let h = Box::pin(NativeHarness::new()).await;
    let current = current_binding(&h.catalog, &h.mount_id).await;
    let ns = &h.namespace;
    let temp = tempfile::tempdir().unwrap();
    let logging = Logging::open(temp.path(), "trove::views=info").unwrap();
    let first = ns
        .page(&current, &current.plan.root, "", 1)
        .with_subscriber(logging.dispatch())
        .await
        .unwrap();
    assert!(first.has_more);
    let rest = ns
        .page(&current, &current.plan.root, &first.through, 128)
        .with_subscriber(logging.dispatch())
        .await
        .unwrap();
    assert!(!rest.has_more && !rest.entries.is_empty());
    h.library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(h.alpha_work_id.clone()),
                key: SOURCE_PROVIDER.into(),
                value: Some("beta".into()),
            }],
        )
        .await
        .unwrap();
    let snapshot = ns.pin(&current.plan, &h.space).await.unwrap().unwrap();
    let mut missing = current.clone();
    missing.generation_id = id();
    for binding in [&missing, &current] {
        let decision = snapshot
            .reader
            .plan_refresh(binding, &snapshot.input)
            .with_subscriber(logging.dispatch())
            .await
            .unwrap();
        if binding == &missing {
            assert!(matches!(decision, DerivedRefresh::Full(_)));
        } else {
            assert!(matches!(decision, DerivedRefresh::Partial { .. }));
        }
    }
    drop(snapshot);
    // One owner exceeds the path limit even when commits may span pages.
    let overflow = (0..=weft_storage::items::MAX_CHANGE_SUMMARY_NAMES)
        .map(|i| (format!("private-{i}"), serde_json::Value::Bool(true)))
        .collect();
    h.library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(h.gamma_work_id.clone()),
                key: EXT_PROPERTY.into(),
                value: Some(serde_json::Value::Object(overflow)),
            }],
        )
        .await
        .unwrap();
    let target = h.catalog.derived_input(&h.space).await.unwrap();
    assert_eq!(
        target.version.change_head - current.input.version.change_head,
        2
    );
    let DerivedRefresh::Full(plan) = ns
        .plan_refresh(&current, &target)
        .with_subscriber(logging.dispatch())
        .await
        .unwrap()
    else {
        panic!("missing summaries must force a full build")
    };
    let next = h
        .catalog
        .begin_derived(&h.mount_id, &h.request)
        .await
        .unwrap()
        .binding;
    let ready = Box::pin(h.catalog.complete_derived(&h.mount_id, &next, &plan))
        .with_subscriber(logging.dispatch())
        .await
        .unwrap();
    let updated = Box::pin(generation::install_generation(
        &h.catalog,
        ready,
        Some(h.root.stamp()),
    ))
    .await;
    let (_, tree) = Box::pin(snapshot_tree(
        &h.catalog,
        &h.mount_id,
        updated.occurrence_id,
        now_ns(),
    ))
    .await;
    assert!(
        tree.keys()
            .any(|path| path.starts_with("Beta/Creator A/") && path.ends_with(".mp4"))
    );
    assert!(matches!(
        ns.page(&current, &current.plan.root, &first.through, 128)
            .with_subscriber(logging.dispatch())
            .await,
        Err(CatalogError::StaleDirectory)
    ));

    let counts = logging.close().await.unwrap();
    assert_eq!((counts.oversized, counts.dropped), (0, 0));
    let output = std::fs::read_to_string(temp.path().join(ACTIVE_FILE)).unwrap();
    for secret in [
        "private-",
        "Creator A",
        "solo.mp4",
        &current.generation_id,
        &next.generation_id,
        &target.version.epoch,
        &h.request.boundary_id,
    ] {
        assert!(!output.contains(secret));
    }
    let events: Vec<_> = output
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["fields"].take())
        .collect();
    let plans: Vec<_> = events
        .iter()
        .filter(|e| e["operation"] == "derived_refresh")
        .collect();
    assert_eq!(plans[0]["reason"], "generation_unavailable");
    assert_eq!(plans[0]["pinned"], true);
    assert_eq!(plans[0]["changes_done"], 1);
    assert_eq!(plans[0]["changes_remaining"], 0);
    assert_eq!(plans[1]["decision"], "partial");
    assert_eq!(plans[2]["decision"], "full");
    assert_eq!(plans[2]["reason"], "summary_unavailable");
    assert_eq!(plans[2]["changes_done"], 1);
    assert_eq!(plans[2]["changes_remaining"], 1);
    assert!(
        events
            .iter()
            .any(|e| e["stage"] == "scan_changes" && e["changes_remaining"] == 2)
    );
    assert!(
        events
            .iter()
            .any(|e| e["stage"] == "prepare" && e["reason"] == "summary_unavailable")
    );
    let old = observation_key(&current.generation_id);
    let pages: Vec<_> = events
        .iter()
        .filter(|e| e["stage"] == "read_pages" && e["generation_key"] == old)
        .collect();
    assert_eq!(pages[0]["pages_done"], 1);
    assert_eq!(pages[0]["entries_done"], 1);
    assert_eq!(pages[0]["directory_entries_remaining"], rest.entries.len());
    assert_eq!(pages[1]["pages_done"], 2);
    assert_eq!(pages[1]["entries_done"], 1 + rest.entries.len());
    assert_eq!(pages[1]["directory_entries_remaining"], 0);
    assert!(pages[1].get("entries_remaining").is_none());
    let start = events
        .iter()
        .find(|e| {
            e["stage"] == "materialize"
                && e["generation_key"] == observation_key(&next.generation_id)
        })
        .unwrap();
    assert_eq!(start["pages_done"], 0);
    assert!(start.get("directory_entries_remaining").is_none());
    let ready = events.iter().find(|e| e["stage"] == "ready").unwrap();
    assert_eq!(ready["decision"], "Full");
    assert_eq!(ready["written_rows"], tree.len());
    assert_eq!(ready["entries_remaining"], 0);
    let failed = events.iter().find(|e| e["stage"] == "failed").unwrap();
    assert_eq!(failed["generation_key"], old);
    assert_eq!(failed["pages_done"], 2);
    assert!(failed.get("entries_remaining").is_none());
    h.close().await;
}

#[tokio::test]
async fn an_epoch_change_has_no_comparable_remaining_change_count() {
    let temp = tempfile::tempdir().unwrap();
    let logging = Logging::open(temp.path(), "trove::views=info").unwrap();
    let first = Owner::open("sqlite::memory:").await.unwrap();
    let second = Owner::open("sqlite::memory:").await.unwrap();
    let old = Library::local(first.clone(), "epoch");
    let new = Library::local(second.clone(), "epoch");
    old.catalog().initialize().await.unwrap();
    new.catalog().initialize().await.unwrap();
    let definition = presets::native();
    let views = Views::new(&old, presets::registry().unwrap(), vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let current = DerivedBinding {
        input: DerivedInputVersion {
            space: old.space(),
            version: (&old.state().await.unwrap()).into(),
        },
        plan: mount_plan(&plan, &plan.root).unwrap(),
        generation_id: id(),
    };
    let target = DerivedInputVersion {
        space: new.space(),
        version: (&new.state().await.unwrap()).into(),
    };
    assert_ne!(current.input.version.epoch, target.version.epoch);
    let ns = Namespace::new(second.clone());
    let result = ns
        .plan_refresh(&current, &target)
        .with_subscriber(logging.dispatch())
        .await
        .unwrap();
    assert!(matches!(result, DerivedRefresh::Full(_)));
    let counts = logging.close().await.unwrap();
    assert_eq!((counts.oversized, counts.dropped), (0, 0));
    let output = std::fs::read_to_string(temp.path().join(ACTIVE_FILE)).unwrap();
    let event = output
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap()["fields"].take())
        .find(|e| e["operation"] == "derived_refresh")
        .unwrap();
    assert_eq!(event["reason"], "epoch_changed");
    assert_eq!(event["changes_done"], 0);
    assert!(event.get("changes_remaining").is_none());
    first.close().await.unwrap();
    second.close().await.unwrap();
}
