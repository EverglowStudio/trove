use super::*;
use tokio::{io::AsyncWriteExt, net::UnixListener};

#[tokio::test]
async fn a_reaped_slot_claimed_by_an_update_does_not_exhaust_respawns() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let path = root.path().join("gate");
        let gate = UnixListener::bind(&path).unwrap();
        let host = Arc::new(Host::new());
        let registry = PluginRegistry::new(
            host.clone(),
            Arc::new(Logging::open(root.path().join("logs"), "off").unwrap()),
            Default::default(),
            Arc::new(|| 0),
            CancellationToken::new(),
        );
        let mut spec = RestartSpec::from_registration(&Registration::executable(
            "fixture",
            "v1",
            std::env::current_exe().unwrap(),
        ))
        .unwrap();
        spec.env.insert("CRASH_GATE".into(), path.into_os_string());
        spec.args = vec![
            "--exact".into(),
            "runtime::plugins::respawn_tests::executor_child".into(),
            "--ignored".into(),
        ];
        let first = registry.launch(spec.to_registration()).await.unwrap();
        registry.plugins.lock().await.current.insert(
            "fixture".into(),
            RegisteredPlugin {
                handle: first.clone(),
                restart_spec: Some(spec),
                uses_scratch: false,
                restart_count: 0,
                recent_restarts_ms: Default::default(),
                quarantine_failure: None,
                last_failure_label: None,
                detached_from_host: false,
                per_plugin_lock: Default::default(),
                active_respawn: None,
                browser_credentials: None,
                capture_account_policy: None,
                metadata: Default::default(),
            },
        );

        let limit = host.process_capacity().limit;
        let other_slots = host.reserve_processes(limit - 1).unwrap();
        assert!(matches!(
            host.reserve_processes(1),
            Err(weft_plugin_host::Error::Capacity)
        ));
        let (mut child, _) = gate.accept().await.unwrap();
        child.write_u8(42).await.unwrap();
        assert!(matches!(
            first.wait_exit().await,
            Err(weft_plugin_host::Error::Crashed(status)) if status.code() == Some(42)
        ));

        // The update wins the slot before Management observes the crash.
        let update = host.reserve_processes(1).unwrap();
        for _ in 0..=MAX_RESPAWNS_PER_WINDOW {
            assert!(matches!(
                registry.ensure_healthy_plugin("fixture").await,
                Err(Error::Plugin(weft_plugin_host::Error::Capacity))
            ));
        }
        {
            let table = registry.plugins.lock().await;
            let plugin = &table.current["fixture"];
            assert!(plugin.detached_from_host);
            assert!(plugin.quarantine_failure.is_none());
            assert!(plugin.recent_restarts_ms.is_empty());
            assert_eq!(plugin.restart_count, 0);
        }
        assert_eq!(host.process_capacity().reserved, limit);

        // One slot suffices for both waiters without advancing the budget clock.
        drop(update);
        let (current, pinned) = tokio::join!(
            registry.ensure_healthy_plugin("fixture"),
            registry.pinned("fixture", "v1"),
        );
        let current = current.unwrap();
        assert_ne!(first.manifest().instance_id, current.manifest().instance_id);
        assert_eq!(current.manifest(), pinned.unwrap().manifest());
        let status = registry.list().await;
        assert!(status.plugins[0].healthy);
        assert!(!status.plugins[0].quarantined);
        assert_eq!(status.plugins[0].restart_count, 1);
        assert_eq!(
            registry.plugins.lock().await.current["fixture"]
                .recent_restarts_ms
                .len(),
            1
        );
        let slots = host.process_capacity();
        assert_eq!((slots.resident, slots.reserved), (1, limit - 1));

        drop(other_slots);
        host.close().await.unwrap();
        registry.logging.close().await.unwrap();
    })
    .await
    .expect("capacity recovery must finish");
}
