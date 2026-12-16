#![cfg(unix)]

#[path = "plugin_residency_contract/fixture.rs"]
mod fixture;

use connectrpc::ErrorCode;
use fixture::{ID, Rig, describe, entered, release};
use std::{fs, path::Path, time::Duration};
use tokio::net::UnixListener;
use trove_management::{Error, PluginVersion, PluginVersions};

fn version(report: &PluginVersions, n: usize) -> &PluginVersion {
    let artifact = format!("v{n}");
    report
        .versions
        .iter()
        .find(|v| v.plugin_id == ID && v.artifact == artifact)
        .unwrap_or_else(|| panic!("lost {artifact}"))
}

fn occupancy(report: &PluginVersions, resident: u64, stored: u64, reclaimable: u64) {
    let c = &report.capacity;
    assert_eq!(c.limit, 64);
    assert_eq!((c.starting, c.exiting, c.reserved), (0, 0, 0));
    assert_eq!((c.executor_replicas, c.processes_per_update), (0, 1));
    assert_eq!(
        (c.resident, c.stored_only, c.reclaimable),
        (resident, stored, reclaimable)
    );
    assert_eq!(report.versions.len() as u64, resident + stored);
    let by_state = |state| report.versions.iter().filter(|v| v.state == state).count() as u64;
    assert_eq!(
        (by_state("resident"), by_state("stored")),
        (resident, stored)
    );
    assert!(report.retired.is_empty());
    for v in &report.versions {
        assert_eq!(v.replicas, 0);
        if v.current {
            assert!(v.healthy);
            assert_eq!(v.state, "resident");
        }
    }
}

fn settled(root: &Path, report: &PluginVersions, count: usize, builds: &[usize], current: usize) {
    occupancy(report, count as u64, builds.len() as u64, 0);
    for n in 1..count {
        let peer = format!("peer-{n}");
        assert!(
            report
                .versions
                .iter()
                .any(|v| v.plugin_id == peer && v.artifact == "v0" && v.current)
        );
    }
    for n in std::iter::once(0).chain(builds.iter().copied()) {
        let entry = version(report, n);
        assert_eq!(entry.current, n == current);
        assert_eq!(
            entry.state,
            if entry.current { "resident" } else { "stored" }
        );
        if n == 0 {
            assert!(entry.release.is_empty());
        } else {
            assert_eq!(entry.release, format!("build-{n}"));
            let file = root.join("retained").join(&entry.release).join("identity");
            assert_eq!(fs::read_to_string(file).unwrap(), entry.artifact);
        }
    }
    if !builds.is_empty() {
        let index: serde_json::Value =
            serde_json::from_slice(&fs::read(root.join("index.json")).unwrap()).unwrap();
        assert_eq!(index["retired"], serde_json::json!([]));
        let entries = index["entries"].as_array().unwrap();
        assert_eq!(entries.len(), count + builds.len());
        for v in &report.versions {
            assert!(entries.iter().any(|e| {
                e["key"][0] == v.plugin_id
                    && e["key"][1] == v.artifact
                    && e["release"] == v.release
                    && e["current"] == v.current
            }));
        }
    }
}

#[tokio::test]
async fn rolling_updates_restore_only_current_and_reload_exact_artifacts_on_demand() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let temp = tempfile::tempdir_in("/tmp").unwrap();
        let root = temp.path();
        let rig = Rig::open(root, 19).await;
        let m = &rig.management;
        settled(root, &m.plugin_versions().await.unwrap(), 19, &[], 0);
        let base = rig.current().await;
        let builds: Vec<_> = (1..=65).collect();
        // No explicit sweep or retirement between updates, even at the host limit.
        for &n in &builds {
            let report = rig.activate(n).await.unwrap();
            let c = &report.capacity;
            assert!(c.resident + c.starting + c.exiting + c.reserved <= 64);
            assert_eq!(report.versions.len(), 19 + n);
            assert!(report.retired.is_empty());
            assert!(version(&report, n).current);
            assert_eq!(version(&report, 0).state, "resident");
        }
        assert_eq!(describe(&base, "original").await, "v0");
        drop(base);
        settled(
            root,
            &m.reclaim_idle_plugins().await.unwrap(),
            19,
            &builds,
            65,
        );
        // The retained base has no independent release loader. Its original UDS
        // must support a second handshake in this very same host.
        m.select_plugin_version(ID.into(), "v0".into())
            .await
            .unwrap();
        assert_eq!(describe(&rig.current().await, "reopened").await, "v0");
        m.select_plugin_version(ID.into(), "v65".into())
            .await
            .unwrap();
        settled(
            root,
            &m.reclaim_idle_plugins().await.unwrap(),
            19,
            &builds,
            65,
        );
        rig.close().await;

        let rig = Rig::open(root, 19).await;
        let m = &rig.management;
        settled(root, &m.plugin_versions().await.unwrap(), 19, &builds, 65);
        assert_eq!(fs::read(root.join("starts")).unwrap(), b"+");
        let before = fs::read(root.join("index.json")).unwrap();
        let identity = root.join("retained/build-1/identity");
        let saved = root.join("original");
        fs::rename(&identity, &saved).unwrap();
        let rollback = || m.select_plugin_version(ID.into(), "v1".into());
        for failure in ["missing", "failed"] {
            if failure == "failed" {
                fs::write(&identity, "different").unwrap();
            }
            assert!(rollback().await.is_err());
            let report = m.plugin_versions().await.unwrap();
            assert_eq!(version(&report, 1).state, failure);
            assert!(version(&report, 65).current);
            assert_eq!(report.capacity.resident, 19);
            assert_eq!(report.capacity.reserved, 0);
            assert_eq!(fs::read(root.join("index.json")).unwrap(), before);
            assert_eq!(describe(&rig.current().await, "unchanged").await, "v65");
        }
        fs::rename(saved, &identity).unwrap();
        assert_eq!(fs::read(root.join("starts")).unwrap(), b"+");

        // Change the served identity only after the loader has accepted the file.
        // The host must also reject a mismatching SDK handshake and return its slot.
        let starting = UnixListener::bind(root.join("starting")).unwrap();
        let (mismatch, ()) = tokio::join!(rollback(), async {
            let startup = entered(&starting).await;
            fs::write(&identity, "unexpected").unwrap();
            release(startup).await;
        });
        assert!(matches!(
            mismatch,
            Err(Error::Plugin(weft_plugin_host::Error::Identity))
        ));
        assert_eq!(fs::read(root.join("index.json")).unwrap(), before);
        let failed = m.plugin_versions().await.unwrap();
        assert_eq!(version(&failed, 1).state, "failed");
        assert_eq!(failed.capacity.resident, 19);
        assert_eq!(failed.capacity.reserved, 0);
        fs::write(&identity, "v1").unwrap();

        let old = rig.current().await;
        let held = UnixListener::bind(root.join("held")).unwrap();
        let (reply, ()) = tokio::join!(describe(&old, "held"), async {
            let call = entered(&held).await;
            let (first, second, ()) = tokio::join!(rollback(), rollback(), async {
                let startup = entered(&starting).await;
                fs::remove_file(root.join("starting")).unwrap();
                release(startup).await;
            });
            for report in [first.unwrap(), second.unwrap()] {
                assert!(version(&report, 1).current);
            }
            assert_eq!(fs::read(root.join("starts")).unwrap(), b"+++");
            assert_eq!(describe(&rig.current().await, "selected").await, "v1");
            let protected = m.reclaim_idle_plugins().await.unwrap();
            occupancy(&protected, 20, 64, 0);
            assert!(!version(&protected, 65).current);
            assert_eq!(version(&protected, 65).state, "resident");
            release(call).await;
        });
        assert_eq!(reply, "v65");
        drop(old);
        settled(
            root,
            &m.reclaim_idle_plugins().await.unwrap(),
            19,
            &builds,
            1,
        );
        rig.close().await;

        let rig = Rig::open(root, 19).await;
        settled(
            root,
            &rig.management.plugin_versions().await.unwrap(),
            19,
            &builds,
            1,
        );
        assert_eq!(describe(&rig.current().await, "restored").await, "v1");
        assert_eq!(fs::read(root.join("starts")).unwrap(), b"++++");
        rig.close().await;
        temp.close().unwrap();
    })
    .await
    .expect("rolling updates must make progress");
}

#[tokio::test]
async fn only_one_idle_slot_can_be_reused_and_only_after_exit() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let temp = tempfile::tempdir_in("/tmp").unwrap();
        let root = temp.path();
        let rig = Rig::open(root, 63).await;
        let m = &rig.management;
        let base = rig.current().await;
        rig.activate(1).await.unwrap();
        let borrowed = rig.current().await;
        m.select_plugin_version(ID.into(), "v0".into())
            .await
            .unwrap();
        occupancy(&m.reclaim_idle_plugins().await.unwrap(), 64, 0, 0);
        let before = fs::read(root.join("index.json")).unwrap();
        let error = rig.activate(2).await.err().expect("all 64 slots protected");
        assert_eq!(error.code(), ErrorCode::ResourceExhausted);
        assert_eq!(fs::read(root.join("index.json")).unwrap(), before);
        assert_eq!(describe(&borrowed, "borrowed").await, "v1");
        assert_eq!(describe(&rig.current().await, "default").await, "v0");

        let exiting = UnixListener::bind(root.join("exiting")).unwrap();
        drop(borrowed);
        // Status is read-only even when it identifies exactly one idle slot.
        occupancy(&m.plugin_versions().await.unwrap(), 64, 0, 1);
        let swept = {
            let sweep = m.reclaim_idle_plugins();
            tokio::pin!(sweep);
            let child = tokio::select! {
                biased;
                _ = &mut sweep => panic!("reclaim returned before the SDK process exited"),
                child = entered(&exiting) => child,
            };
            release(child).await;
            sweep.await.unwrap()
        };
        settled(root, &swept, 63, &[1], 0);
        assert_eq!(fs::read(root.join("index.json")).unwrap(), before);

        rig.activate(2).await.unwrap();
        let pinned = rig.current().await;
        drop(base);
        occupancy(&m.plugin_versions().await.unwrap(), 64, 1, 1);
        // Pin the outgoing default so that the winner cannot create a second
        // reclaimable slot for the other concurrent update.
        let (a, b) = tokio::join!(rig.activate(3), rig.activate(4));
        let (winner, error) = match (a, b) {
            (Ok(_), Err(error)) => (3, error),
            (Err(error), Ok(_)) => (4, error),
            _ => panic!("exactly one update must acquire the sole idle slot"),
        };
        assert_eq!(error.code(), ErrorCode::ResourceExhausted);
        assert_eq!(describe(&pinned, "previous").await, "v2");
        assert_eq!(
            describe(&rig.current().await, "winner").await,
            format!("v{winner}")
        );
        occupancy(&m.plugin_versions().await.unwrap(), 64, 2, 0);
        drop(pinned);
        settled(
            root,
            &m.reclaim_idle_plugins().await.unwrap(),
            63,
            &[1, 2, winner],
            winner,
        );
        rig.close().await;
        temp.close().unwrap();
    })
    .await
    .expect("one-slot pressure test must make progress");
}

#[tokio::test]
async fn graceful_timeout_protects_a_retained_build_until_the_child_is_reaped() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let root = temp.path();
    let rig = Rig::open(root, 1).await;
    let m = &rig.management;
    rig.activate(1).await.unwrap();
    m.select_plugin_version(ID.into(), "v0".into())
        .await
        .unwrap();
    let index = fs::read(root.join("index.json")).unwrap();
    let exiting = UnixListener::bind(root.join("exiting")).unwrap();
    let child = {
        let sweep = m.reclaim_idle_plugins();
        tokio::pin!(sweep);
        let child = tokio::select! {
            _ = &mut sweep => panic!("unload must wait for the child"),
            child = entered(&exiting) => child,
        };
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(16)).await;
        assert!(matches!(
            sweep.await,
            Err(Error::Plugin(weft_plugin_host::Error::Timeout))
        ));
        child
    };
    tokio::time::resume();
    let report = m.plugin_versions().await.unwrap();
    assert_eq!(report.capacity.exiting, 1);
    assert_eq!(version(&report, 1).state, "exiting");
    assert!(matches!(
        m.retire_plugin_version(ID.into(), "v1".into()).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        m.select_plugin_version(ID.into(), "v1".into()).await,
        Err(Error::Conflict)
    ));
    assert_eq!(fs::read(root.join("index.json")).unwrap(), index);
    release(child).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let report = m.plugin_versions().await.unwrap();
            if version(&report, 1).state == "stored" {
                settled(root, &report, 1, &[1], 0);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    rig.close().await;
}

#[tokio::test]
async fn periodic_sweep_releases_idle_generation_without_another_update() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let rig = Rig::open(temp.path(), 1).await;
    let held = rig.current().await;
    rig.activate(2).await.unwrap();
    // Connect RPC deadlines and the isolated SDK process use wall time.
    // Complete the RPC before advancing only this runtime's clock.
    assert_eq!(describe(&held, "original").await, "v0");
    // Advance the sweeper without depending on wall-time sleeps. No status
    // request or update can initiate a collection in this test.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(120)).await;
    tokio::time::resume();
    assert!(!held.is_stopped());
    assert_eq!(
        version(&rig.management.plugin_versions().await.unwrap(), 0).state,
        "resident"
    );
    drop(held);
    for _ in 0..32 {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(61)).await;
        tokio::time::resume();
        let report = rig.management.plugin_versions().await.unwrap();
        if version(&report, 0).state == "stored" {
            settled(temp.path(), &report, 1, &[2], 2);
            rig.close().await;
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("idle generation was not unloaded");
}
