//! Test 4 (`rolling_sixty_five_consecutive_rotations_capacity_and_cold_start`):
//! Covers Plan Acceptance Row 7 + Line 24 against real PostgreSQL + real `trove-nas` processes:
//! 1. 65 consecutive lock-holding host rotations alternating `blue` and `green` with a shared
//!    cross-process `SharedCapacityLedger` (limit 64), verifying on EVERY SINGLE rotation:
//!    - new lock-holding `instance_id` & OS `pid` differ from previous,
//!    - `writer_epoch` advances by exact `+1` (`base_epoch..=base_epoch + 65`),
//!    - `holds_root_lock == true` on promoted host and `false` on demoted host,
//!    - global ledger `resident + starting + exiting + reserved <= 64`,
//!    - 0 leaked child processes (`!is_pid_alive(prev_pid)`).
//! 2. Fill global `SharedCapacityLedger` to `64/64` and verify any new reservation/update is
//!    strictly refused with `Capacity` while the active host continues serving cleanly!

use super::{IsolatedEnv, WAIT, is_pid_alive, space, uuid};
use serde_json::json;
use std::{
    collections::BTreeSet,
    path::PathBuf,
    sync::Arc,
    time::Instant,
};
use trove_host::nas_rollout::{Command as RolloutCmd, Output as RolloutOutput};
use trove_management::rpc;
use weft_core::{
    client::Client,
    items::{ApplyItems, ItemContentKind, ItemMutation},
};
use weft_plugin_host::{Error as PluginError, Host as PluginHost, SharedCapacityLedger};
use weft_plugin_sdk::ProviderCapacity;

const ROTATION_COUNT: u64 = 65;
const SHARED_CAPACITY_LIMIT: usize = 64;

pub async fn run() {
    let started = Instant::now();
    let env = IsolatedEnv::create(None, 32 * 1024 * 1024).await;
    let nas_bin = PathBuf::from(env!("CARGO_BIN_EXE_trove-nas"));

    let ledger = SharedCapacityLedger::open(&env.data_root, SHARED_CAPACITY_LIMIT)
        .expect("open shared capacity ledger");

    // Start initial active Host 0 on slot `blue` (real `trove-nas` binary!).
    let (mut active_child, _) = env
        .spawn_real_trove_nas_host(&nas_bin, "blue", false, "sha256:rot-0", None)
        .await;
    let mut active_slot = "blue";
    let mut active_status = env.host_status(active_slot).await;
    assert_eq!(active_status.role, "active");
    assert!(active_status.holds_root_lock);
    let base_epoch = active_status.writer_epoch;

    let mut seen_instances = BTreeSet::new();
    let mut seen_pids = BTreeSet::new();
    seen_instances.insert(active_status.instance_id.clone());
    seen_pids.insert(active_child.pid());

    let mut max_observed_ledger_total = 0usize;

    // 1) Execute 65 consecutive lock-holding host rotations alternating `blue` <-> `green`!
    for step in 1..=ROTATION_COUNT {
        let next_slot = if active_slot == "blue" {
            "green"
        } else {
            "blue"
        };
        let digest = format!("sha256:rot-{step}");
        let (candidate_child, _) = env
            .spawn_real_trove_nas_host(&nas_bin, next_slot, true, &digest, None)
            .await;
        let candidate_pid = candidate_child.pid();
        assert_ne!(candidate_pid, active_child.pid());

        let standby_status = env.host_status(next_slot).await;
        assert_eq!(standby_status.role, "standby");
        assert!(standby_status.standby_ready);
        assert!(!standby_status.holds_root_lock);

        // Handoff-prepare active slot -> must release host.lock.
        let prep_status = match env
            .host_rpc(
                active_slot,
                RolloutCmd::HostHandoffPrepare { timeout_ms: 30_000 },
            )
            .await
            .unwrap_or_else(|e| panic!("rotation {step}: handoff-prepare failed: {e}"))
        {
            RolloutOutput::Host(st) => st,
            _ => panic!("unexpected handoff-prepare output"),
        };
        assert_eq!(prep_status.role, "demoted");
        assert!(
            !prep_status.holds_root_lock,
            "rotation {step}: previous host must release root lock"
        );

        // Promote candidate with exact expected_prev_epoch -> must advance by exact +1.
        let promoted = match env
            .host_rpc(
                next_slot,
                RolloutCmd::HostPromote {
                    expected_prev_epoch: active_status.writer_epoch,
                    previous_holder_id: active_status.instance_id.clone(),
                },
            )
            .await
            .unwrap_or_else(|e| panic!("rotation {step}: host-promote failed: {e}"))
        {
            RolloutOutput::Host(st) => st,
            _ => panic!("unexpected host-promote output"),
        };
        let expected_epoch = base_epoch + step;
        assert_eq!(promoted.role, "active");
        assert!(promoted.holds_root_lock);
        assert_eq!(promoted.writer_epoch, expected_epoch);
        assert_ne!(
            promoted.instance_id, active_status.instance_id,
            "rotation {step}: promoted instance_id must differ from previous"
        );
        assert!(
            seen_instances.insert(promoted.instance_id.clone()),
            "rotation {step}: duplicate instance_id"
        );
        seen_pids.insert(candidate_pid);

        // Stop and reap previous host cleanly; assert 0 leaked processes!
        let prev_pid = active_child.pid();
        active_child.stop_graceful(WAIT).await;
        assert!(
            !is_pid_alive(prev_pid),
            "rotation {step}: leaked previous host PID {prev_pid}"
        );

        // Check global SharedCapacityLedger invariant: resident + starting + exiting + reserved <= 64!
        let snap = ledger.snapshot().expect("snapshot shared capacity ledger");
        let total = snap.resident + snap.starting + snap.exiting + snap.reserved;
        assert!(
            total <= SHARED_CAPACITY_LIMIT,
            "rotation {step}: ledger total {total} exceeded limit {SHARED_CAPACITY_LIMIT}: {snap:?}"
        );
        max_observed_ledger_total = max_observed_ledger_total.max(total);

        active_child = candidate_child;
        active_slot = next_slot;
        active_status = promoted;
    }

    assert_eq!(active_status.writer_epoch, base_epoch + ROTATION_COUNT);
    assert_eq!(seen_instances.len(), (ROTATION_COUNT + 1) as usize);

    // 2) Fill global SharedCapacityLedger to 64/64 and verify new reservation/update is
    //    strictly refused with `Capacity` while the active host continues serving cleanly!
    let base_snap = ledger.snapshot().unwrap();
    let base_used = base_snap.resident + base_snap.starting + base_snap.exiting + base_snap.reserved;
    let to_fill = SHARED_CAPACITY_LIMIT - base_used;
    let mut guards = Vec::with_capacity(to_fill);
    let my_pid = std::process::id();
    for idx in 0..to_fill {
        let g = ledger
            .reserve_external(&format!("sat-slot-{idx}"), my_pid, 1)
            .unwrap_or_else(|e| panic!("failed to fill slot {idx}/{to_fill}: {e}"));
        guards.push(g);
    }
    let full_snap = ledger.snapshot().unwrap();
    assert_eq!(
        full_snap.resident + full_snap.starting + full_snap.exiting + full_snap.reserved,
        SHARED_CAPACITY_LIMIT
    );

    // (a) Direct external reservation past 64/64 MUST be refused with `Capacity`.
    let ext_err = match ledger.reserve_external("sat-overflow", my_pid, 1) {
        Err(err) => err,
        Ok(_) => panic!("65th global slot reservation MUST be refused"),
    };
    assert!(
        matches!(ext_err, PluginError::Capacity),
        "expected PluginError::Capacity, got {ext_err:?}"
    );

    // (b) A plugin host sharing the ledger attempting to reserve 1 process for an update
    //     MUST also be refused with `Capacity`!
    let update_host = Arc::new(PluginHost::with_shared_capacity(
        ProviderCapacity::default(),
        ledger.clone(),
        "capacity-probe-host".to_owned(),
    ));
    let reserve_err = match update_host.reserve_processes(1) {
        Err(err) => err,
        Ok(_) => panic!("update reservation at 64/64 MUST be refused"),
    };
    assert!(
        matches!(reserve_err, PluginError::Capacity),
        "expected PluginError::Capacity for update reservation, got {reserve_err:?}"
    );
    update_host.close().await.unwrap();

    // (c) Meanwhile, the active `trove-nas` host at epoch `base_epoch + 65` MUST continue serving
    //     both reads AND writes cleanly!
    let st_under_pressure = env.host_status(active_slot).await;
    assert_eq!(st_under_pressure.role, "active");
    assert_eq!(st_under_pressure.writer_epoch, base_epoch + ROTATION_COUNT);
    assert!(st_under_pressure.holds_root_lock);

    let mgmt = rpc::connect(&env.slots_dir.join(active_slot).join("management.sock"))
        .await
        .expect("connect active host management.sock at 64/64 capacity");
    mgmt.list_plugins(trove_management::api::Empty::default())
        .await
        .expect("active host management query must succeed at 64/64 capacity");
    drop(mgmt);

    let plat = Client::unix(env.slot_platform_socket(active_slot).to_str().unwrap()).unwrap();
    let _ = plat
        .item_state(space())
        .await
        .expect("active host catalog read must succeed at 64/64 capacity");
    let applied = plat
        .item_apply(ApplyItems {
            space: space(),
            command_id: uuid(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "served-at-64-of-64".into(),
                kind: ItemContentKind::Metadata,
                types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                title: "Active Host Still Serving At 64/64 Capacity".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .expect("active host catalog write must succeed at 64/64 capacity");
    assert!(applied.created_items.contains_key("served-at-64-of-64"));
    plat.close().await;

    // Release all saturation guards and confirm ledger drains back to baseline cleanly.
    for g in guards {
        g.release().unwrap();
    }
    let after_release = ledger.snapshot().unwrap();
    assert_eq!(
        after_release.resident
            + after_release.starting
            + after_release.exiting
            + after_release.reserved,
        base_used
    );

    active_child.stop_graceful(WAIT).await;

    println!(
        "ROTATIONS_AND_CAPACITY_VERIFIED={}",
        json!({
            "rotations": ROTATION_COUNT,
            "start_epoch": base_epoch,
            "end_epoch": active_status.writer_epoch,
            "distinct_instances": seen_instances.len(),
            "max_observed_ledger_total": max_observed_ledger_total,
            "capacity_limit": SHARED_CAPACITY_LIMIT,
            "capacity_refusal_verified": true,
            "active_serving_at_full_capacity": true,
            "elapsed_ms": started.elapsed().as_millis() as u64,
        })
    );
}
