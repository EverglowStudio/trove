#![cfg(all(unix, feature = "nas"))]
//! Isolated whole-host rolling-upgrade acceptance contract suite.
//!
//! Exercises real PostgreSQL, real CAS, real `trove-nas` processes, real L7 TLS + UDS
//! `Ingress` (including `SCM_RIGHTS` hot self-replacement), real `WorkerSupervisor`,
//! real detached `TransferWorker`s, real local HTTP source streaming (including 2 GiB),
//! real `weft-plugin-sdk` providers, real `trove-media-analysis`, dual-layer PG+CAS
//! fencing, 65 consecutive rotations, and cross-process `SharedCapacityLedger` limits.

#[allow(dead_code)]
#[path = "../src/bin/trove-nas/config.rs"]
mod config;
#[allow(dead_code)]
#[path = "../src/bin/host_support/mod.rs"]
mod host_support;
#[allow(dead_code)]
#[path = "../src/bin/trove-nas/layout.rs"]
mod layout;
#[allow(dead_code)]
#[path = "../src/bin/trove-nas-mount/pair.rs"]
mod pair;
#[allow(dead_code)]
#[path = "../src/bin/trove-nas/retention.rs"]
mod retention;
#[allow(dead_code)]
#[path = "../src/bin/trove-nas/runtime.rs"]
mod runtime;
#[allow(dead_code)]
#[path = "../src/bin/trove-nas/schema.rs"]
mod schema;
#[allow(dead_code)]
#[path = "../src/bin/trove-nas/transport.rs"]
mod transport;
#[allow(dead_code)]
#[path = "../src/bin/writeback/mod.rs"]
pub mod writeback;

mod nas_rolling_upgrade;

pub use runtime::{NasHost, RollingOptions};

/// Self-exec SDK provider subprocess launched by rolling-upgrade acceptance tests.
#[test]
#[ignore = "SDK subprocess launched by the rolling-upgrade acceptance contract"]
fn rolling_provider() {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_stack_size(8 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build rolling_provider runtime")
        .block_on(nas_rolling_upgrade::provider::run_provider_process());
}

/// Self-exec isolated rolling NAS host subprocess with test volume reserve enabled
/// so full Management subscription downloads run deterministically on dev/CI disks.
#[test]
#[ignore = "Rolling NAS host subprocess launched by the rolling-upgrade acceptance contract"]
fn rolling_host_proc() {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .thread_stack_size(8 * 1024 * 1024)
        .enable_all()
        .build()
        .expect("build rolling_host_proc runtime")
        .block_on(nas_rolling_upgrade::run_rolling_host_process());
}

/// Plan Acceptance Rows 1, 2, 3, and 4:
/// Two-build rolling upgrade (A -> B), surviving 32 MiB / 2 GiB detached transfer,
/// concurrent same-account Ordinary incremental on Host B, post-cutover write + rollback
/// (B -> A) + re-upgrade (A -> B), `SCM_RIGHTS` Ingress hot self-replacement, and
/// continuous zero-drop client probes (Management + Catalog + Host-A FileHttp Range ticket).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated TROVE_TEST_DATABASE_URL_FILE pointing to empty PostgreSQL"]
async fn rolling_two_build_upgrade_rollback_reupgrade_continuous_transfer_and_service() {
    nas_rolling_upgrade::test_continuous_upgrade::run().await;
}

/// Plan Acceptance Rows 3 and 6:
/// Dual-layer PG + CAS stale-writer fencing, unproven lock-hold promote refusal,
/// pre-handoff standby crash isolation, lost completion notification discovery &
/// duplicate settlement idempotency, and 429/ProviderHold + ProviderWindow +
/// dispatch_fenced billing-fence preservation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated TROVE_TEST_DATABASE_URL_FILE pointing to empty PostgreSQL"]
async fn rolling_dual_layer_fencing_and_fault_recovery_matrix() {
    nas_rolling_upgrade::test_fencing_matrix::run().await;
}

/// Plan Acceptance Row 5:
/// Real `trove-media-analysis` running over `Ingress` `platform.sock` + independent SQLite
/// `StateDb` + RO CAS across live Host A -> Host B cutover, followed by mid-queue
/// graceful `shutdown_rx` self-upgrade and resume without re-analyzing committed items.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated TROVE_TEST_DATABASE_URL_FILE pointing to empty PostgreSQL"]
async fn rolling_media_analyzer_continuity_and_self_upgrade() {
    nas_rolling_upgrade::test_media_analyzer::run().await;
}

/// Plan Acceptance Row 7 + Line 24:
/// 65 consecutive real lock-holding host rotations alternating `blue` / `green` with
/// monotonic epochs, distinct instances/PIDs, 0 leaked processes, global
/// `SharedCapacityLedger` (limit 64) enforcement, and `Capacity` refusal at 64/64
/// while the active host continues serving cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated TROVE_TEST_DATABASE_URL_FILE pointing to empty PostgreSQL"]
async fn rolling_sixty_five_consecutive_rotations_capacity_and_cold_start() {
    nas_rolling_upgrade::test_rotations_capacity::run().await;
}
