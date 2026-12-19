use crate::config::volume::Volume;
use axum::{
    Router,
    http::{StatusCode, Uri},
    routing::get,
};
use std::{
    path::PathBuf,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use trove_management::Management;

/// Rolling health probe state shared between the host lifecycle and `/healthz`.
pub(crate) struct RollingHealthState {
    pub(crate) management: Arc<RwLock<Arc<Management>>>,
    pub(crate) is_active: Arc<AtomicBool>,
    pub(crate) standby_ready: Arc<AtomicBool>,
}

/// This container-private probe returns only the outcome of live checks.
pub(super) async fn serve(
    listener: tokio::net::TcpListener,
    management: Arc<Management>,
    root: PathBuf,
    volume: Volume,
    stop: CancellationToken,
) -> std::io::Result<()> {
    let probe = move || {
        let root = root.clone();
        let volume = volume.clone();
        let management = management.clone();
        async move {
            let healthy = tokio::time::timeout(Duration::from_secs(3), async move {
                if !management.scheduler_running() || management.routes().await.is_err() {
                    return false;
                }
                matches!(
                    tokio::task::spawn_blocking(move || volume.writable(&root)).await,
                    Ok(Ok(()))
                )
            })
            .await;
            if healthy == Ok(true) {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }
        }
    };
    axum::serve(listener, Router::new().route("/healthz", get(probe)))
        .with_graceful_shutdown(stop.cancelled_owned())
        .await
}

/// Rolling-aware `/healthz`: returns 200 when active & healthy; `/healthz?mode=standby`
/// returns 200 when standby warmup is complete (or active).
pub(super) async fn serve_rolling(
    listener: tokio::net::TcpListener,
    state: Arc<RollingHealthState>,
    root: PathBuf,
    volume: Volume,
    stop: CancellationToken,
) -> std::io::Result<()> {
    let probe = move |uri: Uri| {
        let root = root.clone();
        let volume = volume.clone();
        let state = state.clone();
        async move {
            let standby_mode = uri
                .query()
                .is_some_and(|q| q.split('&').any(|pair| pair == "mode=standby"));
            let management = state
                .management
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let healthy = tokio::time::timeout(Duration::from_secs(3), async move {
                if standby_mode {
                    let ready = state.standby_ready.load(Ordering::Acquire)
                        || state.is_active.load(Ordering::Acquire);
                    return ready && management.routes().await.is_ok();
                }
                if !state.is_active.load(Ordering::Acquire)
                    || !management.scheduler_running()
                    || management.routes().await.is_err()
                {
                    return false;
                }
                matches!(
                    tokio::task::spawn_blocking(move || volume.writable(&root)).await,
                    Ok(Ok(()))
                )
            })
            .await;
            if healthy == Ok(true) {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }
        }
    };
    axum::serve(listener, Router::new().route("/healthz", get(probe)))
        .with_graceful_shutdown(stop.cancelled_owned())
        .await
}

/// Minimal `/healthz` loopback endpoint used by `trove-nas ingress`.
#[allow(dead_code)]
pub(crate) async fn serve_ready_flag(
    listener: tokio::net::TcpListener,
    ready: Arc<AtomicBool>,
    stop: CancellationToken,
) -> std::io::Result<()> {
    let probe = move || {
        let ready = ready.clone();
        async move {
            if ready.load(Ordering::Acquire) {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }
        }
    };
    axum::serve(listener, Router::new().route("/healthz", get(probe)))
        .with_graceful_shutdown(stop.cancelled_owned())
        .await
}
