use crate::config::volume::Volume;
use axum::{Router, http::StatusCode, routing::get};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
use trove_management::Management;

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
