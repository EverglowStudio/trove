//! `trove-media-analyzer` CLI binary for NAS batch media fingerprinting,
//! perceptual clarity scoring, similarity clustering, and CRDT synchronization.

use anyhow::{Context, Result};
use clap::{Parser, ValueEnum};
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;
use trove_core::library::Library;
use trove_media_analysis::{
    extract::ExtractConfig,
    state::StateDb,
    sync::{AnalyzerConfig, MediaKindFilter, SyncError, run_analysis_cycle},
};
use weft_core::client::Client;

#[derive(Clone, Copy, Debug, ValueEnum)]
enum CliMediaKind {
    Video,
    Image,
    All,
}

impl From<CliMediaKind> for MediaKindFilter {
    fn from(value: CliMediaKind) -> Self {
        match value {
            CliMediaKind::Video => Self::Video,
            CliMediaKind::Image => Self::Image,
            CliMediaKind::All => Self::All,
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "trove-media-analyzer",
    about = "Standalone NAS media fingerprinting, perceptual clarity scoring, and similarity clustering worker for Trove"
)]
struct Cli {
    /// Path to the Weft platform Unix domain socket (e.g. `/volume/library/platform.sock`).
    #[arg(long)]
    platform_socket: PathBuf,

    /// Trove workspace ID (e.g. `trove-prod`).
    #[arg(long)]
    workspace_id: String,

    /// Root directory containing sharded CAS objects (`<h[0..2]>/<h[2..4]>/<h>`).
    #[arg(long)]
    cas_root: PathBuf,

    /// Path to isolated analyzer SQLite state database (`media_analysis.sqlite`).
    #[arg(long)]
    state_db: PathBuf,

    /// Media kind to analyze and cluster.
    #[arg(long, value_enum, default_value_t = CliMediaKind::Video)]
    media_kind: CliMediaKind,

    /// Number of concurrent FFmpeg / Rust analysis workers.
    #[arg(long, default_value_t = 4)]
    workers: usize,

    /// Optional Linux VA-API render node (e.g. `/dev/dri/renderD128`); falls back cleanly to CPU.
    #[arg(long)]
    vaapi_device: Option<PathBuf>,

    /// Base pacing interval between CRDT Apply batches in milliseconds.
    #[arg(long, default_value_t = 1500)]
    batch_interval_ms: u64,

    /// Run incremental MIH clustering and CRDT flush every N newly analyzed items.
    #[arg(long, default_value_t = 250)]
    cluster_every: usize,

    /// Per-file FFmpeg / ffprobe subprocess timeout in seconds.
    #[arg(long, default_value_t = 240)]
    ffmpeg_timeout_secs: u64,

    /// Path to `ffmpeg` executable.
    #[arg(long, default_value = "ffmpeg")]
    ffmpeg_bin: PathBuf,

    /// Path to `ffprobe` executable.
    #[arg(long, default_value = "ffprobe")]
    ffprobe_bin: PathBuf,

    /// Run one complete pass and exit (default when `--daemon` is not set).
    #[arg(long, conflicts_with = "daemon")]
    once: bool,

    /// Run continuously, polling for newly ingested files every `--poll-interval-secs`.
    #[arg(long, conflicts_with = "once")]
    daemon: bool,

    /// Polling interval in seconds for `--daemon` mode.
    #[arg(long, default_value_t = 300)]
    poll_interval_secs: u64,

    /// Discover, analyze, and cluster into SQLite without issuing CRDT writes.
    #[arg(long)]
    dry_run: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let socket_str = cli
        .platform_socket
        .to_str()
        .context("platform_socket must be valid UTF-8")?;

    let client = Client::unix(socket_str).context("failed to initialize Weft UDS client")?;
    let library = Library::new(client, cli.workspace_id.clone());
    let mut state = StateDb::open(&cli.state_db)
        .with_context(|| format!("failed to open state db at {}", cli.state_db.display()))?;

    let config = AnalyzerConfig {
        cas_root: cli.cas_root,
        media_kind_filter: cli.media_kind.into(),
        workers: cli.workers.max(1),
        batch_interval_ms: cli.batch_interval_ms,
        cluster_every: cli.cluster_every.max(1),
        extract: ExtractConfig {
            vaapi_device: cli.vaapi_device,
            ffmpeg_bin: cli.ffmpeg_bin,
            ffprobe_bin: cli.ffprobe_bin,
            timeout_secs: cli.ffmpeg_timeout_secs.max(5),
            cpu_threads: 2,
        },
        dry_run: cli.dry_run,
    };

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    spawn_signal_listener(shutdown_tx);

    loop {
        tracing::info!(
            workspace_id = %cli.workspace_id,
            daemon = cli.daemon,
            dry_run = cli.dry_run,
            "starting media analysis cycle"
        );
        match run_analysis_cycle(&library, &mut state, &config, &mut shutdown_rx).await {
            Ok(report) => {
                let (alive, ok, err, clusters) = state.summary_counts().unwrap_or_default();
                tracing::info!(
                    discovery_mode = report.discovery_mode.as_str(),
                    summary_pages = report.summary_pages,
                    candidate_files = report.candidate_files,
                    files_changed = report.files_changed,
                    discovered = report.discovered_files,
                    phase0_clusters = report.phase0_clusters_flushed,
                    analyzed_ok = report.analyzed_ok,
                    analyzed_err = report.analyzed_errors,
                    lane1_flushed = report.lane1_files_flushed,
                    lane2_flushed = report.lane2_clusters_flushed,
                    total_alive = alive,
                    total_cas_ok = ok,
                    total_cas_err = err,
                    active_clusters = clusters,
                    cancelled = report.cancelled,
                    "media analysis cycle finished"
                );
                if report.cancelled || !cli.daemon {
                    break;
                }
            }
            Err(SyncError::Cancelled) => {
                tracing::info!("graceful shutdown requested; exiting cleanly");
                break;
            }
            Err(err) => {
                if !cli.daemon {
                    return Err(err.into());
                }
                tracing::error!(error = %err, "analysis cycle failed; retrying next poll interval");
            }
        }

        if *shutdown_rx.borrow() {
            break;
        }
        tracing::info!(
            poll_interval_secs = cli.poll_interval_secs,
            "sleeping until next daemon poll cycle"
        );
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(cli.poll_interval_secs.max(5))) => {}
            _ = async {
                while !*shutdown_rx.borrow() {
                    if shutdown_rx.changed().await.is_err() {
                        break;
                    }
                }
            } => {
                tracing::info!("shutdown signal received during daemon sleep; exiting");
                break;
            }
        }
    }

    Ok(())
}

fn spawn_signal_listener(shutdown_tx: watch::Sender<bool>) {
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let mut sigterm = signal(SignalKind::terminate()).ok();
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    tracing::info!("received SIGINT; initiating graceful shutdown");
                }
                _ = async {
                    if let Some(ref mut s) = sigterm {
                        s.recv().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    tracing::info!("received SIGTERM; initiating graceful shutdown");
                }
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("received Ctrl-C; initiating graceful shutdown");
        }
        let _ = shutdown_tx.send(true);
    });
}
