//! Idle paired worker for fixed MP4 stream-copy requests from the NAS.
#[cfg(all(unix, not(target_os = "ios")))]
#[allow(dead_code)]
#[path = "host_support/mod.rs"]
mod host_support;
#[cfg(all(unix, not(target_os = "ios")))]
mod worker {
    use super::host_support::{peer, private_file};
    use clap::Parser;
    use serde::Deserialize;
    use std::{net::SocketAddr, path::PathBuf};
    use weft_core::{
        CancellationToken,
        lan::{self, LanConfig},
        rpc,
    };
    use weft_media_derive::{ToolPaths, VideoHwAccel};
    #[derive(Parser)]
    pub(super) struct Args {
        #[arg(long)]
        config: PathBuf,
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Config {
        workspace_id: String,
        nas_pair_file: PathBuf,
        scratch_root: PathBuf,
        listen: SocketAddr,
        tls_cert_file: PathBuf,
        tls_key_file: PathBuf,
        token_file: PathBuf,
        ffmpeg: PathBuf,
        ffprobe: PathBuf,
        #[serde(default)]
        video_hwaccel: VideoHwAccel,
    }
    pub(super) async fn run() -> Result<(), Box<dyn std::error::Error>> {
        let config: Config = private_file::json(&Args::parse().config)?;
        let pair = peer::read(&config.nas_pair_file, &config.workspace_id)?;
        let client = peer::client(&pair)?;
        let tls = LanConfig::from_pem(
            &private_file::read(&config.tls_cert_file, 1 << 20, false)?,
            &private_file::read(&config.tls_key_file, 1 << 20, true)?,
            std::str::from_utf8(&private_file::read(&config.token_file, 4096, true)?)?.trim_end(),
        )?;
        let worker = trove_host::processing_worker::ProcessingWorker::open(
            config.workspace_id,
            client.clone(),
            config.scratch_root,
            ToolPaths {
                ffmpeg: Some(config.ffmpeg),
                ffprobe: Some(config.ffprobe),
                vips: None,
                vipsheader: None,
                video_hwaccel: config.video_hwaccel,
            },
        )?;
        let stop = CancellationToken::new();
        let listener = tokio::net::TcpListener::bind(config.listen).await?;
        let address = listener.local_addr()?;
        let mut interrupt =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let mut server = tokio::spawn(lan::serve_lan_service(
            listener,
            rpc::configured_service(worker.register(connectrpc::Router::new())),
            stop.clone(),
            tls,
        ));
        println!("{}", serde_json::json!({"listen":address}));
        let signal = async {
            tokio::select! {
                _ = interrupt.recv() => {},
                _ = terminate.recv() => {},
            }
        };
        let (outcome, closed) = tokio::select! {
            result = &mut server => (result, worker.close().await),
            _ = signal => {
                stop.cancel();
                let (server, worker) = tokio::join!(server, worker.close());
                (server, worker)
            }
        };
        client.close().await;
        outcome??;
        closed?;
        Ok(())
    }
}
#[cfg(all(unix, not(target_os = "ios")))]
#[tokio::main]
async fn main() -> std::process::ExitCode {
    match worker::run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            std::process::ExitCode::FAILURE
        }
    }
}
#[cfg(not(all(unix, not(target_os = "ios"))))]
fn main() -> std::process::ExitCode {
    std::process::ExitCode::FAILURE
}
