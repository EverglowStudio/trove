//! Trackerless single-file transfers between two owned loopback sessions.
//! No magnet, torrent URL, public metainfo or user-supplied peer is accepted.
use super::{
    MediaSchedule,
    http::{Download, EpisodeMatch},
    publication::{reserve, stopped},
};
use crate::{
    Error, Result,
    media_schedule::{Release, check_key},
};
use librqbit::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerMode, ListenerOptions, Session,
    SessionOptions, create_torrent, spawn_utils::BlockingSpawner, torrent_from_bytes,
};
use sha1::{Digest, Sha1};
use std::{
    io::Read,
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;
use weft_core::CancellationToken;

const PIECE: u32 = 64 * 1024;
const BT_ERROR: Error = Error::Evidence("local torrent transfer failed");

#[derive(Debug, Default, Clone, Copy)]
pub struct BtProgress {
    pub total: u64,
    pub restored: u64,
    pub verified: u64,
}

pub struct LoopbackTorrent {
    source: String,
    seed: PathBuf,
    staging: PathBuf,
    verifier: crate::media_schedule::VideoProbe,
    metainfo: Vec<u8>,
    revision: String,
    length: u64,
}

impl LoopbackTorrent {
    /// Generate private metainfo from a host-owned single-file fixture.
    /// The source must be in a dedicated seed directory, separate from staging.
    pub async fn prepare(
        source: &str,
        seed: PathBuf,
        staging: PathBuf,
        verifier: impl Into<crate::media_schedule::VideoProbe>,
    ) -> Result<Self> {
        let verifier = verifier.into();
        check_key(source)?;
        let name = seed
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or(Error::Invalid("invalid seed"))?;
        if !name.ends_with(".mp4")
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            || !seed.is_absolute()
            || !verifier.valid()
            || !staging.is_absolute()
            || !seed.symlink_metadata()?.is_file()
            || !staging.symlink_metadata()?.is_dir()
        {
            return Err(Error::Invalid("invalid loopback media paths"));
        }
        let length = seed.metadata()?.len();
        if length == 0 || !verifier.accepts_size(length) {
            return Err(Error::Capacity);
        }
        let mut generated = create_torrent(
            &seed,
            CreateTorrentOptions {
                piece_length: Some(PIECE),
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await
        .map_err(|_| BT_ERROR)?;
        generated.meta.info.data.private = true;
        generated.meta.announce_list.clear();
        let metainfo = generated.as_bytes().map_err(|_| BT_ERROR)?.to_vec();
        let checked = torrent_from_bytes(&metainfo).map_err(|_| BT_ERROR)?;
        if !checked.info.data.private
            || checked.info.data.length != Some(length)
            || checked.iter_announce().next().is_some()
        {
            return Err(Error::Invalid("invalid private metainfo"));
        }
        let revision = checked.info_hash.as_string();
        Ok(Self {
            source: source.into(),
            seed,
            staging,
            verifier,
            metainfo,
            revision,
            length,
        })
    }

    pub async fn download(
        &self,
        s: &MediaSchedule,
        m: &EpisodeMatch,
        stop: &CancellationToken,
        progress: watch::Sender<BtProgress>,
        limit: Option<NonZeroU32>,
    ) -> Result<Download> {
        stopped(stop)?;
        let release = Release {
            source: self.source.clone(),
            object: format!("bt-{}", self.revision),
            revision: self.revision.clone(),
            length: self.length,
            kind: m.kind,
            height: m.height,
            simplified_chinese: m.simplified_chinese,
            subtitle_group: m.subtitle_group.clone(),
        };
        if !s.eligible(m, &release).await? {
            return Ok(Download::Skipped);
        }
        let Some(claim) = s.claim_primary(m, release).await? else {
            return Ok(Download::Skipped);
        };
        let destination = self.staging.join(&claim.command);
        tokio::fs::create_dir_all(&destination).await?;
        if !destination.symlink_metadata()?.is_dir()
            || self.seed.parent().ok_or(Error::Schema)?.canonicalize()?
                == destination.canonicalize()?
        {
            return Err(Error::Conflict);
        }
        let path = destination.join(self.seed.file_name().ok_or(Error::Schema)?);
        if path.try_exists()? && !path.symlink_metadata()?.is_file() {
            return Err(Error::Conflict);
        }
        let guard = std::fs::File::open(&destination)?;
        guard.try_lock().map_err(|_| Error::Conflict)?;
        if let Some(done) = s.reconcile(&claim, &path).await? {
            return Ok(done);
        }
        reserve(&destination, self.length)?;
        let origin = self.seed.parent().ok_or(Error::Schema)?.to_path_buf();
        let bytes = self.metainfo.clone();
        let token = stop.clone();
        let output = path.clone();
        let folder = destination.clone();
        // Own a dedicated runtime so teardown joins all outstanding disk tasks
        // before another session can inspect or reuse the same partial pieces.
        let _guard = tokio::task::spawn_blocking(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?;
            rt.block_on(exchange(origin, folder, &bytes, &token, progress, limit))?;
            drop(rt);
            stopped(&token)?;
            verify(&output, &bytes, &token)?;
            Ok::<_, Error>(guard)
        })
        .await??;
        let result = s.publish(&claim, &path, &self.verifier, stop).await?;
        tokio::fs::remove_dir(destination).await?;
        Ok(result)
    }
}

fn verify(path: &Path, bytes: &[u8], stop: &CancellationToken) -> Result<()> {
    let info = torrent_from_bytes(bytes).map_err(|_| BT_ERROR)?.info.data;
    let mut file = std::fs::File::open(path)?;
    let mut left = info.length.ok_or(Error::Schema)?;
    if file.metadata()?.len() != left
        || info.pieces.0.len() as u64 != 20 * left.div_ceil(PIECE as u64)
    {
        return Err(Error::Conflict);
    }
    let mut buf = vec![0; PIECE as usize];
    for hash in info.pieces.0.chunks_exact(20) {
        stopped(stop)?;
        let n = left.min(PIECE as u64) as usize;
        file.read_exact(&mut buf[..n])?;
        if &Sha1::digest(&buf[..n])[..] != hash {
            return Err(Error::Evidence("torrent piece mismatch"));
        }
        left -= n as u64;
    }
    Ok(())
}

async fn open(folder: PathBuf, listen: bool) -> Result<Arc<Session>> {
    Session::new_with_opts(
        folder,
        SessionOptions {
            bind_device_name: Some(
                if cfg!(target_os = "macos") {
                    "lo0"
                } else {
                    "lo"
                }
                .into(),
            ),
            dht: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            ipv4_only: true,
            listen: listen.then(|| ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                ipv4_only: true,
                enable_upnp_port_forwarding: false,
                ..Default::default()
            }),
            runtime_worker_threads: Some(2),
            ..Default::default()
        },
    )
    .await
    .map_err(|_| BT_ERROR)
}

async fn exchange(
    origin: PathBuf,
    destination: PathBuf,
    bytes: &[u8],
    stop: &CancellationToken,
    progress: watch::Sender<BtProgress>,
    limit: Option<NonZeroU32>,
) -> Result<()> {
    let seed = open(origin, true).await?;
    let addr = seed
        .listen_addr()
        .filter(|a| a.ip().is_loopback() && a.port() != 0)
        .ok_or(Error::Disabled)?;
    let client = open(destination, false).await?;
    let run = async {
        let add = || AddTorrentOptions {
            overwrite: true,
            disable_trackers: true,
            peer_limit: Some(1),
            ..Default::default()
        };
        let sender = seed
            .add_torrent(AddTorrent::from_bytes(bytes.to_vec()), Some(add()))
            .await
            .map_err(|_| BT_ERROR)?
            .into_handle()
            .ok_or(Error::Conflict)?;
        sender
            .wait_until_initialized()
            .await
            .map_err(|_| BT_ERROR)?;
        if !sender.stats().finished {
            return Err(Error::Evidence("incomplete local seed"));
        }
        let mut opts = add();
        opts.initial_peers = Some(vec![addr]);
        opts.paused = true;
        opts.ratelimits.download_bps = limit;
        let receiver = client
            .add_torrent(AddTorrent::from_bytes(bytes.to_vec()), Some(opts))
            .await
            .map_err(|_| BT_ERROR)?
            .into_handle()
            .ok_or(Error::Conflict)?;
        receiver
            .wait_until_initialized()
            .await
            .map_err(|_| BT_ERROR)?;
        let stats = receiver.stats();
        let restored = stats.progress_bytes;
        let total = stats.total_bytes;
        if !stats.finished {
            client.unpause(&receiver).await.map_err(|_| BT_ERROR)?;
        }
        loop {
            let stats = receiver.stats();
            if stats.error.is_some() {
                return Err(BT_ERROR);
            }
            progress.send_replace(BtProgress {
                total,
                restored,
                verified: stats.progress_bytes,
            });
            if stats.finished {
                return Ok(());
            }
            tokio::select! {
                _=stop.cancelled()=> {
                    client.pause(&receiver).await.map_err(|_|BT_ERROR)?;
                    return Err(Error::Closed);
                }
                _=tokio::time::sleep(Duration::from_millis(25))=>{}
            }
        }
    };
    let outcome = tokio::time::timeout(Duration::from_secs(120), run).await;
    tokio::join!(client.stop(), seed.stop());
    outcome.map_err(|_| Error::Evidence("local torrent timed out"))?
}
