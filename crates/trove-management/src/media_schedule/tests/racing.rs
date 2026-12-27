use super::*;
use std::{fs, num::NonZeroU32, path::Path, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
};
use trove_core::library::{
    ItemCommandIntent, ItemFilter, ItemPredicate, ItemQuery, ItemQueryScope, catalog::FILE_TYPE,
};
use weft_core::CancellationToken;

const CHUNK: usize = weft_core::files::CHECKPOINT_BYTES as usize;
const PROBE: (usize, usize) = (0, 4095);

struct Origin {
    listener: TcpListener,
    url: String,
    video: Vec<u8>,
}

impl Origin {
    async fn request(&self, path: &str) -> (TcpStream, String) {
        let (mut socket, peer) = self.listener.accept().await.unwrap();
        assert!(peer.ip().is_loopback());
        let mut data = Vec::new();
        while !data.ends_with(b"\r\n\r\n") {
            assert!(data.len() < 16384);
            data.push(socket.read_u8().await.unwrap());
        }
        let head = String::from_utf8(data).unwrap().to_ascii_lowercase();
        assert!(head.starts_with(&format!("get /{path} ")), "{head}");
        (socket, head)
    }

    async fn entry(
        &self,
        feed: &HttpFeed,
        s: &MediaSchedule,
        stop: &CancellationToken,
    ) -> FeedEntry {
        let serve = async {
            let (mut socket, _) = self.request("feed").await;
            let body = format!(
                r#"<rss><channel><item><title>Creator S01E04 [1080p] [简中]</title><guid>race4</guid><enclosure url="{}/clip.mp4" type="video/mp4" length="{}"/></item></channel></rss>"#,
                self.url,
                self.video.len()
            );
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        };
        let (entries, ()) = tokio::join!(feed.poll(s, stop), serve);
        let mut entries = entries.unwrap();
        assert_eq!(entries.len(), 1);
        entries.pop().unwrap()
    }

    async fn range(&self, (start, end): (usize, usize)) -> TcpStream {
        let (socket, head) = self.request("clip.mp4").await;
        assert!(
            head.lines()
                .any(|line| line == format!("range: bytes={start}-{end}")),
            "{head}"
        );
        if (start, end) != PROBE {
            assert!(head.lines().any(|line| line == "if-match: \"race\""));
        }
        socket
    }

    async fn reply(&self, socket: &mut TcpStream, (start, end): (usize, usize)) {
        let bytes = &self.video[start..=end];
        let header = format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{}\r\nETag: \"race\"\r\nConnection: close\r\n\r\n",
            bytes.len(),
            self.video.len()
        );
        socket.write_all(header.as_bytes()).await.unwrap();
        socket.write_all(bytes).await.unwrap();
    }

    async fn serve(&self, ranges: &[(usize, usize)]) {
        for &range in ranges {
            self.reply(&mut self.range(range).await, range).await;
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum First {
    Torrent,
    Http,
}

async fn contend(
    first: First,
    origin: &Origin,
    s: &MediaSchedule,
    feed: &HttpFeed,
    entry: &FeedEntry,
    torrent: &LoopbackTorrent,
    m: &EpisodeMatch,
) -> Claim {
    let stop = CancellationToken::new();
    let (send, mut progress) = watch::channel(BtProgress::default());
    let mut http = Box::pin(feed.download(s, entry, m, &stop));
    let mut peer = Box::pin(torrent.download(s, m, &stop, send, NonZeroU32::new(512 * 1024)));

    // Hold the probe before admission, or the tail after the first admitted write.
    // Both contenders are live, but only the owner may create recovery files.
    let mut held = tokio::select! {
        result = &mut http => panic!("HTTP ended before the barrier: {result:?}"),
        socket = async {
            if first == First::Torrent {
                origin.range(PROBE).await
            } else {
                origin.serve(&[PROBE,(0,CHUNK-1)]).await;
                origin.range((CHUNK,origin.video.len()-1)).await
            }
        } => socket,
    };
    if first == First::Torrent {
        tokio::select! {
            result = &mut peer => panic!("BT ended before the barrier: {result:?}"),
            result = progress.wait_for(|p| p.verified > 0) => {
                let p = *result.unwrap();
                assert_eq!(p.restored,0);
                assert!(p.verified < p.total);
            }
        }
    }
    let pending = s.pending().await.unwrap();
    assert_eq!(pending.len(), 1);
    let claim = &pending[0];
    assert_eq!(claim.target, m.target);
    assert_eq!(claim.expected, Transfer::Missing);
    assert_eq!(
        claim.release.object.starts_with("bt-"),
        first == First::Torrent
    );
    let loser = match first {
        First::Torrent => {
            origin.reply(&mut held, PROBE).await;
            (&mut http).await
        }
        First::Http => (&mut peer).await,
    };
    assert!(matches!(loser, Err(Error::Conflict)), "{loser:?}");
    assert_eq!(s.pending().await.unwrap(), pending);
    stop.cancel();
    let interrupted = match first {
        First::Torrent => peer.await,
        First::Http => {
            assert_eq!(progress.borrow().total, 0);
            let result = http.await;
            assert!(held.read_u8().await.is_err());
            result
        }
    };
    assert!(matches!(interrupted, Err(Error::Closed)), "{interrupted:?}");
    assert_eq!(s.pending().await.unwrap(), pending);
    pending.into_iter().next().unwrap()
}

fn empty(path: &Path) {
    assert!(
        path.read_dir().unwrap().next().is_none(),
        "{}",
        path.display()
    );
}

async fn race(first: First) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let seed = root.join("seed");
    let staging = root.join("downloads");
    for path in [&seed, &staging] {
        fs::create_dir(path).unwrap();
    }
    let (video, bytes, probe) = synthetic_mp4(&seed);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut origin = Origin {
        url: format!("http://{}", listener.local_addr().unwrap()),
        listener,
        video: bytes.clone(),
    };
    // Mark both ranges in the MP4 free box without changing the length or video.
    origin.video[CHUNK - 1] ^= 1;
    origin.video[CHUNK] ^= 1;
    let (winner, loser) = match first {
        First::Torrent => (&bytes, &origin.video),
        First::Http => (&origin.video, &bytes),
    };
    let m = EpisodeMatch {
        target: missing().target,
        kind: ReleaseKind::Single,
        height: 1080,
        simplified_chinese: true,
        subtitle_group: None,
    };
    let open_feed = |s: &MediaSchedule| {
        HttpFeed::new(
            s,
            "fixture",
            format!("{}/feed", origin.url).parse().unwrap(),
            staging.clone(),
            probe.clone(),
        )
        .unwrap()
    };
    let prepare =
        || LoopbackTorrent::prepare("fixture", video.clone(), staging.clone(), probe.clone());
    let stop = CancellationToken::new();
    let f = super::rss_receipt::open(root).await;
    let (s, item) = f.subscribe().await;
    f.store
        .library("media")
        .unwrap()
        .media()
        .initialize()
        .await
        .unwrap();
    let feed = open_feed(&s);
    let entry = origin.entry(&feed, &s, &stop).await;
    let torrent = prepare().await.unwrap();
    let mut paused = missing();
    paused.transfer = Transfer::ManualPause;
    assert_eq!(s.observe(&paused).await.unwrap(), Decision::Skip);
    let (send, _) = watch::channel(BtProgress::default());
    assert_eq!(
        torrent.download(&s, &m, &stop, send, None).await.unwrap(),
        Download::Skipped
    );
    assert_eq!(
        feed.download(&s, &entry, &m, &stop).await.unwrap(),
        Download::Skipped
    );
    assert!(s.pending().await.unwrap().is_empty());
    empty(&staging);
    s.observe(&missing()).await.unwrap();
    let other = LoopbackTorrent::prepare("other", video.clone(), staging.clone(), probe.clone())
        .await
        .unwrap();
    let (send, _) = watch::channel(BtProgress::default());
    assert!(matches!(
        other.download(&s, &m, &stop, send, None).await,
        Err(Error::Disabled)
    ));
    let unauthorized = HttpFeed::new(
        &s,
        "other",
        format!("{}/feed", origin.url).parse().unwrap(),
        staging.clone(),
        probe.clone(),
    )
    .unwrap();
    assert!(matches!(
        unauthorized.poll(&s, &stop).await,
        Err(Error::Disabled)
    ));
    drop((other, unauthorized));
    assert!(s.pending().await.unwrap().is_empty());
    empty(&staging);
    let claim = Box::pin(contend(first, &origin, &s, &feed, &entry, &torrent, &m)).await;
    let command = staging.join(&claim.command);
    let lock = match first {
        First::Torrent => {
            assert!(command.join("fixture.mp4").is_file());
            assert_eq!(staging.read_dir().unwrap().count(), 1);
            command
        }
        First::Http => {
            assert_eq!(staging.read_dir().unwrap().count(), 2);
            assert_eq!(
                blake3::hash(&fs::read(command.with_extension("part")).unwrap()),
                blake3::hash(&winner[..CHUNK])
            );
            command.with_extension("chunks")
        }
    };
    fs::File::open(lock).unwrap().try_lock().unwrap();
    drop((s, torrent, feed, entry));
    f.close().await;

    let mut publication = None;
    let mut batch = None;
    for replay in [false, true] {
        let f = super::rss_receipt::open(root).await;
        let s = MediaSchedule::open(&f.store, "media", &item.item_id)
            .await
            .unwrap();
        let feed = open_feed(&s);
        let entry = origin.entry(&feed, &s, &stop).await;
        let torrent = prepare().await.unwrap();
        if !replay {
            let (send, progress) = watch::channel(BtProgress::default());
            assert_eq!(s.pending().await.unwrap(), [claim.clone()]);
            let http = Box::pin(feed.download(&s, &entry, &m, &stop));
            let peer = Box::pin(torrent.download(&s, &m, &stop, send, None));
            let published = match first {
                First::Torrent => {
                    let (result, ()) = tokio::join!(http, origin.serve(&[PROBE]));
                    assert!(matches!(result, Err(Error::Conflict)), "{result:?}");
                    assert_eq!(s.pending().await.unwrap(), [claim.clone()]);
                    let done = peer.await.unwrap();
                    let p = *progress.borrow();
                    assert!(p.restored > 0 && p.restored < p.total);
                    assert_eq!(p.verified, winner.len() as u64);
                    done
                }
                First::Http => {
                    let result = peer.await;
                    assert!(matches!(result, Err(Error::Conflict)), "{result:?}");
                    assert_eq!(progress.borrow().total, 0);
                    assert_eq!(s.pending().await.unwrap(), [claim.clone()]);
                    let ranges = [PROBE, (CHUNK, winner.len() - 1)];
                    let (result, ()) = tokio::join!(http, origin.serve(&ranges));
                    result.unwrap()
                }
            };
            publication = Some(published);
        }
        let Some(Download::Published { file_id, clip_id }) = &publication else {
            panic!("missing publication")
        };
        let (send_retry, retry) = watch::channel(BtProgress::default());
        let (http, peer) = tokio::join!(
            Box::pin(feed.download(&s, &entry, &m, &stop)),
            Box::pin(torrent.download(&s, &m, &stop, send_retry, None))
        );
        assert_eq!(http.unwrap(), Download::Skipped);
        assert_eq!(peer.unwrap(), Download::Skipped);
        assert_eq!(retry.borrow().total, 0);
        assert!(s.pending().await.unwrap().is_empty());
        let library = f.store.library("media").unwrap();
        let intent = ItemCommandIntent {
            operation: "media-download".into(),
            content_digest: *blake3::hash(
                &serde_json::to_vec(&(item.item_id.as_str(), &claim)).unwrap(),
            )
            .as_bytes(),
        };
        let receipt = library
            .command_intent_receipt(claim.command.clone(), intent)
            .await
            .unwrap()
            .unwrap();
        assert!(receipt.mutation.receipt.applied && receipt.mutation.receipt.durable);
        assert_eq!(receipt.mutation.created_items.get("file"), Some(file_id));
        assert_eq!(receipt.outcome, clip_id.as_bytes());
        let id = receipt.mutation.receipt.batch_id;
        if let Some(prior) = batch.replace(id.clone()) {
            assert_eq!(prior, id);
        }
        let (clips, next) = library.media().filed_clips(String::new()).await.unwrap();
        assert!(next.is_none());
        assert_eq!(clips.len(), 1);
        assert_eq!(&clips[0].clip_id, clip_id);
        assert_eq!(clips[0].season, "1");
        assert_eq!(clips[0].episode, "4");
        assert_eq!(clips[0].cut, m.target.edition);
        let files = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::Filter {
                        filter: ItemFilter {
                            types: vec![FILE_TYPE.into()],
                            properties: vec![],
                        },
                    },
                    order: vec![],
                },
                String::new(),
                2,
            )
            .await
            .unwrap();
        assert_eq!(files.entries.len(), 1);
        assert_eq!(&files.entries[0].item.id, file_id);
        let rows = library.media().clip_files(clip_id).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].local_ready);
        assert_eq!(&rows[0].item_id, file_id);
        let cas = f.owner.files().unwrap().store();
        let hash = blake3::hash(winner);
        assert_eq!(rows[0].file.hash, hash.to_hex().to_string());
        assert_eq!(
            blake3::hash(&fs::read(cas.ready_path(&rows[0].file.hash).unwrap()).unwrap()),
            hash
        );
        assert!(
            matches!(cas.ready_path(&blake3::hash(loser).to_hex().to_string()),Err(weft_core::files::FileError::Io(e)) if e.kind()==std::io::ErrorKind::NotFound)
        );
        empty(&staging);
        empty(&root.join("cas/staging"));
        drop((s, feed, torrent, library, cas));
        f.close().await;
    }
    dir.close().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ffmpeg and ffprobe on PATH and 40 GiB of free space"]
async fn torrent_claim_survives_http_race_and_restart() {
    tokio::time::timeout(Duration::from_secs(150), Box::pin(race(First::Torrent)))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ffmpeg and ffprobe on PATH and 40 GiB of free space"]
async fn http_claim_survives_torrent_race_and_restart() {
    tokio::time::timeout(Duration::from_secs(150), Box::pin(race(First::Http)))
        .await
        .unwrap();
}
