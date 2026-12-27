use super::*;
use crate::w2s_contracts::base_draft;
use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};
use weft_core::service::Owner;
use weft_storage::Store;

fn episode(season: u32, number: u32) -> Episode {
    Episode { season, number }
}

fn release() -> Release {
    Release {
        source: "primary".into(),
        object: "episode".into(),
        revision: "v1".into(),
        length: 5000,
        kind: ReleaseKind::Single,
        height: 1080,
        simplified_chinese: true,
        subtitle_group: Some("group".into()),
    }
}

fn missing() -> Observation {
    Observation {
        target: Target {
            episode: episode(1, 4),
            edition: "original".into(),
        },
        transfer: Transfer::Missing,
        unidentified_pending: false,
        online_mapping: false,
        releases: vec![release()],
    }
}

fn bt(bytes: u64, bytes_per_second: u64) -> Transfer {
    Transfer::Downloading {
        task: "bt-4".into(),
        generation: 1,
        bytes,
        bytes_per_second,
    }
}

fn proof() -> RangeProof {
    RangeProof {
        source: "primary".into(),
        object: "episode".into(),
        revision: "v1".into(),
        status: 206,
        start: 0,
        end_inclusive: 255,
        total: 5000,
        bytes_read: 256,
        valid_header: true,
    }
}

#[test]
fn scope_and_reservation_replay() {
    let mut p = Preferences::online_only();
    let known = [episode(1, 10), episode(2, 3), episode(1, 2)];
    assert!(!p.includes(known[0]));
    p.pick(known);
    p.set_scope(Some(1), Scope::New, &known);
    assert!(p.includes(known[1]));
    assert!(!p.includes(known[2]));
    assert!(!p.includes(known[0]));
    assert!(p.includes(episode(1, 11)));
    p.set_scope(None, Scope::New, &known);
    assert!(!p.includes(known[1]));
    assert!(p.includes(episode(2, 4)));
    assert!(p.includes(episode(3, 1)));
    p.set_scope(Some(2), Scope::Off, &[]);
    p.pick([known[1]]);
    assert!(p.includes(known[1]));
    assert!(!p.includes(episode(2, 4)));
    p.set_scope(None, Scope::All, &[]);
    assert!(p.includes(episode(2, 4)));
    p.set_scope(None, Scope::Off, &[]);
    assert!(!p.includes(known[1]));
    p.next_season = Some(3);
    assert!(!p.accept_next(1, 3, true));
    assert!(!p.accept_next(2, 3, false));
    assert!(p.accept_next(2, 3, true));
    assert!(p.includes(episode(3, 1)));
    assert!(!p.accept_next(2, 3, true));
}

#[test]
fn release_eligibility_and_priority() {
    let mut p = Preferences::animation();
    let mut candidates: Vec<_> = [
        ReleaseKind::Trailer,
        ReleaseKind::Special,
        ReleaseKind::Pack,
        ReleaseKind::Ambiguous,
    ]
    .into_iter()
    .map(|kind| Release { kind, ..release() })
    .collect();
    candidates.push(Release {
        simplified_chinese: false,
        ..release()
    });
    candidates.push(Release {
        height: 720,
        ..release()
    });
    assert_eq!(p.select(&candidates), None);
    p.subtitle_group = Some("group".into());
    candidates.push(Release {
        subtitle_group: None,
        ..release()
    });
    assert_eq!(p.select(&candidates), None);
    candidates.push(release());
    candidates.push(Release {
        source: "second".into(),
        ..release()
    });
    p.sources = vec!["second".into(), "primary".into()];
    assert_eq!(p.select(&candidates).unwrap().source, "second");
    p.height = Some(720);
    assert_eq!(p.select(&candidates).unwrap().height, 720);
}

pub(super) struct Fixture {
    pub(super) owner: Arc<Owner>,
    db: Store,
    pub(super) store: ManagementStore,
    now: Arc<AtomicI64>,
}

impl Fixture {
    pub(super) async fn open(url: &str) -> Self {
        let owner = Owner::open(url).await.unwrap();
        let db = Store::open(url).await.unwrap();
        let now = Arc::new(AtomicI64::new(1));
        let clock = now.clone();
        let mut store = ManagementStore::open(&db)
            .await
            .unwrap()
            .with_clock(Arc::new(move || clock.load(Ordering::SeqCst)));
        store.attach_owner(&owner);
        store
            .library("media")
            .unwrap()
            .catalog()
            .initialize()
            .await
            .unwrap();
        Self {
            owner,
            db,
            store,
            now,
        }
    }
    async fn subscribe(
        &self,
    ) -> (
        MediaSchedule,
        trove_core::library::catalog::SubscriptionItem,
    ) {
        let item = self
            .store
            .library("media")
            .unwrap()
            .catalog()
            .ensure_subscription(
                id(),
                base_draft(&self.store.node_id, "fixture", "series", None),
            )
            .await
            .unwrap();
        let schedule = MediaSchedule::open(&self.store, "media", &item.item_id)
            .await
            .unwrap();
        schedule
            .configure(item.revision, Preferences::animation())
            .await
            .unwrap();
        (schedule, item)
    }
    fn tick(&self, ms: i64) {
        self.now.fetch_add(ms, Ordering::SeqCst);
    }
    pub(super) async fn close(self) {
        drop(self.store);
        self.db.close().await.unwrap();
        self.owner.close().await.unwrap();
    }
}

#[tokio::test]
async fn restart_racing_claims_and_duplicate_publication() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("replay.db").display());
    let f = Fixture::open(&url).await;
    let (s, item) = f.subscribe().await;
    let mut observation = missing();
    assert_eq!(
        s.observe(&observation).await.unwrap(),
        Decision::WaitUntil(1 + WAIT_MS)
    );
    drop(s);
    f.close().await;
    let f = Fixture::open(&url).await;
    let s = MediaSchedule::open(&f.store, "media", &item.item_id)
        .await
        .unwrap();
    assert_eq!(
        s.preferences().await.unwrap(),
        Some(Preferences::animation())
    );
    f.tick(WAIT_MS - 1);
    assert_eq!(
        s.observe(&observation).await.unwrap(),
        Decision::WaitUntil(1 + WAIT_MS)
    );
    f.tick(1);
    let Decision::Probe(probe) = s.observe(&observation).await.unwrap() else {
        panic!()
    };
    let other = MediaSchedule::open(&f.store, "media", &item.item_id)
        .await
        .unwrap();
    let evidence = proof();
    let (a, b) = tokio::join!(
        s.confirm(&probe, &evidence, &observation),
        other.confirm(&probe, &evidence, &observation)
    );
    let claim = match (a.unwrap(), b.unwrap()) {
        (Decision::Claimed(c), Decision::Pending(other))
        | (Decision::Pending(other), Decision::Claimed(c)) => {
            assert_eq!(c, other);
            c
        }
        other => panic!("{other:?}"),
    };
    assert!(s.relinquish().await.is_err());
    drop((s, other));
    f.close().await;
    let f = Fixture::open(&url).await;
    let s = MediaSchedule::open(&f.store, "media", &item.item_id)
        .await
        .unwrap();
    assert_eq!(s.pending().await.unwrap(), std::slice::from_ref(&claim));
    assert_eq!(
        s.observe(&observation).await.unwrap(),
        Decision::Pending(claim.clone())
    );
    assert!(s.recheck(&claim, &proof(), &observation).await.unwrap());
    observation.transfer = Transfer::ManualPause;
    assert!(!s.recheck(&claim, &proof(), &observation).await.unwrap());
    observation.transfer = Transfer::Missing;
    s.finish(&claim, Outcome::Published).await.unwrap();
    s.finish(&claim, Outcome::Published).await.unwrap();
    assert_eq!(s.observe(&observation).await.unwrap(), Decision::Skip);
    observation.online_mapping = true;
    observation.target.edition = "v2".into();
    observation.releases[0].revision = "v2".into();
    assert!(matches!(
        s.observe(&observation).await.unwrap(),
        Decision::Probe(_)
    ));
    drop(s);
    f.close().await;
}

#[tokio::test]
async fn stalled_download_requires_continuity_valid_evidence_and_recheck() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!("sqlite:{}", dir.path().join("stall.db").display())).await;
    let (s, item) = f.subscribe().await;
    let mut sample = missing();
    sample.online_mapping = true;
    sample.transfer = bt(10, 0);
    assert_eq!(
        s.observe(&sample).await.unwrap(),
        Decision::WaitUntil(1 + WAIT_MS)
    );
    f.tick(WAIT_MS);
    sample.transfer = bt(12, 0);
    assert_eq!(
        s.observe(&sample).await.unwrap(),
        Decision::WaitUntil(1 + 2 * WAIT_MS)
    );
    f.tick(WAIT_MS);
    sample.transfer = bt(12, 1);
    assert_eq!(s.observe(&sample).await.unwrap(), Decision::Skip);
    sample.transfer = bt(12, 0);
    assert_eq!(
        s.observe(&sample).await.unwrap(),
        Decision::WaitUntil(1 + 3 * WAIT_MS)
    );
    f.tick(WAIT_MS);
    let Decision::Probe(probe) = s.observe(&sample).await.unwrap() else {
        panic!()
    };
    for invalid in [
        RangeProof {
            status: 200,
            ..proof()
        },
        RangeProof {
            total: 4999,
            ..proof()
        },
        RangeProof {
            valid_header: false,
            ..proof()
        },
        RangeProof {
            revision: "v2".into(),
            ..proof()
        },
        RangeProof {
            bytes_read: 1,
            ..proof()
        },
        RangeProof {
            start: 1,
            ..proof()
        },
    ] {
        assert!(s.confirm(&probe, &invalid, &sample).await.is_err());
    }
    sample.releases[0].revision = "v2".into();
    assert!(matches!(
        s.confirm(&probe, &proof(), &sample).await.unwrap(),
        Decision::Probe(_)
    ));
    assert!(s.pending().await.unwrap().is_empty());
    sample.releases[0].revision = "v1".into();
    sample.transfer = bt(13, 0);
    assert_eq!(
        s.confirm(&probe, &proof(), &sample).await.unwrap(),
        Decision::WaitUntil(1 + 4 * WAIT_MS)
    );
    assert!(s.pending().await.unwrap().is_empty());
    f.tick(WAIT_MS);
    let Decision::Probe(probe) = s.observe(&sample).await.unwrap() else {
        panic!()
    };
    sample.unidentified_pending = true;
    assert_eq!(
        s.confirm(&probe, &proof(), &sample).await.unwrap(),
        Decision::Skip
    );
    sample.unidentified_pending = false;
    assert!(matches!(
        s.observe(&sample).await.unwrap(),
        Decision::WaitUntil(_)
    ));
    f.tick(WAIT_MS);
    let Decision::Probe(probe) = s.observe(&sample).await.unwrap() else {
        panic!()
    };
    sample.transfer = Transfer::ManualPause;
    assert_eq!(
        s.confirm(&probe, &proof(), &sample).await.unwrap(),
        Decision::Skip
    );
    sample.transfer = bt(13, 0);
    assert!(matches!(
        s.observe(&sample).await.unwrap(),
        Decision::WaitUntil(_)
    ));
    f.tick(WAIT_MS);
    let Decision::Probe(probe) = s.observe(&sample).await.unwrap() else {
        panic!()
    };
    let Decision::Claimed(claim) = s.confirm(&probe, &proof(), &sample).await.unwrap() else {
        panic!()
    };
    assert_eq!(claim.expected, bt(13, 0));
    s.finish(&claim, Outcome::Aborted).await.unwrap();
    sample.transfer = Transfer::RulePaused {
        task: "bt-4".into(),
        command: claim.command.clone(),
    };
    assert_eq!(
        s.observe(&sample).await.unwrap(),
        Decision::Resume {
            task: "bt-4".into(),
            command: claim.command
        }
    );
    sample.transfer = Transfer::ManualPause;
    assert_eq!(s.observe(&sample).await.unwrap(), Decision::Skip);
    s.configure(item.revision, Preferences::online_only())
        .await
        .unwrap();
    sample.transfer = bt(15, 0);
    let Decision::Pause { task, command } = s.observe(&sample).await.unwrap() else {
        panic!()
    };
    s.configure(item.revision, Preferences::animation())
        .await
        .unwrap();
    sample.transfer = Transfer::RulePaused {
        task: task.clone(),
        command: id(),
    };
    assert_eq!(s.observe(&sample).await.unwrap(), Decision::Skip);
    sample.transfer = Transfer::RulePaused {
        task: task.clone(),
        command: command.clone(),
    };
    assert_eq!(
        s.observe(&sample).await.unwrap(),
        Decision::Resume { task, command }
    );
    drop(s);
    f.close().await;
}

#[tokio::test]
async fn catalog_revocation_and_handoff_fence_stale_probes() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        dir.path().join("handoff.db").display()
    ))
    .await;
    let (s, item) = f.subscribe().await;
    let mut sample = missing();
    sample.online_mapping = true;
    let Decision::Probe(probe) = s.observe(&sample).await.unwrap() else {
        panic!()
    };
    s.relinquish().await.unwrap();
    assert!(matches!(
        s.configure(item.revision, Preferences::animation()).await,
        Err(Error::Conflict)
    ));
    assert!(s.confirm(&probe, &proof(), &sample).await.is_err());
    let mut config = item.subscription.config;
    config.enabled = false;
    let paused = f
        .store
        .library("media")
        .unwrap()
        .catalog()
        .update_subscription(
            id(),
            item.item_id.clone(),
            item.revision,
            config.clone(),
            false,
        )
        .await
        .unwrap();
    assert!(matches!(s.observe(&sample).await, Err(Error::Disabled)));
    config.enabled = true;
    config.execution_node_id = "other".into();
    let updated = f
        .store
        .library("media")
        .unwrap()
        .catalog()
        .update_subscription(id(), item.item_id, paused.revision, config, true)
        .await
        .unwrap();
    assert!(matches!(
        s.configure(updated.revision, Preferences::animation())
            .await,
        Err(Error::Disabled)
    ));
    assert!(matches!(s.observe(&sample).await, Err(Error::Disabled)));
    assert!(s.pending().await.unwrap().is_empty());
    drop(s);
    f.close().await;
}

/// Synthetic partition of the observed 6-series totals. No private titles,
/// locations or provider metadata are needed to replay these decisions.
#[tokio::test]
async fn library_distribution_replay() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        dir.path().join("library.db").display()
    ))
    .await;
    let mut local = 0;
    let mut online = 0;
    let mut probes = 0;
    for (series, count) in [16, 16, 16, 16, 14, 14].into_iter().enumerate() {
        let item = f
            .store
            .library("media")
            .unwrap()
            .catalog()
            .ensure_subscription(
                id(),
                base_draft(
                    &f.store.node_id,
                    "fixture",
                    &format!("series-{series}"),
                    None,
                ),
            )
            .await
            .unwrap();
        let schedule = MediaSchedule::open(&f.store, "media", &item.item_id)
            .await
            .unwrap();
        let mut preferences = if series < 3 {
            Preferences::animation()
        } else {
            Preferences::online_only()
        };
        if series == 3 {
            preferences.next_season = Some(2);
        }
        schedule
            .configure(item.revision, preferences)
            .await
            .unwrap();
        for number in 1..=count {
            let mut sample = missing();
            sample.target.episode.number = number;
            if number <= 9 {
                local += 1;
                sample.transfer = Transfer::Local;
            } else {
                online += 1;
                sample.online_mapping = true;
            }
            match schedule.observe(&sample).await.unwrap() {
                Decision::Skip => assert!(number <= 9 || series >= 3),
                Decision::Probe(_) => {
                    assert!(number > 9 && series < 3);
                    probes += 1;
                }
                other => panic!("{other:?}"),
            }
        }
    }
    assert_eq!((local, online, probes), (54, 38, 21));
    f.close().await;
}

pub(super) fn synthetic_mp4(
    root: &std::path::Path,
) -> (std::path::PathBuf, Vec<u8>, std::path::PathBuf) {
    let video = root.join("fixture.mp4");
    let status = std::process::Command::new("ffmpeg")
        .args([
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "color=blue:s=64x64:r=10",
            "-t",
            "1",
            "-c:v",
            "mpeg4",
            "-threads",
            "1",
        ])
        .arg(&video)
        .status()
        .unwrap();
    assert!(status.success());
    let mut bytes = std::fs::read(&video).unwrap();
    let chunk = 4 * 1024 * 1024_usize;
    bytes.extend((chunk as u32).to_be_bytes());
    bytes.extend(b"free");
    bytes.resize(bytes.len() + chunk - 8, 0);
    let start = bytes.len() - chunk + 8;
    for (index, byte) in bytes[start..].iter_mut().enumerate() {
        *byte = (1 + index % 251) as u8;
    }
    std::fs::write(&video, &bytes).unwrap();
    let probe = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|d| d.join("ffprobe"))
        .find(|p| p.is_file())
        .unwrap();
    (video, bytes, probe)
}

/// Exercise the native NAS path with real MP4 bytes and a local range server.
#[tokio::test]
#[ignore = "requires ffmpeg and ffprobe on PATH and 40 GiB of free space"]
async fn rss_resume_import_and_replay() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use weft_core::CancellationToken;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (_, bytes, probe) = synthetic_mp4(root);
    let chunk = 4 * 1024 * 1024_usize;
    let length = bytes.len();
    let expected = bytes.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let enclosure = format!(
        r#"<item><title>Creator S01E04 [1080p] [简中]</title><guid>release4</guid><enclosure url="{origin}/clip.mp4" type="video/mp4" length="{length}"/></item>"#
    );
    let rss = format!("<rss version=\"2.0\"><channel>{enclosure}{enclosure}</channel></rss>");
    let other = enclosure
        .replace("E04", "E05")
        .replace("release4", "release5")
        .replace("clip.mp4", "other.mp4");
    let two = format!("<rss><channel>{enclosure}{other}</channel></rss>");
    let hits = Arc::new(std::sync::Mutex::new(Vec::new()));
    let requests = hits.clone();
    let interrupt = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let interrupt_next = interrupt.clone();
    let low = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let serve_low = low.clone();
    let mut alternate = bytes.clone();
    alternate[chunk - 1] ^= 1;
    let expected_low = alternate.clone();
    let server = tokio::spawn(async move {
        let rss_low = rss
            .replace("1080p", "720p")
            .replace("release4", "release4-low")
            .replace("/clip.mp4", "/low.mp4");
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
            assert!(!request.starts_with("get /other.mp4 "));
            if request.starts_with("get /feed ") || request.starts_with("get /two ") {
                let rss = if request.starts_with("get /two ") {
                    &two
                } else if serve_low.load(Ordering::SeqCst) {
                    &rss_low
                } else {
                    &rss
                };
                socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{rss}",rss.len()).as_bytes()).await.unwrap();
                continue;
            }
            let (start, end) = request
                .lines()
                .find_map(|l| l.strip_prefix("range: bytes="))
                .unwrap()
                .split_once('-')
                .unwrap();
            let (start, end) = (
                start.parse::<usize>().unwrap(),
                end.parse::<usize>().unwrap(),
            );
            requests.lock().unwrap().push((start, end));
            if end != 4095 {
                assert!(request.contains("if-match: \"r1\""));
            }
            socket.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{length}\r\nETag: \"r1\"\r\nConnection: close\r\n\r\n", end-start+1).as_bytes()).await.unwrap();
            if start == chunk && interrupt_next.swap(false, Ordering::SeqCst) {
                continue;
            }
            let data = if request.starts_with("get /low.mp4 ") {
                &alternate
            } else {
                &bytes
            };
            socket.write_all(&data[start..=end]).await.unwrap();
        }
    });
    let db = format!("sqlite:{}", root.join("rss.db").display());
    let mut f = Fixture::open(&db).await;
    let cas = root.join("cas");
    f.owner
        .attach_files(weft_core::files::FileStore::open(&cas).unwrap())
        .unwrap();
    f.store
        .attach_host_operations(root.join("logs"), cas.clone());
    let (s, item) = f.subscribe().await;
    let library = f.store.library("media").unwrap();
    library.media().initialize().await.unwrap();
    let stop = CancellationToken::new();
    let make_feed = |s: &MediaSchedule, provider: &str| {
        HttpFeed::new(
            s,
            provider,
            format!("{origin}/feed").parse().unwrap(),
            root.into(),
            probe.clone(),
        )
        .unwrap()
    };
    let feed = make_feed(&s, "fixture");
    let unauthorized = make_feed(&s, "other");
    assert!(matches!(
        unauthorized.poll(&s, &stop).await,
        Err(Error::Disabled)
    ));
    let entries = feed.poll(&s, &stop).await.unwrap();
    assert_eq!(entries.len(), 1);
    let m = EpisodeMatch {
        target: missing().target,
        kind: ReleaseKind::Single,
        height: 1080,
        simplified_chinese: true,
        subtitle_group: None,
    };
    let mut observed = missing();
    observed.transfer = Transfer::ManualPause;
    assert_eq!(s.observe(&observed).await.unwrap(), Decision::Skip);
    assert_eq!(
        feed.download(&s, &entries[0], &m, &stop).await.unwrap(),
        Download::Skipped
    );
    s.observe(&missing()).await.unwrap();
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(matches!(
        feed.download(&s, &entries[0], &m, &cancelled).await,
        Err(Error::Closed)
    ));
    assert!(matches!(
        unauthorized.download(&s, &entries[0], &m, &stop).await,
        Err(Error::Disabled)
    ));
    assert!(s.pending().await.unwrap().is_empty());
    assert!(feed.download(&s, &entries[0], &m, &stop).await.is_err());
    let claim = s.pending().await.unwrap().pop().unwrap();
    let part = root.join(format!("{}.part", claim.command));
    assert_eq!(std::fs::metadata(&part).unwrap().len(), chunk as u64);
    drop((library, s, feed));
    f.close().await;

    let mut f = Fixture::open(&db).await;
    f.owner
        .attach_files(weft_core::files::FileStore::open(&cas).unwrap())
        .unwrap();
    f.store.attach_host_operations(root.join("logs"), cas);
    let s = MediaSchedule::open(&f.store, "media", &item.item_id)
        .await
        .unwrap();
    let feed = make_feed(&s, "fixture");
    let entries = feed.poll(&s, &stop).await.unwrap();
    let mut report = feed.refresh(&s, Some(1), &stop).await.unwrap();
    assert!(report.failed.is_empty(), "{:?}", report.failed);
    assert_eq!(report.discovered, 1);
    let Download::Published { file_id, clip_id } = report.published.pop().unwrap() else {
        panic!()
    };
    assert!(!part.exists());
    assert!(s.pending().await.unwrap().is_empty());
    let library = f.store.library("media").unwrap();
    let file = library
        .get(file_id.clone())
        .await
        .unwrap()
        .summary
        .file
        .unwrap();
    assert_eq!(file.size, length as u64);
    let rows = library.media().clip_files(&clip_id).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].local_ready);
    let local = f
        .owner
        .files()
        .unwrap()
        .ready_path(&file.hash)
        .await
        .unwrap();
    assert_eq!(std::fs::read(local).unwrap(), expected);
    assert_eq!(
        feed.download(&s, &entries[0], &m, &stop).await.unwrap(),
        Download::Skipped
    );
    use trove_core::library::{
        ItemPredicate, ItemQuery, ItemQueryScope, catalog::ARTIFACT_FILE_RELATION,
    };
    let children = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: clip_id,
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: ItemPredicate::Ids { ids: vec![file_id] },
                order: vec![],
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(children.entries.len(), 1);
    let mut config = item.subscription.config;
    config.enabled = false;
    library
        .catalog()
        .update_subscription(id(), item.item_id, item.revision, config, false)
        .await
        .unwrap();
    assert!(matches!(
        feed.download(&s, &entries[0], &m, &stop).await,
        Err(Error::Disabled)
    ));
    assert_eq!(
        *hits.lock().unwrap(),
        [
            (0, 4095),
            (0, chunk - 1),
            (chunk, length - 1),
            (0, 4095),
            (chunk, length - 1)
        ]
    );
    // Replay the same enclosure through a separate manual local grant and
    // the exact verifier selected by iOS, without supplying an executable.
    let grant = LocalRss::approve(
        &f.store,
        "media",
        "Creator".into(),
        format!("{origin}/feed"),
        RssScope::All,
    )
    .await
    .unwrap();
    let local = MediaSchedule::open(&f.store, "media", &grant)
        .await
        .unwrap();
    let refresh = || local.refresh_rss(root.into(), VideoProbe::Portable, &stop);
    local
        .set_rss_filters(Some(1080), None, false)
        .await
        .unwrap();
    interrupt.store(true, Ordering::SeqCst);
    assert_eq!(refresh().await.unwrap().failed.len(), 1);
    let old = local.pending().await.unwrap().pop().unwrap();
    let old_path = root.join(format!("{}.part", old.command));
    let busy = std::fs::File::open(&old_path).unwrap();
    busy.try_lock().unwrap();
    low.store(true, Ordering::SeqCst);
    local.set_rss_filters(Some(720), None, false).await.unwrap();
    assert!(matches!(refresh().await, Err(Error::Conflict)));
    assert_eq!(local.pending().await.unwrap(), std::slice::from_ref(&old));
    drop(busy);
    local.set_rss_scope(RssScope::Paused).await.unwrap();
    assert!(matches!(refresh().await, Err(Error::Disabled)));
    assert!(old_path.exists());
    local.set_rss_scope(RssScope::All).await.unwrap();
    interrupt.store(true, Ordering::SeqCst);
    let count = hits.lock().unwrap().len();
    assert_eq!(refresh().await.unwrap().failed.len(), 1);
    assert!(!old_path.exists());
    let current = local.pending().await.unwrap().pop().unwrap();
    assert_ne!(current.command, old.command);
    assert_eq!(current.release.height, 720);
    assert_eq!(
        &hits.lock().unwrap()[count..],
        &[(0, 4095), (0, chunk - 1), (chunk, length - 1)]
    );
    let portable = refresh().await.unwrap();
    assert!(portable.failed.is_empty(), "{:?}", portable.failed);
    let [Download::Published { file_id, clip_id }] = portable.published.as_slice() else {
        panic!()
    };
    let rows = library.media().clip_files(clip_id).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].local_ready);
    assert_eq!(&rows[0].item_id, file_id);
    let path = f
        .owner
        .files()
        .unwrap()
        .ready_path(&rows[0].file.hash)
        .await
        .unwrap();
    assert!(std::fs::read(&path).unwrap() == expected_low);

    // Recreate the crash window after apply_intent but before the local ledger
    // commit. A missing blob must leave both the claim and the partial intact.
    let part = root.join(format!("{}.part", current.command));
    std::fs::write(&part, &expected_low).unwrap();
    local
        .change(|state, _, _| {
            let slot = state.slots.get_mut(&current.target.key()?).unwrap();
            assert_eq!(slot.published.take().as_ref(), Some(&current.command));
            slot.pending = Some(current.clone());
            Ok(())
        })
        .await
        .unwrap();
    local
        .set_rss_filters(Some(1080), None, false)
        .await
        .unwrap();
    low.store(false, Ordering::SeqCst);
    let count = hits.lock().unwrap().len();
    let hidden = root.join("held-blob");
    std::fs::rename(&path, &hidden).unwrap();
    assert!(refresh().await.is_err());
    assert_eq!(local.pending().await.unwrap(), [current]);
    assert!(part.exists());
    assert!(!library.media().clip_files(clip_id).await.unwrap()[0].local_ready);
    std::fs::rename(hidden, path).unwrap();
    let recovered = refresh().await.unwrap();
    assert_eq!(recovered.published, portable.published);
    assert!(recovered.failed.is_empty());
    assert!(local.pending().await.unwrap().is_empty());
    assert!(!part.exists());
    let rows = library.media().clip_files(clip_id).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].local_ready);
    let replay = refresh().await.unwrap();
    assert_eq!(replay.skipped, 1);
    assert_eq!(hits.lock().unwrap().len(), count);
    drop(local);
    drop((library, s));
    // The manual consumer runs as its own job after the automatic writer drains.
    // Keep its catalog and transfer polls off the automatic replay's stack.
    tokio::spawn(async move {
        verify_manual_import(f, dir.path(), &origin, probe, &hits).await;
    })
    .await
    .unwrap();
    server.abort();
    let _ = server.await;
}

async fn verify_manual_import(
    f: Fixture,
    root: &std::path::Path,
    origin: &str,
    probe: std::path::PathBuf,
    hits: &std::sync::Mutex<Vec<(usize, usize)>>,
) {
    use weft_core::CancellationToken;
    let db = format!("sqlite:{}", root.join("rss.db").display());
    let stop = CancellationToken::new();
    let count = hits.lock().unwrap().len();
    let key = LocalRss::approve(
        &f.store,
        "media",
        "Creator".into(),
        format!("{origin}/two"),
        RssScope::All,
    )
    .await
    .unwrap();
    let schedule = MediaSchedule::open(&f.store, "media", &key).await.unwrap();
    schedule.set_rss_imports(true).await.unwrap();
    schedule.refresh_rss_calendar(&stop).await.unwrap();
    assert_eq!(hits.lock().unwrap().len(), count);
    let rows = MediaSchedule::import_candidates(&f.store, "media")
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    let ticket = rows.iter().find(|r| r.number == 4).unwrap().ticket.clone();
    let (a, b) = tokio::join!(
        schedule.request_episode(&ticket),
        schedule.request_episode(&ticket)
    );
    let pending = a.unwrap();
    assert_eq!(pending.state, ImportState::Pending);
    assert_eq!(pending, b.unwrap());
    assert_eq!(hits.lock().unwrap().len(), count);
    drop(schedule);
    f.close().await;

    let mut f = Fixture::open(&db).await;
    let cas = root.join("cas");
    f.owner
        .attach_files(weft_core::files::FileStore::open(&cas).unwrap())
        .unwrap();
    f.store.attach_host_operations(root.join("logs"), cas);
    let store = &f.store;
    let cancel = &stop;
    let expected_ticket = &ticket;
    let verifier = &probe;
    let run = MediaSchedule::run_nas(store, "media", cancel, |subscription, request| async move {
        let NasRefresh::Import(request) = request else {
            panic!("expected a manual import")
        };
        assert_eq!(&request, expected_ticket);
        let schedule = MediaSchedule::open(store, "media", &subscription)
            .await
            .unwrap();
        let report = schedule
            .refresh_requested_rss(request, root.into(), verifier.clone(), cancel)
            .await
            .unwrap();
        assert_eq!(report.published.len(), 1);
        cancel.cancel();
    });
    tokio::time::timeout(std::time::Duration::from_secs(15), Box::pin(run))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(hits.lock().unwrap().len(), count + 3);
    f.close().await;

    let f = Fixture::open(&db).await;
    let schedule = MediaSchedule::open(&f.store, "media", &key).await.unwrap();
    assert_eq!(
        schedule.request_episode(&ticket).await.unwrap().state,
        ImportState::Published
    );
    let rows = MediaSchedule::import_candidates(&f.store, "media")
        .await
        .unwrap();
    assert_eq!(
        rows.iter().find(|r| r.number == 5).unwrap().state,
        ImportState::Available
    );
    assert!(matches!(
        schedule
            .refresh_requested_rss(ticket, root.into(), probe, &CancellationToken::new())
            .await,
        Err(Error::Disabled)
    ));
    assert_eq!(hits.lock().unwrap().len(), count + 3);
    f.close().await;
}

#[cfg(feature = "media-bt")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ffmpeg and ffprobe on PATH and 40 GiB of free space"]
async fn local_peer_interrupt_recheck_resume_and_publish() {
    use tokio::sync::watch;
    use weft_core::CancellationToken;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let seed = root.join("seed");
    let staging = root.join("staging");
    std::fs::create_dir(&seed).unwrap();
    std::fs::create_dir(&staging).unwrap();
    let (video, expected, probe) = synthetic_mp4(&seed);
    let db = format!("sqlite:{}", root.join("bt.db").display());
    let f = Fixture::open(&db).await;
    let (s, item) = f.subscribe().await;
    let m = EpisodeMatch {
        target: missing().target,
        kind: ReleaseKind::Single,
        height: 1080,
        simplified_chinese: true,
        subtitle_group: None,
    };
    let bt = LoopbackTorrent::prepare("fixture", video.clone(), staging.clone(), probe.clone())
        .await
        .unwrap();
    let stop = CancellationToken::new();
    let (send, mut receive) = watch::channel(BtProgress::default());
    let interrupt = async {
        while receive.changed().await.is_ok() {
            let current = *receive.borrow_and_update();
            if current.verified > 0 {
                assert!(current.verified < current.total);
                stop.cancel();
                return;
            }
        }
    };
    let (first, _) = tokio::join!(
        bt.download(&s, &m, &stop, send, std::num::NonZeroU32::new(512 * 1024)),
        interrupt
    );
    assert!(matches!(first, Err(Error::Closed)), "{first:?}");
    assert_eq!(receive.borrow().restored, 0);
    let pending = s.pending().await.unwrap();
    assert_eq!(pending.len(), 1);
    let part = staging.join(&pending[0].command).join("fixture.mp4");
    assert!(part.is_file());
    drop((s, bt));
    f.close().await;

    let f = Fixture::open(&db).await;
    f.owner
        .attach_files(weft_core::files::FileStore::open(root.join("cas")).unwrap())
        .unwrap();
    let library = f.store.library("media").unwrap();
    library.media().initialize().await.unwrap();
    let s = MediaSchedule::open(&f.store, "media", &item.item_id)
        .await
        .unwrap();
    assert_eq!(s.pending().await.unwrap(), pending);
    let bt = LoopbackTorrent::prepare("fixture", video, staging, probe)
        .await
        .unwrap();
    let (send, receive) = watch::channel(BtProgress::default());
    let stop = CancellationToken::new();
    let Download::Published { file_id, .. } = bt
        .download(&s, &m, &stop, send.clone(), None)
        .await
        .unwrap()
    else {
        panic!()
    };
    let progress = *receive.borrow();
    assert!(progress.restored > 0 && progress.restored < progress.total);
    assert_eq!(progress.verified, expected.len() as u64);
    assert!(!part.exists());
    let file = library.get(file_id).await.unwrap().summary.file.unwrap();
    let local = f
        .owner
        .files()
        .unwrap()
        .ready_path(&file.hash)
        .await
        .unwrap();
    assert_eq!(
        blake3::hash(&std::fs::read(local).unwrap()),
        blake3::hash(&expected)
    );
    assert!(s.pending().await.unwrap().is_empty());
    assert_eq!(
        bt.download(&s, &m, &stop, send, None).await.unwrap(),
        Download::Skipped
    );
    drop((library, s));
    f.close().await;
}

#[test]
fn explicit_series_match_rejects_packs_remakes_and_ambiguous_numbers() {
    let parse = |title| EpisodeMatch::from_release_name("Blue Skies", Some(2), title);
    let found = parse("[Group] Blue Skies S02E07v2 [1080p] [简中]").unwrap();
    assert_eq!(found.target.episode, episode(2, 7));
    assert_eq!(found.target.edition, "v2");
    assert_eq!(found.subtitle_group.as_deref(), Some("Group"));
    assert_eq!(found.height, 1080);
    assert!(found.simplified_chinese);
    assert_eq!(
        parse("Blue Skies - 03 720p [CHS]").unwrap().target.episode,
        episode(2, 3)
    );
    assert_eq!(
        parse("Blue Skies 第04集 [1080p]").unwrap().target.episode,
        episode(2, 4)
    );
    assert!(EpisodeMatch::from_release_name("Blue Skies", None, "Blue Skies - 03 720p").is_none());
    for title in [
        "Blue Skies S02E01-12 [1080p]",
        "Blue Skies 2026 S02E01 1080p",
        "Blue Skies S02E01E02 1080p",
        "Blue Skies S02E00 1080p",
        "Blue Skies S01E01 1080p",
        "Blue Skies S02E01 1080p [Preview]",
        "Blue Skies Special - 01 1080p",
    ] {
        assert!(parse(title).is_none(), "{title}");
    }
}

#[tokio::test]
async fn refresh_runs_on_catalog_timer_and_drains_on_cancel() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use weft_core::CancellationToken;
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!("sqlite:{}", dir.path().join("timer.db").display())).await;
    let (s, item) = f.subscribe().await;
    let mut config = item.subscription.config;
    config.interval_secs = 1;
    let updated = f
        .store
        .library("media")
        .unwrap()
        .catalog()
        .update_subscription(id(), item.item_id, item.revision, config, false)
        .await
        .unwrap();
    s.configure(updated.revision, Preferences::animation())
        .await
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let feed = HttpFeed::new(
        &s,
        "fixture",
        format!("http://{}/feed", listener.local_addr().unwrap())
            .parse()
            .unwrap(),
        dir.path().into(),
        dir.path().join("unused"),
    )
    .unwrap();
    let stop = CancellationToken::new();
    let mut rounds = Vec::new();
    let run = feed.run(&s, None, &stop, |result| {
        rounds.push(result);
        if rounds.len() == 2 {
            stop.cancel();
        }
    });
    let mut requests = Vec::new();
    let start = tokio::time::Instant::now();
    let reply = async {
        for (status, body) in [
            ("503 Service Unavailable", ""),
            ("200 OK", "<rss><channel></channel></rss>"),
        ] {
            let (mut stream, _) = listener.accept().await.unwrap();
            requests.push(start.elapsed());
            let mut data = Vec::new();
            while !data.ends_with(b"\r\n\r\n") {
                data.push(stream.read_u8().await.unwrap());
            }
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let (outcome, _) = tokio::join!(run, reply);
        outcome.unwrap();
    })
    .await
    .unwrap();
    assert!(requests[0] < std::time::Duration::from_secs(1));
    assert!(requests[1] >= std::time::Duration::from_millis(950));
    assert_eq!(rounds.len(), 2);
    assert!(matches!(
        rounds[0],
        Err(Error::Evidence("RSS response rejected"))
    ));
    assert_eq!(rounds[1].as_ref().unwrap().discovered, 0);
    drop(s);
    f.close().await;
}

#[tokio::test]
async fn local_rss_grant_is_bound_to_endpoint_revision_and_executor() {
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", dir.path().join("grant.db").display());
    let f = Fixture::open(&db).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/feed", listener.local_addr().unwrap());
    let key = LocalRss::approve(
        &f.store,
        "media",
        "Series".into(),
        url.clone(),
        RssScope::Season(1),
    )
    .await
    .unwrap();
    let s = MediaSchedule::open(&f.store, "media", &key).await.unwrap();
    let prefs = s.preferences().await.unwrap().unwrap();
    assert!(prefs.includes(episode(1, 1)));
    assert!(!prefs.includes(episode(2, 1)));
    assert!(matches!(s.observe(&missing()).await, Err(Error::Disabled)));
    let probe = dir.path().join("unused");
    let stop = weft_core::CancellationToken::new();
    let foreign = HttpFeed::new(
        &s,
        "media-rss",
        format!("{url}/other").parse().unwrap(),
        dir.path().into(),
        probe.clone(),
    )
    .unwrap();
    assert!(matches!(
        foreign.poll(&s, &stop).await,
        Err(Error::Disabled)
    ));
    s.set_rss_scope(RssScope::Paused).await.unwrap();
    drop(s);
    f.close().await;
    let f = Fixture::open(&db).await;
    assert_eq!(
        key,
        LocalRss::approve(&f.store, "media", "Series".into(), url, RssScope::All)
            .await
            .unwrap()
    );
    let rows = LocalRss::list(&f.store, "media").await.unwrap();
    assert_eq!(rows.len(), 1);
    assert!(!rows[0].can_check);
    assert_eq!(rows[0].series, Scope::Off);
    let s = MediaSchedule::open(&f.store, "media", &key).await.unwrap();
    assert!(matches!(
        s.refresh_rss(dir.path().into(), probe.clone(), &stop).await,
        Err(Error::Disabled)
    ));
    s.set_rss_scope(RssScope::All).await.unwrap();
    let library = f.store.library("media").unwrap();
    let item = library.catalog().subscription(key.clone()).await.unwrap();
    let mut config = item.subscription.config;
    config.enabled = false;
    let paused = library
        .catalog()
        .update_subscription(id(), key.clone(), item.revision, config.clone(), false)
        .await
        .unwrap();
    assert!(matches!(
        s.refresh_rss(dir.path().into(), probe.clone(), &stop).await,
        Err(Error::Disabled)
    ));
    s.relinquish().await.unwrap();
    config.enabled = true;
    config.execution_node_id = "remote".into();
    library
        .catalog()
        .update_subscription(id(), key, paused.revision, config, true)
        .await
        .unwrap();
    assert!(LocalRss::list(&f.store, "media").await.unwrap().is_empty());
    assert!(matches!(
        s.refresh_rss(dir.path().into(), probe, &stop).await,
        Err(Error::Disabled)
    ));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    drop(s);
    drop(library);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires ffmpeg to synthesize video and audio fixtures"]
async fn portable_mp4_probe_checks_video_duration_size_samples_and_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.mp4");
    let stop = weft_core::CancellationToken::new();
    let make = |source: &str, codec: &str| {
        assert!(
            std::process::Command::new("ffmpeg")
                .args([
                    "-loglevel",
                    "error",
                    "-y",
                    "-f",
                    "lavfi",
                    "-i",
                    source,
                    "-t",
                    "1",
                    "-threads",
                    "1",
                    "-c",
                    codec,
                    "-movflags",
                    "+faststart"
                ])
                .arg(&path)
                .status()
                .unwrap()
                .success()
        );
        std::fs::read(&path).unwrap()
    };
    let audio = make("sine=frequency=400", "aac");
    assert!(
        mp4::validate(&path, audio.len() as u64, &stop)
            .await
            .is_err()
    );
    for codec in ["mpeg4", "libx264"] {
        let bytes = make("color=blue:s=64x64:r=10", codec);
        let len = bytes.len() as u64;
        mp4::validate(&path, len, &stop).await.unwrap();
        assert!(mp4::validate(&path, len + 1, &stop).await.is_err());
        assert!(
            mp4::validate(&path, mp4::MAX_BYTES + 1, &stop)
                .await
                .is_err()
        );
        for (tag, field) in [(b"mdhd", 20), (b"stco", 12), (b"stts", 16)] {
            let mut corrupt = bytes.clone();
            let pos = bytes.windows(4).position(|v| v == tag).unwrap() + field;
            corrupt[pos..pos + 4].fill(0);
            std::fs::write(&path, &corrupt).unwrap();
            assert!(
                mp4::validate(&path, len, &stop).await.is_err(),
                "accepted {tag:?}"
            );
        }
        std::fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
        assert!(mp4::validate(&path, len - 1, &stop).await.is_err());
    }
    stop.cancel();
    assert!(matches!(
        mp4::validate(&path, 512, &stop).await,
        Err(Error::Closed)
    ));
}

#[tokio::test]
async fn rss_episode_requests_recheck_consent_and_enclosure_before_transfer() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use weft_core::CancellationToken;

    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        dir.path().join("imports.db").display()
    ))
    .await;
    let stop = CancellationToken::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let approve = |path: &str| {
        LocalRss::approve(
            &f.store,
            "media",
            "Series".into(),
            format!("{origin}/{path}"),
            RssScope::NewEpisodes,
        )
    };
    let key = approve("feed").await.unwrap();
    let other = approve("other").await.unwrap();
    let open = || MediaSchedule::open(&f.store, "media", &key);
    let schedule = open().await.unwrap();
    let respond = |version: u32| {
        let listener = &listener;
        let body = format!(
            r#"<rss><channel><item><guid>release</guid><title>Series S01E01 [1080p]</title><enclosure type="video/mp4" length="5000" url="{origin}/file.mp4?v={version}"/></item></channel></rss>"#
        );
        async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = vec![];
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            assert!(request.starts_with(b"GET /feed "));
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
        }
    };
    let list = || MediaSchedule::import_candidates(&f.store, "media");
    assert!(matches!(
        schedule.refresh_rss_calendar(&stop).await,
        Err(Error::Disabled)
    ));
    schedule.set_rss_imports(true).await.unwrap();
    let (refresh, _) = tokio::join!(schedule.refresh_rss_calendar(&stop), respond(1));
    refresh.unwrap();
    assert!(list().await.unwrap().is_empty());
    schedule.set_rss_scope(RssScope::All).await.unwrap();
    assert!(list().await.unwrap().is_empty());
    schedule.set_rss_imports(true).await.unwrap();
    let before = list().await.unwrap().pop().unwrap().ticket;
    schedule.request_episode(&before).await.unwrap();
    schedule.set_rss_automatic(true).await.unwrap();
    assert!(list().await.unwrap().is_empty());
    assert!(matches!(
        schedule.set_rss_imports(true).await,
        Err(Error::Disabled)
    ));
    assert!(matches!(
        schedule.refresh_rss_calendar(&stop).await,
        Err(Error::Disabled)
    ));
    schedule.set_rss_automatic(false).await.unwrap();
    assert!(list().await.unwrap().is_empty());
    schedule.set_rss_imports(true).await.unwrap();
    assert!(matches!(
        schedule.request_episode(&before).await,
        Err(Error::Disabled)
    ));
    let ticket = list().await.unwrap().pop().unwrap().ticket;
    let wrong = MediaSchedule::open(&f.store, "media", &other)
        .await
        .unwrap();
    assert!(matches!(
        wrong.request_episode(&ticket).await,
        Err(Error::Disabled)
    ));
    assert!(matches!(
        schedule.request_episode(&id()).await,
        Err(Error::Disabled)
    ));
    assert_eq!(
        schedule.request_episode(&ticket).await.unwrap().state,
        ImportState::Pending
    );
    schedule.set_rss_imports(false).await.unwrap();
    assert!(matches!(
        schedule.request_episode(&ticket).await,
        Err(Error::Disabled)
    ));
    schedule.set_rss_imports(true).await.unwrap();
    assert!(matches!(
        open()
            .await
            .unwrap()
            .refresh_requested_rss(ticket, dir.path().into(), VideoProbe::Portable, &stop)
            .await,
        Err(Error::Disabled)
    ));
    let ticket = list().await.unwrap().pop().unwrap().ticket;
    schedule.request_episode(&ticket).await.unwrap();
    let driver = open().await.unwrap();
    let (result, _) = tokio::join!(
        driver.refresh_requested_rss(
            ticket.clone(),
            dir.path().into(),
            VideoProbe::Portable,
            &stop
        ),
        respond(2)
    );
    assert!(matches!(result, Err(Error::Conflict)));
    assert_eq!(
        schedule.request_episode(&ticket).await.unwrap().state,
        ImportState::Failed
    );
    assert!(schedule.pending().await.unwrap().is_empty());
    schedule
        .set_rss_filters(Some(720), None, false)
        .await
        .unwrap();
    schedule.set_rss_imports(true).await.unwrap();
    assert!(list().await.unwrap().is_empty());
    schedule.set_rss_filters(None, None, false).await.unwrap();
    schedule.set_rss_imports(true).await.unwrap();
    assert!(list().await.unwrap().is_empty());
    let (refresh, _) = tokio::join!(schedule.refresh_rss_calendar(&stop), respond(1));
    refresh.unwrap();
    let ticket = list().await.unwrap().pop().unwrap().ticket;
    // One shorter automatic interval must not invalidate a manual choice.
    f.tick(RSS_INTERVAL_MS);
    assert_eq!(list().await.unwrap().pop().unwrap().ticket, ticket);
    f.tick(15 * 60 * 1000 - RSS_INTERVAL_MS + 1);
    assert!(matches!(
        schedule.request_episode(&ticket).await,
        Err(Error::Disabled)
    ));
    schedule.set_rss_scope(RssScope::Paused).await.unwrap();
    assert!(matches!(
        schedule.set_rss_imports(true).await,
        Err(Error::Disabled)
    ));
    assert!(matches!(
        schedule.request_episode(&ticket).await,
        Err(Error::Disabled)
    ));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    drop((schedule, wrong));
    f.close().await;
}

mod rss_receipt;
#[cfg(feature = "media-bt")]
mod racing;
#[cfg(feature = "media-bt")]
mod torrent_load;

mod directory;
mod directory_order;
mod directory_revisions;

mod editions;
mod selection;

mod reservation;
mod rss_authority;
mod source_priority;
