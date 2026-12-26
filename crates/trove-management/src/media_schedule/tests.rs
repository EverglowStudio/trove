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

struct Fixture {
    owner: Arc<Owner>,
    db: Store,
    store: ManagementStore,
    now: Arc<AtomicI64>,
}

impl Fixture {
    async fn open(url: &str) -> Self {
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
    async fn close(self) {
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
    assert_eq!(s.pending().await.unwrap(), [claim.clone()]);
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
