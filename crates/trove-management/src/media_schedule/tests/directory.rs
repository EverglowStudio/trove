use super::*;
use weft_core::CancellationToken;

fn file(name: &str, revision: &str) -> DirectoryFile {
    DirectoryFile {
        leaf: format!("Blue {name}.mp4"),
        length: Some(8192),
        validator: Some(format!("\"{revision}\"")),
    }
}

async fn open(f: &Fixture) -> MediaSchedule {
    let id = LocalDirectory::approve(
        &f.store,
        "media",
        "Blue".into(),
        "https://media.invalid/s2/".into(),
        Some(2),
        false,
    )
    .await
    .unwrap();
    MediaSchedule::open(&f.store, "media", &id).await.unwrap()
}

#[tokio::test]
async fn directory_deadlines_match_only_unambiguous_revisions() {
    let root = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        root.path().join("index.db").display()
    ))
    .await;
    let s = open(&f).await;
    let stop = CancellationToken::new();
    let sample = |revision: &str| {
        vec![
            file("S02E01 1080p", revision),
            file("S02E01v2 1080p", "v2"),
            file("S02E02 720p", "a"),
            file("S02E02 1080p", "b"),
            file("2026 S02E03 1080p", "remake"),
            file("S01E09 1080p", "season"),
            file("- 04 1080p", "four"),
            file("S02E05-E06 1080p", "ambiguous"),
        ]
    };
    let first = s
        .refresh_due_directory(&stop, |source, _| async move {
            assert!(!source.allow_local);
            assert_eq!(source.base, "https://media.invalid/s2/");
            Ok(sample("old"))
        })
        .await
        .unwrap();
    assert_eq!(first.scanned, 8);
    assert_eq!(
        first
            .hits
            .iter()
            .map(|h| (h.episode.number, h.edition.as_str()))
            .collect::<Vec<_>>(),
        vec![(1, "original"), (1, "v2"), (4, "original")]
    );
    assert_eq!(first.indexed_at_ms, first.matched_at_ms);
    let early = |_, _| async { panic!("a fenced scan made a request") };
    f.tick(178 * 60_000 - 1);
    assert!(matches!(
        s.refresh_due_directory(&stop, early).await,
        Err(Error::Disabled)
    ));
    f.tick(1);
    let failed = s
        .refresh_due_directory(&stop, |_, _| async { Err(Error::Evidence("broken page")) })
        .await;
    assert!(matches!(failed, Err(Error::Evidence(_))));
    assert_eq!(s.directory_index().await.unwrap().as_ref(), Some(&first));
    f.tick(59_999);
    assert!(matches!(
        s.refresh_due_directory(&stop, early).await,
        Err(Error::Disabled)
    ));
    f.tick(1);
    let next = s
        .refresh_due_directory(&stop, |_, _| async { Ok(sample("new")) })
        .await
        .unwrap();
    assert_ne!(next.hits[0].source_id, first.hits[0].source_id);
    assert_eq!(next.hits[1..], first.hits[1..]);
    assert!(s.set_rss_automatic(true).await.is_err());
    assert!(s.set_rss_imports(true).await.is_err());
    assert!(s.configure(1, Preferences::animation()).await.is_err());
    assert!(s.observe(&missing()).await.is_err());
    assert!(s.pending().await.unwrap().is_empty());
    drop(s);
    f.close().await;
}

#[tokio::test]
async fn directory_disable_waits_for_late_reply_and_fences_the_result() {
    let root = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        root.path().join("revocation.db").display()
    ))
    .await;
    let s = open(&f).await;
    let stop = CancellationToken::new();
    let entered = CancellationToken::new();
    let cancelled = CancellationToken::new();
    let release = CancellationToken::new();
    {
        let scan = s.refresh_due_directory(&stop, |_, token| {
            let (entered, cancelled, release) = (&entered, &cancelled, &release);
            async move {
                entered.cancel();
                token.cancelled().await;
                cancelled.cancel();
                release.cancelled().await;
                Ok(vec![file("S02E01 1080p", "old")])
            }
        });
        let control = async {
            entered.cancelled().await;
            let competing = s
                .refresh_due_directory(&stop, |_, _| async { panic!("second reader started") })
                .await;
            assert!(matches!(competing, Err(Error::Disabled)));
            let mut drain = Box::pin(s.set_directory_automatic(false));
            tokio::select! {
                _ = cancelled.cancelled()=>{},
                _ = &mut drain=>panic!("early drain"),
            }
            assert!(futures::poll!(&mut drain).is_pending());
            release.cancel();
            drain.await.unwrap();
        };
        let (status, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(scan, control)
        })
        .await
        .unwrap();
        assert!(matches!(status, Err(Error::Disabled)));
    }
    assert!(matches!(s.directory_index().await, Err(Error::Disabled)));
    s.set_directory_automatic(true).await.unwrap();
    assert!(s.directory_index().await.unwrap().is_none());
    s.relinquish().await.unwrap();
    assert!(s.set_directory_automatic(true).await.is_err());
    drop(s);
    f.close().await;
}
