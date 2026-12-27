//! Exercise the durable command boundary separately from the NAS DAV transport.
use super::*;
use std::sync::OnceLock;
use weft_core::CancellationToken;

struct Original(Vec<u8>, CancellationToken);

impl DirectoryContent for Original {
    async fn read(
        &mut self,
        offset: u64,
        length: usize,
        stop: CancellationToken,
    ) -> Result<Vec<u8>> {
        assert!(!stop.is_cancelled());
        let start = offset as usize;
        Ok(self.0[start..start + length].to_vec())
    }

    async fn close(self) -> Result<()> {
        self.1.cancel();
        Ok(())
    }
}

async fn no_network(_: DirectoryLocator, _: CancellationToken) -> Result<Original> {
    panic!("settling a catalog command must not fetch the original again")
}

fn file(length: u64) -> DirectoryFile {
    DirectoryFile {
        leaf: "Blue S02E01 1080p.mp4".into(),
        length: Some(length),
        validator: Some("\"stable\"".into()),
    }
}

async fn start(f: &Fixture, length: u64) -> (MediaSchedule, String, String) {
    let id = LocalDirectory::approve(
        &f.store,
        "media",
        "Blue".into(),
        "https://media.invalid/blue/".into(),
        Some(2),
        false,
    )
    .await
    .unwrap();
    let s = MediaSchedule::open(&f.store, "media", &id).await.unwrap();
    s.set_directory_imports(true).await.unwrap();
    s.refresh_due_directory(&CancellationToken::new(), |_, _| async move {
        Ok(vec![file(length)])
    })
    .await
    .unwrap();
    let rows = MediaSchedule::import_candidates(&f.store, "media")
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    let ticket = rows[0].ticket.clone();
    assert_eq!(
        s.request_episode(&ticket).await.unwrap().state,
        ImportState::Pending
    );
    assert_eq!(MediaSchedule::queued_imports(&f.store).await.unwrap(), 1);
    (s, id, ticket)
}

#[tokio::test]
async fn newly_ambiguous_directory_cannot_open_the_formerly_unique_file() {
    let root = tempfile::tempdir().unwrap();
    let f = super::rss_receipt::open(root.path()).await;
    let (schedule, _, ticket) = start(&f, 8192).await;
    let success = Arc::new(OnceLock::new());
    let checked = success.clone();
    let result = Box::pin(schedule.clone().refresh_requested_directory(
        ticket.clone(),
        root.path().into(),
        VideoProbe::Portable,
        &CancellationToken::new(),
        move |locator, _| async move {
            let mut competing = file(8192);
            competing.leaf = "Blue S02E01 720p.mp4".into();
            assert!(matches!(
                locator.select(vec![file(8192), competing]),
                Err(Error::Conflict)
            ));
            checked.set(()).unwrap();
            Err::<Original, _>(Error::Conflict)
        },
    ))
    .await;
    assert!(matches!(result, Err(Error::Conflict)));
    assert!(success.get().is_some());
    assert!(schedule.pending().await.unwrap().is_empty());
    assert_eq!(MediaSchedule::queued_imports(&f.store).await.unwrap(), 0);
    assert_eq!(
        schedule.request_episode(&ticket).await.unwrap().state,
        ImportState::Failed
    );
    drop(schedule);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires TROVE_MEDIA_FIXTURES and 40 GiB free"]
async fn directory_reopens_and_reconciles_only_the_original_command_after_revocation() {
    for applied in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let bytes = std::fs::read(
            std::path::Path::new(&std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap()).join("e1.mp4"),
        )
        .unwrap();
        let length = bytes.len() as u64;
        let f = super::rss_receipt::open(root.path()).await;
        let (s, id, ticket) = start(&f, length).await;
        let held = Arc::new(OnceLock::new());
        let mut driver = s.clone();
        if applied {
            driver.hold_blob_after_commit = Some(held.clone());
        } else {
            driver.after_import_marker = Some(|_| Err(Error::Closed));
        }
        let closed = CancellationToken::new();
        let witness = closed.clone();
        let result = Box::pin(driver.refresh_requested_directory(
            ticket.clone(),
            root.path().into(),
            VideoProbe::Portable,
            &CancellationToken::new(),
            move |locator, _| async move {
                assert_eq!(locator.select(vec![file(length)]).unwrap(), 0);
                Ok(Original(bytes, witness))
            },
        ))
        .await;
        assert!(result.is_err());
        assert!(closed.is_cancelled());
        let pending = s.pending().await.unwrap();
        assert_eq!(pending.len(), 1);
        let part = root.path().join(format!("{}.part", pending[0].command));
        assert!(part.exists());
        assert_eq!(held.get().is_some(), applied);
        s.set_directory_automatic(false).await.unwrap();
        assert!(s.request_episode(&ticket).await.is_err());
        assert!(
            MediaSchedule::import_candidates(&f.store, "media")
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(MediaSchedule::queued_imports(&f.store).await.unwrap(), 1);
        drop(s);
        f.close().await;
        if let Some(path) = held.get() {
            std::fs::rename(path.with_extension("held"), path).unwrap()
        }
        let f = super::rss_receipt::open(root.path()).await;
        let s = MediaSchedule::open(&f.store, "media", &id).await.unwrap();
        let report = Box::pin(s.clone().refresh_requested_directory(
            ticket.clone(),
            root.path().into(),
            VideoProbe::Portable,
            &CancellationToken::new(),
            no_network,
        ))
        .await
        .unwrap();
        assert_eq!(report.published.len(), usize::from(applied));
        assert!(s.pending().await.unwrap().is_empty());
        assert_eq!(MediaSchedule::queued_imports(&f.store).await.unwrap(), 0);
        assert!(!part.exists());
        assert!(!part.with_extension("chunks").exists());
        let result = Box::pin(s.clone().refresh_requested_directory(
            ticket,
            root.path().into(),
            VideoProbe::Portable,
            &CancellationToken::new(),
            no_network,
        ))
        .await;
        assert!(matches!(result, Err(Error::Disabled)));
        drop(s);
        f.close().await;
    }
}

#[tokio::test]
async fn unchanged_background_scan_preserves_pending_order_but_changed_etag_invalidates_it() {
    let root = tempfile::tempdir().unwrap();
    let f = super::rss_receipt::open(root.path()).await;
    let (schedule, _, ticket) = start(&f, 8192).await;
    let scan = async |replacement: bool| {
        f.tick(3 * 60 * 60 * 1000);
        schedule
            .refresh_due_directory(&CancellationToken::new(), |_, _| async move {
                let mut row = file(8192);
                if replacement {
                    row.validator = Some("\"replacement\"".into());
                }
                Ok(vec![row])
            })
            .await
            .unwrap();
        MediaSchedule::import_candidates(&f.store, "media")
            .await
            .unwrap()
            .pop()
            .unwrap()
    };
    let same = scan(false).await;
    assert_eq!(same.state, ImportState::Pending);
    assert_eq!(same.ticket, ticket);
    assert_eq!(MediaSchedule::queued_imports(&f.store).await.unwrap(), 1);
    let next = scan(true).await;
    assert_eq!(next.state, ImportState::Available);
    assert_ne!(next.ticket, ticket);
    assert!(schedule.request_episode(&ticket).await.is_err());
    assert_eq!(MediaSchedule::queued_imports(&f.store).await.unwrap(), 0);
    drop(schedule);
    f.close().await;
}
