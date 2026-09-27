//! Direct owner accounting contracts backed by a real MediaSession and file source.
use super::*;
use crate::{BackendEvent, BackendReport, MediaCloseResult, MediaCommand, TroveMediaSession};
use std::time::Duration;

pub(in crate::library) struct Fixture {
    _temporary: tempfile::TempDir,
    pub shared: Arc<Shared>,
    pub media: Arc<Media>,
}

impl Fixture {
    pub async fn open(selection_id: Option<u64>) -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let path = temporary.path().join("close.bin");
        std::fs::write(&path, b"close owner").unwrap();
        let session = TroveMediaSession::open_file(path.to_str().unwrap().into())
            .await
            .unwrap();
        let view = LibraryView {
            revision: 1,
            parent_item_id: None,
            entries: Vec::new(),
            through: String::new(),
            has_more: false,
            loading: false,
            closing: false,
            closed: false,
            error: None,
            thumbnails: Thumbnails::default().view(),
        };
        let (views, _) = watch::channel(view.clone());
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                view,
                media: Vec::new(),
                reserved: 0,
                navigation_epoch: 0,
                selection_id: selection_id.unwrap_or(0),
                selection: None,
                failure: None,
                cleanup_failures: Vec::new(),
                media_close_failed: false,
                thumbnails: Thumbnails::default(),
                window: Window::default(),
                foreground: false,
                control_uncertain: false,
            }),
            views,
            wake: Notify::new(),
            stop: CancellationToken::new(),
        });
        let media = shared.reserve().unwrap().register(
            Media {
                session,
                info: LibraryMediaInfo {
                    item_id: "close-item".into(),
                    entry_id: None,
                    display_name: "close.bin".into(),
                    file: LibraryFile {
                        hash: "a".repeat(64),
                        size: 11,
                        media_type: "application/octet-stream".into(),
                    },
                    representation: crate::Representation::Original,
                },
                owner: Weak::new(),
                revision: 0,
                derivation: None,
            },
            1,
            selection_id,
        );
        Self {
            _temporary: temporary,
            shared,
            media,
        }
    }

    pub async fn close(&self, report: MediaCloseResult) -> weft_media::MediaCloseResult {
        let mut backend = self.media.session.attach_backend().unwrap();
        backend.next().await.unwrap().unwrap();
        let request = self.media.session.command(MediaCommand::Close).unwrap();
        self.media
            .session
            .report_backend(BackendReport {
                sequence: request.sequence,
                generation: request.generation,
                event: BackendEvent::Closed {
                    result: report.clone(),
                },
            })
            .unwrap();
        let actual = tokio::time::timeout(Duration::from_secs(5), self.media.close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(crate::MediaCloseResult::from(actual.clone()), report);
        actual
    }

    pub fn assert_parent_errors(
        &self,
        first: LibraryError,
        cleanup: &[LibraryError],
        media_failed: bool,
    ) {
        let state = self.shared.lock();
        assert_eq!(state.failure, Some(first));
        assert_eq!(state.cleanup_failures, cleanup);
        assert_eq!(state.media_close_failed, media_failed);
    }
}

pub(in crate::library) fn report() -> MediaCloseResult {
    MediaCloseResult {
        first_error: Some(crate::MediaError::Integrity),
        cleanup_errors: vec![
            crate::MediaError::Io,
            crate::MediaError::Io,
            crate::MediaError::Worker,
        ],
        omitted_cleanup_errors: 2,
    }
}

pub(in crate::library) fn cleanup() -> Vec<LibraryError> {
    vec![
        LibraryError::Media,
        LibraryError::Media,
        LibraryError::Worker,
        LibraryError::Media,
    ]
}

#[tokio::test]
async fn explicit_media_import_marks_the_complete_report_once_before_prune() {
    let fixture = Fixture::open(None).await;
    let report = fixture.close(report()).await;
    for _ in 0..2 {
        fixture
            .shared
            .media_failure(&fixture.media, Ok(report.clone()));
        fixture.assert_parent_errors(LibraryError::Integrity, &cleanup(), true);
    }
    fixture.shared.lock().prune();
    fixture.shared.lock().prune();
    fixture
        .shared
        .media_failure(&fixture.media, fixture.media.close().await);
    fixture.assert_parent_errors(LibraryError::Integrity, &cleanup(), true);
    assert_eq!(
        fixture.media.session.inner.snapshot().close_result,
        Some(report)
    );
}

#[tokio::test]
async fn omitted_only_projection_is_failure_and_wait_failure_leaves_report_unclaimed() {
    // The public backend rejects this shape; the projection itself must still
    // never turn omitted detail into success if presented with an internal report.
    let omitted = weft_media::MediaCloseResult {
        first_error: None,
        cleanup_errors: Vec::new(),
        omitted_cleanup_errors: 1,
    };
    assert_eq!(
        super::super::error::project_media_close(Ok(omitted)),
        Err(LibraryError::Media)
    );
    let fixture = Fixture::open(None).await;
    fixture
        .shared
        .media_failure(&fixture.media, Err(LibraryError::Worker));
    assert!(!fixture.shared.lock().media[0].reported);
    let report = fixture.close(report()).await;
    fixture.shared.lock().prune();
    fixture.shared.media_failure(&fixture.media, Ok(report));
    let mut expected = vec![LibraryError::Integrity];
    expected.extend(cleanup());
    fixture.assert_parent_errors(LibraryError::Worker, &expected, true);
}
