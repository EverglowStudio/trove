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
        let shared = Arc::new(Shared::new(ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "close".into(),
        }));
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
                image_access: ImageAccess::Local,
                owner: Weak::new(),
                revision: 0,
                target_validated: false,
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
        assert!(!state.only_cover_failures);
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

#[tokio::test]
async fn startup_reloads_a_retired_first_query_but_never_reopens_a_closed_library() {
    let root = tempfile::tempdir().unwrap();
    let library = crate::TroveLibrary::initialize_local(
        root.path().join("library").to_string_lossy().into_owned(),
        "startup".into(),
    )
    .await
    .unwrap();
    let runtime = &library.inner;
    let shared = &runtime.shared;
    let mut stamp = runtime.core_library().0.state().await.unwrap();
    shared
        .dispatch(
            &mut shared.lock(),
            Input::Send(Intent::Changed(stamp.clone())),
        )
        .unwrap();
    // Inject the watch event after admission, before the current-thread worker can read.
    let mut opening = Box::pin(runtime.initial_refresh());
    assert!(futures::poll!(&mut opening).is_pending());
    stamp.change_head += 1;
    {
        let mut state = shared.lock();
        let first = state.directory().page.revision;
        assert!(!state.directory.pending().is_empty());
        shared
            .dispatch(&mut state, Input::Send(Intent::Changed(stamp)))
            .unwrap();
        assert!(state.directory.pending().is_empty());
        assert_eq!(state.directory().page.revision, first);
    }
    opening.await.unwrap();
    shared.lock().directory().ready().unwrap();
    assert!(library.close().await.first_error.is_none());
    assert_eq!(runtime.initial_refresh().await, Err(LibraryError::Closed));
}

#[tokio::test]
async fn a_second_source_change_wakes_active_consumers_even_when_the_view_stays_pending() {
    let shared = Shared::new(ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "source-changes".into(),
    });
    let mut changes = shared.views.subscribe();
    for generation in 1..=2 {
        shared
            .dispatch(&mut shared.lock(), Input::Send(Intent::Conflict(0)))
            .unwrap();
        assert!(changes.has_changed().unwrap());
        assert!(changes.borrow_and_update().thumbnails.validation_pending);
        assert_eq!(shared.lock().directory().generation, generation);
    }
    shared.jobs.owner.close().await.unwrap();
}

#[tokio::test]
async fn only_local_daemon_watch_disconnects_are_excluded_from_close_failures() {
    use crate::library::LibraryLocation;
    use LibraryError::{PermissionDenied, Storage, Unavailable};
    use weft_core::{ConnectError, ErrorCode};

    let local = Some(&LibraryLocation::Local);
    let pair = LibraryLocation::Pair {
        pairing_id: "pair".into(),
    };
    let prefix = "failed to read response body: unavailable: HTTP response body failed: ";
    let body = format!("{prefix}connection reset");
    let truncated = "Connect streaming response ended without END_STREAM envelope";
    let database = "item database operation failed";
    let corrupt = "failed to read response body: corrupt";
    let internal = |message: &str| Some(ConnectError::internal(message));
    let transport = ConnectError::unavailable_from_transport(
        "HTTP response body failed",
        std::io::Error::from(std::io::ErrorKind::ConnectionReset),
    );
    let revoked = ConnectError::permission_denied("revoked");
    let conflict = ConnectError::new(ErrorCode::Aborted, &body);
    let precondition = ConnectError::new(ErrorCode::FailedPrecondition, &body);
    for (location, error, expected) in [
        (local, internal(&body), Ok(Unavailable)),
        (local, Some(transport), Ok(Unavailable)),
        (local, None, Ok(Unavailable)),
        (
            local,
            Some(ConnectError::deadline_exceeded("timeout")),
            Ok(Unavailable),
        ),
        (local, Some(revoked), Ok(PermissionDenied)),
        (
            local,
            Some(ConnectError::unavailable(database)),
            Err(Unavailable),
        ),
        (local, internal(prefix), Err(Storage)),
        (local, internal(truncated), Err(Storage)),
        (local, internal(corrupt), Err(Storage)),
        (local, Some(conflict), Err(Storage)),
        (local, Some(precondition), Err(Storage)),
        (Some(&pair), internal(&body), Err(Storage)),
        (None, internal(&body), Err(Storage)),
    ] {
        let shared = Shared::new(ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "watch".into(),
        });
        let code = error.as_ref().map(|err| err.code);
        shared.fail_watch(location, error);
        {
            let state = shared.lock();
            assert_eq!(
                state.daemon_interrupted,
                expected == Ok(Unavailable)
                    && matches!(code, Some(ErrorCode::Unavailable | ErrorCode::Internal)),
                "{location:?} {code:?}"
            );
            assert!(!state.interrupted_cover_reads_only());
            assert_eq!(state.disconnect, expected.ok(), "{location:?} {code:?}");
            assert_eq!(state.failure, expected.err(), "{location:?} {code:?}");
        }
        shared.jobs.owner.close().await.unwrap();
    }
}

#[tokio::test]
async fn independent_errors_permanently_disqualify_interrupted_cover_reads() {
    let interruption = || MediaFailure {
        errors: vec![LibraryError::Media],
        interrupted_cover: true,
    };
    for failure in [LibraryError::Media, LibraryError::Worker] {
        let shared = Shared::new(ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "cover".into(),
        });
        {
            let mut state = shared.lock();
            state.record_media(interruption());
            match failure {
                LibraryError::Media => state.remember_failure(failure, []),
                _ => state.record(failure),
            }
            state.record_media(interruption());
            assert!(!state.only_cover_failures);
            assert_eq!(state.failure, Some(LibraryError::Media));
            assert_eq!(state.cleanup_failures.last(), Some(&LibraryError::Media));
        }
        shared.jobs.owner.close().await.unwrap();
    }
    let mut report = failed_close();
    assert!(!report.interrupted_cover_reads_only);
    report.interrupted_cover_reads_only = true;
    record(&mut report, LibraryError::Media);
    assert!(!report.interrupted_cover_reads_only);
    assert_eq!(report.cleanup_errors, [LibraryError::Media]);
}
