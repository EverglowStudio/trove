//! Real temp-CAS admission/cleanup contracts. Completion gates are synthetic;
//! these are not claims of running media derivation, image tools, or a publication pipeline.
use super::{identity, operation};
use crate::image_preview::{ImagePreview, failure, tools::CheckedTools};
use futures::poll;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use trove_core::library::preview::{PreviewFailure, PreviewFailureCode as Code, PreviewRequest};
use weft_core::{
    files::{ExactReleaseGuard, FileError, FileResult, FileStore, Manifest},
    service::Owner,
};
use weft_ingest::IngestRuntime;
use weft_media_derive::{ToolFingerprint, ToolIdentity, ToolPaths};
use weft_storage::Store;

const WAIT: Duration = Duration::from_secs(5);

pub(super) struct Cas {
    directory: tempfile::TempDir,
    store: FileStore,
    manifest: Manifest,
}

impl Cas {
    pub(super) async fn open() -> Self {
        tokio::task::spawn_blocking(|| {
            let root = tempfile::tempdir().unwrap();
            let source = root.path().join("source");
            std::fs::write(&source, b"real preview use contract").unwrap();
            let store = FileStore::open(root.path().join("cas")).unwrap();
            let manifest = store.import_file(source).unwrap();
            Self {
                directory: root,
                store,
                manifest,
            }
        })
        .await
        .unwrap()
    }

    pub(super) async fn acquire(&self) -> operation::Guards {
        let store = self.store.clone();
        let file_use = tokio::task::spawn_blocking(move || store.acquire_use().unwrap())
            .await
            .unwrap();
        operation::Guards {
            file_use,
            work: None,
        }
    }

    fn exclusive(&self) -> FileResult<ExactReleaseGuard> {
        let store = self.store.clone();
        let manifest = self.manifest.clone();
        // No executor yield: an admitted current-thread task cannot first-poll
        // while this independent native thread checks the real gate.
        std::thread::spawn(move || store.try_release_exact(&manifest))
            .join()
            .unwrap()
    }

    fn busy(&self) {
        assert!(matches!(self.exclusive(), Err(FileError::Busy)));
    }

    fn free(&self) {
        // Acquire/verify/drop only: never invoke remove_exact or delete names.
        drop(self.exclusive().unwrap());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn accepted_use_precedes_first_poll_and_survives_inner_join_observer_drop_and_close_error() {
    let cas = Cas::open().await;
    let mut outer = cas.acquire().await;
    let inner = cas.acquire().await;
    let state = Arc::new(Mutex::new(operation::State::default()));
    let called = Arc::new(AtomicBool::new(false));
    let entered = called.clone();
    let (joined, inner_joined) = tokio::sync::oneshot::channel();
    let (settle, settled) = tokio::sync::oneshot::channel();
    let expected = PreviewFailure {
        primary: Code::Cancelled,
        cleanup: vec![Code::Io, Code::Host],
    };
    let result = expected.clone();
    let work = tokio_util::task::TaskTracker::new();
    outer.work = Some(work.token());
    let run = operation::admit(&state, identity(), outer, move |stop| async move {
        entered.store(true, Ordering::SeqCst);
        drop(inner);
        joined.send(()).unwrap();
        stop.cancelled().await;
        // Represents post-media derivation verification/cleanup waiting, not a fake worker.
        settled.await.unwrap();
        Err(result)
    })
    .unwrap();
    assert!(!called.load(Ordering::SeqCst));
    cas.busy();
    tokio::time::timeout(WAIT, inner_joined)
        .await
        .unwrap()
        .unwrap();
    cas.busy();
    let active = {
        let mut state = state.lock().unwrap();
        state.closing = true;
        state.active.as_ref().unwrap().work.clone()
    };
    drop(run);
    assert!(active.stop.is_cancelled());
    let close = operation::finish_close(&state, Some(active));
    tokio::pin!(close);
    assert!(poll!(close.as_mut()).is_pending());
    assert_eq!(work.len(), 1);
    cas.busy();
    settle.send(()).unwrap();
    assert_eq!(close.await.unwrap_err(), expected);
    assert_eq!(state.lock().unwrap().failure.as_ref(), Some(&expected));
    assert!(state.lock().unwrap().active.is_none());
    cas.free();
    assert!(work.is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn terminal_observer_and_busy_closed_rejections_do_not_retain_use() {
    let cas = Cas::open().await;
    let state = Arc::new(Mutex::new(operation::State::default()));
    let run = operation::admit(&state, identity(), cas.acquire().await, |_| async {
        Err(failure::failure(Code::VersionChanged))
    })
    .unwrap();
    cas.busy();
    assert_eq!(run.wait().await.unwrap_err().primary, Code::VersionChanged);
    cas.free();
    // The existing terminal observer still occupies the slot, but owns no guard.
    assert!(state.lock().unwrap().active.is_some());
    for expected in [Code::Busy, Code::Closed] {
        if expected == Code::Closed {
            state.lock().unwrap().closing = true;
        }
        let called = Arc::new(AtomicBool::new(false));
        let entered = called.clone();
        let rejected = operation::admit(
            &state,
            identity(),
            cas.acquire().await,
            move |_| async move {
                entered.store(true, Ordering::SeqCst);
                Err(failure::failure(Code::Worker))
            },
        );
        assert_eq!(rejected.err().unwrap().primary, expected);
        assert!(!called.load(Ordering::SeqCst));
        cas.free();
    }
    drop(run);
    assert!(state.lock().unwrap().active.is_none());
    cas.free();
}

struct PreviewFixture {
    preview: ImagePreview,
    platform: Arc<Store>,
    owner: Arc<Owner>,
    ingest: Arc<IngestRuntime>,
    cas: Cas,
}

impl PreviewFixture {
    async fn open() -> Self {
        let cas = Cas::open().await;
        let url = format!(
            "sqlite://{}",
            cas.directory.path().join("metadata.sqlite").display()
        );
        Owner::migrate(&url).await.unwrap();
        let platform = Arc::new(Store::open_existing(&url).await.unwrap());
        weft_ingest::JobStore::ensure_schema(platform.connection())
            .await
            .unwrap();
        let owner = Owner::open_existing(&url).await.unwrap();
        owner.attach_files(cas.store.clone()).unwrap();
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                owner.files().unwrap(),
                cas.directory.path().join("staging"),
                weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: WAIT,
                    max_staging_bytes: 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        // Missing metadata must stop before media derivation. Only startup's typed result is
        // supplied; these paths must never be inspected/spawned by this fixture.
        let unavailable = cas.directory.path().join("must-not-spawn");
        let fingerprint = ToolFingerprint {
            version: "admission-only".into(),
            executable_blake3: "a".repeat(64),
            version_output_blake3: "b".repeat(64),
        };
        let tools = CheckedTools {
            executable: unavailable.clone(),
            paths: ToolPaths {
                ffmpeg: None,
                ffprobe: None,
                vips: Some(unavailable.clone()),
                vipsheader: Some(unavailable),
                ..Default::default()
            },
            identity: ToolIdentity::Vips {
                vips: fingerprint.clone(),
                vipsheader: fingerprint,
            },
        };
        let preview = ImagePreview {
            owner: owner.clone(),
            ingest: ingest.clone(),
            management: None,
            cas_root: cas.directory.path().join("cas"),
            scratch_root: cas.directory.path().join("scratch"),
            startup: weft_core::task::Owned::observe(async move { Ok(tools) }, || {
                Err(failure(Code::Worker))
            }),
            state: Arc::new(Mutex::new(operation::State::default())),
        };
        Self {
            preview,
            platform,
            owner,
            ingest,
            cas,
        }
    }

    async fn no_jobs(&self) {
        assert!(
            self.ingest
                .jobs()
                .list(weft_media_derive::PLUGIN_ID, "", 128)
                .await
                .unwrap()
                .is_empty()
        );
    }

    async fn close(self, expected: Result<(), PreviewFailure>) {
        assert_eq!(self.preview.close().await, expected);
        drop(self.preview);
        self.ingest.close().await.unwrap();
        drop(self.ingest);
        self.owner.close().await.unwrap();
        Arc::try_unwrap(self.platform)
            .ok()
            .expect("preview fixture users drained")
            .close()
            .await
            .unwrap();
        self.cas.free();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn real_prepare_rejects_gate_busy_before_slot_and_retains_metadata_failure_after_admission() {
    let fixture = PreviewFixture::open().await;
    let PreviewRequest::Thumbnail(request) = identity().request else {
        unreachable!()
    };
    let exclusive = fixture.cas.exclusive().unwrap();
    let rejected = fixture.preview.thumbnail(request.clone()).await;
    assert_eq!(rejected.err().unwrap().primary, Code::Busy);
    assert!(fixture.preview.state.lock().unwrap().active.is_none());
    assert!(fixture.preview.state.lock().unwrap().failure.is_none());
    fixture.no_jobs().await;
    drop(exclusive);
    fixture.cas.free();

    // Original metadata preflight failure is still an admitted terminal result.
    let run = fixture.preview.thumbnail(request).await.unwrap();
    fixture.cas.busy();
    let expected = run.wait().await.unwrap_err();
    assert_eq!(expected.primary, Code::NotReady);
    assert!(expected.cleanup.is_empty());
    fixture.cas.free();
    fixture.no_jobs().await;
    drop(run);
    fixture.close(Err(expected)).await;
}

#[tokio::test(flavor = "current_thread")]
async fn nas_drain_tracks_preflight_and_worker_but_not_the_terminal_observer() {
    let mut fixture = PreviewFixture::open().await;
    let mut store = trove_management::ManagementStore::open(&fixture.platform)
        .await
        .unwrap();
    store.attach_owner(&fixture.owner);
    let plugins = Arc::new(weft_plugin_host::Host::new());
    let logging = Arc::new(
        weft_host_logging::Logging::open(fixture.cas.directory.path().join("logs"), "warn")
            .unwrap(),
    );
    let management = trove_management::Management::new(
        store,
        fixture.platform.clone(),
        fixture.ingest.clone(),
        plugins.clone(),
        None,
        logging.clone(),
    );
    fixture.preview.management = Some(Arc::downgrade(&management));
    let startup = fixture.preview.startup.clone();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    fixture.preview.startup = weft_core::task::Owned::observe(
        async move {
            resumed.await.unwrap();
            startup.await
        },
        || Err(failure(Code::Worker)),
    );
    let PreviewRequest::Thumbnail(request) = identity().request else {
        unreachable!()
    };
    let mut pending = Box::pin(fixture.preview.thumbnail(request));
    assert!(poll!(pending.as_mut()).is_pending());
    let drain = management.begin_drain(30_000).await.unwrap();
    assert!(drain.active > 0 && !drain.ready);
    assert!(management.seal_drain(drain.token.clone()).await.is_err());
    let PreviewRequest::Tile(tile) = super::tile_identity().request else {
        unreachable!()
    };
    let rejected = tokio::time::timeout(WAIT, fixture.preview.tile(tile))
        .await
        .unwrap();
    assert_eq!(rejected.err().unwrap().primary, Code::Busy);
    resume.send(()).unwrap();
    let run = pending.await.unwrap();
    // The newly registered worker has not polled yet on this executor.
    let status = management.drain_status(drain.token.clone()).await.unwrap();
    assert!(status.active > 0 && !status.ready);
    let expected = run.wait().await.unwrap_err();
    assert_eq!(expected.primary, Code::NotReady);
    fixture.no_jobs().await;
    assert!(management.seal_drain(drain.token).await.unwrap().ready);
    drop(run);
    assert_eq!(fixture.preview.close().await, Err(expected.clone()));
    management.close().await.unwrap();
    drop(management);
    plugins.close().await.unwrap();
    logging.close().await.unwrap();
    fixture.close(Err(expected)).await;
}

#[tokio::test(flavor = "current_thread")]
async fn close_during_original_startup_wait_rejects_late_admission_and_drops_acquired_guard() {
    let mut fixture = PreviewFixture::open().await;
    let startup = fixture.preview.startup.clone();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    fixture.preview.startup = weft_core::task::Owned::observe(
        async move {
            resumed.await.unwrap();
            startup.await
        },
        || Err(failure(Code::Worker)),
    );
    let PreviewRequest::Thumbnail(request) = identity().request else {
        unreachable!()
    };
    {
        let prepare = fixture.preview.thumbnail(request);
        tokio::pin!(prepare);
        // Gate the original startup await without assuming actor scheduling.
        assert!(poll!(prepare.as_mut()).is_pending());
        assert!(fixture.preview.state.lock().unwrap().active.is_none());
        let close = fixture.preview.close();
        tokio::pin!(close);
        assert!(poll!(close.as_mut()).is_pending());
        assert!(fixture.preview.state.lock().unwrap().closing);
        resume.send(()).unwrap();
        assert_eq!(prepare.await.err().unwrap().primary, Code::Closed);
        close.await.unwrap();
    }
    assert!(fixture.preview.state.lock().unwrap().active.is_none());
    fixture.cas.free();
    fixture.no_jobs().await;
    fixture.close(Ok(())).await;
}
