//! Shared Trove product bindings for native and WASM media hosts.

pub mod comics;
mod convert;
pub mod file_thumbnails;
pub mod images;
pub mod library;
// Browser generation reads metadata from a native host library. Only native
// bindings export online media, and generated native hosts use its module paths.
#[cfg(unix)]
pub mod online;
pub mod reader;
pub mod resources;
pub mod source;
pub mod types;
pub mod ui;

pub use comics::*;
pub use file_thumbnails::*;
pub use images::*;
pub use library::*;
#[cfg(unix)]
pub use online::*;
pub use reader::*;
pub use resources::*;
pub use source::{MediaByteSource, MediaReadCancellation};
pub use types::*;
pub use ui::*;

use futures::StreamExt;
use rust_runtime::BoxStream;
use std::sync::{Arc, Mutex};

#[cfg(all(test, not(target_arch = "wasm32")))]
pub(crate) mod test_alloc {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub(crate) struct AllocStats {
        pub alloc_bytes: usize,
        pub dealloc_bytes: usize,
        pub alloc_count: usize,
        pub peak_live_bytes: usize,
    }

    thread_local! {
        static ACTIVE: Cell<bool> = const { Cell::new(false) };
        static ALLOC_BYTES: Cell<usize> = const { Cell::new(0) };
        static DEALLOC_BYTES: Cell<usize> = const { Cell::new(0) };
        static ALLOC_COUNT: Cell<usize> = const { Cell::new(0) };
        static LIVE_BYTES: Cell<isize> = const { Cell::new(0) };
        static PEAK_LIVE_BYTES: Cell<usize> = const { Cell::new(0) };
    }

    struct CountingAllocator;

    #[inline]
    fn record_alloc(size: usize) {
        let _ = ACTIVE.try_with(|active| {
            if !active.get() {
                return;
            }
            ALLOC_BYTES.with(|b| b.set(b.get().saturating_add(size)));
            ALLOC_COUNT.with(|c| c.set(c.get().saturating_add(1)));
            LIVE_BYTES.with(|live| {
                let next = live.get().saturating_add(size as isize);
                live.set(next);
                if next > 0 {
                    PEAK_LIVE_BYTES.with(|peak| {
                        let next_u = next as usize;
                        if next_u > peak.get() {
                            peak.set(next_u);
                        }
                    });
                }
            });
        });
    }

    #[inline]
    fn record_dealloc(size: usize) {
        let _ = ACTIVE.try_with(|active| {
            if !active.get() {
                return;
            }
            DEALLOC_BYTES.with(|b| b.set(b.get().saturating_add(size)));
            LIVE_BYTES.with(|live| live.set(live.get().saturating_sub(size as isize)));
        });
    }

    // SAFETY: Delegates all allocations directly to `std::alloc::System` and updates
    // thread-local integer counters only when explicitly enabled on the measurement thread.
    unsafe impl GlobalAlloc for CountingAllocator {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let ptr = unsafe { System.alloc(layout) };
            if !ptr.is_null() {
                record_alloc(layout.size());
            }
            ptr
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            record_dealloc(layout.size());
            unsafe { System.dealloc(ptr, layout) }
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let ptr = unsafe { System.alloc_zeroed(layout) };
            if !ptr.is_null() {
                record_alloc(layout.size());
            }
            ptr
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            let next = unsafe { System.realloc(ptr, layout, new_size) };
            if !next.is_null() {
                record_dealloc(layout.size());
                record_alloc(new_size);
            }
            next
        }
    }

    #[global_allocator]
    static GLOBAL_ALLOC: CountingAllocator = CountingAllocator;

    pub(crate) fn measure_alloc<R>(f: impl FnOnce() -> R) -> (R, AllocStats) {
        ALLOC_BYTES.with(|b| b.set(0));
        DEALLOC_BYTES.with(|b| b.set(0));
        ALLOC_COUNT.with(|c| c.set(0));
        LIVE_BYTES.with(|l| l.set(0));
        PEAK_LIVE_BYTES.with(|p| p.set(0));
        ACTIVE.with(|a| a.set(true));
        struct Guard;
        impl Drop for Guard {
            fn drop(&mut self) {
                ACTIVE.with(|a| a.set(false));
            }
        }
        let _guard = Guard;
        let result = f();
        ACTIVE.with(|a| a.set(false));
        let stats = AllocStats {
            alloc_bytes: ALLOC_BYTES.with(Cell::get),
            dealloc_bytes: DEALLOC_BYTES.with(Cell::get),
            alloc_count: ALLOC_COUNT.with(Cell::get),
            peak_live_bytes: PEAK_LIVE_BYTES.with(Cell::get),
        };
        (result, stats)
    }
}

uniffi::setup_scaffolding!();

#[derive(uniffi::Object)]
pub struct TroveMediaSession {
    inner: Arc<weft_media::MediaSession>,
}

#[uniffi::export]
impl TroveMediaSession {
    #[uniffi::constructor(callback(path = "argument[0]", retention = retained,
        threading = may_cross_thread, reentrancy = allowed))]
    pub fn open_source(source: Arc<dyn MediaByteSource>) -> Result<Arc<Self>, MediaError> {
        Ok(Arc::new(Self {
            inner: source::ForeignSource::open(source)?,
        }))
    }

    pub fn snapshot(&self) -> MediaState {
        self.inner.snapshot().into()
    }

    pub fn states(&self) -> BoxStream<'static, Result<MediaState, MediaError>> {
        Box::pin(self.inner.states().map(|state| Ok(state.into())))
    }

    /// Exactly one backend owns this stream until its real cleanup is acknowledged.
    pub fn attach_backend(
        &self,
    ) -> Result<BoxStream<'static, Result<BackendRequest, MediaError>>, MediaError> {
        Ok(Box::pin(
            self.inner
                .attach_backend()?
                .map(|request| Ok(request.into())),
        ))
    }

    pub fn command(&self, command: MediaCommand) -> Result<BackendRequest, MediaError> {
        self.inner
            .command(command.into())
            .map(Into::into)
            .map_err(Into::into)
    }

    pub fn report_backend(&self, report: BackendReport) -> Result<(), MediaError> {
        self.inner.report_backend(report.into()).map_err(Into::into)
    }

    pub fn read_at(
        &self,
        generation: u64,
        offset: u64,
        length: u32,
        priority: WorkPriority,
    ) -> Result<Arc<TroveMediaReadTask>, MediaError> {
        Ok(TroveMediaReadTask::new(self.inner.read_at(
            generation,
            offset,
            length as usize,
            priority.into(),
        )?))
    }

    pub fn reserve_resource(
        &self,
        generation: u64,
        kind: ResourceKind,
        bytes: u64,
        priority: WorkPriority,
    ) -> Result<Arc<TroveMediaLease>, MediaError> {
        Ok(Arc::new(TroveMediaLease {
            inner: Mutex::new(self.inner.reserve_resource(
                generation,
                kind.into(),
                bytes,
                priority.into(),
            )?),
        }))
    }

    /// Returns the retained outcome; Ok only means the report was delivered.
    pub async fn close(&self) -> Result<MediaCloseResult, MediaError> {
        self.inner.close().await.map(Into::into).map_err(Into::into)
    }
}

#[cfg(unix)]
#[cfg_attr(feature = "native-file-bindings", uniffi::export)]
impl TroveMediaSession {
    /// Ordinary file identity is a checked local version, never a content hash.
    #[cfg_attr(feature = "native-file-bindings", uniffi::constructor)]
    pub async fn open_file(path: String) -> Result<Arc<Self>, MediaError> {
        let source = tokio::task::spawn_blocking(move || weft_media::LocalFileSource::open(path))
            .await
            .map_err(|_| MediaError::Worker)??;
        Ok(Arc::new(Self {
            inner: weft_media::MediaSession::open(Arc::new(source))?,
        }))
    }
}
