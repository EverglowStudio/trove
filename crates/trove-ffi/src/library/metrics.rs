//! Only these payload-free categories may leave the live owner.
use super::TroveLibrary;
use rust_state::{Batch, SharedMetrics};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LibraryMetric {
    PageLoaded,
    ImageSelected,
    ThumbnailReady,
    PreviewReady,
    DetailReady,
    #[cfg(unix)]
    JobObservationFailed,
}

pub(super) type Sink = SharedMetrics<LibraryMetric>;

impl TroveLibrary {
    /// Off by default. Withdrawing permission also clears queued events and loss counters.
    pub fn set_metrics_enabled(&self, enabled: bool) {
        self.inner.shared.metrics.set_enabled(enabled);
    }

    /// Take the pending live events and the number dropped since the previous drain.
    pub fn drain_metrics(&self) -> Batch<LibraryMetric> {
        self.inner.shared.metrics.drain()
    }
}
