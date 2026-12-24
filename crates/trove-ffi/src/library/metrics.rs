//! Only these payload-free categories may leave the live owner.
use super::TroveLibrary;
use rust_state::{Batch, DispatchBatch, Feature, Hub, Input, SharedMetrics};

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

/// Capture consent before projecting the step. A revoke/re-enable between
/// projection and delivery cannot export metrics from the previous epoch.
pub(super) fn apply<S: Feature<Metric = LibraryMetric, View: Clone + PartialEq>>(
    hub: &mut Hub<S>,
    input: Input<S::Intent, S::Reply>,
    sink: &Sink,
) -> DispatchBatch<S> {
    let permit = sink.permit();
    hub.enable_metrics(permit.is_some());
    let mut batch = hub.apply(input, 0);
    if let Some(permit) = permit {
        sink.commit(permit, std::mem::take(&mut batch.metrics));
    }
    batch
}
