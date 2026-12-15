//! Only these payload-free categories may leave the live owner.
use super::TroveLibrary;
use rust_state::{Batch, Metrics};
use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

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

#[derive(Clone)]
pub(super) struct Sink(Arc<Mutex<Metrics<LibraryMetric>>>);

impl Default for Sink {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Metrics::new(
            NonZeroUsize::new(64).unwrap(),
        ))))
    }
}

impl Sink {
    pub fn record(&self, events: Vec<LibraryMetric>) {
        if !events.is_empty() {
            self.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend(events);
        }
    }
}

impl TroveLibrary {
    /// Off by default. Withdrawing permission also clears queued events and loss counters.
    pub fn set_metrics_enabled(&self, enabled: bool) {
        self.inner
            .shared
            .metrics
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_enabled(enabled);
    }

    /// Destructive read for a single Rust exporter. No inputs or identifiers are collected.
    pub fn drain_metrics(&self) -> Batch<LibraryMetric> {
        self.inner
            .shared
            .metrics
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
    }
}
