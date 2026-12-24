//! Explicitly authorized, in-memory categories. No payload, cursor, request
//! identity, free-form label or diagnostic string is part of this interface.
use super::*;
use rust_state::{Batch, RuntimeCounters};

macro_rules! metric_categories {
    ($($kind:ident { $($category:ident),+ }),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
        pub enum UiMetric { $($($category,)+)+ }

        $(impl From<trove_ui::$kind> for UiMetric {
            fn from(value: trove_ui::$kind) -> Self {
                match value {
                    $(trove_ui::$kind::$category => Self::$category,)+
                }
            }
        })+
    };
}

// Exhaustive matches force a privacy review when a category changes.
metric_categories! {
    ActionMetric { CommandDispatched, CommandSucceeded, CommandFailed, CommandUnknown, CommandReconciled, UndoDispatched },
    ConnectionMetric { Connected, Disconnected, Reconnecting, Unauthorized, RemoteWatermarkConfirmed },
    InspectorMetric { DetailLoaded, Disambiguated, WritePrepared },
    ActivityMetric { JobsLoaded, ObservationStarted, ObservationStopped, ObservationStale, BatchLoaded },
    RouteOpsMetric { RoutesLoaded, RouteRefreshed, RouteError },
    SubscriptionOpsMetric { GroupsLoaded, SubscriptionMutated, RunNowDispatched, PaidSyncApplied },
    MediaStageMetric { Opened, Switched, ReadFailed, StaleRejected, Closed },
    ThumbnailMetric { Decoded, LateDiscarded, PressureReclaimed },
    ViewEditorMetric { Previewed, Saved, SavedAs, ConflictEncountered, ReRandomized, Cancelled },
    ViewMetric { PageLoaded, SearchCompleted, LayoutSwitched, ColumnDrilled },
    WorkspaceMetric { TabSelected, SplitTabCreated, TabClosed, AudioSwitched, LayoutCommitted },
}

#[derive(Clone, Debug, Default, PartialEq, Eq, uniffi::Record)]
pub struct UiDiagnostics {
    pub events: Vec<UiMetric>,
    pub dropped: u64,
    pub rejected: u64,
    pub withdrawn: u64,
    pub peak_draining: u64,
    pub queue_full: u64,
    pub gaps: u64,
    pub resets: u64,
}

impl UiDiagnostics {
    pub(super) fn append<M: Into<UiMetric>>(
        &mut self,
        (batch, counts): (Batch<M>, RuntimeCounters),
    ) {
        self.events.extend(batch.events.into_iter().map(Into::into));
        self.dropped = self.dropped.saturating_add(batch.dropped);
        self.rejected = self.rejected.saturating_add(counts.rejected);
        self.withdrawn = self.withdrawn.saturating_add(counts.withdrawn);
        self.peak_draining = self.peak_draining.max(counts.peak_draining as u64);
        self.queue_full = self.queue_full.saturating_add(counts.queue_full);
        self.gaps = self.gaps.saturating_add(counts.gaps);
        self.resets = self.resets.saturating_add(counts.resets);
    }
}

macro_rules! diagnostics {
    ($($owner:ident),+ $(,)?) => {
        $(
            #[uniffi::export]
            impl $owner {
                /// Disabled at creation. Revoking discards all buffered events.
                pub fn set_metrics_enabled(&self, enabled: bool) {
                    self.session.set_metrics_enabled(enabled);
                }

                /// One designated consumer drains each batch exactly once.
                pub fn drain_diagnostics(&self) -> UiDiagnostics {
                    self.session.drain_diagnostics()
                }
            }
        )+
    };
}

diagnostics!(
    TroveUiWorkspace,
    TroveUiView,
    TroveUiInspector,
    TroveUiActionCenter,
    TroveUiViewEditor,
    TroveUiMediaStage,
    TroveUiThumbnails,
    TroveUiConnection,
    TroveUiActivity,
    TroveUiSubscriptions,
    TroveUiRoutes,
);

#[uniffi::export]
impl TroveUiManagement {
    pub fn set_metrics_enabled(&self, enabled: bool) -> Result<(), UiFfiError> {
        #[cfg(unix)]
        {
            self.inner.set_metrics_enabled(enabled);
            Ok(())
        }
        #[cfg(not(unix))]
        {
            let _ = enabled;
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }

    pub fn drain_diagnostics(&self) -> Result<UiDiagnostics, UiFfiError> {
        #[cfg(unix)]
        {
            Ok(self.inner.drain_diagnostics())
        }
        #[cfg(not(unix))]
        {
            Err(UiFfiError::Unsupported {
                message: "management sessions are only supported on Unix hosts".into(),
            })
        }
    }
}
