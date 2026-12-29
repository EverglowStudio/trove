//! Boundary projection over the unified ordered publisher (`PublishedSession<S>`).
//! Engine owns admission, work, delivery receipts, cancellation and shutdown on both
//! native and Web executors.
use super::{
    UiCloseReport, UiFactEvent, UiFfiError, UiSnapshotEnvelope, UiTaskRef, UiWorkDisposition,
    UiWorkState, publisher::PublishedSession, receipts::Directives, rows::Layout,
};
#[cfg(test)]
use super::{UiRowFrame, UiWorkResult};
use rust_runtime::{BoxFuture, BoxStream, CancellationToken, SendOutsideWasm, SyncOutsideWasm};
use rust_state::{
    ActorError, Admission, Command, Event, HostWorkStatus, MonotonicClock, PendingEvent,
    PendingMeta, PendingRemoval, PendingSnapshot, PendingUpdate, RuntimeFeature, Store, TaskId,
    WorkClassification,
};
use serde::Serialize;
use std::future::Future;
use std::sync::Arc;

pub(crate) trait ClosableSession: SendOutsideWasm + SyncOutsideWasm {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport>;
}

/// Serializable wire mirror of R3 `rust_state::HostWorkStatus`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum PendingWorkStatusWire {
    Queued,
    Claimed,
    CancelRequested,
}

impl From<HostWorkStatus> for PendingWorkStatusWire {
    fn from(status: HostWorkStatus) -> Self {
        match status {
            HostWorkStatus::Queued => Self::Queued,
            HostWorkStatus::Claimed => Self::Claimed,
            HostWorkStatus::CancelRequested => Self::CancelRequested,
        }
    }
}

/// Serializable wire mirror of R3 `rust_state::PendingMeta` (never carries raw secrets).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct PendingWorkMetaWire {
    pub task: UiTaskRef,
    pub status: PendingWorkStatusWire,
    pub sensitive: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    pub privileged: bool,
    pub irreversible_once_claimed: bool,
    pub requires_two_phase_ack: bool,
}

impl PendingWorkMetaWire {
    pub(super) fn from_meta(instance_id: &str, session: &str, meta: &PendingMeta) -> Self {
        // When a private session stores allowlisted JSON in `meta.kind`, extract only its
        // low-cardinality `kind` tag for the decoupled R3 metadata stream.
        let safe_kind = meta.kind.as_deref().map(|raw| {
            if raw.starts_with('{') {
                serde_json::from_str::<serde_json::Value>(raw)
                    .ok()
                    .and_then(|v| v.get("kind").and_then(|k| k.as_str()).map(str::to_owned))
                    .unwrap_or_else(|| "work".to_owned())
            } else {
                raw.to_owned()
            }
        });
        Self {
            task: UiTaskRef::new(instance_id, session, meta.task),
            status: meta.status.into(),
            sensitive: meta.sensitive,
            kind: safe_kind,
            privileged: meta.privileged,
            irreversible_once_claimed: meta.irreversible_once_claimed,
            requires_two_phase_ack: meta.requires_two_phase_ack,
        }
    }
}

/// Serializable wire mirror of R3 `rust_state::PendingSnapshot`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct PendingWorkSnapshotWire {
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub revision: u64,
    #[serde(with = "trove_ui::u64_decimal_serde")]
    pub cursor: u64,
    pub entries: Vec<PendingWorkMetaWire>,
}

impl PendingWorkSnapshotWire {
    pub(super) fn from_snapshot(instance_id: &str, session: &str, snap: &PendingSnapshot) -> Self {
        Self {
            revision: snap.revision,
            cursor: snap.cursor,
            entries: snap
                .entries
                .iter()
                .map(|m| PendingWorkMetaWire::from_meta(instance_id, session, m))
                .collect(),
        }
    }
}

/// Serializable wire mirror of R3 `rust_state::PendingRemoval`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum PendingWorkRemovalWire {
    Completed,
    CancelledUnclaimed,
    CancelledAcknowledged,
}

impl From<PendingRemoval> for PendingWorkRemovalWire {
    fn from(reason: PendingRemoval) -> Self {
        match reason {
            PendingRemoval::Completed => Self::Completed,
            PendingRemoval::CancelledUnclaimed => Self::CancelledUnclaimed,
            PendingRemoval::CancelledAcknowledged => Self::CancelledAcknowledged,
        }
    }
}

/// Serializable wire mirror of R3 `rust_state::PendingEvent`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub(super) enum PendingWorkEventWire {
    Added {
        meta: PendingWorkMetaWire,
    },
    Updated {
        meta: PendingWorkMetaWire,
    },
    Removed {
        task: UiTaskRef,
        reason: PendingWorkRemovalWire,
    },
}

/// Serializable wire mirror of R3 `rust_state::PendingUpdate` / `Event::Gap`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum PendingWorkUpdateWire {
    Update {
        #[serde(with = "trove_ui::u64_decimal_serde")]
        cursor: u64,
        #[serde(with = "trove_ui::u64_decimal_serde")]
        revision: u64,
        events: Vec<PendingWorkEventWire>,
    },
    DeliveryGap {
        #[serde(with = "trove_ui::u64_decimal_serde")]
        after: u64,
        #[serde(with = "trove_ui::u64_decimal_serde")]
        through: u64,
    },
}

pub(super) fn format_pending_update_event(
    instance_id: &str,
    session: &str,
    event: Event<PendingUpdate>,
) -> Result<String, UiFfiError> {
    let wire = match event {
        Event::Item { cursor, value } => PendingWorkUpdateWire::Update {
            cursor,
            revision: value.revision,
            events: value
                .events
                .into_iter()
                .map(|ev| match ev {
                    PendingEvent::Added(meta) => PendingWorkEventWire::Added {
                        meta: PendingWorkMetaWire::from_meta(instance_id, session, &meta),
                    },
                    PendingEvent::Updated(meta) => PendingWorkEventWire::Updated {
                        meta: PendingWorkMetaWire::from_meta(instance_id, session, &meta),
                    },
                    PendingEvent::Removed { task, reason } => PendingWorkEventWire::Removed {
                        task: UiTaskRef::new(instance_id, session, task),
                        reason: reason.into(),
                    },
                })
                .collect(),
        },
        Event::Gap { after, through } => PendingWorkUpdateWire::DeliveryGap { after, through },
    };
    serde_json::to_string(&wire).map_err(UiFfiError::serialization)
}

pub(super) enum Delivery<S: RuntimeFeature> {
    Internal,
    Host {
        generation: fn(&S::Work) -> Option<u64>,
        reserve: fn(&S, &S::Intent) -> usize,
        reply_slots: fn(&S, &S::Reply) -> usize,
        private_slots: fn(&S::Work) -> usize,
    },
    HostClassified {
        generation: fn(&S::Work) -> Option<u64>,
        classify: fn(&S::Work) -> WorkClassification,
        reserve: fn(&S, &S::Intent) -> usize,
        reply_slots: fn(&S, &S::Reply) -> usize,
        private_slots: fn(&S::Work) -> usize,
    },
}

pub(super) struct UiSession<S: RuntimeFeature> {
    published: PublishedSession<S>,
}

impl<S: RuntimeFeature> Clone for UiSession<S> {
    fn clone(&self) -> Self {
        Self {
            published: self.published.clone(),
        }
    }
}

impl<S> UiSession<S>
where
    S: RuntimeFeature,
    S::Fact: Serialize,
    S::Work: Clone + Serialize + SyncOutsideWasm,
    S::Reply: Clone + PartialEq + SyncOutsideWasm,
{
    pub(super) fn start_from_store<Fut, Ser>(
        store: Store<S>,
        generation: fn(&S::View) -> u64,
        serialize: Ser,
        layout: Layout,
        delivery: Delivery<S>,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, UiFfiError>
    where
        Ser: Fn(&S::View, Directives<'_, S::Work>) -> Result<String, serde_json::Error>
            + SendOutsideWasm
            + 'static,
        Fut: Future<Output = Result<S::Reply, ActorError>> + SendOutsideWasm + 'static,
    {
        let published = PublishedSession::start_raw(
            None,
            store,
            MonotonicClock::default(),
            generation,
            serialize,
            layout,
            delivery,
            None,
            |_| {},
            driver,
        )?;
        Ok(Self { published })
    }

    pub(super) fn set_metrics_enabled(&self, enabled: bool) {
        self.published.set_metrics_enabled(enabled);
    }

    pub(super) fn drain_diagnostics(&self) -> super::UiDiagnostics
    where
        S::Metric: Into<super::UiMetric>,
    {
        self.published.drain_diagnostics()
    }

    pub(super) fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.published.snapshot()
    }

    pub(super) fn current_view(&self) -> Result<S::View, UiFfiError> {
        self.published.current_view()
    }

    pub(super) fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        self.published.states()
    }

    #[cfg(test)]
    pub(super) fn row_updates(&self) -> BoxStream<'static, Result<UiRowFrame, UiFfiError>> {
        self.published.row_updates()
    }

    pub(super) fn facts_after(
        &self,
        cursor: u64,
    ) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.published.facts_after(cursor)
    }

    pub(super) fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.published.facts()
    }

    async fn request(
        &self,
        cmd: Command<S::Intent, S::Reply>,
    ) -> Result<(UiWorkState, Option<UiWorkDisposition>), UiFfiError> {
        let rx = self.published.subscribe_views();
        let instance_id = Arc::<str>::from(self.published.instance_id());
        let session = Arc::<str>::from(self.published.session_id());
        let host = match &cmd {
            Command::Complete(task, _) => Some(*task),
            _ => None,
        };
        let result = self
            .published
            .engine()
            .request(cmd, move |decision, accepted| {
                let mut snapshot = rx
                    .borrow()
                    .as_ref()
                    .ok_or(UiFfiError::Closed)?
                    .full_envelope();
                let mut disposition = None;
                if let Some(result) = decision {
                    if host.is_none() && result.admission != Admission::Applied {
                        return Err(rejected_intent(result.admission));
                    }
                    snapshot.respond(&result)?;
                    disposition = result.disposition.map(Into::into);
                }
                let unacknowledged = accepted
                    .into_iter()
                    .map(|task| UiTaskRef::new(&instance_id, &session, task))
                    .collect();
                Ok((
                    UiWorkState {
                        snapshot,
                        unacknowledged,
                    },
                    disposition,
                ))
            })
            .await;
        // A child may be withdrawn by cleanup between reading its directive
        // and receiving the response. Shutdown can then win reply delivery.
        // Accepted receipts remain owned by the host until acknowledged.
        if matches!(result, Err(ActorError::Cancelled))
            && self.published.is_closing_started()
            && host.is_some_and(|task| {
                self.published.engine().disposition(task) == rust_state::Disposition::Retired
            })
        {
            return Err(UiFfiError::Closed);
        }
        result?
    }

    pub(super) async fn dispatch(
        &self,
        intent: S::Intent,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        Ok(self.request(Command::Send(intent)).await?.0.snapshot)
    }

    pub(super) async fn cleanup(
        &self,
        intent: S::Intent,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        Ok(self.request(Command::Cleanup(intent)).await?.0.snapshot)
    }

    #[cfg(test)]
    pub(super) async fn receive(
        &self,
        task: UiTaskRef,
        reply: S::Reply,
    ) -> Result<UiWorkResult, UiFfiError> {
        let id = task.resolve(
            self.published.instance_id(),
            self.published.session_id(),
            self.published.owner_id(),
        )?;
        let (state, disposition) = self.request(Command::Complete(id, reply)).await?;
        let disposition = disposition.ok_or_else(|| UiFfiError::Internal {
            message: "missing host disposition".into(),
        })?;
        Ok(UiWorkResult { disposition, state })
    }

    #[cfg(test)]
    pub(super) fn disposition(&self, task: UiTaskRef) -> Result<UiWorkDisposition, UiFfiError> {
        self.published.disposition(task)
    }

    #[cfg(test)]
    pub(super) fn acknowledge(&self, task: UiTaskRef) -> Result<bool, UiFfiError> {
        self.published.acknowledge(task)
    }

    #[cfg(test)]
    pub(super) fn pending_work_json(&self) -> Result<String, UiFfiError> {
        self.published.pending_work_json()
    }

    pub(super) fn cancel(&self) {
        self.published.cancel();
    }

    /// The existing close task survives the loss of every individual waiter.
    pub(super) async fn close_once(
        &self,
        work: impl Future<Output = UiCloseReport> + SendOutsideWasm + 'static,
    ) -> UiCloseReport {
        self.published.close_once(work).await
    }

    pub(super) async fn shutdown(&self) -> UiCloseReport {
        self.published.shutdown().await
    }
}

fn rejected_intent(admission: Admission) -> UiFfiError {
    match admission {
        Admission::Busy => UiFfiError::Unavailable {
            message: "acknowledge outstanding work before dispatch".into(),
        },
        other => UiFfiError::invalid_input(format!("rejected intent: {other:?}")),
    }
}
