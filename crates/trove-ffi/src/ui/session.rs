//! Boundary projection over the unified ordered publisher (`PublishedSession<S>`).
//! Engine owns admission, work, delivery receipts, cancellation and shutdown on both
//! native and Web executors.
use super::{
    UiCloseReport, UiDispatchDecision, UiFactEvent, UiFfiError, UiRowFrame, UiSnapshotEnvelope,
    UiTaskRef, UiWorkDisposition, UiWorkResult, UiWorkState,
    publisher::{
        PublishedFullObservation, PublishedObservation, PublishedRowObservation, PublishedSession,
    },
    receipts::Directives,
    rows::{Frame, FrameMeta, Layout, Views},
};
use rust_runtime::{BoxFuture, BoxStream, CancellationToken, SendOutsideWasm, SyncOutsideWasm};
#[cfg(feature = "ui-smoke")]
use rust_state::Engine;
use rust_state::{
    ActorError, Admission, ClaimAuthority, ClaimError, ClaimToken, ClaimedTask, CloseHandle,
    Command, Decision, Disposition, Event, EventLog, HostWorkStatus, MonotonicClock,
    PendingEvent, PendingMeta, PendingRemoval, PendingSnapshot, PendingUpdate, RedactedPublication,
    RuntimeFeature, Store, TaskId, TaskRef, WorkClassification,
};
use serde::Serialize;
use std::future::Future;
#[cfg(feature = "ui-smoke")]
use std::sync::{Arc, OnceLock};
#[cfg(not(feature = "ui-smoke"))]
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
    pub(super) fn from_snapshot(
        instance_id: &str,
        session: &str,
        snap: &PendingSnapshot,
    ) -> Self {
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
    #[cfg(feature = "ui-smoke")]
    pub(super) smoke: Arc<OnceLock<super::smoke_action::Recorder<S::Intent>>>,
    published: PublishedSession<S>,
}

impl<S: RuntimeFeature> Clone for UiSession<S> {
    fn clone(&self) -> Self {
        Self {
            #[cfg(feature = "ui-smoke")]
            smoke: self.smoke.clone(),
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
    pub(super) fn start<Fut>(
        initial: S,
        generation: fn(&S::View) -> u64,
        layout: Layout,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, UiFfiError>
    where
        S::View: Serialize,
        Fut: Future<Output = Result<S::Reply, ActorError>> + SendOutsideWasm + 'static,
    {
        Self::start_from_store(
            Store::new(initial),
            generation,
            |view, _| serde_json::to_string(view),
            layout,
            Delivery::Internal,
            driver,
        )
    }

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
        Self::start_from_store_with_clock_and_notify(
            store,
            MonotonicClock::default(),
            generation,
            serialize,
            layout,
            delivery,
            |_| {},
            driver,
        )
    }

    pub(super) fn start_from_store_with_clock<Fut, Ser>(
        store: Store<S>,
        clock: MonotonicClock,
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
        Self::start_from_store_with_clock_and_notify(
            store,
            clock,
            generation,
            serialize,
            layout,
            delivery,
            |_| {},
            driver,
        )
    }

    pub(super) fn start_from_store_with_notify<Fut, Ser, Notify>(
        store: Store<S>,
        generation: fn(&S::View) -> u64,
        serialize: Ser,
        layout: Layout,
        delivery: Delivery<S>,
        on_notify: Notify,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, UiFfiError>
    where
        Ser: Fn(&S::View, Directives<'_, S::Work>) -> Result<String, serde_json::Error>
            + SendOutsideWasm
            + 'static,
        Notify: FnMut(&S::Work) + SendOutsideWasm + 'static,
        Fut: Future<Output = Result<S::Reply, ActorError>> + SendOutsideWasm + 'static,
    {
        Self::start_from_store_with_clock_and_notify(
            store,
            MonotonicClock::default(),
            generation,
            serialize,
            layout,
            delivery,
            on_notify,
            driver,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn start_from_store_with_clock_and_notify<Fut, Ser, Notify>(
        store: Store<S>,
        clock: MonotonicClock,
        generation: fn(&S::View) -> u64,
        serialize: Ser,
        layout: Layout,
        delivery: Delivery<S>,
        on_notify: Notify,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, UiFfiError>
    where
        Ser: Fn(&S::View, Directives<'_, S::Work>) -> Result<String, serde_json::Error>
            + SendOutsideWasm
            + 'static,
        Notify: FnMut(&S::Work) + SendOutsideWasm + 'static,
        Fut: Future<Output = Result<S::Reply, ActorError>> + SendOutsideWasm + 'static,
    {
        let published = PublishedSession::start_raw(
            None,
            store,
            clock,
            generation,
            serialize,
            layout,
            delivery,
            None,
            on_notify,
            driver,
        )?;
        Ok(Self {
            published,
            #[cfg(feature = "ui-smoke")]
            smoke: Arc::default(),
        })
    }

    /// Start a session whose row frames are projected directly from typed views
    /// via R1 `IndexedProjection` without double JSON serialization/parsing.
    pub(super) fn start_typed_from_store<Fut, Build>(
        store: Store<S>,
        generation: fn(&S::View) -> u64,
        build_frame: Build,
        delivery: Delivery<S>,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, UiFfiError>
    where
        Build: Fn(
                FrameMeta,
                &S::View,
                Directives<'_, S::Work>,
                &str,
                Option<&Frame>,
            ) -> Result<Arc<Frame>, UiFfiError>
            + SendOutsideWasm
            + 'static,
        Fut: Future<Output = Result<S::Reply, ActorError>> + SendOutsideWasm + 'static,
    {
        Self::start_typed_from_store_with_clock(
            store,
            MonotonicClock::default(),
            generation,
            build_frame,
            delivery,
            driver,
        )
    }

    pub(super) fn start_typed_from_store_with_clock<Fut, Build>(
        store: Store<S>,
        clock: MonotonicClock,
        generation: fn(&S::View) -> u64,
        build_frame: Build,
        delivery: Delivery<S>,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, UiFfiError>
    where
        Build: Fn(
                FrameMeta,
                &S::View,
                Directives<'_, S::Work>,
                &str,
                Option<&Frame>,
            ) -> Result<Arc<Frame>, UiFfiError>
            + SendOutsideWasm
            + 'static,
        Fut: Future<Output = Result<S::Reply, ActorError>> + SendOutsideWasm + 'static,
    {
        let published = PublishedSession::start_typed(
            None,
            store,
            clock,
            generation,
            move |meta, view, directives, _instance_id, session_id, old| {
                build_frame(meta, view, directives, session_id, old)
            },
            delivery,
            driver,
        )?;
        Ok(Self {
            published,
            #[cfg(feature = "ui-smoke")]
            smoke: Arc::default(),
        })
    }

    /// Start an R3-converged sensitive host session backed directly by `rust-state`'s
    /// `Engine::external` + `classify_host_work` + `claim_authority` + `pending_log` +
    /// `observe_redacted` + `observe_pending()`. Sensitive payloads live exclusively inside
    /// `rust-state`'s private vault, never enter `Pending::work` or `observe`, and are
    /// retrievable strictly once via authorized `claim_ready`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn start_r3_private_host<Ser, Obs>(
        store: Store<S>,
        generation: fn(&S::View) -> u64,
        classify: fn(&S::Work) -> WorkClassification,
        authority: ClaimAuthority,
        serialize: Ser,
        layout: Layout,
        on_redacted_commit: Obs,
    ) -> Result<Self, UiFfiError>
    where
        S::View: Clone,
        Ser: Fn(&S::View, &[PendingMeta]) -> Result<String, serde_json::Error>
            + SendOutsideWasm
            + 'static,
        Obs: FnMut(&RedactedPublication<'_, S>, &EventLog<UiFactEvent>) + SendOutsideWasm + 'static,
    {
        let published = PublishedSession::start_redacted(
            None,
            store,
            generation,
            classify,
            authority,
            serialize,
            layout,
            on_redacted_commit,
        )?;
        Ok(Self {
            published,
            #[cfg(feature = "ui-smoke")]
            smoke: Arc::default(),
        })
    }

    #[allow(dead_code)]
    pub(super) fn published(&self) -> &PublishedSession<S> {
        &self.published
    }

    #[allow(dead_code)]
    pub(super) fn instance_id(&self) -> &str {
        self.published.instance_id()
    }

    #[allow(dead_code)]
    pub(super) fn observe_initial_and_stream(&self) -> Result<PublishedObservation, UiFfiError> {
        self.published.observe_initial_and_stream()
    }

    #[allow(dead_code)]
    pub(super) fn observe_with_facts(&self) -> Result<PublishedFullObservation, UiFfiError> {
        self.published.observe_with_facts()
    }

    #[allow(dead_code)]
    pub(super) fn observe_rows_and_stream(&self) -> Result<PublishedRowObservation, UiFfiError> {
        self.published.observe_rows_and_stream()
    }

    #[allow(dead_code)]
    pub(super) fn recover_from_gap(
        &self,
        expected_instance_id: &str,
    ) -> Result<PublishedFullObservation, UiFfiError> {
        self.published.recover_from_gap(expected_instance_id)
    }

    #[allow(dead_code)]
    pub(super) fn revoke(&self) {
        self.published.revoke();
    }

    #[allow(dead_code)]
    pub(super) async fn dispatch_decision(
        &self,
        intent: S::Intent,
    ) -> Result<UiDispatchDecision, UiFfiError> {
        self.published.dispatch_decision(intent).await
    }

    pub(super) async fn republish_snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.published.republish_snapshot().await
    }

    pub(super) fn owner_id(&self) -> u64 {
        self.published.owner_id()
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

    pub(super) fn fact_sender(&self) -> EventLog<UiFactEvent> {
        self.published.fact_sender()
    }

    pub(super) fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.published.snapshot()
    }

    pub(super) fn current_view(&self) -> Result<S::View, UiFfiError> {
        self.published.current_view()
    }

    pub(super) fn subscribe_views(&self) -> Views {
        self.published.subscribe_views()
    }

    pub(super) fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        self.published.states()
    }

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

    // ---- R3 Redacted Pending Metadata, Decoupled Updates & Batch Ack ----

    pub(super) fn pending_meta_raw(&self) -> PendingSnapshot {
        self.published.pending_meta_raw()
    }

    pub(super) fn pending_meta_json(&self) -> Result<String, UiFfiError> {
        self.published.pending_meta_json()
    }

    pub(super) fn pending_updates_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        self.published.pending_updates_json()
    }

    pub(super) fn claim_ready(
        &self,
        auth: &ClaimToken,
    ) -> Result<Vec<ClaimedTask<S::Work>>, ClaimError> {
        self.published.claim_ready(auth)
    }

    pub(super) fn host_work_status_raw(&self, task: TaskRef) -> Option<HostWorkStatus> {
        self.published.host_work_status_raw(task)
    }

    pub(super) fn disposition_raw(&self, task: TaskRef) -> Disposition {
        self.published.disposition_raw(task)
    }

    pub(super) fn unacknowledged_cancellations_raw(&self) -> Vec<TaskRef> {
        self.published.unacknowledged_cancellations_raw()
    }

    pub(super) fn acknowledge_cancelled_raw(&self, task: TaskRef) -> bool {
        self.published.acknowledge_cancelled_raw(task)
    }

    pub(super) fn acknowledge_cancelled_batch_raw(&self, tasks: &[TaskRef]) -> usize {
        self.published.acknowledge_cancelled_batch_raw(tasks)
    }

    pub(super) async fn complete_and_acknowledge_raw(
        &self,
        task: TaskRef,
        reply: S::Reply,
    ) -> Result<Decision<S::Fact>, ActorError> {
        self.published.complete_and_acknowledge_raw(task, reply).await
    }

    pub(super) fn begin_close_raw(&self) -> CloseHandle {
        self.published.begin_close_raw()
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

    #[cfg(feature = "ui-smoke")]
    pub(super) fn smoke_engine(&self) -> Result<&Arc<Engine<S>>, UiFfiError> {
        if self.published.is_closing_started() {
            return Err(UiFfiError::Closed);
        }
        Ok(self.published.engine())
    }

    pub(super) async fn dispatch(
        &self,
        intent: S::Intent,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        // Engine::request has no metadata parameter. Only the internal action
        // driver uses this path, so there are no host receipts to collect.
        #[cfg(feature = "ui-smoke")]
        if let Some(recorder) = self.smoke.get()
            && let Some(meta) = recorder.user_action(&intent)
            && let Some(_recording) = recorder.active().await
        {
            let decision = self
                .published
                .engine()
                .dispatch_with_meta(intent, meta)
                .await?;
            if decision.admission != Admission::Applied {
                return Err(rejected_intent(decision.admission));
            }
            let mut snapshot = self.snapshot()?;
            let sequence = snapshot.sequence;
            snapshot.respond(&decision)?;
            snapshot.sequence = sequence.max(decision.sequence);
            return Ok(snapshot);
        }
        Ok(self.request(Command::Send(intent)).await?.0.snapshot)
    }

    pub(super) async fn cleanup(
        &self,
        intent: S::Intent,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        Ok(self.request(Command::Cleanup(intent)).await?.0.snapshot)
    }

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

    /// R3 tiered completion: completes and auto-acknowledges non-lease host tasks in one
    /// round-trip while preserving strict two-phase receipts for `requires_two_phase_ack` tasks.
    pub(super) async fn receive_and_acknowledge(
        &self,
        task: UiTaskRef,
        reply: S::Reply,
    ) -> Result<UiWorkResult, UiFfiError> {
        let id = task.resolve(
            self.published.instance_id(),
            self.published.session_id(),
            self.published.owner_id(),
        )?;
        let decision = match self.published.complete_and_acknowledge_raw(id, reply).await {
            Ok(decision) => decision,
            Err(ActorError::Cancelled)
                if self.published.is_closing_started()
                    && self.published.disposition_raw(id) == rust_state::Disposition::Retired =>
            {
                return Err(UiFfiError::Closed);
            }
            Err(err) => return Err(err.into()),
        };
        let disposition =
            decision
                .disposition
                .map(Into::into)
                .ok_or_else(|| UiFfiError::Internal {
                    message: "missing host disposition".into(),
                })?;
        let mut state = self.reconcile().await?;
        state.snapshot.respond(&decision)?;
        Ok(UiWorkResult { disposition, state })
    }

    pub(super) async fn reconcile(&self) -> Result<UiWorkState, UiFfiError> {
        Ok(self.request(Command::Inspect).await?.0)
    }

    pub(super) fn disposition(&self, task: UiTaskRef) -> Result<UiWorkDisposition, UiFfiError> {
        self.published.disposition(task)
    }

    pub(super) fn acknowledge(&self, task: UiTaskRef) -> Result<bool, UiFfiError> {
        self.published.acknowledge(task)
    }

    pub(super) fn acknowledge_batch(&self, tasks: &[UiTaskRef]) -> Result<u32, UiFfiError> {
        self.published.acknowledge_batch(tasks)
    }

    pub(super) fn pending_work_json(&self) -> Result<String, UiFfiError> {
        self.published.pending_work_json()
    }

    pub(super) fn pending_work_count(&self, predicate: impl Fn(&S::Work) -> bool) -> usize {
        self.published.pending_work_count(predicate)
    }

    pub(super) async fn wait_until_no_pending_work(
        &self,
        mut rx: Views,
        predicate: impl Fn(&S::Work) -> bool,
    ) {
        while rx.borrow_and_update().is_some() && self.pending_work_count(&predicate) > 0 {
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    pub(super) async fn wait_view_until(
        &self,
        mut rx: Views,
        predicate: impl Fn(&S::View) -> bool,
    ) {
        loop {
            if rx.borrow_and_update().is_none()
                || self.current_view().is_ok_and(|view| predicate(&view))
            {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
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
        #[cfg(feature = "ui-smoke")]
        let smoke_failed = if let Some(recorder) = self.smoke.get() {
            recorder.drain(self.published.engine()).await.is_err()
        } else {
            false
        };
        #[allow(unused_mut)]
        let mut report = self.published.shutdown().await;
        #[cfg(feature = "ui-smoke")]
        if smoke_failed {
            report.clean = false;
            report
                .errors
                .push("smoke recording revocation failed".into());
        }
        report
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
