//! Boundary projection only. Engine owns admission, work, delivery receipts,
//! cancellation and shutdown on both native and Web executors.
use super::{
    UiCloseReport, UiFactEvent, UiFfiError, UiRowFrame, UiSnapshotEnvelope, UiTaskRef,
    UiWorkDisposition, UiWorkResult, UiWorkState,
    receipts::{Directives, PendingWorkDirective},
    rows::{self, Frame, FrameMeta, Layout, Views},
};
use futures::{StreamExt, stream};
use rust_runtime::{
    BoxFuture, BoxStream, CancellationToken, SendOutsideWasm, SharedTask, SyncOutsideWasm,
};
use rust_state::{
    ActorError, Admission, Command, Effect, Engine, Event, EventLog, Input, Pending,
    RuntimeFeature, Store, TaskId,
};
use serde::Serialize;
use std::{
    future::Future,
    num::NonZeroUsize,
    sync::{Arc, Mutex, OnceLock},
};
use tokio::sync::watch;

const EVENT_CAPACITY: usize = 256;
const RECEIPT_CAPACITY: usize = 512;

pub(crate) trait ClosableSession: SendOutsideWasm + SyncOutsideWasm {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport>;
}

/// Observer for host-driven sessions whose work payloads may contain write-only
/// secrets (subscribe URLs, tokens, import payloads) that must never enter
/// `Engine`'s external `Pending` book, snapshots, or `facts()` streams.
pub(super) trait PrivateWorkObserver<W>: SendOutsideWasm + SyncOutsideWasm {
    fn on_effect_run(&self, id: TaskId, work: &W);
    /// Returns `true` when `work.cancel_task` should be emitted to `facts()`.
    fn on_effect_cancel(&self, id: TaskId) -> bool;
    /// Updates tracker entries BEFORE snapshot projection so the new snapshot
    /// omits the received task while including any follow-up `Effect::Run`.
    fn on_received(&self, id: TaskId);
    /// Signals completion waiters STRICTLY AFTER the updated snapshot and any
    /// follow-up effects have been published.
    fn after_published(&self, received_id: Option<TaskId>);
    fn format_work_fact(&self, id: TaskId, work: &W) -> Option<UiFactEvent>;
}

trait ViewProjector<V>: SendOutsideWasm {
    fn project(&self, view: &V) -> Result<String, serde_json::Error>;
}

impl<V, F> ViewProjector<V> for F
where
    F: Fn(&V) -> Result<String, serde_json::Error> + SendOutsideWasm,
{
    fn project(&self, view: &V) -> Result<String, serde_json::Error> {
        self(view)
    }
}

struct RepublishState<V> {
    view: V,
    sequence: u64,
    revision: u64,
    view_revision: u64,
    generation: fn(&V) -> u64,
    layout: Layout,
    serialize: Box<dyn ViewProjector<V>>,
    views: rows::Sender,
    facts: EventLog<UiFactEvent>,
    session: Arc<str>,
}

impl<V> RepublishState<V> {
    fn publish_now(&mut self, views: &rows::Sender) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| UiFfiError::Internal {
                message: "snapshot revision overflow".into(),
            })?;
        let json = self
            .serialize
            .project(&self.view)
            .map_err(UiFfiError::serialization)?;
        let snapshot = UiSnapshotEnvelope {
            decision_json: None,
            sequence: self.sequence,
            revision: self.revision,
            view_revision: self.view_revision,
            pending_revision: 0,
            event_cursor: self.facts.cursor(),
            generation: (self.generation)(&self.view),
            json,
        };
        let published = Frame::new(
            snapshot.clone(),
            self.layout,
            &self.session,
            views.borrow().as_deref(),
        )?;
        views.send_replace(Some(published));
        Ok(snapshot)
    }

    fn publish_if_changed(&mut self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let current = self.views.borrow().clone().ok_or(UiFfiError::Closed)?;
        let current_full = current.full_envelope();
        let next_json = self
            .serialize
            .project(&self.view)
            .map_err(UiFfiError::serialization)?;
        if next_json == current_full.json {
            return Ok(current_full);
        }
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| UiFfiError::Internal {
                message: "snapshot revision overflow".into(),
            })?;
        let snapshot = UiSnapshotEnvelope {
            decision_json: None,
            sequence: self.sequence,
            revision: self.revision,
            view_revision: self.view_revision,
            pending_revision: 0,
            event_cursor: self.facts.cursor(),
            generation: (self.generation)(&self.view),
            json: next_json,
        };
        let published = Frame::new(
            snapshot.clone(),
            self.layout,
            &self.session,
            Some(current.as_ref()),
        )?;
        self.views.send_replace(Some(published));
        Ok(snapshot)
    }
}

pub(super) enum Delivery<S: RuntimeFeature> {
    Internal,
    Host {
        generation: fn(&S::Work) -> Option<u64>,
        reserve: fn(&S, &S::Intent) -> usize,
        reply_slots: fn(&S, &S::Reply) -> usize,
        private_slots: fn(&S::Work) -> usize,
    },
}

struct Output {
    views: rows::Sender,
    facts: EventLog<UiFactEvent>,
}
impl Drop for Output {
    fn drop(&mut self) {
        self.views.send_replace(None);
        self.facts.close();
    }
}

impl Output {
    fn publish_event(&self, kind: String, json: String) {
        self.facts.push(UiFactEvent {
            cursor: 0,
            kind,
            json,
        });
    }
    fn publish_work<W: Serialize>(
        &self,
        work: &W,
        task: Option<UiTaskRef>,
    ) -> Result<(), ActorError> {
        let value = serde_json::to_value(work).map_err(|_| ActorError::ExecutorStopped)?;
        let tag = value.get("kind").and_then(|v| v.as_str()).unwrap_or("work");
        let kind = format!("work.{tag}");
        let json = match task {
            Some(task) => serde_json::to_string(&PendingWorkDirective { task, work: value })
                .map_err(|_| ActorError::ExecutorStopped)?,
            None => value.to_string(),
        };
        self.publish_event(kind, json);
        Ok(())
    }
}

pub(super) struct UiSession<S: RuntimeFeature> {
    engine: Arc<Engine<S>>,
    session: Arc<str>,
    owner: u64,
    views: Views,
    facts: EventLog<UiFactEvent>,
    acknowledged: watch::Sender<()>,
    republish: Option<Arc<Mutex<RepublishState<S::View>>>>,
    close: Arc<OnceLock<SharedTask<UiCloseReport>>>,
}

impl<S: RuntimeFeature> Clone for UiSession<S> {
    fn clone(&self) -> Self {
        Self {
            engine: self.engine.clone(),
            session: self.session.clone(),
            owner: self.owner,
            views: self.views.clone(),
            facts: self.facts.clone(),
            acknowledged: self.acknowledged.clone(),
            republish: self.republish.clone(),
            close: self.close.clone(),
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
        Self::start_from_store_with_notify(
            store,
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
        mut on_notify: Notify,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, UiFfiError>
    where
        Ser: Fn(&S::View, Directives<'_, S::Work>) -> Result<String, serde_json::Error>
            + SendOutsideWasm
            + 'static,
        Notify: FnMut(&S::Work) + SendOutsideWasm + 'static,
        Fut: Future<Output = Result<S::Reply, ActorError>> + SendOutsideWasm + 'static,
    {
        let uuid = uuid::Uuid::now_v7();
        let session: Arc<str> = uuid.to_string().into();
        let owner = uuid.as_u128() as u64;
        let seq = store.sequence();
        let mut builder = Engine::from_store(store)?.mailbox(64);
        let view = builder.view();
        let initial = UiSnapshotEnvelope {
            decision_json: None,
            sequence: seq,
            revision: 0,
            view_revision: 0,
            pending_revision: 0,
            event_cursor: 0,
            generation: generation(view),
            json: serialize(
                view,
                Directives {
                    session: &session,
                    pending: &Pending::default(),
                },
            )
            .map_err(UiFfiError::serialization)?,
        };
        let is_host = matches!(delivery, Delivery::Host { .. });
        if let Delivery::Host {
            generation,
            reserve,
            reply_slots,
            private_slots,
        } = delivery
        {
            builder = builder
                .external(
                    owner,
                    generation,
                    NonZeroUsize::new(RECEIPT_CAPACITY).unwrap(),
                )
                .reserve_host(reserve)
                .reserve_followups(reply_slots, private_slots);
        }
        let (tx, views) = watch::channel(Some(Frame::new(initial, layout, &session, None)?));
        let facts = EventLog::new(NonZeroUsize::new(EVENT_CAPACITY).unwrap());
        let output = Output {
            views: tx,
            facts: facts.clone(),
        };
        let key = session.clone();
        let mut revision = 0u64;
        let engine = builder
            .observe(move |frame| {
                let batch = frame.batch;
                for fact in &batch.step.facts {
                    let value =
                        serde_json::to_value(fact).map_err(|_| ActorError::ExecutorStopped)?;
                    let kind = value
                        .get("kind")
                        .and_then(|v| v.as_str())
                        .unwrap_or("fact")
                        .to_owned();
                    output.publish_event(kind, value.to_string());
                }
                for effect in &batch.step.effects {
                    match effect {
                        Effect::Run { id, work } if is_host => {
                            if let Some(task) = frame.outstanding.tasks.get(id) {
                                output.publish_work(work, Some(UiTaskRef::new(&key, *task)))?;
                            }
                        }
                        Effect::Notify { work } => {
                            on_notify(work);
                            output.publish_work(work, None)?;
                        }
                        Effect::Cancel { id } if is_host => {
                            output.publish_event(
                                "work.cancel_task".into(),
                                serde_json::json!({"session_id":&*key,"task_id":id}).to_string(),
                            );
                        }
                        _ => {}
                    }
                }
                if batch.changed || frame.pending_changed {
                    revision = revision.checked_add(1).ok_or(ActorError::ExecutorStopped)?;
                    let json = serialize(
                        &batch.view,
                        Directives {
                            session: &key,
                            pending: frame.outstanding,
                        },
                    )
                    .map_err(|_| ActorError::ExecutorStopped)?;
                    let snapshot = UiSnapshotEnvelope {
                        decision_json: None,
                        sequence: batch.step.seq,
                        revision,
                        view_revision: batch.revision,
                        pending_revision: frame.outstanding.revision,
                        event_cursor: output.facts.cursor(),
                        generation: generation(&batch.view),
                        json,
                    };
                    let published =
                        Frame::new(snapshot, layout, &key, output.views.borrow().as_deref())
                            .map_err(|_| ActorError::ExecutorStopped)?;
                    output.views.send_replace(Some(published));
                }
                Ok(())
            })
            .start(driver)?;
        Ok(Self {
            engine: Arc::new(engine),
            session,
            owner,
            views,
            facts,
            acknowledged: watch::channel(()).0,
            republish: None,
            close: Arc::default(),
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
        let uuid = uuid::Uuid::now_v7();
        let session: Arc<str> = uuid.to_string().into();
        let owner = uuid.as_u128() as u64;
        let seq = store.sequence();
        let mut builder = Engine::from_store(store)?.mailbox(64);
        let initial_meta = FrameMeta {
            sequence: seq,
            revision: 0,
            view_revision: 0,
            pending_revision: 0,
            event_cursor: 0,
            generation: generation(builder.view()),
        };
        let initial_frame = build_frame(
            initial_meta,
            builder.view(),
            Directives {
                session: &session,
                pending: &Pending::default(),
            },
            &session,
            None,
        )?;
        let is_host = matches!(delivery, Delivery::Host { .. });
        if let Delivery::Host {
            generation,
            reserve,
            reply_slots,
            private_slots,
        } = delivery
        {
            builder = builder
                .external(
                    owner,
                    generation,
                    NonZeroUsize::new(RECEIPT_CAPACITY).unwrap(),
                )
                .reserve_host(reserve)
                .reserve_followups(reply_slots, private_slots);
        }
        let (tx, views) = watch::channel(Some(initial_frame));
        let facts = EventLog::new(NonZeroUsize::new(EVENT_CAPACITY).unwrap());
        let output = Output {
            views: tx,
            facts: facts.clone(),
        };
        let key = session.clone();
        let mut revision = 0u64;
        let engine = builder
            .observe(move |frame| {
                let batch = frame.batch;
                for fact in &batch.step.facts {
                    let value =
                        serde_json::to_value(fact).map_err(|_| ActorError::ExecutorStopped)?;
                    let kind = value
                        .get("kind")
                        .and_then(|v| v.as_str())
                        .unwrap_or("fact")
                        .to_owned();
                    output.publish_event(kind, value.to_string());
                }
                for effect in &batch.step.effects {
                    match effect {
                        Effect::Run { id, work } if is_host => {
                            if let Some(task) = frame.outstanding.tasks.get(id) {
                                output.publish_work(work, Some(UiTaskRef::new(&key, *task)))?;
                            }
                        }
                        Effect::Notify { work } => {
                            output.publish_work(work, None)?;
                        }
                        Effect::Cancel { id } if is_host => {
                            output.publish_event(
                                "work.cancel_task".into(),
                                serde_json::json!({"session_id":&*key,"task_id":id}).to_string(),
                            );
                        }
                        _ => {}
                    }
                }
                if batch.changed || frame.pending_changed {
                    revision = revision.checked_add(1).ok_or(ActorError::ExecutorStopped)?;
                    let meta = FrameMeta {
                        sequence: batch.step.seq,
                        revision,
                        view_revision: batch.revision,
                        pending_revision: frame.outstanding.revision,
                        event_cursor: output.facts.cursor(),
                        generation: generation(&batch.view),
                    };
                    let published = build_frame(
                        meta,
                        &batch.view,
                        Directives {
                            session: &key,
                            pending: frame.outstanding,
                        },
                        &key,
                        output.views.borrow().as_deref(),
                    )
                    .map_err(|_| ActorError::ExecutorStopped)?;
                    output.views.send_replace(Some(published));
                }
                Ok(())
            })
            .start(driver)?;
        Ok(Self {
            engine: Arc::new(engine),
            session,
            owner,
            views,
            facts,
            acknowledged: watch::channel(()).0,
            republish: None,
            close: Arc::default(),
        })
    }

    /// Start a session backed by `Engine` whose host work is privately owned and
    /// redacted by `observer`. `Engine` never retains work in its external `Pending`
    /// book, and `facts()`/`snapshot()` only ever receive observer-redacted payloads.
    pub(super) fn start_private_host<Fut, Ser>(
        store: Store<S>,
        generation: fn(&S::View) -> u64,
        serialize: Ser,
        layout: Layout,
        observer: Arc<dyn PrivateWorkObserver<S::Work>>,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, UiFfiError>
    where
        S::View: Clone,
        Ser: Fn(&S::View) -> Result<String, serde_json::Error> + SendOutsideWasm + 'static,
        Fut: Future<Output = Result<S::Reply, ActorError>> + SendOutsideWasm + 'static,
    {
        let uuid = uuid::Uuid::now_v7();
        let session: Arc<str> = uuid.to_string().into();
        let owner = uuid.as_u128() as u64;
        let seq = store.sequence();
        let builder = Engine::from_store(store)?.mailbox(64);
        let initial_view = builder.view().clone();
        let initial = UiSnapshotEnvelope {
            decision_json: None,
            sequence: seq,
            revision: 0,
            view_revision: 0,
            pending_revision: 0,
            event_cursor: 0,
            generation: generation(&initial_view),
            json: serialize(&initial_view).map_err(UiFfiError::serialization)?,
        };
        let (tx, views) = watch::channel(Some(Frame::new(initial, layout, &session, None)?));
        let facts = EventLog::new(NonZeroUsize::new(EVENT_CAPACITY).unwrap());
        let republish = Arc::new(Mutex::new(RepublishState {
            view: initial_view,
            sequence: seq,
            revision: 0,
            view_revision: 0,
            generation,
            layout,
            serialize: Box::new(serialize),
            views: tx.clone(),
            facts: facts.clone(),
            session: session.clone(),
        }));
        let output = Output {
            views: tx,
            facts: facts.clone(),
        };
        let obs_republish = republish.clone();
        let engine = builder
            .observe(move |frame| {
                let batch = frame.batch;
                for fact in &batch.step.facts {
                    let value =
                        serde_json::to_value(fact).map_err(|_| ActorError::ExecutorStopped)?;
                    let kind = value
                        .get("kind")
                        .and_then(|v| v.as_str())
                        .unwrap_or("fact")
                        .to_owned();
                    output.publish_event(kind, value.to_string());
                }
                let mut tracker_changed = false;
                let mut received_id = None;
                if let Input::Receive { id, .. } = &batch.input
                    && matches!(batch.step.admission, Admission::Applied | Admission::Stale)
                {
                    observer.on_received(*id);
                    received_id = Some(*id);
                    tracker_changed = true;
                }
                for effect in &batch.step.effects {
                    match effect {
                        Effect::Cancel { id } => {
                            if observer.on_effect_cancel(*id) {
                                output.publish_event(
                                    "work.cancel_task".into(),
                                    serde_json::json!({
                                        "task_id": id,
                                        "reason": "cancelled",
                                    })
                                    .to_string(),
                                );
                            }
                            tracker_changed = true;
                        }
                        Effect::Run { id, work } => {
                            observer.on_effect_run(*id, work);
                            if let Some(ev) = observer.format_work_fact(*id, work) {
                                output.publish_event(ev.kind, ev.json);
                            }
                            tracker_changed = true;
                        }
                        Effect::Notify { work } => {
                            if let Some(ev) = observer.format_work_fact(0, work) {
                                output.publish_event(ev.kind, ev.json);
                            }
                        }
                    }
                }
                {
                    let mut state = obs_republish.lock().unwrap_or_else(|err| err.into_inner());
                    state.view = batch.view.clone();
                    state.sequence = batch.step.seq;
                    state.view_revision = batch.revision;
                    if batch.changed || tracker_changed {
                        state
                            .publish_now(&output.views)
                            .map_err(|_| ActorError::ExecutorStopped)?;
                    }
                }
                observer.after_published(received_id);
                Ok(())
            })
            .start(driver)?;
        Ok(Self {
            engine: Arc::new(engine),
            session,
            owner,
            views,
            facts,
            acknowledged: watch::channel(()).0,
            republish: Some(republish),
            close: Arc::default(),
        })
    }

    pub(super) async fn republish_snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let Some(republish) = self.republish.clone() else {
            return self.snapshot();
        };
        self.engine
            .request(Command::Inspect, move |_, _| {
                republish
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .publish_if_changed()
            })
            .await?
    }

    pub(super) fn set_metrics_enabled(&self, enabled: bool) {
        self.engine.enable_metrics(enabled);
    }

    pub(super) fn drain_diagnostics(&self) -> super::UiDiagnostics
    where
        S::Metric: Into<super::UiMetric>,
    {
        let mut snapshot = super::UiDiagnostics::default();
        snapshot.append(self.engine.drain_diagnostics());
        snapshot
    }

    pub(super) fn fact_sender(&self) -> EventLog<UiFactEvent> {
        self.facts.clone()
    }
    pub(super) fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.views
            .borrow()
            .as_ref()
            .map(|frame| frame.full_envelope())
            .ok_or(UiFfiError::Closed)
    }
    pub(super) fn current_view(&self) -> Result<S::View, UiFfiError> {
        self.engine
            .snapshot()
            .map(|snapshot| snapshot.view)
            .ok_or(UiFfiError::Closed)
    }
    pub(super) fn subscribe_views(&self) -> Views {
        self.views.clone()
    }
    pub(super) fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        let mut rx = self.views.clone();
        rx.mark_changed();
        Box::pin(stream::unfold(rx, |mut rx| async move {
            rx.changed().await.ok()?;
            let value = rx.borrow_and_update().clone()?;
            Some((Ok(value.full_envelope()), rx))
        }))
    }
    pub(super) fn row_updates(&self) -> BoxStream<'static, Result<UiRowFrame, UiFfiError>> {
        let owner = Arc::downgrade(&self.engine);
        let mut prior: Option<u64> = None;
        Box::pin(
            rows::updates(self.views.clone(), self.session.clone()).inspect(move |item| {
                if let Ok(frame) = item {
                    let next = frame.snapshot.revision;
                    if prior.is_some_and(|revision| next.saturating_sub(revision) > 1)
                        && let Some(engine) = owner.upgrade()
                    {
                        engine.delivery_gap(frame.base.is_none());
                    }
                    prior = Some(next);
                }
            }),
        )
    }
    pub(super) fn facts_after(
        &self,
        cursor: u64,
    ) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        let owner = Arc::downgrade(&self.engine);
        Box::pin(event_stream(&self.facts, cursor).inspect(move |item| {
            if matches!(item, Ok(event) if event.kind == "delivery_gap")
                && let Some(engine) = owner.upgrade()
            {
                engine.delivery_gap(false);
            }
        }))
    }
    pub(super) fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.facts_after(self.facts.cursor())
    }

    async fn request(
        &self,
        cmd: Command<S::Intent, S::Reply>,
    ) -> Result<(UiWorkState, Option<UiWorkDisposition>), UiFfiError> {
        let rx = self.views.clone();
        let session = self.session.clone();
        let host = match &cmd {
            Command::Complete(task, _) => Some(*task),
            _ => None,
        };
        let result = self
            .engine
            .request(cmd, move |decision, accepted| {
                let mut snapshot = rx
                    .borrow()
                    .as_ref()
                    .ok_or(UiFfiError::Closed)?
                    .full_envelope();
                let mut disposition = None;
                if let Some(result) = decision {
                    if host.is_none() && result.admission != Admission::Applied {
                        return Err(match result.admission {
                            Admission::Busy => UiFfiError::Unavailable {
                                message: "acknowledge outstanding work before dispatch".into(),
                            },
                            other => {
                                UiFfiError::invalid_input(format!("rejected intent: {other:?}"))
                            }
                        });
                    }
                    snapshot.respond(&result)?;
                    disposition = result.disposition.map(Into::into);
                }
                let unacknowledged = accepted
                    .into_iter()
                    .map(|task| UiTaskRef::new(&session, task))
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
            && self.close.get().is_some()
            && host.is_some_and(|task| {
                self.engine.disposition(task) == rust_state::Disposition::Retired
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
    pub(super) async fn receive(
        &self,
        task: UiTaskRef,
        reply: S::Reply,
    ) -> Result<UiWorkResult, UiFfiError> {
        let id = task.resolve(&self.session, self.owner)?;
        let (state, disposition) = self.request(Command::Complete(id, reply)).await?;
        let disposition = disposition.ok_or_else(|| UiFfiError::Internal {
            message: "missing host disposition".into(),
        })?;
        Ok(UiWorkResult { disposition, state })
    }
    pub(super) async fn reconcile(&self) -> Result<UiWorkState, UiFfiError> {
        Ok(self.request(Command::Inspect).await?.0)
    }
    pub(super) fn disposition(&self, task: UiTaskRef) -> Result<UiWorkDisposition, UiFfiError> {
        Ok(self
            .engine
            .disposition(task.resolve(&self.session, self.owner)?)
            .into())
    }
    pub(super) fn acknowledge(&self, task: UiTaskRef) -> Result<bool, UiFfiError> {
        let removed = self
            .engine
            .acknowledge(task.resolve(&self.session, self.owner)?);
        if removed {
            self.acknowledged.send_replace(());
        }
        Ok(removed)
    }
    pub(super) fn pending_work_json(&self) -> Result<String, UiFfiError> {
        let pending = self.engine.pending();
        serde_json::to_string(
            &Directives {
                session: &self.session,
                pending: &pending,
            }
            .items(),
        )
        .map_err(UiFfiError::serialization)
    }
    pub(super) fn pending_work_count(&self, predicate: impl Fn(&S::Work) -> bool) -> usize {
        self.engine
            .pending()
            .work
            .values()
            .filter(|work| predicate(work))
            .count()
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
        if self.close.get().is_none() {
            self.engine.cancel();
        }
    }

    /// The existing close task survives the loss of every individual waiter.
    pub(super) async fn close_once(
        &self,
        work: impl Future<Output = UiCloseReport> + SendOutsideWasm + 'static,
    ) -> UiCloseReport {
        let close = self.close.get_or_init(|| {
            self.engine.begin_close();
            rust_runtime::spawn(work).shared()
        });
        let outcome = close.wait().await;
        let mut report = outcome.business.unwrap_or_else(|error| UiCloseReport {
            clean: false,
            errors: vec![error.to_string()],
        });
        if let Err(error) = outcome.cleanup {
            report.clean = false;
            report.errors.push(format!("close cleanup: {error:?}"));
        }
        report
    }
    pub(super) async fn shutdown(&self) -> UiCloseReport {
        let mut rx = self.acknowledged.subscribe();
        let _ = weft_core::timeout(super::MEDIA_STAGE_CLOSE_TIMEOUT, async {
            loop {
                rx.borrow_and_update();
                if self.engine.unacknowledged().is_empty() || rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;
        let report = self.engine.begin_close().wait().await;
        let mut errors = Vec::new();
        if let Some(fault) = report.first_failure {
            errors.push(format!("executor input failed: {:?}", fault.failure));
        }
        if let Err(e) = report.outcome {
            errors.push(e.to_string());
        }
        for (n, kind) in [
            (report.outstanding, "outstanding work"),
            (report.draining, "draining work"),
            (report.unacknowledged, "unacknowledged receipts"),
        ] {
            if n != 0 {
                errors.push(format!("{n} {kind}"));
            }
        }
        UiCloseReport {
            clean: errors.is_empty(),
            errors,
        }
    }
}

pub(super) fn event_stream(
    log: &EventLog<UiFactEvent>,
    cursor: u64,
) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
    Box::pin(log.after(cursor).map(|event| {
        Ok(match event {
            Event::Item { cursor, mut value } => {
                value.cursor = cursor;
                value
            }
            Event::Gap { after, through } => UiFactEvent {
                cursor: through,
                kind: "delivery_gap".into(),
                json: serde_json::json!({"after":after,"through":through}).to_string(),
            },
        })
    }))
}
