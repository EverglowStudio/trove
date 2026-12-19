//! Generic `rust_state::Store` + `rust_runtime::actor` runner for `trove-ui` sessions.
//!
//! Preserves all `rust_state::Engine` guarantees (serialized reductions, `TaskId` admission,
//! managed task cancellation on `Effect::Cancel` and shutdown, coalescing snapshot stream)
//! while also capturing and streaming every `Feature::Fact` (and optional ordered host `Work`)
//! as typed `UiFactEvent` items across UniFFI on both native and `wasm32-unknown-unknown`.

use super::{UiCloseReport, UiFactEvent, UiFfiError, UiSnapshotEnvelope};
use futures::stream;
use rust_runtime::{
    BoxFuture, BoxStream, CancellationToken, SendOutsideWasm, SyncOutsideWasm,
    actor::{self, Actor, ActorContext, ActorError, ActorOwner, ActorRef, Handler, Message},
};
use rust_state::{Admission, Effect, Input, RuntimeFeature, Store, TaskId};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex},
};
use tokio::sync::{broadcast, watch};
use web_time::Instant;

const FACT_BROADCAST_CAPACITY: usize = 256;
const ACTOR_MAILBOX_CAPACITY: usize = 64;

/// Type-erased async close hook held weakly by `TroveUiApp` to drain all active child sessions.
pub(crate) trait ClosableSession: SendOutsideWasm + SyncOutsideWasm {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport>;
}

/// Task-correlated host-owned work directive retained in the session's live state
/// until settled via `complete_work_json` or cancelled via `Effect::Cancel`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct PendingWorkDirective<W> {
    pub task_id: u64,
    pub work: W,
}

/// Strategy for how `Effect::Run` work items are exposed on the `facts()` stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WorkFactMode {
    /// Do not mirror internal Rust driver work onto `facts()`; emit only `Feature::Fact`.
    FactsOnly,
    /// Mirror every `Effect::Run` work item in exact emission order as `kind = "work.<tag>"`
    /// with raw serialized `S::Work` JSON (preserving `#[serde(deny_unknown_fields)]` fidelity).
    EmitOrderedWork,
    /// Mirror every `Effect::Run` work item wrapped as `{"task_id": id, "work": <S::Work>}`
    /// and every `Effect::Cancel` as `{"task_id": id}` for host-completed tasks (thumbnails).
    EmitWorkWithTaskId,
}

trait SessionDriver<S: RuntimeFeature>: SendOutsideWasm {
    fn run(
        &mut self,
        task_id: TaskId,
        work: S::Work,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Option<S::Reply>>;
}

impl<S, F, Fut> SessionDriver<S> for F
where
    S: RuntimeFeature,
    F: FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm,
    Fut: Future<Output = Option<S::Reply>> + SendOutsideWasm + 'static,
{
    fn run(
        &mut self,
        task_id: TaskId,
        work: S::Work,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Option<S::Reply>> {
        Box::pin(self(task_id, work, cancel))
    }
}

trait ViewSerializer<V, W>: SendOutsideWasm {
    fn serialize(
        &self,
        view: &V,
        pending: &BTreeMap<TaskId, W>,
    ) -> Result<String, serde_json::Error>;
}

impl<V, W, F> ViewSerializer<V, W> for F
where
    F: Fn(&V, &BTreeMap<TaskId, W>) -> Result<String, serde_json::Error> + SendOutsideWasm,
{
    fn serialize(
        &self,
        view: &V,
        pending: &BTreeMap<TaskId, W>,
    ) -> Result<String, serde_json::Error> {
        self(view, pending)
    }
}

struct SessionWriter<S: RuntimeFeature> {
    store: Store<S>,
    driver: Box<dyn SessionDriver<S>>,
    jobs: BTreeMap<TaskId, CancellationToken>,
    started: Instant,
    generation_fn: fn(&S::View) -> u64,
    serialize_view_fn: Box<dyn ViewSerializer<S::View, S::Work>>,
    host_work_fn: fn(&S::Work) -> bool,
    pending_work: Arc<Mutex<BTreeMap<TaskId, S::Work>>>,
    work_fact_mode: WorkFactMode,
    revision: u64,
    last_view: S::View,
    last_json: String,
    latest_view: Arc<Mutex<Option<S::View>>>,
    views: watch::Sender<Option<UiSnapshotEnvelope>>,
    facts: broadcast::Sender<UiFactEvent>,
    closed_notify: CancellationToken,
}

impl<S: RuntimeFeature> Drop for SessionWriter<S> {
    fn drop(&mut self) {
        for token in std::mem::take(&mut self.jobs).into_values() {
            token.cancel();
        }
        self.pending_work
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clear();
        self.views.send_replace(None);
        self.closed_notify.cancel();
    }
}

impl<S: RuntimeFeature> Actor for SessionWriter<S> {}

struct DispatchMsg<S: RuntimeFeature> {
    address: ActorRef<SessionWriter<S>>,
    input: Input<S::Intent, S::Reply>,
}

impl<S: RuntimeFeature> Message for DispatchMsg<S> {
    type Reply = Result<UiSnapshotEnvelope, UiFfiError>;
}

impl<S> Handler<DispatchMsg<S>> for SessionWriter<S>
where
    S: RuntimeFeature,
    S::Fact: Serialize,
    S::Work: Clone + Serialize,
{
    type Future<'a> = std::future::Ready<Result<UiSnapshotEnvelope, UiFfiError>>;

    fn handle(&mut self, msg: DispatchMsg<S>, ctx: ActorContext) -> Self::Future<'_> {
        let result = self.apply(msg, &ctx);
        std::future::ready(result)
    }
}

impl<S> SessionWriter<S>
where
    S: RuntimeFeature,
    S::Fact: Serialize,
    S::Work: Clone + Serialize,
{
    fn apply(
        &mut self,
        msg: DispatchMsg<S>,
        ctx: &ActorContext,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        let now = self.started.elapsed().as_millis() as u64;
        let received_id = match &msg.input {
            Input::Receive { id, .. } => Some(*id),
            Input::Send(_) => None,
        };
        let tx = self.store.dispatch_at(now, msg.input);
        if let Input::Receive { .. } = tx.input
            && !matches!(tx.step.admission, Admission::Applied | Admission::Stale)
        {
            return Err(UiFfiError::InvalidInput {
                message: format!("rejected reply admission: {:?}", tx.step.admission),
            });
        }
        if let Some(id) = received_id
            && let Some(token) = self.jobs.remove(&id)
        {
            token.cancel();
        }

        // Update durable host-owned pending work directives BEFORE publishing the snapshot
        // so late subscribers and lagged fact consumers can always recover 100% of outstanding work.
        let mut pending_changed = false;
        let envelope = {
            let mut pending = self
                .pending_work
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if let Some(id) = received_id
                && pending.remove(&id).is_some()
            {
                pending_changed = true;
            }
            for effect in &tx.step.effects {
                match effect {
                    Effect::Cancel { id } => {
                        if pending.remove(id).is_some() {
                            pending_changed = true;
                        }
                    }
                    Effect::Run { id, work } => {
                        if (self.host_work_fn)(work) {
                            pending.insert(*id, work.clone());
                            pending_changed = true;
                        }
                    }
                }
            }

            // Publish snapshot before facts/work so observers seeing a fact always read a
            // snapshot at least as recent as the transition that produced it.
            let next_json = self
                .serialize_view_fn
                .serialize(&tx.view, &pending)
                .map_err(UiFfiError::serialization)?;
            if self.last_view != tx.view || pending_changed || self.last_json != next_json {
                self.revision = self.revision.saturating_add(1);
                self.last_view = tx.view.clone();
                self.last_json = next_json.clone();
                let envelope = UiSnapshotEnvelope {
                    revision: self.revision,
                    generation: (self.generation_fn)(&tx.view),
                    json: next_json,
                };
                *self
                    .latest_view
                    .lock()
                    .unwrap_or_else(|err| err.into_inner()) = Some(tx.view);
                self.views.send_replace(Some(envelope.clone()));
                envelope
            } else {
                self.views
                    .borrow()
                    .clone()
                    .ok_or(UiFfiError::Closed)?
            }
        };

        // Emit business facts in exact reduction order.
        for fact in &tx.step.facts {
            if let Some(event) = serialize_fact_event(fact) {
                let _ = self.facts.send(event);
            }
        }

        // Execute and optionally broadcast effects in exact emission order.
        for effect in tx.step.effects {
            match effect {
                Effect::Cancel { id } => {
                    if let Some(token) = self.jobs.remove(&id) {
                        token.cancel();
                    }
                    if self.work_fact_mode == WorkFactMode::EmitWorkWithTaskId {
                        let _ = self.facts.send(UiFactEvent {
                            kind: "work.cancel_task".into(),
                            json: serde_json::json!({ "task_id": id }).to_string(),
                        });
                    }
                }
                Effect::Run { id, work } => {
                    match self.work_fact_mode {
                        WorkFactMode::FactsOnly => {}
                        WorkFactMode::EmitOrderedWork => {
                            if let Some(event) = serialize_work_event(&work, None) {
                                let _ = self.facts.send(event);
                            }
                        }
                        WorkFactMode::EmitWorkWithTaskId => {
                            if let Some(event) = serialize_work_event(&work, Some(id)) {
                                let _ = self.facts.send(event);
                            }
                        }
                    }
                    let token = CancellationToken::new();
                    let cancel_for_map = token.clone();
                    let cancel_for_driver = token.clone();
                    let address = msg.address.clone();
                    let future = self.driver.run(id, work, cancel_for_driver);
                    match ctx.spawn(move |managed| async move {
                        let reply = tokio::select! {
                            biased;
                            _ = managed.cancelled() => return Ok(()),
                            _ = token.cancelled() => return Ok(()),
                            reply = future => reply,
                        };
                        let Some(reply) = reply else {
                            return Ok(());
                        };
                        let _ = managed
                            .send(
                                &address,
                                DispatchMsg {
                                    address: address.clone(),
                                    input: Input::Receive { id, reply },
                                },
                            )
                            .await;
                        Ok(())
                    }) {
                        Ok(()) => {
                            self.jobs.insert(id, cancel_for_map);
                        }
                        Err(ActorError::Closed) => break,
                        Err(error) => {
                            ctx.fail(error);
                            return Err(UiFfiError::from(error));
                        }
                    }
                }
            }
        }

        Ok(envelope)
    }
}

pub(crate) struct FactSession<S: RuntimeFeature> {
    owner: ActorOwner,
    address: ActorRef<SessionWriter<S>>,
    views: watch::Receiver<Option<UiSnapshotEnvelope>>,
    latest_view: Arc<Mutex<Option<S::View>>>,
    pending_work: Arc<Mutex<BTreeMap<TaskId, S::Work>>>,
    facts: broadcast::Sender<UiFactEvent>,
    closed_notify: CancellationToken,
    close_state: tokio::sync::Mutex<Option<UiCloseReport>>,
}

impl<S> FactSession<S>
where
    S: RuntimeFeature,
    S::Fact: Serialize,
    S::Work: Clone + Serialize,
{
    pub(crate) fn start<Fut>(
        initial: S,
        generation_fn: fn(&S::View) -> u64,
        work_fact_mode: WorkFactMode,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, UiFfiError>
    where
        S::View: Serialize,
        Fut: Future<Output = Option<S::Reply>> + SendOutsideWasm + 'static,
    {
        Self::start_with_pending_work(
            initial,
            generation_fn,
            |view, _| serde_json::to_string(view),
            |_| false,
            work_fact_mode,
            driver,
        )
    }

    pub(crate) fn start_with_pending_work<Fut, Ser>(
        initial: S,
        generation_fn: fn(&S::View) -> u64,
        serialize_view_fn: Ser,
        host_work_fn: fn(&S::Work) -> bool,
        work_fact_mode: WorkFactMode,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, UiFfiError>
    where
        Ser: Fn(&S::View, &BTreeMap<TaskId, S::Work>) -> Result<String, serde_json::Error>
            + SendOutsideWasm
            + 'static,
        Fut: Future<Output = Option<S::Reply>> + SendOutsideWasm + 'static,
    {
        Self::start_from_store(
            Store::new(initial),
            generation_fn,
            serialize_view_fn,
            host_work_fn,
            work_fact_mode,
            driver,
        )
    }

    pub(crate) fn start_from_store<Fut, Ser>(
        store: Store<S>,
        generation_fn: fn(&S::View) -> u64,
        serialize_view_fn: Ser,
        host_work_fn: fn(&S::Work) -> bool,
        work_fact_mode: WorkFactMode,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, UiFfiError>
    where
        Ser: Fn(&S::View, &BTreeMap<TaskId, S::Work>) -> Result<String, serde_json::Error>
            + SendOutsideWasm
            + 'static,
        Fut: Future<Output = Option<S::Reply>> + SendOutsideWasm + 'static,
    {
        let initial_view = store.state().view();
        let initial_pending = BTreeMap::new();
        let initial_json =
            serialize_view_fn(&initial_view, &initial_pending).map_err(UiFfiError::serialization)?;
        let initial_envelope = UiSnapshotEnvelope {
            revision: 0,
            generation: generation_fn(&initial_view),
            json: initial_json.clone(),
        };
        let (views_tx, views_rx) = watch::channel(Some(initial_envelope));
        let (facts_tx, _) = broadcast::channel(FACT_BROADCAST_CAPACITY);
        let closed_notify = CancellationToken::new();
        let latest_view = Arc::new(Mutex::new(Some(initial_view.clone())));
        let pending_work = Arc::new(Mutex::new(initial_pending));

        let writer = SessionWriter {
            store,
            driver: Box::new(driver),
            jobs: BTreeMap::new(),
            started: Instant::now(),
            generation_fn,
            serialize_view_fn: Box::new(serialize_view_fn),
            host_work_fn,
            pending_work: pending_work.clone(),
            work_fact_mode,
            revision: 0,
            last_view: initial_view,
            last_json: initial_json,
            latest_view: latest_view.clone(),
            views: views_tx,
            facts: facts_tx.clone(),
            closed_notify: closed_notify.clone(),
        };

        let (owner, address) = actor::start(writer, ACTOR_MAILBOX_CAPACITY)?;
        Ok(Self {
            owner,
            address,
            views: views_rx,
            latest_view,
            pending_work,
            facts: facts_tx,
            closed_notify,
            close_state: tokio::sync::Mutex::new(None),
        })
    }

    pub(crate) fn pending_work_json(&self) -> Result<String, UiFfiError> {
        if self.views.borrow().is_none() {
            return Err(UiFfiError::Closed);
        }
        let guard = self
            .pending_work
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let directives: Vec<PendingWorkDirective<&S::Work>> = guard
            .iter()
            .map(|(task_id, work)| PendingWorkDirective {
                task_id: *task_id,
                work,
            })
            .collect();
        serde_json::to_string(&directives).map_err(UiFfiError::serialization)
    }

    pub(crate) fn fact_sender(&self) -> broadcast::Sender<UiFactEvent> {
        self.facts.clone()
    }

    pub(crate) fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.views.borrow().clone().ok_or(UiFfiError::Closed)
    }

    pub(crate) fn current_view(&self) -> Result<S::View, UiFfiError> {
        if self.views.borrow().is_none() {
            return Err(UiFfiError::Closed);
        }
        self.latest_view
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
            .ok_or(UiFfiError::Closed)
    }

    pub(crate) fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        let mut rx = self.views.clone();
        rx.mark_changed();
        let owner = self.owner.clone();
        Box::pin(stream::unfold(Some((rx, owner)), |cursor| async move {
            let (mut rx, owner) = cursor?;
            if rx.changed().await.is_ok() {
                let next = rx.borrow_and_update().clone();
                if let Some(value) = next {
                    return Some((Ok(value), Some((rx, owner))));
                }
            }
            match owner.wait().await {
                Ok(()) => None,
                Err(error) => Some((Err(UiFfiError::from(error)), None)),
            }
        }))
    }

    pub(crate) fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        let rx = self.facts.subscribe();
        let closed = self.closed_notify.clone();
        Box::pin(stream::unfold(
            (rx, closed, false),
            |(mut rx, closed, done)| async move {
                if done {
                    return None;
                }
                loop {
                    match rx.try_recv() {
                        Ok(event) => return Some((Ok(event), (rx, closed, false))),
                        Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
                        Err(broadcast::error::TryRecvError::Closed) => return None,
                        Err(broadcast::error::TryRecvError::Empty) => {
                            if closed.is_cancelled() {
                                return None;
                            }
                        }
                    }
                    tokio::select! {
                        biased;
                        res = rx.recv() => match res {
                            Ok(event) => return Some((Ok(event), (rx, closed, false))),
                            Err(broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(broadcast::error::RecvError::Closed) => return None,
                        },
                        _ = closed.cancelled() => {
                            // Loop once more to drain any facts emitted during close before ending.
                            continue;
                        }
                    }
                }
            },
        ))
    }

    pub(crate) async fn dispatch(&self, intent: S::Intent) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.address
            .ask(DispatchMsg {
                address: self.address.clone(),
                input: Input::Send(intent),
            })
            .await
            .map_err(UiFfiError::from)?
    }

    pub(crate) async fn receive(
        &self,
        task_id: TaskId,
        reply: S::Reply,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        self.address
            .ask(DispatchMsg {
                address: self.address.clone(),
                input: Input::Receive { id: task_id, reply },
            })
            .await
            .map_err(UiFfiError::from)?
    }

    pub(crate) fn pending_work_count(&self, predicate: impl Fn(&S::Work) -> bool) -> usize {
        if self.views.borrow().is_none() {
            return 0;
        }
        self.pending_work
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .values()
            .filter(|work| predicate(work))
            .count()
    }

    pub(crate) async fn wait_until_no_pending_work(
        &self,
        mut rx: watch::Receiver<Option<UiSnapshotEnvelope>>,
        predicate: impl Fn(&S::Work) -> bool,
    ) {
        loop {
            let closed = rx.borrow_and_update().is_none();
            if self.pending_work_count(&predicate) == 0 || closed {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    pub(crate) fn subscribe_views(&self) -> watch::Receiver<Option<UiSnapshotEnvelope>> {
        self.views.clone()
    }

    pub(crate) async fn wait_view_until(
        &self,
        mut rx: watch::Receiver<Option<UiSnapshotEnvelope>>,
        predicate: impl Fn(&S::View) -> bool,
    ) {
        loop {
            if let Ok(view) = self.current_view()
                && predicate(&view)
            {
                return;
            }
            if rx.borrow().is_none() {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    pub(crate) fn cancel(&self) {
        self.owner.cancel();
    }

    pub(crate) async fn close_once(
        &self,
        work: impl Future<Output = UiCloseReport>,
    ) -> UiCloseReport {
        let mut guard = self.close_state.lock().await;
        if let Some(report) = guard.as_ref() {
            return report.clone();
        }
        let report = work.await;
        *guard = Some(report.clone());
        report
    }

    pub(crate) async fn shutdown(&self) -> UiCloseReport {
        match self.owner.close().await {
            Ok(()) => UiCloseReport {
                clean: true,
                errors: Vec::new(),
            },
            Err(error) => UiCloseReport {
                clean: false,
                errors: vec![error.to_string()],
            },
        }
    }
}

impl<S: RuntimeFeature> Drop for FactSession<S> {
    fn drop(&mut self) {
        self.owner.cancel();
    }
}

fn serialize_fact_event<F: Serialize>(fact: &F) -> Option<UiFactEvent> {
    let value = serde_json::to_value(fact).ok()?;
    let kind = value
        .get("kind")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("fact")
        .to_owned();
    let json = serde_json::to_string(&value).ok()?;
    Some(UiFactEvent { kind, json })
}

fn serialize_work_event<W: Serialize>(work: &W, task_id: Option<TaskId>) -> Option<UiFactEvent> {
    let value = serde_json::to_value(work).ok()?;
    let tag = value
        .get("kind")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("work");
    let kind = format!("work.{tag}");
    let json = match task_id {
        Some(id) => serde_json::json!({ "task_id": id, "work": value }).to_string(),
        None => serde_json::to_string(&value).ok()?,
    };
    Some(UiFactEvent { kind, json })
}
