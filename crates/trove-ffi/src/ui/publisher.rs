//! Single-writer ordered session publisher (`PublishedSession<S>`) unifying Store commits
//! (`EngineBuilder::observe` / `observe_redacted`) and external out-of-commit pending updates
//! (`Engine::observe_pending()`, receipt acknowledgements, cancellation acknowledgements) under
//! one serialized publication lock without ever re-entering `Engine` or holding locks across
//! `.await`.

use super::{
    UiCloseReport, UiDispatchDecision, UiFactEvent, UiFfiError, UiRowFrame, UiSnapshotEnvelope,
    UiTaskRef, UiWorkDisposition,
    receipts::{Directives, PendingWorkDirective},
    rows::{self, Frame, FrameMeta, Layout, Views},
    session::{Delivery, PendingWorkSnapshotWire, format_pending_update_event},
};
use futures::{Stream, StreamExt, stream};
use rust_runtime::{BoxStream, CancellationToken, SendOutsideWasm, SharedTask, SyncOutsideWasm};
use rust_state::{
    ActorError, ClaimAuthority, ClaimError, ClaimToken, ClaimedTask, CloseHandle, Command,
    Decision, Disposition, Effect, Engine, Event, EventLog, HostWorkStatus, MonotonicClock,
    Pending, PendingMeta, PendingSnapshot, RedactedPublication, RuntimeFeature, Store, TaskId,
    TaskRef, WorkClassification,
};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    future::Future,
    num::NonZeroUsize,
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};
use tokio::sync::watch;

const EVENT_CAPACITY: usize = 256;
const RECEIPT_CAPACITY: usize = 512;

/// Independent monotonic counters maintained under the single serialized publication lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublishedCounters {
    /// Store commit sequence.
    pub sequence: u64,
    /// Product publication revision; increments on Store commits AND out-of-commit pending updates.
    pub revision: u64,
    /// Store view revision.
    pub view_revision: u64,
    /// Pending host-work revision (advances independently on commit pending changes, claims,
    /// cancel acknowledgements, receipt acknowledgements, and close transitions).
    pub pending_revision: u64,
    /// Non-coalescible fact cursor aligned with facts already published at this cut.
    pub event_cursor: u64,
}

/// Ordered stream of authoritative [`UiSnapshotEnvelope`] frames bound to one `instance_id`.
///
/// Guarantees strictly monotonic `revision`, `decision_json == None`, and immediate termination
/// upon session revocation or close (zero post-revocation delivery).
pub struct PublishedStream {
    instance_id: Arc<str>,
    revoked: Arc<AtomicBool>,
    inner: BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>>,
}

impl PublishedStream {
    fn from_rx(
        rx: Views,
        instance_id: Arc<str>,
        revoked: Arc<AtomicBool>,
        initial_revision: u64,
    ) -> Self {
        let stream_revoked = Arc::clone(&revoked);
        let inner = Box::pin(stream::unfold(
            (rx, stream_revoked, initial_revision),
            |(mut rx, revoked, last_rev)| async move {
                loop {
                    if revoked.load(Ordering::Acquire) {
                        return None;
                    }
                    rx.changed().await.ok()?;
                    if revoked.load(Ordering::Acquire) {
                        return None;
                    }
                    let frame = rx.borrow_and_update().clone()?;
                    if revoked.load(Ordering::Acquire) {
                        return None;
                    }
                    let rev = frame.meta().revision;
                    if rev <= last_rev {
                        continue;
                    }
                    return Some((Ok(frame.full_envelope()), (rx, revoked, rev)));
                }
            },
        ));
        Self {
            instance_id,
            revoked,
            inner,
        }
    }

    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    pub fn is_revoked(&self) -> bool {
        self.revoked.load(Ordering::Acquire)
    }

    pub fn into_box_stream(self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        Box::pin(self)
    }
}

impl Stream for PublishedStream {
    type Item = Result<UiSnapshotEnvelope, UiFfiError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.revoked.load(Ordering::Acquire) {
            return Poll::Ready(None);
        }
        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(env))) => {
                if self.revoked.load(Ordering::Acquire) {
                    Poll::Ready(None)
                } else {
                    Poll::Ready(Some(Ok(env)))
                }
            }
            other => other,
        }
    }
}

/// Ordered stream of incremental [`UiRowFrame`] updates bound to one `instance_id`.
pub struct PublishedRowStream {
    instance_id: Arc<str>,
    revoked: Arc<AtomicBool>,
    inner: BoxStream<'static, Result<UiRowFrame, UiFfiError>>,
}

impl PublishedRowStream {
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    pub fn is_revoked(&self) -> bool {
        self.revoked.load(Ordering::Acquire)
    }

    pub fn into_box_stream(self) -> BoxStream<'static, Result<UiRowFrame, UiFfiError>> {
        Box::pin(self)
    }
}

impl Stream for PublishedRowStream {
    type Item = Result<UiRowFrame, UiFfiError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.revoked.load(Ordering::Acquire) {
            return Poll::Ready(None);
        }
        match self.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if self.revoked.load(Ordering::Acquire) {
                    Poll::Ready(None)
                } else {
                    Poll::Ready(Some(Ok(frame)))
                }
            }
            other => other,
        }
    }
}

/// Atomic observation cut returned by [`PublishedSession::observe_initial_and_stream`].
///
/// Both `initial` and `stream` originate from the exact same serialized publication lock cut:
/// subscribers never miss intermediate frames and never observe torn reads between snapshot
/// payload, `pending_revision`, and `event_cursor`.
pub struct PublishedObservation {
    pub initial: UiSnapshotEnvelope,
    pub stream: PublishedStream,
}

/// Atomic full observation cut pairing an initial [`UiSnapshotEnvelope`], its strictly
/// subsequent ordered [`PublishedStream`], and a non-coalescible fact stream beginning
/// strictly after `initial.event_cursor`.
pub struct PublishedFullObservation {
    pub initial: UiSnapshotEnvelope,
    pub stream: PublishedStream,
    pub facts: BoxStream<'static, Result<UiFactEvent, UiFfiError>>,
}

/// Atomic row-frame observation cut pairing an initial full reset [`UiRowFrame`] (`base: None`)
/// with its strictly subsequent incremental [`PublishedRowStream`].
pub struct PublishedRowObservation {
    pub initial: UiRowFrame,
    pub stream: PublishedRowStream,
}

/// Any published session whose stream delivery can be halted synchronously before drain/cancel.
pub trait RevocablePublisher: SendOutsideWasm + SyncOutsideWasm {
    fn instance_id(&self) -> &str;
    fn session_id(&self) -> &str;
    fn revoke(&self);
    fn is_revoked(&self) -> bool;
}

/// Logical `pane_id` -> live published instance registry.
///
/// Reusing an existing `pane_id` enforces that the replacement allocates a fresh UUIDv7
/// `instance_id` and synchronously revokes the previous instance FIRST so old subscribers
/// terminate immediately before the new stream takes over.
pub struct PaneInstanceRegistry<P: RevocablePublisher> {
    slots: Mutex<BTreeMap<String, P>>,
}

impl<P: RevocablePublisher> Default for PaneInstanceRegistry<P> {
    fn default() -> Self {
        Self::new()
    }
}

impl<P: RevocablePublisher> PaneInstanceRegistry<P> {
    pub fn new() -> Self {
        Self {
            slots: Mutex::new(BTreeMap::new()),
        }
    }

    /// Install `publisher` for `pane_id`. If an active publisher already exists for `pane_id`,
    /// verifies `publisher.instance_id() != existing.instance_id()`, revokes the previous
    /// instance FIRST (halting stream delivery), and returns it so the caller can drain/cancel.
    pub fn install(
        &self,
        pane_id: impl Into<String>,
        publisher: P,
    ) -> Result<Option<P>, UiFfiError> {
        let pane_id = pane_id.into();
        if pane_id.trim().is_empty() {
            return Err(UiFfiError::invalid_input("pane_id must be non-empty"));
        }
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = slots.get(&pane_id) {
            if existing.instance_id() == publisher.instance_id() {
                return Err(UiFfiError::FailedPrecondition {
                    message: format!(
                        "reused pane `{pane_id}` must allocate a fresh UUIDv7 instance_id"
                    ),
                });
            }
            // Stop delivery on the prior instance FIRST before exposing the replacement.
            existing.revoke();
        }
        Ok(slots.insert(pane_id, publisher))
    }

    /// Return the currently active `instance_id` for `pane_id`, if any.
    pub fn active_instance_id(&self, pane_id: &str) -> Option<String> {
        let slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        slots.get(pane_id).map(|p| p.instance_id().to_owned())
    }

    /// Clone the live publisher bound to `pane_id`, if present.
    pub fn get(&self, pane_id: &str) -> Option<P>
    where
        P: Clone,
    {
        let slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        slots.get(pane_id).cloned()
    }

    /// Snapshot all currently registered `(pane_id, publisher)` entries.
    pub fn entries(&self) -> Vec<(String, P)>
    where
        P: Clone,
    {
        let slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        slots.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }

    /// Revoke delivery FIRST and remove the live publisher for `pane_id` so the caller can drain it.
    pub fn revoke_and_remove(&self, pane_id: &str) -> Option<P> {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let removed = slots.remove(pane_id)?;
        removed.revoke();
        Some(removed)
    }

    /// Revoke delivery on every registered pane FIRST and drain all entries for shutdown.
    pub fn revoke_all(&self) -> Vec<(String, P)> {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        let entries: Vec<(String, P)> = std::mem::take(&mut *slots).into_iter().collect();
        for (_, publisher) in &entries {
            publisher.revoke();
        }
        entries
    }
}

/// Public host-work configuration for constructing a non-redacted host-backed [`PublishedSession`].
///
/// Note: Sessions using `ClaimAuthority` / sensitive vault isolation MUST use
/// [`PublishedSession::start_redacted_host`] (`observe_redacted`), as `rust-state` forbids
/// pairing raw `observe` with a `ClaimAuthority`.
pub struct HostWorkConfig<S: RuntimeFeature> {
    pub generation: fn(&S::Work) -> Option<u64>,
    pub classify: Option<fn(&S::Work) -> WorkClassification>,
    pub reserve: fn(&S, &S::Intent) -> usize,
    pub reply_slots: fn(&S, &S::Reply) -> usize,
    pub private_slots: fn(&S::Work) -> usize,
}

trait RawProjector<S: RuntimeFeature>: SendOutsideWasm {
    fn project(
        &self,
        view: &S::View,
        pending: Directives<'_, S::Work>,
    ) -> Result<String, serde_json::Error>;
}

impl<S, F> RawProjector<S> for F
where
    S: RuntimeFeature,
    F: Fn(&S::View, Directives<'_, S::Work>) -> Result<String, serde_json::Error> + SendOutsideWasm,
{
    fn project(
        &self,
        view: &S::View,
        pending: Directives<'_, S::Work>,
    ) -> Result<String, serde_json::Error> {
        self(view, pending)
    }
}

trait TypedFrameProjector<S: RuntimeFeature>: SendOutsideWasm {
    fn build(
        &self,
        meta: FrameMeta,
        view: &S::View,
        pending: Directives<'_, S::Work>,
        instance_id: &str,
        session_id: &str,
        old: Option<&Frame>,
    ) -> Result<Arc<Frame>, UiFfiError>;
}

impl<S, F> TypedFrameProjector<S> for F
where
    S: RuntimeFeature,
    F: Fn(
            FrameMeta,
            &S::View,
            Directives<'_, S::Work>,
            &str,
            &str,
            Option<&Frame>,
        ) -> Result<Arc<Frame>, UiFfiError>
        + SendOutsideWasm,
{
    fn build(
        &self,
        meta: FrameMeta,
        view: &S::View,
        pending: Directives<'_, S::Work>,
        instance_id: &str,
        session_id: &str,
        old: Option<&Frame>,
    ) -> Result<Arc<Frame>, UiFfiError> {
        self(meta, view, pending, instance_id, session_id, old)
    }
}

trait RedactedProjector<V>: SendOutsideWasm {
    fn project(&self, view: &V, pending: &[PendingMeta]) -> Result<String, serde_json::Error>;
}

impl<V, F> RedactedProjector<V> for F
where
    F: Fn(&V, &[PendingMeta]) -> Result<String, serde_json::Error> + SendOutsideWasm,
{
    fn project(&self, view: &V, pending: &[PendingMeta]) -> Result<String, serde_json::Error> {
        self(view, pending)
    }
}

enum Projector<S: RuntimeFeature> {
    Raw {
        layout: Layout,
        serialize: Box<dyn RawProjector<S>>,
    },
    Typed {
        build_frame: Box<dyn TypedFrameProjector<S>>,
    },
    Redacted {
        layout: Layout,
        serialize: Box<dyn RedactedProjector<S::View>>,
    },
}

enum CachedPending<W> {
    None,
    Host(Pending<W>),
    Redacted(Vec<PendingMeta>),
}

enum PendingRef<'a, W> {
    Host(&'a Pending<W>),
    Redacted(&'a [PendingMeta]),
}

struct PublicationState<S: RuntimeFeature> {
    instance_id: Arc<str>,
    session_id: Arc<str>,
    revoked: bool,
    closed: bool,
    sequence: u64,
    revision: u64,
    view_revision: u64,
    engine_pending_revision: u64,
    ack_pending_bumps: u64,
    pending_revision: u64,
    event_cursor: u64,
    /// Retained only for host/redacted sessions so external out-of-commit pending updates
    /// serialize against the exact latest committed view without re-entering `Engine`.
    /// Always `None` for internal-only sessions to preserve zero-clone `ViewSession` costs.
    latest_view: Option<S::View>,
    latest_pending: CachedPending<S::Work>,
    generation: fn(&S::View) -> u64,
    projector: Projector<S>,
    views_tx: rows::Sender,
    facts: EventLog<UiFactEvent>,
}

impl<S: RuntimeFeature> PublicationState<S> {
    fn counters(&self) -> PublishedCounters {
        PublishedCounters {
            sequence: self.sequence,
            revision: self.revision,
            view_revision: self.view_revision,
            pending_revision: self.pending_revision,
            event_cursor: self.event_cursor,
        }
    }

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

    fn build_frame(
        &self,
        meta: FrameMeta,
        view: &S::View,
        pending: PendingRef<'_, S::Work>,
    ) -> Result<Arc<Frame>, UiFfiError> {
        let prior = self.views_tx.borrow();
        let old = prior.as_deref();
        match (&self.projector, pending) {
            (Projector::Raw { layout, serialize }, PendingRef::Host(pending)) => {
                let json = serialize
                    .project(
                        view,
                        Directives {
                            instance_id: &self.instance_id,
                            session: &self.session_id,
                            pending,
                        },
                    )
                    .map_err(UiFfiError::serialization)?;
                let envelope = meta.into_envelope(&self.instance_id, json);
                Frame::new(envelope, *layout, &self.session_id, old)
            }
            (Projector::Typed { build_frame }, PendingRef::Host(pending)) => build_frame.build(
                meta,
                view,
                Directives {
                    instance_id: &self.instance_id,
                    session: &self.session_id,
                    pending,
                },
                &self.instance_id,
                &self.session_id,
                old,
            ),
            (Projector::Redacted { layout, serialize }, PendingRef::Redacted(pending)) => {
                let json = serialize
                    .project(view, pending)
                    .map_err(UiFfiError::serialization)?;
                let envelope = meta.into_envelope(&self.instance_id, json);
                Frame::new(envelope, *layout, &self.session_id, old)
            }
            _ => Err(UiFfiError::Internal {
                message: "publisher projector mode mismatch".into(),
            }),
        }
    }

    fn publish_now(
        &mut self,
        view: &S::View,
        pending: PendingRef<'_, S::Work>,
    ) -> Result<(), UiFfiError> {
        if self.revoked || self.closed {
            return Err(UiFfiError::Closed);
        }
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| UiFfiError::Internal {
                message: "snapshot revision overflow".into(),
            })?;
        self.event_cursor = self.facts.cursor();
        let meta = FrameMeta {
            sequence: self.sequence,
            revision: self.revision,
            view_revision: self.view_revision,
            pending_revision: self.pending_revision,
            event_cursor: self.event_cursor,
            generation: (self.generation)(view),
        };
        let frame = self.build_frame(meta, view, pending)?;
        self.views_tx.send_replace(Some(frame));
        Ok(())
    }

    fn publish_cached_out_of_commit(&mut self) -> Result<(), UiFfiError> {
        if self.revoked || self.closed {
            return Err(UiFfiError::Closed);
        }
        let Some(view) = self.latest_view.as_ref() else {
            return Ok(());
        };
        let next_revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| UiFfiError::Internal {
                message: "snapshot revision overflow".into(),
            })?;
        let event_cursor = self.facts.cursor();
        let meta = FrameMeta {
            sequence: self.sequence,
            revision: next_revision,
            view_revision: self.view_revision,
            pending_revision: self.pending_revision,
            event_cursor,
            generation: (self.generation)(view),
        };
        let frame = match &self.latest_pending {
            CachedPending::Host(pending) => {
                self.build_frame(meta, view, PendingRef::Host(pending))?
            }
            CachedPending::Redacted(pending) => {
                self.build_frame(meta, view, PendingRef::Redacted(pending))?
            }
            CachedPending::None => {
                let empty = Pending::default();
                self.build_frame(meta, view, PendingRef::Host(&empty))?
            }
        };
        self.revision = next_revision;
        self.event_cursor = event_cursor;
        self.views_tx.send_replace(Some(frame));
        Ok(())
    }

    fn republish_if_changed_redacted(
        &mut self,
        fresh_pending: PendingSnapshot,
    ) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if self.revoked || self.closed {
            return Err(UiFfiError::Closed);
        }
        let current = self.views_tx.borrow().clone().ok_or(UiFfiError::Closed)?;
        let current_full = current.full_envelope();
        // NEVER overwrite newer cached pending state with an older captured PendingSnapshot!
        if fresh_pending.revision < self.engine_pending_revision {
            return Ok(current_full);
        }
        let pending_advanced = fresh_pending.revision > self.engine_pending_revision;
        if pending_advanced {
            self.engine_pending_revision = fresh_pending.revision;
            self.pending_revision = self
                .engine_pending_revision
                .saturating_add(self.ack_pending_bumps);
            self.latest_pending = CachedPending::Redacted(fresh_pending.entries);
        } else if matches!(self.latest_pending, CachedPending::None) {
            self.latest_pending = CachedPending::Redacted(fresh_pending.entries);
        }
        let Some(view) = self.latest_view.as_ref() else {
            return Ok(current_full);
        };
        let (Projector::Redacted { layout, serialize }, CachedPending::Redacted(pending_entries)) =
            (&self.projector, &self.latest_pending)
        else {
            return Ok(current_full);
        };
        let next_json = serialize
            .project(view, pending_entries)
            .map_err(UiFfiError::serialization)?;
        if !pending_advanced && next_json == current_full.json {
            return Ok(current_full);
        }
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| UiFfiError::Internal {
                message: "snapshot revision overflow".into(),
            })?;
        self.event_cursor = self.facts.cursor();
        let envelope = UiSnapshotEnvelope {
            instance_id: self.instance_id.to_string(),
            decision_json: None,
            sequence: self.sequence,
            revision: self.revision,
            view_revision: self.view_revision,
            pending_revision: self.pending_revision,
            event_cursor: self.event_cursor,
            generation: (self.generation)(view),
            json: next_json,
        };
        let published = Frame::new(envelope.clone(), *layout, &self.session_id, Some(&current))?;
        self.views_tx.send_replace(Some(published));
        Ok(envelope)
    }
}

struct OutputGuard<S: RuntimeFeature> {
    pub_state: Arc<Mutex<PublicationState<S>>>,
}

impl<S: RuntimeFeature> Drop for OutputGuard<S> {
    fn drop(&mut self) {
        let mut st = self.pub_state.lock().unwrap_or_else(|e| e.into_inner());
        st.closed = true;
        st.views_tx.send_replace(None);
        st.facts.close();
    }
}

struct PendingObserverGuard {
    cancel: CancellationToken,
}

impl Drop for PendingObserverGuard {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Unified single-writer ordered publisher wrapping a `rust-state` [`Engine`].
///
/// Serializes Store commits (`EngineBuilder::observe` / `observe_redacted`) together with
/// external out-of-commit pending updates (`Engine::observe_pending()`, `acknowledge`,
/// `acknowledge_cancelled`, `begin_close`) under one publication lock, delivering monotonic
/// [`UiSnapshotEnvelope`] and [`UiRowFrame`] streams bound to a per-open UUIDv7 `instance_id`.
pub struct PublishedSession<S: RuntimeFeature> {
    engine: Arc<Engine<S>>,
    instance_id: Arc<str>,
    session_id: Arc<str>,
    owner: u64,
    views: Views,
    facts: EventLog<UiFactEvent>,
    pub_state: Arc<Mutex<PublicationState<S>>>,
    revoked: Arc<AtomicBool>,
    acknowledged: watch::Sender<()>,
    is_redacted: bool,
    pending_guard: Arc<PendingObserverGuard>,
    close: Arc<OnceLock<SharedTask<UiCloseReport>>>,
}

impl<S: RuntimeFeature> Clone for PublishedSession<S> {
    fn clone(&self) -> Self {
        Self {
            engine: Arc::clone(&self.engine),
            instance_id: Arc::clone(&self.instance_id),
            session_id: Arc::clone(&self.session_id),
            owner: self.owner,
            views: self.views.clone(),
            facts: self.facts.clone(),
            pub_state: Arc::clone(&self.pub_state),
            revoked: Arc::clone(&self.revoked),
            acknowledged: self.acknowledged.clone(),
            is_redacted: self.is_redacted,
            pending_guard: Arc::clone(&self.pending_guard),
            close: Arc::clone(&self.close),
        }
    }
}

impl<S: RuntimeFeature> RevocablePublisher for PublishedSession<S> {
    fn instance_id(&self) -> &str {
        &self.instance_id
    }

    fn session_id(&self) -> &str {
        &self.session_id
    }

    fn revoke(&self) {
        PublishedSession::revoke(self);
    }

    fn is_revoked(&self) -> bool {
        PublishedSession::is_revoked(self)
    }
}

fn spawn_pending_observer<S>(
    engine: &Arc<Engine<S>>,
    pub_state: Arc<Mutex<PublicationState<S>>>,
    revoked: Arc<AtomicBool>,
    is_redacted: bool,
    cancel: CancellationToken,
) where
    S: RuntimeFeature,
    S::Work: Clone + SyncOutsideWasm,
    S::Reply: Clone + PartialEq + SyncOutsideWasm,
{
    let (_initial_pending, mut pending_stream) = engine.observe_pending();
    let weak_engine = Arc::downgrade(engine);
    let task = rust_runtime::spawn(async move {
        loop {
            let next_event = tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                ev = pending_stream.next() => match ev {
                    Some(ev) => ev,
                    None => break,
                },
            };
            if revoked.load(Ordering::Acquire) {
                break;
            }
            let Some(engine) = weak_engine.upgrade() else {
                break;
            };
            let target_rev = match &next_event {
                Event::Item { value, .. } => Some(value.revision),
                Event::Gap { .. } => {
                    engine.delivery_gap(false);
                    None
                }
            };
            // Fast path: if a Store commit observer already published this pending revision,
            // skip without touching the Engine mailbox.
            if let Some(rev) = target_rev {
                let already_covered = {
                    let st = pub_state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.revoked || st.closed {
                        break;
                    }
                    rev <= st.engine_pending_revision
                };
                if already_covered {
                    continue;
                }
            }

            // First Inspect barrier ensures any in-flight Store commit finishes its `observe` /
            // `observe_redacted` callback before we decide whether this update was out-of-commit.
            let barrier = engine.request(Command::Inspect, |_, _| ()).await;
            if revoked.load(Ordering::Acquire) {
                break;
            }
            if let Some(rev) = target_rev {
                let already_covered = {
                    let st = pub_state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.revoked || st.closed {
                        break;
                    }
                    rev <= st.engine_pending_revision
                };
                if already_covered {
                    continue;
                }
            }

            // Capture one atomic pending snapshot strictly outside `Engine::request` and outside
            // `pub_state` lock so we never re-enter `Engine` from a callback.
            enum FreshPending<W> {
                Host(Pending<W>),
                Redacted(PendingSnapshot),
            }
            let fresh = if is_redacted {
                FreshPending::Redacted(engine.pending_meta())
            } else {
                FreshPending::Host(engine.pending())
            };

            let pub_for_apply = Arc::clone(&pub_state);
            let mut apply = Some(move || {
                let mut st = pub_for_apply.lock().unwrap_or_else(|e| e.into_inner());
                if st.revoked || st.closed {
                    return;
                }
                let observed_rev = match &fresh {
                    FreshPending::Host(p) => p.revision,
                    FreshPending::Redacted(p) => p.revision,
                };
                if observed_rev <= st.engine_pending_revision {
                    return;
                }
                st.engine_pending_revision = observed_rev;
                st.pending_revision = st
                    .engine_pending_revision
                    .saturating_add(st.ack_pending_bumps);
                match fresh {
                    FreshPending::Host(pending) => {
                        st.latest_pending = CachedPending::Host(pending);
                    }
                    FreshPending::Redacted(snap) => {
                        st.latest_pending = CachedPending::Redacted(snap.entries);
                    }
                }
                let _ = st.publish_cached_out_of_commit();
            });

            if barrier.is_ok() {
                // Second Inspect barrier linearizes application behind any commit that raced
                // with the snapshot read above, guaranteeing zero torn view/pending frames.
                let _ = engine
                    .request(Command::Inspect, move |_, _| {
                        if let Some(run) = apply.take() {
                            run();
                        }
                    })
                    .await;
            } else if let Some(run) = apply.take() {
                run();
            }
        }
    });
    // Detached handle; cancelled immediately by `PendingObserverGuard` on revoke or drop.
    drop(task);
}

impl<S: RuntimeFeature> PublishedSession<S> {
    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn owner_id(&self) -> u64 {
        self.owner
    }

    pub fn engine(&self) -> &Arc<Engine<S>> {
        &self.engine
    }

    pub fn is_revoked(&self) -> bool {
        self.revoked.load(Ordering::Acquire)
    }

    pub fn counters(&self) -> PublishedCounters {
        self.pub_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .counters()
    }

    /// Halt all stream and fact delivery synchronously FIRST, before any drain or cancel.
    pub fn revoke(&self) {
        self.revoked.store(true, Ordering::Release);
        self.pending_guard.cancel.cancel();
        let mut st = self.pub_state.lock().unwrap_or_else(|e| e.into_inner());
        st.revoked = true;
        st.views_tx.send_replace(None);
        st.facts.close();
    }

    /// Revoke delivery FIRST, then cancel the underlying `Engine`.
    pub fn revoke_and_cancel(&self) {
        self.revoke();
        self.engine.cancel();
    }

    pub(super) fn subscribe_views(&self) -> Views {
        self.views.clone()
    }

    pub fn snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if self.is_revoked() {
            return Err(UiFfiError::Closed);
        }
        let st = self.pub_state.lock().unwrap_or_else(|e| e.into_inner());
        if st.revoked || st.closed {
            return Err(UiFfiError::Closed);
        }
        let frame = st.views_tx.borrow().clone().ok_or(UiFfiError::Closed)?;
        Ok(frame.full_envelope_at_cursor(st.event_cursor))
    }

    pub fn current_view(&self) -> Result<S::View, UiFfiError> {
        if self.is_revoked() {
            return Err(UiFfiError::Closed);
        }
        self.engine
            .snapshot()
            .map(|snapshot| snapshot.view)
            .ok_or(UiFfiError::Closed)
    }

    /// Atomic `observe_*` handshake returning `(initial_envelope, ordered_stream)` from the
    /// exact same serialized publication cut so subscribers never miss frames or see torn reads.
    pub fn observe_initial_and_stream(&self) -> Result<PublishedObservation, UiFfiError> {
        if self.is_revoked() {
            return Err(UiFfiError::Closed);
        }
        let (initial, rx) = {
            let st = self.pub_state.lock().unwrap_or_else(|e| e.into_inner());
            if st.revoked || st.closed {
                return Err(UiFfiError::Closed);
            }
            let mut rx = st.views_tx.subscribe();
            let frame = rx.borrow_and_update().clone().ok_or(UiFfiError::Closed)?;
            let initial = frame.full_envelope_at_cursor(st.event_cursor);
            (initial, rx)
        };
        let stream = PublishedStream::from_rx(
            rx,
            Arc::clone(&self.instance_id),
            Arc::clone(&self.revoked),
            initial.revision,
        );
        Ok(PublishedObservation { initial, stream })
    }

    /// Atomic full observation cut returning `(initial_envelope, ordered_stream, facts_stream)`
    /// where `facts_stream` begins strictly after `initial.event_cursor`.
    pub fn observe_with_facts(&self) -> Result<PublishedFullObservation, UiFfiError> {
        if self.is_revoked() {
            return Err(UiFfiError::Closed);
        }
        let (initial, rx, facts) = {
            let st = self.pub_state.lock().unwrap_or_else(|e| e.into_inner());
            if st.revoked || st.closed {
                return Err(UiFfiError::Closed);
            }
            let mut rx = st.views_tx.subscribe();
            let frame = rx.borrow_and_update().clone().ok_or(UiFfiError::Closed)?;
            let event_cursor = st.facts.cursor();
            let initial = frame.full_envelope_at_cursor(event_cursor);
            let facts = self.facts_after_log(&st.facts, event_cursor);
            (initial, rx, facts)
        };
        let stream = PublishedStream::from_rx(
            rx,
            Arc::clone(&self.instance_id),
            Arc::clone(&self.revoked),
            initial.revision,
        );
        Ok(PublishedFullObservation {
            initial,
            stream,
            facts,
        })
    }

    /// Atomic row-delta observation cut returning `(initial_reset_frame, row_stream)` from the
    /// exact same publication lock cut.
    pub fn observe_rows_and_stream(&self) -> Result<PublishedRowObservation, UiFfiError> {
        if self.is_revoked() {
            return Err(UiFfiError::Closed);
        }
        let (initial, rx, base_rev) = {
            let st = self.pub_state.lock().unwrap_or_else(|e| e.into_inner());
            if st.revoked || st.closed {
                return Err(UiFfiError::Closed);
            }
            let mut rx = st.views_tx.subscribe();
            let frame = rx.borrow_and_update().clone().ok_or(UiFfiError::Closed)?;
            let base_rev = frame.meta().revision;
            let initial = frame.read_at_cursor(&self.session_id, None, st.event_cursor);
            (initial, rx, base_rev)
        };
        let owner = Arc::downgrade(&self.engine);
        let mut prior = Some(base_rev);
        let inner = Box::pin(
            rows::updates_from_rx(
                rx,
                Arc::clone(&self.session_id),
                Some(base_rev),
                Arc::clone(&self.revoked),
            )
            .inspect(move |item| {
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
        );
        Ok(PublishedRowObservation {
            initial,
            stream: PublishedRowStream {
                instance_id: Arc::clone(&self.instance_id),
                revoked: Arc::clone(&self.revoked),
                inner,
            },
        })
    }

    /// Gap-recovery helper: fetches a fresh atomic `(full_envelope, ordered_stream, facts_stream)`
    /// aligned to `event_cursor` from the exact same active `instance_id`, or returns
    /// `Err(UiFfiError::Closed)` if `expected_instance_id` has retired or the session closed.
    pub fn recover_from_gap(
        &self,
        expected_instance_id: &str,
    ) -> Result<PublishedFullObservation, UiFfiError> {
        if expected_instance_id != &*self.instance_id {
            return Err(UiFfiError::Closed);
        }
        self.observe_with_facts()
    }

    /// Gap-recovery helper for row-delta consumers bound to `expected_instance_id`.
    pub fn recover_rows_from_gap(
        &self,
        expected_instance_id: &str,
    ) -> Result<PublishedRowObservation, UiFfiError> {
        if expected_instance_id != &*self.instance_id {
            return Err(UiFfiError::Closed);
        }
        self.observe_rows_and_stream()
    }

    pub fn states(&self) -> BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> {
        let mut rx = self.views.clone();
        rx.mark_changed();
        let revoked = Arc::clone(&self.revoked);
        Box::pin(stream::unfold(rx, move |mut rx| {
            let revoked = Arc::clone(&revoked);
            async move {
                if revoked.load(Ordering::Acquire) {
                    return None;
                }
                rx.changed().await.ok()?;
                if revoked.load(Ordering::Acquire) {
                    return None;
                }
                let value = rx.borrow_and_update().clone()?;
                if revoked.load(Ordering::Acquire) {
                    return None;
                }
                Some((Ok(value.full_envelope()), rx))
            }
        }))
    }

    pub fn row_updates(&self) -> BoxStream<'static, Result<UiRowFrame, UiFfiError>> {
        let owner = Arc::downgrade(&self.engine);
        let mut prior: Option<u64> = None;
        let mut rx = self.views.clone();
        rx.mark_changed();
        Box::pin(
            rows::updates_from_rx(
                rx,
                Arc::clone(&self.session_id),
                None,
                Arc::clone(&self.revoked),
            )
            .inspect(move |item| {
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

    fn facts_after_log(
        &self,
        log: &EventLog<UiFactEvent>,
        cursor: u64,
    ) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        let owner = Arc::downgrade(&self.engine);
        let revoked = Arc::clone(&self.revoked);
        Box::pin(
            event_stream_with_revocation(log, cursor, revoked).inspect(move |item| {
                if matches!(item, Ok(event) if event.kind == "delivery_gap")
                    && let Some(engine) = owner.upgrade()
                {
                    engine.delivery_gap(false);
                }
            }),
        )
    }

    pub fn facts_after(&self, cursor: u64) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.facts_after_log(&self.facts, cursor)
    }

    pub fn facts(&self) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
        self.facts_after(self.facts.cursor())
    }

    /// Construct a pure [`UiDispatchDecision`] from a `rust-state` [`Decision`].
    ///
    /// NEVER embeds a renderable snapshot payload.
    pub fn decision_from(
        &self,
        decision: &Decision<S::Fact>,
    ) -> Result<UiDispatchDecision, UiFfiError>
    where
        S::Fact: Serialize,
    {
        let (revision, pending_revision, event_cursor) = {
            let st = self.pub_state.lock().unwrap_or_else(|e| e.into_inner());
            (
                st.revision,
                decision
                    .pending_revision
                    .saturating_add(st.ack_pending_bumps)
                    .max(st.pending_revision),
                st.event_cursor,
            )
        };
        let mut out = UiDispatchDecision::from_decision(
            self.instance_id.as_ref(),
            revision,
            event_cursor,
            decision,
        )?;
        out.pending_revision = pending_revision;
        Ok(out)
    }

    /// Construct a pure rejected [`UiDispatchDecision`] aligned with this session's counters.
    pub fn rejected_decision(&self, admission: &'static str) -> UiDispatchDecision {
        let st = self.pub_state.lock().unwrap_or_else(|e| e.into_inner());
        UiDispatchDecision::rejected(
            admission,
            self.instance_id.as_ref(),
            st.sequence,
            st.revision,
            st.view_revision,
            st.pending_revision,
            st.event_cursor,
        )
    }

    pub fn set_metrics_enabled(&self, enabled: bool) {
        self.engine.enable_metrics(enabled);
    }

    pub fn drain_diagnostics(&self) -> super::UiDiagnostics
    where
        S::Metric: Into<super::UiMetric>,
    {
        let mut snapshot = super::UiDiagnostics::default();
        snapshot.append(self.engine.drain_diagnostics());
        snapshot
    }

    pub fn pending_meta_raw(&self) -> PendingSnapshot {
        self.engine.pending_meta()
    }

    pub fn pending_meta_json(&self) -> Result<String, UiFfiError> {
        let _ = self.snapshot()?;
        let snap = self.engine.pending_meta();
        let wire =
            PendingWorkSnapshotWire::from_snapshot(&self.instance_id, &self.session_id, &snap);
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    pub fn pending_updates_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        let instance_id = Arc::clone(&self.instance_id);
        let session = Arc::clone(&self.session_id);
        let owner = Arc::downgrade(&self.engine);
        let revoked = Arc::clone(&self.revoked);
        let inner = self.engine.pending_updates();
        Box::pin(stream::unfold(inner, move |mut inner| {
            let instance_id = Arc::clone(&instance_id);
            let session = Arc::clone(&session);
            let owner = owner.clone();
            let revoked = Arc::clone(&revoked);
            async move {
                if revoked.load(Ordering::Acquire) {
                    return None;
                }
                let event = inner.next().await?;
                if revoked.load(Ordering::Acquire) {
                    return None;
                }
                if matches!(event, Event::Gap { .. })
                    && let Some(engine) = owner.upgrade()
                {
                    engine.delivery_gap(false);
                }
                Some((
                    format_pending_update_event(&instance_id, &session, event),
                    inner,
                ))
            }
        }))
    }

    pub fn claim_one(
        &self,
        task: TaskRef,
        auth: &ClaimToken,
    ) -> Result<ClaimedTask<S::Work>, ClaimError> {
        self.engine.claim(task, auth)
    }

    pub fn claim_ready(&self, auth: &ClaimToken) -> Result<Vec<ClaimedTask<S::Work>>, ClaimError> {
        self.engine.claim_ready(auth)
    }

    pub fn host_work_status_raw(&self, task: TaskRef) -> Option<HostWorkStatus> {
        self.engine.host_work_status(task)
    }

    pub fn disposition_raw(&self, task: TaskRef) -> Disposition {
        self.engine.disposition(task)
    }

    pub fn disposition(&self, task: UiTaskRef) -> Result<UiWorkDisposition, UiFfiError> {
        Ok(self
            .engine
            .disposition(task.resolve(&self.instance_id, &self.session_id, self.owner)?)
            .into())
    }

    pub fn unacknowledged_cancellations_raw(&self) -> Vec<TaskRef> {
        self.engine.unacknowledged_cancellations()
    }

    pub fn acknowledge_cancelled_raw(&self, task: TaskRef) -> bool {
        self.engine.acknowledge_cancelled(task)
    }

    pub fn acknowledge_cancelled_batch_raw(&self, tasks: &[TaskRef]) -> usize {
        self.engine.acknowledge_cancelled_batch(tasks)
    }

    pub fn acknowledge_cancelled(&self, task: UiTaskRef) -> Result<bool, UiFfiError> {
        let resolved = task.resolve(&self.instance_id, &self.session_id, self.owner)?;
        Ok(self.engine.acknowledge_cancelled(resolved))
    }

    pub fn acknowledge_cancelled_batch(&self, tasks: &[UiTaskRef]) -> Result<u32, UiFfiError> {
        let mut resolved = Vec::with_capacity(tasks.len());
        for task in tasks {
            resolved.push(task.resolve(&self.instance_id, &self.session_id, self.owner)?);
        }
        let acked = self.engine.acknowledge_cancelled_batch(&resolved);
        Ok(u32::try_from(acked).unwrap_or(u32::MAX))
    }

    /// Acknowledge one accepted two-phase receipt. When a receipt is actually retired, bumps
    /// `pending_revision` and `revision` under the single publication lock and publishes a fresh
    /// [`UiSnapshotEnvelope`] on the unified ordered stream without a Store commit.
    pub fn acknowledge(&self, task: UiTaskRef) -> Result<bool, UiFfiError> {
        let removed = self.engine.acknowledge(task.resolve(
            &self.instance_id,
            &self.session_id,
            self.owner,
        )?);
        if removed {
            self.acknowledged.send_replace(());
            self.publish_ack_bump();
        }
        Ok(removed)
    }

    /// Acknowledge a batch of accepted two-phase receipts. When at least one receipt is retired,
    /// publishes a fresh ordered [`UiSnapshotEnvelope`] with incremented `revision` and
    /// `pending_revision`.
    pub fn acknowledge_batch(&self, tasks: &[UiTaskRef]) -> Result<u32, UiFfiError> {
        let mut resolved = Vec::with_capacity(tasks.len());
        for task in tasks {
            resolved.push(task.resolve(&self.instance_id, &self.session_id, self.owner)?);
        }
        let acked = self.engine.acknowledge_batch(&resolved);
        if acked > 0 {
            self.acknowledged.send_replace(());
            self.publish_ack_bump();
        }
        Ok(u32::try_from(acked).unwrap_or(u32::MAX))
    }

    fn publish_ack_bump(&self) {
        if self.is_revoked() {
            return;
        }
        let mut st = self.pub_state.lock().unwrap_or_else(|e| e.into_inner());
        if st.revoked || st.closed {
            return;
        }
        st.ack_pending_bumps = st.ack_pending_bumps.saturating_add(1);
        st.pending_revision = st
            .engine_pending_revision
            .saturating_add(st.ack_pending_bumps);
        let _ = st.publish_cached_out_of_commit();
    }

    pub async fn complete_and_acknowledge_raw(
        &self,
        task: TaskRef,
        reply: S::Reply,
    ) -> Result<Decision<S::Fact>, ActorError> {
        self.engine.complete_and_acknowledge(task, reply).await
    }

    pub fn begin_close_raw(&self) -> CloseHandle {
        self.engine.begin_close()
    }

    pub fn pending_work_json(&self) -> Result<String, UiFfiError>
    where
        S::Work: Clone + Serialize,
    {
        let pending = self.engine.pending();
        serde_json::to_string(
            &Directives {
                instance_id: &self.instance_id,
                session: &self.session_id,
                pending: &pending,
            }
            .items(),
        )
        .map_err(UiFfiError::serialization)
    }

    pub fn pending_work_count(&self, predicate: impl Fn(&S::Work) -> bool) -> usize
    where
        S::Work: Clone,
    {
        self.engine
            .pending()
            .work
            .values()
            .filter(|work| predicate(work))
            .count()
    }

    pub fn cancel(&self) {
        if self.close.get().is_none() {
            self.engine.cancel();
        }
    }

    pub(super) fn is_closing_started(&self) -> bool {
        self.close.get().is_some()
    }

    pub async fn close_once(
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

    /// Revoke delivery FIRST, then gracefully drain/close the underlying `Engine`.
    pub async fn revoke_and_drain(&self) -> UiCloseReport {
        self.revoke();
        self.shutdown().await
    }

    pub async fn shutdown(&self) -> UiCloseReport {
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
        self.pending_guard.cancel.cancel();
        let mut errors = Vec::new();
        let report = self.engine.begin_close().wait().await;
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

    pub async fn republish_snapshot(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if self.is_revoked() {
            return Err(UiFfiError::Closed);
        }
        if !self.is_redacted {
            return self.snapshot();
        }
        let fresh_pending = self.engine.pending_meta();
        let pub_state = Arc::clone(&self.pub_state);
        self.engine
            .request(Command::Inspect, move |_, _| {
                pub_state
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .republish_if_changed_redacted(fresh_pending)
            })
            .await?
    }

    /// Dispatch a normal intent and return ONLY a pure [`UiDispatchDecision`] linearized with
    /// the commit's publication cut (NEVER returns a renderable snapshot).
    pub async fn dispatch_decision(
        &self,
        intent: S::Intent,
    ) -> Result<UiDispatchDecision, UiFfiError>
    where
        S::Fact: Serialize,
    {
        self.command_decision(Command::Send(intent)).await
    }

    /// Dispatch a cleanup intent and return ONLY a pure [`UiDispatchDecision`].
    pub async fn cleanup_decision(
        &self,
        intent: S::Intent,
    ) -> Result<UiDispatchDecision, UiFfiError>
    where
        S::Fact: Serialize,
    {
        self.command_decision(Command::Cleanup(intent)).await
    }

    /// Complete a host task identified by 4-tuple [`UiTaskRef`] and return ONLY a pure
    /// [`UiDispatchDecision`].
    pub async fn complete_decision(
        &self,
        task: UiTaskRef,
        reply: S::Reply,
    ) -> Result<UiDispatchDecision, UiFfiError>
    where
        S::Fact: Serialize,
    {
        let id = task.resolve(&self.instance_id, &self.session_id, self.owner)?;
        self.command_decision(Command::Complete(id, reply)).await
    }

    async fn command_decision(
        &self,
        cmd: Command<S::Intent, S::Reply>,
    ) -> Result<UiDispatchDecision, UiFfiError>
    where
        S::Fact: Serialize,
    {
        if self.is_revoked() {
            return Ok(self.rejected_decision("closed"));
        }
        let pub_state = Arc::clone(&self.pub_state);
        let instance_id = Arc::clone(&self.instance_id);
        match self
            .engine
            .request(cmd, move |decision, _| {
                let decision = decision.ok_or_else(|| UiFfiError::Internal {
                    message: "missing command decision".into(),
                })?;
                let (revision, pending_revision, event_cursor) = {
                    let st = pub_state.lock().unwrap_or_else(|e| e.into_inner());
                    (
                        st.revision,
                        decision
                            .pending_revision
                            .saturating_add(st.ack_pending_bumps)
                            .max(st.pending_revision),
                        st.event_cursor,
                    )
                };
                let mut out = UiDispatchDecision::from_decision(
                    instance_id.as_ref(),
                    revision,
                    event_cursor,
                    &decision,
                )?;
                out.pending_revision = pending_revision;
                Ok(out)
            })
            .await
        {
            Ok(res) => res,
            Err(ActorError::Closed) => Ok(self.rejected_decision("closed")),
            Err(err) => Err(err.into()),
        }
    }
}

impl<S> PublishedSession<S>
where
    S: RuntimeFeature,
    S::Fact: Serialize,
    S::Work: Clone + Serialize + SyncOutsideWasm,
    S::Reply: Clone + PartialEq + SyncOutsideWasm,
{
    /// Public constructor for an internal-only session emitting plain JSON snapshots.
    pub fn start_plain<Fut>(
        store: Store<S>,
        pane_id: Option<String>,
        generation: fn(&S::View) -> u64,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, UiFfiError>
    where
        S::View: Serialize,
        Fut: Future<Output = Result<S::Reply, ActorError>> + SendOutsideWasm + 'static,
    {
        Self::start_raw(
            pane_id,
            store,
            MonotonicClock::default(),
            generation,
            |view, _| serde_json::to_string(view),
            Layout::Plain,
            Delivery::Internal,
            None,
            |_| {},
            driver,
        )
    }

    /// Public constructor for a host-backed session emitting plain JSON snapshots and
    /// subscribing to BOTH Store commits (`observe`) AND out-of-commit pending updates
    /// (`observe_pending()`).
    pub fn start_host<Fut, Ser>(
        store: Store<S>,
        pane_id: Option<String>,
        generation: fn(&S::View) -> u64,
        serialize: Ser,
        host: HostWorkConfig<S>,
        driver: impl FnMut(TaskId, S::Work, CancellationToken) -> Fut + SendOutsideWasm + 'static,
    ) -> Result<Self, UiFfiError>
    where
        Ser: Fn(&S::View, &Pending<S::Work>, &str, &str) -> Result<String, serde_json::Error>
            + SendOutsideWasm
            + 'static,
        Fut: Future<Output = Result<S::Reply, ActorError>> + SendOutsideWasm + 'static,
    {
        let delivery = match host.classify {
            Some(classify) => Delivery::HostClassified {
                generation: host.generation,
                classify,
                reserve: host.reserve,
                reply_slots: host.reply_slots,
                private_slots: host.private_slots,
            },
            None => Delivery::Host {
                generation: host.generation,
                reserve: host.reserve,
                reply_slots: host.reply_slots,
                private_slots: host.private_slots,
            },
        };
        Self::start_raw(
            pane_id,
            store,
            MonotonicClock::default(),
            generation,
            move |view, directives| {
                serialize(
                    view,
                    directives.pending,
                    directives.instance_id,
                    directives.session,
                )
            },
            Layout::Plain,
            delivery,
            None,
            |_| {},
            driver,
        )
    }

    /// Public constructor for an R3 redacted private-host session subscribing to BOTH
    /// `observe_redacted` AND `observe_pending()` so out-of-commit `claim_one` / `claim_ready` /
    /// `acknowledge_cancelled` / `begin_close` immediately publish on the unified stream.
    pub fn start_redacted_host<Ser>(
        store: Store<S>,
        pane_id: Option<String>,
        generation: fn(&S::View) -> u64,
        classify: fn(&S::Work) -> WorkClassification,
        authority: ClaimAuthority,
        serialize: Ser,
    ) -> Result<Self, UiFfiError>
    where
        Ser: Fn(&S::View, &[PendingMeta]) -> Result<String, serde_json::Error>
            + SendOutsideWasm
            + 'static,
    {
        Self::start_redacted(
            pane_id,
            store,
            generation,
            classify,
            authority,
            serialize,
            Layout::Plain,
            |_, _| {},
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn start_raw<Fut, Ser, Notify>(
        pane_id: Option<String>,
        store: Store<S>,
        clock: MonotonicClock,
        generation: fn(&S::View) -> u64,
        serialize: Ser,
        layout: Layout,
        delivery: Delivery<S>,
        claim_authority: Option<ClaimAuthority>,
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
        let instance_id: Arc<str> = uuid.to_string().into();
        let session_id: Arc<str> = pane_id
            .map(Arc::<str>::from)
            .unwrap_or_else(|| Arc::clone(&instance_id));
        let owner = uuid.as_u128() as u64;
        let seq = store.sequence();
        let mut builder = Engine::from_store(store)?
            .mailbox(64)
            .clock(clock)
            .events(NonZeroUsize::new(EVENT_CAPACITY).unwrap());
        let initial_view = builder.view();
        let is_host = !matches!(delivery, Delivery::Internal);
        let initial_cached_view = is_host.then(|| initial_view.clone());
        let initial = UiSnapshotEnvelope {
            instance_id: instance_id.to_string(),
            decision_json: None,
            sequence: seq,
            revision: 0,
            view_revision: 0,
            pending_revision: 0,
            event_cursor: 0,
            generation: generation(initial_view),
            json: serialize(
                initial_view,
                Directives {
                    instance_id: &instance_id,
                    session: &session_id,
                    pending: &Pending::default(),
                },
            )
            .map_err(UiFfiError::serialization)?,
        };
        match delivery {
            Delivery::Internal => {}
            Delivery::Host {
                generation,
                reserve,
                reply_slots,
                private_slots,
            } => {
                builder = builder
                    .external(
                        owner,
                        generation,
                        NonZeroUsize::new(RECEIPT_CAPACITY).unwrap(),
                    )
                    .pending_log(NonZeroUsize::new(EVENT_CAPACITY).unwrap())
                    .reserve_host(reserve)
                    .reserve_followups(reply_slots, private_slots);
            }
            Delivery::HostClassified {
                generation,
                classify,
                reserve,
                reply_slots,
                private_slots,
            } => {
                builder = builder
                    .external(
                        owner,
                        generation,
                        NonZeroUsize::new(RECEIPT_CAPACITY).unwrap(),
                    )
                    .classify_host_work(classify)
                    .pending_log(NonZeroUsize::new(EVENT_CAPACITY).unwrap())
                    .reserve_host(reserve)
                    .reserve_followups(reply_slots, private_slots);
            }
        }
        if let Some(authority) = claim_authority {
            builder = builder.claim_authority(authority);
        }

        let initial_frame = Frame::new(initial, layout, &session_id, None)?;
        let (tx, views) = watch::channel(Some(initial_frame));
        let facts = EventLog::new(NonZeroUsize::new(EVENT_CAPACITY).unwrap());
        let revoked = Arc::new(AtomicBool::new(false));
        let pub_state = Arc::new(Mutex::new(PublicationState {
            instance_id: Arc::clone(&instance_id),
            session_id: Arc::clone(&session_id),
            revoked: false,
            closed: false,
            sequence: seq,
            revision: 0,
            view_revision: 0,
            engine_pending_revision: 0,
            ack_pending_bumps: 0,
            pending_revision: 0,
            event_cursor: 0,
            latest_view: initial_cached_view,
            latest_pending: if is_host {
                CachedPending::Host(Pending::default())
            } else {
                CachedPending::None
            },
            generation,
            projector: Projector::Raw {
                layout,
                serialize: Box::new(serialize),
            },
            views_tx: tx,
            facts: facts.clone(),
        }));
        let output_guard = OutputGuard {
            pub_state: Arc::clone(&pub_state),
        };
        let obs_revoked = Arc::clone(&revoked);
        let engine = Arc::new(
            builder
                .observe(move |frame| {
                    let _guard = &output_guard;
                    if obs_revoked.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    let batch = frame.batch;
                    // Run user notify hook strictly outside `pub_state` lock.
                    for effect in &batch.step.effects {
                        if let Effect::Notify { work } = effect {
                            on_notify(work);
                        }
                    }
                    let mut st = output_guard
                        .pub_state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if st.revoked || st.closed {
                        return Ok(());
                    }
                    for fact in &batch.step.facts {
                        let value =
                            serde_json::to_value(fact).map_err(|_| ActorError::ExecutorStopped)?;
                        let kind = value
                            .get("kind")
                            .and_then(|v| v.as_str())
                            .unwrap_or("fact")
                            .to_owned();
                        st.publish_event(kind, value.to_string());
                    }
                    for effect in &batch.step.effects {
                        match effect {
                            Effect::Run { id, work } if is_host => {
                                if let Some(task) = frame.outstanding.tasks.get(id) {
                                    st.publish_work(
                                        work,
                                        Some(UiTaskRef::new(
                                            &st.instance_id,
                                            &st.session_id,
                                            *task,
                                        )),
                                    )?;
                                }
                            }
                            Effect::Notify { work } => {
                                st.publish_work(work, None)?;
                            }
                            Effect::Cancel { id } if is_host => {
                                st.publish_event(
                                    "work.cancel_task".into(),
                                    serde_json::json!({
                                        "instance_id": &*st.instance_id,
                                        "session_id": &*st.session_id,
                                        "task_id": id.to_string(),
                                    })
                                    .to_string(),
                                );
                            }
                            _ => {}
                        }
                    }
                    st.sequence = batch.step.seq;
                    st.view_revision = batch.revision;
                    st.event_cursor = st.facts.cursor();
                    let pending_advanced = frame.pending_changed
                        || frame.outstanding.revision > st.engine_pending_revision;
                    if frame.outstanding.revision > st.engine_pending_revision {
                        st.engine_pending_revision = frame.outstanding.revision;
                        st.pending_revision = st
                            .engine_pending_revision
                            .saturating_add(st.ack_pending_bumps);
                    }
                    if is_host {
                        if batch.changed || st.latest_view.is_none() {
                            st.latest_view = Some(batch.view.clone());
                        }
                        if pending_advanced {
                            st.latest_pending = CachedPending::Host(frame.outstanding.clone());
                        }
                    }
                    if batch.changed || pending_advanced {
                        st.publish_now(&batch.view, PendingRef::Host(frame.outstanding))
                            .map_err(|_| ActorError::ExecutorStopped)?;
                    }
                    Ok(())
                })
                .start(driver)?,
        );

        let pending_cancel = CancellationToken::new();
        if is_host {
            spawn_pending_observer(
                &engine,
                Arc::clone(&pub_state),
                Arc::clone(&revoked),
                false,
                pending_cancel.clone(),
            );
        }

        Ok(Self {
            engine,
            instance_id,
            session_id,
            owner,
            views,
            facts,
            pub_state,
            revoked,
            acknowledged: watch::channel(()).0,
            is_redacted: false,
            pending_guard: Arc::new(PendingObserverGuard {
                cancel: pending_cancel,
            }),
            close: Arc::default(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn start_typed<Fut, Build>(
        pane_id: Option<String>,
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
                &str,
                Option<&Frame>,
            ) -> Result<Arc<Frame>, UiFfiError>
            + SendOutsideWasm
            + 'static,
        Fut: Future<Output = Result<S::Reply, ActorError>> + SendOutsideWasm + 'static,
    {
        let uuid = uuid::Uuid::now_v7();
        let instance_id: Arc<str> = uuid.to_string().into();
        let session_id: Arc<str> = pane_id
            .map(Arc::<str>::from)
            .unwrap_or_else(|| Arc::clone(&instance_id));
        let owner = uuid.as_u128() as u64;
        let seq = store.sequence();
        let mut builder = Engine::from_store(store)?
            .mailbox(64)
            .clock(clock)
            .events(NonZeroUsize::new(EVENT_CAPACITY).unwrap());
        let is_host = !matches!(delivery, Delivery::Internal);
        let initial_cached_view = is_host.then(|| builder.view().clone());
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
                instance_id: &instance_id,
                session: &session_id,
                pending: &Pending::default(),
            },
            &instance_id,
            &session_id,
            None,
        )?;
        match delivery {
            Delivery::Internal => {}
            Delivery::Host {
                generation,
                reserve,
                reply_slots,
                private_slots,
            } => {
                builder = builder
                    .external(
                        owner,
                        generation,
                        NonZeroUsize::new(RECEIPT_CAPACITY).unwrap(),
                    )
                    .pending_log(NonZeroUsize::new(EVENT_CAPACITY).unwrap())
                    .reserve_host(reserve)
                    .reserve_followups(reply_slots, private_slots);
            }
            Delivery::HostClassified {
                generation,
                classify,
                reserve,
                reply_slots,
                private_slots,
            } => {
                builder = builder
                    .external(
                        owner,
                        generation,
                        NonZeroUsize::new(RECEIPT_CAPACITY).unwrap(),
                    )
                    .classify_host_work(classify)
                    .pending_log(NonZeroUsize::new(EVENT_CAPACITY).unwrap())
                    .reserve_host(reserve)
                    .reserve_followups(reply_slots, private_slots);
            }
        }

        let (tx, views) = watch::channel(Some(initial_frame));
        let facts = EventLog::new(NonZeroUsize::new(EVENT_CAPACITY).unwrap());
        let revoked = Arc::new(AtomicBool::new(false));
        let pub_state = Arc::new(Mutex::new(PublicationState {
            instance_id: Arc::clone(&instance_id),
            session_id: Arc::clone(&session_id),
            revoked: false,
            closed: false,
            sequence: seq,
            revision: 0,
            view_revision: 0,
            engine_pending_revision: 0,
            ack_pending_bumps: 0,
            pending_revision: 0,
            event_cursor: 0,
            latest_view: initial_cached_view,
            latest_pending: if is_host {
                CachedPending::Host(Pending::default())
            } else {
                CachedPending::None
            },
            generation,
            projector: Projector::Typed {
                build_frame: Box::new(build_frame),
            },
            views_tx: tx,
            facts: facts.clone(),
        }));
        let output_guard = OutputGuard {
            pub_state: Arc::clone(&pub_state),
        };
        let obs_revoked = Arc::clone(&revoked);
        let engine = Arc::new(
            builder
                .observe(move |frame| {
                    let _guard = &output_guard;
                    if obs_revoked.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    let batch = frame.batch;
                    let mut st = output_guard
                        .pub_state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if st.revoked || st.closed {
                        return Ok(());
                    }
                    for fact in &batch.step.facts {
                        let value =
                            serde_json::to_value(fact).map_err(|_| ActorError::ExecutorStopped)?;
                        let kind = value
                            .get("kind")
                            .and_then(|v| v.as_str())
                            .unwrap_or("fact")
                            .to_owned();
                        st.publish_event(kind, value.to_string());
                    }
                    for effect in &batch.step.effects {
                        match effect {
                            Effect::Run { id, work } if is_host => {
                                if let Some(task) = frame.outstanding.tasks.get(id) {
                                    st.publish_work(
                                        work,
                                        Some(UiTaskRef::new(
                                            &st.instance_id,
                                            &st.session_id,
                                            *task,
                                        )),
                                    )?;
                                }
                            }
                            Effect::Notify { work } => {
                                st.publish_work(work, None)?;
                            }
                            Effect::Cancel { id } if is_host => {
                                st.publish_event(
                                    "work.cancel_task".into(),
                                    serde_json::json!({
                                        "instance_id": &*st.instance_id,
                                        "session_id": &*st.session_id,
                                        "task_id": id.to_string(),
                                    })
                                    .to_string(),
                                );
                            }
                            _ => {}
                        }
                    }
                    st.sequence = batch.step.seq;
                    st.view_revision = batch.revision;
                    st.event_cursor = st.facts.cursor();
                    let pending_advanced = frame.pending_changed
                        || frame.outstanding.revision > st.engine_pending_revision;
                    if frame.outstanding.revision > st.engine_pending_revision {
                        st.engine_pending_revision = frame.outstanding.revision;
                        st.pending_revision = st
                            .engine_pending_revision
                            .saturating_add(st.ack_pending_bumps);
                    }
                    if is_host {
                        if batch.changed || st.latest_view.is_none() {
                            st.latest_view = Some(batch.view.clone());
                        }
                        if pending_advanced {
                            st.latest_pending = CachedPending::Host(frame.outstanding.clone());
                        }
                    }
                    if batch.changed || pending_advanced {
                        st.publish_now(&batch.view, PendingRef::Host(frame.outstanding))
                            .map_err(|_| ActorError::ExecutorStopped)?;
                    }
                    Ok(())
                })
                .start(driver)?,
        );

        let pending_cancel = CancellationToken::new();
        if is_host {
            spawn_pending_observer(
                &engine,
                Arc::clone(&pub_state),
                Arc::clone(&revoked),
                false,
                pending_cancel.clone(),
            );
        }

        Ok(Self {
            engine,
            instance_id,
            session_id,
            owner,
            views,
            facts,
            pub_state,
            revoked,
            acknowledged: watch::channel(()).0,
            is_redacted: false,
            pending_guard: Arc::new(PendingObserverGuard {
                cancel: pending_cancel,
            }),
            close: Arc::default(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn start_redacted<Ser, Obs>(
        pane_id: Option<String>,
        store: Store<S>,
        generation: fn(&S::View) -> u64,
        classify: fn(&S::Work) -> WorkClassification,
        authority: ClaimAuthority,
        serialize: Ser,
        layout: Layout,
        mut on_redacted_commit: Obs,
    ) -> Result<Self, UiFfiError>
    where
        Ser: Fn(&S::View, &[PendingMeta]) -> Result<String, serde_json::Error>
            + SendOutsideWasm
            + 'static,
        Obs: FnMut(&RedactedPublication<'_, S>, &EventLog<UiFactEvent>) + SendOutsideWasm + 'static,
    {
        let uuid = uuid::Uuid::now_v7();
        let instance_id: Arc<str> = uuid.to_string().into();
        let session_id: Arc<str> = pane_id
            .map(Arc::<str>::from)
            .unwrap_or_else(|| Arc::clone(&instance_id));
        let owner = uuid.as_u128() as u64;
        let seq = store.sequence();
        let capacity = NonZeroUsize::new(RECEIPT_CAPACITY).unwrap();
        let builder = Engine::from_store(store)?
            .mailbox(64)
            .external(owner, |_| Some(1), capacity)
            .classify_host_work(classify)
            .claim_authority(authority)
            .pending_log(NonZeroUsize::new(EVENT_CAPACITY).unwrap());
        let initial_view = builder.view().clone();
        let initial = UiSnapshotEnvelope {
            instance_id: instance_id.to_string(),
            decision_json: None,
            sequence: seq,
            revision: 0,
            view_revision: 0,
            pending_revision: 0,
            event_cursor: 0,
            generation: generation(&initial_view),
            json: serialize(&initial_view, &[]).map_err(UiFfiError::serialization)?,
        };
        let initial_frame = Frame::new(initial, layout, &session_id, None)?;
        let (tx, views) = watch::channel(Some(initial_frame));
        let facts = EventLog::new(NonZeroUsize::new(EVENT_CAPACITY).unwrap());
        let revoked = Arc::new(AtomicBool::new(false));
        let pub_state = Arc::new(Mutex::new(PublicationState {
            instance_id: Arc::clone(&instance_id),
            session_id: Arc::clone(&session_id),
            revoked: false,
            closed: false,
            sequence: seq,
            revision: 0,
            view_revision: 0,
            engine_pending_revision: 0,
            ack_pending_bumps: 0,
            pending_revision: 0,
            event_cursor: 0,
            latest_view: Some(initial_view),
            latest_pending: CachedPending::Redacted(Vec::new()),
            generation,
            projector: Projector::Redacted {
                layout,
                serialize: Box::new(serialize),
            },
            views_tx: tx,
            facts: facts.clone(),
        }));
        let output_guard = OutputGuard {
            pub_state: Arc::clone(&pub_state),
        };
        let obs_revoked = Arc::clone(&revoked);
        let engine = Arc::new(
            builder
                .observe_redacted(move |frame| {
                    let _guard = &output_guard;
                    if obs_revoked.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    let mut st = output_guard
                        .pub_state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if st.revoked || st.closed {
                        return Ok(());
                    }
                    for fact in frame.facts {
                        let value =
                            serde_json::to_value(fact).map_err(|_| ActorError::ExecutorStopped)?;
                        let kind = value
                            .get("kind")
                            .and_then(|v| v.as_str())
                            .unwrap_or("fact")
                            .to_owned();
                        st.publish_event(kind, value.to_string());
                    }
                    on_redacted_commit(&frame, &st.facts);
                    st.sequence = frame.sequence;
                    st.view_revision = frame.revision;
                    st.event_cursor = st.facts.cursor();
                    let pending_advanced = frame.pending_changed
                        || frame.pending_revision > st.engine_pending_revision;
                    if frame.pending_revision > st.engine_pending_revision {
                        st.engine_pending_revision = frame.pending_revision;
                        st.pending_revision = st
                            .engine_pending_revision
                            .saturating_add(st.ack_pending_bumps);
                    }
                    if frame.changed || st.latest_view.is_none() {
                        st.latest_view = Some(frame.view.clone());
                    }
                    if pending_advanced {
                        st.latest_pending = CachedPending::Redacted(frame.pending.to_vec());
                    }
                    if frame.changed || pending_advanced {
                        st.publish_now(frame.view, PendingRef::Redacted(frame.pending))
                            .map_err(|_| ActorError::ExecutorStopped)?;
                    }
                    Ok(())
                })
                .start(|_, _, _| async { Err(ActorError::ExecutorStopped) })?,
        );

        let pending_cancel = CancellationToken::new();
        spawn_pending_observer(
            &engine,
            Arc::clone(&pub_state),
            Arc::clone(&revoked),
            true,
            pending_cancel.clone(),
        );

        Ok(Self {
            engine,
            instance_id,
            session_id,
            owner,
            views,
            facts,
            pub_state,
            revoked,
            acknowledged: watch::channel(()).0,
            is_redacted: true,
            pending_guard: Arc::new(PendingObserverGuard {
                cancel: pending_cancel,
            }),
            close: Arc::default(),
        })
    }
}

pub(super) fn event_stream_with_revocation(
    log: &EventLog<UiFactEvent>,
    cursor: u64,
    revoked: Arc<AtomicBool>,
) -> BoxStream<'static, Result<UiFactEvent, UiFfiError>> {
    let inner = log.after(cursor);
    Box::pin(stream::unfold(
        (inner, revoked),
        |(mut inner, revoked)| async move {
            if revoked.load(Ordering::Acquire) {
                return None;
            }
            let event = inner.next().await?;
            if revoked.load(Ordering::Acquire) {
                return None;
            }
            let item = match event {
                Event::Item { cursor, mut value } => {
                    value.cursor = cursor;
                    value
                }
                Event::Gap { after, through } => UiFactEvent {
                    cursor: through,
                    kind: "delivery_gap".into(),
                    json: serde_json::json!({
                        "after": after.to_string(),
                        "through": through.to_string(),
                    })
                    .to_string(),
                },
            };
            Some((Ok(item), (inner, revoked)))
        },
    ))
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use rust_state::{Context, Feature, HostWorkStatus, Input};
    use serde::Deserialize;

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct P11View {
        step: u64,
    }

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct P11Work {
        tag: String,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct P11Feature {
        step: u64,
    }

    impl Feature for P11Feature {
        const SCHEMA: &'static str = "p11-test/v1";
        type Intent = String;
        type Work = P11Work;
        type Reply = ();
        type ExpectedReply = ();
        type Fact = ();
        type View = P11View;
        type Metric = trove_ui::ViewMetric;

        fn expected(_: &Self::Work) -> Self::ExpectedReply {}
        fn accepts(&self, _: TaskId, _: &Self::ExpectedReply, _: &Self::Reply) -> bool {
            true
        }
        fn view(&self) -> Self::View {
            P11View { step: self.step }
        }
        fn reduce(
            &mut self,
            input: &Input<Self::Intent, Self::Reply>,
            cx: &mut Context<Self::Work, Self::Fact>,
        ) {
            if let Input::Send(tag) = input {
                self.step += 1;
                cx.run(P11Work { tag: tag.clone() });
            }
        }
    }

    #[tokio::test]
    async fn p1_11_stale_captured_pending_revision_n_never_overwrites_cached_n_plus_1() {
        let authority = ClaimAuthority::new();
        let session = PublishedSession::start_redacted_host(
            Store::new(P11Feature { step: 0 }),
            Some("p11".into()),
            |v| v.step,
            |w| WorkClassification {
                sensitive: true,
                kind: Some(w.tag.clone()),
                privileged: false,
                irreversible_once_claimed: false,
                requires_two_phase_ack: false,
            },
            authority,
            |view, pending| {
                let ids: Vec<String> = pending
                    .iter()
                    .map(|m| {
                        format!(
                            "{}:{:?}:{}",
                            m.task.id,
                            m.status,
                            m.kind.as_deref().unwrap_or("")
                        )
                    })
                    .collect();
                serde_json::to_string(&serde_json::json!({
                    "step": view.step,
                    "pending": ids,
                }))
            },
        )
        .expect("start redacted session");

        // Commit 1 -> pending_revision = N (1 entry: task 1)
        let _ = session
            .dispatch_decision("first".into())
            .await
            .expect("dispatch 1");
        let captured_n = session.pending_meta_raw();
        assert_eq!(captured_n.revision, 1);
        assert_eq!(captured_n.entries.len(), 1);

        // Commit 2 -> pending_revision = N+1 (2 entries: task 1 + task 2)
        let _ = session
            .dispatch_decision("second".into())
            .await
            .expect("dispatch 2");
        let live_n_plus_1 = session.pending_meta_raw();
        assert_eq!(live_n_plus_1.revision, 2);
        assert_eq!(live_n_plus_1.entries.len(), 2);

        let before = session.snapshot().expect("snapshot at N+1");
        assert_eq!(before.pending_revision, 2);
        let before_val: serde_json::Value = serde_json::from_str(&before.json).unwrap();
        assert_eq!(before_val["pending"].as_array().unwrap().len(), 2);

        // Simulate out-of-order arrival of captured `PendingSnapshot` at revision N (1)
        // AFTER commit N+1 (2) has already updated `pub_state`!
        let returned = session
            .pub_state
            .lock()
            .unwrap()
            .republish_if_changed_redacted(captured_n)
            .expect("stale republish must ignore older pending snapshot cleanly");
        assert_eq!(returned.pending_revision, 2);
        assert_eq!(returned.revision, before.revision);

        let after = session.snapshot().expect("snapshot after stale republish");
        assert_eq!(after.pending_revision, 2);
        let after_val: serde_json::Value = serde_json::from_str(&after.json).unwrap();
        assert_eq!(
            after_val["pending"].as_array().unwrap().len(),
            2,
            "P1-11: stale pending revision N MUST NOT overwrite newer cached pending entries N+1!"
        );

        // Verify cached pending inside PublicationState itself stayed at N+1 (2 entries, Queued).
        {
            let st = session.pub_state.lock().unwrap();
            assert_eq!(st.engine_pending_revision, 2);
            match &st.latest_pending {
                CachedPending::Redacted(entries) => {
                    assert_eq!(entries.len(), 2);
                    assert!(entries.iter().all(|e| e.status == HostWorkStatus::Queued));
                }
                _ => panic!("expected Redacted cached pending"),
            }
        }
        let _ = session.shutdown().await;
    }
}
