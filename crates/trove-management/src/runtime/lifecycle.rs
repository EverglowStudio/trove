//! Explicit owner lifecycle state machine and per-epoch generation guards.
//!
//! Ensures in-flight plugin/executor version commits (`plugin-versions.json`)
//! and local SQLite sidecar (`enrichment.sqlite`) writes/workers are strictly
//! bound to a single active writer generation, drained completely during
//! `prepare_handoff()` / `demote_owner()`, and rejected with `Error::Fenced`
//! if ownership changes or the database writer epoch advances.

use crate::{Error, ManagementStore, Result};
use std::sync::{
    Arc, Mutex, RwLock,
    atomic::{AtomicBool, Ordering},
};
use tokio_util::{
    sync::CancellationToken,
    task::{TaskTracker, task_tracker::TaskTrackerToken},
};
use weft_storage::WriterFence;

/// Explicit ownership lifecycle state of a [`crate::Management`] instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OwnerLifecycle {
    Standby,
    Active { epoch: u64 },
    PreparingHandoff { epoch: u64 },
    Demoted,
}

/// Shared state for a single active writer generation on one `Management` instance.
pub(crate) struct OwnerGeneration {
    id: u64,
    epoch: u64,
    open: AtomicBool,
    tracker: TaskTracker,
    cancel: CancellationToken,
}

impl OwnerGeneration {
    fn new(id: u64, epoch: u64, stop: &CancellationToken) -> Arc<Self> {
        Arc::new(Self {
            id,
            epoch,
            open: AtomicBool::new(true),
            tracker: TaskTracker::new(),
            cancel: stop.child_token(),
        })
    }

    fn close_and_cancel(&self) {
        self.open.store(false, Ordering::Release);
        self.tracker.close();
        self.cancel.cancel();
    }

    /// Wait until every [`OwnerGenerationGuard`] acquired under this generation
    /// has dropped (including in-flight `registration_lock` commits and
    /// `enrichment.sqlite` write transactions / workers).
    pub(crate) async fn drain(&self) {
        self.close_and_cancel();
        self.tracker.wait().await;
    }

    pub(crate) fn cancel_token(&self) -> CancellationToken {
        self.cancel.clone()
    }
}

struct OwnerLifecycleState {
    lifecycle: OwnerLifecycle,
    next_id: u64,
    generation: Option<Arc<OwnerGeneration>>,
}

/// Thread-safe gate shared between [`crate::Management`] and local sidecar
/// stores (`enrichment.sqlite`) to bind mutations to the current active writer
/// generation without TOCTOU races against `prepare_handoff` / `demote_owner`.
#[derive(Clone)]
pub(crate) struct OwnerGenerationGate {
    state: Arc<Mutex<OwnerLifecycleState>>,
}

impl OwnerGenerationGate {
    pub(crate) fn new_standby() -> Self {
        Self {
            state: Arc::new(Mutex::new(OwnerLifecycleState {
                lifecycle: OwnerLifecycle::Standby,
                next_id: 1,
                generation: None,
            })),
        }
    }

    pub(crate) fn new_active(epoch: u64, stop: &CancellationToken) -> (Self, CancellationToken) {
        let generation = OwnerGeneration::new(1, epoch, stop);
        let cancel = generation.cancel_token();
        let gate = Self {
            state: Arc::new(Mutex::new(OwnerLifecycleState {
                lifecycle: OwnerLifecycle::Active { epoch },
                next_id: 2,
                generation: Some(generation),
            })),
        };
        (gate, cancel)
    }

    pub(crate) fn lifecycle(&self) -> OwnerLifecycle {
        self.state
            .lock()
            .expect("management owner lifecycle")
            .lifecycle
    }

    /// Acquire a generation-scoped guard while `Management` is `Active`.
    ///
    /// Acquires the `TaskTrackerToken` under the same mutex used by
    /// `begin_preparing_handoff` / `transition_to_demoted` to close the
    /// tracker, eliminating any race between guard acquisition and handoff drain.
    pub(crate) fn acquire(
        &self,
        writer_fence: &RwLock<WriterFence>,
    ) -> Result<OwnerGenerationGuard> {
        let state = self.state.lock().expect("management owner lifecycle");
        let current_fence = writer_fence
            .read()
            .expect("management writer fence")
            .clone();
        if matches!(current_fence, WriterFence::ReadOnly) {
            return Err(Error::Fenced);
        }
        let OwnerLifecycle::Active { epoch } = state.lifecycle else {
            return Err(Error::Fenced);
        };
        let Some(generation) = state.generation.as_ref() else {
            return Err(Error::Fenced);
        };
        if !generation.open.load(Ordering::Acquire) || generation.cancel.is_cancelled() {
            return Err(Error::Fenced);
        }
        if !fence_matches_generation_epoch(epoch, &current_fence) {
            return Err(Error::Fenced);
        }
        let token = generation.tracker.token();
        Ok(OwnerGenerationGuard {
            gate: self.clone(),
            generation: generation.clone(),
            acquired_fence: current_fence,
            _token: token,
        })
    }

    /// Transition `Active { epoch }` to `PreparingHandoff { epoch }` (or
    /// remain idempotently in `PreparingHandoff { epoch }`), closing and
    /// cancelling the active generation so callers can drain all outstanding
    /// guards before yielding ownership.
    pub(crate) fn begin_preparing_handoff(&self) -> Result<(u64, Option<Arc<OwnerGeneration>>)> {
        let mut state = self.state.lock().expect("management owner lifecycle");
        match state.lifecycle {
            OwnerLifecycle::Active { epoch } => {
                state.lifecycle = OwnerLifecycle::PreparingHandoff { epoch };
                let draining = state.generation.take();
                if let Some(generation) = &draining {
                    generation.close_and_cancel();
                }
                Ok((epoch, draining))
            }
            OwnerLifecycle::PreparingHandoff { epoch } => {
                let draining = state.generation.take();
                if let Some(generation) = &draining {
                    generation.close_and_cancel();
                }
                Ok((epoch, draining))
            }
            OwnerLifecycle::Standby | OwnerLifecycle::Demoted => Err(Error::Fenced),
        }
    }

    /// Transition to `Demoted`, closing and returning any active generation
    /// so callers can drain all outstanding guards.
    pub(crate) fn transition_to_demoted(&self) -> Option<Arc<OwnerGeneration>> {
        let mut state = self.state.lock().expect("management owner lifecycle");
        state.lifecycle = OwnerLifecycle::Demoted;
        let draining = state.generation.take();
        if let Some(generation) = &draining {
            generation.close_and_cancel();
        }
        draining
    }

    /// Activate a fresh generation at `epoch`, closing and returning any prior
    /// generation so callers can drain it before enabling new work.
    pub(crate) fn activate(
        &self,
        epoch: u64,
        stop: &CancellationToken,
    ) -> (Option<Arc<OwnerGeneration>>, CancellationToken) {
        let mut state = self.state.lock().expect("management owner lifecycle");
        let prior = state.generation.take();
        if let Some(generation) = &prior {
            generation.close_and_cancel();
        }
        let id = state.next_id;
        state.next_id = state.next_id.saturating_add(1);
        let next = OwnerGeneration::new(id, epoch, stop);
        let cancel = next.cancel_token();
        state.lifecycle = OwnerLifecycle::Active { epoch };
        state.generation = Some(next);
        (prior, cancel)
    }
}

/// Generation-specific RAII guard held across plugin/executor version commits
/// and local `enrichment.sqlite` writes/workers.
pub(crate) struct OwnerGenerationGuard {
    gate: OwnerGenerationGate,
    generation: Arc<OwnerGeneration>,
    acquired_fence: WriterFence,
    _token: TaskTrackerToken,
}

impl OwnerGenerationGuard {
    pub(crate) fn cancel_token(&self) -> CancellationToken {
        self.generation.cancel_token()
    }

    pub(crate) fn acquired_fence(&self) -> &WriterFence {
        &self.acquired_fence
    }

    /// Synchronously verify that this guard's generation is still the live
    /// `Active` generation on `Management` and `writer_fence` still matches
    /// both the guard's epoch and its acquired fence.
    pub(crate) fn verify_local_active(&self, writer_fence: &RwLock<WriterFence>) -> Result<()> {
        let state = self.gate.state.lock().expect("management owner lifecycle");
        let OwnerLifecycle::Active { epoch } = state.lifecycle else {
            return Err(Error::Fenced);
        };
        if epoch != self.generation.epoch {
            return Err(Error::Fenced);
        }
        let Some(current_gen) = state.generation.as_ref() else {
            return Err(Error::Fenced);
        };
        if !Arc::ptr_eq(current_gen, &self.generation)
            || current_gen.id != self.generation.id
            || !self.generation.open.load(Ordering::Acquire)
            || self.generation.cancel.is_cancelled()
        {
            return Err(Error::Fenced);
        }
        let current_fence = writer_fence
            .read()
            .expect("management writer fence")
            .clone();
        if matches!(current_fence, WriterFence::ReadOnly)
            || current_fence != self.acquired_fence
            || !fence_matches_generation_epoch(self.generation.epoch, &current_fence)
        {
            return Err(Error::Fenced);
        }
        Ok(())
    }

    /// Re-verify local active generation, in-memory `WriterFence`, and the
    /// durable database `(writer_epoch, writer_holder_id)` row immediately
    /// before committing external/sidecar state (such as `plugin-versions.json`).
    pub(crate) async fn verify_before_commit(&self, store: &ManagementStore) -> Result<()> {
        self.verify_local_active(&store.writer_fence)?;
        crate::store::verify_sidecar_fence_on(&store.connection, &self.acquired_fence).await?;
        self.verify_local_active(&store.writer_fence)
    }
}

fn fence_matches_generation_epoch(generation_epoch: u64, fence: &WriterFence) -> bool {
    match fence {
        WriterFence::ReadOnly => false,
        WriterFence::Unfenced => generation_epoch == 0,
        WriterFence::Active { epoch, .. } => {
            if generation_epoch == 0 {
                // Non-standby `Management::new` may have its backing store promoted
                // after construction; allow any positive active epoch and bind the
                // guard to that exact `WriterFence` snapshot.
                *epoch > 0
            } else {
                u64::try_from(*epoch).is_ok_and(|e| e == generation_epoch)
            }
        }
    }
}
