//! A drain fences new work at the same mutex that owns executions. Existing
//! workers retain their original cancellation sources until the host closes.
use super::*;
use tokio::time::{Instant, timeout_at};

#[derive(Debug, serde::Serialize)]
pub struct DrainStatus {
    pub token: String,
    pub remaining_ms: u64,
    /// High-water mark across live work, ingest attempts and durable activity.
    /// An in-flight admission may already have produced a queued job.
    pub active: u64,
    pub queued: u64,
    pub routes: u64,
    pub ready: bool,
}

pub(super) struct Lease {
    token: String,
    deadline: Instant,
    abandoned: CancellationToken,
}

enum Action {
    Observe,
    Resume,
    Seal,
}

impl Admission {
    fn live_drain(&self) -> Option<&Lease> {
        self.drain
            .as_ref()
            .filter(|lease| !lease.abandoned.is_cancelled() && Instant::now() < lease.deadline)
    }

    pub(crate) fn require_open(&self) -> Result<()> {
        if self.closed {
            Err(Error::Closed)
        } else if self.paused || self.live_drain().is_some() {
            Err(Error::Conflict)
        } else {
            Ok(())
        }
    }

    fn deadline(&self, token: &str) -> Result<Instant> {
        if self.closed {
            return Err(Error::Closed);
        }
        self.live_drain()
            .filter(|lease| lease.token == token)
            .map(|lease| lease.deadline)
            .ok_or(Error::Conflict)
    }

    fn active(&self) -> u64 {
        let executions = self
            .executions
            .values()
            .filter(|execution| execution.done.completed().is_none())
            .count();
        (self.work.len() + executions + self.retentions.active() + self.external.running()) as u64
    }
}

impl Management {
    /// Admit a host-owned task under the same gate as ingestion and scheduling.
    /// Transfer the token to the actual owner if the observer can detach.
    pub fn admit_work(&self) -> Result<TaskTrackerToken> {
        let admission = self.admission.lock().expect("management admission");
        admission.require_open()?;
        Ok(admission.work.token())
    }

    /// Only for continuations of a previously admitted command and its cleanup.
    pub(crate) fn continue_work(&self) -> Result<TaskTrackerToken> {
        let admission = self.admission.lock().expect("management admission");
        if admission.closed {
            return Err(Error::Closed);
        }
        Ok(admission.work.token())
    }

    pub async fn begin_drain(&self, timeout_ms: u64) -> Result<DrainStatus> {
        if !(1..=900_000).contains(&timeout_ms) {
            return Err(Error::Invalid("drain timeout must be 1..=900000 ms"));
        }
        let token = uuid::Uuid::now_v7().to_string();
        // An interrupted first snapshot must not strand a lease with no owner.
        let abandoned = CancellationToken::new();
        let rollback = abandoned.clone().drop_guard();
        {
            let mut admission = self.admission.lock().expect("management admission");
            admission.require_open()?;
            admission.drain = Some(Lease {
                token: token.clone(),
                deadline: Instant::now() + Duration::from_millis(timeout_ms),
                abandoned,
            });
        }
        let status = self.drain_status(token).await?;
        rollback.disarm();
        Ok(status)
    }

    pub async fn drain_status(&self, token: String) -> Result<DrainStatus> {
        self.drain_snapshot(token, Action::Observe).await
    }

    pub async fn resume_drain(&self, token: String) -> Result<DrainStatus> {
        self.drain_snapshot(token, Action::Resume).await
    }

    pub async fn seal_drain(&self, token: String) -> Result<DrainStatus> {
        self.drain_snapshot(token, Action::Seal).await
    }

    async fn drain_snapshot(&self, token: String, action: Action) -> Result<DrainStatus> {
        // A pre-fence admission can commit a queued row and release its token
        // during the query. In that case require a fresh, quiescent sample.
        let (deadline, before) = {
            let mut admission = self.admission.lock().expect("management admission");
            let deadline = admission.deadline(&token)?;
            // Resumption cannot depend on a successful database query or a
            // connected caller. Never clear a later operator's lease on return.
            if matches!(action, Action::Resume) {
                admission.drain = None;
            }
            (deadline, admission.active())
        };
        if matches!(action, Action::Resume) {
            self.wake_subscription_scheduler();
            self.store.inventory_wake.notify_one();
        }
        let (running, queued) = timeout_at(deadline, self.store.drain_counts())
            .await
            .map_err(|_| Error::Conflict)??;
        let ingest = self.ingest.active_attempts() as u64;
        let mut admission = self.admission.lock().expect("management admission");
        let active = before.max(admission.active()).max(ingest).max(running);
        let routes = self.routes_runtime().map_or(0, |runtime| {
            let status = runtime.status();
            let state = status.borrow();
            state.active_leases as u64 + state.queued_leases as u64
        });
        let remaining_ms = if matches!(action, Action::Resume) {
            0
        } else {
            let remaining = admission
                .deadline(&token)?
                .saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::Conflict);
            }
            remaining.as_nanos().div_ceil(1_000_000) as u64
        };
        let ready = remaining_ms != 0 && active == 0 && queued == 0 && routes == 0;
        if matches!(action, Action::Seal) {
            if !ready {
                return Err(Error::Conflict);
            }
            // The caller initiates graceful host shutdown only after this commit.
            // Expiry and resume can never undo it.
            admission.closed = true;
            admission.drain = None;
        }
        Ok(DrainStatus {
            token,
            remaining_ms,
            active,
            queued,
            routes,
            ready,
        })
    }
}
