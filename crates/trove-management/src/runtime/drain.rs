//! A drain fences new work at the same mutex that owns executions. Existing
//! workers retain their original cancellation sources until the host closes.
use super::*;
use tokio::time::{Instant, timeout_at};

#[derive(Debug, serde::Serialize)]
pub struct DrainStatus {
    pub token: String,
    pub remaining_ms: u64,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub renewed: bool,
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
    interval: Duration,
    cancelled: CancellationToken,
}

enum Action {
    Observe,
    Renew,
    Resume,
    Seal,
}

impl Lease {
    fn live(&self, now: Instant) -> bool {
        !self.cancelled.is_cancelled() && now < self.deadline
    }
}

impl Admission {
    pub(crate) fn require_open(&self) -> Result<()> {
        if self.closed {
            Err(Error::Closed)
        } else if self.paused
            || self
                .drain
                .as_ref()
                .is_some_and(|lease| lease.live(Instant::now()))
        {
            Err(Error::Conflict)
        } else {
            Ok(())
        }
    }

    fn lease(&mut self, token: &str, now: Instant) -> Result<&mut Lease> {
        if self.closed {
            return Err(Error::Closed);
        }
        if self.paused {
            return Err(Error::Conflict);
        }
        self.drain
            .as_mut()
            .filter(|lease| lease.token == token && lease.live(now))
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
        // Neither a cancelled first snapshot nor a later ownership epoch may
        // inherit a live fence. Dropping the guard only cancels this child.
        let cancelled = self.owner_epoch_token().child_token();
        let rollback = cancelled.clone().drop_guard();
        let interval = Duration::from_millis(timeout_ms);
        {
            let mut admission = self.admission.lock().expect("management admission");
            admission.require_open()?;
            admission.drain = Some(Lease {
                token: token.clone(),
                deadline: Instant::now() + interval,
                interval,
                cancelled,
            });
        }
        let status = self.drain_status(token).await?;
        rollback.disarm();
        Ok(status)
    }

    pub async fn drain_status(&self, token: String) -> Result<DrainStatus> {
        self.drain_snapshot(token, Action::Observe).await
    }

    pub async fn renew_drain(&self, token: String) -> Result<DrainStatus> {
        self.drain_snapshot(token, Action::Renew).await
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
            let deadline = admission.lease(&token, Instant::now())?.deadline;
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
        let (counts, queued_imports) = timeout_at(deadline, self.store.drain_counts())
            .await
            .map_err(|_| Error::Conflict)??;
        let queued = counts.queued + queued_imports;
        let ingest = self.ingest.active_attempts() as u64;
        let mut admission = self.admission.lock().expect("management admission");
        let active = before
            .max(admission.active())
            .max(ingest)
            .max(counts.active);
        let routes = self.routes_runtime().map_or(0, |runtime| {
            let status = runtime.status();
            let state = status.borrow();
            state.active_leases as u64 + state.queued_leases as u64
        });
        let remaining_ms = if matches!(action, Action::Resume) {
            0
        } else {
            // Validate again after the query, then renew from the same instant.
            // Early heartbeats must not accumulate extra time after owner loss.
            let now = Instant::now();
            let lease = admission.lease(&token, now)?;
            if matches!(action, Action::Renew) {
                // A pending import needs a new NAS scan. Once admitted work
                // settles, only resuming admission can let that scan start.
                if active == 0 && queued_imports != 0 {
                    return Err(Error::Conflict);
                }
                lease.deadline = now + lease.interval;
            }
            (lease.deadline - now).as_nanos().div_ceil(1_000_000) as u64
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
            renewed: matches!(action, Action::Renew),
            active,
            queued,
            routes,
            ready,
        })
    }
}
