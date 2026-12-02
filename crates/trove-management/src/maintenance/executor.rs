use super::{
    history::{Checkpoint, Frozen},
    inspect,
    state::ActiveRun,
    *,
};
use crate::{Failure, Management, recently_deleted::reclamation::ReclamationState, runtime::owned};
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken as HostStop;
use weft_core::{
    CancellationToken,
    files::{FileError, FileStore},
};

type Inputs = BTreeMap<(Uuid, String), Arc<Frozen>>;
type StepOutput = (Progress, Vec<ReportEntry>, Option<Checkpoint>);
const TICK: Duration = Duration::from_millis(200);
const PRESSURE_SAMPLE: Duration = Duration::from_millis(25);

impl Management {
    pub(crate) fn start_maintenance(self: &Arc<Self>) {
        let owner = Arc::downgrade(self);
        let stop = self.stop.clone();
        let task = owned(
            async move {
                let mut inputs = Inputs::new();
                let mut tick = tokio::time::interval(TICK);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! { biased;
                        _ = stop.cancelled() => break,
                        _ = tick.tick() => {},
                    }
                    let Some(owner) = owner.upgrade() else {
                        break;
                    };
                    if let Err(error) = Box::pin(owner.maintenance_tick(&stop, &mut inputs)).await
                        && !stop.is_cancelled()
                    {
                        Failure::record(error, "maintenance_tick");
                    }
                }
                Ok(())
            },
            "maintenance",
            &self.logging,
            self.first_failure.clone(),
        );
        let _ = self.maintenance_task.set(task);
    }

    pub async fn maintenance(&self, command: Command) -> Result<Reply> {
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let now = now()?;
        match command {
            Command::PutPlan {
                plan,
                expected_revision,
            } => self
                .store
                .save_maintenance(plan, expected_revision, now)
                .await
                .map(Reply::Plan),
            Command::GetPlan { id } => self.store.get_maintenance_plan(id).await.map(Reply::Plan),
            Command::Trigger {
                id,
                expected_revision,
            } => self
                .store
                .trigger_maintenance(id, expected_revision, now)
                .await
                .map(Reply::Run),
            Command::GetRun { run_id } => {
                Ok(self.observe_run(self.store.maintenance_run(run_id).await?))
            }
            Command::LatestRun { id } => {
                Ok(self.observe_run(self.store.latest_maintenance_run(id).await?))
            }
            Command::GetReclamation { trash_id } => self
                .store
                .reclamation_receipt(&trash_id.to_string())
                .await
                .map(Reply::Reclamation),
            Command::GetReplicaReclamation {
                authority,
                trash_id,
            } => self
                .store
                .replica_reclamation_receipt(&authority, &trash_id.to_string())
                .await
                .map(Reply::ReplicaReclamation),
            Command::Report {
                run_id,
                after,
                limit,
            } => self
                .store
                .maintenance_report(run_id, after, limit)
                .await
                .map(Reply::Report),
            Command::Cancel { run_id } => {
                let mut run = self.store.request_maintenance_cancel(run_id).await?;
                if let Some((_, cancel)) = self
                    .maintenance_io
                    .lock()
                    .expect("maintenance I/O")
                    .as_ref()
                    .filter(|(id, _)| *id == run_id)
                {
                    cancel.cancel();
                }
                let mut tick = tokio::time::interval(PRESSURE_SAMPLE);
                loop {
                    if run.state.terminal() && !self.maintenance_io_active(run_id) {
                        return Ok(Reply::Run(run));
                    }
                    tokio::select! { biased;
                        _ = self.stop.cancelled() => return Err(Error::Closed),
                        _ = tick.tick() => {},
                    }
                    run = self.store.maintenance_run(run_id).await?;
                }
            }
        }
    }

    fn observe_run(&self, mut run: Run) -> Reply {
        run.active_io = self.maintenance_io_active(run.id);
        Reply::Run(run)
    }

    fn maintenance_io_active(&self, run_id: Uuid) -> bool {
        self.maintenance_io
            .lock()
            .expect("maintenance I/O")
            .as_ref()
            .is_some_and(|(id, _)| *id == run_id)
    }

    async fn maintenance_tick(&self, stop: &HostStop, inputs: &mut Inputs) -> Result<()> {
        self.store.admit_due_maintenance(now()?).await?;
        let mut after = String::new();
        loop {
            let candidates = self.store.maintenance_candidates(&after).await?;
            if candidates.is_empty() {
                break;
            }
            for run in candidates {
                after = run.row.id.clone();
                if Box::pin(self.maintenance_one(run, stop, inputs)).await? {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    async fn maintenance_one(
        &self,
        run: ActiveRun,
        stop: &HostStop,
        inputs: &mut Inputs,
    ) -> Result<bool> {
        let mut next = run.progress.clone();
        let now_ms = now()?;
        if run.row.cancel_requested {
            next.state = RunState::Cancelled;
            next.waiting = None;
            inputs.retain(|(id, _), _| *id != next.id);
            return self
                .store
                .advance_maintenance(run, next, Vec::new(), now_ms)
                .await
                .map(|()| false);
        }
        let plan = self.store.get_maintenance_plan(next.plan_id).await?;
        if plan.revision != next.revision {
            next.state = RunState::InputChanged;
            next.waiting = None;
            next.error = Some("plan_revision_changed".into());
            inputs.retain(|(id, _), _| *id != next.id);
            return self
                .store
                .advance_maintenance(run, next, Vec::new(), now_ms)
                .await
                .map(|()| false);
        }
        let Some(index) = next.steps.iter().position(|step| !step.completed) else {
            next.state = RunState::Succeeded;
            next.waiting = None;
            next.current_step = None;
            return self
                .store
                .advance_maintenance(run, next, Vec::new(), now_ms)
                .await
                .map(|()| false);
        };
        let managed = self
            .store
            .maintenance_owner()
            .ok()
            .and_then(|owner| owner.files().ok());
        let files = managed.as_ref().map(|files| files.store());
        let wait = if !run.plan.window.contains(now_ms) {
            Some(Wait::OutsideWindow)
        } else if self.ingest.active_attempts() != 0
            || managed
                .as_ref()
                .is_some_and(|files| files.queued_work() != 0)
        {
            Some(Wait::Foreground)
        } else if let Some(files) = &files {
            let state = files.activity();
            if state.active != 0 {
                Some(Wait::Foreground)
            } else if state.changed_at.elapsed()
                < Duration::from_secs(u64::from(run.plan.idle_secs))
            {
                Some(Wait::Settling)
            } else {
                let files = files.clone();
                let disk = tokio::task::spawn_blocking(move || {
                    files.verify_root().ok()?;
                    rustix::fs::statvfs(files.root()).ok()
                })
                .await?;
                match disk {
                    Some(disk)
                        if disk.f_bavail.saturating_mul(disk.f_frsize)
                            >= run.plan.minimum_free_bytes =>
                    {
                        None
                    }
                    Some(_) => Some(Wait::LowSpace),
                    None => Some(Wait::ObservationUnavailable),
                }
            }
        } else {
            Some(Wait::ObservationUnavailable)
        };
        if let Some(wait) = wait {
            if next.state != RunState::Waiting || next.waiting != Some(wait) {
                next.state = RunState::Waiting;
                next.waiting = Some(wait);
                self.store
                    .advance_maintenance(run, next, Vec::new(), now_ms)
                    .await?;
            }
            return Ok(false);
        }
        let files = files.ok_or(Error::Closed)?;
        let step = &run.plan.steps[index];
        if !step.depends_on.iter().all(|id| {
            next.steps
                .iter()
                .any(|step| step.id == *id && step.completed)
        }) {
            return Err(Error::Schema);
        }
        if next.state != RunState::Running || next.current_step.as_deref() != Some(&step.id) {
            next.state = RunState::Running;
            next.waiting = None;
            next.current_step = Some(step.id.clone());
            self.store
                .advance_maintenance(run, next, Vec::new(), now_ms)
                .await?;
            return Ok(true);
        }
        let mut entries = Vec::new();
        let mut checkpoint = None;
        let original = next.steps[index].clone();
        let mut timing = RunMetrics::default();
        let outcome = Box::pin(self.maintenance_step(
            &run.plan,
            &next,
            index,
            files,
            stop,
            inputs,
            &mut timing,
        ))
        .await;
        next.metrics.io_micros = next.metrics.io_micros.saturating_add(timing.io_micros);
        next.metrics.yielded_batches = next
            .metrics
            .yielded_batches
            .saturating_add(timing.yielded_batches);
        next.metrics.max_yield_micros = next.metrics.max_yield_micros.max(timing.max_yield_micros);
        match outcome {
            Ok((progress, findings, history_checkpoint)) => {
                next.steps[index] = progress;
                entries = findings;
                checkpoint = history_checkpoint;
            }
            Err(StepError::Wait(wait)) => {
                next.steps[index] = original;
                next.state = RunState::Waiting;
                next.waiting = Some(wait);
            }
            Err(StepError::Changed) => {
                next.state = RunState::InputChanged;
                next.error = Some("input_changed".into());
            }
            Err(StepError::Failed(code)) => {
                next.state = RunState::Failed;
                next.error = Some(code);
            }
        }
        next.steps[index].io_micros = next.steps[index].io_micros.saturating_add(timing.io_micros);
        if next.steps[index].failed != 0 {
            next.state = RunState::Failed;
            next.error = Some("history_object_failed".into());
        }
        if next.state.terminal() || next.steps[index].completed {
            inputs.remove(&(next.id, step.id.clone()));
        }
        let _checkpoint_io = checkpoint
            .as_ref()
            .map(|_| self.occupy_maintenance_io(next.id, CancellationToken::new()))
            .transpose()?;
        self.store
            .advance_maintenance(run, next, entries, now()?)
            .await?;
        if let Some(checkpoint) = checkpoint {
            tokio::task::spawn_blocking(move || checkpoint.publish())
                .await?
                .map_err(|error| match error {
                    FileError::Io(error) => error.into(),
                    _ => Error::Evidence("history shared cursor publication refused"),
                })?;
        }
        Ok(true)
    }

    async fn maintenance_step(
        &self,
        plan: &Plan,
        run: &Run,
        index: usize,
        files: FileStore,
        stop: &HostStop,
        inputs: &mut Inputs,
        timing: &mut RunMetrics,
    ) -> std::result::Result<StepOutput, StepError> {
        let mut progress = run.steps[index].clone();
        match &plan.steps[index].action {
            Operation::ReclaimExpired => {
                let cutoff = match progress.input.as_deref() {
                    Some(value) => value.parse::<i64>().map_err(|_| Error::Schema)?,
                    None => {
                        let now = now()?;
                        self.store
                            .expire_reclamation_scope(&plan.workspace_id, now)
                            .await?;
                        progress.input = Some(now.to_string());
                        now
                    }
                };
                let Some(candidate) = self
                    .store
                    .next_reclamation(&plan.workspace_id, &progress.cursor, cutoff, run.id)
                    .await?
                else {
                    progress.completed = true;
                    return Ok((progress, Vec::new(), None));
                };
                let store = files.clone();
                let id = candidate.id().to_string();
                let receipt = Box::pin(self.run_work(
                    run.id,
                    &files,
                    plan,
                    stop,
                    timing,
                    |cancel| async move {
                        Box::pin(self.store.reclaim_expired(
                            &self.platform,
                            store,
                            candidate,
                            cancel,
                            run.id,
                        ))
                        .await?
                        .ok_or(StepError::Wait(Wait::CasBusy))
                    },
                ))
                .await?;
                progress.cursor = id.clone();
                progress.processed += 1;
                let finding = match receipt.state {
                    ReclamationState::Released => {
                        progress.reclaimed += 1;
                        progress.bytes = progress.bytes.saturating_add(receipt.logical_bytes());
                        Finding::Reclaimed
                    }
                    ReclamationState::AlreadyAbsent => {
                        progress.already_absent += 1;
                        Finding::AlreadyAbsent
                    }
                    ReclamationState::Prepared | ReclamationState::Retained => {
                        progress.retained += 1;
                        Finding::ReclamationRetained
                    }
                };
                let entry = ReportEntry {
                    key: format!("{}/expired/{id}", progress.id),
                    step: progress.id.clone(),
                    hash: receipt.hash,
                    size: Some(receipt.size),
                    finding,
                    input: receipt.deletion_revision.to_string(),
                    reason: receipt.reason.map(|reason| reason.code().into()),
                };
                Ok((progress, vec![entry], None))
            }
            Operation::InspectCas => {
                let library = self.store.library(&plan.workspace_id)?;
                let input = version(&library).await?;
                if progress
                    .input
                    .as_ref()
                    .is_some_and(|stored| stored != &input)
                {
                    return Err(StepError::Changed);
                }
                progress.input = Some(input.clone());
                let (mut objects, cursor, exhausted) = if progress.phase == 0 {
                    Box::pin(inspect::references(&library, progress.cursor.clone())).await?
                } else {
                    let root = files.root().to_owned();
                    let after = progress.cursor.clone();
                    self.run_io(run.id, &files, plan, stop, timing, move |cancel| {
                        inspect::physical(&root, &after, cancel).map_err(|error| match error {
                            Error::Closed if cancel.is_cancelled() => {
                                StepError::Wait(Wait::CasBusy)
                            }
                            error => error.into(),
                        })
                    })
                    .await?
                };
                if progress.phase != 0 {
                    for object in &mut objects {
                        object.referenced =
                            Box::pin(self.store.is_referenced(&object.hash)).await?;
                    }
                }
                let offset = progress.page_offset as usize;
                if offset > objects.len() {
                    return Err(Error::Schema.into());
                }
                objects.drain(..offset);
                let total = objects.len() as u32;
                let worker = files.clone();
                let worker_input = input.clone();
                let (mut progress, verified) = self
                    .run_io(run.id, &files, plan, stop, timing, move |cancel| {
                        let verified = inspect::verify(
                            &worker,
                            objects,
                            &mut progress,
                            &worker_input,
                            cancel,
                        )?;
                        Ok((progress, verified.ok_or(StepError::Wait(Wait::CasBusy))?))
                    })
                    .await?;
                if version(&library).await? != input {
                    return Err(StepError::Changed);
                }
                if verified.checked != total {
                    if progress.phase == 0 {
                        progress.page_offset += verified.checked;
                    } else {
                        progress.cursor = verified.last_hash.ok_or(Error::Schema)?;
                    }
                } else {
                    progress.page_offset = 0;
                    progress.cursor = cursor;
                    if exhausted && progress.phase == 0 {
                        progress.phase = 1;
                        progress.cursor.clear();
                    } else if exhausted {
                        progress.completed = true;
                    }
                }
                Ok((progress, verified.entries, None))
            }
            operation @ Operation::AdoptHistory { sha256, .. } => {
                let key = (run.id, progress.id.clone());
                let handle = if let Some(handle) = inputs.get(&key) {
                    handle.clone()
                } else {
                    let operation = operation.clone();
                    let frozen = self
                        .run_io(run.id, &files, plan, stop, timing, move |cancel| {
                            Frozen::verify(&operation, cancel).map_err(StepError::from_file)
                        })
                        .await?;
                    let handle = Arc::new(frozen);
                    inputs.insert(key, handle.clone());
                    handle
                };
                progress.input = Some(sha256.clone());
                let store = files.clone();
                let input = sha256.clone();
                let result = self
                    .run_io(run.id, &files, plan, stop, timing, move |cancel| {
                        handle
                            .advance(&store, &input, progress, cancel)
                            .map_err(StepError::from_file)
                    })
                    .await?;
                Ok((result.progress, result.entries, result.checkpoint))
            }
        }
    }

    async fn run_io<T: Send + 'static>(
        &self,
        id: Uuid,
        files: &FileStore,
        plan: &Plan,
        stop: &HostStop,
        timing: &mut RunMetrics,
        call: impl FnOnce(&CancellationToken) -> std::result::Result<T, StepError> + Send + 'static,
    ) -> std::result::Result<T, StepError> {
        let store = files.clone();
        self.run_work(id, files, plan, stop, timing, move |token| async move {
            tokio::task::spawn_blocking(move || {
                store
                    .verify_root()
                    .map_err(|_| StepError::Wait(Wait::ObservationUnavailable))?;
                call(&token)
            })
            .await
            .map_err(Error::from)?
        })
        .await
    }

    async fn run_work<T, F>(
        &self,
        id: Uuid,
        files: &FileStore,
        plan: &Plan,
        stop: &HostStop,
        timing: &mut RunMetrics,
        call: impl FnOnce(CancellationToken) -> F,
    ) -> std::result::Result<T, StepError>
    where
        F: Future<Output = std::result::Result<T, StepError>>,
    {
        let snapshot = files.activity();
        let managed = self
            .store
            .maintenance_owner()
            .ok()
            .and_then(|owner| owner.files().ok())
            .ok_or(StepError::Wait(Wait::ObservationUnavailable))?;
        if snapshot.active != 0 || self.ingest.active_attempts() != 0 || managed.queued_work() != 0
        {
            return Err(StepError::Wait(Wait::Foreground));
        }
        if snapshot.changed_at.elapsed() < Duration::from_secs(u64::from(plan.idle_secs)) {
            return Err(StepError::Wait(Wait::Settling));
        }
        if !plan.window.contains(now()?) {
            return Err(StepError::Wait(Wait::OutsideWindow));
        }
        let token = CancellationToken::new();
        let _clear = self.occupy_maintenance_io(id, token.clone())?;
        if stop.is_cancelled() || self.store.maintenance_cancel_requested(id).await? {
            return Err(StepError::Wait(Wait::ObservationUnavailable));
        }
        let started = Instant::now();
        let mut worker = Box::pin(call(token.clone()));
        let mut tick = tokio::time::interval(PRESSURE_SAMPLE);
        let mut preempt = None;
        let mut stopping = false;
        loop {
            tokio::select! { biased;
                result = &mut worker => {
                    timing.io_micros = timing.io_micros.saturating_add(micros(started));
                    if let Some((_, detected)) = preempt {
                        timing.yielded_batches += 1;
                        timing.max_yield_micros = timing.max_yield_micros.max(micros(detected));
                    }
                    return match (result, preempt) {
                        (Err(StepError::Wait(_)), Some((wait, _))) => Err(StepError::Wait(wait)),
                        (value, _) => value,
                    };
                }
                _ = stop.cancelled(), if !stopping => { token.cancel(); stopping = true; }
                activity = files.activity_changed_since(snapshot.generation), if !token.is_cancelled() => {
                    preempt = Some((Wait::Foreground, activity.changed_at.max(started)));
                    token.cancel();
                }
                _ = tick.tick(), if !token.is_cancelled() => {
                    let activity = files.activity();
                    let reason = if activity.generation != snapshot.generation {
                        Some((Wait::Foreground, activity.changed_at.max(started)))
                    } else if activity.active != 0 || self.ingest.active_attempts() != 0 || managed.queued_work() != 0 {
                        Some((Wait::Foreground, Instant::now()))
                    } else if now().is_ok_and(|now| !plan.window.contains(now)) {
                        Some((Wait::OutsideWindow, Instant::now()))
                    } else { None };
                    if reason.is_some() { preempt = reason; token.cancel(); }
                }
            }
        }
    }

    fn occupy_maintenance_io(&self, id: Uuid, token: CancellationToken) -> Result<ClearIo<'_>> {
        let mut slot = self.maintenance_io.lock().expect("maintenance I/O");
        if slot.is_some() {
            return Err(Error::Conflict);
        }
        *slot = Some((id, token));
        Ok(ClearIo(&self.maintenance_io))
    }
}

struct ClearIo<'a>(&'a Mutex<Option<(Uuid, CancellationToken)>>);

impl Drop for ClearIo<'_> {
    fn drop(&mut self) {
        self.0.lock().expect("maintenance I/O").take();
    }
}

fn micros(started: Instant) -> u64 {
    started.elapsed().as_micros().min(u128::from(u64::MAX)) as u64
}

enum StepError {
    Wait(Wait),
    Changed,
    Failed(String),
}

impl From<Error> for StepError {
    fn from(error: Error) -> Self {
        Self::Failed(error.code().as_str().to_owned())
    }
}

impl StepError {
    fn from_file(error: FileError) -> Self {
        match error {
            FileError::Busy | FileError::Cancelled => Self::Wait(Wait::CasBusy),
            FileError::Integrity(_) => Self::Changed,
            _ => Self::Failed("history_input_error".into()),
        }
    }
}

async fn version(library: &trove_core::library::Library) -> Result<String> {
    let state = library
        .state()
        .await
        .map_err(|error| Error::Catalog(Arc::new(error)))?;
    let mut hash = blake3::Hasher::new();
    serde_json::to_writer(
        &mut hash,
        &(state.epoch, state.change_head, state.applied_version),
    )
    .map_err(|_| Error::Schema)?;
    Ok(hash.finalize().to_hex().to_string())
}

fn now() -> Result<i64> {
    crate::external::facts::now_ms()
}
