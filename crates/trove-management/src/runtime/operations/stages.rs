//! The ingest watch coalesces updates. Log observed boundaries once, never infer
//! successful completion from a target disappearing or a provider lease closing.
use super::JOB_LOG;
use crate::api::{TaskPhase, TaskStageState, TaskUnit};
use buffa::Enumeration;
use std::{collections::BTreeMap, time::Instant};
use uuid::Uuid;
use weft_ingest::{ProgressOutcome, ProgressSnapshot};

// Like the ingest timer ledger, bound pending summaries even when a slow
// observer misses the end of one member of a multi-target publication.
const MAX_PENDING_SUMMARIES: usize = 256;

#[derive(Default)]
pub(in crate::runtime) struct StageLog {
    // Download slots are independent of Discover, Publish and Cleanup summaries.
    slots: BTreeMap<(Option<String>, Option<i32>), Stage>,
}

struct Stage {
    id: Uuid,
    attempt: Option<u64>,
    phase: TaskPhase,
    instance: Option<(u64, Option<u64>)>,
    started: Option<Instant>,
    initial_ms: u64,
    elapsed_ms: Option<u64>,
    received: Option<u64>,
    source: Option<u64>,
    closed: bool,
    sequence: u64,
}

impl Stage {
    fn emit(&self, target: Option<&str>, state: &'static str, duration_ms: Option<u64>) {
        let target = target.filter(|key| crate::runtime::valid_target_key(key));
        let _ = JOB_LOG.try_with(|job| {
            tracing::info!(
                target: "trove::management",
                event = "job.stage",
                job_id = %job.job_id,
                provider_id = %job.provider_id,
                subscription_id = job.subscription_id.as_deref(),
                attempt = self.attempt,
                target_key = target,
                phase = self.phase as i32,
                stage_id = %self.id,
                stage_state = state,
                duration_ms,
                received_bytes = self.received,
                source_download_bytes = self.closed.then_some(self.source).flatten(),
            );
        });
    }

    fn close(&mut self, target: Option<&str>, state: &'static str, elapsed_ms: Option<u64>) {
        if self.closed {
            return;
        }
        self.closed = true;
        let duration = elapsed_ms.or_else(|| {
            self.started.map(|start| {
                self.initial_ms
                    .saturating_add(start.elapsed().as_millis() as u64)
                    .max(self.elapsed_ms.unwrap_or_default())
            })
        });
        self.emit(target, state, duration);
    }
}

struct Sample<'a> {
    target: Option<&'a str>,
    phase: i32,
    state: i32,
    elapsed_ms: Option<u64>,
    received: Option<u64>,
    source: Option<u64>,
}

impl StageLog {
    pub(in crate::runtime) fn interrupt(&mut self) {
        for ((target, _), mut stage) in std::mem::take(&mut self.slots) {
            stage.close(target.as_deref(), "interrupted", None);
        }
    }

    pub(in crate::runtime) fn observe(&mut self, input: &ProgressSnapshot) {
        for active in &input.active_targets {
            self.sample(
                input,
                Sample {
                    target: Some(&active.target_key),
                    phase: active.phase.to_i32(),
                    state: active.stage_state.to_i32(),
                    elapsed_ms: Some(active.duration_ms),
                    received: Some(active.received_bytes),
                    source: (active.unit.to_i32() == TaskUnit::Bytes as i32)
                        .then_some(active.completed),
                },
            );
        }
        for summary in [
            &input.discover_stage,
            &input.publish_stage,
            &input.cleanup_stage,
        ]
        .into_iter()
        .flatten()
        {
            self.sample(
                input,
                Sample {
                    target: summary.target_key.as_deref(),
                    phase: summary.phase.to_i32(),
                    state: summary.stage_state.to_i32(),
                    elapsed_ms: Some(summary.duration_ms),
                    received: None,
                    source: None,
                },
            );
        }
        // The focused stage mirrors an active slot or summary when present.
        // Report it separately only for root and non-slot work.
        if input.active_targets.is_empty()
            && let Some(stage) = &input.stage
            && !matches!(
                TaskPhase::from_i32(stage.phase.to_i32()),
                Some(TaskPhase::Discover | TaskPhase::Publish | TaskPhase::Cleanup)
            )
        {
            self.sample(
                input,
                Sample {
                    target: input.target_key.as_deref(),
                    phase: stage.phase.to_i32(),
                    state: stage.stage_state.to_i32(),
                    elapsed_ms: None,
                    received: Some(input.received_bytes),
                    source: (stage.unit.to_i32() == TaskUnit::Bytes as i32)
                        .then_some(stage.completed),
                },
            );
        }
        let interrupted = matches!(
            input.outcome,
            ProgressOutcome::Interrupted | ProgressOutcome::Failed(_)
        );
        let terminal = interrupted || matches!(input.outcome, ProgressOutcome::Succeeded);
        self.slots.retain(|(target, summary), stage| {
            if !terminal
                && (stage.sequence == input.sequence
                    || summary.is_some() && !stage.closed && stage.attempt == input.attempt)
            {
                return true;
            }
            stage.close(
                target.as_deref(),
                if interrupted {
                    "interrupted"
                } else {
                    "unobserved"
                },
                None,
            );
            false
        });
        if self.slots.len() > MAX_PENDING_SUMMARIES {
            let mut pending: Vec<_> = self
                .slots
                .iter()
                .filter(|((_, summary), stage)| summary.is_some() && !stage.closed)
                .map(|(key, stage)| (stage.sequence, key.clone()))
                .collect();
            if pending.len() > MAX_PENDING_SUMMARIES {
                pending.sort_unstable();
                let excess = pending.len() - MAX_PENDING_SUMMARIES;
                for (_, key) in pending.into_iter().take(excess) {
                    if let Some(mut old) = self.slots.remove(&key) {
                        old.close(key.0.as_deref(), "unobserved", None);
                    }
                }
            }
        }
    }

    fn sample(&mut self, input: &ProgressSnapshot, sample: Sample<'_>) {
        let (Some(phase), Some(state)) = (
            TaskPhase::from_i32(sample.phase),
            TaskStageState::from_i32(sample.state),
        ) else {
            return;
        };
        if phase == TaskPhase::Unspecified || state == TaskStageState::Unspecified {
            return;
        }
        let summary = matches!(
            phase,
            TaskPhase::Discover | TaskPhase::Publish | TaskPhase::Cleanup
        );
        let key = (
            sample.target.map(str::to_owned),
            summary.then_some(sample.phase),
        );
        let instance = input
            .stage
            .as_ref()
            .filter(|s| {
                input.target_key.as_deref() == sample.target && s.phase.to_i32() == sample.phase
            })
            .map(|s| {
                let lease = input
                    .provider
                    .as_ref()
                    .filter(|p| p.progress.as_ref() == Some(s))
                    .and_then(|p| p.invocation.as_ref())
                    .map(|i| i.lease_id);
                (s.stage_instance, lease)
            })
            // Local display sequence numbers restart when focus changes between
            // members of one batch. The summary timer is scoped to phase + target.
            .filter(|(_, lease)| !summary || lease.is_some());
        let running = state == TaskStageState::Running;
        if let Some(previous) = self.slots.get_mut(&key)
            && (previous.phase != phase
                || previous.attempt != input.attempt
                || previous.instance.zip(instance).is_some_and(
                    |((old, old_lease), (new, new_lease))| {
                        old != new || old_lease.zip(new_lease).is_some_and(|(a, b)| a != b)
                    },
                )
                || running
                    && (previous.closed
                        || previous
                            .source
                            .zip(sample.source)
                            .is_some_and(|(a, b)| a > b)
                        || previous
                            .elapsed_ms
                            .zip(sample.elapsed_ms)
                            .is_some_and(|(a, b)| a > b)))
        {
            previous.close(sample.target, "superseded", None);
            self.slots.remove(&key);
        }
        let new = !self.slots.contains_key(&key);
        let stage = self.slots.entry(key).or_insert_with(|| Stage {
            id: Uuid::now_v7(),
            attempt: input.attempt,
            phase,
            instance,
            started: running.then(Instant::now),
            initial_ms: sample.elapsed_ms.unwrap_or_default(),
            elapsed_ms: sample.elapsed_ms,
            received: sample.received,
            source: None,
            closed: false,
            sequence: input.sequence,
        });
        stage.sequence = input.sequence;
        if instance.is_some_and(|(_, lease)| lease.is_some()) || stage.instance.is_none() {
            stage.instance = instance;
        }
        stage.elapsed_ms = sample.elapsed_ms.or(stage.elapsed_ms);
        stage.received = sample.received;
        if phase == TaskPhase::SourceDownload && state != TaskStageState::Reused {
            stage.source = sample.source;
        }
        match state {
            TaskStageState::Running if new => stage.emit(sample.target, "active", None),
            TaskStageState::Finished => stage.close(sample.target, "completed", sample.elapsed_ms),
            TaskStageState::Reused => {
                stage.source = None;
                stage.close(sample.target, "reused", sample.elapsed_ms);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        api::HostLogFilter,
        runtime::operations::{JobLog, LogIndex},
    };
    use weft_ingest::{
        ActiveTargetProgress, ProgressPhase, ProgressStageState, ProgressTotalKind, ProgressUnit,
        StageSummary,
    };

    #[tokio::test]
    async fn simultaneous_targets_and_interleaved_publications_have_one_closing_record_each() {
        let dir = tempfile::tempdir().unwrap();
        let logging = weft_host_logging::Logging::open(dir.path(), "info").unwrap();
        let job_id = Uuid::now_v7().to_string();
        let scope = JobLog {
            job_id: job_id.clone(),
            provider_id: "provider.fixture".into(),
            subscription_id: None,
            diagnostics: None,
        };
        let a = "a".repeat(64);
        let b = "b".repeat(64);
        let mut snapshot =
            ProgressSnapshot::unobserved(crate::store::job_key(&job_id).unwrap(), "node".into());
        snapshot.attempt = Some(2);
        snapshot.outcome = ProgressOutcome::Running;
        snapshot.active_targets = [&a, &b]
            .into_iter()
            .map(|key| ActiveTargetProgress {
                target_key: key.clone(),
                phase: ProgressPhase::SourceDownload,
                unit: ProgressUnit::Bytes,
                total_kind: ProgressTotalKind::Unknown,
                stage_state: ProgressStageState::Running,
                completed: 3,
                total: None,
                received_bytes: 1,
                received_total: None,
                duration_ms: 0,
            })
            .collect();
        JOB_LOG
            .scope(scope, async {
                tracing::dispatcher::with_default(&logging.dispatch(), || {
                    let mut log = StageLog::default();
                    log.observe(&snapshot);
                    snapshot.sequence += 1;
                    snapshot.active_targets[0].completed = 11;
                    snapshot.active_targets[0].duration_ms = 25;
                    snapshot.active_targets[0].stage_state = ProgressStageState::Finished;
                    snapshot.active_targets[1].stage_state = ProgressStageState::Reused;
                    log.observe(&snapshot);
                    snapshot.active_targets.clear();
                    for (target, state, duration_ms) in [
                        (&a, ProgressStageState::Running, 0),
                        (&b, ProgressStageState::Running, 0),
                        (&a, ProgressStageState::Finished, 70),
                        (&b, ProgressStageState::Finished, 85),
                    ] {
                        snapshot.sequence += 1;
                        snapshot.target_key = Some(target.clone());
                        snapshot.stage = Some(weft_plugin_sdk::Progress {
                            stage_instance: snapshot.sequence,
                            phase: ProgressPhase::Publish.into(),
                            stage_state: state.into(),
                            ..Default::default()
                        });
                        snapshot.publish_stage = Some(StageSummary {
                            target_key: Some(target.clone()),
                            phase: ProgressPhase::Publish,
                            stage_state: state,
                            completed: 0,
                            total: None,
                            duration_ms,
                        });
                        log.observe(&snapshot);
                    }
                    snapshot.sequence += 1;
                    snapshot.outcome = ProgressOutcome::Succeeded;
                    log.observe(&snapshot);
                })
            })
            .await;
        logging.close().await.unwrap();
        let entries = LogIndex::default()
            .read_tail(
                dir.path(),
                &HostLogFilter {
                    job_id: Some(job_id),
                    ..Default::default()
                },
                128,
                &Default::default(),
                &Default::default(),
            )
            .unwrap();
        assert_eq!(entries.len(), 8);
        for (target, phase, state, bytes, ms) in [
            (&a, TaskPhase::SourceDownload, "completed", Some(11), 25),
            (&b, TaskPhase::SourceDownload, "reused", None, 0),
            (&a, TaskPhase::Publish, "completed", None, 70),
            (&b, TaskPhase::Publish, "completed", None, 85),
        ] {
            let pair: Vec<_> = entries
                .iter()
                .filter(|e| e.target_key.as_ref() == Some(target) && e.phase == Some(phase.into()))
                .collect();
            assert_eq!(pair.len(), 2);
            assert!(pair[0].stage_id.is_some());
            assert_eq!(pair[0].stage_id, pair[1].stage_id);
            assert_eq!(pair[0].stage_state.as_deref(), Some("active"));
            assert_eq!(pair[0].duration_ms, None);
            assert_eq!(pair[1].stage_state.as_deref(), Some(state));
            assert_eq!(pair[1].duration_ms, Some(ms));
            assert_eq!(pair[1].source_download_bytes, bytes);
        }
    }
}
