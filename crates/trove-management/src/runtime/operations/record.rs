use crate::{Error, Result, api::*, store};
use buffa::Enumeration;
use serde::Deserialize;
use serde_json::{Map, Value};

pub(super) fn validate(filter: &HostLogFilter) -> Result<()> {
    if filter.since_ms.is_some_and(|ms| ms < 0)
        || filter.until_ms.is_some_and(|ms| ms < 0)
        || matches!((filter.since_ms, filter.until_ms), (Some(start), Some(end)) if start > end)
    {
        return Err(Error::Invalid("invalid log time range"));
    }
    if filter
        .level
        .is_some_and(|level| matches!(level.as_known(), None | Some(LogLevel::Unspecified)))
    {
        return Err(Error::Invalid("invalid log level"));
    }
    if let Some(id) = &filter.provider_id {
        store::node_id(id)?;
    }
    if let Some(id) = &filter.subscription_id {
        store::uuid(id)?;
    }
    if let Some(id) = &filter.job_id
        && !crate::runtime::valid_target_key(id)
    {
        store::uuid(id)?;
    }
    Ok(())
}

pub(super) fn matches(filter: &HostLogFilter, entry: &HostLogEntry) -> bool {
    filter.since_ms.is_none_or(|ms| entry.timestamp_ms >= ms)
        && filter.until_ms.is_none_or(|ms| entry.timestamp_ms <= ms)
        && filter.level.is_none_or(|level| entry.level == level)
        && filter
            .provider_id
            .as_ref()
            .is_none_or(|id| entry.provider_id.as_ref() == Some(id))
        && filter
            .subscription_id
            .as_ref()
            .is_none_or(|id| entry.subscription_id.as_ref() == Some(id))
        && filter
            .job_id
            .as_ref()
            .is_none_or(|id| entry.job_id.as_ref().or(entry.ingest_request_id.as_ref()) == Some(id))
}

// Only compare observations within the returned window. A filtered host sequence
// is sparse by design. An ingest discontinuity can also reflect concurrent dispatch.
pub(super) fn mark_sequence_gaps(entries: &mut [HostLogEntry]) {
    use std::collections::{HashMap, HashSet};
    let mut high_water = HashMap::new();
    let mut seen = HashSet::new();
    for entry in entries {
        let (Some(job), Some(run), Some(sequence)) = (
            entry
                .job_id
                .as_deref()
                .or(entry.ingest_request_id.as_deref()),
            entry.run_id.as_deref(),
            entry.sequence,
        ) else {
            continue;
        };
        let key = (job, run, entry.host_run_id.as_deref());
        if !seen.insert((key, sequence)) {
            entry.sequence_state = Some("duplicate".into());
            continue;
        }
        let previous = high_water.entry(key).or_insert(sequence);
        if sequence < *previous {
            entry.sequence_state = Some("out_of_order".into());
        } else if sequence > previous.saturating_add(1) {
            entry.sequence_state = Some("gap".into());
            entry.sequence_gap = Some(sequence - *previous - 1);
        }
        *previous = (*previous).max(sequence);
    }
}

#[derive(Deserialize)]
struct Record {
    timestamp_ms: i64,
    run_id: Option<String>,
    sequence: Option<u64>,
    monotonic_us: Option<u64>,
    dropped: Option<u64>,
    oversized: Option<u64>,
    io_errors: Option<u64>,
    overwritten_files: Option<u64>,
    redacted_fields: Option<u64>,
    level: String,
    target: String,
    fields: Map<String, Value>,
}

fn trace_id(value: &str) -> bool {
    uuid::Uuid::try_parse(value).is_ok_and(|id| {
        id.get_variant() == uuid::Variant::RFC4122
            && id.get_version_num() == 7
            && id.to_string() == value
    })
}

pub(super) fn project(
    line: &[u8],
    diagnostics: Option<&crate::error::ProviderDiagnostics>,
) -> Result<HostLogEntry> {
    let record: Record = serde_json::from_slice(line).map_err(|_| Error::LogCorrupt)?;
    let level = match record.level.as_str() {
        "TRACE" => LogLevel::Trace,
        "DEBUG" => LogLevel::Debug,
        "INFO" => LogLevel::Info,
        "WARN" => LogLevel::Warn,
        "ERROR" => LogLevel::Error,
        _ => return Err(Error::LogCorrupt),
    };
    let component = match record.target.as_str() {
        "trove::management" => "management",
        "trove::nas" => "nas",
        "trove::host" => "host",
        "weft.file_io" => "file_io",
        "weft.ingest" => "ingest",
        "weft_core::diagnostics" => "platform",
        _ => "other",
    };
    let fields = record.fields;
    let mut entry = HostLogEntry {
        timestamp_ms: record.timestamp_ms,
        host_run_id: record.run_id.filter(|id| trace_id(id)),
        host_sequence: record.sequence,
        monotonic_us: record.monotonic_us,
        dropped: record.dropped,
        oversized: record.oversized,
        io_errors: record.io_errors,
        overwritten_files: record.overwritten_files,
        redacted_fields: record.redacted_fields,
        level: level.into(),
        component: component.to_owned(),
        ..Default::default()
    };
    let number = |field: &str| i32::try_from(fields.get(field)?.as_i64()?).ok();
    let uuid = |field: &str| {
        let value = fields.get(field)?.as_str()?;
        store::uuid(value).ok()?;
        Some(value.to_owned())
    };
    // Unknown targets, messages, error chains and stderr never contribute strings.
    if component == "management" {
        entry.process_session = uuid("process_session");
        entry.diagnostic_label = fields
            .get("diagnostic_label")
            .and_then(Value::as_str)
            .and_then(|label| crate::error::validate_diagnostic_label(label, diagnostics))
            .map(str::to_owned);
        entry.job_id = uuid("job_id");
        entry.subscription_id = uuid("subscription_id");
        entry.error_id = uuid("error_id");
        if entry.error_id.is_some() {
            entry.operation = fields
                .get("operation")
                .and_then(Value::as_str)
                .filter(|op| {
                    matches!(
                        *op,
                        "run_job"
                            | "submit_job"
                            | "get_job"
                            | "list_jobs"
                            | "start_job"
                            | "retry_job"
                            | "repair_projections"
                            | "cancel_job"
                            | "wait_job"
                            | "pause_job"
                            | "resume_job"
                            | "get_job_progress"
                            | "watch_job_progress"
                            | "list_job_results"
                            | "list_job_targets"
                            | "list_mappings"
                            | "index_job_results"
                            | "recover_job"
                            | "retry_job_admission"
                            | "retire_route_attempt"
                            | "persist_job_diagnostic"
                            | "subscription_preview"
                            | "subscription_projection"
                            | "check_subscription"
                            | "compact_subscription"
                            | "record_projection_error"
                            | "subscription_scheduler"
                            | "load_subscription_schedule"
                            | "account_inventory"
                            | "inventory_pull"
                            | "query_logs"
                            | "tail_logs"
                            | "close"
                    )
                })
                .map(str::to_owned);
            entry.cleanup_error_code = number("cleanup_error_code")
                .and_then(TaskErrorCode::from_i32)
                .map(Into::into);
            entry.cleanup_diagnostic_label = fields
                .get("cleanup_diagnostic_label")
                .and_then(Value::as_str)
                .and_then(|label| crate::error::validate_diagnostic_label(label, diagnostics))
                .map(str::to_owned);
            entry.diagnostic_truncated =
                fields.get("diagnostic_truncated").and_then(Value::as_bool);
            entry.observed_bytes = fields.get("observed_bytes").and_then(Value::as_u64);
            entry.limit_bytes = fields.get("limit_bytes").and_then(Value::as_u64);
        }
        if entry.job_id.is_some() {
            match fields.get("event").and_then(Value::as_str) {
                Some("job.sequence" | "job.stage") => {
                    entry.attempt = fields.get("attempt").and_then(Value::as_u64);
                    entry.observation_id = uuid("observation_id");
                    entry.sequence = fields.get("sequence").and_then(Value::as_u64);
                    entry.sequence_gap = fields.get("sequence_gap").and_then(Value::as_u64);
                    entry.sequence_state = fields
                        .get("sequence_state")
                        .and_then(Value::as_str)
                        .filter(|s| matches!(*s, "duplicate" | "out_of_order" | "gap"))
                        .map(str::to_owned);
                }
                Some("schedule.retry") => {
                    entry.retry_decision = fields
                        .get("retry_decision")
                        .and_then(Value::as_str)
                        .filter(|v| {
                            matches!(
                                *v,
                                "network" | "exhausted" | "rate_limited" | "capacity" | "interval"
                            )
                        })
                        .map(str::to_owned);
                    entry.retry_wait_ms = fields.get("retry_wait_ms").and_then(Value::as_u64);
                    entry.retry_attempt = number("retry_attempt").and_then(|n| n.try_into().ok());
                }
                Some("subscription.admit") if entry.subscription_id.is_some() => {
                    entry.manual_command_id = uuid("command_id");
                    entry.verified_siblings =
                        number("verified_siblings").and_then(|n| n.try_into().ok());
                }
                _ => {}
            }
        }
        if entry.job_id.is_some()
            || entry.subscription_id.is_some()
            || entry.diagnostic_label.is_some()
        {
            entry.provider_id = fields
                .get("provider_id")
                .and_then(Value::as_str)
                .filter(|id| store::node_id(id).is_ok())
                .map(str::to_owned);
        }
        // Only a canonical 64-hex target digest may cross the log boundary;
        // filenames, paths, and URLs are always discarded.
        entry.target_key = fields
            .get("target_key")
            .and_then(Value::as_str)
            .filter(|value| crate::runtime::valid_target_key(value))
            .map(str::to_owned);
        entry.stage_state = fields
            .get("stage_state")
            .and_then(Value::as_str)
            .filter(|value| {
                matches!(
                    *value,
                    "active"
                        | "running"
                        | "reused"
                        | "completed"
                        | "finished"
                        | "failed"
                        | "cancelled"
                        | "paused"
                        | "queued"
                        | "superseded"
                        | "interrupted"
                        | "unobserved"
                )
            })
            .map(str::to_owned);
        entry.error_code = number("error_code")
            .and_then(TaskErrorCode::from_i32)
            .map(Into::into);
        entry.phase = number("phase")
            .and_then(TaskPhase::from_i32)
            .map(Into::into);
        if entry.job_id.is_some()
            && fields.get("event").and_then(Value::as_str) == Some("job.stage")
        {
            entry.stage_id = uuid("stage_id");
            entry.sampled_at_ms = fields
                .get("sampled_at_ms")
                .and_then(Value::as_i64)
                .filter(|ms| *ms >= 0);
            entry.observed_duration_ms = fields.get("observed_duration_ms").and_then(Value::as_u64);
            entry.missing_start = fields.get("missing_start").and_then(Value::as_bool);
            entry.missing_end = fields.get("missing_end").and_then(Value::as_bool);
            if entry.phase == Some(TaskPhase::SourceDownload.into())
                && entry.stage_id.is_some()
                && matches!(
                    entry.stage_state.as_deref(),
                    Some("completed" | "superseded" | "interrupted" | "unobserved")
                )
            {
                entry.source_download_bytes =
                    fields.get("source_download_bytes").and_then(Value::as_u64);
            }
        }
        if entry.phase == Some(TaskPhase::Failed.into()) && entry.error_id.is_some() {
            entry.stage_state = Some("failed".into());
        }
    } else if component == "ingest"
        && fields.get("event").and_then(Value::as_str) == Some("ingest.stage")
    {
        // Weft emits a canonical command UUID or a digest for a different kind of key.
        // A digest is never evidence that an unrelated Management UUID was emitted.
        entry.job_id = uuid("job_id");
        entry.run_id = uuid("run_id").filter(|id| trace_id(id));
        entry.stage_id = uuid("stage_id").filter(|id| trace_id(id));
        entry.sequence = fields.get("sequence").and_then(Value::as_u64);
        entry.ingest_request_id = fields
            .get("job_id")
            .and_then(Value::as_str)
            .filter(|id| crate::runtime::valid_target_key(id))
            .map(str::to_owned);
        entry.attempt = fields.get("attempt").and_then(Value::as_u64);
        entry.target_key = fields
            .get("target_key")
            .and_then(Value::as_str)
            .filter(|value| crate::runtime::valid_target_key(value))
            .map(str::to_owned);
        entry.phase = number("phase")
            .and_then(TaskPhase::from_i32)
            .map(Into::into);
        project_ingest_stage(&fields, &mut entry);
        entry.received_bytes = fields.get("received_bytes").and_then(Value::as_u64);
        entry.duration_ms = fields.get("duration_ms").and_then(Value::as_u64);
    }
    if component == "management" || component == "file_io" {
        entry.received_bytes = fields.get("received_bytes").and_then(Value::as_u64);
        entry.duration_ms = fields.get("duration_ms").and_then(Value::as_u64);
    }
    Ok(entry)
}

fn project_ingest_stage(fields: &Map<String, Value>, entry: &mut HostLogEntry) {
    let flag = |key: &str| fields.get(key).and_then(Value::as_bool);
    let text = |key: &str| fields.get(key).and_then(Value::as_str);
    entry.operation = text("operation")
        .filter(|op| {
            matches!(
                *op,
                "queue"
                    | "replay"
                    | "withdraw"
                    | "admission"
                    | "claim"
                    | "context"
                    | "placement"
                    | "discover"
                    | "file_retry"
                    | "exclude"
                    | "publish"
                    | "cleanup"
                    | "resolve"
                    | "release"
                    | "ready_lookup"
                    | "ready_open"
                    | "ready_reuse"
                    | "recover"
                    | "stage_write"
                    | "read_admission"
                    | "prefetch"
                    | "transfer"
                    | "rpc_drain"
                    | "verify"
                    | "discard"
                    | "flush"
                    | "prepare"
                    | "seal"
                    | "finalize_sync"
                    | "provider"
            )
        })
        .map(str::to_owned);
    entry.failed = flag("failed");
    entry.interrupted = flag("interrupted");
    entry.skipped = flag("skipped");
    entry.unobserved = flag("unobserved");
    // The producer uses Unspecified for a non-successful end, with one typed
    // indicator. Never infer a successful close from a duration or byte count.
    let state = fields
        .get("stage_state")
        .and_then(Value::as_i64)
        .and_then(|n| i32::try_from(n).ok())
        .and_then(TaskStageState::from_i32);
    let outcome = match state {
        _ if entry.failed == Some(true) => Some("failed"),
        _ if entry.interrupted == Some(true) => Some("interrupted"),
        _ if entry.skipped == Some(true) => Some("skipped"),
        _ if entry.unobserved == Some(true) => Some("unobserved"),
        Some(TaskStageState::Running) => Some("active"),
        Some(TaskStageState::Finished) => Some("completed"),
        Some(TaskStageState::Reused) => Some("reused"),
        _ => None,
    };
    entry.stage_state = outcome.map(str::to_owned);
    if entry.failed == Some(true) {
        entry.failure_kind = text("failure_kind")
            .filter(|kind| {
                matches!(
                    *kind,
                    "Authentication"
                        | "Route"
                        | "Provider"
                        | "Protocol"
                        | "SourceChanged"
                        | "Disk"
                        | "Database"
                        | "Item"
                        | "Capacity"
                        | "Worker"
                )
            })
            .map(str::to_owned);
    }
    if entry.phase == Some(TaskPhase::SourceDownload.into())
        && !matches!(outcome, None | Some("active"))
    {
        entry.source_download_bytes = fields.get("source_download_bytes").and_then(Value::as_u64);
    }
    if entry.operation.as_deref() == Some("publish")
        && entry.phase == Some(TaskPhase::Publish.into())
        && matches!(outcome, Some("completed" | "reused"))
    {
        entry.publication_effect = text("publication_effect")
            .filter(|effect| matches!(*effect, "created" | "replaced" | "updated" | "unchanged"))
            .map(str::to_owned);
        entry.ready = flag("ready");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn projected_failure_keeps_cleanup_and_suppresses_untrusted_payloads() {
        let root = tempfile::tempdir().unwrap();
        let logging = weft_host_logging::Logging::open(root.path(), "info").unwrap();
        let failure = tracing::dispatcher::with_default(&logging.dispatch(), || {
            crate::Failure::record(
                Error::Cleanup {
                    cause: std::sync::Arc::new(Error::Invalid("private field")),
                    cleanup: std::sync::Arc::new(Error::Capacity),
                },
                "run_job",
            )
        });
        logging.close().await.unwrap();
        let raw = std::fs::read(root.path().join(weft_host_logging::ACTIVE_FILE)).unwrap();
        let entry = project(&raw, None).unwrap();
        assert_eq!(entry.error_id, Some(failure.id));
        assert_eq!(entry.operation.as_deref(), Some("run_job"));
        assert_eq!(
            entry.error_code,
            Some(TaskErrorCode::InvalidArgument.into())
        );
        assert_eq!(
            entry.cleanup_error_code,
            Some(TaskErrorCode::ResourceExhausted.into())
        );
        assert_eq!(entry.diagnostic_truncated, Some(false));
        let mut tampered: Value = serde_json::from_slice(&raw).unwrap();
        tampered["fields"]["operation"] = "private field".into();
        tampered["fields"]["cleanup_diagnostic_label"] = "private field".into();
        let projected = project(&serde_json::to_vec(&tampered).unwrap(), None).unwrap();
        assert!(projected.operation.is_none() && projected.cleanup_diagnostic_label.is_none());
        assert!(
            !serde_json::to_string(&projected)
                .unwrap()
                .contains("private field")
        );
    }

    #[test]
    fn retry_decisions_are_typed_and_bounded() {
        let event = |component: &str, reason: &str| {
            project(
                &serde_json::to_vec(&serde_json::json!({
                    "timestamp_ms": 43, "level": "WARN", "target":component, "fields":{
                        "job_id": uuid::Uuid::now_v7().to_string(), "event":"schedule.retry",
                        "retry_decision": reason, "retry_attempt": 3, "retry_wait_ms": 11200
                    }
                }))
                .unwrap(),
                None,
            )
            .unwrap()
        };
        let projected = event("trove::management", "network");
        assert_eq!(projected.retry_decision.as_deref(), Some("network"));
        assert_eq!(projected.retry_attempt, Some(3));
        assert_eq!(projected.retry_wait_ms, Some(11200));
        assert!(
            event("trove::management", "private")
                .retry_decision
                .is_none()
        );
        assert!(event("other", "network").retry_wait_ms.is_none());
    }

    #[test]
    fn diagnostic_labels_require_a_management_event_and_a_known_static_value() {
        let project_label = |target: &str, label: &str| {
            project(
                &serde_json::to_vec(&serde_json::json!({
                "timestamp_ms":1, "level":"ERROR", "target":target,
                "fields":{"diagnostic_label":label, "detail":"plugin.rpc/unavailable", "error":"plugin.rpc/internal"}
            }))
                .unwrap(),
                None,
            )
            .unwrap()
            .diagnostic_label
        };
        for target in ["synthetic.provider", "trove::host", "weft.file_io"] {
            assert_eq!(project_label(target, "plugin.rpc/unavailable"), None);
        }
        for label in [
            "synthetic.private-secret",
            "https://private.invalid/",
            "plugin.rpc/mystery",
            "bad label",
        ] {
            assert_eq!(project_label("trove::management", label), None);
        }
        assert_eq!(
            project_label("trove::management", "plugin.rpc/unavailable").as_deref(),
            Some("plugin.rpc/unavailable")
        );
    }

    #[test]
    fn stage_ids_and_source_counters_require_typed_closing_events() {
        let project_stage = |target: &str, key: &str, state: &str| {
            project(
                &serde_json::to_vec(&serde_json::json!({
                    "timestamp_ms": 1, "level": "INFO", "target": target,
                    "fields": {
                        "event": "job.stage", "job_id": uuid::Uuid::now_v7().to_string(),
                        "stage_id": key, "stage_state": state, "phase": TaskPhase::SourceDownload as i32,
                        "attempt": 2, "source_download_bytes": 103
                    }
                })).unwrap(),
                None,
            ).unwrap()
        };
        let id = uuid::Uuid::now_v7().to_string();
        for entry in [
            project_stage("other", &id, "completed"),
            project_stage("trove::management", "https://private.invalid/", "completed"),
        ] {
            assert_eq!(entry.stage_id, None);
            assert_eq!(entry.source_download_bytes, None);
        }
        for state in ["active", "reused", "private"] {
            let entry = project_stage("trove::management", &id, state);
            assert_eq!(entry.source_download_bytes, None);
        }
    }

    #[test]
    fn ingest_outcomes_preserve_terminal_evidence_without_untrusted_strings() {
        let frame = |fields: Value| {
            project(
                &serde_json::to_vec(&serde_json::json!({
                    "timestamp_ms": 98, "level": "INFO", "target": "weft.ingest",
                    "run_id": "invalid", "sequence": 500, "monotonic_us": 1138,
                    "dropped": 3, "oversized": 2, "io_errors": 1, "overwritten_files": 4,
                    "fields":fields
                }))
                .unwrap(),
                None,
            )
            .unwrap()
        };
        for (state, effect, outcome) in [
            (2, "created", "completed"),
            (2, "updated", "completed"),
            (2, "replaced", "completed"),
            (3, "unchanged", "reused"),
        ] {
            let record = frame(
                serde_json::json!({"event":"ingest.stage","operation":"publish",
                "phase": TaskPhase::Publish as i32,"stage_state":state,"publication_effect":effect,"ready":true}),
            );
            assert_eq!(record.publication_effect.as_deref(), Some(effect));
            assert_eq!(record.stage_state.as_deref(), Some(outcome));
            assert_eq!(record.ready, Some(true));
            assert_eq!(record.host_sequence, Some(500));
            assert_eq!(record.sequence, None);
            assert_eq!(record.monotonic_us, Some(1138));
            assert_eq!(record.overwritten_files, Some(4));
            assert_eq!(
                (record.dropped, record.oversized, record.io_errors),
                (Some(3), Some(2), Some(1))
            );
            assert!(record.host_run_id.is_none());
        }
        for flag in ["interrupted", "failed", "unobserved", "skipped"] {
            let mut fields = serde_json::json!({"event":"ingest.stage","operation":"publish",
                "stage_state":0,"ready":true,"publication_effect":"created"});
            fields[flag] = true.into();
            let entry = frame(fields);
            assert_eq!(entry.stage_state.as_deref(), Some(flag));
            assert!(entry.ready.is_none() && entry.publication_effect.is_none());
        }
        let stripped = frame(serde_json::json!({
            "event":"ingest.stage","job_id":"untrusted","run_id":"untrusted","stage_id":"untrusted",
            "target_key":"untrusted","operation":"untrusted","sequence":"untrusted","failed":true,
            "failure_kind":"untrusted","ready":"untrusted","publication_effect":"untrusted"
        }));
        assert!(
            !serde_json::to_string(&stripped)
                .unwrap()
                .contains("untrusted")
        );
        assert!(stripped.operation.is_none() && stripped.failure_kind.is_none());
        assert!(stripped.run_id.is_none() && stripped.stage_id.is_none());
    }

    #[test]
    fn weft_ingest_stage_events_project_safe_fields_and_strip_unsafe_keys() {
        let valid_key = "b".repeat(64);
        let ok = project(
            &serde_json::to_vec(&serde_json::json!({
                "timestamp_ms": 42,
                "level": "INFO",
                "target": "weft.ingest",
                "fields": {
                    "event": "ingest.stage",
                    "job_id": "c".repeat(64),
                    "attempt": 1,
                    "target_key": valid_key,
                    "phase": TaskPhase::Remux as i32,
                    "stage_state": TaskStageState::Reused as i32,
                    "duration_ms": 125,
                    "received_bytes": 4096,
                    "message": "https://private.invalid/must-never-appear"
                }
            }))
            .unwrap(),
            None,
        )
        .unwrap();
        assert_eq!(ok.component, "ingest");
        assert_eq!(ok.job_id, None);
        assert_eq!(ok.target_key.as_deref(), Some(valid_key.as_str()));
        assert_eq!(ok.phase.and_then(|p| p.as_known()), Some(TaskPhase::Remux));
        assert_eq!(ok.stage_state.as_deref(), Some("reused"));
        assert_eq!(ok.duration_ms, Some(125));
        assert_eq!(ok.received_bytes, Some(4096));

        let bad_key = project(
            &serde_json::to_vec(&serde_json::json!({
                "timestamp_ms": 43,
                "level": "INFO",
                "target": "weft.ingest",
                "fields": {
                    "event": "ingest.stage",
                    "target_key": "https://private.invalid/secret.mp4",
                    "phase": TaskPhase::Transfer as i32,
                    "stage_state": TaskStageState::Running as i32,
                    "duration_ms": 10,
                    "received_bytes": 128
                }
            }))
            .unwrap(),
            None,
        )
        .unwrap();
        assert_eq!(bad_key.component, "ingest");
        assert_eq!(bad_key.target_key, None);
        assert_eq!(bad_key.stage_state.as_deref(), Some("active"));
        assert_eq!(bad_key.duration_ms, Some(10));
    }
}
