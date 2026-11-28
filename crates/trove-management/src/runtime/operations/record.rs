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
    for id in [&filter.subscription_id, &filter.job_id]
        .into_iter()
        .flatten()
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
            .is_none_or(|id| entry.job_id.as_ref() == Some(id))
}

#[derive(Deserialize)]
struct Record {
    timestamp_ms: i64,
    level: String,
    target: String,
    fields: Map<String, Value>,
}

pub(super) fn project(line: &[u8]) -> Result<HostLogEntry> {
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
        "weft_core::diagnostics" => "platform",
        _ => "other",
    };
    let fields = record.fields;
    let mut entry = HostLogEntry {
        timestamp_ms: record.timestamp_ms,
        level: level.into(),
        component: component.to_owned(),
        ..Default::default()
    };
    // Only the host's typed Management events own these identifiers. Unknown
    // targets (including dependencies), messages, error chains and stderr never
    // contribute string values to the remote projection.
    if component == "management" {
        let uuid = |field: &str| {
            let value = fields.get(field)?.as_str()?;
            store::uuid(value).ok()?;
            Some(value.to_owned())
        };
        entry.job_id = uuid("job_id");
        entry.subscription_id = uuid("subscription_id");
        entry.error_id = uuid("error_id");
        if entry.job_id.is_some() || entry.subscription_id.is_some() {
            entry.provider_id = fields
                .get("provider_id")
                .and_then(Value::as_str)
                .filter(|id| store::node_id(id).is_ok())
                .map(str::to_owned);
        }
        let number = |field: &str| i32::try_from(fields.get(field)?.as_i64()?).ok();
        entry.error_code = number("error_code")
            .and_then(TaskErrorCode::from_i32)
            .map(Into::into);
        entry.phase = number("phase")
            .and_then(TaskPhase::from_i32)
            .map(Into::into);
    }
    if component == "management" || component == "file_io" {
        entry.received_bytes = fields.get("received_bytes").and_then(Value::as_u64);
    }
    Ok(entry)
}
