//! Fixed-size host aggregation of Item apply attempts; no event samples are retained.

use serde_json::{Value, json};
use std::{
    fmt,
    sync::{Arc, Mutex},
};
use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{
    Layer, Registry,
    layer::{Context, SubscriberExt},
};
use weft_storage::items::apply_timing::{PHASES, TARGET};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Summary {
    count: u64,
    total_ns: u64,
    max_ns: u64,
    saturated: bool,
}

#[derive(Clone, Default)]
pub(super) struct Collector {
    phases: Arc<Mutex<[Summary; PHASES.len()]>>,
}

impl Collector {
    pub(super) fn subscriber(&self) -> impl Subscriber + Send + Sync + 'static {
        Registry::default().with(self.clone())
    }

    fn snapshot(&self) -> [Summary; PHASES.len()] {
        *self.phases.lock().unwrap_or_else(|e| e.into_inner())
    }
}

fn matches_metadata(metadata: &Metadata<'_>) -> bool {
    metadata.is_event() && metadata.target() == TARGET && *metadata.level() == Level::DEBUG
}

impl Layer<Registry> for Collector {
    fn enabled(&self, metadata: &Metadata<'_>, _: Context<'_, Registry>) -> bool {
        // Also admit event_enabled! probes before the library starts its timer.
        matches_metadata(metadata)
    }

    fn on_event(&self, event: &Event<'_>, _: Context<'_, Registry>) {
        let fields = event.metadata().fields();
        if !matches_metadata(event.metadata())
            || fields.len() != 3
            || ["event", "phase", "elapsed_ns"]
                .iter()
                .any(|name| fields.field(name).is_none())
        {
            return;
        }
        let mut fields = Fields::default();
        event.record(&mut fields);
        let (Some(phase), Some(elapsed_ns)) = (fields.phase, fields.elapsed_ns) else {
            return;
        };
        if !fields.event || fields.invalid {
            return;
        }
        let mut phases = self.phases.lock().unwrap_or_else(|e| e.into_inner());
        let summary = &mut phases[phase];
        summary.count = summary.count.saturating_add(1);
        summary.total_ns = summary.total_ns.saturating_add(elapsed_ns);
        summary.max_ns = summary.max_ns.max(elapsed_ns);
        summary.saturated |= summary.count == u64::MAX || summary.total_ns == u64::MAX;
    }
}

#[derive(Default)]
struct Fields {
    event: bool,
    phase: Option<usize>,
    elapsed_ns: Option<u64>,
    invalid: bool,
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "event" if value == "items.apply.phase" => self.event = true,
            "phase" => self.phase = PHASES.iter().position(|phase| *phase == value),
            _ => self.invalid = true,
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "elapsed_ns" {
            self.elapsed_ns = Some(value);
        } else {
            self.invalid = true;
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn fmt::Debug) {
        // Reject other value types without formatting or retaining their contents.
        self.invalid = true;
    }
}

pub(super) fn report(collector: Option<&Collector>) -> Value {
    let totals = collector.map(Collector::snapshot).unwrap_or_default();
    let phases: [Value; PHASES.len()] = std::array::from_fn(|index| {
        let summary = totals[index];
        json!({
            "phase": PHASES[index], "count": summary.count,
            "total_ns": summary.total_ns, "max_ns": summary.max_ns,
            "saturated": summary.saturated,
        })
    });
    json!({
        "enabled": collector.is_some(),
        "phases": phases,
        "scope": "Entire selected metadata_import run: Owner open, import/audit and close. The CLI installs a process-global subscriber before opening Owner so actor work is included. Source/journal SQL is outside these Weft Item apply phases.",
        "measurement": "Counts are attempted invocations/statements, not affected rows or success/commit/remote acknowledgements. Wall-clock nanoseconds run until timer drop, include async waits, and may include failed or cancelled calls. Shared helpers may also run during recovery/import/rebuild; their counts are not necessarily local apply counts. Fixed phase totals only; no event samples. Counts and nanoseconds saturate at u64::MAX, flagged by saturated.",
        "overlap": "Inclusive, non-exclusive timers: apply includes lower phases; apply_in_transaction excludes the caller's outer transaction completion. owner_projection includes owner_read, owner_write, endpoint_read and per-owner index_maintenance. index_maintenance includes preparation, index_delete and full-buffer INSERTs triggered by that owner, which may contain earlier owners. Final index flushes run outside both owner timers; index_type_insert and index_property_insert cover every bounded statement. Owner parent totals therefore differ in scope from eager per-owner INSERT timing. shard_append_trial includes shard_append_write and shard_append_commit. Parent time includes child event dispatch and collector overhead. Do not sum phases as exclusive shares.",
    })
}
