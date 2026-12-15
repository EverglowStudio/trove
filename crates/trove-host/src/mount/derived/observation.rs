//! Catalog preparation and publication have independent outcomes. Only a
//! publication receipt can supply syscall and native callback timestamps.
use super::*;
use std::time::{Duration, Instant};
use weft_mount_catalog::{DerivedBuildObservation, DerivedBuildOutcome, MAX_DERIVED_GENERATIONS};

/// Match the catalog's anonymous boundary key without retaining user labels.
pub fn observation_key(id: &str) -> u64 {
    let digest = blake3::hash(id.as_bytes());
    u64::from_le_bytes(
        digest.as_bytes()[..8]
            .try_into()
            .expect("eight digest bytes"),
    )
}

pub fn view_category(id: &str) -> &'static str {
    match id {
        DATE_TYPE_VIEW => "date-type",
        trove_core::library::views::presets::NATIVE_VIEW => "native",
        SIMILAR_MEDIA_VIEW => "similar-media",
        RATED_VIEW_ID => "rated",
        "trove:objects" => "objects",
        "trove:imported_file" => "imported-file",
        _ => "other",
    }
}

pub(super) fn build(observation: DerivedBuildObservation) {
    let m = observation.metrics;
    let (stage, entries_remaining) = match observation.outcome {
        DerivedBuildOutcome::Ready => ("ready", Some(0u64)),
        DerivedBuildOutcome::Retained => ("retained", Some(0)),
        _ => ("failed", None),
    };
    tracing::info!(
        target: "trove::views", operation = "derived_build",
        stage, entries_remaining,
        view_key = observation.view_key,
        generation_ordinal = observation.generation_ordinal,
        retained_ordinal = observation.retained_ordinal,
        decision = ?observation.decision, outcome = ?observation.outcome,
        rule_switch = observation.rule_switch, elapsed_ms = observation.elapsed.as_millis(),
        dirty_directories = m.dirty_directories, dirty_subtrees = m.dirty_subtrees,
        product_pages = m.product_pages, merged_root_pages = m.merged_root_pages,
        page_entries = m.page_entries, encoded_page_bytes = m.encoded_page_bytes,
        page_ms = m.page_time.as_millis(), committed_batches = m.committed_batches,
        written_rows = m.written_rows, shared_subtrees = m.shared_subtrees,
        shared_nodes = m.shared_nodes, begin_ms = m.begin_time.as_millis(),
        batch_write_ms = m.batch_write_time.as_millis(), link_ms = m.link_time.as_millis(),
        prior_pages = m.prior_pages, prior_rows = m.prior_rows,
        own_duplicate_groups = m.own_duplicate_groups, duplicate_groups = m.duplicate_groups,
        link_rows = m.link_rows, link_overrides = m.link_overrides,
    );
}

/// Count only accepted summary prefixes. Shorter retries of a speculative
/// partitioned page must neither advance the cursor nor report a full refresh.
pub(super) struct ChangeWindow<'a> {
    pub(super) current: &'a DerivedBinding,
    pub(super) target: &'a DerivedInputVersion,
    view: &'static str,
    pages: u64,
    through: u64,
}

impl<'a> ChangeWindow<'a> {
    pub(super) fn new(current: &'a DerivedBinding, target: &'a DerivedInputVersion) -> Self {
        Self {
            current,
            target,
            view: view_category(plan_view_id(&current.plan).as_deref().unwrap_or_default()),
            pages: 0,
            through: current.input.version.change_head,
        }
    }

    pub(super) fn advance(&mut self, through: &ItemReadVersion) {
        self.through = through.change_head;
        self.pages += 1;
        if self.pages.is_power_of_two() || self.pages.is_multiple_of(64) {
            self.report("scan_changes", None);
        }
    }

    pub(super) fn unavailable(&self) -> &'static str {
        let previous = &self.current.input.version;
        if previous.epoch != self.target.version.epoch {
            "epoch_changed"
        } else if previous.change_head > self.target.version.change_head {
            "change_head_regressed"
        } else {
            "summary_unavailable"
        }
    }

    fn remaining(&self) -> Option<u64> {
        if self.current.input.version.epoch != self.target.version.epoch {
            return None;
        }
        self.target.version.change_head.checked_sub(self.through)
    }

    pub(super) fn report(&self, stage: &'static str, reason: Option<&'static str>) {
        tracing::info!(target: "trove::views", operation = "derived_progress", stage, reason,
            view = self.view, plan_key = observation_key(&self.current.plan.digest),
            generation_key = observation_key(&self.current.generation_id),
            change_head = self.target.version.change_head, summary_windows = self.pages,
            changes_done = self.through - self.current.input.version.change_head,
            changes_remaining = self.remaining());
    }
}

/// Product reads precede catalog commits. Until the catalog confirms completion,
/// only the current directory has a known total. The terminal callback identifies
/// a boundary and ordinal, so keep a bounded set of recent candidate counters.
#[derive(Default)]
pub(super) struct PageProgress(Mutex<VecDeque<ReadCounts>>);

#[derive(Clone, Copy)]
struct ReadCounts {
    generation_key: u64,
    pages: u64,
    entries: u64,
    last_report: Instant,
}

impl PageProgress {
    pub(super) fn start(&self, binding: &DerivedBinding) {
        self.record(binding, "materialize", None, None);
    }

    pub(super) fn read(
        &self,
        binding: &DerivedBinding,
        page: &DerivedPage,
        end: usize,
        total: usize,
    ) {
        self.record(
            binding,
            "read_pages",
            Some((page.entries.len(), end, total)),
            None,
        );
    }

    pub(super) fn failed(&self, binding: &DerivedBinding, error: &CatalogError) {
        self.record(
            binding,
            "failed",
            None,
            Some(crate::mount::observation::catalog_error_kind(error)),
        );
    }

    fn record(
        &self,
        binding: &DerivedBinding,
        stage: &'static str,
        page: Option<(usize, usize, usize)>,
        error: Option<&'static str>,
    ) {
        if !tracing::enabled!(target: "trove::views", tracing::Level::INFO) {
            return;
        }
        let generation_key = observation_key(&binding.generation_id);
        let Ok(mut readers) = self.0.lock() else {
            return;
        };
        let mut counts = readers
            .iter()
            .position(|r| r.generation_key == generation_key)
            .and_then(|index| readers.remove(index))
            .unwrap_or_else(|| ReadCounts {
                generation_key,
                pages: 0,
                entries: 0,
                last_report: Instant::now(),
            });
        if let Some((entries, _, _)) = page {
            counts.pages += 1;
            counts.entries += entries as u64;
        }
        // Sample large trees without an event per file or per directory.
        let report = page.is_none()
            || counts.pages.is_power_of_two()
            || counts.pages.is_multiple_of(128)
            || counts.last_report.elapsed() >= Duration::from_secs(2)
            || page.is_some_and(|(entries, end, total)| end == total && end > entries);
        if report {
            counts.last_report = Instant::now();
        }
        readers.push_front(counts);
        readers.truncate(MAX_DERIVED_GENERATIONS as usize);
        drop(readers);
        if report {
            tracing::info!(target: "trove::views", operation = "derived_progress", stage, error,
                view = view_category(plan_view_id(&binding.plan).as_deref().unwrap_or_default()),
                plan_key = observation_key(&binding.plan.digest), generation_key,
                change_head = binding.input.version.change_head,
                pages_done = counts.pages, entries_done = counts.entries,
                directory_entries_done = page.map(|(_, end, _)| end),
                directory_entries_remaining = page.map(|(_, end, total)| total - end));
        }
    }
}

impl Namespace {
    pub(super) async fn observed_refresh(
        &self,
        current: &DerivedBinding,
        target: &DerivedInputVersion,
        snapshot: Option<&PinnedViewReader<'_>>,
    ) -> CatalogResult<DerivedRefresh> {
        let start = Instant::now();
        let mut window = ChangeWindow::new(current, target);
        window.report("scan_changes", None);
        let result = self.refresh_plan(&mut window, snapshot).await;
        let (decision, reason) = match &result {
            Ok((DerivedRefresh::Unchanged(_), reason)) => ("unchanged", *reason),
            Ok((DerivedRefresh::Full(_), reason)) => ("full", *reason),
            Ok((DerivedRefresh::Partial { .. }, reason)) => ("partial", *reason),
            Err(CatalogError::StaleDirectory) => ("failed", "stale"),
            Err(_) => ("failed", "planning"),
        };
        tracing::info!(target: "trove::views", operation = "derived_refresh",
            view = window.view,
            plan_key = observation_key(&current.plan.digest),
            generation_key = observation_key(&current.generation_id),
            stage = if result.is_ok() { "planned" } else { "failed" },
            previous_change_head = current.input.version.change_head,
            change_head = target.version.change_head, pinned = snapshot.is_some(), decision, reason,
            summary_windows = window.pages, changes_done = window.through - current.input.version.change_head,
            changes_remaining = window.remaining(),
            elapsed_ms = start.elapsed().as_millis());
        result.map(|(refresh, _)| refresh)
    }
}

pub(in crate::mount) async fn publish(
    mount: &weft_file_host::mount::MountHost,
    operation_id: String,
    request: DerivedMount,
    expected: Option<EntryStamp>,
) -> weft_file_host::Result<GenerationPublication> {
    let start = Instant::now();
    let view_key = observation_key(&request.boundary_id);
    let operation_key = observation_key(&operation_id);
    let plan_key = observation_key(&request.plan.digest);
    tracing::info!(target: "trove::views", operation = "derived_publish",
        stage = "submitted", operation_key, view_key, plan_key, replacing = expected.is_some());
    let result = mount.publish_derived(operation_id, request, expected).await;
    match &result {
        Ok(publication) => {
            let execution = publication.execution.as_ref();
            tracing::info!(target: "trove::views", operation = "derived_publish",
                stage = "receipt", operation_key, view_key, plan_key,
                generation_key = observation_key(&publication.request.next.generation_id),
                phase = ?publication.phase, recovered = publication.recovered,
                session_key = publication.settled_session.as_deref().map(observation_key),
                step = execution.map(|value| value.step),
                syscall_started_ns = execution.map(|value| value.syscall_started_ns),
                syscall_returned_ns = execution.map(|value| value.syscall_returned_ns),
                callback_transaction_ns = publication.callback_transaction_ns,
                callbacks_drained_ns = execution.map(|value| value.callbacks_drained_ns),
                settled_ns = publication.settled_ns, elapsed_ms = start.elapsed().as_millis());
        }
        Err(error) => tracing::warn!(target: "trove::views", operation = "derived_publish",
            stage = "failed", operation_key, view_key, plan_key,
            error = crate::mount::file_error_kind(error), elapsed_ms = start.elapsed().as_millis()),
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use weft_host_logging::{ACTIVE_FILE, Logging};
    use weft_mount_catalog::{DerivedBuildDecision, DerivedBuildMetrics, DerivedBuildOutcome};

    #[tokio::test]
    async fn catalog_build_metrics_fit_host_records_and_keep_retained_generation_distinct() {
        let temp = tempfile::tempdir().unwrap();
        let logging = Logging::open(temp.path(), "info").unwrap();
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let namespace = Namespace::new(owner.clone());
        tracing::dispatcher::with_default(&logging.dispatch(), || {
            namespace.observe_build(DerivedBuildObservation {
                view_key: observation_key("private-boundary"),
                generation_ordinal: 9,
                retained_ordinal: Some(6),
                decision: DerivedBuildDecision::Equivalent,
                outcome: DerivedBuildOutcome::Retained,
                rule_switch: false,
                elapsed: Duration::from_millis(27),
                metrics: DerivedBuildMetrics {
                    product_pages: 5,
                    shared_nodes: 77,
                    link_time: Duration::from_millis(11),
                    ..Default::default()
                },
            });
        });
        let counts = logging.close().await.unwrap();
        assert_eq!(counts.oversized, 0);
        let output = std::fs::read_to_string(temp.path().join(ACTIVE_FILE)).unwrap();
        assert!(!output.contains("private-boundary"));
        let event: serde_json::Value = serde_json::from_str(&output).unwrap();
        let fields = &event["fields"];
        assert_eq!(fields["operation"], "derived_build");
        assert_eq!(fields["decision"], "Equivalent");
        assert_eq!(fields["outcome"], "Retained");
        assert_eq!(fields["generation_ordinal"], 9);
        assert_eq!(fields["retained_ordinal"], 6);
        assert_eq!(fields["link_ms"], 11);
        assert_eq!(fields["shared_nodes"], 77);
        assert_eq!(fields["product_pages"], 5);
        assert_eq!(view_category("private-view"), "other");
        owner.close().await.unwrap();
    }
}
