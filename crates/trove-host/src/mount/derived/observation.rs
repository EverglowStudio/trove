//! Catalog preparation and publication have independent outcomes. Only a
//! publication receipt can supply syscall and native callback timestamps.
use super::*;
use std::time::Instant;
use weft_mount_catalog::DerivedBuildObservation;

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
        _ => "other",
    }
}

pub(super) fn build(observation: DerivedBuildObservation) {
    let m = observation.metrics;
    tracing::info!(
        target: "trove::views", operation = "derived_build",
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

impl Namespace {
    pub(super) async fn observed_refresh(
        &self,
        current: &DerivedBinding,
        target: &DerivedInputVersion,
        snapshot: Option<&PinnedViewReader<'_>>,
    ) -> CatalogResult<DerivedRefresh> {
        let start = Instant::now();
        let result = self.refresh_plan(current, target, snapshot).await;
        let (decision, reason) = match &result {
            Ok(DerivedRefresh::Unchanged(_)) => ("unchanged", "unaffected"),
            Ok(DerivedRefresh::Full(_)) if target.version.epoch != current.input.version.epoch => {
                ("full", "epoch_changed")
            }
            Ok(DerivedRefresh::Full(_)) => ("full", "reuse_unproven"),
            Ok(DerivedRefresh::Partial {
                root_append: Some(_),
                ..
            }) => ("partial", "root_append"),
            Ok(DerivedRefresh::Partial { dirty_subtrees, .. }) if !dirty_subtrees.is_empty() => {
                ("partial", "dirty_subtrees")
            }
            Ok(DerivedRefresh::Partial { .. }) => ("partial", "dirty_directories"),
            Err(CatalogError::StaleDirectory) => ("failed", "stale"),
            Err(_) => ("failed", "planning"),
        };
        tracing::info!(target: "trove::views", operation = "derived_refresh",
            view = view_category(plan_view_id(&current.plan).as_deref().unwrap_or_default()),
            plan_key = observation_key(&current.plan.digest),
            generation_key = observation_key(&current.generation_id),
            epoch = %target.version.epoch, previous_change_head = current.input.version.change_head,
            change_head = target.version.change_head, pinned = snapshot.is_some(), decision, reason,
            elapsed_ms = start.elapsed().as_millis());
        result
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
