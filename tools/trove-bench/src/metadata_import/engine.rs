use super::{
    Failure, Result, TableReport,
    candidate::Candidate,
    digest,
    journal::{Journal, Key, Output, Pending, PendingRecord, Saved},
    mapping,
    progress::{Counts, MAPPING_VERSION, Progress, Scope},
    source::{Row, Source, TABLES},
    source_records::{self, Anchor},
};
use batching::{Batch, EdgeWindow, Planned};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};
use trove_core::library::{ItemMutation, ItemMutationResult, ItemProperties, ItemRef, Library};
use weft_core::items::{
    ItemFilter, ItemPredicate, ItemPropertyFilter, ItemPropertyOperator, ItemQuery, ItemQueryScope,
    ItemScalar, MAX_ITEM_PAGE,
};

const SAMPLES_PER_TABLE: u64 = 8;

#[cfg(test)]
#[path = "tests.rs"]
pub(crate) mod tests;

// Process-local, fixed-category counters; no command IDs, source keys or samples.
use serde::Serialize;

#[derive(Default, Debug, Serialize)]
pub struct Metrics {
    pub operation_seconds: f64,
    pub owner_close_seconds: f64,
    pub cleanup_seconds: f64,
    pub normal: BatchMetrics,
    pub recovery: BatchMetrics,
    pub tables: BTreeMap<String, TableTiming>,
}

#[derive(Default, Debug, Serialize)]
pub struct TableTiming {
    elapsed_seconds: f64,
    source_page_seconds: f64,
    source_pages: u64,
    journal_seconds: f64,
    apply_seconds: f64,
}

/// Calls/time include failed awaits and exclude schema initialization, planning and
/// audits. Entity/edge batches count attempted calls containing that output kind.
/// Applied counters count new durable/applied receipts; duplicate counters count
/// already committed receipts. Neither is an ACK for the separate journal finish.
#[derive(Default, Debug, Serialize)]
pub struct BatchMetrics {
    pub prepare_calls: u64,
    pub apply_calls: u64,
    pub finish_calls: u64,
    pub entity_batches: u64,
    pub edge_batches: u64,
    pub max_mutations: u64,
    pub applied_batches: u64,
    pub applied_mutations: u64,
    pub applied_entities: u64,
    pub applied_edges: u64,
    pub duplicate_batches: u64,
    pub stale_batches: u64,
    pub duplicate_mutations: u64,
    pub journal_prepare_seconds: f64,
    pub apply_seconds: f64,
    pub journal_finish_seconds: f64,
}

mod batching {
    //! Bounded commands span source pages but never table or phase boundaries.
    use super::{
        Failure, Key, Output, Pending, PendingRecord, Progress, Result, Row, Scope, digest,
    };
    use serde::Serialize;
    use std::{
        collections::BTreeSet,
        io::{self, Write},
    };
    use trove_core::library::{ItemMutation, ItemVersion};
    use weft_storage::items::{
        MAX_ITEM_COMMAND_BYTES, MAX_ITEM_MUTATIONS, MAX_ITEM_PROPERTIES_BYTES,
    };

    pub const MAX_BATCH_MUTATIONS: usize = MAX_ITEM_MUTATIONS;
    const COMMAND_PREFIX: &str = "file-store:batch:";

    /// Count the actual JSON encoding without allocating a second command buffer.
    fn encoded_len(value: &impl Serialize, limit: usize) -> Result<usize> {
        struct Counter {
            bytes: usize,
            limit: usize,
        }
        impl Write for Counter {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                if bytes.len() > self.limit.saturating_sub(self.bytes) {
                    return Err(io::Error::other("JSON capacity"));
                }
                self.bytes += bytes.len();
                Ok(bytes.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut counter = Counter { bytes: 0, limit };
        serde_json::to_writer(&mut counter, value).map_err(|_| Failure("command_capacity"))?;
        Ok(counter.bytes)
    }

    pub fn command_len(pending: &Pending) -> Result<usize> {
        // This is the same tuple as Store::item_mutate's command digest/capacity input.
        encoded_len(
            &(
                &pending.space,
                &pending.command_id,
                &pending.expected_version,
                &pending.mutations,
            ),
            MAX_ITEM_COMMAND_BYTES,
        )
    }

    pub struct Planned {
        pub mutation: ItemMutation,
        pub record: PendingRecord,
        pub sample: bool,
        properties_bytes: usize,
        mutation_bytes: usize,
    }

    fn is_plain_json_ascii(value: &str) -> bool {
        value
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && byte != b'"' && byte != b'\\')
    }

    impl Planned {
        pub fn new(row: &Row, phase: &str, mutation: ItemMutation, sample: bool) -> Result<Self> {
            let (output, properties) = match &mutation {
                ItemMutation::Create {
                    temp_id,
                    properties,
                    ..
                } => (
                    Output::Item {
                        temp_id: temp_id.clone(),
                    },
                    properties,
                ),
                ItemMutation::Link {
                    temp_id,
                    parent,
                    child,
                    relation,
                    properties,
                    ..
                } => (
                    Output::Edge {
                        temp_id: temp_id.clone(),
                        source: parent.clone(),
                        target: child.clone(),
                        relation: relation.clone(),
                    },
                    properties,
                ),
                _ => return Err(Failure("batch_plan")),
            };
            let mutation_bytes = encoded_len(&mutation, MAX_ITEM_COMMAND_BYTES)?;
            let properties_bytes = if mutation_bytes <= MAX_ITEM_PROPERTIES_BYTES {
                mutation_bytes
            } else {
                encoded_len(properties, MAX_ITEM_PROPERTIES_BYTES)
                    .map_err(|_| Failure("source_capacity"))?
            };
            Ok(Self {
                mutation,
                properties_bytes,
                mutation_bytes,
                record: PendingRecord {
                    phase: phase.into(),
                    source_table: row.table.name.into(),
                    source_key: row.key.clone(),
                    fingerprint: row.fingerprint.clone(),
                    output,
                },
                sample,
            })
        }

        fn rename(&mut self, id: String) -> Result<()> {
            let old_temp_id = match &mut self.mutation {
                ItemMutation::Create { temp_id, .. } | ItemMutation::Link { temp_id, .. } => {
                    std::mem::replace(temp_id, id.clone())
                }
                _ => unreachable!("planned mutations are creates or links"),
            };
            match &mut self.record.output {
                Output::Item { temp_id } | Output::Edge { temp_id, .. } => *temp_id = id,
                Output::BoundItem { .. } => return Err(Failure("batch_plan")),
            }
            let new_temp_id = match &self.mutation {
                ItemMutation::Create { temp_id, .. } | ItemMutation::Link { temp_id, .. } => {
                    temp_id.as_str()
                }
                _ => unreachable!("planned mutations are creates or links"),
            };
            if is_plain_json_ascii(&old_temp_id) && is_plain_json_ascii(new_temp_id) {
                self.mutation_bytes = self
                    .mutation_bytes
                    .saturating_sub(old_temp_id.len())
                    .saturating_add(new_temp_id.len());
            } else {
                self.mutation_bytes = encoded_len(&self.mutation, MAX_ITEM_COMMAND_BYTES)?;
            }
            #[cfg(test)]
            debug_assert_eq!(
                self.mutation_bytes,
                encoded_len(&self.mutation, MAX_ITEM_COMMAND_BYTES).unwrap()
            );
            Ok(())
        }
    }

    /// Bounded staging across source pages. Sorting is stable within each parent
    /// and the audited prefix keeps source order so its primary assertions exist.
    const MAX_BUCKET_BYTES: usize = 3 * 1024 * 1024;
    const MAX_WINDOW_BYTES: usize = 32 * 1024 * 1024;
    const MAX_WINDOW_ROWS: usize = 131_072;

    pub struct EdgeWindow {
        buckets: [Vec<Planned>; 33],
        bucket_bytes: [usize; 33],
        prefix: blake3::Hasher,
        count: usize,
        property_bytes: usize,
        buffered_rows: usize,
    }

    impl EdgeWindow {
        pub fn new(scope: &Scope) -> Self {
            // A locality hint matching the Store's entry bucket. Only Store::apply
            // chooses physical shards. The journal records the complete command.
            let mut prefix = blake3::Hasher::new_derive_key("weft.item.entry-bucket.v4");
            for field in [&scope.space.app_id, &scope.space.workspace_id] {
                prefix.update(&(field.len() as u64).to_be_bytes());
                prefix.update(field.as_bytes());
            }
            Self {
                buckets: std::array::from_fn(|_| Vec::new()),
                bucket_bytes: [0; 33],
                prefix,
                count: 0,
                property_bytes: 0,
                buffered_rows: 0,
            }
        }

        pub fn push(&mut self, plan: Planned) -> Result<()> {
            let Output::Edge {
                source: super::ItemRef::Id(parent),
                ..
            } = &plan.record.output
            else {
                return Err(Failure("edge_plan"));
            };
            let bucket = if plan.sample {
                0
            } else {
                let mut hash = self.prefix.clone();
                hash.update(&(parent.len() as u64).to_be_bytes());
                hash.update(parent.as_bytes());
                1 + usize::from(hash.finalize().as_bytes()[0] % 32)
            };
            self.count += 1;
            self.property_bytes += plan.properties_bytes;
            self.bucket_bytes[bucket] += plan.properties_bytes;
            self.buckets[bucket].push(plan);
            Ok(())
        }

        pub fn note_row(&mut self) {
            if self.count > 0 {
                self.buffered_rows += 1;
            }
        }

        fn drain_bucket(&mut self, bucket: usize) -> Vec<Planned> {
            let drained = std::mem::take(&mut self.buckets[bucket]);
            self.count -= drained.len();
            self.property_bytes -= self.bucket_bytes[bucket];
            self.bucket_bytes[bucket] = 0;
            if self.count == 0 {
                self.buffered_rows = 0;
            }
            drained
        }

        /// Emit one pure bucket whenever a single entry shard bucket reaches target
        /// size, or drain all buckets periodically to advance the durable row watermark.
        /// Returns `(drained_all, plans)`.
        pub fn take_ready(&mut self, target: usize) -> Option<(bool, Vec<Planned>)> {
            if self.count == 0 {
                return None;
            }
            if self.buffered_rows >= MAX_WINDOW_ROWS {
                return Some((true, self.drain().collect()));
            }
            if let Some(bucket) = (0..self.buckets.len()).find(|&idx| {
                self.buckets[idx].len() >= target || self.bucket_bytes[idx] >= MAX_BUCKET_BYTES
            }) {
                let chosen = if bucket > 0 && !self.buckets[0].is_empty() {
                    0
                } else {
                    bucket
                };
                let plans = self.drain_bucket(chosen);
                return Some((self.count == 0, plans));
            }
            if self.property_bytes >= MAX_WINDOW_BYTES {
                let chosen = if !self.buckets[0].is_empty() {
                    0
                } else {
                    (1..self.buckets.len())
                        .max_by_key(|&idx| (self.bucket_bytes[idx], self.buckets[idx].len()))
                        .unwrap_or(1)
                };
                let plans = self.drain_bucket(chosen);
                return Some((self.count == 0, plans));
            }
            None
        }

        pub fn is_empty(&self) -> bool {
            self.count == 0
        }

        pub fn drain(&mut self) -> impl Iterator<Item = Planned> {
            self.count = 0;
            self.property_bytes = 0;
            self.buffered_rows = 0;
            self.bucket_bytes = [0; 33];
            self.buckets.iter_mut().flat_map(|bucket| bucket.drain(..))
        }
    }

    pub struct Batch {
        pending: Pending,
        samples: Vec<bool>,
        empty_bytes: usize,
        mutation_bytes: usize,
        target: usize,
        identities: BTreeSet<Key>,
    }

    impl Batch {
        pub fn new(scope: Scope, target: usize) -> Result<Self> {
            if target == 0 || target > MAX_BATCH_MUTATIONS {
                return Err(Failure("batch_target"));
            }
            let pending = Pending {
                source_id: scope.source_id.clone(),
                space: scope.space.clone(),
                scope,
                through: None,
                command_id: format!("{COMMAND_PREFIX}{}", "0".repeat(64)),
                expected_version: None,
                mutations: vec![super::mapping::initial_property_registers()],
                records: Vec::new(),
            };
            Ok(Self {
                pending,
                samples: Vec::new(),
                empty_bytes: 0,
                mutation_bytes: 0,
                target,
                identities: BTreeSet::new(),
            })
        }

        pub fn is_empty(&self) -> bool {
            self.pending.records.is_empty()
        }

        pub fn contains(&self, phase: &str, table: &str, key: &str) -> bool {
            self.identities.contains(&Key::new(phase, table, key))
        }

        pub fn through(&mut self, progress: Progress) {
            self.pending.through = Some(progress);
        }

        pub fn take_progress(&mut self) -> Option<Progress> {
            self.pending.through.take()
        }

        /// Return an unqueued plan when the current batch must be flushed. Re-adding it
        /// starts with a fresh unique temp ID, and measures that actual encoding again.
        pub fn try_push(
            &mut self,
            mut plan: Planned,
            frontier: Option<&ItemVersion>,
        ) -> Result<Option<Planned>> {
            if self.is_empty() {
                // A preceding flush or a bound Item can advance the frontier after
                // this batch is allocated. Pin the actual precondition on first use.
                self.pending.expected_version = frontier.cloned();
                self.empty_bytes = command_len(&self.pending)?;
            }
            if self.contains(
                &plan.record.phase,
                &plan.record.source_table,
                &plan.record.source_key,
            ) {
                return Err(Failure("duplicate_source_phase"));
            }
            if self.pending.records.len() == self.target {
                return Ok(Some(plan));
            }
            plan.rename(format!("m{}", self.pending.records.len()))?;
            let bytes = plan.mutation_bytes;
            let commas = self.pending.mutations.len();
            if self.empty_bytes + self.mutation_bytes + bytes + commas > MAX_ITEM_COMMAND_BYTES {
                if self.is_empty() {
                    return Err(Failure("command_capacity"));
                }
                return Ok(Some(plan));
            }
            self.identities.insert(Key::new(
                &plan.record.phase,
                &plan.record.source_table,
                &plan.record.source_key,
            ));
            self.mutation_bytes += bytes;
            self.pending.mutations.push(plan.mutation);
            self.pending.records.push(plan.record);
            self.samples.push(plan.sample);
            Ok(None)
        }

        pub fn take(&mut self) -> Result<(Pending, Vec<bool>)> {
            let replacement = Self::new(self.pending.scope.clone(), self.target)?;
            let mut batch = std::mem::replace(self, replacement);
            // The command covers the exact source set, payload and scope, not a page
            // number. Original pending commands always bypass this assembly on restart.
            batch.pending.command_id = format!(
                "{COMMAND_PREFIX}{}",
                digest(&(
                    &batch.pending.source_id,
                    &batch.pending.space,
                    &batch.pending.records,
                    batch.pending.record_mutations()?,
                ))?
            );
            // The digest replaces the fixed-width placeholder. try_push already
            // counted each renamed mutation, the enclosing tuple and every comma.
            Ok((batch.pending, batch.samples))
        }
    }
}

struct PageReceipts {
    track_progress: bool,
    check_existing: bool,
}

#[derive(Clone, Copy)]
pub struct Engine<'a> {
    pub source: &'a Source,
    pub candidate: Option<&'a Candidate>,
    pub journal: &'a Journal,
    pub library: &'a Library,
    pub page_size: u32,
    pub batch_target: usize,
    pub limit: Option<u64>,
    pub write: bool,
    pub cancel: &'a tokio_util::sync::CancellationToken,
}

fn command_apply_failure(error: weft_core::ConnectError) -> Failure {
    use std::error::Error;
    use weft_core::ErrorCode;
    use weft_storage::items::ItemError;

    // Connect's message and the contents of ItemError can include source data.
    if let Some(cause) = error
        .source()
        .and_then(|cause| cause.downcast_ref::<ItemError>())
    {
        return Failure(match cause {
            ItemError::InvalidKey => "command_apply:invalid_key",
            ItemError::InvalidMutation => "command_apply:invalid_mutation",
            ItemError::InvalidVersion => "command_apply:invalid_version",
            ItemError::InvalidBatch => "command_apply:invalid_batch",
            ItemError::InvalidPage => "command_apply:invalid_page",
            ItemError::NotFound => "command_apply:not_found",
            ItemError::Conflict => "command_apply:conflict",
            ItemError::BodyNotReady => "command_apply:body_not_ready",
            ItemError::StaleVersion => "command_apply:stale_version",
            ItemError::Capacity => "command_apply:capacity",
            ItemError::Schema => "command_apply:schema",
            ItemError::SchemaViolation => "command_apply:schema_violation",
            ItemError::PropertyNotIndexed { .. } => "command_apply:property_not_indexed",
            ItemError::RebuildRequired => "command_apply:rebuild_required",
            ItemError::Crdt => "command_apply:crdt",
            ItemError::Database(_) => "command_apply:database",
        });
    }
    Failure(match error.code {
        ErrorCode::Canceled => "command_apply:cancelled",
        ErrorCode::InvalidArgument => "command_apply:invalid_argument",
        ErrorCode::DeadlineExceeded => "command_apply:deadline_exceeded",
        ErrorCode::NotFound => "command_apply:not_found",
        ErrorCode::AlreadyExists => "command_apply:already_exists",
        ErrorCode::PermissionDenied => "command_apply:permission_denied",
        ErrorCode::ResourceExhausted => "command_apply:resource_exhausted",
        ErrorCode::FailedPrecondition => "command_apply:failed_precondition",
        ErrorCode::Aborted => "command_apply:aborted",
        ErrorCode::OutOfRange => "command_apply:out_of_range",
        ErrorCode::Unimplemented => "command_apply:unimplemented",
        ErrorCode::Internal => "command_apply:internal",
        ErrorCode::Unavailable => "command_apply:unavailable",
        ErrorCode::DataLoss => "command_apply:data_loss",
        ErrorCode::Unauthenticated => "command_apply:unauthenticated",
        _ => "command_apply:unknown",
    })
}

impl Engine<'_> {
    #[cfg(test)]
    pub async fn run(&self, reports: &mut BTreeMap<String, TableReport>) -> Result<()> {
        self.run_measured(reports, &mut Metrics::default()).await
    }

    #[cfg(test)]
    pub async fn run_measured(
        &self,
        reports: &mut BTreeMap<String, TableReport>,
        metrics: &mut Metrics,
    ) -> Result<()> {
        // Never rebuild a pending command from current pages or new CLI limits.
        self.recover(&mut metrics.recovery).await?;
        self.run_recovered(reports, metrics).await
    }

    pub async fn run_recovered(
        &self,
        reports: &mut BTreeMap<String, TableReport>,
        metrics: &mut Metrics,
    ) -> Result<()> {
        if self.page_size == 0 || self.page_size > MAX_ITEM_PAGE {
            return Err(Failure("source_page"));
        }
        if !(1..=batching::MAX_BATCH_MUTATIONS).contains(&self.batch_target) {
            return Err(Failure("batch_target"));
        }
        let scope = self.scope()?;
        let progress = self.journal.scope_progress(&scope, self.write).await?;
        let prior_receipts = self.journal.has_receipts().await?;
        let completed = progress.len() == TABLES.len() * 2 && progress.values().all(|p| p.done);
        // A completed import and every audit always verify the full selected source.
        let seek = self.write && !completed;
        for links in [false, true] {
            for table in TABLES {
                let started = Instant::now();
                let timing = metrics
                    .tables
                    .entry(format!(
                        "{}/{}",
                        if links { "edges" } else { "entities" },
                        table.name
                    ))
                    .or_default();
                let normal = &mut metrics.normal;
                let journal_before = normal.journal_prepare_seconds + normal.journal_finish_seconds;
                let apply_before = normal.apply_seconds;
                let report = reports.get_mut(table.name).ok_or(Failure("report"))?;
                let mut through = if seek {
                    progress.get(&(links, table.name.to_owned())).cloned()
                } else {
                    None
                }
                .unwrap_or_else(|| Progress::new(links, table.name));
                if !links {
                    report.selected += through.seen;
                    report.rows_resumed += through.seen;
                }
                report.entities_resumed += through.counts.entities;
                report.edges_resumed += through.counts.edges;
                report.skipped_endpoints += through.counts.skipped;
                report.source_path_unproven += through.counts.source_path_unproven;
                if !table.produces(links) {
                    let selected = report.source_total.min(self.limit.unwrap_or(u64::MAX));
                    if !links {
                        report.selected += selected
                            .checked_sub(through.seen)
                            .ok_or(Failure("source_pagination"))?;
                    }
                    if seek && !through.done {
                        self.check_cancel()?;
                        through.cursor = self.source.last_selected_key(*table, selected).await?;
                        through.seen = selected;
                        through.done = true;
                        self.source.evidence()?;
                        self.journal.advance(&scope, &through).await?;
                    }
                    timing.elapsed_seconds = started.elapsed().as_secs_f64();
                    continue;
                }
                if through.seen != 0 {
                    self.audit_resumed_prefix(&through, report).await?;
                }
                if through.done {
                    timing.elapsed_seconds = started.elapsed().as_secs_f64();
                    continue;
                }
                let mut batch = Batch::new(scope.clone(), self.batch_target)?;
                let mut window = EdgeWindow::new(&scope);
                loop {
                    self.check_cancel()?;
                    self.source.evidence()?;
                    let remaining = self.limit.unwrap_or(u64::MAX).saturating_sub(through.seen);
                    if remaining == 0 {
                        break;
                    }
                    let size = u64::from(self.page_size).min(remaining) as u32;
                    let page_start = Instant::now();
                    let page = self
                        .source
                        .page_after(*table, through.cursor.as_deref(), size)
                        .await?;
                    timing.source_page_seconds += page_start.elapsed().as_secs_f64();
                    timing.source_pages += 1;
                    if page.is_empty() {
                        break;
                    }
                    let mut keys = BTreeSet::new();
                    if page.iter().any(|row| !keys.insert(row.key.as_str())) {
                        return Err(Failure("duplicate_source_phase"));
                    }
                    if links {
                        let ready = self
                            .links_page(&page, &mut through, prior_receipts, &mut window, report)
                            .await?;
                        let mut saved_through = None;
                        for (marker, plans) in ready {
                            self.queue_edges(plans.into_iter(), &mut batch, report, normal)
                                .await?;
                            if let Some(marker) = marker {
                                saved_through = Some(marker.seen);
                                if seek {
                                    batch.through(marker);
                                }
                            }
                            self.flush(&mut batch, report, normal).await?;
                        }
                        if seek && window.is_empty() && saved_through != Some(through.seen) {
                            batch.through(through.clone());
                            self.flush(&mut batch, report, normal).await?;
                        }
                    } else {
                        self.entities_page(
                            &page,
                            &mut through,
                            PageReceipts {
                                track_progress: seek,
                                check_existing: prior_receipts,
                            },
                            &mut batch,
                            report,
                            normal,
                        )
                        .await?;
                        if seek && batch.is_empty() {
                            self.flush(&mut batch, report, normal).await?;
                        }
                    }
                }
                if through.seen != report.source_total.min(self.limit.unwrap_or(u64::MAX)) {
                    return Err(Failure("source_pagination"));
                }
                self.queue_edges(window.drain(), &mut batch, report, normal)
                    .await?;
                through.done = true;
                if seek {
                    batch.through(through);
                }
                self.flush(&mut batch, report, normal).await?;
                timing.elapsed_seconds = started.elapsed().as_secs_f64();
                timing.journal_seconds =
                    normal.journal_prepare_seconds + normal.journal_finish_seconds - journal_before;
                timing.apply_seconds = normal.apply_seconds - apply_before;
            }
        }
        self.source.evidence()?;
        Ok(())
    }

    pub(super) fn scope(&self) -> Result<Scope> {
        let space = self.library.space();
        if self.candidate.is_none() && space.workspace_id != self.source.source_id {
            return Err(Failure("source_changed"));
        }
        Ok(Scope {
            source_id: self.source.source_id.clone(),
            source_evidence: self.source.evidence()?,
            space,
            mapping_version: MAPPING_VERSION,
            limit: self.limit,
        })
    }

    async fn audit_resumed_prefix(
        &self,
        progress: &Progress,
        report: &mut TableReport,
    ) -> Result<()> {
        // Finish commits before sampling. A crash in that gap must not remove the
        // import's original bounded audit, even when the watermark skips the row.
        let verifier = Self {
            write: false,
            ..*self
        };
        let table = *TABLES
            .iter()
            .find(|table| table.name == progress.table)
            .ok_or(Failure("journal_progress"))?;
        let page = self
            .source
            .page_after(table, None, progress.seen.min(SAMPLES_PER_TABLE) as u32)
            .await?;
        let mut sampled = TableReport::default();
        let mut through = Progress::new(progress.links, &progress.table);
        let mut batch = Batch::new(self.scope()?, self.batch_target)?;
        let mut metrics = BatchMetrics::default();
        if progress.links {
            let mut window = EdgeWindow::new(&self.scope()?);
            verifier
                .links_page(&page, &mut through, true, &mut window, &mut sampled)
                .await?;
        } else {
            verifier
                .entities_page(
                    &page,
                    &mut through,
                    PageReceipts {
                        track_progress: false,
                        check_existing: true,
                    },
                    &mut batch,
                    &mut sampled,
                    &mut metrics,
                )
                .await?;
        }
        report.entities_sampled += sampled.entities_sampled;
        report.edges_sampled += sampled.edges_sampled;
        Ok(())
    }

    fn check_cancel(&self) -> Result<()> {
        if self.cancel.is_cancelled() {
            Err(Failure("cancelled"))
        } else {
            Ok(())
        }
    }

    #[cfg(test)]
    fn command(&self, row: &Row, phase: &str) -> Result<String> {
        Ok(format!(
            "file-store:{}",
            digest(&(&self.source.source_id, row.table.name, &row.key, phase))?
        ))
    }

    #[cfg(test)]
    fn pending(
        &self,
        row: &Row,
        phase: &str,
        mutation: ItemMutation,
        output: Output,
    ) -> Result<Pending> {
        Ok(Pending {
            source_id: self.source.source_id.clone(),
            scope: self.scope()?,
            through: None,
            space: self.library.space(),
            command_id: self.command(row, phase)?,
            expected_version: None,
            mutations: vec![mapping::initial_property_registers(), mutation],
            records: vec![PendingRecord {
                phase: phase.into(),
                source_table: row.table.name.into(),
                source_key: row.key.clone(),
                fingerprint: row.fingerprint.clone(),
                output,
            }],
        })
    }

    async fn apply_pending(&self, pending: &Pending) -> Result<ItemMutationResult> {
        if pending.scope.mapping_version != MAPPING_VERSION {
            return Err(Failure("facts_mapping_version"));
        }
        if pending.space != self.library.space() {
            return Err(Failure("journal_identity"));
        }
        let result = self
            .library
            .apply(
                pending.command_id.clone(),
                pending.expected_version.clone(),
                pending.mutations.clone(),
            )
            .await
            .map_err(command_apply_failure)?;
        if !result.receipt.durable || !result.receipt.applied {
            return Err(Failure("command_receipt"));
        }
        Ok(result)
    }

    async fn apply_measured(
        &self,
        pending: &Pending,
        metrics: &mut BatchMetrics,
    ) -> Result<ItemMutationResult> {
        let entities = pending
            .records
            .iter()
            .filter(|record| matches!(record.output, Output::Item { .. }))
            .count() as u64;
        let edges = pending
            .records
            .iter()
            .filter(|record| matches!(record.output, Output::Edge { .. }))
            .count() as u64;
        metrics.apply_calls += 1;
        metrics.entity_batches += u64::from(pending.records.len() as u64 != edges);
        metrics.edge_batches += u64::from(edges != 0);
        metrics.max_mutations = metrics.max_mutations.max(pending.records.len() as u64);
        let start = Instant::now();
        let applied = self.apply_pending(pending).await;
        metrics.apply_seconds += start.elapsed().as_secs_f64();
        let result = applied?;
        if let Some(candidate) = self.candidate {
            candidate
                .frontier
                .replace(Some(result.state.applied_version.clone()));
        }
        if result.receipt.duplicate {
            metrics.duplicate_batches += 1;
            metrics.duplicate_mutations += pending.records.len() as u64;
        } else {
            metrics.applied_batches += 1;
            metrics.applied_mutations += pending.records.len() as u64;
            metrics.applied_entities += entities;
            metrics.applied_edges += edges;
        }
        Ok(result)
    }

    async fn finish_measured(
        &self,
        pending: &Pending,
        result: &ItemMutationResult,
        retain: bool,
        metrics: &mut BatchMetrics,
    ) -> Result<Vec<Saved>> {
        metrics.finish_calls += 1;
        let start = Instant::now();
        let finished = self.journal.finish(pending, result, retain).await;
        metrics.journal_finish_seconds += start.elapsed().as_secs_f64();
        finished
    }

    pub async fn recover(&self, metrics: &mut BatchMetrics) -> Result<()> {
        while let Some(pending) = self.journal.next_pending().await? {
            if !self.write {
                return Err(Failure("pending_command"));
            }
            self.check_cancel()?;
            let result = match self.apply_measured(&pending, metrics).await {
                Err(Failure("command_apply:stale_version"))
                    if self.candidate.is_some() && pending.expected_version.is_some() =>
                {
                    self.check_pending_source(&pending).await?;
                    self.journal.discard_stale(&pending).await?;
                    metrics.stale_batches += 1;
                    continue;
                }
                result => result?,
            };
            let source_check = self.check_pending_source(&pending).await;
            self.finish_measured(&pending, &result, source_check.is_err(), metrics)
                .await?;
            source_check?;
        }
        Ok(())
    }

    async fn check_pending_source(&self, pending: &Pending) -> Result<()> {
        let mut changed = pending.source_id != self.source.source_id
            || pending.scope.source_evidence != self.source.evidence()?;
        let mut checked = BTreeSet::new();
        for record in &pending.records {
            if !checked.insert((&record.source_table, &record.source_key)) {
                continue;
            }
            let row = self
                .source
                .by_key(&record.source_table, &record.source_key)
                .await?;
            changed |= row.is_none_or(|row| row.fingerprint != record.fingerprint);
        }
        if changed {
            Err(Failure("source_changed"))
        } else {
            Ok(())
        }
    }

    async fn flush(
        &self,
        batch: &mut Batch,
        report: &mut TableReport,
        metrics: &mut BatchMetrics,
    ) -> Result<()> {
        self.check_cancel()?;
        if batch.is_empty() {
            if let Some(progress) = batch.take_progress() {
                self.journal.advance(&self.scope()?, &progress).await?;
            }
            return Ok(());
        }
        let (pending, samples) = batch.take()?;
        if let Some(candidate) = self.candidate {
            // Recheck new File revisions after a stop between importer sessions.
            candidate
                .check_new_files(self.library, pending.record_mutations()?)
                .await?;
        }
        let (result, saved) = self.commit(&pending, metrics).await?;
        if saved.len() != pending.records.len() || samples.len() != saved.len() {
            return Err(Failure("command_receipt"));
        }
        for (((mutation, saved), record), sample) in pending
            .record_mutations()?
            .iter()
            .zip(&saved)
            .zip(&pending.records)
            .zip(samples)
        {
            self.record_count(mutation, report, result.receipt.duplicate);
            if sample {
                self.audit_mutation(mutation, saved, record, report).await?;
            }
        }
        Ok(())
    }

    async fn commit(
        &self,
        pending: &Pending,
        metrics: &mut BatchMetrics,
    ) -> Result<(ItemMutationResult, Vec<Saved>)> {
        self.check_cancel()?;
        if self.candidate.is_some() {
            batching::command_len(pending)?;
        }
        metrics.prepare_calls += 1;
        let start = Instant::now();
        let prepared = self.journal.prepare(pending).await;
        metrics.journal_prepare_seconds += start.elapsed().as_secs_f64();
        prepared?;
        // Do not cancel between durable prepare, apply and atomic receipt saving.
        // Any unknown result leaves this exact full command for startup recovery.
        let result = self.apply_measured(pending, metrics).await?;
        let source_check = self.source.evidence();
        let saved = self
            .finish_measured(pending, &result, source_check.is_err(), metrics)
            .await?;
        source_check?;
        Ok((result, saved))
    }

    fn record_count(&self, mutation: &ItemMutation, report: &mut TableReport, reused: bool) {
        match (mutation, reused) {
            (ItemMutation::Create { .. }, false) => report.entities_created += 1,
            (ItemMutation::Create { .. }, true) => report.entities_reused += 1,
            (ItemMutation::Link { .. }, false) => report.edges_created += 1,
            (ItemMutation::Link { .. }, true) => report.edges_reused += 1,
            _ => unreachable!("planned mutations are creates or links"),
        }
    }

    async fn reused(
        &self,
        plan: &Planned,
        saved: Option<&Saved>,
        report: &mut TableReport,
    ) -> Result<bool> {
        let record = &plan.record;
        if let Some(saved) = saved {
            if saved.fingerprint != record.fingerprint {
                return Err(Failure("source_changed"));
            }
            if let Output::Edge {
                source,
                target,
                relation,
                ..
            } = &record.output
                && (source != &ItemRef::Id(saved.source.clone().ok_or(Failure("source_changed"))?)
                    || target
                        != &ItemRef::Id(saved.target.clone().ok_or(Failure("source_changed"))?)
                    || saved.relation.as_ref() != Some(relation))
            {
                return Err(Failure("source_changed"));
            }
            self.record_count(&plan.mutation, report, true);
            if plan.sample {
                self.audit_mutation(&plan.mutation, saved, &plan.record, report)
                    .await?;
            }
            return Ok(true);
        }
        if !self.write {
            return Err(Failure(match plan.record.output {
                Output::Item { .. } | Output::BoundItem { .. } => "missing_entity_receipt",
                Output::Edge { .. } => "missing_edge_receipt",
            }));
        }
        Ok(false)
    }

    async fn queue_new(
        &self,
        plan: Planned,
        batch: &mut Batch,
        report: &mut TableReport,
        metrics: &mut BatchMetrics,
    ) -> Result<()> {
        let push = |batch: &mut Batch, plan| match self.candidate {
            Some(candidate) => batch.try_push(plan, candidate.frontier.borrow().as_ref()),
            None => batch.try_push(plan, None),
        };
        if let Some(plan) = push(batch, plan)? {
            self.flush(batch, report, metrics).await?;
            if push(batch, plan)?.is_some() {
                return Err(Failure("command_capacity"));
            }
        }
        Ok(())
    }

    async fn queue_edges(
        &self,
        plans: impl Iterator<Item = Planned>,
        batch: &mut Batch,
        report: &mut TableReport,
        metrics: &mut BatchMetrics,
    ) -> Result<()> {
        for plan in plans {
            self.queue_new(plan, batch, report, metrics).await?;
        }
        Ok(())
    }

    async fn bound_entity(
        &self,
        row: &Row,
        candidate: &Candidate,
        binding: &super::candidate::Binding,
        previous: Option<&Saved>,
        report: &mut TableReport,
        metrics: &mut BatchMetrics,
    ) -> Result<()> {
        let mutations = candidate
            .merge(self.library, self.source, row, binding)
            .await?;
        if let Some(saved) = previous {
            if saved.fingerprint != row.fingerprint
                || saved.id != binding.item_id
                || !mutations.is_empty()
            {
                return Err(Failure("candidate_bound_audit"));
            }
        } else {
            if !self.write {
                return Err(Failure("missing_entity_receipt"));
            }
            if mutations.is_empty() {
                return Err(Failure("candidate_missing_journal"));
            }
            let scope = self.scope()?;
            let record = PendingRecord {
                phase: "entity".into(),
                source_table: row.table.name.into(),
                source_key: row.key.clone(),
                fingerprint: row.fingerprint.clone(),
                output: Output::BoundItem {
                    id: binding.item_id.clone(),
                },
            };
            let command_id = format!(
                "file-store:bound:{}",
                digest(&(&scope.space, &scope.source_id, &record, &mutations))?
            );
            let pending = Pending {
                source_id: scope.source_id.clone(),
                space: scope.space.clone(),
                scope,
                through: None,
                command_id,
                expected_version: candidate.frontier.borrow().clone(),
                mutations,
                records: vec![record],
            };
            self.commit(&pending, metrics).await?;
            if !candidate
                .merge(self.library, self.source, row, binding)
                .await?
                .is_empty()
            {
                return Err(Failure("candidate_bound_audit"));
            }
        }
        report.entities_reused += 1;
        report.entities_sampled += 1;
        Ok(())
    }

    async fn entities_page(
        &self,
        page: &[Row],
        through: &mut Progress,
        receipts: PageReceipts,
        batch: &mut Batch,
        report: &mut TableReport,
        metrics: &mut BatchMetrics,
    ) -> Result<()> {
        let keys = page
            .iter()
            .map(|row| Key::new("entity", row.table.name, &row.key))
            .collect::<Vec<_>>();
        let saved = if receipts.check_existing {
            self.journal.get_many(&keys).await?
        } else {
            BTreeMap::new()
        };
        for row in page {
            self.check_cancel()?;
            report.selected += 1;
            if let Some(candidate) = self.candidate
                && let Some(binding) = candidate.binding(row.table.name, &row.key)
            {
                self.flush(batch, report, metrics).await?;
                self.bound_entity(
                    row,
                    candidate,
                    binding,
                    saved.get(&Key::new("entity", row.table.name, &row.key)),
                    report,
                    metrics,
                )
                .await?;
                through.counts.entities += 1;
            } else if let Some(mutation) = mapping::entity(&self.source.source_id, row)? {
                let plan = Planned::new(row, "entity", mutation, through.seen < SAMPLES_PER_TABLE)?;
                if !self
                    .reused(
                        &plan,
                        saved.get(&Key::new("entity", row.table.name, &row.key)),
                        report,
                    )
                    .await?
                {
                    self.queue_new(plan, batch, report, metrics).await?;
                }
                through.counts.entities += 1;
            }
            through.seen += 1;
            through.cursor = Some(row.key.clone());
            if receipts.track_progress {
                batch.through(through.clone());
            }
        }
        Ok(())
    }

    #[cfg(test)]
    async fn entity(&self, row: &Row, report: &mut TableReport, sample: bool) -> Result<()> {
        let mut through = Progress::new(false, row.table.name);
        through.seen = if sample { 0 } else { SAMPLES_PER_TABLE };
        let mut batch = Batch::new(self.scope()?, self.batch_target)?;
        let mut metrics = BatchMetrics::default();
        self.entities_page(
            std::slice::from_ref(row),
            &mut through,
            PageReceipts {
                track_progress: false,
                check_existing: true,
            },
            &mut batch,
            report,
            &mut metrics,
        )
        .await?;
        self.flush(&mut batch, report, &mut metrics).await
    }

    async fn links_page(
        &self,
        page: &[Row],
        through: &mut Progress,
        prior_receipts: bool,
        window: &mut EdgeWindow,
        report: &mut TableReport,
    ) -> Result<Vec<(Option<Progress>, Vec<Planned>)>> {
        let mut ready = Vec::new();
        let plans = mapping::links_page(self.source, page).await?;
        let mut keys = BTreeSet::new();
        for (row, links) in page.iter().zip(&plans) {
            if !links.is_empty() && mapping::source_slot(row).is_none() {
                keys.insert(Key::new("entity", row.table.name, &row.key));
            }
            for link in links {
                if prior_receipts {
                    keys.insert(Key::new(
                        &format!("link:{}", link.slot),
                        row.table.name,
                        &row.key,
                    ));
                }
                for reference in link.references() {
                    keys.insert(Key::new(reference.phase, reference.table, &reference.key));
                }
            }
        }
        let keys = keys.into_iter().collect::<Vec<_>>();
        let saved = self.journal.link_receipts(&keys).await?;
        for (row, mut links) in page.iter().zip(plans) {
            self.check_cancel()?;
            if row.table.name == "view_edge_sources"
                && !links.iter().any(|link| link.slot == "source_path")
            {
                report.source_path_unproven += 1;
                through.counts.source_path_unproven += 1;
            }
            let mut slots = BTreeSet::new();
            if links.iter().any(|link| !slots.insert(link.slot)) {
                return Err(Failure("duplicate_source_phase"));
            }
            if links.is_empty() {
                through.seen += 1;
                through.cursor = Some(row.key.clone());
                continue;
            }
            let mut row_counts = Counts::default();
            let source_slot = mapping::source_slot(row);
            let mut anchor = if let Some(slot) = source_slot {
                // The primary assertion owns the row even if mapping code later
                // changes link order. All dependent assertions follow it.
                let index = links
                    .iter()
                    .position(|link| link.slot == slot)
                    .ok_or(Failure("source_record_anchor"))?;
                links.swap(0, index);
                None
            } else {
                let saved = saved
                    .get(&Key::new("entity", row.table.name, &row.key))
                    .ok_or(Failure("source_record_anchor"))?;
                if saved.fingerprint != row.fingerprint
                    || saved.source.is_some()
                    || saved.target.is_some()
                    || saved.relation.is_some()
                {
                    return Err(Failure("source_record_mismatch"));
                }
                Some(Anchor::Item {
                    id: saved.id.clone(),
                })
            };
            let link_count = links.len() as u64;
            for link in links {
                self.check_cancel()?;
                let owns_row = source_slot == Some(link.slot);
                // All endpoints belong to the completed entity phase or to a
                // previous table's committed entry assertions.
                let from = saved.get(&Key::new(
                    link.source.phase,
                    link.source.table,
                    &link.source.key,
                ));
                let to = saved.get(&Key::new(
                    link.target.phase,
                    link.target.table,
                    &link.target.key,
                ));
                let entry = link.entry.as_ref().and_then(|entry| {
                    saved
                        .get(&Key::new(entry.phase, entry.table, &entry.key))
                        .map(|saved| saved.id.clone())
                });
                let resolved_facts = link
                    .fact_refs
                    .iter()
                    .filter_map(|(name, reference)| {
                        saved
                            .get(&Key::new(reference.phase, reference.table, &reference.key))
                            .map(|saved| (*name, saved.id.clone()))
                    })
                    .collect::<BTreeMap<_, _>>();
                let (Some(from), Some(to)) = (from, to) else {
                    if self.limit.is_some() {
                        // Do not publish a derived assertion without its full row.
                        if owns_row {
                            report.skipped_endpoints += link_count;
                            row_counts.skipped += link_count;
                            break;
                        }
                        report.skipped_endpoints += 1;
                        row_counts.skipped += 1;
                        continue;
                    }
                    return Err(Failure("missing_endpoint"));
                };
                if link.entry.is_some() && entry.is_none() {
                    if self.limit.is_some() {
                        if owns_row {
                            report.skipped_endpoints += link_count;
                            row_counts.skipped += link_count;
                            break;
                        }
                        report.skipped_endpoints += 1;
                        row_counts.skipped += 1;
                        continue;
                    }
                    return Err(Failure("missing_entry"));
                }
                if resolved_facts.len() != link.fact_refs.len() {
                    if self.limit.is_some() {
                        if owns_row {
                            report.skipped_endpoints += link_count;
                            row_counts.skipped += link_count;
                            break;
                        }
                        report.skipped_endpoints += 1;
                        row_counts.skipped += 1;
                        continue;
                    }
                    return Err(Failure("missing_fact_reference"));
                }
                let phase = format!("link:{}", link.slot);
                let primary = if owns_row {
                    Some(Anchor::Edge {
                        parent: from.id.clone(),
                        child: to.id.clone(),
                        relation: link.relation.clone(),
                        assertion: link.provenance(&self.source.source_id, row)?,
                    })
                } else {
                    if anchor.is_none() {
                        return Err(Failure("source_record_anchor"));
                    }
                    None
                };
                let mutation = link.mutation(
                    &self.source.source_id,
                    row,
                    (from.id.clone(), to.id.clone()),
                    entry,
                    if owns_row { None } else { anchor.as_ref() },
                    &resolved_facts,
                )?;
                let plan = Planned::new(row, &phase, mutation, through.seen < SAMPLES_PER_TABLE)?;
                if !self
                    .reused(
                        &plan,
                        saved.get(&Key::new(&phase, row.table.name, &row.key)),
                        report,
                    )
                    .await?
                {
                    window.push(plan)?;
                }
                row_counts.edges += 1;
                if let Some(primary) = primary {
                    anchor = Some(primary);
                }
            }
            through.counts.edges += row_counts.edges;
            through.counts.skipped += row_counts.skipped;
            through.seen += 1;
            through.cursor = Some(row.key.clone());
            window.note_row();
            while let Some((drained_all, plans)) = window.take_ready(self.batch_target) {
                ready.push((drained_all.then(|| through.clone()), plans));
            }
        }
        Ok(ready)
    }

    async fn audit_mutation(
        &self,
        mutation: &ItemMutation,
        saved: &Saved,
        record: &PendingRecord,
        report: &mut TableReport,
    ) -> Result<()> {
        match mutation {
            ItemMutation::Create {
                kind,
                types,
                title,
                properties,
                file,
                ..
            } => {
                let item = self
                    .library
                    .get(saved.id.clone())
                    .await
                    .map_err(|_| Failure("entity_audit"))?;
                let mut types = types.clone();
                types.sort();
                let mut actual_types = item.summary.types.clone();
                actual_types.sort();
                if !item.summary.alive
                    || item.summary.kind != *kind
                    || actual_types != types
                    || item.summary.title != *title
                    || item.summary.file != *file
                    || item.properties != *properties
                {
                    return Err(Failure("entity_audit"));
                }
                self.audit_source(&item.properties, saved, record).await?;
                report.entities_sampled += 1;
            }
            ItemMutation::Link {
                properties,
                name,
                types,
                relation,
                ..
            } => {
                let provenance = properties
                    .get(mapping::ASSERTION_KEY)
                    .and_then(serde_json::Value::as_str)
                    .ok_or(Failure("edge_plan"))?;
                let parent = saved.source.as_ref().ok_or(Failure("edge_plan"))?;
                let child = saved.target.as_ref().ok_or(Failure("edge_plan"))?;
                let actual = self
                    .audit_edge(
                        ItemQueryScope::Children {
                            parent: parent.clone(),
                            relation: relation.clone(),
                        },
                        provenance,
                        saved,
                        name,
                        types,
                        properties,
                    )
                    .await?;
                self.audit_edge(
                    ItemQueryScope::Parents {
                        child: child.clone(),
                        relation: relation.clone(),
                    },
                    provenance,
                    saved,
                    name,
                    types,
                    properties,
                )
                .await?;
                self.audit_source(&actual, saved, record).await?;
                report.edges_sampled += 1;
            }
            _ => return Err(Failure("batch_plan")),
        }
        Ok(())
    }

    async fn audit_source(
        &self,
        properties: &ItemProperties,
        saved: &Saved,
        record: &PendingRecord,
    ) -> Result<()> {
        let row = self
            .source
            .by_key(&record.source_table, &record.source_key)
            .await?
            .ok_or(Failure("source_changed"))?;
        if row.fingerprint != record.fingerprint || saved.fingerprint != record.fingerprint {
            return Err(Failure("source_changed"));
        }
        source_records::resolve(self.library, properties)
            .await?
            .check(&self.source.source_id, &row)
    }

    async fn audit_edge(
        &self,
        scope: ItemQueryScope,
        provenance: &str,
        saved: &Saved,
        name: &str,
        types: &[String],
        properties: &ItemProperties,
    ) -> Result<ItemProperties> {
        let page = self
            .library
            .query(
                ItemQuery {
                    scope,
                    predicate: ItemPredicate::ScopeEdge {
                        predicate: ItemFilter {
                            types: Vec::new(),
                            properties: vec![ItemPropertyFilter {
                                path: vec![mapping::ASSERTION_KEY.into()],
                                operator: ItemPropertyOperator::Eq,
                                value: ItemScalar::String(provenance.into()),
                            }],
                        }
                        .into(),
                    },
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await
            .map_err(|_| Failure("edge_audit"))?;
        if page.has_more || page.entries.len() != 1 {
            return Err(Failure("edge_audit"));
        }
        let edge = page.entries[0].edge.as_ref().ok_or(Failure("edge_audit"))?;
        if edge.id != saved.id
            || Some(&edge.parent) != saved.source.as_ref()
            || Some(&edge.child) != saved.target.as_ref()
            || Some(edge.relation.as_str()) != saved.relation.as_deref()
            || !edge.alive
            || !edge.visible
            || edge.name != name
            || edge.types.as_slice() != types
            || edge.properties != *properties
        {
            return Err(Failure("edge_audit"));
        }
        Ok(edge.properties.clone())
    }
}
