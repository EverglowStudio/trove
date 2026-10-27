use super::{
    Failure, Result, TableReport, digest,
    journal::{Journal, Output, Pending, PendingRecord, Saved},
    mapping,
    source::{Row, Source, TABLES},
    source_records::{self, Anchor},
};
use batching::{Batch, Planned};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};
use trove_core::library::{ItemMutation, ItemMutationResult, ItemProperties, ItemRef, Library};
use weft_core::items::{
    ItemFilter, ItemPropertyFilter, ItemPropertyOperator, ItemQuery, ItemQueryScope, ItemScalar,
    MAX_ITEM_PAGE,
};

const SAMPLES_PER_TABLE: u64 = 8;

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

// Process-local, fixed-category counters; no command IDs, source keys or samples.
use serde::Serialize;

#[derive(Default, Debug, Serialize)]
pub struct Metrics {
    pub normal: BatchMetrics,
    pub recovery: BatchMetrics,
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
    pub duplicate_mutations: u64,
    pub journal_prepare_seconds: f64,
    pub apply_seconds: f64,
    pub journal_finish_seconds: f64,
}

mod batching {
    //! Bounded page-local command assembly. No business identity index is retained.
    use super::{Failure, Output, Pending, PendingRecord, Result, Row, digest};
    use serde::Serialize;
    use std::io::{self, Write};
    use trove_core::library::{ItemMutation, ItemSpaceKey, ItemVersion};
    use weft_storage::items::{
        MAX_ITEM_COMMAND_BYTES, MAX_ITEM_MUTATIONS, MAX_ITEM_PROPERTIES_BYTES,
    };

    pub const MAX_BATCH_MUTATIONS: usize = if MAX_ITEM_MUTATIONS < 128 {
        MAX_ITEM_MUTATIONS
    } else {
        128
    };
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
            encoded_len(properties, MAX_ITEM_PROPERTIES_BYTES)
                .map_err(|_| Failure("source_capacity"))?;
            Ok(Self {
                mutation,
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

        fn rename(&mut self, id: String) {
            match &mut self.mutation {
                ItemMutation::Create { temp_id, .. } | ItemMutation::Link { temp_id, .. } => {
                    *temp_id = id.clone()
                }
                _ => unreachable!("planned mutations are creates or links"),
            }
            match &mut self.record.output {
                Output::Item { temp_id } | Output::Edge { temp_id, .. } => *temp_id = id,
            }
        }
    }

    pub struct Batch {
        pending: Pending,
        samples: Vec<bool>,
        empty_bytes: usize,
        mutation_bytes: usize,
    }

    impl Batch {
        pub fn new(source_id: &str, space: ItemSpaceKey) -> Result<Self> {
            let pending = Pending {
                source_id: source_id.into(),
                space,
                command_id: format!("{COMMAND_PREFIX}{}", "0".repeat(64)),
                expected_version: None::<ItemVersion>,
                mutations: Vec::new(),
                records: Vec::new(),
            };
            let empty_bytes = command_len(&pending)?;
            Ok(Self {
                pending,
                samples: Vec::new(),
                empty_bytes,
                mutation_bytes: 0,
            })
        }

        pub fn is_empty(&self) -> bool {
            self.pending.mutations.is_empty()
        }

        pub fn contains(&self, phase: &str, table: &str, key: &str) -> bool {
            self.pending.records.iter().any(|record| {
                record.phase == phase && record.source_table == table && record.source_key == key
            })
        }

        /// Return an unqueued plan when the current batch must be flushed. Re-adding it
        /// starts with a fresh unique temp ID, and measures that actual encoding again.
        pub fn try_push(&mut self, mut plan: Planned) -> Result<Option<Planned>> {
            if self.contains(
                &plan.record.phase,
                &plan.record.source_table,
                &plan.record.source_key,
            ) {
                return Err(Failure("duplicate_source_phase"));
            }
            plan.rename(format!("m{}", self.pending.mutations.len()));
            let bytes = encoded_len(&plan.mutation, MAX_ITEM_COMMAND_BYTES)?;
            let commas = self.pending.mutations.len();
            if self.pending.mutations.len() == MAX_BATCH_MUTATIONS
                || self.empty_bytes + self.mutation_bytes + bytes + commas > MAX_ITEM_COMMAND_BYTES
            {
                if self.is_empty() {
                    return Err(Failure("command_capacity"));
                }
                return Ok(Some(plan));
            }
            self.mutation_bytes += bytes;
            self.pending.mutations.push(plan.mutation);
            self.pending.records.push(plan.record);
            self.samples.push(plan.sample);
            Ok(None)
        }

        pub fn take(&mut self) -> Result<(Pending, Vec<bool>)> {
            let replacement = Self::new(&self.pending.source_id, self.pending.space.clone())?;
            let mut batch = std::mem::replace(self, replacement);
            // The command covers the exact source set, payload and scope, not a page
            // number. Original pending commands always bypass this assembly on restart.
            batch.pending.command_id = format!(
                "{COMMAND_PREFIX}{}",
                digest(&(
                    &batch.pending.source_id,
                    &batch.pending.space,
                    &batch.pending.records,
                    &batch.pending.mutations,
                ))?
            );
            command_len(&batch.pending)?;
            Ok((batch.pending, batch.samples))
        }
    }
}

pub struct Engine<'a> {
    pub source: &'a Source,
    pub journal: &'a Journal,
    pub library: &'a Library,
    pub page_size: u32,
    pub limit: Option<u64>,
    pub write: bool,
    pub cancel: &'a tokio_util::sync::CancellationToken,
}

impl Engine<'_> {
    #[cfg(test)]
    pub async fn run(&self, reports: &mut BTreeMap<String, TableReport>) -> Result<()> {
        self.run_measured(reports, &mut Metrics::default()).await
    }

    pub async fn run_measured(
        &self,
        reports: &mut BTreeMap<String, TableReport>,
        metrics: &mut Metrics,
    ) -> Result<()> {
        // Never rebuild a pending command from current pages or new CLI limits.
        self.recover(&mut metrics.recovery).await?;
        if self.page_size == 0 || self.page_size > MAX_ITEM_PAGE {
            return Err(Failure("source_page"));
        }
        for links in [false, true] {
            for table in TABLES {
                let report = reports.get_mut(table.name).ok_or(Failure("report"))?;
                let mut after = None;
                let mut seen = 0_u64;
                loop {
                    self.check_cancel()?;
                    let remaining = self.limit.unwrap_or(u64::MAX).saturating_sub(seen);
                    if remaining == 0 {
                        break;
                    }
                    let size = u64::from(self.page_size).min(remaining) as u32;
                    let page = self.source.page(*table, after.as_ref(), size).await?;
                    if page.is_empty() {
                        break;
                    }
                    let mut keys = BTreeSet::new();
                    if page.iter().any(|row| !keys.insert(row.key.as_str())) {
                        return Err(Failure("duplicate_source_phase"));
                    }
                    if links {
                        self.links_page(&page, seen, report, &mut metrics.normal)
                            .await?;
                    } else {
                        self.entities_page(&page, seen, report, &mut metrics.normal)
                            .await?;
                    }
                    seen += page.len() as u64;
                    after = page.last().cloned();
                }
                if !links && seen != report.source_total.min(self.limit.unwrap_or(u64::MAX)) {
                    return Err(Failure("source_pagination"));
                }
            }
        }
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
            space: self.library.space(),
            command_id: self.command(row, phase)?,
            expected_version: None,
            mutations: vec![mutation],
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
        if pending.source_id != self.source.source_id || pending.space != self.library.space() {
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
            .map_err(|_| Failure("command_apply"))?;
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
        let edges = pending.records.len() as u64 - entities;
        metrics.apply_calls += 1;
        metrics.entity_batches += u64::from(entities != 0);
        metrics.edge_batches += u64::from(edges != 0);
        metrics.max_mutations = metrics.max_mutations.max(pending.mutations.len() as u64);
        let start = Instant::now();
        let applied = self.apply_pending(pending).await;
        metrics.apply_seconds += start.elapsed().as_secs_f64();
        let result = applied?;
        if result.receipt.duplicate {
            metrics.duplicate_batches += 1;
            metrics.duplicate_mutations += pending.mutations.len() as u64;
        } else {
            metrics.applied_batches += 1;
            metrics.applied_mutations += pending.mutations.len() as u64;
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

    async fn recover(&self, metrics: &mut BatchMetrics) -> Result<()> {
        while let Some(pending) = self.journal.next_pending().await? {
            if !self.write {
                return Err(Failure("pending_command"));
            }
            self.check_cancel()?;
            let result = self.apply_measured(&pending, metrics).await?;
            let source_check = self.check_pending_source(&pending).await;
            self.finish_measured(&pending, &result, source_check.is_err(), metrics)
                .await?;
            source_check?;
        }
        Ok(())
    }

    async fn check_pending_source(&self, pending: &Pending) -> Result<()> {
        let mut changed = false;
        for record in &pending.records {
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
        if batch.is_empty() {
            return Ok(());
        }
        self.check_cancel()?;
        let (pending, samples) = batch.take()?;
        metrics.prepare_calls += 1;
        let start = Instant::now();
        let prepared = self.journal.prepare(&pending).await;
        metrics.journal_prepare_seconds += start.elapsed().as_secs_f64();
        prepared?;
        // Do not cancel between durable prepare, apply and atomic receipt saving.
        // Any unknown result leaves this exact full command for startup recovery.
        let result = self.apply_measured(&pending, metrics).await?;
        let saved = self
            .finish_measured(&pending, &result, false, metrics)
            .await?;
        if saved.len() != pending.mutations.len() || samples.len() != saved.len() {
            return Err(Failure("command_receipt"));
        }
        for (((mutation, saved), record), sample) in pending
            .mutations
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

    fn record_count(&self, mutation: &ItemMutation, report: &mut TableReport, reused: bool) {
        match (mutation, reused) {
            (ItemMutation::Create { .. }, false) => report.entities_created += 1,
            (ItemMutation::Create { .. }, true) => report.entities_reused += 1,
            (ItemMutation::Link { .. }, false) => report.edges_created += 1,
            (ItemMutation::Link { .. }, true) => report.edges_reused += 1,
            _ => unreachable!("planned mutations are creates or links"),
        }
    }

    async fn queue(
        &self,
        plan: Planned,
        batch: &mut Batch,
        report: &mut TableReport,
        metrics: &mut BatchMetrics,
    ) -> Result<()> {
        let record = &plan.record;
        if batch.contains(&record.phase, &record.source_table, &record.source_key) {
            return Err(Failure("duplicate_source_phase"));
        }
        if let Some(saved) = self
            .journal
            .get(&record.phase, &record.source_table, &record.source_key)
            .await?
        {
            if saved.fingerprint != record.fingerprint {
                return Err(Failure("source_changed"));
            }
            if let Output::Edge {
                source,
                target,
                relation,
                ..
            } = &record.output
            {
                if source != &ItemRef::Id(saved.source.clone().ok_or(Failure("source_changed"))?)
                    || target
                        != &ItemRef::Id(saved.target.clone().ok_or(Failure("source_changed"))?)
                    || saved.relation.as_ref() != Some(relation)
                {
                    return Err(Failure("source_changed"));
                }
            }
            self.record_count(&plan.mutation, report, true);
            if plan.sample {
                self.audit_mutation(&plan.mutation, &saved, &plan.record, report)
                    .await?;
            }
            return Ok(());
        }
        if !self.write {
            return Err(Failure(match plan.record.output {
                Output::Item { .. } => "missing_entity_receipt",
                Output::Edge { .. } => "missing_edge_receipt",
            }));
        }
        if let Some(plan) = batch.try_push(plan)? {
            self.flush(batch, report, metrics).await?;
            if batch.try_push(plan)?.is_some() {
                return Err(Failure("command_capacity"));
            }
        }
        Ok(())
    }

    async fn entities_page(
        &self,
        page: &[Row],
        seen: u64,
        report: &mut TableReport,
        metrics: &mut BatchMetrics,
    ) -> Result<()> {
        let mut batch = Batch::new(&self.source.source_id, self.library.space())?;
        for (index, row) in page.iter().enumerate() {
            self.check_cancel()?;
            report.selected += 1;
            if let Some(mutation) = mapping::entity(&self.source.source_id, row)? {
                self.queue(
                    Planned::new(
                        row,
                        "entity",
                        mutation,
                        seen + (index as u64) < SAMPLES_PER_TABLE,
                    )?,
                    &mut batch,
                    report,
                    metrics,
                )
                .await?;
            }
        }
        self.flush(&mut batch, report, metrics).await
    }

    #[cfg(test)]
    async fn entity(&self, row: &Row, report: &mut TableReport, sample: bool) -> Result<()> {
        self.entities_page(
            std::slice::from_ref(row),
            if sample { 0 } else { SAMPLES_PER_TABLE },
            report,
            &mut BatchMetrics::default(),
        )
        .await
    }

    async fn links_page(
        &self,
        page: &[Row],
        seen: u64,
        report: &mut TableReport,
        metrics: &mut BatchMetrics,
    ) -> Result<()> {
        let mut batch = Batch::new(&self.source.source_id, self.library.space())?;
        for (index, row) in page.iter().enumerate() {
            self.check_cancel()?;
            let mut links = mapping::links(self.source, row).await?;
            let mut slots = BTreeSet::new();
            if links.iter().any(|link| !slots.insert(link.slot)) {
                return Err(Failure("duplicate_source_phase"));
            }
            if links.is_empty() {
                continue;
            }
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
                let saved = self
                    .journal
                    .get("entity", row.table.name, &row.key)
                    .await?
                    .ok_or(Failure("source_record_anchor"))?;
                if saved.fingerprint != row.fingerprint
                    || saved.source.is_some()
                    || saved.target.is_some()
                    || saved.relation.is_some()
                {
                    return Err(Failure("source_record_mismatch"));
                }
                Some(Anchor::Item { id: saved.id })
            };
            let link_count = links.len() as u64;
            for link in links {
                self.check_cancel()?;
                let owns_row = source_slot == Some(link.slot);
                // A source reference can name a previously queued edge. Its canonical
                // result must be committed before any disk lookup of that reference.
                if [&link.source, &link.target]
                    .into_iter()
                    .chain(link.entry.iter())
                    .any(|reference| {
                        batch.contains(reference.phase, reference.table, &reference.key)
                    })
                {
                    self.flush(&mut batch, report, metrics).await?;
                }
                let from = self
                    .journal
                    .get(link.source.phase, link.source.table, &link.source.key)
                    .await?;
                let to = self
                    .journal
                    .get(link.target.phase, link.target.table, &link.target.key)
                    .await?;
                let entry = if let Some(entry) = &link.entry {
                    self.journal
                        .get(entry.phase, entry.table, &entry.key)
                        .await?
                        .map(|saved| saved.id)
                } else {
                    None
                };
                let (Some(from), Some(to)) = (from, to) else {
                    if self.limit.is_some() {
                        // Do not publish a derived assertion without its full row.
                        if owns_row {
                            report.skipped_endpoints += link_count;
                            break;
                        }
                        report.skipped_endpoints += 1;
                        continue;
                    }
                    return Err(Failure("missing_endpoint"));
                };
                if link.entry.is_some() && entry.is_none() {
                    if self.limit.is_some() {
                        if owns_row {
                            report.skipped_endpoints += link_count;
                            break;
                        }
                        report.skipped_endpoints += 1;
                        continue;
                    }
                    return Err(Failure("missing_entry"));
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
                    from.id,
                    to.id,
                    entry,
                    if owns_row { None } else { anchor.as_ref() },
                )?;
                self.queue(
                    Planned::new(
                        row,
                        &phase,
                        mutation,
                        seen + (index as u64) < SAMPLES_PER_TABLE,
                    )?,
                    &mut batch,
                    report,
                    metrics,
                )
                .await?;
                if let Some(primary) = primary {
                    anchor = Some(primary);
                }
            }
        }
        self.flush(&mut batch, report, metrics).await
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
                    filter: ItemFilter::default(),
                    edge_filter: ItemFilter {
                        types: Vec::new(),
                        properties: vec![ItemPropertyFilter {
                            path: vec![mapping::ASSERTION_KEY.into()],
                            operator: ItemPropertyOperator::Eq,
                            value: ItemScalar::String(provenance.into()),
                        }],
                    },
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
