//! Bounded per-command evidence. Only a durable target receipt can supply a mapping.
//! The index is never used for publication, replay, or authorization.
use super::*;
use crate::store::{
    entities::record as rows,
    records::{self, KIND_JOB_RESULT_PAGE as PAGE, KIND_JOB_RESULTS as HEAD},
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder,
    QuerySelect, Set, sea_query::Cond,
};
use weft_ingest::jobs::{JobStore, PublicationEffect, TargetSnapshot};

const PAGE_SIZE: u32 = 64;
const MAX_RESULTS: u64 = 65_536;
const MAX_PAGES: u64 = 8192;
const MAX_HEADERS: u64 = 16_384;
const TTL_MS: i64 = 14 * 86_400_000;

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    indexed_at_ms: i64,
    attempt: u64,
    total: u64,
    retained: u64,
}

fn expiry(ms: i64) -> String {
    format!("{ms:019}")
}

fn quarantine_failure(code: i32) -> Result<PublicationFailure> {
    use buffa::Enumeration;
    let error_code = TaskErrorCode::from_i32(code).ok_or(Error::Schema)?;
    let code = connectrpc::ErrorCode::from_grpc_code(code as u32).ok_or(Error::Schema)?;
    // Derive the public label from the typed code. Never copy arbitrary stored text.
    Ok(PublicationFailure {
        kind: PublicationFailureKind::Item.into(),
        operation: "subscription_projection".into(),
        diagnostic_label: Some(format!("connect/{}", code.as_str())),
        error_code: Some(error_code.into()),
        ..Default::default()
    })
}

fn project(
    target: TargetSnapshot,
    quarantines: &BTreeMap<String, records::SubscriptionProjectionQuarantine>,
) -> Result<JobResult> {
    let receipt = target.publication.as_ref();
    // mark_projected acknowledges the queue even for a terminally rejected target.
    let quarantine = quarantines.get(&target.key).filter(|entry| {
        entry.source_id == target.source.id && entry.source_version == target.source.version
    });
    let outcome = if quarantine.is_some() {
        "quarantined"
    } else if target.failure.is_some() {
        "failed"
    } else if target.excluded {
        "excluded"
    } else if let Some(receipt) = receipt {
        match receipt.effect {
            PublicationEffect::Created => "created",
            PublicationEffect::Updated => "updated",
            PublicationEffect::Unchanged => "unchanged",
        }
    } else if target.item_id.is_some() {
        "published"
    } else if target.sealed {
        "sealed"
    } else {
        "unresolved"
    };
    let quarantined = quarantine.is_some();
    let file_id = (!target.source.directory)
        .then(|| target.item_id.clone())
        .flatten();
    let mut result = JobResult {
        target_key: target.key,
        version_digest: blake3::hash(target.source.version.as_bytes())
            .to_hex()
            .to_string(),
        item_id: target.item_id,
        entry_id: target.edge_id,
        parent_item_id: target.parent_item_id,
        directory: target.source.directory,
        outcome: outcome.into(),
        bytes: receipt.and_then(|r| r.object.file.as_ref()).map(|f| f.size),
        failure: match quarantine {
            Some(entry) => Some(quarantine_failure(entry.error_code)?),
            None => target.failure.map(public_failure),
        }
        .into(),
        object_revision: receipt.map(|r| r.object.revision),
        first_published_at_ms: receipt.and_then(|r| r.first_published_at_ms),
        replaced_at_ms: receipt.and_then(|r| r.replaced_at_ms),
        projected: target.projected && !quarantined,
        high_water_bytes: target.high_water_bytes,
        file_id,
        quarantined,
        ..Default::default()
    };
    result.outcome_kind = classify_result_outcome(&result).into();
    validate_result(&result)?;
    Ok(result)
}

/// Map a `JobResult` to its typed `JobResultOutcome` classification.
pub fn classify_result_outcome(result: &JobResult) -> JobResultOutcome {
    if result.quarantined || result.outcome == "quarantined" {
        JobResultOutcome::Quarantined
    } else if result.outcome == "failed" {
        JobResultOutcome::Failed
    } else if result.directory {
        JobResultOutcome::Directory
    } else {
        match result.outcome.as_str() {
            "added" | "created" | "published" => JobResultOutcome::Added,
            "updated" => JobResultOutcome::Updated,
            "unchanged" => JobResultOutcome::Unchanged,
            "excluded" | "skipped" => JobResultOutcome::Skipped,
            _ => JobResultOutcome::Unspecified,
        }
    }
}

/// Compute whole-command batch coverage and mapping summary across all job results.
///
/// Only non-quarantined, projected file targets with `Added` or `Updated` outcomes
/// and a durable File ID count toward distinct `imported_file_count` (never raw target
/// count). Distinct authorized visible Work IDs are counted separately in
/// `imported_work_count`, and missing bindings or unprojected files increment
/// `missing_mapping_count`.
pub fn summarize_job_results(
    all_results: &[JobResult],
    confirmed_skips: u64,
    coverage: &str,
    work_ids_by_file: &BTreeMap<String, Vec<String>>,
) -> JobResultsSummary {
    summarize_job_results_with_total(
        all_results,
        confirmed_skips,
        all_results.len() as u64,
        coverage,
        work_ids_by_file,
    )
}

/// Compute whole-command batch coverage and mapping summary across all job results
/// with an authoritative whole-command materialized target count (`materialized_total`).
pub fn summarize_job_results_with_total(
    all_results: &[JobResult],
    confirmed_skips: u64,
    materialized_total: u64,
    coverage: &str,
    work_ids_by_file: &BTreeMap<String, Vec<String>>,
) -> JobResultsSummary {
    const MAX_SUMMARY_IDS: usize = 512;
    let total_targets = materialized_total
        .max(all_results.len() as u64)
        .saturating_add(confirmed_skips);
    let results_expired = matches!(coverage, "expired" | "evicted" | "unavailable");
    if results_expired {
        return JobResultsSummary {
            processed_count: confirmed_skips,
            skipped_count: confirmed_skips,
            confirmed_skip_count: confirmed_skips,
            total_targets,
            results_expired: true,
            ..Default::default()
        };
    }

    let mut processed_count = confirmed_skips;
    let mut added_file_ids = BTreeSet::new();
    let mut updated_file_ids = BTreeSet::new();
    let mut unchanged_count = 0u64;
    let mut skipped_count = confirmed_skips;
    let mut failed_count = 0u64;
    let mut quarantined_count = 0u64;
    let mut directory_count = 0u64;
    let mut missing_mapping_count = 0u64;
    let mut unmapped_file_ids = BTreeSet::new();
    let mut imported_file_ids = BTreeSet::new();
    let mut imported_work_ids = BTreeSet::new();

    for result in all_results {
        let quarantined = result.quarantined || result.outcome == "quarantined";
        let outcome = classify_result_outcome(result);
        if quarantined || outcome == JobResultOutcome::Quarantined {
            quarantined_count += 1;
            if !result.directory {
                processed_count += 1;
            }
            continue;
        }
        if outcome == JobResultOutcome::Failed {
            failed_count += 1;
            if !result.directory {
                processed_count += 1;
            }
            continue;
        }
        if result.directory || outcome == JobResultOutcome::Directory {
            directory_count += 1;
            continue;
        }

        processed_count += 1;
        match outcome {
            JobResultOutcome::Added | JobResultOutcome::Updated => {
                if !result.projected {
                    missing_mapping_count += 1;
                    continue;
                }
                let file_id = result.file_id.as_deref().or(result.item_id.as_deref());
                match file_id {
                    Some(fid) => {
                        let fid_owned = fid.to_owned();
                        imported_file_ids.insert(fid_owned.clone());
                        if outcome == JobResultOutcome::Added {
                            updated_file_ids.remove(&fid_owned);
                            added_file_ids.insert(fid_owned.clone());
                        } else if !added_file_ids.contains(&fid_owned) {
                            updated_file_ids.insert(fid_owned.clone());
                        }
                        match work_ids_by_file.get(fid) {
                            Some(works) if !works.is_empty() => {
                                for work_id in works {
                                    imported_work_ids.insert(work_id.clone());
                                }
                            }
                            _ => {
                                if unmapped_file_ids.insert(fid_owned) {
                                    missing_mapping_count += 1;
                                }
                            }
                        }
                    }
                    None => {
                        missing_mapping_count += 1;
                    }
                }
            }
            JobResultOutcome::Unchanged => unchanged_count += 1,
            JobResultOutcome::Skipped => skipped_count += 1,
            JobResultOutcome::Unspecified => missing_mapping_count += 1,
            JobResultOutcome::Failed
            | JobResultOutcome::Directory
            | JobResultOutcome::Quarantined => {}
        }
    }

    let added_projected_files = added_file_ids.len() as u64;
    let updated_projected_files = updated_file_ids.len() as u64;
    let imported_file_count = imported_file_ids.len() as u64;
    let imported_work_count = imported_work_ids.len() as u64;
    JobResultsSummary {
        processed_count,
        added_projected_files,
        updated_projected_files,
        imported_file_count,
        imported_work_count,
        unchanged_count,
        skipped_count,
        failed_count,
        quarantined_count,
        directory_count,
        missing_mapping_count,
        results_expired: false,
        imported_work_ids: imported_work_ids
            .into_iter()
            .take(MAX_SUMMARY_IDS)
            .collect(),
        imported_file_ids: imported_file_ids
            .into_iter()
            .take(MAX_SUMMARY_IDS)
            .collect(),
        confirmed_skip_count: confirmed_skips,
        total_targets,
        ..Default::default()
    }
}

pub(crate) fn public_failure(failure: weft_ingest::JobFailure) -> PublicationFailure {
    use buffa::Enumeration;
    let mut value = PublicationFailure::from(failure);
    if !matches!(
        value.operation.as_str(),
        "ingest" | "weft:bind-paired-publication" | "subscription_pull"
    ) {
        value.operation.clear();
    }
    // Only exact, typed formats produced by weft-ingest are observable.
    let detail = std::mem::take(&mut value.detail);
    if value.operation == "subscription_pull"
        && let Ok(code) = detail.parse::<connectrpc::ErrorCode>()
    {
        value.error_code = TaskErrorCode::from_i32(code.grpc_code() as i32).map(Into::into);
    }
    if let Some(code) = detail
        .strip_prefix("provider Connect code: ")
        .or_else(|| detail.strip_prefix("context preparation Connect code: "))
    {
        value.error_code = (1..=16).find_map(|n| {
            let known = connectrpc::ErrorCode::from_grpc_code(n)?;
            (format!("{known:?}") == code)
                .then(|| TaskErrorCode::from_i32(n as i32))
                .flatten()
                .map(Into::into)
        });
    }
    if let Some((used, limit)) = detail
        .strip_prefix("reason=file_size_limit observed_bytes=")
        .and_then(|s| s.split_once(" limit_bytes="))
        && let (Ok(used), Ok(limit)) = (used.parse::<u64>(), limit.parse::<u64>())
    {
        value.observed_bytes = Some(used);
        value.limit_bytes = Some(limit);
        value.error_code = Some(TaskErrorCode::ResourceExhausted.into());
    }
    value
}

fn validate_result(value: &JobResult) -> Result<()> {
    if value.quarantine_active.is_some()
        || !super::super::valid_target_key(&value.target_key)
        || !super::super::valid_target_key(&value.version_digest)
        || !matches!(
            value.outcome.as_str(),
            "failed"
                | "excluded"
                | "quarantined"
                | "created"
                | "updated"
                | "unchanged"
                | "published"
                | "sealed"
                | "unresolved"
        )
        || [
            &value.item_id,
            &value.entry_id,
            &value.parent_item_id,
            &value.file_id,
            &value.work_id,
        ]
        .into_iter()
        .flatten()
        .chain(value.work_ids.iter())
        .any(|id| store::uuid(id).is_err())
    {
        return Err(Error::Schema);
    }
    if value.outcome == "quarantined" {
        let failure = value.failure.as_option().ok_or(Error::Schema)?;
        let code = failure.error_code.ok_or(Error::Schema)?.to_i32();
        if value.projected || *failure != quarantine_failure(code)? {
            return Err(Error::Schema);
        }
    } else if value.failure.as_option().is_some_and(|f| {
        !f.detail.is_empty()
            || !matches!(
                f.operation.as_str(),
                "" | "ingest" | "weft:bind-paired-publication" | "subscription_pull"
            )
            || f.diagnostic_label.as_deref().is_some_and(|label| {
                !label.starts_with("publication/")
                    || crate::error::validate_diagnostic_label(label, None).is_none()
            })
    }) {
        return Err(Error::Schema);
    }
    Ok(())
}

fn decode_page(row: &rows::Model) -> Result<Vec<JobResult>> {
    let values: Vec<JobResult> = records::decode_ext(&row.payload)?;
    if values.len() > PAGE_SIZE as usize
        || values.last().map(|v| &v.target_key) != Some(&row.remote_key)
        || values
            .windows(2)
            .any(|pair| pair[0].target_key >= pair[1].target_key)
    {
        return Err(Error::Schema);
    }
    for value in &values {
        validate_result(value)?;
    }
    Ok(values)
}

pub(crate) fn validate_row(row: &rows::Model) -> Result<()> {
    store::uuid(&row.provider).map_err(|_| Error::Schema)?;
    let until = row.workspace.parse::<i64>().map_err(|_| Error::Schema)?;
    if until < 0 || expiry(until) != row.workspace {
        return Err(Error::Schema);
    }
    match row.kind.as_str() {
        HEAD if row.remote_key.is_empty() => {
            let h: Header = records::decode_ext(&row.payload)?;
            if h.retained != h.total.min(MAX_RESULTS)
                || h.indexed_at_ms.saturating_add(TTL_MS) != until
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        PAGE => decode_page(row).map(drop),
        _ => Err(Error::Schema),
    }
}

// Internal extension identity: expiry, command UUID, exclusive page's last target.
// The existing identity index supports both retention and keyset reads.
fn row(kind: &str, until: &str, command: &str, key: &str, payload: Vec<u8>) -> rows::ActiveModel {
    rows::ActiveModel {
        id: Set(records::row_id(kind, until, command, key)),
        kind: Set(kind.into()),
        workspace: Set(until.into()),
        provider: Set(command.into()),
        remote_key: Set(key.into()),
        payload: Set(payload),
        revision: Set(1),
    }
}

async fn header(db: &impl ConnectionTrait, command: &str) -> Result<Option<Header>> {
    let Some(row) = rows::Entity::find()
        .filter(rows::Column::Kind.eq(HEAD))
        .filter(rows::Column::Provider.eq(command))
        .one(db)
        .await?
    else {
        return Ok(None);
    };
    validate_row(&row)?;
    Ok(Some(records::decode_ext(&row.payload)?))
}

async fn prune(tx: &DatabaseTransaction, kind: &str, threshold: i64, limit: u64) -> Result<()> {
    let cutoff = rows::Entity::find()
        .select_only()
        .columns([rows::Column::Workspace, rows::Column::Provider])
        .filter(rows::Column::Kind.eq(kind))
        .order_by_desc(rows::Column::Workspace)
        .order_by_desc(rows::Column::Provider)
        .offset(limit)
        .limit(1)
        .into_tuple::<(String, String)>()
        .one(tx)
        .await?;
    let mut remove = Cond::any().add(rows::Column::Workspace.lte(expiry(threshold.max(0))));
    // Discard entire commands even when the size cutoff falls inside a page set.
    if let Some((until, command)) = cutoff {
        remove = remove.add(rows::Column::Workspace.lt(&until)).add(
            Cond::all()
                .add(rows::Column::Workspace.eq(until))
                .add(rows::Column::Provider.lte(command)),
        );
    }
    rows::Entity::delete_many()
        .filter(rows::Column::Kind.eq(kind))
        .filter(remove)
        .exec(tx)
        .await?;
    Ok(())
}

impl ManagementStore {
    async fn commit_results(
        &self,
        command: &str,
        head: Header,
        pages: Vec<rows::ActiveModel>,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if header(&tx, command).await?.is_some() {
                return Ok(());
            }
            let now = head.indexed_at_ms;
            let until = expiry(now.saturating_add(TTL_MS));
            rows::Entity::insert(row(HEAD, &until, command, "", records::encode_ext(&head)?))
                .exec_without_returning(&tx)
                .await?;
            for batch in pages.chunks(64) {
                rows::Entity::insert_many(batch.iter().cloned())
                    .exec_without_returning(&tx)
                    .await?;
            }
            prune(&tx, PAGE, now, MAX_PAGES).await?;
            // Keep small expiry/eviction witnesses for one additional retention window.
            prune(&tx, HEAD, now.saturating_sub(TTL_MS), MAX_HEADERS).await?;
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }

    pub(crate) async fn index_job_results(
        &self,
        jobs: &JobStore,
        key: &weft_ingest::JobKey,
    ) -> Result<()> {
        let JobRecord::Full(job) = jobs.query(key).await? else {
            return Ok(());
        };
        if job.state != JobState::Completed || store::job_key(&key.command_id)? != *key {
            return Err(Error::Conflict);
        }
        if header(&self.connection, &key.command_id).await?.is_some() {
            return Ok(());
        }
        if job.request.incremental.is_some()
            && !jobs.pending_projections(key, "", 1).await?.is_empty()
        {
            return Err(Error::Conflict);
        }
        let quarantines = self.projection_quarantines_for_job(&job.request).await?;
        let now = self.now_ms();
        let until = expiry(now.saturating_add(TTL_MS));
        let retained = job.targets.min(MAX_RESULTS);
        let mut pages = Vec::new();
        let mut after = String::new();
        let mut count = 0;
        while count < retained {
            let limit = (retained - count).min(u64::from(PAGE_SIZE)) as u32;
            let page = jobs
                .targets(key, &after, limit)
                .await?
                .into_iter()
                .map(|target| project(target, &quarantines))
                .collect::<Result<Vec<_>>>()?;
            if page.len() != limit as usize {
                return Err(Error::Conflict);
            }
            count += page.len() as u64;
            after.clone_from(&page.last().ok_or(Error::Schema)?.target_key);
            pages.push(row(
                PAGE,
                &until,
                &key.command_id,
                &after,
                records::encode_ext(&page)?,
            ));
        }
        self.commit_results(
            &key.command_id,
            Header {
                indexed_at_ms: now,
                attempt: job.attempt,
                total: job.targets,
                retained,
            },
            pages,
        )
        .await
    }

    // Never freeze the current exclusion state in an immutable command receipt.
    async fn with_quarantine_status(
        &self,
        binding: &Binding,
        mut page: JobResults,
    ) -> Result<JobResults> {
        use crate::store::entities::subscription_run as runs;
        if !page.results.iter().any(|r| r.outcome == "quarantined") {
            return Ok(page);
        }
        let request = &binding.request;
        let command = &request.key.command_id;
        let settled = runs::Entity::find_by_id(command.clone())
            .filter(runs::Column::SubscriptionItemId.eq(&binding.source_id))
            .filter(runs::Column::FinishedAtMs.is_not_null())
            .filter(runs::Column::WindowId.is_null())
            .one(&self.connection)
            .await?;
        if settled.is_none() {
            return Ok(page);
        }
        let Some(ext) = self
            .read_subscription_ext(
                &request.space.workspace_id,
                &request.plugin_id,
                &binding.source_id,
            )
            .await?
        else {
            return Ok(page);
        };
        let active = ext
            .quarantined_targets
            .iter()
            .filter(|(_, entry)| entry.command_id == *command)
            .map(|(id, entry)| {
                (
                    blake3::hash(id.as_bytes()).to_hex().to_string(),
                    blake3::hash(entry.version.as_bytes()).to_hex().to_string(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        for result in &mut page.results {
            if result.outcome == "quarantined" {
                result.quarantine_active =
                    Some(active.get(&result.target_key) == Some(&result.version_digest));
            }
        }
        Ok(page)
    }

    async fn retained_results(
        &self,
        command: &str,
        after: &str,
        limit: usize,
        head: Header,
    ) -> Result<JobResults> {
        let until = head.indexed_at_ms.saturating_add(TTL_MS);
        let partial = head.retained != head.total;
        let mut page = JobResults {
            indexed_at_ms: Some(head.indexed_at_ms),
            expires_at_ms: Some(until),
            total: head.total,
            attempt: Some(head.attempt),
            retained: Some(head.retained),
            coverage: if partial { "partial" } else { "complete" }.into(),
            gap: partial,
            ..Default::default()
        };
        if self.now_ms() >= until {
            page.coverage = "expired".into();
            page.gap = true;
            page.retained = Some(0);
            return Ok(page);
        }
        let pages = rows::Entity::find()
            .filter(rows::Column::Kind.eq(PAGE))
            .filter(rows::Column::Workspace.eq(expiry(until)))
            .filter(rows::Column::Provider.eq(command))
            .filter(rows::Column::RemoteKey.gte(after))
            .order_by_asc(rows::Column::RemoteKey)
            .limit((limit.div_ceil(PAGE_SIZE as usize) + 2) as u64)
            .all(&self.connection)
            .await?;
        if pages.is_empty() && head.retained > 0 {
            if !after.is_empty()
                && rows::Entity::find()
                    .select_only()
                    .column(rows::Column::Id)
                    .filter(rows::Column::Kind.eq(PAGE))
                    .filter(rows::Column::Workspace.eq(expiry(until)))
                    .filter(rows::Column::Provider.eq(command))
                    .into_tuple::<String>()
                    .one(&self.connection)
                    .await?
                    .is_some()
            {
                return Ok(page);
            }
            page.coverage = "evicted".into();
            page.gap = true;
            page.retained = Some(0);
            return Ok(page);
        }
        for row in pages {
            page.results.extend(
                decode_page(&row)?
                    .into_iter()
                    .filter(|v| v.target_key.as_str() > after),
            );
            if page.results.len() > limit {
                page.results.truncate(limit);
                page.next.clone_from(&page.results[limit - 1].target_key);
                break;
            }
        }
        Ok(page)
    }

    async fn all_retained_results(&self, command: &str, head: &Header) -> Result<Vec<JobResult>> {
        let until = head.indexed_at_ms.saturating_add(TTL_MS);
        let mut all = Vec::with_capacity(head.retained.min(MAX_RESULTS) as usize);
        let mut after = String::new();
        loop {
            let pages = rows::Entity::find()
                .filter(rows::Column::Kind.eq(PAGE))
                .filter(rows::Column::Workspace.eq(expiry(until)))
                .filter(rows::Column::Provider.eq(command))
                .filter(rows::Column::RemoteKey.gt(&after))
                .order_by_asc(rows::Column::RemoteKey)
                .limit(64)
                .all(&self.connection)
                .await?;
            if pages.is_empty() {
                break;
            }
            let full = pages.len() == 64;
            for row in pages {
                after = row.remote_key.clone();
                all.extend(decode_page(&row)?);
            }
            if !full {
                break;
            }
        }
        Ok(all)
    }

    async fn resolve_work_ids_for_files(
        &self,
        workspace_id: &str,
        results: &[JobResult],
    ) -> BTreeMap<String, Vec<String>> {
        let mut file_ids = BTreeSet::new();
        for result in results {
            if result.directory {
                continue;
            }
            if let Some(fid) = result.file_id.as_deref().or(result.item_id.as_deref()) {
                file_ids.insert(fid.to_owned());
            }
        }
        let mut mapping = BTreeMap::new();
        if file_ids.is_empty() {
            return mapping;
        }
        let Ok(library) = self.library(workspace_id) else {
            return mapping;
        };
        let catalog = library.catalog();
        for file_id in file_ids {
            if let Ok(works) = catalog.works_for_file(&file_id).await {
                let ids: Vec<String> = works
                    .into_iter()
                    .map(|work| work.summary.id)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                if !ids.is_empty() {
                    mapping.insert(file_id, ids);
                }
            }
        }
        mapping
    }

    async fn enrich_results_and_summary(
        &self,
        binding: &Binding,
        mut page: JobResults,
        all_results: Option<Vec<JobResult>>,
    ) -> Result<JobResults> {
        let workspace_id = &binding.request.space.workspace_id;
        let work_ids_by_file = self
            .resolve_work_ids_for_files(
                workspace_id,
                all_results.as_deref().unwrap_or(&page.results),
            )
            .await;

        for result in &mut page.results {
            result.quarantined = result.quarantined || result.outcome == "quarantined";
            result.outcome_kind = classify_result_outcome(result).into();
            if !result.directory {
                if result.file_id.is_none() {
                    result.file_id.clone_from(&result.item_id);
                }
                if !result.quarantined
                    && let Some(fid) = result.file_id.as_deref()
                    && let Some(works) = work_ids_by_file.get(fid)
                {
                    result.work_id = works.first().cloned();
                    result.work_ids = works.clone();
                } else {
                    result.work_id = None;
                    result.work_ids.clear();
                }
            }
        }

        let summary_source = all_results.as_deref().unwrap_or(&page.results);
        let summary = summarize_job_results_with_total(
            summary_source,
            page.confirmed_skips,
            page.total,
            &page.coverage,
            &work_ids_by_file,
        );
        page.summary = Some(summary).into();
        Ok(page)
    }
}

impl Management {
    pub(crate) async fn compact_job_with_results(&self, key: &weft_ingest::JobKey) -> Result<()> {
        self.store
            .index_job_results(self.ingest.jobs(), key)
            .await?;
        self.ingest.compact_completed(key).await?;
        Ok(())
    }

    pub async fn job_results(&self, request: MappingPage) -> Result<JobResults> {
        let binding = self
            .binding_in_workspace(&request.command_id, request.workspace_id.as_deref())
            .await?;
        super::super::validate_target_cursor(&request.after)?;
        let limit = page_limit(request.limit)?;
        let jobs = self.ingest.jobs();
        let key = &binding.request.key;
        let snapshot = jobs.query(key).await?;
        if snapshot.request_digest() != binding.request.digest()? {
            return Err(Error::Conflict);
        }
        let job_summary = super::super::job_wire(&binding, &snapshot, None)?;
        if snapshot.state() == JobState::Completed
            && let Some(head) = header(&self.store.connection, &request.command_id).await?
        {
            let mut page = self
                .store
                .retained_results(
                    &request.command_id,
                    &request.after,
                    limit as usize,
                    head.clone(),
                )
                .await?;
            page.confirmed_skips = job_summary.confirmed_skips;
            page.skip_counts = job_summary.skip_counts;
            let all_retained = if matches!(page.coverage.as_str(), "complete" | "partial") {
                Some(
                    self.store
                        .all_retained_results(&request.command_id, &head)
                        .await?,
                )
            } else {
                None
            };
            let page = self.store.with_quarantine_status(&binding, page).await?;
            return self
                .store
                .enrich_results_and_summary(&binding, page, all_retained)
                .await;
        }
        let JobRecord::Full(job) = snapshot else {
            let page = JobResults {
                coverage: "unavailable".into(),
                gap: true,
                total: job_summary.targets,
                confirmed_skips: job_summary.confirmed_skips,
                skip_counts: job_summary.skip_counts,
                attempt: job_summary.attempt,
                ..Default::default()
            };
            return self
                .store
                .enrich_results_and_summary(&binding, page, None)
                .await;
        };
        let targets = jobs.targets(key, &request.after, limit).await?;
        // Read after the targets: every acknowledged quarantine was committed first.
        let quarantines = self
            .store
            .projection_quarantines_for_job(&job.request)
            .await?;
        let results = targets
            .into_iter()
            .map(|target| project(target, &quarantines))
            .collect::<Result<Vec<_>>>()?;
        let mut next = String::new();
        if results.len() == limit as usize
            && let Some(last) = results.last()
            && !jobs.targets(key, &last.target_key, 1).await?.is_empty()
        {
            next.clone_from(&last.target_key);
        }
        // Collect whole-command targets for accurate batch coverage summary across page boundaries.
        let mut all_live_results = Vec::new();
        let mut scan_after = String::new();
        loop {
            let chunk = jobs.targets(key, &scan_after, store::MAX_PAGE).await?;
            if chunk.is_empty() {
                break;
            }
            let full = chunk.len() == store::MAX_PAGE as usize;
            scan_after.clone_from(&chunk.last().expect("non-empty chunk").key);
            for target in chunk {
                all_live_results.push(project(target, &quarantines)?);
            }
            if !full || all_live_results.len() as u64 >= MAX_RESULTS {
                break;
            }
        }
        let changed = !matches!(jobs.query(key).await?, JobRecord::Full(current) if current.revision == job.revision);
        let page = JobResults {
            results,
            next,
            coverage: "live".into(),
            total: job.targets,
            confirmed_skips: job_summary.confirmed_skips,
            skip_counts: job_summary.skip_counts,
            attempt: Some(job.attempt),
            gap: changed,
            ..Default::default()
        };
        let page = self.store.with_quarantine_status(&binding, page).await?;
        self.store
            .enrich_results_and_summary(&binding, page, Some(all_live_results))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_target_failures_expose_codes_and_counts_without_arbitrary_text() {
        let project = |operation: &str, detail: &str| {
            public_failure(weft_ingest::JobFailure {
                kind: weft_ingest::FailureKind::Capacity,
                operation: operation.into(),
                detail: detail.into(),
            })
        };
        let failure = project(
            "ingest",
            "reason=file_size_limit observed_bytes=250 limit_bytes=200",
        );
        assert_eq!(
            (failure.observed_bytes, failure.limit_bytes),
            (Some(250), Some(200))
        );
        assert_eq!(
            failure.error_code,
            Some(TaskErrorCode::ResourceExhausted.into())
        );
        assert!(failure.detail.is_empty());
        let failure = project("private", "provider Connect code: Unavailable private");
        assert!(failure.operation.is_empty() && failure.error_code.is_none());
        assert!(!serde_json::to_string(&failure).unwrap().contains("private"));
        let failure = project("ingest", "provider Connect code: Unavailable");
        assert_eq!(failure.error_code, Some(TaskErrorCode::Unavailable.into()));
    }

    #[test]
    fn quarantined_results_require_a_canonical_failure_and_unsuccessful_projection() {
        let mut result = JobResult {
            target_key: "a".repeat(64),
            version_digest: "b".repeat(64),
            outcome: "quarantined".into(),
            ..Default::default()
        };
        assert!(validate_result(&result).is_err());
        assert!(quarantine_failure(999).is_err());
        let mut failure = quarantine_failure(TaskErrorCode::InvalidArgument as i32).unwrap();
        result.failure = Some(failure.clone()).into();
        validate_result(&result).unwrap();
        result.quarantine_active = Some(true);
        assert!(validate_result(&result).is_err());
        result.quarantine_active = None;
        result.projected = true;
        assert!(validate_result(&result).is_err());
        result.projected = false;
        failure.diagnostic_label = Some("connect/invalid_argument/private".into());
        result.failure = Some(failure).into();
        assert!(validate_result(&result).is_err());
    }

    #[tokio::test]
    async fn sqlite_result_pages_survive_reopen_and_mark_expiry_and_eviction() {
        let root = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", root.path().join("results.db").display());
        let platform = Store::open(&url).await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let command = uuid::Uuid::now_v7().to_string();
        let error_id = uuid::Uuid::now_v7().to_string();
        let tx = store.begin().await.unwrap();
        records::record_job_error(&tx, &command, Some(&error_id))
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let until = expiry(10 + TTL_MS);
        let values = (1..=137)
            .map(|i| JobResult {
                target_key: format!("{i:064x}"),
                version_digest: "a".repeat(64),
                outcome: "excluded".into(),
                ..Default::default()
            })
            .collect::<Vec<_>>();
        let pages = values
            .chunks(PAGE_SIZE as usize)
            .map(|chunk| {
                row(
                    PAGE,
                    &until,
                    &command,
                    &chunk.last().unwrap().target_key,
                    records::encode_ext(&chunk).unwrap(),
                )
            })
            .collect();
        store
            .commit_results(
                &command,
                Header {
                    indexed_at_ms: 10,
                    attempt: 2,
                    total: 137,
                    retained: 137,
                },
                pages,
            )
            .await
            .unwrap();
        drop(store);
        platform.close().await.unwrap();
        let platform = Store::open_existing(&url).await.unwrap();
        let store = ManagementStore::open(&platform)
            .await
            .unwrap()
            .with_clock(Arc::new(|| 20));
        assert_eq!(
            records::job_error_id(&store.connection, &command)
                .await
                .unwrap(),
            Some(error_id)
        );
        let tx = store.begin().await.unwrap();
        records::record_job_error(&tx, &command, None)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(
            records::job_error_id(&store.connection, &command)
                .await
                .unwrap(),
            None
        );
        let read = |store: ManagementStore, after: String| {
            let command = command.clone();
            async move {
                let head = header(&store.connection, &command).await.unwrap().unwrap();
                store
                    .retained_results(&command, &after, 75, head)
                    .await
                    .unwrap()
            }
        };
        let first = read(store.clone(), String::new()).await;
        assert_eq!(first.results, values[..75]);
        assert_eq!(first.next, values[74].target_key);
        let second = read(store.clone(), first.next).await;
        assert_eq!(second.results, values[75..]);
        assert!(second.next.is_empty() && !second.gap);
        let expired = read(
            store.clone().with_clock(Arc::new(|| 10 + TTL_MS)),
            String::new(),
        )
        .await;
        assert!(expired.gap && expired.results.is_empty());
        assert_eq!(expired.coverage, "expired");
        let tx = store.begin().await.unwrap();
        prune(&tx, PAGE, 20, 1).await.unwrap();
        tx.commit().await.unwrap();
        let evicted = read(store.clone(), String::new()).await;
        assert!(evicted.gap && evicted.results.is_empty());
        assert_eq!(evicted.coverage, "evicted");
        drop(store);
        platform.close().await.unwrap();
    }
}
