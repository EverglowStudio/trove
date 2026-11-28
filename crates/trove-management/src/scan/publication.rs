pub(super) mod proofs;
use super::{entities::*, *};
use std::sync::Arc;
use uuid::Uuid;
use weft_ingest::IngestRuntime;
use weft_ingest::jobs::{CompletedJobReceipt, JobRecord, JobState, SubmitJob};
use weft_plugin_host::PluginHandle;

pub(crate) fn publication_scope(execution: &protocol::Execution) -> Result<String> {
    let b = &execution.binding;
    // Placement, artifact, credential version and scan command are deliberately
    // absent. The canonical provider id (including variant) remains unmodified.
    digest(&(
        "trove.source-object.v1",
        &b.workspace_id,
        &b.provider.provider_id,
        b.source.id,
        b.account.id,
        &b.identity_format,
    ))
}

impl ManagementStore {
    async fn mark_scan_job_submitted(
        &self,
        id: Uuid,
        owner: &str,
        ordinal: i64,
    ) -> Result<record::Model> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let run = load_run(&tx, &id.to_string()).await?;
            check_owner(&run, owner)?;
            let row = record::Entity::find_by_id((id.to_string(), ordinal))
                .one(&tx)
                .await?
                .ok_or(Error::Schema)?;
            if row.job_request.is_none() {
                return Err(Error::Schema);
            }
            if row.job_submitted {
                return Ok(row);
            }
            let mut active = row.into_active_model();
            active.job_submitted = Set(true);
            Ok(active.update(&tx).await?)
        }
        .await;
        store::finish(tx, result).await
    }

    pub(crate) async fn cancel_scan_publications(
        &self,
        ingest: &IngestRuntime,
        id: Uuid,
    ) -> Result<()> {
        let row = load_run(&self.connection, &id.to_string()).await?;
        if !row.publication_started || row.state == "committed" {
            return Ok(());
        }
        if row.owner.is_some() {
            return Err(Error::Conflict);
        }
        let mut after = -1;
        loop {
            let rows = record::Entity::find()
                .filter(record::Column::ScanId.eq(id.to_string()))
                .filter(record::Column::Ordinal.gt(after))
                .order_by_asc(record::Column::Ordinal)
                .limit(MAX_PAGE_ROWS as u64)
                .all(&self.connection)
                .await?;
            if rows.is_empty() {
                break;
            }
            for row in rows {
                if let Some(bytes) = row.job_request.as_deref() {
                    let request: SubmitJob = decode(bytes)?;
                    match ingest.jobs().query(&request.key).await {
                        Ok(job) => {
                            exact_job(&request, &job)?;
                            ingest.cancel_and_wait(&request.key).await?;
                        }
                        Err(weft_ingest::jobs::JobError::NotFound) => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                after = row.ordinal;
            }
        }
        Ok(())
    }
    pub(crate) async fn begin_scan_publication(&self, id: Uuid, owner: &str) -> Result<Scan> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut row = load_run(&tx, &id.to_string()).await?;
            if row.state == "committed" {
                return snapshot(&row);
            }
            if row.state != "prepared"
                || row.owner.is_some()
                || row.cancel_requested
                || row.details != "full"
            {
                return Err(Error::Conflict);
            }
            let request: PrepareScan = decode(&row.request)?;
            guard_binding(self, &tx, &request.execution).await?;
            guard_heads(&tx, &row.command_id).await?;
            row.owner = Some(owner.into());
            row.state = "publishing".into();
            row.publication_started = true;
            row.revision = row.revision.checked_add(1).ok_or(Error::Capacity)?;
            snapshot(&row.into_active_model().reset_all().update(&tx).await?)
        }
        .await;
        store::finish(tx, result).await
    }

    pub(crate) async fn commit_scan_heads(&self, id: Uuid, owner: &str) -> Result<Scan> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut row = load_run(&tx, &id.to_string()).await?;
            if row.state == "committed" {
                return snapshot(&row);
            }
            check_owner(&row, owner)?;
            let request: PrepareScan = decode(&row.request)?;
            guard_binding(self, &tx, &request.execution).await?;
            let pins = guard_heads(&tx, &row.command_id).await?;
            proofs::check_complete_outcomes(&tx, &row).await?;
            let mut committed = Vec::new();
            for pin in pins {
                let revision = if pin.prepared {
                    let set = state_set::Entity::find_by_id(&pin.candidate_set_id)
                        .one(&tx)
                        .await?
                        .ok_or(Error::Schema)?;
                    if !set.sealed || pin.candidate_header.is_none() {
                        return Err(Error::Evidence("candidate set is not sealed"));
                    }
                    let new_revision = pin.old_revision.checked_add(1).ok_or(Error::Capacity)?;
                    let affected = head::Entity::update_many()
                        .col_expr(head::Column::Revision, Expr::val(new_revision))
                        .col_expr(
                            head::Column::StateSetId,
                            Expr::val(Some(pin.candidate_set_id.clone())),
                        )
                        .col_expr(
                            head::Column::Header,
                            Expr::val(pin.candidate_header.clone()),
                        )
                        .col_expr(
                            head::Column::ScanId,
                            Expr::val(Some(row.command_id.clone())),
                        )
                        .filter(head::Column::ScopeId.eq(&pin.scope_id))
                        .filter(head::Column::Revision.eq(pin.old_revision))
                        .exec(&tx)
                        .await?;
                    if affected.rows_affected != 1 {
                        return Err(Error::Conflict);
                    }
                    new_revision
                } else {
                    pin.old_revision
                };
                committed.push(CommittedHead {
                    slot: pin.slot as u16,
                    scope_id: Uuid::parse_str(&pin.scope_id).map_err(|_| Error::Schema)?,
                    revision: revision as u64,
                });
                let mut active = pin.into_active_model();
                active.committed_revision = Set(Some(revision));
                active.update(&tx).await?;
            }
            row.state = "committed".into();
            row.owner = None;
            row.result = Some(encode(&committed)?);
            row.revision = row.revision.checked_add(1).ok_or(Error::Capacity)?;
            snapshot(&row.into_active_model().reset_all().update(&tx).await?)
        }
        .await;
        store::finish(tx, result).await
    }

    async fn publication_guard(&self, id: Uuid, owner: &str) -> Result<PrepareScan> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = load_run(&tx, &id.to_string()).await?;
            check_owner(&row, owner)?;
            let request: PrepareScan = decode(&row.request)?;
            guard_binding(self, &tx, &request.execution).await?;
            guard_heads(&tx, &row.command_id).await?;
            Ok(request)
        }
        .await;
        store::finish(tx, result).await
    }
}

/// Only CommitScan invokes this driver. Every original job is queried before
/// submit/start, and every accepted weft-ingest operation is awaited through cleanup.
pub(crate) async fn publish(
    store: &ManagementStore,
    ingest: &Arc<IngestRuntime>,
    plugin: &PluginHandle,
    id: Uuid,
    owner: &str,
    routes: Option<Arc<weft_route::RouteRuntime>>,
    control: &ScanControl,
) -> Result<Scan> {
    let ScanControl { call, stop, cancel } = control;
    let mut after = -1;
    loop {
        let records = record::Entity::find()
            .filter(record::Column::ScanId.eq(id.to_string()))
            .filter(record::Column::Ordinal.gt(after))
            .order_by_asc(record::Column::Ordinal)
            .limit(MAX_PAGE_ROWS as u64)
            .all(&store.connection)
            .await?;
        if records.is_empty() {
            break;
        }
        for record in records {
            if cancel.is_cancelled() {
                return Err(Error::Plugin(weft_plugin_host::Error::Cancelled));
            }
            if stop.is_cancelled() {
                return Err(Error::Closed);
            }
            let frozen = store.publication_guard(id, owner).await?;
            if let Some(bytes) = record.job_request.as_deref() {
                let request: SubmitJob = decode(bytes)?;
                let mut job = match ingest.jobs().query(&request.key).await {
                    Ok(job) => job,
                    Err(weft_ingest::jobs::JobError::NotFound) => {
                        ingest.submit(request.clone()).await?
                    }
                    Err(error) => return Err(error.into()),
                };
                exact_job(&request, &job)?;
                // Proof validation must use the exact row after this durable
                // submission marker, not the earlier page's unsubmitted copy.
                let record = store
                    .mark_scan_job_submitted(id, owner, record.ordinal)
                    .await?;
                if job.state() != JobState::Completed {
                    if cancel.is_cancelled() {
                        ingest.cancel_and_wait(&request.key).await?;
                        return Err(Error::Plugin(weft_plugin_host::Error::Cancelled));
                    }
                    if stop.is_cancelled() {
                        return Err(Error::Closed);
                    }
                    if job.state() == JobState::Cancelled {
                        return Err(Error::Conflict);
                    }
                    let context =
                        InvocationContext::new(store.clone(), routes.clone(), frozen, call.clone());
                    let started = ingest
                        .start_with_context(&request.key, plugin.clone(), context.callback())
                        .await;
                    let handle = match started {
                        Ok(handle) => handle,
                        Err(error) => return context.finish(Err(error.into())).await,
                    };
                    let result = tokio::select! { biased;
                        _ = cancel.cancelled() => {
                            let withdrawn = ingest.cancel_and_wait(&request.key).await.map(|_| ()).map_err(Error::from);
                            let joined = handle.wait().await.map(|_| ()).map_err(Error::from);
                            Error::combine(joined, withdrawn).and(Err(Error::Plugin(weft_plugin_host::Error::Cancelled)))
                        }
                        _ = context.revoked() => {
                            let withdrawn = ingest.cancel_and_wait(&request.key).await.map(|_| ()).map_err(Error::from);
                            let joined = handle.wait().await.map(|_| ()).map_err(Error::from);
                            Error::combine(Error::combine(joined, withdrawn), Err(Error::Route(weft_route::RouteError::Cancelled)))
                        }
                        _ = stop.cancelled() => {
                            // begin_close only signals the existing weft-ingest owner.
                            // The product calls close after scan/external drain.
                            ingest.begin_close();
                            handle.wait().await.map(|_| ()).map_err(Error::from).and(Err(Error::Closed))
                        }
                        result = handle.wait() => result.map(|_| ()).map_err(Error::from),
                    };
                    context.finish(result).await?;
                    job = ingest.jobs().query(&request.key).await?;
                    exact_job(&request, &job)?;
                }
                if job.state() != JobState::Completed {
                    return Err(Error::Evidence("ingest is not completed"));
                }
                let outcome = outcome::Entity::find_by_id((id.to_string(), record.ordinal))
                    .one(&store.connection)
                    .await?;
                if outcome.is_none() {
                    let JobRecord::Full(snapshot) = job else {
                        return Err(Error::Evidence(
                            "ingest compacted before scan saved exact proofs",
                        ));
                    };
                    let root_key = snapshot.root_target.as_deref().ok_or(Error::Schema)?;
                    let root = ingest.jobs().target(&request.key, root_key).await?;
                    let publication = root
                        .publication
                        .as_ref()
                        .ok_or(Error::Evidence("root has no durable publication"))?;
                    let terminal = CompletedJobReceipt {
                        candidate_checkpoint: snapshot.candidate_checkpoint.clone(),
                        confirmed_skips: snapshot.confirmed_skips,
                        key: request.key.clone(),
                        request_digest: snapshot.request_digest.clone(),
                        root: publication.object.reference.clone(),
                        root_item_id: publication.object.item_id.clone(),
                        root_object_revision: publication.object.revision,
                        targets: snapshot.targets,
                        placements: snapshot.placements,
                        published_files: snapshot.published_files,
                        published_bytes: snapshot.published_bytes,
                    };
                    let mut target_after = String::new();
                    loop {
                        let targets = ingest
                            .jobs()
                            .targets(&request.key, &target_after, MAX_PAGE_ROWS as u32)
                            .await?;
                        if targets.is_empty() {
                            break;
                        }
                        for target in &targets {
                            store
                                .save_scan_target_proof(
                                    id, owner, &record, &request, &terminal, target,
                                )
                                .await?;
                            target_after = target.key.clone();
                        }
                    }
                    store
                        .save_scan_publication_outcome(
                            id, owner, &record, &request, &terminal, root_key,
                        )
                        .await?;
                }
                // SQL proof publication precedes every explicit weft-ingest compact.
                ingest.compact_completed(&request.key).await?;
            } else {
                store.save_scan_nonfile_outcome(id, owner, &record).await?;
            }
            after = record.ordinal;
        }
    }
    if cancel.is_cancelled() {
        return Err(Error::Plugin(weft_plugin_host::Error::Cancelled));
    }
    if stop.is_cancelled() {
        return Err(Error::Closed);
    }
    store.commit_scan_heads(id, owner).await
}

fn exact_job(request: &SubmitJob, record: &JobRecord) -> Result<()> {
    if record.key() != &request.key || record.request_digest() != request.digest()? {
        return Err(Error::Evidence("ingest original command differs"));
    }
    Ok(())
}
fn check_owner(row: &run::Model, owner: &str) -> Result<()> {
    if row.state != "publishing"
        || row.owner.as_deref() != Some(owner)
        || row.cancel_requested
        || row.details != "full"
    {
        return Err(Error::Conflict);
    }
    Ok(())
}
