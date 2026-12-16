use super::{
    schema::{finding, plan, run},
    *,
};
use crate::{ManagementStore, store::finish};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter,
    QueryOrder, QuerySelect, Set, sea_query::OnConflict,
};

#[cfg(test)]
mod tests;

pub(super) struct ActiveRun {
    pub row: run::Model,
    pub plan: Plan,
    pub progress: Run,
}

impl ManagementStore {
    pub(super) async fn save_maintenance(
        &self,
        plan: Plan,
        expected: u64,
        now: i64,
    ) -> Result<SavedPlan> {
        plan.validate(&self.node_id)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let id = plan.id.to_string();
            let previous = plan::Entity::find_by_id(&id).one(&tx).await?;
            if let Some(previous) = previous {
                let prior = plan_receipt(previous)?;
                if prior.plan == plan
                    && (prior.revision == expected
                        || prior.revision.checked_sub(1) == Some(expected))
                {
                    return Ok(prior);
                }
                if prior.revision != expected {
                    return Err(Error::Conflict);
                }
            } else if expected != 0 {
                return Err(Error::Conflict);
            }
            let revision = expected.checked_add(1).ok_or(Error::Capacity)?;
            plan::Entity::insert(plan::ActiveModel {
                id: Set(id),
                enabled: Set(plan.enabled),
                revision: Set(signed(revision)?),
                next_slot: Set(slot(&plan, now)),
                payload: Set(encode(&plan)?),
            })
            .on_conflict(
                OnConflict::column(plan::Column::Id)
                    .update_columns([
                        plan::Column::Enabled,
                        plan::Column::Revision,
                        plan::Column::NextSlot,
                        plan::Column::Payload,
                    ])
                    .to_owned(),
            )
            .exec_without_returning(&tx)
            .await?;
            Ok(SavedPlan { plan, revision })
        }
        .await;
        finish(tx, result).await
    }

    pub(super) async fn get_maintenance_plan(&self, id: Uuid) -> Result<SavedPlan> {
        plan_receipt(
            plan::Entity::find_by_id(id.to_string())
                .one(&self.connection)
                .await?
                .ok_or(Error::NotFound)?,
        )
    }

    pub(super) async fn trigger_maintenance(
        &self,
        id: Uuid,
        expected: u64,
        now: i64,
    ) -> Result<Run> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = plan::Entity::find_by_id(id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let plan = plan_receipt(row.clone())?;
            if plan.revision != expected {
                return Err(Error::Conflict);
            }
            admit(&tx, row, plan, now).await
        }
        .await;
        finish(tx, result).await
    }

    pub(super) async fn admit_due_maintenance(&self, now: i64) -> Result<()> {
        let candidates = plan::Entity::find()
            .filter(plan::Column::Enabled.eq(true))
            .filter(plan::Column::NextSlot.lte(now))
            .order_by_asc(plan::Column::NextSlot)
            .limit(32)
            .all(&self.poll_connection)
            .await?;
        for candidate in candidates {
            let tx = self.begin().await?;
            let result = async {
                Self::lock(&tx).await?;
                let Some(row) = plan::Entity::find_by_id(candidate.id)
                    .one(&tx)
                    .await?
                    .filter(|row| row.enabled && row.next_slot <= now)
                else {
                    return Ok(());
                };
                let plan = plan_receipt(row.clone())?;
                admit(&tx, row, plan, now).await?;
                Ok(())
            }
            .await;
            finish(tx, result).await?;
        }
        Ok(())
    }

    pub(super) async fn maintenance_run(&self, id: Uuid) -> Result<Run> {
        let row = run::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?
            .ok_or(Error::NotFound)?;
        Ok(active(row)?.progress)
    }

    pub(super) async fn latest_maintenance_run(&self, id: Uuid) -> Result<Run> {
        let row = run::Entity::find()
            .filter(run::Column::PlanId.eq(id.to_string()))
            .order_by_desc(run::Column::PlanRevision)
            .order_by_desc(run::Column::Slot)
            .one(&self.connection)
            .await?
            .ok_or(Error::NotFound)?;
        Ok(active(row)?.progress)
    }

    pub(super) async fn maintenance_cancel_requested(&self, id: Uuid) -> Result<bool> {
        run::Entity::find_by_id(id.to_string())
            .select_only()
            .column(run::Column::CancelRequested)
            .into_tuple::<bool>()
            .one(&self.connection)
            .await?
            .ok_or(Error::NotFound)
    }

    pub(super) async fn maintenance_candidates(&self, after: &str) -> Result<Vec<ActiveRun>> {
        run::Entity::find()
            .filter(run::Column::Terminal.eq(false))
            .filter(run::Column::Id.gt(after))
            .order_by_asc(run::Column::Id)
            .limit(32)
            .all(&self.poll_connection)
            .await?
            .into_iter()
            .map(active)
            .collect()
    }

    pub(super) async fn set_maintenance_cancel(
        &self,
        id: Uuid,
        finished_at: Option<i64>,
    ) -> Result<Run> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = run::Entity::find_by_id(id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let mut progress = active(row.clone())?.progress;
            if row.terminal || (finished_at.is_none() && row.cancel_requested) {
                return Ok(progress);
            }
            let cancel_requested = row.cancel_requested;
            let generation = row.generation;
            let mut row = row.into_active_model();
            if let Some(now) = finished_at {
                if !cancel_requested {
                    return Err(Error::Conflict);
                }
                cancel_run(&mut progress);
                progress.finished_at_ms = Some(now);
                row.generation = Set(generation.checked_add(1).ok_or(Error::Capacity)?);
                row.terminal = Set(true);
                row.payload = Set(encode(&progress)?);
            } else {
                row.cancel_requested = Set(true);
            }
            row.update(&tx).await?;
            Ok(progress)
        }
        .await;
        finish(tx, result).await
    }

    pub(super) async fn advance_maintenance(
        &self,
        active: ActiveRun,
        mut next: Run,
        entries: Vec<ReportEntry>,
        now: i64,
    ) -> Result<RunState> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = run::Entity::find_by_id(&active.row.id)
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            if row.terminal || active.row.generation != row.generation {
                return Err(Error::Conflict);
            }
            if row.cancel_requested {
                cancel_run(&mut next);
            }
            if next.state.terminal() {
                next.finished_at_ms = Some(now);
            }
            let mut report_head = row.report_head;
            for entry in entries {
                let sequence = report_head.checked_add(1).ok_or(Error::Capacity)?;
                let inserted = finding::Entity::insert(finding::ActiveModel {
                    run_id: Set(row.id.clone()),
                    key: Set(entry.key.clone()),
                    sequence: Set(sequence),
                    payload: Set(encode(&entry)?),
                })
                .on_conflict(
                    OnConflict::columns([finding::Column::RunId, finding::Column::Key])
                        .do_nothing()
                        .to_owned(),
                )
                .exec_without_returning(&tx)
                .await?;
                if inserted != 0 {
                    report_head = sequence;
                } else if let Some(step) = next.steps.iter_mut().find(|step| step.id == entry.step)
                {
                    match entry.finding {
                        Finding::Missing => {
                            step.missing = step.missing.checked_sub(1).ok_or(Error::Schema)?
                        }
                        Finding::Corrupt => {
                            step.corrupt = step.corrupt.checked_sub(1).ok_or(Error::Schema)?
                        }
                        Finding::PossibleOrphan => {
                            step.orphan_candidates =
                                step.orphan_candidates.checked_sub(1).ok_or(Error::Schema)?
                        }
                        _ => {}
                    }
                }
            }
            let generation = row.generation.checked_add(1).ok_or(Error::Capacity)?;
            let mut row = row.into_active_model();
            row.generation = Set(generation);
            row.report_head = Set(report_head);
            row.terminal = Set(next.state.terminal());
            row.payload = Set(encode(&next)?);
            row.update(&tx).await?;
            Ok(next.state)
        }
        .await;
        finish(tx, result).await
    }

    pub(super) async fn maintenance_report(
        &self,
        id: Uuid,
        after: Option<u64>,
        limit: u32,
    ) -> Result<Report> {
        if !(1..=128).contains(&limit) {
            return Err(Error::Invalid("maintenance report page"));
        }
        let after = after.unwrap_or(0);
        let id_string = id.to_string();
        self.maintenance_run(id).await?;
        let mut rows = finding::Entity::find()
            .filter(finding::Column::RunId.eq(id_string))
            .filter(finding::Column::Sequence.gt(signed(after)?))
            .order_by_asc(finding::Column::Sequence)
            .limit(u64::from(limit) + 1)
            .all(&self.connection)
            .await?;
        let has_more = rows.len() > limit as usize;
        if has_more {
            rows.pop();
        }
        let through = rows.last().map_or(Ok(after), |row| {
            u64::try_from(row.sequence).map_err(|_| Error::Schema)
        })?;
        let entries = rows
            .into_iter()
            .map(|row| {
                let entry: ReportEntry = stored(&row.payload)?;
                if entry.key != row.key {
                    return Err(Error::Schema);
                }
                Ok(entry)
            })
            .collect::<Result<_>>()?;
        Ok(Report {
            entries,
            next: has_more.then_some(through),
            through,
        })
    }
}

fn cancel_run(progress: &mut Run) {
    progress.state = RunState::Cancelled;
    progress.waiting = None;
    progress.error = None;
}

async fn admit(
    tx: &DatabaseTransaction,
    row: plan::Model,
    plan: SavedPlan,
    now: i64,
) -> Result<Run> {
    let current_slot = slot(&plan.plan, now);
    if let Some(existing) = run::Entity::find()
        .filter(run::Column::PlanId.eq(&row.id))
        .filter(run::Column::PlanRevision.eq(row.revision))
        .filter(run::Column::Slot.eq(current_slot))
        .one(tx)
        .await?
    {
        return Ok(active(existing)?.progress);
    }
    let unfinished = run::Entity::find()
        .filter(run::Column::PlanId.eq(&row.id))
        .filter(run::Column::PlanRevision.eq(row.revision))
        .filter(run::Column::Terminal.eq(false))
        .order_by_asc(run::Column::Id)
        .one(tx)
        .await?;
    if row.next_slot <= now {
        let next = current_slot
            .checked_add(i64::from(plan.plan.interval_secs) * 1000)
            .ok_or(Error::Capacity)?;
        let mut update = row.clone().into_active_model();
        update.next_slot = Set(next);
        update.update(tx).await?;
    }
    if let Some(existing) = unfinished {
        return Ok(active(existing)?.progress);
    }
    let progress = Run {
        id: Uuid::now_v7(),
        plan_id: plan.plan.id,
        revision: plan.revision,
        slot: current_slot,
        state: RunState::Waiting,
        waiting: Some(Wait::Settling),
        current_step: None,
        error: None,
        steps: plan
            .plan
            .steps
            .iter()
            .map(|step| Progress {
                id: step.id.clone(),
                ..Default::default()
            })
            .collect(),
        started_at_ms: now,
        finished_at_ms: None,
        metrics: RunMetrics::default(),
        active_io: false,
    };
    run::Entity::insert(run::ActiveModel {
        id: Set(progress.id.to_string()),
        plan_id: Set(row.id),
        plan_revision: Set(row.revision),
        slot: Set(current_slot),
        generation: Set(0),
        report_head: Set(0),
        terminal: Set(false),
        cancel_requested: Set(false),
        plan: Set(encode(&plan.plan)?),
        payload: Set(encode(&progress)?),
    })
    .exec_without_returning(tx)
    .await?;
    Ok(progress)
}

fn slot(plan: &Plan, now: i64) -> i64 {
    let interval = i64::from(plan.interval_secs) * 1000;
    now.div_euclid(interval) * interval
}

fn plan_receipt(row: plan::Model) -> Result<SavedPlan> {
    let plan: Plan = stored(&row.payload)?;
    if plan.id.to_string() != row.id || plan.enabled != row.enabled || row.revision <= 0 {
        return Err(Error::Schema);
    }
    Ok(SavedPlan {
        plan,
        revision: row.revision as u64,
    })
}

fn active(row: run::Model) -> Result<ActiveRun> {
    let plan: Plan = stored(&row.plan)?;
    let progress: Run = stored(&row.payload)?;
    if progress.id.to_string() != row.id
        || plan.id != progress.plan_id
        || progress.plan_id.to_string() != row.plan_id
        || signed(progress.revision)? != row.plan_revision
        || progress.slot != row.slot
        || progress.state.terminal() != row.terminal
        || progress.steps.len() != plan.steps.len()
        || plan
            .steps
            .iter()
            .zip(&progress.steps)
            .any(|(step, progress)| step.id != progress.id)
    {
        return Err(Error::Schema);
    }
    Ok(ActiveRun {
        row,
        plan,
        progress,
    })
}

fn signed(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| Error::Capacity)
}
