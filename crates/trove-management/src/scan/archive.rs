use super::{entities::*, *};
use uuid::Uuid;

impl ManagementStore {
    /// Explicit bounded retirement of consumed details. The original command
    /// digest/result, current head and stable object references survive forever.
    pub(crate) async fn archive_scan_details(&self, id: Uuid) -> Result<Scan> {
        let key = id.to_string();
        loop {
            let tx = self.begin().await?;
            let result = async {
                Self::lock(&tx).await?;
                let mut run = load_run(&tx, &key).await?;
                if run.details == "archived" {
                    return Ok((true, snapshot(&run)?));
                }
                if run.owner.is_some()
                    || !matches!(
                        run.state.as_str(),
                        "committed" | "interrupted" | "cancelled"
                    )
                    || run.publication_started && run.state != "committed"
                {
                    return Err(Error::Conflict);
                }
                if run.details == "full" {
                    if run.state == "committed" {
                        publication::proofs::check_complete_outcomes(&tx, &run).await?;
                    }
                    run.details = "archiving".into();
                    run.revision = run.revision.checked_add(1).ok_or(Error::Capacity)?;
                    run.clone()
                        .into_active_model()
                        .reset_all()
                        .update(&tx)
                        .await?;
                }
                if delete_detail_page(&tx, &key).await? {
                    return Ok((false, snapshot(&run)?));
                }
                let request: PrepareScan = decode(&run.request)?;
                let mut scopes = request
                    .heads
                    .iter()
                    .map(|h| h.scope_id.to_string())
                    .collect::<Vec<_>>();
                scopes.push(request.scope_id.to_string());
                scopes.sort();
                scopes.dedup();
                for scope in scopes {
                    if delete_obsolete_set_page(&tx, &scope, &key).await? {
                        return Ok((false, snapshot(&run)?));
                    }
                }
                // Only this final transaction releases the complete-scan quota.
                run.details = "archived".into();
                run.request.clear();
                run.binding.clear();
                run.descriptor.clear();
                run.prepared_seal = None;
                run.continuation = None;
                run.pending_read = None;
                run.pending_read_digest = None;
                run.revision = run.revision.checked_add(1).ok_or(Error::Capacity)?;
                let value = run.into_active_model().reset_all().update(&tx).await?;
                Ok((true, snapshot(&value)?))
            }
            .await;
            let (done, scan) = store::finish(tx, result).await?;
            if done {
                return Ok(scan);
            }
        }
    }
}

async fn delete_detail_page(tx: &DatabaseTransaction, id: &str) -> Result<bool> {
    // Delete at most 128 rows in each owning transaction. This also makes an
    // interrupted explicit archive restartable without a second quota release.
    let rows = target_proof::Entity::find()
        .filter(target_proof::Column::ScanId.eq(id))
        .order_by_asc(target_proof::Column::Ordinal)
        .order_by_asc(target_proof::Column::TargetKey)
        .limit(MAX_PAGE_ROWS as u64)
        .all(tx)
        .await?;
    if !rows.is_empty() {
        for r in rows {
            target_proof::Entity::delete_by_id((r.scan_id, r.ordinal, r.target_key))
                .exec(tx)
                .await?;
        }
        return Ok(true);
    }
    let rows = outcome::Entity::find()
        .filter(outcome::Column::ScanId.eq(id))
        .order_by_asc(outcome::Column::Ordinal)
        .limit(MAX_PAGE_ROWS as u64)
        .all(tx)
        .await?;
    if !rows.is_empty() {
        for r in rows {
            outcome::Entity::delete_by_id((r.scan_id, r.ordinal))
                .exec(tx)
                .await?;
        }
        return Ok(true);
    }
    let rows = record::Entity::find()
        .filter(record::Column::ScanId.eq(id))
        .order_by_asc(record::Column::Ordinal)
        .limit(MAX_PAGE_ROWS as u64)
        .all(tx)
        .await?;
    if !rows.is_empty() {
        for r in rows {
            record::Entity::delete_by_id((r.scan_id, r.ordinal))
                .exec(tx)
                .await?;
        }
        return Ok(true);
    }
    let rows = page_part::Entity::find()
        .filter(page_part::Column::ScanId.eq(id))
        .order_by_asc(page_part::Column::PageKey)
        .order_by_asc(page_part::Column::Index)
        .limit(MAX_PAGE_ROWS as u64)
        .all(tx)
        .await?;
    if !rows.is_empty() {
        for r in rows {
            page_part::Entity::delete_by_id((r.scan_id, r.page_key, r.index))
                .exec(tx)
                .await?;
        }
        return Ok(true);
    }
    let rows = page::Entity::find()
        .filter(page::Column::ScanId.eq(id))
        .order_by_asc(page::Column::Key)
        .limit(MAX_PAGE_ROWS as u64)
        .all(tx)
        .await?;
    if !rows.is_empty() {
        for r in rows {
            page::Entity::delete_by_id((r.scan_id, r.key))
                .exec(tx)
                .await?;
        }
        return Ok(true);
    }
    let rows = step::Entity::find()
        .filter(step::Column::ScanId.eq(id))
        .order_by_asc(step::Column::Number)
        .limit(MAX_PAGE_ROWS as u64)
        .all(tx)
        .await?;
    if !rows.is_empty() {
        for r in rows {
            step::Entity::delete_by_id((r.scan_id, r.number))
                .exec(tx)
                .await?;
        }
        return Ok(true);
    }
    let rows = run_head::Entity::find()
        .filter(run_head::Column::ScanId.eq(id))
        .order_by_asc(run_head::Column::Slot)
        .limit(MAX_PAGE_ROWS as u64)
        .all(tx)
        .await?;
    if !rows.is_empty() {
        for r in rows {
            run_head::Entity::delete_by_id((r.scan_id, r.slot))
                .exec(tx)
                .await?;
        }
        return Ok(true);
    }
    Ok(false)
}

async fn delete_obsolete_set_page(
    tx: &DatabaseTransaction,
    scope: &str,
    archiving: &str,
) -> Result<bool> {
    let current = head::Entity::find_by_id(scope)
        .one(tx)
        .await?
        .and_then(|h| h.state_set_id);
    let mut after = String::new();
    loop {
        let sets = state_set::Entity::find()
            .filter(state_set::Column::ScopeId.eq(scope))
            .filter(state_set::Column::Id.gt(&after))
            .order_by_asc(state_set::Column::Id)
            .limit(MAX_PAGE_ROWS as u64)
            .all(tx)
            .await?;
        if sets.is_empty() {
            return Ok(false);
        }
        for set in sets {
            after = set.id.clone();
            if current.as_ref() == Some(&set.id) {
                continue;
            }
            let creator = load_run(tx, &set.scan_id).await?;
            if creator.details != "archived" && creator.command_id != archiving {
                continue;
            }
            let referenced = run_head::Entity::find()
                .filter(
                    sea_orm::Condition::any()
                        .add(run_head::Column::OldStateSetId.eq(&set.id))
                        .add(run_head::Column::CandidateSetId.eq(&set.id)),
                )
                .one(tx)
                .await?
                .is_some();
            if referenced {
                continue;
            }
            let entries = state_entry::Entity::find()
                .filter(state_entry::Column::SetId.eq(&set.id))
                .order_by_asc(state_entry::Column::Ordinal)
                .limit(MAX_PAGE_ROWS as u64)
                .all(tx)
                .await?;
            if entries.is_empty() {
                state_set::Entity::delete_by_id(set.id).exec(tx).await?;
            } else {
                for e in entries {
                    state_entry::Entity::delete_by_id((e.set_id, e.ordinal))
                        .exec(tx)
                        .await?;
                }
            }
            return Ok(true);
        }
    }
}
