use super::*;

pub(super) async fn page(
    tx: &DatabaseTransaction,
    run: &mut run::Model,
    seal: &PageSeal,
) -> Result<()> {
    let row = rows::page_row(tx, run, &seal.page).await?;
    let payload = encode(seal)?;
    if let Some(old) = &row.seal {
        if old != &payload {
            return Err(Error::Conflict);
        }
        return Ok(());
    }
    let fold: PageDigest = decode(&row.fold)?;
    if fold.seal()? != *seal
        || row.parts != i64::from(seal.part_count)
        || row.records != number(seal.record_count)?
    {
        return Err(Error::Evidence(
            "page seal does not cover its immutable rows",
        ));
    }
    let mut active = row.into_active_model();
    active.sealed = Set(true);
    active.seal = Set(Some(payload));
    active.digest = Set(hex(&seal.digest));
    active.update(tx).await?;
    Ok(())
}

pub(super) async fn prepared(
    tx: &DatabaseTransaction,
    run: &run::Model,
    seal: &PreparedSeal,
) -> Result<()> {
    if run.records != number(seal.record_count)?
        || run.pages != i64::from(seal.page_count)
        || page::Entity::find()
            .filter(page::Column::ScanId.eq(&run.command_id))
            .filter(page::Column::Sealed.eq(false))
            .one(tx)
            .await?
            .is_some()
    {
        return Err(Error::Evidence("prepared window has incomplete pages"));
    }
    let mut fold = PreparedDigest::new()?;
    let mut after = -1;
    loop {
        let rows = record::Entity::find()
            .filter(record::Column::ScanId.eq(&run.command_id))
            .filter(record::Column::Ordinal.gt(after))
            .order_by_asc(record::Column::Ordinal)
            .limit(MAX_PAGE_ROWS as u64)
            .all(tx)
            .await?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let record: RecordRow = decode(&row.observation)?;
            let decision: Decision = decode(
                row.decision
                    .as_deref()
                    .ok_or(Error::Evidence("record has no final decision"))?,
            )?;
            fold.push(&record, &decision)?;
            after = row.ordinal;
        }
    }
    if fold.count() != seal.record_count || fold.finish()? != seal.records_and_decisions_digest {
        return Err(Error::Evidence("prepared record and decision seal differs"));
    }
    for candidate in &seal.candidates {
        let pin = run_head::Entity::find_by_id((run.command_id.clone(), i32::from(candidate.head)))
            .one(tx)
            .await?
            .ok_or(Error::Evidence("candidate head was not pinned"))?;
        let set = state_set::Entity::find_by_id(&pin.candidate_set_id)
            .one(tx)
            .await?
            .ok_or(Error::Schema)?;
        let fold: CandidateDigest = decode(&set.fold)?;
        if set.entries != number(candidate.entry_count)?
            || fold.count() != candidate.entry_count
            || fold.finish()? != candidate.entries_digest
        {
            return Err(Error::Evidence("candidate set seal differs"));
        }
        if let Some(previous) = pin.candidate_header.as_deref()
            && decode::<StatePart>(previous)? != candidate.header
        {
            return Err(Error::Evidence(
                "candidate header differs from accepted header",
            ));
        }
        let mut active = set.into_active_model();
        active.sealed = Set(true);
        active.digest = Set(hex(&candidate.entries_digest));
        active.update(tx).await?;
        let mut active = pin.into_active_model();
        active.candidate_header = Set(Some(encode(&candidate.header)?));
        active.prepared = Set(true);
        active.update(tx).await?;
    }
    // An omitted candidate means retain the old head and its exact revision.
    // Candidate fragments alone never authorize a checkpoint change.
    Ok(())
}
