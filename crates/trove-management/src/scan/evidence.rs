use super::{entities::*, *};
use uuid::Uuid;

impl ManagementStore {
    /// Revision check and every byte of an old-head page share this transaction
    /// and its metadata writer lock, including PostgreSQL ReadCommitted.
    pub(crate) async fn scan_step_request(&self, id: Uuid, owner: &str) -> Result<ScanStepRequest> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = load_run(&tx, &id.to_string()).await?;
            if row.owner.as_deref() != Some(owner)
                || row.state != "observing"
                || row.cancel_requested
            {
                return Err(Error::Conflict);
            }
            let request: PrepareScan = decode(&row.request)?;
            guard_binding(self, &tx, &request.execution).await?;
            let run = RunPin {
                run_id: id,
                binding_digest: binding_digest(&request.execution.binding)?,
                heads: request.heads.clone(),
            };
            let pending: Option<EvidenceRequest> =
                row.pending_read.as_deref().map(decode).transpose()?;
            let evidence = match pending {
                Some(pending) => {
                    if pending.run_id != id
                        || pending.binding_digest != run.binding_digest
                        || pending.pending_step.checked_add(1) != Some(row.step as u64)
                        || row.pending_read_digest.as_deref() != Some(&digest(&pending)?)
                    {
                        return Err(Error::Schema);
                    }
                    let result = read_evidence(&tx, &row, &request, &pending.read).await?;
                    Some(EvidenceReply {
                        request: pending,
                        result,
                    })
                }
                None => None,
            };
            let request = ScanStepRequest {
                execution: request.execution,
                run,
                step: row.step as u64,
                previous_digest: unhex(&row.previous_digest)?,
                continuation: row.continuation.as_deref().map(decode).transpose()?,
                evidence,
                run_input: request.run_input,
            };
            encode(&request)?;
            Ok(request)
        }
        .await;
        store::finish(tx, result).await
    }

    pub async fn checkpoint_entries(
        &self,
        pin: HeadPin,
        read: StateRead,
    ) -> Result<EvidenceResult> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let h = head::Entity::find_by_id(pin.scope_id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            if h.revision != number(pin.old_revision)? {
                return Err(Error::Conflict);
            }
            let result = read_state(
                &tx,
                pin.slot,
                h.state_set_id.as_deref(),
                h.header.as_deref(),
                &read,
            )
            .await?;
            bound_page(result, |value| encode(value).map(|_| ()))
        }
        .await;
        store::finish(tx, result).await
    }
}

pub(super) async fn read_evidence(
    db: &impl ConnectionTrait,
    run: &run::Model,
    request: &PrepareScan,
    read: &EvidenceRead,
) -> Result<EvidenceResult> {
    let result = match read {
        EvidenceRead::OldCheckpoint { head: pin, read } => {
            if !request.heads.contains(pin) {
                return Err(Error::Evidence("head is not pinned by this run"));
            }
            let frozen =
                run_head::Entity::find_by_id((run.command_id.clone(), i32::from(pin.slot)))
                    .one(db)
                    .await?
                    .ok_or(Error::Schema)?;
            let current = head::Entity::find_by_id(pin.scope_id.to_string())
                .one(db)
                .await?
                .ok_or(Error::Schema)?;
            if current.revision != number(pin.old_revision)?
                || current.state_set_id != frozen.old_state_set_id
            {
                return Err(Error::Conflict);
            }
            read_state(
                db,
                pin.slot,
                current.state_set_id.as_deref(),
                current.header.as_deref(),
                read,
            )
            .await
        }
        EvidenceRead::RunPage { page: key, read } => {
            read_page(db, &run.command_id, key, read).await
        }
        EvidenceRead::RunRecord { read } => read_record(db, &run.command_id, read).await,
    }?;
    let pending: EvidenceRequest = decode(run.pending_read.as_deref().ok_or(Error::Schema)?)?;
    bound_page(result, |result| {
        let input = ScanStepRequest {
            execution: request.execution.clone(),
            run: RunPin {
                run_id: request.command_id,
                binding_digest: binding_digest(&request.execution.binding)?,
                heads: request.heads.clone(),
            },
            step: run.step as u64,
            previous_digest: unhex(&run.previous_digest)?,
            continuation: run.continuation.as_deref().map(decode).transpose()?,
            evidence: Some(EvidenceReply {
                request: pending.clone(),
                result: result.clone(),
            }),
            run_input: request.run_input.clone(),
        };
        // Include the actual Action request envelope in the protocol byte budget.
        encode(&Request::ScanStep(input)).map(|_| ())
    })
}

async fn read_state(
    db: &impl ConnectionTrait,
    slot: u16,
    set_id: Option<&str>,
    header: Option<&[u8]>,
    read: &StateRead,
) -> Result<EvidenceResult> {
    match read {
        StateRead::Header => match header {
            Some(value) => Ok(EvidenceResult::Found {
                row: EvidenceRow::HeadHeader {
                    head: slot,
                    value: decode(value)?,
                },
            }),
            None => Ok(EvidenceResult::Missing),
        },
        StateRead::Point { set, key } => {
            store::text(set, MAX_KEY_BYTES)?;
            store::text(key, MAX_KEY_BYTES)?;
            let Some(id) = set_id else {
                return Ok(EvidenceResult::Missing);
            };
            let row = state_entry::Entity::find()
                .filter(state_entry::Column::SetId.eq(id))
                .filter(
                    state_entry::Column::SetDigest
                        .eq(blake3::hash(set.as_bytes()).to_hex().to_string()),
                )
                .filter(
                    state_entry::Column::KeyDigest
                        .eq(blake3::hash(key.as_bytes()).to_hex().to_string()),
                )
                .one(db)
                .await?;
            match row {
                Some(row) => {
                    if row.set != *set || row.key != *key {
                        return Err(Error::Conflict);
                    }
                    Ok(EvidenceResult::Found {
                        row: entry_wire(row, slot)?,
                    })
                }
                None => Ok(EvidenceResult::Missing),
            }
        }
        StateRead::KeysetPage { set, after, limit } => {
            store::text(set, MAX_KEY_BYTES)?;
            let limit = page_limit(*limit)?;
            let Some(id) = set_id else {
                return Ok(empty_page());
            };
            let rows = state_entry::Entity::find()
                .filter(state_entry::Column::SetId.eq(id))
                .filter(
                    state_entry::Column::SetDigest
                        .eq(blake3::hash(set.as_bytes()).to_hex().to_string()),
                )
                .filter(
                    state_entry::Column::Ordinal.gt(after.map(number).transpose()?.unwrap_or(-1)),
                )
                .order_by_asc(state_entry::Column::Ordinal)
                .limit(limit + 1)
                .all(db)
                .await?;
            let end = page_end(
                rows.len(),
                limit,
                rows.get(limit.saturating_sub(1) as usize)
                    .map(|r| r.ordinal as u64),
            );
            Ok(EvidenceResult::Page {
                rows: rows
                    .into_iter()
                    .take(limit as usize)
                    .map(|r| {
                        if r.set != *set {
                            return Err(Error::Conflict);
                        }
                        entry_wire(r, slot)
                    })
                    .collect::<Result<_>>()?,
                end,
            })
        }
    }
}
fn entry_wire(row: state_entry::Model, slot: u16) -> Result<EvidenceRow> {
    let mut entry: StateEntry = decode(&row.payload)?;
    entry.head = slot;
    Ok(EvidenceRow::StateEntry { entry })
}
async fn read_page(
    db: &impl ConnectionTrait,
    id: &str,
    key: &PageKey,
    read: &PageRead,
) -> Result<EvidenceResult> {
    let key_digest = page_key(key)?;
    let page = page::Entity::find_by_id((id.to_owned(), key_digest.clone()))
        .one(db)
        .await?;
    let Some(page) = page else {
        return Ok(if matches!(read, PageRead::KeysetPage { .. }) {
            empty_page()
        } else {
            EvidenceResult::Missing
        });
    };
    match read {
        PageRead::Header => Ok(EvidenceResult::Found {
            row: EvidenceRow::PageHeader {
                page: PageManifest {
                    page: key.clone(),
                    stored_parts: page.parts as u32,
                    stored_records: page.records as u64,
                    sealed: page.seal.as_deref().map(decode).transpose()?,
                },
            },
        }),
        PageRead::Point { index } => {
            let row = page_part::Entity::find_by_id((id.to_owned(), key_digest, i64::from(*index)))
                .one(db)
                .await?;
            match row {
                Some(row) => Ok(EvidenceResult::Found {
                    row: EvidenceRow::PagePart {
                        part: decode(&row.payload)?,
                    },
                }),
                None => Ok(EvidenceResult::Missing),
            }
        }
        PageRead::KeysetPage { after, limit } => {
            let limit = page_limit(*limit)?;
            let rows = page_part::Entity::find()
                .filter(page_part::Column::ScanId.eq(id))
                .filter(page_part::Column::PageKey.eq(key_digest))
                .filter(page_part::Column::Index.gt(after.map(i64::from).unwrap_or(-1)))
                .order_by_asc(page_part::Column::Index)
                .limit(limit + 1)
                .all(db)
                .await?;
            let end = page_end(
                rows.len(),
                limit,
                rows.get(limit.saturating_sub(1) as usize)
                    .map(|r| r.index as u64),
            );
            Ok(EvidenceResult::Page {
                rows: rows
                    .into_iter()
                    .take(limit as usize)
                    .map(|r| {
                        Ok(EvidenceRow::PagePart {
                            part: decode(&r.payload)?,
                        })
                    })
                    .collect::<Result<_>>()?,
                end,
            })
        }
    }
}
async fn read_record(
    db: &impl ConnectionTrait,
    id: &str,
    read: &RecordRead,
) -> Result<EvidenceResult> {
    if let RecordRead::Candidate { head: slot, read } = read {
        let pin = run_head::Entity::find_by_id((id.to_owned(), i32::from(*slot)))
            .one(db)
            .await?
            .ok_or(Error::Evidence("unknown candidate head"))?;
        return read_state(
            db,
            *slot,
            Some(&pin.candidate_set_id),
            pin.candidate_header.as_deref(),
            read,
        )
        .await;
    }
    if let RecordRead::Point { ordinal } = read {
        return match record::Entity::find_by_id((id.to_owned(), number(*ordinal)?))
            .one(db)
            .await?
        {
            Some(row) => Ok(EvidenceResult::Found {
                row: record_wire(db, row).await?,
            }),
            None => Ok(EvidenceResult::Missing),
        };
    }
    let (after, limit) = match read {
        RecordRead::KeysetPage { after, limit }
        | RecordRead::OnPage { after, limit, .. }
        | RecordRead::SourceKey { after, limit, .. } => (*after, page_limit(*limit)?),
        _ => return Err(Error::Schema),
    };
    let mut query = record::Entity::find()
        .filter(record::Column::ScanId.eq(id))
        .filter(record::Column::Ordinal.gt(after.map(number).transpose()?.unwrap_or(-1)));
    match read {
        RecordRead::OnPage { page, .. } => {
            query = query.filter(record::Column::PageKey.eq(page_key(page)?));
        }
        RecordRead::SourceKey { key, .. } => {
            query = query.filter(
                record::Column::ObjectKey.eq(blake3::hash(key.as_bytes()).to_hex().to_string()),
            );
        }
        _ => {}
    }
    let rows = query
        .order_by_asc(record::Column::Ordinal)
        .limit(limit + 1)
        .all(db)
        .await?;
    let end = page_end(
        rows.len(),
        limit,
        rows.get(limit.saturating_sub(1) as usize)
            .map(|r| r.ordinal as u64),
    );
    let mut result = Vec::new();
    for row in rows.into_iter().take(limit as usize) {
        if let RecordRead::SourceKey { key, .. } = read {
            let observed: RecordRow = decode(&row.observation)?;
            if observed.source_key != *key {
                return Err(Error::Conflict);
            }
        }
        result.push(record_wire(db, row).await?);
    }
    Ok(EvidenceResult::Page { rows: result, end })
}
async fn record_wire(db: &impl ConnectionTrait, row: record::Model) -> Result<EvidenceRow> {
    let stored = outcome::Entity::find_by_id((row.scan_id.clone(), row.ordinal))
        .one(db)
        .await?;
    let outcome = stored
        .map(|value| -> Result<RecordedOutcome> {
            if value.kind == "published" {
                let proof: PublicationProof = decode(&value.proof)?;
                Ok(RecordedOutcome::Published {
                    proof: proof.projection,
                })
            } else {
                decode(&value.proof)
            }
        })
        .transpose()?;
    Ok(EvidenceRow::Record {
        row: decode(&row.observation)?,
        decision: row.decision.as_deref().map(decode).transpose()?,
        outcome,
    })
}
fn empty_page() -> EvidenceResult {
    EvidenceResult::Page {
        rows: Vec::new(),
        end: PageEnd::End,
    }
}
fn page_end(length: usize, limit: u64, through: Option<u64>) -> PageEnd {
    if length > limit as usize {
        PageEnd::More {
            after: through.expect("nonempty bounded page"),
        }
    } else {
        PageEnd::End
    }
}

// Row and byte bounds both constrain evidence pages. Short byte-limited pages
// retain a keyset continuation instead of turning a legal large set into failure.
fn bound_page(
    mut result: EvidenceResult,
    fits: impl Fn(&EvidenceResult) -> Result<()>,
) -> Result<EvidenceResult> {
    loop {
        match fits(&result) {
            Ok(()) => return Ok(result),
            Err(error) => {
                let EvidenceResult::Page { rows, end } = &mut result else {
                    return Err(error);
                };
                if rows.len() <= 1 {
                    return Err(error);
                }
                rows.pop();
                let after = match rows.last().ok_or(Error::Schema)? {
                    EvidenceRow::StateEntry { entry } => entry.ordinal,
                    EvidenceRow::PagePart { part } => u64::from(part.index),
                    EvidenceRow::Record { row, .. } => row.ordinal,
                    _ => return Err(Error::Schema),
                };
                *end = PageEnd::More { after };
            }
        }
    }
}
