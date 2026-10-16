//! Typed Management RPC projection. Business DTOs never pass through JSON.
mod common;
use super::*;
use crate::api as a;
use trove_integration_protocol as p;
use uuid::Uuid;

pub(crate) fn id(value: &str) -> Result<Uuid> {
    store::uuid(value)?;
    Uuid::parse_str(value).map_err(|_| Error::Invalid("UUID"))
}
pub(crate) fn limit(value: u32) -> Result<u16> {
    if value == 0 || value > MAX_PAGE_ROWS as u32 {
        return Err(Error::Invalid("scan page limit"));
    }
    Ok(value as u16)
}
impl TryFrom<a::ScanHeadPin> for p::HeadPin {
    type Error = Error;
    fn try_from(v: a::ScanHeadPin) -> Result<Self> {
        Ok(Self {
            slot: u16::try_from(v.slot).map_err(|_| Error::Invalid("head slot"))?,
            scope_id: id(&v.scope_id)?,
            old_revision: v.old_revision,
        })
    }
}
impl TryFrom<a::ScanCallOptions> for ScanCall {
    type Error = Error;
    fn try_from(v: a::ScanCallOptions) -> Result<Self> {
        if !v.context_json.is_empty() {
            store::json_context(&v.context_json)?;
        }
        Ok(Self {
            route: v.route.into_option().ok_or(Error::Invalid("route"))?,
            context_json: v.context_json,
        })
    }
}
pub(crate) fn prepare(v: a::ScanPrepare) -> Result<(PrepareScan, ScanCall)> {
    let call = v
        .call
        .into_option()
        .ok_or(Error::Invalid("scan call"))?
        .try_into()?;
    let request = PrepareScan {
        command_id: id(&v.command_id)?,
        scope_id: id(&v.scope_id)?,
        execution: v
            .execution
            .into_option()
            .ok_or(Error::Invalid("execution"))?
            .try_into()?,
        heads: v
            .heads
            .into_iter()
            .map(TryInto::try_into)
            .collect::<Result<_>>()?,
        max_file_bytes: v.max_file_bytes,
        run_input: v
            .run_input
            .into_option()
            .map(TryInto::try_into)
            .transpose()?,
    };
    Ok((request, call))
}
impl TryFrom<Scan> for a::ScanReceipt {
    type Error = Error;
    fn try_from(v: Scan) -> Result<Self> {
        Ok(Self {
            command_id: v.command_id.to_string(),
            request_digest: Some(unhex(&v.request_digest)?.into()).into(),
            state: (match v.state {
                ScanState::Observing => 1,
                ScanState::Prepared => 2,
                ScanState::Publishing => 3,
                ScanState::Committed => 4,
                ScanState::Interrupted => 5,
                ScanState::Cancelled => 6,
            })
            .into(),
            details: (match v.details {
                ScanDetails::Full => 1,
                ScanDetails::Archiving => 2,
                ScanDetails::Archived => 3,
            })
            .into(),
            revision: v.revision,
            step: v.step,
            pages: v.pages,
            records: v.records,
            outcomes: v.outcomes,
            cancel_requested: v.cancel_requested,
            committed_heads: v
                .committed_heads
                .into_iter()
                .map(|h| a::ScanCommittedHead {
                    slot: u32::from(h.slot),
                    scope_id: h.scope_id.to_string(),
                    revision: h.revision,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        })
    }
}
impl TryFrom<a::ScanPublicationTargetPage> for ScanPublicationTargetPage {
    type Error = Error;
    fn try_from(v: a::ScanPublicationTargetPage) -> Result<Self> {
        let page = Self {
            after: v.after,
            limit: limit(v.limit)?,
        };
        page.validate()?;
        Ok(page)
    }
}
impl TryFrom<ScanPublication> for a::ScanPublication {
    type Error = Error;
    fn try_from(v: ScanPublication) -> Result<Self> {
        Ok(Self {
            scan: Some(v.scan.try_into()?).into(),
            record_ordinal: v.record_ordinal,
            request: v.request.map(Into::into).into(),
            request_digest: v.request_digest,
            submission_recorded: v.submission_recorded,
            job: v.job.map(Into::into).into(),
            targets: v
                .targets
                .map(|targets| a::ScanPublicationTargets {
                    targets: targets.into_iter().map(Into::into).collect(),
                    ..Default::default()
                })
                .into(),
            ..Default::default()
        })
    }
}
impl From<ScanPublicationTarget> for a::ScanPublicationTarget {
    fn from(v: ScanPublicationTarget) -> Self {
        Self {
            key: v.key,
            size: v.size,
            staged_bytes: v.staged_bytes,
            directory: v.directory,
            enumerated: v.enumerated,
            sealed: v.sealed,
            has_intent: v.has_intent,
            published: v.published,
            ..Default::default()
        }
    }
}
impl From<Checkpoint> for a::ScanCheckpoint {
    fn from(v: Checkpoint) -> Self {
        Self {
            scope_id: v.scope_id.to_string(),
            revision: v.revision,
            header: v.header.map(Into::into).into(),
            entry_count: v.entry_count,
            ..Default::default()
        }
    }
}
impl TryFrom<a::ScanStateRead> for p::StateRead {
    type Error = Error;
    fn try_from(v: a::ScanStateRead) -> Result<Self> {
        use a::scan_state_read::Read;
        match v.read {
            Some(Read::Header(true)) => Ok(Self::Header),
            Some(Read::Point(v)) => Ok(Self::Point {
                set: v.set,
                key: v.key,
            }),
            Some(Read::Page(v)) => Ok(Self::KeysetPage {
                set: v.set,
                after: v.after,
                limit: limit(v.limit)?,
            }),
            _ => Err(Error::Invalid("state read")),
        }
    }
}
impl From<p::StateEntry> for a::ScanStateEntry {
    fn from(v: p::StateEntry) -> Self {
        Self {
            head: u32::from(v.head),
            set: v.set,
            ordinal: v.ordinal,
            key: v.key,
            value: Some(v.value.into()).into(),
            ..Default::default()
        }
    }
}
impl TryFrom<p::EvidenceResult> for a::ScanStateResult {
    type Error = Error;
    fn try_from(v: p::EvidenceResult) -> Result<Self> {
        use a::scan_state_result::Result as R;
        let result = match v {
            p::EvidenceResult::Missing => R::Missing(true),
            p::EvidenceResult::Found {
                row: p::EvidenceRow::HeadHeader { head, value },
            } => R::Header(
                a::ScanHeadHeader {
                    head: u32::from(head),
                    value: Some(value.into()).into(),
                    ..Default::default()
                }
                .into(),
            ),
            p::EvidenceResult::Found {
                row: p::EvidenceRow::StateEntry { entry },
            } => R::Entry(a::ScanStateEntry::from(entry).into()),
            p::EvidenceResult::Page { rows, end } => {
                let entries = rows
                    .into_iter()
                    .map(|row| match row {
                        p::EvidenceRow::StateEntry { entry } => Ok(entry.into()),
                        _ => Err(Error::Schema),
                    })
                    .collect::<Result<_>>()?;
                let end = Some(match end {
                    p::PageEnd::More { after } => a::scan_state_entries::End::MoreAfter(after),
                    p::PageEnd::End => a::scan_state_entries::End::Exhausted(true),
                });
                R::Page(
                    a::ScanStateEntries {
                        entries,
                        end,
                        ..Default::default()
                    }
                    .into(),
                )
            }
            _ => return Err(Error::Schema),
        };
        Ok(Self {
            result: Some(result),
            ..Default::default()
        })
    }
}
impl From<SourceObject> for a::ScanSourceObject {
    fn from(v: SourceObject) -> Self {
        Self {
            target_key: v.target_key,
            publication_scope: v.publication_scope,
            canonical_id: v.canonical_id,
            source_id: v.source_id.to_string(),
            item_id: v.item_id,
            object_revision: v.object_revision,
            source_version: v.source_version,
            publication_ref: v.publication_ref.map(Into::into).into(),
            ..Default::default()
        }
    }
}
