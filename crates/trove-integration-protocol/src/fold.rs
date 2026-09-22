use crate::*;
use serde::{Deserialize, Serialize};

/// Serializable bounded accumulator; persist with the same accepted rows. A
/// restored accumulator is trusted product state, not plugin evidence itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Fold {
    value: Digest,
    count: u64,
}
impl Fold {
    fn new(domain: &str) -> Result<Self> {
        Ok(Self {
            value: digest(&domain)?,
            count: 0,
        })
    }
    fn push<T: Serialize>(&mut self, value: &T) -> Result<()> {
        let next = self
            .count
            .checked_add(1)
            .ok_or(Error::Limit("fold count"))?;
        self.value = digest(&(
            "trove.integration.v1/fold",
            self.value,
            self.count,
            digest(value)?,
        ))?;
        self.count = next;
        Ok(())
    }
}

/// Parts and records are each folded in ordinal order. Interleaving their writes
/// across steps does not affect the final page digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageDigest {
    page: PageKey,
    first_record: u64,
    parts: Fold,
    records: Fold,
}
impl PageDigest {
    pub fn new(page: PageKey, first_record: u64) -> Result<Self> {
        Ok(Self {
            page,
            first_record,
            parts: Fold::new("trove.integration.v1/page-parts")?,
            records: Fold::new("trove.integration.v1/page-records")?,
        })
    }
    pub fn push_part(&mut self, part: &PagePart) -> Result<()> {
        if part.page != self.page || u64::from(part.index) != self.parts.count {
            return Err(Error::Mismatch("page part order"));
        }
        self.parts.push(part)
    }
    pub fn push_record(&mut self, row: &RecordRow) -> Result<()> {
        if row.page != self.page
            || u64::from(row.position) != self.records.count
            || Some(row.ordinal) != self.first_record.checked_add(self.records.count)
        {
            return Err(Error::Mismatch("page record order"));
        }
        self.records.push(row)
    }
    pub fn seal(&self) -> Result<PageSeal> {
        let part_count = u32::try_from(self.parts.count).map_err(|_| Error::Limit("page parts"))?;
        Ok(PageSeal {
            page: self.page.clone(),
            part_count,
            first_record: self.first_record,
            record_count: self.records.count,
            digest: digest(&(
                "trove.integration.v1/page",
                &self.page,
                part_count,
                self.first_record,
                self.records.count,
                self.parts.value,
                self.records.value,
            ))?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CandidateDigest {
    head: u16,
    entries: Fold,
}
impl CandidateDigest {
    pub fn new(head: u16) -> Result<Self> {
        Ok(Self {
            head,
            entries: Fold::new("trove.integration.v1/candidate-entries")?,
        })
    }
    pub fn push(&mut self, entry: &StateEntry) -> Result<()> {
        if entry.head != self.head || entry.ordinal != self.entries.count {
            return Err(Error::Mismatch("candidate entry order"));
        }
        self.entries.push(entry)
    }
    pub fn finish(&self) -> Result<Digest> {
        digest(&(
            "trove.integration.v1/candidate",
            self.head,
            self.entries.count,
            self.entries.value,
        ))
    }
    pub fn count(&self) -> u64 {
        self.entries.count
    }
    pub fn seal(&self, header: StatePart) -> Result<CandidateSeal> {
        Ok(CandidateSeal {
            head: self.head,
            header,
            entry_count: self.count(),
            entries_digest: self.finish()?,
        })
    }
}

/// Fold final (record, decision) pairs by occurrence ordinal, after every
/// decision exists. Decisions may arrive in later steps than their records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparedDigest {
    records: Fold,
}
impl PreparedDigest {
    pub fn new() -> Result<Self> {
        Ok(Self {
            records: Fold::new("trove.integration.v1/records-and-decisions")?,
        })
    }
    pub fn push(&mut self, record: &RecordRow, decision: &Decision) -> Result<()> {
        if record.ordinal != self.records.count || decision.record != record.ordinal {
            return Err(Error::Mismatch("prepared record/decision order"));
        }
        self.records.push(&(record, decision))
    }
    pub fn finish(&self) -> Result<Digest> {
        digest(&(
            "trove.integration.v1/prepared",
            self.records.count,
            self.records.value,
        ))
    }
    pub fn count(&self) -> u64 {
        self.records.count
    }
}
