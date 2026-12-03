//! Recovery watermarks belong to a frozen input and a single selection scope.
use super::{Failure, Result, digest, source::TABLES};
use serde::{Deserialize, Serialize};
use trove_core::library::ItemSpaceKey;

// V12 records the date eligibility of each frozen binding in its original command.
pub const FORMAT: &str = "trove-file-store-metadata-v12";
pub const MAPPING_VERSION: u32 = 12;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub source_id: String,
    pub source_evidence: String,
    pub space: ItemSpaceKey,
    pub mapping_version: u32,
    pub limit: Option<u64>,
}

impl Scope {
    pub fn id(&self) -> Result<String> {
        digest(self)
    }

    pub fn identity(&self) -> Result<String> {
        // A limited run has its own watermarks, but shares the same immutable input.
        digest(&(
            &self.source_id,
            &self.source_evidence,
            &self.space,
            self.mapping_version,
        ))
    }

    pub fn validate(&self) -> Result<()> {
        if self.mapping_version != MAPPING_VERSION
            || self.source_evidence.len() != 64
            || !self
                .source_evidence
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
            || self.limit == Some(0)
        {
            return Err(Failure("journal_scope"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Counts {
    pub entities: u64,
    pub edges: u64,
    pub skipped: u64,
    pub source_path_unproven: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Progress {
    pub links: bool,
    pub table: String,
    /// The complete stable source key; it is also the source's seek cursor.
    pub cursor: Option<String>,
    pub seen: u64,
    pub done: bool,
    pub counts: Counts,
}

impl Progress {
    pub fn new(links: bool, table: &str) -> Self {
        Self {
            links,
            table: table.into(),
            cursor: None,
            seen: 0,
            done: false,
            counts: Counts::default(),
        }
    }

    pub fn validate(&self, scope: &Scope) -> Result<()> {
        let table = TABLES
            .iter()
            .find(|table| table.name == self.table)
            .ok_or(Failure("journal_progress"))?;
        if self.cursor.is_some() != (self.seen != 0)
            || scope.limit.is_some_and(|limit| self.seen > limit)
            || (!self.links
                && (self.counts.edges != 0
                    || self.counts.skipped != 0
                    || self.counts.source_path_unproven != 0))
            || (self.links && self.counts.entities != 0)
            || (self.counts.source_path_unproven != 0 && self.table != "view_edge_sources")
            || self.counts.source_path_unproven > self.seen
        {
            return Err(Failure("journal_progress"));
        }
        if let Some(cursor) = &self.cursor {
            table.key_values(cursor)?;
        }
        Ok(())
    }

    pub fn follows(&self, old: &Self) -> bool {
        self.links == old.links
            && self.table == old.table
            && self.seen >= old.seen
            && self.counts.entities >= old.counts.entities
            && self.counts.edges >= old.counts.edges
            && self.counts.skipped >= old.counts.skipped
            && self.counts.source_path_unproven >= old.counts.source_path_unproven
            && (!old.done || self == old)
            && (self.seen != old.seen || (self.cursor == old.cursor && self.counts == old.counts))
    }
}
