//! Search the public Catalog fields in the current Library scope.

mod text;

use serde::{Deserialize, Serialize};

/// Ordered from strongest to weakest, before the field and stable Item identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchMatch {
    Identifier,
    Exact,
    Original,
    Pinyin,
    Initials,
    Typo,
}
