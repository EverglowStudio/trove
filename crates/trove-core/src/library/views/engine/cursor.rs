//! Keyset cursor encoding, strict validation, and anchor-based relocation for app views.

use super::super::OrderDirection;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use weft_core::{
    ConnectError,
    items::{ItemPredicate, ItemQuery, ItemQueryScope, ItemReadVersion, ItemSpaceKey},
};

pub const VIEW_CURSOR_VERSION: u32 = 1;
const MAX_CURSOR_BYTES: usize = 4096;
const VIEW_CURSOR_SCOPE_DIGEST_CONTEXT: &str = "trove.view.cursor-scope-digest.v1";
const VIEW_CURSOR_BINDING_DIGEST_CONTEXT: &str = "trove.view.cursor-binding-digest.v1";

/// Canonicalize and validate an `ItemQueryScope` using Weft's static query normalization rules.
pub fn canonicalize_scope(scope: &ItemQueryScope) -> Result<ItemQueryScope, ConnectError> {
    ItemQuery {
        scope: scope.clone(),
        predicate: ItemPredicate::default(),
        order: Vec::new(),
    }
    .normalized()
    .map(|q| q.scope)
    .map_err(|_| ConnectError::invalid_argument("invalid view query scope"))
}

/// Compute the canonical cursor authorization-scope digest binding both library space identity
/// (`app_id`, `workspace_id`) and the canonical effective `ItemQueryScope`.
pub fn scope_binding_digest(
    space: &ItemSpaceKey,
    scope: &ItemQueryScope,
) -> Result<String, ConnectError> {
    let canonical_scope = canonicalize_scope(scope)?;
    let bytes = serde_json::to_vec(&(&space.app_id, &space.workspace_id, &canonical_scope))
        .map_err(|_| ConnectError::invalid_argument("view scope binding encoding failed"))?;
    let mut hasher = blake3::Hasher::new_derive_key(VIEW_CURSOR_SCOPE_DIGEST_CONTEXT);
    hasher.update(&bytes);
    Ok(hasher.finalize().to_hex().to_string())
}

/// Bind a structural query digest together with its space & authorization-scope digest.
pub fn cursor_binding_digest(structural_query_digest: &str, scope_digest: &str) -> String {
    let mut hasher = blake3::Hasher::new_derive_key(VIEW_CURSOR_BINDING_DIGEST_CONTEXT);
    hasher.update(&(structural_query_digest.len() as u64).to_be_bytes());
    hasher.update(structural_query_digest.as_bytes());
    hasher.update(&(scope_digest.len() as u64).to_be_bytes());
    hasher.update(scope_digest.as_bytes());
    hasher.finalize().to_hex().to_string()
}

/// Pagination direction for keyset cursor traversal.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PageDirection {
    #[default]
    Forward,
    Backward,
}

/// Serializable comparable scalar atom inside a `CursorSortKey`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SortAtom {
    Int { value: i64 },
    Text { value: String },
    Bool { value: bool },
    Hash { hex: String },
    Missing,
}

impl SortAtom {
    fn discriminant_rank(&self) -> u8 {
        match self {
            Self::Int { .. } => 0,
            Self::Bool { .. } => 1,
            Self::Text { .. } => 2,
            Self::Hash { .. } => 3,
            Self::Missing => 4,
        }
    }

    fn cmp_present(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Int { value: a }, Self::Int { value: b }) => a.cmp(b),
            (Self::Bool { value: a }, Self::Bool { value: b }) => a.cmp(b),
            (Self::Text { value: a }, Self::Text { value: b }) => a.cmp(b),
            (Self::Hash { hex: a }, Self::Hash { hex: b }) => a.cmp(b),
            _ => self.discriminant_rank().cmp(&other.discriminant_rank()),
        }
    }
}

/// One directed sort key component where `Missing` ALWAYS sorts last regardless of
/// `OrderDirection::Asc` or `OrderDirection::Desc`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CursorSortKey {
    pub direction: OrderDirection,
    pub value: SortAtom,
}

impl CursorSortKey {
    pub fn asc_int(value: Option<i64>) -> Self {
        Self {
            direction: OrderDirection::Asc,
            value: value.map_or(SortAtom::Missing, |v| SortAtom::Int { value: v }),
        }
    }

    pub fn desc_int(value: Option<i64>) -> Self {
        Self {
            direction: OrderDirection::Desc,
            value: value.map_or(SortAtom::Missing, |v| SortAtom::Int { value: v }),
        }
    }

    pub fn int(direction: OrderDirection, value: Option<i64>) -> Self {
        Self {
            direction,
            value: value.map_or(SortAtom::Missing, |v| SortAtom::Int { value: v }),
        }
    }

    pub fn text(direction: OrderDirection, value: Option<String>) -> Self {
        Self {
            direction,
            value: value.map_or(SortAtom::Missing, |v| SortAtom::Text { value: v }),
        }
    }

    pub fn boolean(direction: OrderDirection, value: Option<bool>) -> Self {
        Self {
            direction,
            value: value.map_or(SortAtom::Missing, |v| SortAtom::Bool { value: v }),
        }
    }

    pub fn random_hash(hex: String) -> Self {
        Self {
            direction: OrderDirection::Asc,
            value: SortAtom::Hash { hex },
        }
    }
}

impl Ord for CursorSortKey {
    fn cmp(&self, other: &Self) -> Ordering {
        match (&self.value, &other.value) {
            (SortAtom::Missing, SortAtom::Missing) => Ordering::Equal,
            (SortAtom::Missing, _) => Ordering::Greater,
            (_, SortAtom::Missing) => Ordering::Less,
            (a, b) => match self.direction {
                OrderDirection::Asc => a.cmp_present(b),
                OrderDirection::Desc => b.cmp_present(a),
            },
        }
    }
}

impl PartialOrd for CursorSortKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Keyset pagination cursor bound to query digest, library space & authorization scope digest,
/// read version, group path, composite level sort keys, direction, random seed digest, and
/// stable anchor ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewCursor {
    pub version: u32,
    pub query_digest: String,
    pub scope_digest: String,
    pub read_version: ItemReadVersion,
    pub group_path: Vec<String>,
    pub last_level_keys: Vec<CursorSortKey>,
    pub direction: PageDirection,
    pub seed_digest: String,
    pub anchor_id: String,
}

impl ViewCursor {
    pub fn encode(&self) -> Result<String, ConnectError> {
        let json = serde_json::to_vec(self)
            .map_err(|_| ConnectError::invalid_argument("view cursor encoding failed"))?;
        let token = URL_SAFE_NO_PAD.encode(json);
        if token.len() > MAX_CURSOR_BYTES {
            return Err(ConnectError::invalid_argument(
                "view cursor exceeds 4096-byte budget",
            ));
        }
        Ok(token)
    }

    pub fn decode(token: &str) -> Result<Self, ConnectError> {
        if token.is_empty() || token.len() > MAX_CURSOR_BYTES {
            return Err(ConnectError::invalid_argument("invalid view cursor length"));
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(token)
            .map_err(|_| ConnectError::invalid_argument("malformed view cursor encoding"))?;
        let cursor: Self = serde_json::from_slice(&bytes)
            .map_err(|_| ConnectError::invalid_argument("malformed view cursor payload"))?;
        if cursor.version != VIEW_CURSOR_VERSION
            || cursor.anchor_id.is_empty()
            || cursor.query_digest.is_empty()
            || cursor.scope_digest.is_empty()
        {
            return Err(ConnectError::invalid_argument(
                "unsupported view cursor version or empty cursor binding",
            ));
        }
        Ok(cursor)
    }

    /// Validate that this cursor matches the active authorization scope & library space,
    /// query digest, random seed digest, and snapshot `read_version`.
    pub fn validate_against(
        &self,
        expected_query_digest: &str,
        expected_scope_digest: &str,
        expected_seed_digest: &str,
        expected_read_version: &ItemReadVersion,
    ) -> Result<(), ConnectError> {
        if self.scope_digest != expected_scope_digest {
            return Err(ConnectError::invalid_argument(
                "view cursor invalidated by authorization scope or library space change; relocate using anchor",
            ));
        }
        if self.query_digest != expected_query_digest {
            return Err(ConnectError::invalid_argument(
                "view cursor invalidated by query change; relocate using anchor",
            ));
        }
        if self.seed_digest != expected_seed_digest {
            return Err(ConnectError::invalid_argument(
                "view cursor invalidated by random seed change; relocate using anchor",
            ));
        }
        if self.read_version != *expected_read_version {
            return Err(ConnectError::aborted(
                "view cursor invalidated by library version change; relocate using anchor",
            ));
        }
        Ok(())
    }
}

/// Stable anchor used to relocate the viewport after cursor invalidation (query change,
/// re-randomization, or read-version advance).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewAnchor {
    pub row_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_known_keys: Option<Vec<CursorSortKey>>,
}
