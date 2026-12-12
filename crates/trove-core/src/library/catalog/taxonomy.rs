//! Tag alias/parent taxonomy APIs and deterministic post-merge CRDT closure resolver
//! (Codex P1-6).
//!
//! Edge directions match the Catalog schema and existing tests:
//! - `trove:tag_alias`: `alias_tag_id -> canonical_tag_id`
//! - `trove:tag_parent`: `child_tag_id -> parent_tag_id`
//!
//! Raw provider `trove:tagged` assertions are NEVER mutated or deleted by any
//! taxonomy operation. Write-time local DFS cycle rejection and single-canonical
//! alias checks provide immediate UX validation, while `resolve_tag_taxonomy`
//! guarantees deterministic, replica-independent convergence after concurrent
//! multi-replica CRDT merges by sorting edges on `(confirmed DESC, edge_id ASC)`
//! and surfacing any dropped conflicting edges in `TaxonomyConflict`.

use super::{
    Assertion, CONFIRMED_PROPERTY, Catalog, SOURCE_PROPERTY, TAG_ALIAS_RELATION,
    TAG_PARENT_RELATION, TAG_TYPE, assertion_mutation, facts, nonempty,
    person::CONFIDENCE_PROPERTY,
};
use crate::library::{Item, ItemMutation, ItemProperties, ItemRef};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use weft_core::{
    ConnectError,
    items::{
        ItemContentKind, ItemFilter, ItemPropertyMutation, ItemPropertyValue, ItemQuery,
        ItemQueryScope,
    },
};

/// Assertion metadata attached to a `trove:tag_alias` or `trove:tag_parent` edge.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TagRelationAssertion {
    pub source: String,
    pub confirmed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confidence: Option<f64>,
}

impl TagRelationAssertion {
    pub fn validate(&self) -> Result<(), ConnectError> {
        nonempty(&self.source, 1024, "tag relation source")?;
        facts::validate_public_text(&self.source, "tag relation source")?;
        if let Some(conf) = self.confidence
            && (!conf.is_finite() || !(0.0..=1.0).contains(&conf))
        {
            return Err(ConnectError::invalid_argument(
                "tag relation confidence must be finite and within 0.0..=1.0",
            ));
        }
        Ok(())
    }
}

/// Which tag taxonomy relation a conflict belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TagTaxonomyRelation {
    Alias,
    Parent,
}

/// One raw replicated `trove:tag_alias` or `trove:tag_parent` edge fed into the
/// pure deterministic post-merge resolver.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TagTaxonomyEdge {
    pub edge_id: String,
    pub from_tag_id: String,
    pub to_tag_id: String,
    pub confirmed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

/// Conflict detected and deterministically resolved during post-merge taxonomy
/// closure calculation (for example after concurrent offline multi-replica edits).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TaxonomyConflict {
    /// Two or more live `trove:tag_alias` edges point the same alias tag to
    /// different canonical targets. The highest-priority edge under
    /// `(confirmed DESC, edge_id ASC)` wins; runner-ups are surfaced here.
    MultipleAliasTargets {
        alias_tag_id: String,
        winning_edge_id: String,
        winning_target_tag_id: String,
        dropped_edge_id: String,
        dropped_target_tag_id: String,
    },
    /// A cycle (or self-loop, including a parent edge whose endpoints collapsed
    /// to the same canonical tag via alias resolution) was broken by dropping
    /// the lowest-priority back-edge under `(confirmed DESC, edge_id ASC)`.
    CycleBroken {
        relation: TagTaxonomyRelation,
        dropped_edge_id: String,
        from_tag_id: String,
        to_tag_id: String,
    },
}

/// Deterministic post-merge tag taxonomy DAG derived purely from replicated
/// `trove:tag_alias` and `trove:tag_parent` edges.
///
/// Stores the resolved cycle-free parent DAG in linear $O(V + E)$ memory
/// (`parents_by_tag`) and evaluates transitive ancestor closures on demand via
/// [`Self::ancestors_of`] / [`Self::ancestors_bounded`] (Codex P1-14).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedTagTaxonomy {
    /// Maps every aliased tag ID to its canonical root tag ID.
    pub canonical_by_tag: BTreeMap<String, String>,
    /// Inverse map: canonical tag ID -> all alias tag IDs resolving to it.
    pub aliases_by_canonical: BTreeMap<String, BTreeSet<String>>,
    /// Winning direct alias edge per alias tag ID.
    pub active_alias_edges: BTreeMap<String, TagTaxonomyEdge>,
    /// Resolved acyclic direct parents on canonical tag IDs (`child -> sorted unique parents`).
    pub parents_by_tag: BTreeMap<String, Vec<String>>,
    /// Deterministic list of conflicts dropped during convergence.
    pub conflicts: Vec<TaxonomyConflict>,
}

impl ResolvedTagTaxonomy {
    /// Return the canonical tag ID for `tag_id` (or `tag_id` itself if unaliased).
    pub fn canonical_of<'a>(&'a self, tag_id: &'a str) -> &'a str {
        self.canonical_by_tag
            .get(tag_id)
            .map(String::as_str)
            .unwrap_or(tag_id)
    }

    /// Return the direct canonical parent tag IDs for `tag_id` (resolving aliases first).
    pub fn direct_parents_of(&self, tag_id: &str) -> &[String] {
        let canonical = self.canonical_of(tag_id);
        self.parents_by_tag
            .get(canonical)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    /// Compute all canonical ancestor tag IDs for `tag_id` on demand via
    /// deduplicated BFS over the cycle-free `parents_by_tag` DAG.
    pub fn ancestors_of(&self, tag_id: &str) -> BTreeSet<String> {
        self.ancestors_bounded(tag_id, usize::MAX)
            .expect("unbounded ancestor traversal cannot exceed usize::MAX")
    }

    /// Compute canonical ancestor tag IDs for `tag_id` on demand with a hard
    /// node cap (`max_nodes`) to bound query memory and latency.
    pub fn ancestors_bounded(
        &self,
        tag_id: &str,
        max_nodes: usize,
    ) -> Result<BTreeSet<String>, ConnectError> {
        let canonical = self.canonical_of(tag_id);
        let mut ancestors = BTreeSet::new();
        let mut queue: VecDeque<&str> = VecDeque::new();
        if let Some(parents) = self.parents_by_tag.get(canonical) {
            for p in parents {
                if ancestors.len() >= max_nodes && !ancestors.contains(p.as_str()) {
                    return Err(ConnectError::resource_exhausted(format!(
                        "tag ancestor closure exceeds maximum of {max_nodes} nodes"
                    )));
                }
                if ancestors.insert(p.clone()) {
                    queue.push_back(p.as_str());
                }
            }
        }
        while let Some(curr) = queue.pop_front() {
            if let Some(next_parents) = self.parents_by_tag.get(curr) {
                for p in next_parents {
                    if ancestors.contains(p.as_str()) {
                        continue;
                    }
                    if ancestors.len() >= max_nodes {
                        return Err(ConnectError::resource_exhausted(format!(
                            "tag ancestor closure exceeds maximum of {max_nodes} nodes"
                        )));
                    }
                    ancestors.insert(p.clone());
                    queue.push_back(p.as_str());
                }
            }
        }
        Ok(ancestors)
    }

    /// Return `{canonical_of(tag_id)} ∪ ancestors_of(tag_id)`.
    pub fn expanded_closure_of(&self, tag_id: &str) -> BTreeSet<String> {
        let canonical = self.canonical_of(tag_id);
        let mut closure = self.ancestors_of(canonical);
        closure.insert(canonical.to_owned());
        closure
    }

    /// Bounded variant of [`Self::expanded_closure_of`] failing closed if the
    /// total closure (including the canonical root tag itself) exceeds `max_nodes`.
    pub fn expanded_closure_bounded(
        &self,
        tag_id: &str,
        max_nodes: usize,
    ) -> Result<BTreeSet<String>, ConnectError> {
        if max_nodes == 0 {
            return Err(ConnectError::resource_exhausted(
                "tag closure exceeds maximum of 0 nodes",
            ));
        }
        let canonical = self.canonical_of(tag_id);
        let mut closure = self.ancestors_bounded(canonical, max_nodes - 1)?;
        closure.insert(canonical.to_owned());
        Ok(closure)
    }
}

/// Deterministic post-merge taxonomy resolver (pure, WASM-safe, replica-invariant,
/// linear $O(V + E)$ memory).
///
/// Orders edges strictly by `(confirmed DESC, edge_id ASC, from_tag_id ASC, to_tag_id ASC)`:
/// 1. Resolves `trove:tag_alias` edges into a single-target acyclic forest,
///    surfacing lower-priority dual-alias targets in `TaxonomyConflict::MultipleAliasTargets`
///    and cycle-closing back-edges in `TaxonomyConflict::CycleBroken`.
/// 2. Projects `trove:tag_parent` edges onto canonical tag IDs and breaks any cycle
///    by dropping the lowest-priority back-edge (`TaxonomyConflict::CycleBroken`),
///    retaining the compact cycle-free DAG in `parents_by_tag` for on-demand closure queries.
pub fn resolve_tag_taxonomy(
    alias_edges: &[TagTaxonomyEdge],
    parent_edges: &[TagTaxonomyEdge],
) -> ResolvedTagTaxonomy {
    let mut resolved = ResolvedTagTaxonomy::default();

    // --- Phase 1: Deterministic alias forest resolution ---
    let mut sorted_aliases: Vec<&TagTaxonomyEdge> = alias_edges.iter().collect();
    sorted_aliases.sort_by(|lhs, rhs| edge_priority_key(lhs).cmp(&edge_priority_key(rhs)));

    let mut direct_alias: BTreeMap<String, String> = BTreeMap::new();
    let mut alias_in_degree: BTreeMap<String, usize> = BTreeMap::new();
    for edge in sorted_aliases {
        if edge.from_tag_id == edge.to_tag_id {
            resolved.conflicts.push(TaxonomyConflict::CycleBroken {
                relation: TagTaxonomyRelation::Alias,
                dropped_edge_id: edge.edge_id.clone(),
                from_tag_id: edge.from_tag_id.clone(),
                to_tag_id: edge.to_tag_id.clone(),
            });
            continue;
        }
        if let Some(winner) = resolved.active_alias_edges.get(&edge.from_tag_id) {
            if winner.to_tag_id != edge.to_tag_id {
                resolved
                    .conflicts
                    .push(TaxonomyConflict::MultipleAliasTargets {
                        alias_tag_id: edge.from_tag_id.clone(),
                        winning_edge_id: winner.edge_id.clone(),
                        winning_target_tag_id: winner.to_tag_id.clone(),
                        dropped_edge_id: edge.edge_id.clone(),
                        dropped_target_tag_id: edge.to_tag_id.clone(),
                    });
            }
            continue;
        }
        // Adding `from -> to` creates a cycle iff `from` has incoming alias edges AND
        // `to` has outgoing alias edges AND `from` is reachable from `to`.
        let may_cycle = alias_in_degree.get(&edge.from_tag_id).copied().unwrap_or(0) > 0
            && direct_alias.contains_key(&edge.to_tag_id);
        if may_cycle && alias_chain_reaches(&direct_alias, &edge.to_tag_id, &edge.from_tag_id) {
            resolved.conflicts.push(TaxonomyConflict::CycleBroken {
                relation: TagTaxonomyRelation::Alias,
                dropped_edge_id: edge.edge_id.clone(),
                from_tag_id: edge.from_tag_id.clone(),
                to_tag_id: edge.to_tag_id.clone(),
            });
            continue;
        }
        direct_alias.insert(edge.from_tag_id.clone(), edge.to_tag_id.clone());
        *alias_in_degree.entry(edge.to_tag_id.clone()).or_insert(0) += 1;
        resolved
            .active_alias_edges
            .insert(edge.from_tag_id.clone(), edge.clone());
    }

    // Materialize transitive canonical roots in O(N) using memoized path compression.
    let alias_keys: Vec<String> = direct_alias.keys().cloned().collect();
    for alias_id in alias_keys {
        if resolved.canonical_by_tag.contains_key(&alias_id) {
            continue;
        }
        let mut chain: Vec<&str> = Vec::new();
        let mut cursor = alias_id.as_str();
        let root: String = loop {
            if let Some(cached) = resolved.canonical_by_tag.get(cursor) {
                break cached.clone();
            }
            let Some(next) = direct_alias.get(cursor) else {
                break cursor.to_owned();
            };
            chain.push(cursor);
            cursor = next.as_str();
            debug_assert!(chain.len() <= direct_alias.len());
            if chain.len() > direct_alias.len() {
                break cursor.to_owned();
            }
        };
        for node in chain {
            resolved
                .canonical_by_tag
                .insert(node.to_owned(), root.clone());
            resolved
                .aliases_by_canonical
                .entry(root.clone())
                .or_default()
                .insert(node.to_owned());
        }
    }

    // --- Phase 2: Deterministic parent DAG resolution on canonical tag IDs ---
    let mut sorted_parents: Vec<&TagTaxonomyEdge> = parent_edges.iter().collect();
    sorted_parents.sort_by(|lhs, rhs| edge_priority_key(lhs).cmp(&edge_priority_key(rhs)));

    let mut direct_parent_sets: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut parent_in_degree: BTreeMap<String, usize> = BTreeMap::new();

    for edge in sorted_parents {
        let canon_from = resolved.canonical_of(&edge.from_tag_id).to_owned();
        let canon_to = resolved.canonical_of(&edge.to_tag_id).to_owned();
        if canon_from == canon_to {
            resolved.conflicts.push(TaxonomyConflict::CycleBroken {
                relation: TagTaxonomyRelation::Parent,
                dropped_edge_id: edge.edge_id.clone(),
                from_tag_id: edge.from_tag_id.clone(),
                to_tag_id: edge.to_tag_id.clone(),
            });
            continue;
        }
        if direct_parent_sets
            .get(&canon_from)
            .is_some_and(|parents| parents.contains(&canon_to))
        {
            // Duplicate assertion for an already-accepted canonical parent link.
            continue;
        }
        // Adding `canon_from -> canon_to` can only close a cycle if `canon_from`
        // already has an incoming edge AND `canon_to` already has an outgoing edge.
        let may_cycle = parent_in_degree.get(&canon_from).copied().unwrap_or(0) > 0
            && direct_parent_sets.contains_key(&canon_to);
        if may_cycle && dag_reaches(&direct_parent_sets, &canon_to, &canon_from) {
            resolved.conflicts.push(TaxonomyConflict::CycleBroken {
                relation: TagTaxonomyRelation::Parent,
                dropped_edge_id: edge.edge_id.clone(),
                from_tag_id: edge.from_tag_id.clone(),
                to_tag_id: edge.to_tag_id.clone(),
            });
            continue;
        }
        *parent_in_degree.entry(canon_to.clone()).or_insert(0) += 1;
        direct_parent_sets
            .entry(canon_from)
            .or_default()
            .insert(canon_to);
    }

    for (child, parents) in direct_parent_sets {
        resolved
            .parents_by_tag
            .insert(child, parents.into_iter().collect());
    }

    resolved
}

fn edge_priority_key(edge: &TagTaxonomyEdge) -> (bool, &str, &str, &str) {
    (
        !edge.confirmed,
        edge.edge_id.as_str(),
        edge.from_tag_id.as_str(),
        edge.to_tag_id.as_str(),
    )
}

fn alias_chain_reaches(direct: &BTreeMap<String, String>, start: &str, target: &str) -> bool {
    let mut cursor = start;
    let mut visited = HashSet::new();
    while visited.insert(cursor) {
        if cursor == target {
            return true;
        }
        let Some(next) = direct.get(cursor) else {
            return false;
        };
        cursor = next.as_str();
    }
    false
}

fn dag_reaches(adj: &BTreeMap<String, BTreeSet<String>>, start: &str, target: &str) -> bool {
    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    visited.insert(start);
    queue.push_back(start);
    while let Some(curr) = queue.pop_front() {
        if curr == target {
            return true;
        }
        if let Some(neighbors) = adj.get(curr) {
            for next in neighbors {
                if visited.insert(next.as_str()) {
                    queue.push_back(next.as_str());
                }
            }
        }
    }
    false
}

impl Catalog<'_> {
    /// Add or update a `trove:tag_alias` edge (`alias_tag_id -> canonical_tag_id`).
    ///
    /// Enforces write-time single-canonical-target and local DFS cycle rejection.
    /// NEVER mutates or deletes any `trove:tagged` work assertions.
    pub async fn set_tag_alias(
        &self,
        alias_tag_id: &str,
        canonical_tag_id: &str,
        assertion: TagRelationAssertion,
    ) -> Result<String, ConnectError> {
        assertion.validate()?;
        if alias_tag_id == canonical_tag_id {
            return Err(ConnectError::invalid_argument("tag cannot alias itself"));
        }
        let observed_version = self.library.state().await?.applied_version;
        let alias_tag = self.get(alias_tag_id.to_owned()).await?;
        validate_alive_tag(&alias_tag, "alias tag")?;
        let canonical_tag = self.get(canonical_tag_id.to_owned()).await?;
        validate_alive_tag(&canonical_tag, "canonical tag")?;

        // 1. Single-canonical-target check on `alias_tag_id`.
        let existing_outgoing = self.children_all(alias_tag_id, TAG_ALIAS_RELATION).await?;
        for entry in &existing_outgoing {
            if entry.item.id != canonical_tag_id {
                return Err(ConnectError::failed_precondition(
                    "tag already has a different canonical alias target; remove existing alias first",
                ));
            }
        }
        // Idempotent update if same target + same source already exists.
        for entry in existing_outgoing {
            let Some(edge) = entry.edge else {
                continue;
            };
            if edge.properties.get(SOURCE_PROPERTY).and_then(Value::as_str)
                == Some(assertion.source.as_str())
            {
                return self
                    .update_taxonomy_edge_if_needed(
                        &edge.id,
                        &edge.properties,
                        assertion.confirmed,
                        assertion.confidence,
                        observed_version,
                    )
                    .await;
            }
        }

        // 2. Write-time local DFS cycle check (`canonical_tag_id ->* alias_tag_id`).
        if self
            .live_relation_reaches(canonical_tag_id, alias_tag_id, TAG_ALIAS_RELATION)
            .await?
        {
            return Err(ConnectError::failed_precondition(
                "tag alias would create a cycle",
            ));
        }

        let mut properties = ItemProperties::new();
        if let Some(conf) = assertion.confidence {
            properties.insert(CONFIDENCE_PROPERTY.into(), serde_json::json!(conf));
        }
        let mutations = vec![assertion_mutation(
            "tag-alias".into(),
            TAG_ALIAS_RELATION.into(),
            ItemRef::Id(alias_tag_id.to_owned()),
            ItemRef::Id(canonical_tag_id.to_owned()),
            Assertion {
                source: assertion.source,
                confirmed: assertion.confirmed,
                role: None,
                properties,
            },
        )?];
        let payload = serde_json::to_vec(&(&observed_version, &mutations))
            .map_err(|_| ConnectError::internal("invalid tag alias command"))?;
        let cmd = format!("trove:catalog:tag-alias:{}", blake3::hash(&payload));
        let applied = self
            .library
            .apply(cmd, Some(observed_version), mutations)
            .await?;
        applied
            .created_edges
            .get("tag-alias")
            .cloned()
            .ok_or_else(|| ConnectError::internal("missing created tag alias edge"))
    }

    /// Remove outgoing `trove:tag_alias` edges from `alias_tag_id` (optionally
    /// filtered by `canonical_tag_id` and/or `source`). Never touches `trove:tagged`.
    pub async fn remove_tag_alias(
        &self,
        alias_tag_id: &str,
        canonical_tag_id: Option<&str>,
        source: Option<&str>,
    ) -> Result<Vec<String>, ConnectError> {
        if let Some(src) = source {
            nonempty(src, 1024, "tag alias source")?;
        }
        let observed_version = self.library.state().await?.applied_version;
        let alias_tag = self.get(alias_tag_id.to_owned()).await?;
        validate_alive_tag(&alias_tag, "alias tag")?;
        if let Some(canonical_id) = canonical_tag_id {
            let canonical_tag = self.get(canonical_id.to_owned()).await?;
            validate_alive_tag(&canonical_tag, "canonical tag")?;
        }

        let existing = self.children_all(alias_tag_id, TAG_ALIAS_RELATION).await?;
        let mut to_unlink = Vec::new();
        for entry in existing {
            if let Some(target_id) = canonical_tag_id
                && entry.item.id != target_id
            {
                continue;
            }
            let Some(edge) = entry.edge else {
                continue;
            };
            if let Some(src) = source
                && edge.properties.get(SOURCE_PROPERTY).and_then(Value::as_str) != Some(src)
            {
                continue;
            }
            to_unlink.push(edge.id);
        }
        to_unlink.sort();
        if to_unlink.is_empty() {
            return Ok(Vec::new());
        }
        let mutations: Vec<ItemMutation> = to_unlink
            .iter()
            .map(|edge_id| ItemMutation::Unlink {
                edge_id: edge_id.clone(),
            })
            .collect();
        let payload = serde_json::to_vec(&(&observed_version, &mutations))
            .map_err(|_| ConnectError::internal("invalid tag alias removal command"))?;
        let cmd = format!("trove:catalog:tag-alias-remove:{}", blake3::hash(&payload));
        self.library
            .apply(cmd, Some(observed_version), mutations)
            .await?;
        Ok(to_unlink)
    }

    /// Add or update a `trove:tag_parent` edge (`child_tag_id -> parent_tag_id`).
    ///
    /// Enforces write-time local DFS cycle rejection (`parent_tag_id ->* child_tag_id`).
    /// NEVER mutates or deletes any `trove:tagged` work assertions.
    pub async fn set_tag_parent(
        &self,
        child_tag_id: &str,
        parent_tag_id: &str,
        assertion: TagRelationAssertion,
    ) -> Result<String, ConnectError> {
        assertion.validate()?;
        if child_tag_id == parent_tag_id {
            return Err(ConnectError::invalid_argument(
                "tag cannot be its own parent",
            ));
        }
        let observed_version = self.library.state().await?.applied_version;
        let child_tag = self.get(child_tag_id.to_owned()).await?;
        validate_alive_tag(&child_tag, "child tag")?;
        let parent_tag = self.get(parent_tag_id.to_owned()).await?;
        validate_alive_tag(&parent_tag, "parent tag")?;

        // Check existing edge for idempotency.
        let existing_outgoing = self.children_all(child_tag_id, TAG_PARENT_RELATION).await?;
        for entry in existing_outgoing {
            if entry.item.id != parent_tag_id {
                continue;
            }
            let Some(edge) = entry.edge else {
                continue;
            };
            if edge.properties.get(SOURCE_PROPERTY).and_then(Value::as_str)
                == Some(assertion.source.as_str())
            {
                return self
                    .update_taxonomy_edge_if_needed(
                        &edge.id,
                        &edge.properties,
                        assertion.confirmed,
                        assertion.confidence,
                        observed_version,
                    )
                    .await;
            }
        }

        // Write-time local DFS cycle check (`parent_tag_id ->* child_tag_id`).
        if self
            .live_relation_reaches(parent_tag_id, child_tag_id, TAG_PARENT_RELATION)
            .await?
        {
            return Err(ConnectError::failed_precondition(
                "tag parent relation would create a cycle",
            ));
        }

        let mut properties = ItemProperties::new();
        if let Some(conf) = assertion.confidence {
            properties.insert(CONFIDENCE_PROPERTY.into(), serde_json::json!(conf));
        }
        let mutations = vec![assertion_mutation(
            "tag-parent".into(),
            TAG_PARENT_RELATION.into(),
            ItemRef::Id(child_tag_id.to_owned()),
            ItemRef::Id(parent_tag_id.to_owned()),
            Assertion {
                source: assertion.source,
                confirmed: assertion.confirmed,
                role: None,
                properties,
            },
        )?];
        let payload = serde_json::to_vec(&(&observed_version, &mutations))
            .map_err(|_| ConnectError::internal("invalid tag parent command"))?;
        let cmd = format!("trove:catalog:tag-parent:{}", blake3::hash(&payload));
        let applied = self
            .library
            .apply(cmd, Some(observed_version), mutations)
            .await?;
        applied
            .created_edges
            .get("tag-parent")
            .cloned()
            .ok_or_else(|| ConnectError::internal("missing created tag parent edge"))
    }

    /// Remove `trove:tag_parent` edges (`child_tag_id -> parent_tag_id`), optionally
    /// filtered by `source`. Never touches `trove:tagged`.
    pub async fn remove_tag_parent(
        &self,
        child_tag_id: &str,
        parent_tag_id: &str,
        source: Option<&str>,
    ) -> Result<Vec<String>, ConnectError> {
        if let Some(src) = source {
            nonempty(src, 1024, "tag parent source")?;
        }
        let observed_version = self.library.state().await?.applied_version;
        let child_tag = self.get(child_tag_id.to_owned()).await?;
        validate_alive_tag(&child_tag, "child tag")?;
        let parent_tag = self.get(parent_tag_id.to_owned()).await?;
        validate_alive_tag(&parent_tag, "parent tag")?;

        let existing = self.children_all(child_tag_id, TAG_PARENT_RELATION).await?;
        let mut to_unlink = Vec::new();
        for entry in existing {
            if entry.item.id != parent_tag_id {
                continue;
            }
            let Some(edge) = entry.edge else {
                continue;
            };
            if let Some(src) = source
                && edge.properties.get(SOURCE_PROPERTY).and_then(Value::as_str) != Some(src)
            {
                continue;
            }
            to_unlink.push(edge.id);
        }
        to_unlink.sort();
        if to_unlink.is_empty() {
            return Ok(Vec::new());
        }
        let mutations: Vec<ItemMutation> = to_unlink
            .iter()
            .map(|edge_id| ItemMutation::Unlink {
                edge_id: edge_id.clone(),
            })
            .collect();
        let payload = serde_json::to_vec(&(&observed_version, &mutations))
            .map_err(|_| ConnectError::internal("invalid tag parent removal command"))?;
        let cmd = format!("trove:catalog:tag-parent-remove:{}", blake3::hash(&payload));
        self.library
            .apply(cmd, Some(observed_version), mutations)
            .await?;
        Ok(to_unlink)
    }

    /// Load all live `trove:tag_alias` and `trove:tag_parent` edges from the
    /// Catalog and compute the deterministic post-merge taxonomy closure.
    pub async fn load_and_resolve_tag_taxonomy(&self) -> Result<ResolvedTagTaxonomy, ConnectError> {
        let mut tag_ids = Vec::new();
        let mut after = String::new();
        loop {
            let page = self
                .library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::All,
                        predicate: ItemFilter {
                            types: vec![TAG_TYPE.into()],
                            properties: Vec::new(),
                        }
                        .into(),
                        order: Vec::new(),
                    },
                    after,
                    128,
                )
                .await?;
            tag_ids.extend(page.entries.into_iter().map(|entry| entry.item.id));
            if !page.has_more || page.through.is_empty() {
                break;
            }
            after = page.through;
        }

        let mut alias_edges = Vec::new();
        let mut parent_edges = Vec::new();
        for tag_id in &tag_ids {
            for entry in self.children_all(tag_id, TAG_ALIAS_RELATION).await? {
                if let Some(edge) = entry.edge {
                    alias_edges.push(TagTaxonomyEdge {
                        edge_id: edge.id,
                        from_tag_id: tag_id.clone(),
                        to_tag_id: entry.item.id,
                        confirmed: edge
                            .properties
                            .get(CONFIRMED_PROPERTY)
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        source: edge
                            .properties
                            .get(SOURCE_PROPERTY)
                            .and_then(Value::as_str)
                            .map(str::to_owned),
                    });
                }
            }
            for entry in self.children_all(tag_id, TAG_PARENT_RELATION).await? {
                if let Some(edge) = entry.edge {
                    parent_edges.push(TagTaxonomyEdge {
                        edge_id: edge.id,
                        from_tag_id: tag_id.clone(),
                        to_tag_id: entry.item.id,
                        confirmed: edge
                            .properties
                            .get(CONFIRMED_PROPERTY)
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        source: edge
                            .properties
                            .get(SOURCE_PROPERTY)
                            .and_then(Value::as_str)
                            .map(str::to_owned),
                    });
                }
            }
        }
        Ok(resolve_tag_taxonomy(&alias_edges, &parent_edges))
    }

    async fn live_relation_reaches(
        &self,
        start_id: &str,
        target_id: &str,
        relation: &str,
    ) -> Result<bool, ConnectError> {
        let mut visited = BTreeSet::new();
        let mut stack = vec![start_id.to_owned()];
        while let Some(current) = stack.pop() {
            if !visited.insert(current.clone()) {
                continue;
            }
            if current == target_id {
                return Ok(true);
            }
            for entry in self.children_all(&current, relation).await? {
                if !visited.contains(&entry.item.id) {
                    stack.push(entry.item.id);
                }
            }
        }
        Ok(false)
    }

    async fn update_taxonomy_edge_if_needed(
        &self,
        edge_id: &str,
        existing_properties: &ItemProperties,
        confirmed: bool,
        confidence: Option<f64>,
        observed_version: weft_core::items::ItemVersion,
    ) -> Result<String, ConnectError> {
        let mut prop_muts = Vec::new();
        if existing_properties
            .get(CONFIRMED_PROPERTY)
            .and_then(Value::as_bool)
            != Some(confirmed)
        {
            prop_muts.push(ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: CONFIRMED_PROPERTY.into(),
                value: ItemPropertyValue::Atomic(confirmed.into()),
            });
        }
        if let Some(conf) = confidence
            && existing_properties
                .get(CONFIDENCE_PROPERTY)
                .and_then(Value::as_f64)
                != Some(conf)
        {
            prop_muts.push(ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: CONFIDENCE_PROPERTY.into(),
                value: ItemPropertyValue::Atomic(serde_json::json!(conf)),
            });
        }
        if !prop_muts.is_empty() {
            let mutations = vec![ItemMutation::EditEdgeProperties {
                edge_id: edge_id.to_owned(),
                mutations: prop_muts,
            }];
            let payload = serde_json::to_vec(&(&observed_version, &mutations))
                .map_err(|_| ConnectError::internal("invalid tag taxonomy update command"))?;
            let cmd = format!(
                "trove:catalog:tag-taxonomy-update:{}",
                blake3::hash(&payload)
            );
            self.library
                .apply(cmd, Some(observed_version), mutations)
                .await?;
        }
        Ok(edge_id.to_owned())
    }
}

fn validate_alive_tag(item: &Item, label: &str) -> Result<(), ConnectError> {
    if !item.summary.alive
        || item.summary.kind != ItemContentKind::Metadata
        || !item.summary.types.iter().any(|ty| ty == TAG_TYPE)
    {
        return Err(ConnectError::invalid_argument(format!(
            "{label} must be an alive {TAG_TYPE} metadata item"
        )));
    }
    Ok(())
}
