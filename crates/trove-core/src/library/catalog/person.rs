//! Cross-site Person identity linking, unlinking, and atomic Person merges.

use super::{
    AUTHORED_RELATION, Assertion, CONFIRMED_PROPERTY, Catalog, PERSON_IDENTITY_RELATION,
    PERSON_TYPE, PUBLIC_IDENTITY_TYPE, ROLE_PROPERTY, SOURCE_PROPERTY, WORK_TAG_RELATION,
    assertion_mutation, facts, nonempty,
};
use crate::library::{Item, ItemMutation, ItemProperties, ItemRef};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::{
    ConnectError,
    items::{ItemContentKind, ItemPropertyMutation, ItemPropertyValue},
};

/// Edge property key storing assertion confidence (`0.0..=1.0`).
pub const CONFIDENCE_PROPERTY: &str = "trove:confidence";

/// Assertion parameters for linking a `trove:person` to a `trove:public_identity`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PersonIdentityLink {
    pub source: String,
    pub confirmed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confidence: Option<f64>,
}

impl PersonIdentityLink {
    pub fn validate(&self) -> Result<(), ConnectError> {
        nonempty(&self.source, 1024, "person identity source")?;
        facts::validate_public_text(&self.source, "person identity source")?;
        if let Some(confidence) = self.confidence
            && (!confidence.is_finite() || !(0.0..=1.0).contains(&confidence))
        {
            return Err(ConnectError::invalid_argument(
                "person identity confidence must be finite and within 0.0..=1.0",
            ));
        }
        Ok(())
    }
}

/// Summary returned by `Catalog::merge_persons`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergePersonsResult {
    pub target_person_id: String,
    pub retired_person_id: String,
    pub migrated_identity_ids: Vec<String>,
    pub deduplicated_identity_ids: Vec<String>,
    pub migrated_authored_work_ids: Vec<String>,
    pub merged_aliases: Vec<String>,
}

impl Catalog<'_> {
    /// Link a `trove:person` to a `trove:public_identity` via `trove:identity`.
    ///
    /// Idempotently updates `trove:confirmed` / `trove:confidence` if an edge from
    /// the same `source` already connects `(person_id, identity_id)`.
    pub async fn link_person_identity(
        &self,
        person_id: &str,
        identity_id: &str,
        link: PersonIdentityLink,
    ) -> Result<String, ConnectError> {
        link.validate()?;
        if person_id == identity_id {
            return Err(ConnectError::invalid_argument(
                "person_id and identity_id must be distinct items",
            ));
        }
        let observed_version = self.library.state().await?.applied_version;
        let person = self.get(person_id.to_owned()).await?;
        validate_alive_catalog_type(&person, PERSON_TYPE, "person")?;
        let identity = self.get(identity_id.to_owned()).await?;
        validate_alive_catalog_type(&identity, PUBLIC_IDENTITY_TYPE, "public identity")?;

        let existing_edges = self
            .children_all(person_id, PERSON_IDENTITY_RELATION)
            .await?;
        for entry in existing_edges {
            if entry.item.id != identity_id {
                continue;
            }
            let Some(edge) = entry.edge else {
                continue;
            };
            if edge.properties.get(SOURCE_PROPERTY).and_then(Value::as_str)
                != Some(link.source.as_str())
            {
                continue;
            }
            let mut prop_muts = Vec::new();
            if edge
                .properties
                .get(CONFIRMED_PROPERTY)
                .and_then(Value::as_bool)
                != Some(link.confirmed)
            {
                prop_muts.push(ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: CONFIRMED_PROPERTY.into(),
                    value: ItemPropertyValue::Atomic(link.confirmed.into()),
                });
            }
            if let Some(conf) = link.confidence {
                let current_conf = edge
                    .properties
                    .get(CONFIDENCE_PROPERTY)
                    .and_then(Value::as_f64);
                if current_conf != Some(conf) {
                    prop_muts.push(ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: CONFIDENCE_PROPERTY.into(),
                        value: ItemPropertyValue::Atomic(serde_json::json!(conf)),
                    });
                }
            }
            if !prop_muts.is_empty() {
                let mutations = vec![ItemMutation::EditEdgeProperties {
                    edge_id: edge.id.clone(),
                    mutations: prop_muts,
                }];
                let payload = serde_json::to_vec(&(&observed_version, &mutations))
                    .map_err(|_| ConnectError::internal("invalid person link update command"))?;
                let cmd = format!(
                    "trove:catalog:person-link-update:{}",
                    blake3::hash(&payload)
                );
                self.library
                    .apply(cmd, Some(observed_version), mutations)
                    .await?;
            }
            return Ok(edge.id);
        }

        let mut properties = ItemProperties::new();
        if let Some(conf) = link.confidence {
            properties.insert(CONFIDENCE_PROPERTY.into(), serde_json::json!(conf));
        }
        let mutations = vec![assertion_mutation(
            "person-identity".into(),
            PERSON_IDENTITY_RELATION.into(),
            ItemRef::Id(person_id.to_owned()),
            ItemRef::Id(identity_id.to_owned()),
            Assertion {
                source: link.source,
                confirmed: link.confirmed,
                role: None,
                properties,
            },
        )?];
        let payload = serde_json::to_vec(&(&observed_version, &mutations))
            .map_err(|_| ConnectError::internal("invalid person link command"))?;
        let cmd = format!("trove:catalog:person-link:{}", blake3::hash(&payload));
        let applied = self
            .library
            .apply(cmd, Some(observed_version), mutations)
            .await?;
        applied
            .created_edges
            .get("person-identity")
            .cloned()
            .ok_or_else(|| ConnectError::internal("missing created person identity edge"))
    }

    /// Unlink `trove:identity` edges between `person_id` and `identity_id`.
    /// When `source` is `Some`, only edges matching that `trove:source` are removed.
    pub async fn unlink_person_identity(
        &self,
        person_id: &str,
        identity_id: &str,
        source: Option<&str>,
    ) -> Result<Vec<String>, ConnectError> {
        if let Some(src) = source {
            nonempty(src, 1024, "person identity source")?;
        }
        let observed_version = self.library.state().await?.applied_version;
        let person = self.get(person_id.to_owned()).await?;
        validate_alive_catalog_type(&person, PERSON_TYPE, "person")?;
        let identity = self.get(identity_id.to_owned()).await?;
        validate_alive_catalog_type(&identity, PUBLIC_IDENTITY_TYPE, "public identity")?;

        let existing = self
            .children_all(person_id, PERSON_IDENTITY_RELATION)
            .await?;
        let mut to_unlink = Vec::new();
        for entry in existing {
            if entry.item.id != identity_id {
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
            .map_err(|_| ConnectError::internal("invalid person unlink command"))?;
        let cmd = format!("trove:catalog:person-unlink:{}", blake3::hash(&payload));
        self.library
            .apply(cmd, Some(observed_version), mutations)
            .await?;
        Ok(to_unlink)
    }

    /// Atomically merge `source_person_id` into `target_person_id`:
    /// - Rejects self-merge.
    /// - Migrates all `trove:identity` edges (deduplicating by `(identity_id, source)` and
    ///   upgrading `confirmed`/max `confidence` on target duplicates).
    /// - Migrates direct `trove:authored` and `trove:tagged` assertions on the source person.
    /// - Merges `trove:aliases` (including source's title when distinct) and `trove:ext`.
    /// - Soft-deletes `source_person_id` in the same OCC transaction.
    pub async fn merge_persons(
        &self,
        source_person_id: &str,
        target_person_id: &str,
    ) -> Result<MergePersonsResult, ConnectError> {
        if source_person_id == target_person_id {
            return Err(ConnectError::invalid_argument(
                "cannot merge a person into itself",
            ));
        }
        let observed_version = self.library.state().await?.applied_version;
        let source_person = self.get(source_person_id.to_owned()).await?;
        validate_alive_catalog_type(&source_person, PERSON_TYPE, "source person")?;
        let target_person = self.get(target_person_id.to_owned()).await?;
        validate_alive_catalog_type(&target_person, PERSON_TYPE, "target person")?;

        let source_identities = self
            .children_all(source_person_id, PERSON_IDENTITY_RELATION)
            .await?;
        let target_identities = self
            .children_all(target_person_id, PERSON_IDENTITY_RELATION)
            .await?;

        let source_authored = self
            .children_all(source_person_id, AUTHORED_RELATION)
            .await?;
        let target_authored = self
            .children_all(target_person_id, AUTHORED_RELATION)
            .await?;

        let source_tags = self
            .children_all(source_person_id, WORK_TAG_RELATION)
            .await?;
        let target_tags = self
            .children_all(target_person_id, WORK_TAG_RELATION)
            .await?;

        let mut mutations = Vec::new();

        // 1. Pre-group and deterministically aggregate `trove:identity` edges by
        //    `(identity_id, source)` BEFORE planning mutations so multi-replica
        //    duplicate edges never discard `confirmed=true` or higher `confidence`
        //    evidence (Codex P1-13).
        #[derive(Clone, Debug)]
        struct IdentityEdgeInfo {
            edge_id: String,
            confirmed: bool,
            confidence: Option<f64>,
        }
        fn identity_edge_cmp(lhs: &IdentityEdgeInfo, rhs: &IdentityEdgeInfo) -> std::cmp::Ordering {
            rhs.confirmed
                .cmp(&lhs.confirmed)
                .then_with(|| match (lhs.confidence, rhs.confidence) {
                    (Some(a), Some(b)) => b.total_cmp(&a),
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (None, None) => std::cmp::Ordering::Equal,
                })
                .then_with(|| lhs.edge_id.cmp(&rhs.edge_id))
        }
        let mut target_groups: BTreeMap<(String, String), Vec<IdentityEdgeInfo>> = BTreeMap::new();
        for entry in &target_identities {
            let Some(edge) = &entry.edge else {
                continue;
            };
            let src = edge
                .properties
                .get(SOURCE_PROPERTY)
                .and_then(Value::as_str)
                .unwrap_or("merge")
                .to_owned();
            let confirmed = edge
                .properties
                .get(CONFIRMED_PROPERTY)
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let conf = edge
                .properties
                .get(CONFIDENCE_PROPERTY)
                .and_then(Value::as_f64);
            target_groups
                .entry((entry.item.id.clone(), src))
                .or_default()
                .push(IdentityEdgeInfo {
                    edge_id: edge.id.clone(),
                    confirmed,
                    confidence: conf,
                });
        }

        // Collapse any pre-existing multi-replica duplicate edges on target_person
        // deterministically: keep the highest-priority survivor `(confirmed DESC,
        // confidence DESC, edge_id ASC)` and aggregate OR(confirmed) / max(confidence).
        let mut target_identity_map: BTreeMap<(String, String), IdentityEdgeInfo> = BTreeMap::new();
        for (key, mut group) in target_groups {
            group.sort_by(identity_edge_cmp);
            let agg_confirmed = group.iter().any(|e| e.confirmed);
            let agg_conf = group
                .iter()
                .filter_map(|e| e.confidence)
                .max_by(f64::total_cmp);
            let mut winner = group[0].clone();
            let mut prop_muts = Vec::new();
            if agg_confirmed && !winner.confirmed {
                winner.confirmed = true;
                prop_muts.push(ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: CONFIRMED_PROPERTY.into(),
                    value: ItemPropertyValue::Atomic(true.into()),
                });
            }
            if let Some(best_conf) = agg_conf
                && winner.confidence.is_none_or(|c| best_conf > c)
            {
                winner.confidence = Some(best_conf);
                prop_muts.push(ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: CONFIDENCE_PROPERTY.into(),
                    value: ItemPropertyValue::Atomic(serde_json::json!(best_conf)),
                });
            }
            if !prop_muts.is_empty() {
                mutations.push(ItemMutation::EditEdgeProperties {
                    edge_id: winner.edge_id.clone(),
                    mutations: prop_muts,
                });
            }
            for dup in group.into_iter().skip(1) {
                mutations.push(ItemMutation::Unlink {
                    edge_id: dup.edge_id,
                });
            }
            target_identity_map.insert(key, winner);
        }

        let mut source_groups: BTreeMap<(String, String), Vec<IdentityEdgeInfo>> = BTreeMap::new();
        for entry in &source_identities {
            let Some(edge) = &entry.edge else {
                continue;
            };
            let src = edge
                .properties
                .get(SOURCE_PROPERTY)
                .and_then(Value::as_str)
                .unwrap_or("merge")
                .to_owned();
            let confirmed = edge
                .properties
                .get(CONFIRMED_PROPERTY)
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let conf = edge
                .properties
                .get(CONFIDENCE_PROPERTY)
                .and_then(Value::as_f64);
            source_groups
                .entry((entry.item.id.clone(), src))
                .or_default()
                .push(IdentityEdgeInfo {
                    edge_id: edge.id.clone(),
                    confirmed,
                    confidence: conf,
                });
        }

        let mut migrated_identity_ids = BTreeSet::new();
        let mut deduplicated_identity_ids = BTreeSet::new();

        for ((identity_id, src), mut group) in source_groups {
            group.sort_by(identity_edge_cmp);
            let agg_confirmed = group.iter().any(|e| e.confirmed);
            let agg_conf = group
                .iter()
                .filter_map(|e| e.confidence)
                .max_by(f64::total_cmp);
            let key = (identity_id.clone(), src.clone());

            if let Some(target_edge) = target_identity_map.get_mut(&key) {
                let mut prop_muts = Vec::new();
                if agg_confirmed && !target_edge.confirmed {
                    target_edge.confirmed = true;
                    prop_muts.push(ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: CONFIRMED_PROPERTY.into(),
                        value: ItemPropertyValue::Atomic(true.into()),
                    });
                }
                if let Some(sc) = agg_conf
                    && target_edge.confidence.is_none_or(|tc| sc > tc)
                {
                    target_edge.confidence = Some(sc);
                    prop_muts.push(ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: CONFIDENCE_PROPERTY.into(),
                        value: ItemPropertyValue::Atomic(serde_json::json!(sc)),
                    });
                }
                if !prop_muts.is_empty() {
                    mutations.push(ItemMutation::EditEdgeProperties {
                        edge_id: target_edge.edge_id.clone(),
                        mutations: prop_muts,
                    });
                }
                deduplicated_identity_ids.insert(identity_id.clone());
            } else {
                let mut props = ItemProperties::new();
                if let Some(sc) = agg_conf {
                    props.insert(CONFIDENCE_PROPERTY.into(), serde_json::json!(sc));
                }
                mutations.push(assertion_mutation(
                    format!("merge-id-{}", mutations.len()),
                    PERSON_IDENTITY_RELATION.into(),
                    ItemRef::Id(target_person_id.to_owned()),
                    ItemRef::Id(identity_id.clone()),
                    Assertion {
                        source: src,
                        confirmed: agg_confirmed,
                        role: None,
                        properties: props,
                    },
                )?);
                migrated_identity_ids.insert(identity_id.clone());
                if group.len() > 1 {
                    deduplicated_identity_ids.insert(identity_id);
                }
            }

            let mut unlink_ids: Vec<String> = group.into_iter().map(|e| e.edge_id).collect();
            unlink_ids.sort();
            for edge_id in unlink_ids {
                mutations.push(ItemMutation::Unlink { edge_id });
            }
        }

        // 2. Pre-group and migrate `trove:authored` edges by `(work_id, source, role)`,
        //    aggregating `confirmed` with logical OR so confirmed authorship survives duplicates.
        let mut target_authored_map: BTreeMap<(String, String, String), (String, bool)> =
            BTreeMap::new();
        for entry in &target_authored {
            let Some(edge) = &entry.edge else {
                continue;
            };
            let src = edge
                .properties
                .get(SOURCE_PROPERTY)
                .and_then(Value::as_str)
                .unwrap_or("merge")
                .to_owned();
            let role = edge
                .properties
                .get(ROLE_PROPERTY)
                .and_then(Value::as_str)
                .unwrap_or("author")
                .to_owned();
            let confirmed = edge
                .properties
                .get(CONFIRMED_PROPERTY)
                .and_then(Value::as_bool)
                .unwrap_or(false);
            target_authored_map
                .entry((entry.item.id.clone(), src, role))
                .and_modify(|(_, existing_confirmed)| *existing_confirmed |= confirmed)
                .or_insert_with(|| (edge.id.clone(), confirmed));
        }

        struct AuthoredEdgeInfo {
            edge_id: String,
            confirmed: bool,
            properties: ItemProperties,
        }
        let mut source_authored_groups: BTreeMap<(String, String, String), Vec<AuthoredEdgeInfo>> =
            BTreeMap::new();
        for entry in &source_authored {
            let Some(edge) = &entry.edge else {
                continue;
            };
            let src = edge
                .properties
                .get(SOURCE_PROPERTY)
                .and_then(Value::as_str)
                .unwrap_or("merge")
                .to_owned();
            let role = edge
                .properties
                .get(ROLE_PROPERTY)
                .and_then(Value::as_str)
                .unwrap_or("author")
                .to_owned();
            let confirmed = edge
                .properties
                .get(CONFIRMED_PROPERTY)
                .and_then(Value::as_bool)
                .unwrap_or(false);
            source_authored_groups
                .entry((entry.item.id.clone(), src, role))
                .or_default()
                .push(AuthoredEdgeInfo {
                    edge_id: edge.id.clone(),
                    confirmed,
                    properties: edge.properties.clone(),
                });
        }
        let mut migrated_authored_work_ids = BTreeSet::new();
        for ((work_id, src, role), mut group) in source_authored_groups {
            group.sort_by(|lhs, rhs| {
                rhs.confirmed
                    .cmp(&lhs.confirmed)
                    .then_with(|| lhs.edge_id.cmp(&rhs.edge_id))
            });
            let agg_confirmed = group.iter().any(|info| info.confirmed);
            let key = (work_id.clone(), src.clone(), role.clone());
            if let Some((target_edge_id, target_confirmed)) = target_authored_map.get_mut(&key) {
                if agg_confirmed && !*target_confirmed {
                    *target_confirmed = true;
                    mutations.push(ItemMutation::EditEdgeProperties {
                        edge_id: target_edge_id.clone(),
                        mutations: vec![ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key: CONFIRMED_PROPERTY.into(),
                            value: ItemPropertyValue::Atomic(true.into()),
                        }],
                    });
                }
            } else {
                let mut extra_props = group[0].properties.clone();
                extra_props.remove(SOURCE_PROPERTY);
                extra_props.remove(CONFIRMED_PROPERTY);
                extra_props.remove(ROLE_PROPERTY);
                mutations.push(assertion_mutation(
                    format!("merge-authored-{}", mutations.len()),
                    AUTHORED_RELATION.into(),
                    ItemRef::Id(target_person_id.to_owned()),
                    ItemRef::Id(work_id.clone()),
                    Assertion {
                        source: src,
                        confirmed: agg_confirmed,
                        role: Some(role),
                        properties: extra_props,
                    },
                )?);
                migrated_authored_work_ids.insert(work_id);
            }
            let mut unlink_ids: Vec<String> = group.into_iter().map(|info| info.edge_id).collect();
            unlink_ids.sort();
            for edge_id in unlink_ids {
                mutations.push(ItemMutation::Unlink { edge_id });
            }
        }

        // 3. Carry non-duplicate `trove:tagged` assertions and unlink from source.
        let mut target_tag_ids: BTreeSet<String> = target_tags
            .iter()
            .map(|entry| entry.item.id.clone())
            .collect();
        for entry in &source_tags {
            let Some(edge) = &entry.edge else {
                continue;
            };
            if target_tag_ids.insert(entry.item.id.clone()) {
                let src = edge
                    .properties
                    .get(SOURCE_PROPERTY)
                    .and_then(Value::as_str)
                    .unwrap_or("merge")
                    .to_owned();
                let confirmed = edge
                    .properties
                    .get(CONFIRMED_PROPERTY)
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let mut extra_props = edge.properties.clone();
                extra_props.remove(SOURCE_PROPERTY);
                extra_props.remove(CONFIRMED_PROPERTY);
                let role = extra_props
                    .remove(ROLE_PROPERTY)
                    .and_then(|v| v.as_str().map(str::to_owned));
                mutations.push(assertion_mutation(
                    format!("merge-tag-{}", mutations.len()),
                    WORK_TAG_RELATION.into(),
                    ItemRef::Id(target_person_id.to_owned()),
                    ItemRef::Id(entry.item.id.clone()),
                    Assertion {
                        source: src,
                        confirmed,
                        role,
                        properties: extra_props,
                    },
                )?);
            }
            mutations.push(ItemMutation::Unlink {
                edge_id: edge.id.clone(),
            });
        }

        // 4. Merge `trove:aliases` (target aliases + source aliases + distinct source title).
        let target_aliases = read_string_array(&target_person, facts::ALIASES_PROPERTY);
        let mut merged_aliases_set = target_aliases.clone();
        for alias in read_string_array(&source_person, facts::ALIASES_PROPERTY) {
            if alias != target_person.summary.title {
                merged_aliases_set.insert(alias);
            }
        }
        let src_title = source_person.summary.title.trim();
        if !src_title.is_empty() && src_title != target_person.summary.title {
            facts::validate_public_text(src_title, "merged person alias")?;
            merged_aliases_set.insert(src_title.to_owned());
        }
        let merged_aliases: Vec<String> = merged_aliases_set.iter().cloned().collect();
        if merged_aliases_set != target_aliases {
            mutations.push(ItemMutation::SetProperty {
                item: ItemRef::Id(target_person_id.to_owned()),
                key: facts::ALIASES_PROPERTY.into(),
                value: Some(serde_json::json!(merged_aliases)),
            });
        }

        // 5. Merge `trove:ext` (target keys win; source-only keys are patched via `ext_patch_mutations`).
        let target_ext = target_person
            .properties
            .get(facts::EXT_PROPERTY)
            .and_then(Value::as_object);
        if let Some(source_ext) = source_person
            .properties
            .get(facts::EXT_PROPERTY)
            .and_then(Value::as_object)
        {
            let mut patch = Map::new();
            for (k, v) in source_ext {
                if target_ext.is_none_or(|t| !t.contains_key(k)) {
                    patch.insert(k.clone(), v.clone());
                }
            }
            if !patch.is_empty() {
                mutations.extend(facts::ext_patch_mutations(
                    ItemRef::Id(target_person_id.to_owned()),
                    target_ext,
                    &patch,
                )?);
            }
        }

        // 6. Soft-delete retired source Person atomically in the same command.
        mutations.push(ItemMutation::Delete {
            item: ItemRef::Id(source_person_id.to_owned()),
        });

        let payload = serde_json::to_vec(&(&observed_version, &mutations))
            .map_err(|_| ConnectError::internal("invalid person merge command"))?;
        let cmd = format!("trove:catalog:person-merge:{}", blake3::hash(&payload));
        let applied = self
            .library
            .apply(cmd, Some(observed_version), mutations)
            .await?;
        if !applied.receipt.applied || !applied.receipt.durable {
            return Err(ConnectError::failed_precondition(
                "person merge was not applied",
            ));
        }

        Ok(MergePersonsResult {
            target_person_id: target_person_id.to_owned(),
            retired_person_id: source_person_id.to_owned(),
            migrated_identity_ids: migrated_identity_ids.into_iter().collect(),
            deduplicated_identity_ids: deduplicated_identity_ids.into_iter().collect(),
            migrated_authored_work_ids: migrated_authored_work_ids.into_iter().collect(),
            merged_aliases,
        })
    }
}

fn validate_alive_catalog_type(
    item: &Item,
    expected_type: &str,
    label: &str,
) -> Result<(), ConnectError> {
    if !item.summary.alive
        || item.summary.kind != ItemContentKind::Metadata
        || !item.summary.types.iter().any(|ty| ty == expected_type)
    {
        return Err(ConnectError::invalid_argument(format!(
            "{label} must be an alive {expected_type} metadata item"
        )));
    }
    Ok(())
}

fn read_string_array(item: &Item, property: &str) -> BTreeSet<String> {
    item.properties
        .get(property)
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}
