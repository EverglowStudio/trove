//! Byte-aware `ItemChangeSummary` batch packer (Codex P1-5).
//!
//! Weft persists a JSON-encoded `ItemChangeSummary` alongside each committed
//! `Library::apply` batch, discarding it as `None` (overflow) whenever any set
//! exceeds `MAX_CHANGE_SUMMARY_IDS` (256), `MAX_CHANGE_SUMMARY_NAMES` (256), or
//! the serialized JSON exceeds `MAX_CHANGE_SUMMARY_BYTES` (16 KiB).
//!
//! Fixed work-count chunking cannot safely bound both pure-property updates and
//! `trove:work_body` creations (each body creation adds touched/created/membership/
//! title IDs, two edge endpoints, and an `added_edges` record totaling ~400 bytes).
//! `ChangeSummaryBudget` mirrors `weft-storage`'s exact accounting with conservative
//! headroom (`<= 180` distinct IDs, `<= 180` property paths, `<= 10 KiB` estimated
//! serialized bytes) so every committed batch reliably emits `Some(ItemChangeSummary)`.

use super::{ItemMutationResult, Library};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use weft_core::{
    ConnectError,
    items::{
        AddedItemRelation, Item, ItemChangeSummary, ItemMutation, ItemProperties,
        ItemPropertyMutation, ItemPropertyPathSegment, ItemPropertyValue, ItemRef, ItemVersion,
        MAX_CHANGE_SUMMARY_BYTES, MAX_CHANGE_SUMMARY_IDS, MAX_CHANGE_SUMMARY_NAMES,
        MAX_ITEM_MUTATIONS,
    },
};

/// Default hard cap on distinct item/endpoint IDs per packed batch (76 below 256).
pub const DEFAULT_MAX_DISTINCT_IDS: usize = 180;
/// Default hard cap on distinct property names/paths per packed batch (76 below 256).
pub const DEFAULT_MAX_PROPERTY_PATHS: usize = 180;
/// Default hard cap on estimated serialized summary JSON bytes (10 KiB; 6 KiB below 16 KiB).
pub const DEFAULT_MAX_ESTIMATED_BYTES: usize = 10_240;

/// Conservative byte cushion for pre-existing item types or deleted property keys
/// not explicitly visible in a delta `ItemMutation`.
const CONSERVATIVE_ENVELOPE_PADDING_BYTES: usize = 256;

/// Configurable hard caps for `ChangeSummaryBudget` batch packing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChangeSummaryBudgetLimits {
    pub max_distinct_ids: usize,
    pub max_property_paths: usize,
    pub max_estimated_bytes: usize,
}

impl Default for ChangeSummaryBudgetLimits {
    fn default() -> Self {
        Self {
            max_distinct_ids: DEFAULT_MAX_DISTINCT_IDS,
            max_property_paths: DEFAULT_MAX_PROPERTY_PATHS,
            max_estimated_bytes: DEFAULT_MAX_ESTIMATED_BYTES,
        }
    }
}

impl ChangeSummaryBudgetLimits {
    /// Validate that all configured limits are positive and stay strictly within
    /// Weft storage's hard summary limits.
    pub fn validate(&self) -> Result<(), ConnectError> {
        if self.max_distinct_ids == 0 || self.max_distinct_ids > MAX_CHANGE_SUMMARY_IDS {
            return Err(ConnectError::invalid_argument(format!(
                "max_distinct_ids must be in 1..={MAX_CHANGE_SUMMARY_IDS}"
            )));
        }
        if self.max_property_paths == 0 || self.max_property_paths > MAX_CHANGE_SUMMARY_NAMES {
            return Err(ConnectError::invalid_argument(format!(
                "max_property_paths must be in 1..={MAX_CHANGE_SUMMARY_NAMES}"
            )));
        }
        if self.max_estimated_bytes < 512 || self.max_estimated_bytes > MAX_CHANGE_SUMMARY_BYTES {
            return Err(ConnectError::invalid_argument(format!(
                "max_estimated_bytes must be in 512..={MAX_CHANGE_SUMMARY_BYTES}"
            )));
        }
        Ok(())
    }
}

/// Conservative accounting projection of the `ItemChangeSummary` that a batch of
/// `ItemMutation`s will emit when committed through `Library::apply`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChangeSummaryBudget {
    summary: ItemChangeSummary,
    distinct_ids: BTreeSet<String>,
    temp_slots: BTreeMap<(usize, String), String>,
    next_temp_seq: u64,
    next_edge_seq: u64,
}

impl ChangeSummaryBudget {
    pub fn new() -> Self {
        Self::default()
    }

    /// Build a budget estimate for one atomic slice of mutations without
    /// pre-mutation item snapshots.
    pub fn from_mutations(mutations: &[ItemMutation]) -> Self {
        let mut budget = Self::new();
        budget.record_mutations(mutations);
        budget
    }

    /// Build a budget estimate for one atomic slice of mutations using pinned
    /// pre-mutation item property snapshots so `MapDelete` and property
    /// removals/overwrites accurately budget every removed descendant path.
    pub fn from_mutations_with_snapshots(
        mutations: &[ItemMutation],
        snapshots: &BTreeMap<String, ItemProperties>,
    ) -> Self {
        let mut budget = Self::new();
        budget.record_mutations_with_snapshots(mutations, snapshots);
        budget
    }

    /// Build a snapshot map from pinned catalog `Item` reads for accurate
    /// before/after `ChangeSummaryBudget` accounting.
    pub fn snapshots_from_items<'a>(
        items: impl IntoIterator<Item = &'a Item>,
    ) -> BTreeMap<String, ItemProperties> {
        items
            .into_iter()
            .map(|item| (item.summary.id.clone(), item.properties.clone()))
            .collect()
    }

    /// Record a slice of mutations belonging to the same `Library::apply` command.
    pub fn record_mutations(&mut self, mutations: &[ItemMutation]) {
        self.record_mutations_scoped(0, mutations, None);
    }

    /// Record a slice of mutations with pinned pre-mutation item snapshots so
    /// `MapDelete` and `SetProperty(..., None)` budget every removed descendant
    /// property path that Weft's `ItemChangeSummary::property_diff` will emit.
    pub fn record_mutations_with_snapshots(
        &mut self,
        mutations: &[ItemMutation],
        snapshots: &BTreeMap<String, ItemProperties>,
    ) {
        self.record_mutations_scoped(0, mutations, Some(snapshots));
    }

    /// Record a slice of mutations under a unit scope so identically named
    /// temporary IDs from distinct units are still budgeted as distinct UUIDs.
    pub(crate) fn record_mutations_scoped(
        &mut self,
        unit_scope: usize,
        mutations: &[ItemMutation],
        snapshots: Option<&BTreeMap<String, ItemProperties>>,
    ) {
        for mutation in mutations {
            self.record_mutation(unit_scope, mutation, snapshots);
        }
    }

    /// Inspect the projected `ItemChangeSummary`.
    pub fn projected_summary(&self) -> &ItemChangeSummary {
        &self.summary
    }

    /// Total distinct item and edge-endpoint IDs referenced by this batch.
    pub fn distinct_id_count(&self) -> usize {
        self.distinct_ids.len()
    }

    /// Distinct property paths (`ItemChangeSummary.property_paths.len()`).
    pub fn property_path_count(&self) -> usize {
        self.summary.property_paths.len()
    }

    /// Distinct top-level property keys (`ItemChangeSummary.properties.len()`).
    pub fn property_key_count(&self) -> usize {
        self.summary.properties.len()
    }

    /// Number of added edges recorded in `ItemChangeSummary.added_edges`.
    pub fn added_edge_count(&self) -> usize {
        self.summary.added_edges.len()
    }

    /// Conservative serialized JSON byte size of the projected `ItemChangeSummary`.
    pub fn estimated_bytes(&self) -> usize {
        let serialized = serde_json::to_vec(&self.summary)
            .map(|v| v.len())
            .unwrap_or(usize::MAX);
        serialized.saturating_add(CONSERVATIVE_ENVELOPE_PADDING_BYTES)
    }

    /// Returns `true` when all ID, edge, property-path, name-set, and encoded-byte
    /// bounds fit within `limits`.
    pub fn fits_limits(&self, limits: &ChangeSummaryBudgetLimits) -> bool {
        let max_ids = limits.max_distinct_ids;
        let max_names = limits.max_property_paths;

        self.distinct_ids.len() <= max_ids
            && self.summary.touched_item_ids.len() <= max_ids
            && self.summary.created_item_ids.len() <= max_ids
            && self.summary.membership_item_ids.len() <= max_ids
            && self.summary.title_item_ids.len() <= max_ids
            && self.summary.untyped_item_ids.len() <= max_ids
            && self.summary.file_item_ids.len() <= max_ids
            && self.summary.edge_endpoint_ids.len() <= max_ids
            && self.summary.added_edges.len() <= max_ids
            && self.summary.property_paths.len() <= max_names
            && self.summary.properties.len() <= max_names
            && self.summary.touched_types.len() <= max_names
            && self.summary.membership_types.len() <= max_names
            && self.summary.removed_membership_types.len() <= max_names
            && self.summary.title_types.len() <= max_names
            && self.summary.relations.len() <= max_names
            && self.estimated_bytes() <= limits.max_estimated_bytes
    }

    /// Reject an indivisible OCC command before it can drop its change summary.
    pub(super) fn require_atomic(
        mutations: &[ItemMutation],
        snapshots: &BTreeMap<String, ItemProperties>,
    ) -> Result<(), ConnectError> {
        Self::from_mutations_with_snapshots(mutations, snapshots)
            .validate_unit(mutations.len(), &ChangeSummaryBudgetLimits::default())
    }

    fn validate_unit(
        &self,
        mutation_count: usize,
        limits: &ChangeSummaryBudgetLimits,
    ) -> Result<(), ConnectError> {
        if mutation_count > MAX_ITEM_MUTATIONS || !self.fits_limits(limits) {
            return Err(ConnectError::invalid_argument(format!(
                "single atomic mutation unit exceeds ChangeSummaryBudget limits (mutations={}, ids={}, paths={}, est_bytes={})",
                mutation_count,
                self.distinct_id_count(),
                self.property_path_count(),
                self.estimated_bytes(),
            )));
        }

        Ok(())
    }

    /// Returns `true` when merging `other` into `self` would stay within `limits`.
    pub fn can_fit(&self, other: &Self, limits: &ChangeSummaryBudgetLimits) -> bool {
        let mut combined = self.clone();
        combined.merge(other);
        combined.fits_limits(limits)
    }

    /// Merge another unit's projected summary budget into `self`.
    pub fn merge(&mut self, other: &Self) {
        self.summary.definitions_changed |= other.summary.definitions_changed;
        self.summary.untyped_membership |= other.summary.untyped_membership;
        self.summary.lifecycle_membership |= other.summary.lifecycle_membership;
        self.summary.untyped_titles |= other.summary.untyped_titles;
        self.summary.files_changed |= other.summary.files_changed;
        self.summary.existing_edges_changed |= other.summary.existing_edges_changed;
        self.summary.edge_reparented |= other.summary.edge_reparented;

        self.distinct_ids.extend(other.distinct_ids.iter().cloned());
        self.summary
            .touched_item_ids
            .extend(other.summary.touched_item_ids.iter().cloned());
        self.summary
            .created_item_ids
            .extend(other.summary.created_item_ids.iter().cloned());
        self.summary
            .membership_item_ids
            .extend(other.summary.membership_item_ids.iter().cloned());
        self.summary
            .title_item_ids
            .extend(other.summary.title_item_ids.iter().cloned());
        self.summary
            .untyped_item_ids
            .extend(other.summary.untyped_item_ids.iter().cloned());
        self.summary
            .file_item_ids
            .extend(other.summary.file_item_ids.iter().cloned());
        self.summary
            .edge_endpoint_ids
            .extend(other.summary.edge_endpoint_ids.iter().cloned());
        self.summary
            .added_edges
            .extend(other.summary.added_edges.iter().cloned());
        self.summary
            .touched_types
            .extend(other.summary.touched_types.iter().cloned());
        self.summary
            .membership_types
            .extend(other.summary.membership_types.iter().cloned());
        self.summary
            .removed_membership_types
            .extend(other.summary.removed_membership_types.iter().cloned());
        self.summary
            .title_types
            .extend(other.summary.title_types.iter().cloned());
        self.summary
            .properties
            .extend(other.summary.properties.iter().cloned());
        self.summary
            .property_paths
            .extend(other.summary.property_paths.iter().cloned());
        self.summary
            .relations
            .extend(other.summary.relations.iter().cloned());
    }

    fn resolve_ref(&mut self, unit_scope: usize, item: &ItemRef) -> String {
        match item {
            ItemRef::Id(id) => id.clone(),
            ItemRef::Temp(temp) => self.alloc_temp_uuid(unit_scope, temp),
        }
    }

    fn alloc_temp_uuid(&mut self, unit_scope: usize, temp: &str) -> String {
        let key = (unit_scope, temp.to_owned());
        if let Some(existing) = self.temp_slots.get(&key) {
            return existing.clone();
        }
        self.next_temp_seq += 1;
        // Exact 36-char canonical UUID placeholder matching UUIDv7 JSON byte width.
        let placeholder = format!(
            "{:08x}-0000-7000-8000-{:012x}",
            unit_scope as u32, self.next_temp_seq
        );
        self.temp_slots.insert(key, placeholder.clone());
        placeholder
    }

    fn alloc_edge_endpoint_placeholder(&mut self, unit_scope: usize) -> String {
        self.next_edge_seq += 1;
        format!(
            "{:08x}-edge-7000-8000-{:012x}",
            unit_scope as u32, self.next_edge_seq
        )
    }

    fn touch_item(&mut self, id: &str) {
        self.distinct_ids.insert(id.to_owned());
        self.summary.touched_item_ids.insert(id.to_owned());
    }

    fn touch_existing_catalog_types(&mut self) {
        // Existing items carry at least `trove:catalog` and a semantic type in storage.
        self.summary
            .touched_types
            .insert(super::CATALOG_TYPE.to_owned());
        self.summary
            .touched_types
            .insert(super::WORK_TYPE.to_owned());
    }

    fn record_mutation(
        &mut self,
        unit_scope: usize,
        mutation: &ItemMutation,
        snapshots: Option<&BTreeMap<String, ItemProperties>>,
    ) {
        match mutation {
            ItemMutation::InitialAtomicProperties { .. } => {}
            ItemMutation::Create {
                temp_id,
                types,
                properties,
                file,
                ..
            } => {
                let id = self.alloc_temp_uuid(unit_scope, temp_id);
                self.touch_item(&id);
                self.summary.created_item_ids.insert(id.clone());
                self.summary.membership_item_ids.insert(id.clone());
                self.summary.title_item_ids.insert(id.clone());
                self.summary.lifecycle_membership = true;
                if types.is_empty() {
                    self.summary.untyped_item_ids.insert(id.clone());
                    self.summary.untyped_membership = true;
                    self.summary.untyped_titles = true;
                } else {
                    for ty in types {
                        self.summary.touched_types.insert(ty.clone());
                        self.summary.membership_types.insert(ty.clone());
                        self.summary.title_types.insert(ty.clone());
                    }
                }
                if file.is_some() {
                    self.summary.files_changed = true;
                    self.summary.file_item_ids.insert(id);
                }
                self.record_item_properties(properties);
            }
            ItemMutation::AddType { item, type_id } => {
                let id = self.resolve_ref(unit_scope, item);
                self.touch_item(&id);
                self.touch_existing_catalog_types();
                self.summary.membership_item_ids.insert(id);
                self.summary.touched_types.insert(type_id.clone());
                self.summary.membership_types.insert(type_id.clone());
            }
            ItemMutation::RemoveType { item, type_id } => {
                let id = self.resolve_ref(unit_scope, item);
                self.touch_item(&id);
                self.touch_existing_catalog_types();
                self.summary.membership_item_ids.insert(id);
                self.summary.touched_types.insert(type_id.clone());
                self.summary.membership_types.insert(type_id.clone());
                self.summary
                    .removed_membership_types
                    .insert(type_id.clone());
            }
            ItemMutation::SetTitle { item, .. } => {
                let id = self.resolve_ref(unit_scope, item);
                self.touch_item(&id);
                self.touch_existing_catalog_types();
                self.summary.title_item_ids.insert(id);
                self.summary
                    .title_types
                    .insert(super::CATALOG_TYPE.to_owned());
                self.summary.title_types.insert(super::WORK_TYPE.to_owned());
            }
            ItemMutation::SetFile { item, .. } => {
                let id = self.resolve_ref(unit_scope, item);
                self.touch_item(&id);
                self.touch_existing_catalog_types();
                self.summary.files_changed = true;
                self.summary.file_item_ids.insert(id);
            }
            ItemMutation::Delete { item }
            | ItemMutation::Restore { item }
            | ItemMutation::SetManagedItemHidden { item, .. } => {
                let id = self.resolve_ref(unit_scope, item);
                self.touch_item(&id);
                self.touch_existing_catalog_types();
                self.summary.membership_item_ids.insert(id);
                self.summary.lifecycle_membership = true;
                self.summary
                    .membership_types
                    .insert(super::CATALOG_TYPE.to_owned());
                self.summary
                    .membership_types
                    .insert(super::WORK_TYPE.to_owned());
            }
            ItemMutation::SetProperty { item, key, value } => {
                let id = self.resolve_ref(unit_scope, item);
                self.touch_item(&id);
                self.touch_existing_catalog_types();
                self.summary.properties.insert(key.clone());
                let old_val = snapshots
                    .and_then(|map| map.get(&id))
                    .and_then(|props| props.get(key));
                let mut path = vec![key.clone()];
                if old_val.is_some() {
                    self.record_value_diff(&mut path, old_val, value.as_ref());
                } else {
                    self.record_value_paths(&mut path, value.as_ref());
                }
            }
            ItemMutation::EditProperties { item, mutations } => {
                let id = self.resolve_ref(unit_scope, item);
                self.touch_item(&id);
                self.touch_existing_catalog_types();
                let item_props = snapshots.and_then(|map| map.get(&id));
                for prop_mut in mutations {
                    self.record_property_mutation(prop_mut, item_props);
                }
            }
            ItemMutation::Link {
                parent,
                child,
                relation,
                properties,
                ..
            } => {
                let parent_id = self.resolve_ref(unit_scope, parent);
                let child_id = self.resolve_ref(unit_scope, child);
                self.distinct_ids.insert(parent_id.clone());
                self.distinct_ids.insert(child_id.clone());
                self.summary.relations.insert(relation.clone());
                self.summary.edge_endpoint_ids.insert(parent_id.clone());
                self.summary.edge_endpoint_ids.insert(child_id.clone());
                self.summary.added_edges.insert(AddedItemRelation {
                    relation: relation.clone(),
                    parent: parent_id,
                    child: child_id,
                });
                self.record_item_properties(properties);
            }
            ItemMutation::EditEdgeProperties { edge_id, mutations } => {
                self.record_existing_edge_endpoints(unit_scope, 2);
                for prop_mut in mutations {
                    self.record_property_mutation(
                        prop_mut,
                        snapshots.and_then(|map| map.get(edge_id)),
                    );
                }
            }
            ItemMutation::MoveEdge { parent, .. } => {
                let new_parent = self.resolve_ref(unit_scope, parent);
                self.distinct_ids.insert(new_parent.clone());
                self.summary.edge_endpoint_ids.insert(new_parent);
                self.record_existing_edge_endpoints(unit_scope, 2);
                self.summary.edge_reparented = true;
            }
            ItemMutation::Unlink { .. }
            | ItemMutation::RestoreEdge { .. }
            | ItemMutation::SetEdgeName { .. }
            | ItemMutation::ReorderEdge { .. }
            | ItemMutation::AddEdgeType { .. }
            | ItemMutation::RemoveEdgeType { .. }
            | ItemMutation::SetManagedEdgeHidden { .. } => {
                self.record_existing_edge_endpoints(unit_scope, 2);
            }
        }
    }

    fn record_existing_edge_endpoints(&mut self, unit_scope: usize, count: usize) {
        self.summary.existing_edges_changed = true;
        for _ in 0..count {
            let placeholder = self.alloc_edge_endpoint_placeholder(unit_scope);
            self.distinct_ids.insert(placeholder.clone());
            self.summary.edge_endpoint_ids.insert(placeholder);
        }
    }

    fn record_item_properties(&mut self, properties: &ItemProperties) {
        for (key, value) in properties {
            self.summary.properties.insert(key.clone());
            let mut path = vec![key.clone()];
            self.record_value_paths(&mut path, Some(value));
        }
    }

    fn record_property_mutation(
        &mut self,
        mutation: &ItemPropertyMutation,
        snapshot: Option<&ItemProperties>,
    ) {
        match mutation {
            ItemPropertyMutation::MapSet { path, key, value } => {
                let mut full = extract_key_prefix(path);
                full.push(key.clone());
                if let Some(top) = full.first() {
                    self.summary.properties.insert(top.clone());
                }
                self.record_prefix_paths(&full);
                let old_val = snapshot.and_then(|props| lookup_property_path(props, &full));
                match value {
                    ItemPropertyValue::Json(v) | ItemPropertyValue::Atomic(v) => {
                        if old_val.is_some() {
                            self.record_value_diff(&mut full, old_val, Some(v));
                        } else {
                            self.record_value_paths(&mut full, Some(v));
                        }
                    }
                    ItemPropertyValue::Text(_) => {
                        if let Some(old) = old_val {
                            self.record_value_paths(&mut full, Some(old));
                        } else {
                            self.summary.property_paths.insert(full);
                        }
                    }
                }
            }
            ItemPropertyMutation::MapDelete { path, key } => {
                let mut full = extract_key_prefix(path);
                full.push(key.clone());
                if let Some(top) = full.first() {
                    self.summary.properties.insert(top.clone());
                }
                self.record_prefix_paths(&full);
                if let Some(old_val) = snapshot.and_then(|props| lookup_property_path(props, &full))
                {
                    self.record_value_paths(&mut full, Some(old_val));
                }
            }
            ItemPropertyMutation::ListInsert { path, .. }
            | ItemPropertyMutation::ListDelete { path, .. }
            | ItemPropertyMutation::TextInsert { path, .. }
            | ItemPropertyMutation::TextDelete { path, .. } => {
                let full = extract_key_prefix(path);
                if let Some(top) = full.first() {
                    self.summary.properties.insert(top.clone());
                }
                self.record_prefix_paths(&full);
            }
        }
    }

    fn record_prefix_paths(&mut self, full: &[String]) {
        for len in 1..=full.len() {
            self.summary.property_paths.insert(full[..len].to_vec());
        }
    }

    fn record_value_paths(&mut self, path: &mut Vec<String>, value: Option<&Value>) {
        self.summary.property_paths.insert(path.clone());
        if let Some(Value::Object(map)) = value {
            for (k, v) in map {
                path.push(k.clone());
                self.record_value_paths(path, Some(v));
                path.pop();
            }
        }
    }

    fn record_value_diff(
        &mut self,
        path: &mut Vec<String>,
        old: Option<&Value>,
        new: Option<&Value>,
    ) {
        if old == new {
            return;
        }
        self.summary.property_paths.insert(path.clone());
        let left = old.and_then(Value::as_object);
        let right = new.and_then(Value::as_object);
        for key in left.into_iter().flat_map(|m| m.keys()).chain(
            right
                .into_iter()
                .flat_map(|m| m.keys())
                .filter(|k| left.is_none_or(|m| !m.contains_key(*k))),
        ) {
            path.push(key.clone());
            self.record_value_diff(
                path,
                left.and_then(|m| m.get(key)),
                right.and_then(|m| m.get(key)),
            );
            path.pop();
        }
    }
}

fn lookup_property_path<'a>(props: &'a ItemProperties, full: &[String]) -> Option<&'a Value> {
    let (first, rest) = full.split_first()?;
    let mut current = props.get(first)?;
    for segment in rest {
        current = current.as_object()?.get(segment)?;
    }
    Some(current)
}

fn extract_key_prefix(path: &[ItemPropertyPathSegment]) -> Vec<String> {
    let mut out = Vec::with_capacity(path.len());
    for seg in path {
        match seg {
            ItemPropertyPathSegment::Key(k) => out.push(k.clone()),
            // `ItemChangeSummary::property_diff` stops descending at arrays.
            ItemPropertyPathSegment::Index(_) => break,
        }
    }
    out
}

/// One packed batch guaranteed to stay within `ChangeSummaryBudgetLimits`.
#[derive(Clone, Debug)]
pub struct PackedMutationBatch<T> {
    pub units: Vec<(T, Vec<ItemMutation>)>,
    pub budget: ChangeSummaryBudget,
}

impl<T> PackedMutationBatch<T> {
    /// Flatten all unit mutations in deterministic input order for one `Library::apply`.
    pub fn flattened_mutations(&self) -> Vec<ItemMutation> {
        let total = self.units.iter().map(|(_, m)| m.len()).sum();
        let mut out = Vec::with_capacity(total);
        for (_, mutations) in &self.units {
            out.extend(mutations.iter().cloned());
        }
        out
    }

    pub fn estimated_bytes(&self) -> usize {
        self.budget.estimated_bytes()
    }

    pub fn distinct_ids(&self) -> usize {
        self.budget.distinct_id_count()
    }

    pub fn property_paths(&self) -> usize {
        self.budget.property_path_count()
    }
}

/// Deterministic greedy packer that splits atomic mutation units into batches
/// satisfying `ChangeSummaryBudgetLimits`.
pub struct ChangeSummaryBatchPacker<T> {
    limits: ChangeSummaryBudgetLimits,
    completed: Vec<PackedMutationBatch<T>>,
    current_units: Vec<(T, Vec<ItemMutation>)>,
    current_budget: ChangeSummaryBudget,
    next_unit_scope: usize,
    mutation_count: usize,
}

impl<T> ChangeSummaryBatchPacker<T> {
    pub fn new(limits: ChangeSummaryBudgetLimits) -> Result<Self, ConnectError> {
        limits.validate()?;
        Ok(Self {
            limits,
            completed: Vec::new(),
            current_units: Vec::new(),
            current_budget: ChangeSummaryBudget::new(),
            next_unit_scope: 1,
            mutation_count: 0,
        })
    }

    pub fn with_defaults() -> Self {
        Self {
            limits: ChangeSummaryBudgetLimits::default(),
            completed: Vec::new(),
            current_units: Vec::new(),
            current_budget: ChangeSummaryBudget::new(),
            next_unit_scope: 1,
            mutation_count: 0,
        }
    }

    /// Push one indivisible logical unit `(payload, mutations)`.
    ///
    /// Empty mutation units (`mutations.is_empty()`) are skipped so `finish()`
    /// never emits an empty batch that Weft rejects. Starts a new batch whenever
    /// adding this unit to the current batch would exceed `max_distinct_ids`,
    /// `max_property_paths`, or `max_estimated_bytes`. Fails closed if the single
    /// unit alone exceeds the configured limits.
    pub fn push(&mut self, payload: T, mutations: Vec<ItemMutation>) -> Result<(), ConnectError> {
        self.push_inner(payload, mutations, None)
    }

    /// Push one indivisible logical unit `(payload, mutations)` budgeted against
    /// pinned pre-mutation item property snapshots so `MapDelete` and property
    /// removals/overwrites accurately account for every removed descendant path.
    pub fn push_with_snapshots(
        &mut self,
        payload: T,
        mutations: Vec<ItemMutation>,
        snapshots: &BTreeMap<String, ItemProperties>,
    ) -> Result<(), ConnectError> {
        self.push_inner(payload, mutations, Some(snapshots))
    }

    fn push_inner(
        &mut self,
        payload: T,
        mutations: Vec<ItemMutation>,
        snapshots: Option<&BTreeMap<String, ItemProperties>>,
    ) -> Result<(), ConnectError> {
        if mutations.is_empty() {
            return Ok(());
        }
        let scope = self.next_unit_scope;
        self.next_unit_scope += 1;
        let mut unit_budget = ChangeSummaryBudget::new();
        unit_budget.record_mutations_scoped(scope, &mutations, snapshots);
        unit_budget.validate_unit(mutations.len(), &self.limits)?;
        if !self.current_units.is_empty()
            && (self.mutation_count + mutations.len() > MAX_ITEM_MUTATIONS
                || !self.current_budget.can_fit(&unit_budget, &self.limits))
        {
            self.flush_current();
        }
        self.mutation_count += mutations.len();
        self.current_budget.merge(&unit_budget);
        self.current_units.push((payload, mutations));
        Ok(())
    }

    fn flush_current(&mut self) {
        if self.current_units.is_empty() {
            return;
        }
        self.mutation_count = 0;
        let units = std::mem::take(&mut self.current_units);
        let budget = std::mem::take(&mut self.current_budget);
        self.completed.push(PackedMutationBatch { units, budget });
    }

    /// Finish packing and return all non-empty batches in input order.
    pub fn finish(mut self) -> Vec<PackedMutationBatch<T>> {
        self.flush_current();
        self.completed
    }
}

/// Convenience helper: pack an ordered iterator of `(payload, mutations)` units
/// into bounded batches under `limits`. Empty units are skipped cleanly.
pub fn pack_mutation_units<T>(
    limits: ChangeSummaryBudgetLimits,
    units: impl IntoIterator<Item = (T, Vec<ItemMutation>)>,
) -> Result<Vec<PackedMutationBatch<T>>, ConnectError> {
    let mut packer = ChangeSummaryBatchPacker::new(limits)?;
    for (payload, mutations) in units {
        packer.push(payload, mutations)?;
    }
    Ok(packer.finish())
}

/// Snapshot-aware batch packer helper so `MapDelete` and property removals budget
/// every removed descendant property path from the pinned pre-mutation snapshot.
pub fn pack_mutation_units_with_snapshots<T>(
    limits: ChangeSummaryBudgetLimits,
    units: impl IntoIterator<Item = (T, Vec<ItemMutation>)>,
    snapshots: &BTreeMap<String, ItemProperties>,
) -> Result<Vec<PackedMutationBatch<T>>, ConnectError> {
    let mut packer = ChangeSummaryBatchPacker::new(limits)?;
    for (payload, mutations) in units {
        packer.push_with_snapshots(payload, mutations, snapshots)?;
    }
    Ok(packer.finish())
}

/// Only a durable receipt can resolve a previous batch's temporary references
/// and advance the version fence for later writes, including body finalization.
pub struct CatalogBatchProgress {
    pub version: ItemVersion,
    pub created_items: BTreeMap<String, String>,
}

impl CatalogBatchProgress {
    pub fn new(version: ItemVersion) -> Self {
        Self {
            version,
            created_items: BTreeMap::new(),
        }
    }

    pub(super) async fn apply(
        library: &Library,
        prefix: &str,
        version: ItemVersion,
        batches: Vec<PackedMutationBatch<()>>,
    ) -> Result<Self, ConnectError> {
        let mut progress = Self::new(version);
        if batches.is_empty() && library.state().await?.applied_version != progress.version {
            return Err(ConnectError::aborted(
                "catalog changed during batch planning",
            ));
        }
        for batch in batches {
            let mut mutations = batch.flattened_mutations();
            let command = progress.command(prefix, &mut mutations)?;
            let result = library
                .apply(command, Some(progress.version.clone()), mutations)
                .await?;
            progress.advance(result)?;
        }
        Ok(progress)
    }

    pub fn command(
        &self,
        prefix: &str,
        mutations: &mut [ItemMutation],
    ) -> Result<String, ConnectError> {
        for mutation in mutations.iter_mut() {
            // Only links cross publication units. In-batch references stay temporary.
            if let ItemMutation::Link { parent, child, .. } = mutation {
                for endpoint in [parent, child] {
                    if let ItemRef::Temp(temp) = endpoint
                        && let Some(id) = self.created_items.get(temp)
                    {
                        *endpoint = ItemRef::Id(id.clone());
                    }
                }
            }
        }
        let payload = serde_json::to_vec(&(&self.version, mutations))
            .map_err(|_| ConnectError::internal("invalid catalog command"))?;
        Ok(format!("trove:catalog:{prefix}:{}", blake3::hash(&payload)))
    }

    pub fn advance(&mut self, result: ItemMutationResult) -> Result<(), ConnectError> {
        if !result.receipt.applied || !result.receipt.durable {
            return Err(ConnectError::failed_precondition(
                "catalog batch was not applied",
            ));
        }
        // A replay receipt carries the current graph version, which may include
        // unrelated edits. Replan instead of authorizing the suffix with that version.
        if result.receipt.duplicate && result.state.applied_version != self.version {
            return Err(ConnectError::aborted("concurrent catalog batch replay"));
        }
        self.created_items.extend(result.created_items);
        self.version = result.state.applied_version;
        Ok(())
    }
}

/// Each source assertion can be retired independently. Replanning after a failed
/// suffix only sees the remaining live edges, in the same stable UUID order.
pub(super) async fn unlink_assertions(
    library: &Library,
    prefix: &str,
    version: ItemVersion,
    mut edge_ids: Vec<String>,
) -> Result<Vec<String>, ConnectError> {
    edge_ids.sort();
    let batches = pack_mutation_units(
        ChangeSummaryBudgetLimits::default(),
        edge_ids.iter().map(|id| {
            (
                (),
                vec![ItemMutation::Unlink {
                    edge_id: id.clone(),
                }],
            )
        }),
    )?;
    CatalogBatchProgress::apply(library, prefix, version, batches).await?;
    Ok(edge_ids)
}
