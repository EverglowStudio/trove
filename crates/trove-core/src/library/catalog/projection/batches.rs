//! Keep the Work, body lifecycle, file claim and representation together.
//! Authors, tags and complete-scan locations can follow in independent units.

use super::batch_budget::CatalogBatchProgress;
use super::*;
use std::ops::Range;
use weft_core::items::{
    ItemPropertyMutation, ItemPropertyPathSegment, ItemPropertyValue, MAX_ITEM_PROPERTIES_BYTES,
};

#[derive(Default)]
pub struct PublicationPlan {
    pub(super) mutations: Vec<ItemMutation>,
    pub(super) snapshots: BTreeMap<String, ItemProperties>,
    units: Vec<Range<usize>>,
}

impl PublicationPlan {
    /// True if the observed graph already satisfies this publication.
    pub fn is_empty(&self) -> bool {
        self.mutations.is_empty()
    }

    /// Everything since `start` forms one record and its associated assertions.
    /// Keep a single numbering space for temporary item and edge IDs.
    pub(super) fn finish_unit(&mut self, start: usize) {
        if start < self.mutations.len() {
            self.units.push(start..self.mutations.len());
        }
    }

    /// A replica can supply a different canonical File. Moves and preferred
    /// variant changes can also edit bindings other than the published one.
    pub(super) async fn snapshot_member_edits(
        &mut self,
        catalog: &Catalog<'_>,
        provider: &str,
        scope: &AccountScope,
        metadata: &PublicationMetadata,
    ) -> Result<(), ConnectError> {
        let mut missing = BTreeSet::new();
        let mut relations = BTreeSet::new();
        for mutation in &self.mutations {
            match mutation {
                ItemMutation::SetProperty {
                    item: ItemRef::Id(id),
                    ..
                } if !self.snapshots.contains_key(id) => {
                    let item = catalog.library.get(id.clone()).await?;
                    self.snapshots.insert(id.clone(), item.properties);
                }
                ItemMutation::EditEdgeProperties { edge_id, mutations }
                    if !self.snapshots.contains_key(edge_id) =>
                {
                    missing.insert(edge_id.as_str());
                    for edit in mutations {
                        if let ItemPropertyMutation::MapSet { key, .. } = edit {
                            relations.insert(if key == facts::MOVED_FROM_BINDINGS_PROPERTY {
                                LOCATED_AT_RELATION
                            } else {
                                ARTIFACT_FILE_RELATION
                            });
                        }
                    }
                }
                _ => {}
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        let key = metadata.member_external_id_scoped(provider, scope)?.key()?;
        let artifact = self
            .snapshots
            .iter()
            .find_map(|(id, props)| {
                (props.get(EXTERNAL_ID_PROPERTY)?.as_str()? == key).then(|| id.clone())
            })
            .ok_or_else(|| ConnectError::internal("missing publication artifact snapshot"))?;
        for relation in relations {
            for entry in catalog.children_all(&artifact, relation).await? {
                if let Some(edge) = entry.edge
                    && missing.remove(edge.id.as_str())
                {
                    self.snapshots.insert(edge.id, edge.properties);
                }
            }
        }
        if !missing.is_empty() {
            return Err(ConnectError::aborted(
                "publication binding changed during planning",
            ));
        }
        Ok(())
    }

    /// Preflight the entire plan before publishing any prefix. Only the
    /// transactional Management path may unhide a retained Work.
    pub fn into_batches(
        self,
        retained_work: Option<&str>,
    ) -> Result<Vec<PackedMutationBatch<()>>, ConnectError> {
        let mut primary = Vec::new();
        if let Some(work_id) = retained_work {
            primary.push(ItemMutation::SetManagedItemHidden {
                item: ItemRef::Id(work_id.into()),
                tag: work_id.into(),
                hidden: false,
            });
        }
        let mut related = Vec::with_capacity(self.units.len());
        let mut mutations = self.mutations.into_iter();
        let mut offset = 0;
        for unit in self.units {
            primary.extend(mutations.by_ref().take(unit.start - offset));
            related.push(((), mutations.by_ref().take(unit.len()).collect()));
            offset = unit.end;
        }
        primary.extend(mutations);
        let batches = pack_mutation_units_with_snapshots(
            ChangeSummaryBudgetLimits::default(),
            std::iter::once(((), primary)).chain(related),
            &self.snapshots,
        )?;
        // Retained publications run inside one Management transaction, where
        // Weft checks the actual writes after retained assertions are filtered.
        // Ordinary batches commit independently, so check every suffix first.
        if retained_work.is_none() {
            preflight_properties(&batches, self.snapshots)?;
        }
        Ok(batches)
    }

    pub(super) async fn apply(
        self,
        library: &Library,
        prefix: &str,
        version: ItemVersion,
    ) -> Result<CatalogBatchProgress, ConnectError> {
        CatalogBatchProgress::apply(library, prefix, version, self.into_batches(None)?).await
    }
}

fn property_bytes(properties: &ItemProperties) -> Result<usize, ConnectError> {
    serde_json::to_vec(properties)
        .map(|bytes| bytes.len())
        .map_err(|_| ConnectError::internal("invalid publication properties"))
}

fn check_capacity(properties: &ItemProperties, limit: usize) -> Result<usize, ConnectError> {
    let bytes = property_bytes(properties)?;
    if bytes > limit {
        return Err(ConnectError::invalid_argument(format!(
            "publication properties exceed the {limit}-byte limit"
        )));
    }
    Ok(bytes.max(MAX_ITEM_PROPERTIES_BYTES))
}

/// Weft checks the compact JSON of the whole owner after each assignment.
/// A previously merged oversize tree may shrink, but must never grow again.
fn preflight_properties(
    batches: &[PackedMutationBatch<()>],
    mut snapshots: BTreeMap<String, ItemProperties>,
) -> Result<(), ConnectError> {
    let missing = || ConnectError::internal("missing publication property snapshot");
    for mutation in batches
        .iter()
        .flat_map(|batch| &batch.units)
        .flat_map(|(_, unit)| unit)
    {
        match mutation {
            ItemMutation::Create { properties, .. } | ItemMutation::Link { properties, .. } => {
                check_capacity(properties, MAX_ITEM_PROPERTIES_BYTES)?;
            }
            ItemMutation::SetProperty {
                item: ItemRef::Id(id),
                key,
                value,
            } => {
                let properties = snapshots.get_mut(id).ok_or_else(missing)?;
                let limit = property_bytes(properties)?.max(MAX_ITEM_PROPERTIES_BYTES);
                if let Some(value) = value {
                    properties.insert(key.clone(), value.clone());
                } else {
                    properties.remove(key);
                }
                check_capacity(properties, limit)?;
            }
            ItemMutation::EditProperties {
                item: ItemRef::Id(id),
                mutations,
            }
            | ItemMutation::EditEdgeProperties {
                edge_id: id,
                mutations,
            } => {
                let properties = snapshots.get_mut(id).ok_or_else(missing)?;
                let mut limit = property_bytes(properties)?.max(MAX_ITEM_PROPERTIES_BYTES);
                // Publication writes whole fields and individual extension keys.
                for edit in mutations {
                    let ItemPropertyMutation::MapSet { path, key, value } = edit else {
                        return Err(ConnectError::internal(
                            "unexpected publication property edit",
                        ));
                    };
                    let value = match value {
                        ItemPropertyValue::Json(value) | ItemPropertyValue::Atomic(value) => {
                            value.clone()
                        }
                        ItemPropertyValue::Text(value) => Value::String(value.clone()),
                    };
                    match path.as_slice() {
                        [] => {
                            properties.insert(key.clone(), value);
                        }
                        [ItemPropertyPathSegment::Key(parent)] => {
                            properties
                                .get_mut(parent)
                                .and_then(Value::as_object_mut)
                                .ok_or_else(missing)?
                                .insert(key.clone(), value);
                        }
                        _ => {
                            return Err(ConnectError::internal(
                                "unexpected publication property path",
                            ));
                        }
                    }
                    limit = check_capacity(properties, limit)?;
                }
            }
            _ => {}
        }
    }
    Ok(())
}
