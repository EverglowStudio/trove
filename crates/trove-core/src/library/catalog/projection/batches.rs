//! Keep the Work, body lifecycle, file claim and representation together.
//! Authors, tags and complete-scan locations can follow in independent units.

use super::batch_budget::CatalogBatchProgress;
use super::*;
use std::ops::Range;

#[derive(Default)]
pub struct PublicationPlan {
    pub(super) mutations: Vec<ItemMutation>,
    pub(super) snapshots: BTreeMap<String, ItemProperties>,
    units: Vec<Range<usize>>,
}

impl PublicationPlan {
    /// Everything since `start` forms one record and its associated assertions.
    /// Keep a single numbering space for temporary item and edge IDs.
    pub(super) fn finish_unit(&mut self, start: usize) {
        if start < self.mutations.len() {
            self.units.push(start..self.mutations.len());
        }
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
        pack_mutation_units_with_snapshots(
            ChangeSummaryBudgetLimits::default(),
            std::iter::once(((), primary)).chain(related),
            &self.snapshots,
        )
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
