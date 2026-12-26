//! Storage facts consumed by an immutable compiled view. Unknown or indirect
//! ownership stays conservative. A mounted child retains its ancestor filters.
use super::{
    names::{NameTemplate, NameToken},
    *,
};
use crate::library::catalog::facts::PAGE_ORDINAL;
use std::collections::BTreeSet;
use weft_core::{ConnectError, items::*};

mod native;
mod objects;
mod similar_media;

pub use native::{NativePartitionedRefresh, NativeRefreshPlan, NativeWorkOwnership};
#[cfg(not(target_arch = "wasm32"))]
pub use native::{localize_native_refresh, read_native_work_ownership};
pub use objects::{
    MAX_MERGED_OBJECTS_TRACKING_IDS, ObjectsChangeCandidates, ObjectsRefreshPlan, ObjectsViewSpec,
};
#[cfg(not(target_arch = "wasm32"))]
pub use objects::{localize_objects_refresh, localize_objects_refresh_candidates};
#[cfg(not(target_arch = "wasm32"))]
pub use similar_media::localize_similar_media_refresh;
pub use similar_media::{SimilarMediaPartitionedRefresh, SimilarMediaRefreshPlan};

#[derive(Debug, Default)]
pub struct ViewFootprint {
    pub reads_all_items: bool,
    pub types: BTreeSet<String>,
    pub relations: BTreeSet<String>,
    pub properties: BTreeSet<String>,
    /// Properties read by matching predicates, date partition fields, branch
    /// predicates, grouping keys, orders, or source/location tree paths.
    /// Excludes display-only hydration and terminal representation page order.
    /// The same key read by a predicate or partition remains structural.
    pub structural_properties: BTreeSet<String>,
    pub item_ids: BTreeSet<String>,
    /// A title change can alter membership, independently of name rendering.
    pub filters_titles: bool,
    pub reads_work_titles: bool,
    pub reads_namespace_titles: bool,
    pub reads_files: bool,
    pub has_adaptive: bool,
    pub source_tree: Option<SourceTree>,
    /// Flat incoming-relation union `File` view (such as `_objects`) eligible
    /// for target-File-level local refresh instead of `Scope::Full`.
    pub objects_view: Option<ObjectsViewSpec>,
    /// A Ref property can point at an owner without any incident Edge.
    pub indirect_owners: bool,
    pub related_titles: bool,
}

impl ViewFootprint {
    pub fn of(plan: &ViewPlan, root: &DirectoryKey) -> Result<Self, ConnectError> {
        plan.node(root)?;
        let mut f = Self {
            objects_view: plan.objects_view_spec(root),
            ..Self::default()
        };
        let query = &plan.matching.query;
        let narrowed_scope = f.scope(&query.scope);
        f.reads_all_items = !f.predicate(&query.predicate) && !narrowed_scope;
        f.orders(&query.order);
        if let Some(binding) = &plan.matching.binding {
            f.step(binding);
        }
        if let Some(occ) = &plan.matching.occurrence {
            f.step(&occ.path);
            f.step(&occ.file);
        }
        match &plan.definition.unit {
            DateUnitSelector::Identity => {}
            DateUnitSelector::RelationPath { steps } => f.steps(steps),
            DateUnitSelector::Ref {
                path,
                target_predicate,
            } => {
                f.path(path);
                f.predicate(target_predicate);
                f.indirect_owners = true;
            }
        }
        for field in plan
            .definition
            .dates
            .fields
            .iter()
            .chain(plan.definition.minimum_date.iter().map(|m| &m.field))
        {
            f.source(&field.source);
            for p in field.instant_path.iter().chain(&field.civil_path) {
                f.path(p);
            }
        }
        // The source-path reader orders by namespace and path, independent of unit title order.
        if let Operation::PreserveSourceTree { source, .. } = &plan.definition.tree.operation {
            f.source_tree = Some(source.clone());
        } else {
            f.orders(&plan.definition.order);
        }
        // Provider labels and role values are definition constants, covered by the plan
        // digest. Every provider uses the same authored relation and role property.
        f.node(&plan.definition.tree);
        Ok(f)
    }

    /// Conservative, pure check for whether `summary` can affect this view's
    /// footprint without querying graph incidence.
    ///
    /// Returns `false` when the change is provably disjoint — including when
    /// `trove:work_body` items are created, linked (`trove:has_body`), edited,
    /// or retired alongside non-view properties (`trove:ext`, `trove:summary`,
    /// `trove:body_format`, `trove:user_note`, `trove:locked_fields`).
    pub fn matches_change_summary(&self, summary: &ItemChangeSummary) -> bool {
        if summary.definitions_changed
            || summary.sets_overflow
            || summary.items_overflow
            || summary.edges_overflow
            || self.reads_all_items
            || self.indirect_owners
        {
            return true;
        }
        if !summary.relations.is_disjoint(&self.relations) {
            return true;
        }
        let auxiliary_only = |types: &BTreeSet<String>| {
            use crate::library::{catalog, media::metadata::REVISION_TYPE};
            !self.types.contains(catalog::CATALOG_TYPE)
                && types.is_disjoint(&self.types)
                && types.iter().any(|ty| ty != catalog::CATALOG_TYPE)
                && types.iter().all(|ty| {
                    matches!(
                        ty.as_str(),
                        catalog::CATALOG_TYPE
                            | catalog::WORK_BODY_TYPE
                            | REVISION_TYPE
                            | catalog::SIMILARITY_CLUSTER_TYPE
                            | catalog::SIMILARITY_IGNORE_TYPE
                            | catalog::SIMILARITY_CANONICALIZE_TYPE
                    )
                })
        };
        if !summary.membership_item_ids.is_empty() {
            let touches_type_or_id = !summary.membership_types.is_disjoint(&self.types)
                || !summary.membership_item_ids.is_disjoint(&self.item_ids);
            let touches_lifecycle = summary.lifecycle_membership
                && (summary.untyped_membership || !auxiliary_only(&summary.membership_types));
            if touches_type_or_id || touches_lifecycle {
                return true;
            }
        }
        if !summary.title_item_ids.is_empty()
            && (self.reads_work_titles || self.related_titles || self.reads_namespace_titles)
        {
            let touches_title = summary.untyped_titles
                || !summary.title_types.is_disjoint(&self.types)
                || !summary.title_item_ids.is_disjoint(&self.item_ids)
                || !auxiliary_only(&summary.title_types);
            if touches_title {
                return true;
            }
        }
        if self.reads_files && summary.files_changed {
            return true;
        }
        if !summary.properties.is_disjoint(&self.properties) {
            return true;
        }
        false
    }
    fn path(&mut self, path: &[String]) {
        if let Some(key) = path.first() {
            self.properties.insert(key.clone());
            self.structural_properties.insert(key.clone());
        }
    }
    fn orders(&mut self, orders: &[ItemQueryOrder]) {
        for order in orders {
            match order {
                ItemQueryOrder::Title { .. } => self.reads_work_titles = true,
                ItemQueryOrder::Time { path, .. } => self.path(path),
                ItemQueryOrder::Shuffle { .. } => {}
            }
        }
    }
    fn scope(&mut self, scope: &ItemQueryScope) -> bool {
        match scope {
            ItemQueryScope::All => return false,
            ItemQueryScope::Roots { relation } => {
                self.relations.insert(relation.clone());
                return false;
            }
            ItemQueryScope::Children { relation, parent }
            | ItemQueryScope::Parents {
                relation,
                child: parent,
            }
            | ItemQueryScope::Reachable {
                relation,
                root: parent,
                ..
            } => {
                self.relations.insert(relation.clone());
                self.item_ids.insert(parent.clone());
            }
        }
        true
    }
    fn filter(&mut self, filter: &ItemFilter) {
        self.types.extend(filter.types.iter().cloned());
        for p in &filter.properties {
            self.path(&p.path);
        }
    }
    fn edge(&mut self, e: &ItemEdgePredicate) {
        match e {
            ItemEdgePredicate::And { predicates } | ItemEdgePredicate::Or { predicates } => {
                for p in predicates {
                    self.edge(p);
                }
            }
            ItemEdgePredicate::Not { predicate } => self.edge(predicate),
            ItemEdgePredicate::Filter { filter } => self.filter(filter),
            ItemEdgePredicate::PropertyState { property, .. } => {
                self.path(std::slice::from_ref(property));
            }
        }
    }
    /// True if every matching owner is guarded by a positive type, identity or traversal.
    fn predicate(&mut self, p: &ItemPredicate) -> bool {
        match p {
            ItemPredicate::And { predicates } | ItemPredicate::Or { predicates } => {
                let all = matches!(p, ItemPredicate::Or { .. });
                let mut guarded = all;
                for part in predicates {
                    let g = self.predicate(part);
                    guarded = if all { guarded && g } else { guarded || g };
                }
                guarded
            }
            ItemPredicate::Not { predicate } => {
                self.predicate(predicate);
                false
            }
            ItemPredicate::Filter { filter } => {
                self.filter(filter);
                !filter.types.is_empty()
            }
            ItemPredicate::Ids { ids } => {
                self.item_ids.extend(ids.iter().cloned());
                true
            }
            ItemPredicate::Title { .. } => {
                self.filters_titles = true;
                self.reads_work_titles = true;
                false
            }
            ItemPredicate::FileHash { .. } => {
                self.reads_files = true;
                false
            }
            ItemPredicate::PathLeaf { path, .. } => {
                self.path(path);
                false
            }
            ItemPredicate::PropertyState { property, .. } => {
                self.path(std::slice::from_ref(property));
                false
            }
            ItemPredicate::Scope { scope } => self.scope(scope),
            ItemPredicate::ScopeEdge { predicate } => {
                self.edge(predicate);
                false
            }
            ItemPredicate::Relation { filter } => {
                self.relations.insert(filter.relation.clone());
                self.item_ids.extend(filter.targets.iter().cloned());
                self.edge(&filter.edge_predicate);
                filter.mode == ItemRelationMatch::Any
            }
            ItemPredicate::Exists {
                relation,
                target_predicate,
                edge_predicate,
                ..
            } => {
                self.relations.insert(relation.clone());
                self.edge(edge_predicate);
                self.target_predicate(target_predicate);
                true
            }
        }
    }
    fn step(&mut self, step: &DateRelationStep) {
        self.relations.insert(step.relation.clone());
        self.edge(&step.edge_predicate);
        self.target_predicate(&step.target_predicate);
    }
    fn target_predicate(&mut self, predicate: &ItemPredicate) {
        let unit_titles = std::mem::take(&mut self.reads_work_titles);
        self.predicate(predicate);
        self.related_titles |= self.reads_work_titles;
        self.reads_work_titles = unit_titles;
    }
    fn steps(&mut self, steps: &[DateRelationStep]) {
        for step in steps {
            self.step(step);
        }
    }
    fn source(&mut self, source: &DateSourceSelector) {
        match source {
            DateSourceSelector::Unit | DateSourceSelector::AssertionOwner { .. } => {}
            DateSourceSelector::Related { steps, .. }
            | DateSourceSelector::AssertionRelated { steps, .. } => self.steps(steps),
        }
    }
    fn grouping(&mut self, key: &Grouping) {
        match key {
            Grouping::Property { source, path } => {
                self.source(source);
                self.path(path);
            }
            Grouping::Calendar { .. } => {}
            Grouping::Relation { steps } => {
                self.steps(steps);
                self.related_titles = true;
            }
            Grouping::NamedRelation { steps, name } => {
                self.steps(steps);
                let unit_titles = self.reads_work_titles;
                self.name(name);
                self.reads_work_titles = unit_titles;
                self.related_titles = true;
            }
        }
    }
    fn name(&mut self, name: &NameTemplate) {
        // Even a literal name goes through typed fact hydration and validation.
        // Non-view properties (`trove:ext`, `trove:summary`, `trove:user_note`,
        // `trove:body_format`, `trove:locked_fields`) are intentionally absent
        // from HYDRATION_PATHS so slow-batch metadata enrichment hits
        // Scope::Unchanged.
        self.properties
            .extend(read::HYDRATION_PATHS.into_iter().map(str::to_owned));
        for token in &name.tokens {
            match token {
                NameToken::Title | NameToken::WorkFileLeaf => self.reads_work_titles = true,
                NameToken::DateTitle | NameToken::DateBody => {
                    self.reads_work_titles = true;
                    self.grouping(&presets::creator_group("creator"));
                }
                NameToken::Creator | NameToken::DateCreator | NameToken::DateSourceLabel => {
                    self.grouping(&presets::creator_group("creator"));
                }
                NameToken::FileHash => self.reads_files = true,
                NameToken::Literal { .. }
                | NameToken::ProviderCode
                | NameToken::SourceLabel
                | NameToken::Publication
                | NameToken::DatePublication
                | NameToken::OriginalName
                | NameToken::WorkLeaf => {}
            }
        }
    }
    fn node(&mut self, node: &Node) {
        match &node.operation {
            Operation::Branch { branches, .. } => {
                for branch in branches {
                    self.predicate(&branch.predicate);
                    for c in &branch.date_sources {
                        match &c.selector {
                            ItemGroupSelector::Property { source, path } => {
                                self.source(source);
                                self.path(path);
                            }
                            ItemGroupSelector::Target { steps } => self.steps(steps),
                        }
                        if let ItemGroupKey::Target { id } = &c.key {
                            self.item_ids.insert(id.clone());
                        }
                    }
                    self.node(&branch.next);
                }
            }
            Operation::Group { key, next, .. } | Operation::OptionalLevel { key, next } => {
                self.grouping(key);
                self.node(next);
            }
            Operation::Adaptive { flat, split, .. } => {
                self.has_adaptive = true;
                self.node(flat);
                self.node(split);
            }
            Operation::Members { name, open } => {
                self.name(name);
                match open {
                    MemberOpen::Directory { next } => self.node(next),
                    MemberOpen::File => self.reads_files = true,
                }
            }
            Operation::ExpandWork { policy, name } => {
                self.name(name);
                self.relations
                    .extend([policy.artifacts.clone(), policy.files.clone()]);
                if let Some(predicate) = &policy.artifact_predicate {
                    self.predicate(predicate);
                }
                self.orders(&policy.order);
                self.reads_files = true;
            }
            Operation::Representations { policy, name } => {
                self.name(name);
                let (relation, _, order) = policy.parts();
                self.relations.insert(relation.into());
                self.relations.insert(presets::ARTIFACT_RELATION.into());
                // Binding ordinals only order and name leaves inside the selected
                // partition. Re-list it, without erasing any other use of the key.
                for term in &order {
                    if let ItemQueryOrder::Time { path, .. } = term
                        && let [key] = path.as_slice()
                        && key == PAGE_ORDINAL
                    {
                        self.properties.insert(key.clone());
                    } else {
                        self.orders(std::slice::from_ref(term));
                    }
                }
                self.reads_files = true;
            }
            Operation::PreserveSourceTree { source, name } => {
                self.name(name);
                self.steps(&source.source);
                self.relations.extend([
                    source.namespace_relation.clone(),
                    source.path_relation.clone(),
                    source.file_relation.clone(),
                ]);
                self.path(&source.path);
                self.path(&source.component_path);
                self.reads_namespace_titles = true;
                self.reads_files = true;
            }
            Operation::LocationTree { tree, name } => {
                self.name(name);
                self.steps(&tree.location);
                self.relations.insert(tree.file_relation.clone());
                self.path(&tree.root_id_path);
                self.path(&tree.parent_dir_path);
                self.path(&tree.rel_path);
                self.reads_files = true;
            }
            Operation::Occurrences { name } => {
                self.name(name);
                self.reads_files = true;
            }
            Operation::ClusterBuckets { key_path, next, .. } => {
                self.path(key_path);
                self.node(next);
            }
            Operation::ClusterMembers {
                relation,
                order_path,
            } => {
                self.relations.insert(relation.clone());
                self.relations.insert(presets::FILE_RELATION.into());
                self.relations.insert(presets::ARTIFACT_RELATION.into());
                self.path(order_path);
                for prop in [
                    crate::library::catalog::facts::SIM_CLUSTER_KEY,
                    crate::library::catalog::facts::SIM_RANK,
                    crate::library::catalog::facts::SIM_SORT_ORDINAL,
                    crate::library::catalog::facts::SIM_CLARITY_SCORE,
                    crate::library::catalog::facts::SIM_CLARITY_GRADE,
                    crate::library::catalog::facts::SIM_EFFECTIVE_RESOLUTION,
                    crate::library::catalog::facts::SIM_SIMILARITY_BPS,
                    crate::library::catalog::facts::SIM_MEDIA_KIND,
                    crate::library::catalog::facts::SIM_OVERLAP_MS,
                    crate::library::catalog::facts::SIM_MATCH_NOTE,
                    crate::library::catalog::facts::SIM_RECLAIMABLE_BYTES,
                    crate::library::catalog::facts::SIM_SAVINGS_BAND,
                    crate::library::catalog::facts::PRESENTATION_FACTS,
                    crate::library::catalog::facts::MEDIA_MIME,
                    crate::library::catalog::facts::MEDIA_ROLE,
                    crate::library::catalog::facts::IS_PREFERRED,
                ] {
                    self.properties.insert(prop.into());
                }
                self.related_titles = true;
                self.reads_files = true;
            }
        }
    }
}

fn predicate_requires_type(predicate: &ItemPredicate, required: &str) -> bool {
    match predicate {
        ItemPredicate::Filter { filter } => filter.types.iter().any(|ty| ty == required),
        ItemPredicate::And { predicates } => predicates
            .iter()
            .any(|predicate| predicate_requires_type(predicate, required)),
        ItemPredicate::Or { predicates } => {
            !predicates.is_empty()
                && predicates
                    .iter()
                    .all(|predicate| predicate_requires_type(predicate, required))
        }
        _ => false,
    }
}

impl ViewPlan {
    /// The saved daily view can rename its query and view IDs and add an
    /// owner-local Work predicate. Every projected leaf still belongs to the
    /// effective import day of its Artifact.
    pub fn has_partitioned_import_days(&self, root: &DirectoryKey) -> bool {
        let mut expected = presets::date_type_with_providers(&self.definition.providers);
        expected.identity = self.definition.identity.clone();
        expected.query = self.definition.query.clone();
        if *root != self.root
            || self.definition != expected
            || self.matching.result_unit != ResultUnit::Artifact
            || self.matching.query.scope != ItemQueryScope::All
            || self.matching.binding.is_some()
            || self.matching.occurrence.is_some()
        {
            return false;
        }
        let ItemPredicate::And { predicates } = &self.matching.query.predicate else {
            return false;
        };
        let Some(ItemPredicate::Exists {
            target_predicate, ..
        }) = predicates.first()
        else {
            return false;
        };
        if !owner_local(target_predicate) {
            return false;
        }
        let mut work = presets::date_type_work(ItemPredicate::default());
        work.target_predicate = target_predicate.as_ref().clone();
        presets::date_type_predicate(work)
            .is_ok_and(|expected| expected == self.matching.query.predicate)
    }

    /// The preset reads the provider for naming and for grouping within a
    /// day's non-video subtree. A saved query can also use it for eligibility.
    pub fn import_day_provider_is_local(&self) -> bool {
        if !self.has_partitioned_import_days(&self.root) || !self.matching.query.order.is_empty() {
            return false;
        }
        let mut matching = ViewFootprint::default();
        matching.predicate(&self.matching.query.predicate);
        !matching
            .structural_properties
            .contains(crate::library::catalog::facts::SOURCE_PROVIDER)
    }

    /// True when this view matches the canonical `native` layout partitioned by
    /// `trove:source_provider`, enabling incremental provider-partition refresh.
    pub fn has_partitioned_native(&self, root: &DirectoryKey) -> bool {
        let mut expected = presets::native_with_providers(&self.definition.providers);
        expected.identity = self.definition.identity.clone();
        expected.query = self.definition.query.clone();
        *root == self.root
            && self.definition == expected
            && self.matching.result_unit == ResultUnit::Work
            && self.matching.query.scope == ItemQueryScope::All
            && self.matching.binding.is_none()
            && self.matching.occurrence.is_none()
            && owner_local(&self.matching.query.predicate)
            && predicate_requires_type(
                &self.matching.query.predicate,
                crate::library::catalog::WORK_TYPE,
            )
    }

    /// True when this view matches the canonical `trove:similar_media` layout
    /// partitioned by `trove:sim:tier` and `trove:sim:savings_band`,
    /// enabling band-scoped CoW incremental refresh.
    pub fn has_partitioned_similar_media(&self, root: &DirectoryKey) -> bool {
        let mut expected = presets::similar_media();
        expected.identity = self.definition.identity.clone();
        expected.query = self.definition.query.clone();
        *root == self.root
            && self.definition == expected
            && self.matching.result_unit == ResultUnit::Cluster
            && self.matching.query.scope == ItemQueryScope::All
            && self.matching.binding.is_none()
            && self.matching.occurrence.is_none()
            && owner_local(&self.matching.query.predicate)
            && predicate_requires_type(
                &self.matching.query.predicate,
                crate::library::catalog::SIMILARITY_CLUSTER_TYPE,
            )
    }

    /// True when `date-type`, `native`, or `similar-media` partitioned incremental refresh applies.
    pub fn is_partitioned(&self, root: &DirectoryKey) -> bool {
        self.has_partitioned_import_days(root)
            || self.has_partitioned_native(root)
            || self.has_partitioned_similar_media(root)
    }

    /// Candidate directories use the same key constructor as the live executor.
    pub fn has_local_anchors(&self) -> bool {
        self.matching.query.scope == ItemQueryScope::All
            && owner_local(&self.matching.query.predicate)
            && self.definition.unit == DateUnitSelector::Identity
            && self.matching.binding.is_none()
            && self.matching.occurrence.is_none()
            && self
                .definition
                .dates
                .fields
                .iter()
                .chain(self.definition.minimum_date.iter().map(|m| &m.field))
                .all(|d| d.source == DateSourceSelector::Unit)
    }

    /// Inline branches contribute entries directly to the physical root. Keep
    /// their virtual branch key when naming member directories for recompilation.
    pub fn changed_member_directories(
        &self,
        root: &DirectoryKey,
        ids: &BTreeSet<String>,
    ) -> Option<Vec<DirectoryKey>> {
        if root != &self.root || !self.has_local_anchors() {
            return None;
        }
        let mut dirty = vec![root.clone()];
        member_keys(&self.definition.tree, root, ids, &mut dirty)?;
        Some(dirty)
    }

    pub fn has_local_source_tree(&self) -> bool {
        self.has_local_anchors()
            && matches!(
                &self.definition.tree.operation,
                Operation::PreserveSourceTree { source, .. }
                    if source
                        .source
                        .iter()
                        .all(|step| owner_local(&step.target_predicate))
            )
    }

    pub fn changed_source_directories(
        &self,
        root: &DirectoryKey,
        paths: Vec<(String, String)>,
    ) -> Option<Vec<DirectoryKey>> {
        if root != &self.root || !self.has_local_source_tree() {
            return None;
        }
        let node = &self.definition.tree;
        let Operation::PreserveSourceTree { source, .. } = &node.operation else {
            return None;
        };
        let mut result = vec![root.clone()];
        for (namespace, path) in paths {
            let mut components: Vec<_> = path.split('/').map(str::to_owned).collect();
            validate_components(&components, usize::from(source.max_depth)).ok()?;
            components.pop();
            for len in 0..=components.len() {
                result.push(plan::child_key(
                    root,
                    node,
                    GroupValue::SourcePath {
                        namespace: namespace.clone(),
                        components: components[..len].to_vec(),
                    },
                    node,
                ));
            }
        }
        Some(result)
    }
}

fn owner_local(p: &ItemPredicate) -> bool {
    match p {
        ItemPredicate::And { predicates } | ItemPredicate::Or { predicates } => {
            predicates.iter().all(owner_local)
        }
        ItemPredicate::Not { predicate } => owner_local(predicate),
        ItemPredicate::Filter { .. }
        | ItemPredicate::Ids { .. }
        | ItemPredicate::Title { .. }
        | ItemPredicate::FileHash { .. }
        | ItemPredicate::PathLeaf { .. }
        | ItemPredicate::PropertyState { .. } => true,
        ItemPredicate::Scope { .. }
        | ItemPredicate::ScopeEdge { .. }
        | ItemPredicate::Relation { .. }
        | ItemPredicate::Exists { .. } => false,
    }
}

fn member_keys(
    node: &Node,
    parent: &DirectoryKey,
    ids: &BTreeSet<String>,
    dirty: &mut Vec<DirectoryKey>,
) -> Option<()> {
    match &node.operation {
        Operation::Members {
            open: MemberOpen::Directory { next },
            ..
        } if matches!(
            next.operation,
            Operation::ExpandWork { .. } | Operation::Representations { .. }
        ) =>
        {
            dirty.extend(ids.iter().map(|id| {
                plan::child_key(parent, node, GroupValue::Item { id: id.clone() }, next)
            }));
        }
        Operation::Branch {
            branches,
            directories: false,
        } => {
            for branch in branches {
                if !owner_local(&branch.predicate) || !branch.date_sources.is_empty() {
                    return None;
                }
                let branch_root = plan::child_key(
                    parent,
                    node,
                    GroupValue::Branch {
                        id: branch.id.clone(),
                    },
                    &branch.next,
                );
                member_keys(&branch.next, &branch_root, ids, dirty)?;
            }
        }
        Operation::Representations { .. }
        | Operation::ExpandWork { .. }
        | Operation::Members {
            open: MemberOpen::File,
            ..
        } => {}
        _ => return None,
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn revision_lifecycle_only_invalidates_interested_views() {
        use crate::library::media::metadata::REVISION_TYPE;
        let mut change = ItemChangeSummary {
            membership_item_ids: ["revision".to_owned()].into(),
            title_item_ids: ["revision".to_owned()].into(),
            membership_types: [REVISION_TYPE.to_owned()].into(),
            title_types: [REVISION_TYPE.to_owned()].into(),
            lifecycle_membership: true,
            ..Default::default()
        };
        let mut view = ViewFootprint {
            reads_work_titles: true,
            ..Default::default()
        };
        assert!(!view.matches_change_summary(&change));
        view.types.insert(REVISION_TYPE.into());
        assert!(view.matches_change_summary(&change));
        view.types.clear();
        view.item_ids.insert("revision".into());
        assert!(view.matches_change_summary(&change));
        view.item_ids.clear();
        change.membership_types.insert("other".into());
        assert!(view.matches_change_summary(&change));
    }

    #[test]
    fn binding_page_order_is_local_only_when_no_structural_reader_uses_it() {
        let tree = presets::date_type().tree;
        let mut f = ViewFootprint::default();
        f.node(&tree);
        assert!(f.properties.contains(PAGE_ORDINAL));
        assert!(!f.structural_properties.contains(PAGE_ORDINAL));
        assert!(
            f.structural_properties
                .contains(crate::library::catalog::facts::MEDIA_KIND)
        );
        f.predicate(&ItemPredicate::PropertyState {
            property: PAGE_ORDINAL.into(),
            state: ItemPropertyState::Present,
        });
        assert!(f.structural_properties.contains(PAGE_ORDINAL));

        let mut f = ViewFootprint::default();
        f.edge(&ItemEdgePredicate::PropertyState {
            property: PAGE_ORDINAL.into(),
            state: ItemPropertyState::Present,
        });
        f.node(&tree);
        assert!(f.structural_properties.contains(PAGE_ORDINAL));

        let mut f = ViewFootprint::default();
        f.orders(&presets::representations().order);
        f.node(&tree);
        assert!(f.structural_properties.contains(PAGE_ORDINAL));
    }

    #[test]
    fn complements_do_not_guard_an_untyped_query_and_nested_layouts_keep_dependencies() {
        let mut f = ViewFootprint::default();
        let selected = ItemPredicate::from(ItemFilter {
            types: vec!["test:work".into()],
            properties: vec![],
        });
        assert!(!f.predicate(&ItemPredicate::Not {
            predicate: Box::new(selected.clone())
        }));
        assert!(!f.predicate(&ItemPredicate::Or {
            predicates: vec![selected.clone(), ItemPredicate::default()]
        }));
        assert!(f.predicate(&ItemPredicate::And {
            predicates: vec![selected, ItemPredicate::default()]
        }));
        f.target_predicate(&presets::property("test:snapshot", "fixed"));
        assert!(!f.related_titles && !f.reads_work_titles);
        f.target_predicate(&ItemPredicate::Title {
            value: "match".into(),
            prefix: false,
        });
        assert!(f.related_titles && !f.reads_work_titles);
        f.node(&Node {
            id: "adaptive".into(),
            operation: Operation::Adaptive {
                threshold: 10,
                count_unit: ResultUnit::Work,
                flat: Box::new(presets::date_type().tree),
                split: Box::new(presets::native().tree),
            },
        });
        f.name(&NameTemplate {
            tokens: vec![NameToken::Creator],
            separator: " ".into(),
        });
        assert!(f.has_adaptive && f.reads_files && f.related_titles);
        for relation in [
            presets::ARTIFACT_RELATION,
            presets::FILE_RELATION,
            crate::library::catalog::AUTHORED_RELATION,
        ] {
            assert!(f.relations.contains(relation));
        }
        for property in read::HYDRATION_PATHS {
            assert!(f.properties.contains(property));
        }
    }

    fn source_tree_plan(query_predicate: ItemPredicate, steps: Vec<DateRelationStep>) -> ViewPlan {
        let query = QueryRef {
            id: "sources".into(),
            version: 1,
        };
        let registry = QueryRegistry::new(vec![QuerySpec {
            identity: query.clone(),
            scope: ItemQueryScope::All,
            predicate: query_predicate.into(),
            result_unit: ResultUnit::Work,
        }])
        .unwrap();
        let definition = ViewDefinition {
            identity: ViewRef {
                id: "sources".into(),
                version: 1,
            },
            query,
            unit: DateUnitSelector::Identity,
            dates: DatePolicy {
                fields: vec![presets::field(
                    crate::library::catalog::facts::TimeField::Published,
                    DateSourceSelector::Unit,
                )],
                reduce: DateSourceReduce::Earliest,
                group_tz: DateTimeZone::Fixed { seconds: 0 },
            },
            minimum_date: None,
            order: vec![ItemQueryOrder::Title {
                direction: ItemSortDirection::Asc,
            }],
            providers: vec![],
            tree: Node {
                id: "root".into(),
                operation: Operation::PreserveSourceTree {
                    source: SourceTree {
                        source: steps,
                        namespace_relation: "test:namespace".into(),
                        path_relation: "test:path".into(),
                        file_relation: "test:blob".into(),
                        path: vec![crate::library::catalog::facts::SOURCE_REL_PATH.into()],
                        component_path: vec![
                            crate::library::catalog::facts::SOURCE_DIR_COMPONENTS.into(),
                        ],
                        max_depth: 64,
                    },
                    name: NameTemplate {
                        tokens: vec![NameToken::OriginalName],
                        separator: " ".into(),
                    },
                },
            },
        };
        let state = read::ViewReadState {
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "footprint".into(),
            },
            version: ItemReadVersion {
                epoch: "epoch-1".into(),
                change_head: 1,
            },
        };
        ViewPlan::from_read_state(definition, &registry, &state).unwrap()
    }

    fn source_step(relation: &str, target_predicate: ItemPredicate) -> DateRelationStep {
        DateRelationStep {
            relation: relation.into(),
            direction: ItemRelationDirection::Outgoing,
            edge_predicate: ItemEdgePredicate::default(),
            target_predicate,
        }
    }

    #[test]
    fn changed_source_directories_requires_local_anchors_and_local_source_steps() {
        let local_query = ItemPredicate::from(ItemFilter {
            types: vec![crate::library::catalog::WORK_TYPE.into()],
            properties: vec![],
        });
        let sample_paths = vec![("ns-1".to_owned(), "dir/file.bin".to_owned())];

        let local_plan = source_tree_plan(
            local_query.clone(),
            vec![source_step(
                "test:source",
                ItemPredicate::from(ItemFilter {
                    types: vec!["test:source-item".into()],
                    properties: vec![],
                }),
            )],
        );
        assert!(local_plan.has_local_source_tree());
        let dirty = local_plan
            .changed_source_directories(&local_plan.root, sample_paths.clone())
            .unwrap();
        assert_eq!(dirty.len(), 3);

        let non_local_predicates = [
            ItemPredicate::Exists {
                relation: "test:source".into(),
                direction: ItemRelationDirection::Outgoing,
                edge_predicate: ItemEdgePredicate::default(),
                target_predicate: Box::new(ItemPredicate::default()),
            },
            ItemPredicate::Not {
                predicate: Box::new(ItemPredicate::Exists {
                    relation: "test:source".into(),
                    direction: ItemRelationDirection::Outgoing,
                    edge_predicate: ItemEdgePredicate::default(),
                    target_predicate: Box::new(ItemPredicate::default()),
                }),
            },
            ItemPredicate::Relation {
                filter: ItemRelationFilter {
                    relation: "test:tag".into(),
                    direction: ItemRelationDirection::Outgoing,
                    targets: vec!["target-1".into()],
                    mode: ItemRelationMatch::Any,
                    edge_predicate: ItemEdgePredicate::default(),
                },
            },
            ItemPredicate::Scope {
                scope: ItemQueryScope::Roots {
                    relation: "test:parent".into(),
                },
            },
            ItemPredicate::ScopeEdge {
                predicate: ItemEdgePredicate::PropertyState {
                    property: "test:flag".into(),
                    state: ItemPropertyState::Present,
                },
            },
        ];

        for predicate in non_local_predicates {
            let single = source_tree_plan(
                local_query.clone(),
                vec![source_step("test:source", predicate.clone())],
            );
            assert!(!single.has_local_source_tree());
            assert!(
                single
                    .changed_source_directories(&single.root, sample_paths.clone())
                    .is_none()
            );

            let multi = source_tree_plan(
                local_query.clone(),
                vec![
                    source_step("test:mid", predicate),
                    source_step("test:source", ItemPredicate::default()),
                ],
            );
            assert!(!multi.has_local_source_tree());
            assert!(
                multi
                    .changed_source_directories(&multi.root, sample_paths.clone())
                    .is_none()
            );
        }

        let non_local_anchor = source_tree_plan(
            ItemPredicate::Exists {
                relation: "test:gate".into(),
                direction: ItemRelationDirection::Outgoing,
                edge_predicate: ItemEdgePredicate::default(),
                target_predicate: Box::new(ItemPredicate::default()),
            },
            vec![source_step("test:source", ItemPredicate::default())],
        );
        assert!(!non_local_anchor.has_local_source_tree());
        assert!(
            non_local_anchor
                .changed_source_directories(&non_local_anchor.root, sample_paths)
                .is_none()
        );
    }
}
