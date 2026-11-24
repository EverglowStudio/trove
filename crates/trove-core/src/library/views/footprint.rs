//! Storage facts consumed by an immutable compiled view. Unknown or indirect
//! ownership stays conservative. A mounted child retains its ancestor filters.
use super::{
    names::{NameTemplate, NameToken},
    *,
};
use std::collections::BTreeSet;
use weft_core::{ConnectError, items::*};

#[derive(Debug, Default)]
pub struct ViewFootprint {
    pub reads_all_items: bool,
    pub types: BTreeSet<String>,
    pub relations: BTreeSet<String>,
    pub properties: BTreeSet<String>,
    pub item_ids: BTreeSet<String>,
    pub reads_work_titles: bool,
    pub reads_namespace_titles: bool,
    pub reads_files: bool,
    pub has_adaptive: bool,
    pub source_tree: Option<SourceTree>,
    /// A Ref property can point at an owner without any incident Edge.
    pub indirect_owners: bool,
    pub related_titles: bool,
}

impl ViewFootprint {
    pub fn of(plan: &ViewPlan, root: &DirectoryKey) -> Result<Self, ConnectError> {
        plan.node(root)?;
        let mut f = Self::default();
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
    fn path(&mut self, path: &[String]) {
        if let Some(key) = path.first() {
            self.properties.insert(key.clone());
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
                self.properties.insert(property.clone());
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
                self.properties.insert(property.clone());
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
        }
    }
    fn name(&mut self, name: &NameTemplate) {
        // Even a literal name goes through typed fact hydration and validation.
        self.properties
            .extend(read::HYDRATION_PATHS.into_iter().map(str::to_owned));
        for token in &name.tokens {
            match token {
                NameToken::Title => self.reads_work_titles = true,
                NameToken::Creator => {
                    self.grouping(&presets::creator_group("creator"));
                }
                NameToken::FileHash => self.reads_files = true,
                NameToken::Literal { .. }
                | NameToken::ProviderCode
                | NameToken::SourceLabel
                | NameToken::Publication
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
                self.orders(&policy.order);
                self.reads_files = true;
            }
            Operation::Representations { policy, name } => {
                self.name(name);
                self.relations.insert(policy.relation.clone());
                self.orders(&policy.order);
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
            Operation::Occurrences { name } => {
                self.name(name);
                self.reads_files = true;
            }
        }
    }
}

impl ViewPlan {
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
    pub fn changed_source_directories(
        &self,
        root: &DirectoryKey,
        paths: Vec<(String, String)>,
    ) -> Option<Vec<DirectoryKey>> {
        if root != &self.root {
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
}
