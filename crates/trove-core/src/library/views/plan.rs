use super::*;
use crate::library::{ItemPredicate, ItemQuery, ItemQueryScope, ItemSpaceState};
use std::collections::BTreeSet;
use weft_core::ConnectError;

/// Semantic version of the view renderer and dynamic naming rules.
/// Included in `ViewPlan::compiled_hash` so renderer upgrades trigger a clean
/// `publish_derived` generation swap without mutating CRDT items.
pub const RENDERER_VERSION: u32 = 2;

/// The UI and expected-directory producer consume this same immutable plan.
/// It owns no pool, watch task, filesystem entry, or unbounded result cache.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ViewPlan {
    pub definition: ViewDefinition,
    pub matching: CompiledQuery,
    pub generation: ViewGeneration,
    pub root: DirectoryKey,
}

impl ViewPlan {
    pub fn new(
        definition: ViewDefinition,
        registry: &QueryRegistry,
        state: &ItemSpaceState,
    ) -> Result<Self, ConnectError> {
        Self::from_read_state(
            definition,
            registry,
            &read::ViewReadState {
                space: state.key.clone(),
                version: weft_core::items::ItemReadVersion::from(state),
            },
        )
    }

    pub(crate) fn from_read_state(
        definition: ViewDefinition,
        registry: &QueryRegistry,
        state: &read::ViewReadState,
    ) -> Result<Self, ConnectError> {
        let matching = registry.compile(&definition.query)?;
        Self::from_compiled(definition, matching, state)
    }

    /// Bind an exact definition and expanded matching plan to one read version.
    /// No live registry, old head, or local projection identity is consulted.
    pub fn from_compiled(
        definition: ViewDefinition,
        matching: CompiledQuery,
        state: &read::ViewReadState,
    ) -> Result<Self, ConnectError> {
        let plan = Self::compiled_hash(&definition, &matching)?;
        let generation = ViewGeneration {
            epoch: state.version.epoch.clone(),
            change_head: state.version.change_head,
            plan,
        };
        let root = DirectoryKey {
            library: state.space.clone(),
            view: definition.identity.id.clone(),
            node: definition.tree.id.clone(),
            groups: Vec::new(),
        };
        Ok(Self {
            definition,
            matching,
            generation,
            root,
        })
    }

    pub fn check_generation(&self, state: &ItemSpaceState) -> Result<(), ConnectError> {
        self.check_read_state(&read::ViewReadState {
            space: state.key.clone(),
            version: weft_core::items::ItemReadVersion::from(state),
        })
    }

    /// Bind the saved definition to the version used for compilation.
    pub fn with_input_version(
        &self,
        space: &crate::library::ItemSpaceKey,
        version: &weft_core::items::ItemReadVersion,
    ) -> Result<Self, ConnectError> {
        self.validate_saved()?;
        version
            .validate()
            .map_err(|_| invalid("invalid input version"))?;
        if *space != self.root.library {
            return Err(invalid("input belongs to another view library"));
        }
        let mut rebound = self.clone();
        rebound.generation.epoch = version.epoch.clone();
        rebound.generation.change_head = version.change_head;
        Ok(rebound)
    }

    pub(crate) fn check_read_state(&self, state: &read::ViewReadState) -> Result<(), ConnectError> {
        if state.space != self.root.library
            || state.version.epoch != self.generation.epoch
            || state.version.change_head != self.generation.change_head
        {
            return Err(stale());
        }
        Ok(())
    }

    /// Revalidate a persisted bounded plan without consulting the live registry.
    pub(crate) fn validate_saved(&self) -> Result<(), ConnectError> {
        if self.generation.plan != Self::compiled_hash(&self.definition, &self.matching)?
            || self.root.view != self.definition.identity.id
            || self.root.node != self.definition.tree.id
            || !self.root.groups.is_empty()
        {
            return Err(invalid("invalid saved view plan"));
        }
        Ok(())
    }

    /// Shared validation/hash for live and saved plans. The hash
    /// covers only the exact program, independently of its input version.
    pub(crate) fn compiled_hash(
        definition: &ViewDefinition,
        matching: &CompiledQuery,
    ) -> Result<String, ConnectError> {
        validate(definition)?;
        matching.validate()?;
        // Validate the actual scope/predicate with Weft's static query rules.
        // Discard the normalized copy: the saved program and hash stay exact,
        // while indexed-path admission remains with storage at execution time.
        matching
            .query
            .normalized()
            .map_err(|_| invalid("invalid compiled matching query"))?;
        // Terminal steps are siblings of the anchor query. Validate each with
        // the same Exists wrapper used by Weft's selection step validation.
        for step in matching.binding.iter().chain(
            matching
                .occurrence
                .iter()
                .flat_map(|occurrence| [&occurrence.path, &occurrence.file]),
        ) {
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemPredicate::Exists {
                    relation: step.relation.clone(),
                    direction: step.direction,
                    edge_predicate: step.edge_predicate.clone(),
                    target_predicate: Box::new(step.target_predicate.clone()),
                },
                order: Vec::new(),
            }
            .normalized()
            .map_err(|_| invalid("invalid compiled matching step"))?;
        }
        validate_unit(&definition.tree, matching.result_unit)?;
        validate_binding(definition, matching)?;
        let mut references = BTreeSet::new();
        if !matching.references.contains(&definition.query)
            || matching.references.iter().any(|reference| {
                reference.id.is_empty()
                    || reference.id.len() > 128
                    || reference.id.contains('\0')
                    || reference.version == 0
                    || !references.insert(reference)
            })
        {
            return Err(invalid("invalid compiled query references"));
        }
        let mut canonical = definition.clone();
        canonical.providers.sort_by(|a, b| a.id.cmp(&b.id));
        let encoded = serde_json::to_vec(&(RENDERER_VERSION, &canonical, matching))
            .map_err(|_| invalid("view encoding"))?;
        if encoded.len() > 4 * 1024 * 1024 {
            return Err(invalid("view exceeds 4 MiB"));
        }
        Ok(blake3::hash(&encoded).to_hex().to_string())
    }

    pub fn node<'a>(&'a self, directory: &DirectoryKey) -> Result<&'a Node, ConnectError> {
        if directory.library != self.root.library
            || directory.view != self.root.view
            || directory.groups.len() > 256
        {
            return Err(invalid("directory belongs to another view"));
        }
        find_node(&self.definition.tree, &directory.node)
            .ok_or_else(|| invalid("unknown typed directory node"))
    }

    pub fn read_only(&self) -> Result<(), ConnectError> {
        Err(ConnectError::failed_precondition(
            "derived view namespaces are read-only",
        ))
    }

    /// Verify an affected mount boundary without expanding its children.
    /// Source paths keep one full position, not a quadratic list of prefixes.
    pub fn validate_descendant(
        &self,
        root: &DirectoryKey,
        child: &DirectoryKey,
    ) -> Result<(), ConnectError> {
        let root_node = self.node(root)?;
        self.node(child)?;
        if find_node(root_node, &child.node).is_none()
            || child.groups.len() < root.groups.len()
            || root.groups.iter().zip(&child.groups).any(|(a, b)| {
                if a == b {
                    return false;
                }
                match (&a.value, &b.value) {
                    (
                        GroupValue::SourcePath {
                            namespace: av,
                            components: ac,
                        },
                        GroupValue::SourcePath {
                            namespace: bv,
                            components: bc,
                        },
                    ) => a.node != b.node || av != bv || !bc.starts_with(ac),
                    (
                        GroupValue::LocationPath {
                            root_id: ar,
                            components: ac,
                        },
                        GroupValue::LocationPath {
                            root_id: br,
                            components: bc,
                        },
                    ) => a.node != b.node || ar != br || !bc.starts_with(ac),
                    _ => true,
                }
            })
        {
            return Err(invalid("directory is outside its publication boundary"));
        }
        Ok(())
    }

    pub(crate) fn selection_binding(&self) -> Result<Option<DateRelationStep>, ConnectError> {
        let Some(mut binding) = self.matching.binding.clone() else {
            return Ok(None);
        };
        let policy = direct_binding_policy(&self.definition.tree)?;
        let (leaf, _) = read::direct_binding_step(policy)?;
        binding.edge_predicate = crate::library::ItemEdgePredicate::And {
            predicates: vec![binding.edge_predicate, leaf.edge_predicate],
        };
        Ok(Some(binding))
    }
}

pub(crate) fn child_key(
    parent: &DirectoryKey,
    node: &Node,
    value: GroupValue,
    next: &Node,
) -> DirectoryKey {
    let next = group_next(next, &value);
    let mut groups = parent.groups.clone();
    if (matches!(&value, GroupValue::SourcePath { .. })
        && groups.last().is_some_and(|group| {
            group.node == node.id && matches!(&group.value, GroupValue::SourcePath { .. })
        }))
        || (matches!(&value, GroupValue::LocationPath { .. })
            && groups.last().is_some_and(|group| {
                group.node == node.id && matches!(&group.value, GroupValue::LocationPath { .. })
            }))
    {
        groups.pop();
    }
    groups.push(GroupBinding {
        node: node.id.clone(),
        value,
    });
    DirectoryKey {
        library: parent.library.clone(),
        view: parent.view.clone(),
        node: next.id.clone(),
        groups,
    }
}

/// Unknown has no year/month/day subdivisions. Its selected-member constraint
/// remains on the consumed calendar binding, while its visible directory opens
/// the first non-calendar operation. Key construction and resolution share this
/// traversal so an exact lookup cannot request Month(parent=Unknown).
pub(crate) fn group_next<'a>(mut next: &'a Node, value: &GroupValue) -> &'a Node {
    if matches!(
        value,
        GroupValue::Date {
            key: DateGroupKey::Unknown
        }
    ) {
        while let Operation::Group {
            key: Grouping::Calendar { .. },
            next: child,
            ..
        }
        | Operation::OptionalLevel {
            key: Grouping::Calendar { .. },
            next: child,
        } = &next.operation
        {
            next = child;
        }
    }
    next
}

pub(crate) fn predicate_and(left: ItemPredicate, right: ItemPredicate) -> ItemPredicate {
    let mut predicates = Vec::new();
    for predicate in [left, right] {
        match predicate {
            ItemPredicate::And {
                predicates: children,
            } => predicates.extend(children),
            other => predicates.push(other),
        }
    }
    ItemPredicate::And { predicates }
}

pub(crate) fn predicate_or(mut predicates: Vec<ItemPredicate>) -> ItemPredicate {
    if predicates.len() == 1 {
        return predicates.remove(0);
    }
    ItemPredicate::Or { predicates }
}

pub fn split_group(count: u64, threshold: u32) -> bool {
    count > u64::from(threshold)
}

fn validate(view: &ViewDefinition) -> Result<(), ConnectError> {
    if view.identity.id.is_empty()
        || view.identity.id.len() > 128
        || view.identity.id.contains('\0')
        || view.identity.version == 0
        || view.order.len() > 4
        || view.dates.fields.is_empty()
        || view.dates.fields.len() > 8
    {
        return Err(invalid("invalid view definition"));
    }
    presets::validate_provider_specs(&view.providers)?;
    let mut ids = BTreeSet::new();
    validate_node(&view.tree, 1, &mut ids)?;
    if let Some(minimum) = &view.minimum_date
        && !matches!(minimum.day, DateGroupKey::Day { .. })
    {
        return Err(invalid("minimum date requires an explicit civil day"));
    }
    Ok(())
}

fn validate_node(
    node: &Node,
    depth: usize,
    ids: &mut BTreeSet<String>,
) -> Result<(), ConnectError> {
    if depth > 16
        || ids.len() >= 256
        || node.id.is_empty()
        || node.id.len() > 128
        || node.id.contains('\0')
        || !ids.insert(node.id.clone())
    {
        return Err(invalid(
            "invalid/duplicate view node or tree budget exceeded",
        ));
    }
    match &node.operation {
        Operation::Branch { branches, .. } => {
            let mut branch_ids = BTreeSet::new();
            if branches.is_empty() || branches.len() > presets::MAX_MANIFEST_PROVIDERS + 1 {
                return Err(invalid("branch budget exceeded"));
            }
            for branch in branches {
                if branch.id.is_empty()
                    || branch.date_sources.len() > 4
                    || !branch_ids.insert(&branch.id)
                    || branch.label.is_empty()
                    || branch.label.len() > 255
                    || branch.label.contains(['/', '\0'])
                    || branch.label == "."
                    || branch.label == ".."
                {
                    return Err(invalid("invalid branch identity/label"));
                }
                validate_node(&branch.next, depth + 1, ids)?;
            }
        }
        Operation::Group { key, next, .. } | Operation::OptionalLevel { key, next } => {
            match key {
                Grouping::Calendar { .. } => {}
                Grouping::Property { path, .. } if !path.is_empty() && path.len() <= 32 => {}
                Grouping::Relation { steps } if !steps.is_empty() && steps.len() <= 4 => {}
                Grouping::NamedRelation { steps, name }
                    if !steps.is_empty() && steps.len() <= 4 =>
                {
                    super::readable_names::validate_template(name)?;
                    name.render(&names::NameFacts::default())?;
                }
                _ => return Err(invalid("invalid group selector")),
            }
            validate_node(next, depth + 1, ids)?;
        }
        Operation::Adaptive {
            threshold,
            flat,
            split,
            ..
        } => {
            if *threshold == 0 || *threshold > 100_000 {
                return Err(invalid("invalid adaptive threshold"));
            }
            validate_node(flat, depth + 1, ids)?;
            validate_node(split, depth + 1, ids)?;
        }
        Operation::Members { name, open } => {
            name.render(&names::NameFacts::default())?;
            if let MemberOpen::Directory { next } = open {
                super::readable_names::validate_template(name)?;
                validate_node(next, depth + 1, ids)?;
            }
        }
        Operation::ExpandWork { policy, name } => {
            if policy.artifacts.is_empty()
                || policy.files.is_empty()
                || policy.roles.is_empty()
                || policy.roles.len() > 16
                || policy.order.len() > 4
            {
                return Err(invalid("invalid representation policy"));
            }
            name.render(&names::NameFacts::default())?;
        }
        Operation::Representations { policy, name } => {
            let (relation, roles, order) = policy.parts();
            if relation.is_empty() || roles.is_empty() || roles.len() > 16 || order.len() > 4 {
                return Err(invalid("invalid binding policy"));
            }
            name.render(&names::NameFacts::default())?;
        }
        Operation::PreserveSourceTree { source, name } => {
            if source.max_depth == 0
                || source.max_depth > 256
                || source.source.is_empty()
                || source.source.len() > 3
                || source.namespace_relation.is_empty()
                || source.path_relation.is_empty()
                || source.file_relation.is_empty()
                || source.path.is_empty()
                || source.path.len() > 32
                || source.component_path.is_empty()
                || source.component_path.len() > 32
            {
                return Err(invalid("invalid source tree selector"));
            }
            name.render(&names::NameFacts::default())?;
        }
        Operation::LocationTree { tree, name } => {
            if tree.max_depth == 0
                || tree.max_depth > 256
                || tree.location.is_empty()
                || tree.location.len() > 3
                || tree.file_relation.is_empty()
                || tree.roles.is_empty()
                || tree.roles.len() > 16
                || tree.parent_dir_path.is_empty()
                || tree.parent_dir_path.len() > 32
                || tree.rel_path.is_empty()
                || tree.rel_path.len() > 32
                || tree.root_id_path.len() > 32
            {
                return Err(invalid("invalid location tree selector"));
            }
            name.render(&names::NameFacts::default())?;
        }
        Operation::Occurrences { name } => {
            name.render(&names::NameFacts::default())?;
        }
    }
    Ok(())
}

fn validate_binding(view: &ViewDefinition, query: &CompiledQuery) -> Result<(), ConnectError> {
    if query.result_unit == ResultUnit::Occurrence {
        if query.occurrence.is_none()
            || query.binding.is_some()
            || view.unit != DateUnitSelector::Identity
        {
            return Err(invalid(
                "occurrence requires explicit Source anchors and path/file steps",
            ));
        }
        return validate_occurrence_tree(&view.tree);
    }
    if query.occurrence.is_some() {
        return Err(invalid("occurrence path on a different result unit"));
    }
    if query.result_unit != ResultUnit::Representation {
        if query.binding.is_some() {
            return Err(invalid("Item selection contains a terminal binding"));
        }
        return Ok(());
    }
    let Some(binding) = &query.binding else {
        return Err(invalid("representation query has no binding"));
    };
    let policy = direct_binding_policy(&view.tree)?;
    if view.unit != DateUnitSelector::Identity {
        return Err(invalid(
            "direct representation anchors require Identity units",
        ));
    }
    if policy.parts().0 != binding.relation {
        return Err(invalid("view policy differs from matched binding relation"));
    }
    Ok(())
}

fn validate_occurrence_tree(node: &Node) -> Result<(), ConnectError> {
    match &node.operation {
        Operation::Occurrences { .. } => Ok(()),
        Operation::Group { next, .. } | Operation::OptionalLevel { next, .. } => {
            validate_occurrence_tree(next)
        }
        Operation::Adaptive { flat, split, .. } => {
            validate_occurrence_tree(flat)?;
            validate_occurrence_tree(split)
        }
        Operation::Branch { branches, .. } => {
            for branch in branches {
                validate_occurrence_tree(&branch.next)?;
            }
            Ok(())
        }
        _ => Err(invalid(
            "occurrence leaves require Source-anchored pair members",
        )),
    }
}

fn direct_binding_policy(node: &Node) -> Result<&BindingPolicy, ConnectError> {
    match &node.operation {
        Operation::Representations { policy, .. } => Ok(policy),
        Operation::Group { next, .. } | Operation::OptionalLevel { next, .. } => {
            direct_binding_policy(next)
        }
        Operation::Adaptive { flat, split, .. } => {
            let policy = direct_binding_policy(flat)?;
            if policy != direct_binding_policy(split)? {
                return Err(invalid("composite layouts must keep one binding policy"));
            }
            Ok(policy)
        }
        Operation::Branch { branches, .. } => {
            let first = branches
                .first()
                .ok_or_else(|| invalid("empty composite branches"))?;
            let policy = direct_binding_policy(&first.next)?;
            for branch in &branches[1..] {
                if policy != direct_binding_policy(&branch.next)? {
                    return Err(invalid("composite layouts must keep one binding policy"));
                }
            }
            Ok(policy)
        }
        _ => Err(invalid(
            "representation leaves require exact binding members",
        )),
    }
}

fn validate_unit(node: &Node, unit: ResultUnit) -> Result<(), ConnectError> {
    match &node.operation {
        Operation::Occurrences { .. } if unit != ResultUnit::Occurrence => {
            return Err(invalid(
                "Occurrences requires a Source-anchored pair selection",
            ));
        }
        Operation::ExpandWork { .. } if unit != ResultUnit::Work => {
            return Err(invalid("ExpandWork requires a Work selection"));
        }
        Operation::Representations { .. }
            if !matches!(unit, ResultUnit::Artifact | ResultUnit::Representation) =>
        {
            return Err(invalid("Representations requires an Artifact selection"));
        }
        Operation::Branch { branches, .. } => {
            for branch in branches {
                validate_unit(&branch.next, unit)?;
            }
        }
        Operation::Group { next, .. } | Operation::OptionalLevel { next, .. } => {
            validate_unit(next, unit)?
        }
        Operation::Adaptive {
            count_unit,
            flat,
            split,
            ..
        } => {
            if *count_unit != unit {
                return Err(invalid("adaptive count unit differs from selected unit"));
            }
            validate_unit(flat, unit)?;
            validate_unit(split, unit)?;
        }
        Operation::Members {
            open: MemberOpen::Directory { next },
            ..
        } => validate_unit(next, unit)?,
        _ => {}
    }
    Ok(())
}

pub(crate) fn find_node<'a>(node: &'a Node, id: &str) -> Option<&'a Node> {
    if node.id == id {
        return Some(node);
    }
    match &node.operation {
        Operation::Branch { branches, .. } => branches.iter().find_map(|b| find_node(&b.next, id)),
        Operation::Group { next, .. } | Operation::OptionalLevel { next, .. } => {
            find_node(next, id)
        }
        Operation::Adaptive { flat, split, .. } => {
            find_node(flat, id).or_else(|| find_node(split, id))
        }
        Operation::Members {
            open: MemberOpen::Directory { next },
            ..
        } => find_node(next, id),
        _ => None,
    }
}

pub(crate) fn stale() -> ConnectError {
    ConnectError::aborted("stale view generation; restart directory")
}
pub(crate) fn invalid(message: &'static str) -> ConnectError {
    ConnectError::invalid_argument(message)
}

/// Validate before decoding or allocating an opaque backend cursor.
pub(crate) fn page_limit(after: &str, limit: u32) -> Result<(), ConnectError> {
    if !(1..=128).contains(&limit) || after.len() > 4096 {
        return Err(invalid("view page budget exceeded"));
    }
    Ok(())
}
