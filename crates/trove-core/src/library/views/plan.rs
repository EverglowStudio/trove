use super::*;
use crate::library::{
    ItemFilter, ItemPredicate, ItemPropertyFilter, ItemPropertyOperator, ItemPropertyState,
    ItemQuery, ItemQueryScope, ItemScalar, ItemSpaceState,
    catalog::{
        CONFIRMED_PROPERTY, EXTERNAL_ID_PROPERTY, RELATION_KIND_PROPERTY, ROLE_PROPERTY,
        SOURCE_PROPERTY,
        facts::{
            BODY_FORMAT_PROPERTY, DISPLAY_UNIT_REF, DURATION_MS, HEIGHT, IS_PAID, IS_PREFERRED,
            MEDIA_ANALYSIS_VERSION, MEDIA_ANALYZED_HASH, MEDIA_BITRATE_BPS, MEDIA_CLARITY_FLAGS,
            MEDIA_CLARITY_GRADE, MEDIA_CLARITY_SCORE, MEDIA_CODEC, MEDIA_EFFECTIVE_RESOLUTION,
            MEDIA_FP_ALGO, MEDIA_FP_DIGEST, MEDIA_FPS_MILLI, MEDIA_KIND, MEDIA_MIME, MEDIA_PDQ_HEX,
            MEDIA_ROLE, PAGE_ORDINAL, PROVIDER_TAG_KEY, PROVIDER_TAG_REF, RATING100,
            SIM_ALGO_VERSION, SIM_CLARITY_GRADE, SIM_CLARITY_SCORE, SIM_CLUSTER_KEY,
            SIM_CLUSTER_NUM, SIM_EFFECTIVE_RESOLUTION, SIM_MATCH_NOTE, SIM_MEDIA_KIND,
            SIM_MEMBER_COUNT, SIM_OVERLAP_MS, SIM_RANK, SIM_RECLAIMABLE_BYTES, SIM_SAVINGS_BAND,
            SIM_SIMILARITY_BPS, SIM_SORT_ORDINAL, SIM_TIER, SOURCE_HOST, SOURCE_KEY,
            SOURCE_PARENT_DIR, SOURCE_PROVIDER, SOURCE_REL_PATH, SOURCE_ROOT_ID, SOURCE_URL,
            SUMMARY_PROPERTY, TAG_SCOPE_REF, TimeField, USER_NOTE_PROPERTY, VARIANT_KEY,
            VISIBILITY, WIDTH,
        },
    },
};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::ConnectError;

/// Semantic version of the view renderer and dynamic naming rules.
/// Included in `ViewPlan::compiled_hash` and `PlanDigestInputs` so renderer
/// upgrades trigger a clean `publish_derived` generation swap without mutating
/// CRDT items.
pub const RENDERER_VERSION: u32 = 4;

const PLAN_DIGEST_CONTEXT: &str = "weft.mount.derived.plan-digest.v1";
const PLAN_INTERNAL_FORMAT: u32 = 1;
const PLAN_INTERNAL_ROOT: &[u8] = b"trove:plan";
const MAX_RUNTIME_COMPONENTS: usize = 256;
const MAX_RUNTIME_COMPONENT_ID_BYTES: usize = 256;
const MAX_DERIVED_KEY_BYTES: usize = 16 * 1024;
const MAX_DERIVED_PLAN_BYTES: usize = 4 * 1024 * 1024;

/// Frozen, canonical digest inputs for one compiled `ViewPlan`.
///
/// Feeding these fields into `weft_mount_catalog::compute_derived_plan_digest`
/// (or calling `ViewPlan::derived_plan_digest`) produces an identical,
/// provider-order-independent 64-hex-char blake3 digest across peers on reopen,
/// binding template, user overrides, runtime plugin manifest rules, and
/// `RENDERER_VERSION` with zero CRDT writes when runtime manifests update.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlanDigestInputs {
    pub definition_bytes: Vec<u8>,
    pub renderer_version: String,
    pub runtime_components: Vec<(String, Vec<u8>)>,
}

impl PlanDigestInputs {
    pub fn component_refs(&self) -> Vec<(&str, &[u8])> {
        self.runtime_components
            .iter()
            .map(|(id, bytes)| (id.as_str(), bytes.as_slice()))
            .collect()
    }
}

/// Format the canonical renderer version token bound into derived plan digests.
pub fn renderer_version_tag() -> String {
    format!("trove-views-v{RENDERER_VERSION}")
}

impl ViewDefinition {
    pub(super) fn uses_clean_names(&self) -> bool {
        !matches!(
            &self.tree.operation,
            Operation::Members {
                name,
                open: MemberOpen::File,
            } if name.tokens.as_slice() == [names::NameToken::FileHash]
        )
    }
}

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

    /// Cryptographically verify whether a persisted pre-upgrade `ViewPlan`
    /// (whose compiled preset tree predates the current binary and therefore
    /// fails strict `validate_saved`) matches the legacy built-in preset hash
    /// formula (without `definition.tree`) on both `generation.plan` and
    /// `expected_digest`. Inline views and tampered bytes always return `None`.
    pub fn legacy_preset_kind_for_migration(
        &self,
        format: u32,
        root: &DirectoryKey,
        expected_digest: &str,
    ) -> Option<saved::SavedPresetKind> {
        if self.root.view != self.definition.identity.id
            || self.root.node != self.definition.tree.id
            || !self.root.groups.is_empty()
            || self.node(root).is_err()
            || validate(&self.definition).is_err()
            || self.matching.validate().is_err()
        {
            return None;
        }
        let root_key = serde_json::to_vec(root).ok()?;
        if root_key.is_empty() || root_key.len() > MAX_DERIVED_KEY_BYTES {
            return None;
        }
        let mut sorted_providers = self.definition.providers.clone();
        sorted_providers.sort_by(|a, b| a.id.cmp(&b.id));
        let mut runtime_components = Vec::with_capacity(sorted_providers.len());
        for spec in &sorted_providers {
            let id = format!("provider:{}", spec.id);
            let bytes = serde_json::to_vec(spec).ok()?;
            runtime_components.push((id, bytes));
        }
        let renderer_version = renderer_version_tag();
        for kind in [
            saved::SavedPresetKind::Native,
            saved::SavedPresetKind::DateType,
        ] {
            let definition_bytes = serde_json::to_vec(&(
                "preset",
                kind,
                &self.definition.identity,
                &self.definition.query,
                &self.definition.unit,
                &self.definition.dates,
                &self.definition.minimum_date,
                &self.definition.order,
                &self.matching,
            ))
            .ok()?;
            if definition_bytes.len() > MAX_DERIVED_PLAN_BYTES {
                continue;
            }
            let inputs = PlanDigestInputs {
                definition_bytes,
                renderer_version: renderer_version.clone(),
                runtime_components: runtime_components.clone(),
            };
            let legacy_plan_hash =
                compute_derived_plan_digest_raw(PLAN_INTERNAL_FORMAT, PLAN_INTERNAL_ROOT, &inputs)
                    .ok()?;
            let legacy_digest = compute_derived_plan_digest_raw(format, &root_key, &inputs).ok()?;
            if self.generation.plan == legacy_plan_hash && expected_digest == legacy_digest {
                return Some(kind);
            }
        }
        None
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

    /// Freeze this plan's template, user overrides, expanded matching query,
    /// `RENDERER_VERSION`, and order-independent runtime plugin manifest rules
    /// into canonical inputs compatible with
    /// `weft_mount_catalog::compute_derived_plan_digest`.
    pub fn digest_inputs(&self) -> Result<PlanDigestInputs, ConnectError> {
        Self::digest_inputs_for(&self.definition, &self.matching)
    }

    /// Compute the deterministic 64-hex-char `DerivedPlan::digest` matching
    /// `weft_mount_catalog::compute_derived_plan_digest(format, root, ...)`
    /// byte-for-byte across peers without requiring CRDT writes on manifest updates.
    pub fn derived_plan_digest(
        &self,
        format: u32,
        root: &DirectoryKey,
    ) -> Result<String, ConnectError> {
        self.node(root)?;
        let root_key = serde_json::to_vec(root).map_err(|_| invalid("directory key encoding"))?;
        if root_key.is_empty() || root_key.len() > MAX_DERIVED_KEY_BYTES {
            return Err(invalid("directory key exceeds derived digest budget"));
        }
        let inputs = self.digest_inputs()?;
        compute_derived_plan_digest_raw(format, &root_key, &inputs)
    }

    pub(crate) fn digest_inputs_for(
        definition: &ViewDefinition,
        matching: &CompiledQuery,
    ) -> Result<PlanDigestInputs, ConnectError> {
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

        // Freeze template (including the canonical provider-id-sorted preset tree
        // so built-in preset layout upgrades automatically produce a distinct
        // digest even when runtime manifests stay unchanged) plus persisted user
        // overrides, and emit every active provider rule as an order-independent
        // runtime component.
        let definition_bytes = if let Some(preset_kind) = detect_preset_kind(definition) {
            serde_json::to_vec(&(
                "preset",
                preset_kind,
                &definition.identity,
                &definition.query,
                &definition.unit,
                &definition.dates,
                &definition.minimum_date,
                &definition.order,
                &definition.tree,
                matching,
            ))
            .map_err(|_| invalid("view encoding"))?
        } else {
            let mut stripped = definition.clone();
            stripped.providers.clear();
            serde_json::to_vec(&("inline", &stripped, matching))
                .map_err(|_| invalid("view encoding"))?
        };
        if definition_bytes.len() > MAX_DERIVED_PLAN_BYTES {
            return Err(invalid("view exceeds 4 MiB"));
        }

        let mut sorted_providers = definition.providers.clone();
        sorted_providers.sort_by(|a, b| a.id.cmp(&b.id));
        let mut runtime_components = Vec::with_capacity(sorted_providers.len() + 1);
        // Publish a fresh generation for clean names without invalidating the
        // pure FileHash view or changing the saved program or directory keys.
        if definition.uses_clean_names() {
            let budgets = (
                date_layout::DATE_LEAF_BUDGET_BYTES,
                date_layout::DATE_FINAL_NAME_BUDGET_BYTES,
            );
            runtime_components.push((
                "names:utf8-nfc-nfd".into(),
                serde_json::to_vec(&budgets).map_err(|_| invalid("name budget encoding"))?,
            ));
        }
        for spec in &sorted_providers {
            let id = format!("provider:{}", spec.id);
            let bytes = serde_json::to_vec(spec).map_err(|_| invalid("provider rule encoding"))?;
            runtime_components.push((id, bytes));
        }

        Ok(PlanDigestInputs {
            definition_bytes,
            renderer_version: renderer_version_tag(),
            runtime_components,
        })
    }

    /// Shared validation/hash for live and saved plans. The hash
    /// covers the exact template, user overrides, runtime plugin manifest
    /// rules, and `RENDERER_VERSION` independently of input version or plugin
    /// load order.
    pub(crate) fn compiled_hash(
        definition: &ViewDefinition,
        matching: &CompiledQuery,
    ) -> Result<String, ConnectError> {
        let inputs = Self::digest_inputs_for(definition, matching)?;
        compute_derived_plan_digest_raw(PLAN_INTERNAL_FORMAT, PLAN_INTERNAL_ROOT, &inputs)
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

pub const MAX_CLUSTER_BUCKET_SIZE: u32 = 1000;
pub const SIMILAR_MEDIA_BUCKET_SIZE: u32 = 100;

/// Parse a canonical similarity cluster key (`"G00001"` -> `Some(1)`).
/// Requires a `'G'` prefix followed by one or more ASCII digits representing an
/// integer `>= 1`.
pub fn parse_cluster_key_num(key: &str) -> Option<u64> {
    let digits = key.strip_prefix('G')?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let num: u64 = digits.parse().ok()?;
    (num >= 1).then_some(num)
}

fn cluster_key_digit_width(max_num: u64) -> usize {
    if max_num <= 99_999 {
        return 5;
    }
    let mut width = 0usize;
    let mut n = max_num;
    while n > 0 {
        width += 1;
        n /= 10;
    }
    width.max(5)
}

/// Compute the inclusive aligned bucket range `(start, end)` containing
/// `cluster_num` for `bucket_size`, clamping the final partial signed-integer
/// bucket's upper bound to `i64::MAX as u64`.
pub(crate) fn cluster_bucket_range(cluster_num: u64, bucket_size: u32) -> (u64, u64) {
    let size = u64::from(bucket_size.max(1));
    let num = cluster_num.clamp(1, i64::MAX as u64);
    let bucket_index = (num - 1) / size;
    let start = bucket_index.saturating_mul(size).saturating_add(1);
    let end = start.saturating_add(size - 1).min(i64::MAX as u64);
    (start, end)
}

/// Format the aligned cluster bucket range label containing `cluster_num` for
/// `bucket_size` (`"G00001-G00100"`, `"G00101-G00200"`, `"G100001-G100100"`).
/// The final bucket containing `i64::MAX` clamps its upper bound to `i64::MAX`.
pub fn cluster_bucket_label(cluster_num: u64, bucket_size: u32) -> String {
    let (start, end) = cluster_bucket_range(cluster_num, bucket_size);
    let width = cluster_key_digit_width(end);
    format!("G{start:0width$}-G{end:0width$}")
}

/// Validate a canonical aligned cluster bucket label for `bucket_size` and
/// return its inclusive numeric bounds `(start, end)`.
/// Accepts the partial final signed-integer bucket whose `end == i64::MAX as u64`.
pub(crate) fn parse_cluster_bucket_range(label: &str, bucket_size: u32) -> Option<(u64, u64)> {
    if !(1..=MAX_CLUSTER_BUCKET_SIZE).contains(&bucket_size) {
        return None;
    }
    let (lo_str, hi_str) = label.split_once('-')?;
    let start = parse_cluster_key_num(lo_str)?;
    let end = parse_cluster_key_num(hi_str)?;
    if start > i64::MAX as u64 || end > i64::MAX as u64 {
        return None;
    }
    let size = u64::from(bucket_size);
    if (start - 1) % size != 0 {
        return None;
    }
    let expected_end = start.saturating_add(size - 1).min(i64::MAX as u64);
    if end != expected_end {
        return None;
    }
    if label != cluster_bucket_label(start, bucket_size) {
        return None;
    }
    Some((start, end))
}

/// Validate a canonical aligned cluster bucket label (`"G00001-G00100"`) for
/// `bucket_size` and return the inclusive canonical cluster key bounds
/// `("G00001", "G00100")`.
pub fn parse_cluster_bucket_bounds(label: &str, bucket_size: u32) -> Option<(String, String)> {
    let (start, end) = parse_cluster_bucket_range(label, bucket_size)?;
    Some((format!("G{start:05}"), format!("G{end:05}")))
}

fn property_int_bound(
    key_path: &[String],
    operator: ItemPropertyOperator,
    value: i64,
) -> ItemPredicate {
    ItemFilter {
        types: Vec::new(),
        properties: vec![ItemPropertyFilter {
            path: key_path.to_vec(),
            operator,
            value: ItemScalar::Integer(value),
        }],
    }
    .into()
}

/// Build an exact indexed integer range predicate (`Gte(start) AND Lte(end)`)
/// on `key_path` (`trove:sim:cluster_num`).
pub(crate) fn cluster_bucket_predicate(key_path: &[String], start: u64, end: u64) -> ItemPredicate {
    predicate_and(
        property_int_bound(key_path, ItemPropertyOperator::Gte, start as i64),
        property_int_bound(key_path, ItemPropertyOperator::Lte, end as i64),
    )
}

/// Build a strict lower-bound integer predicate (`Gt(min_exclusive)`) on
/// `key_path` (`trove:sim:cluster_num`) for O(log N) bucket-by-bucket seeking.
pub(crate) fn cluster_bucket_gt_predicate(
    key_path: &[String],
    min_exclusive: u64,
) -> ItemPredicate {
    property_int_bound(key_path, ItemPropertyOperator::Gt, min_exclusive as i64)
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
        Operation::Branch {
            branches,
            directories,
        } => {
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
                    || (branch.omit_if_empty && !*directories)
                {
                    return Err(invalid("invalid branch identity/label"));
                }
                validate_node(&branch.next, depth + 1, ids)?;
            }
            validate_independent_branches(branches, *directories)?;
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
        Operation::ClusterBuckets {
            key_path,
            bucket_size,
            next,
        } => {
            if !(1..=MAX_CLUSTER_BUCKET_SIZE).contains(bucket_size)
                || key_path.is_empty()
                || key_path.len() > 32
                || key_path.iter().any(|segment| {
                    segment.is_empty() || segment.len() > 128 || segment.contains('\0')
                })
            {
                return Err(invalid("invalid cluster bucket selector"));
            }
            validate_node(next, depth + 1, ids)?;
        }
        Operation::ClusterMembers {
            relation,
            order_path,
        } => {
            if relation.is_empty()
                || relation.len() > 128
                || relation.contains('\0')
                || order_path.is_empty()
                || order_path.len() > 32
                || order_path.iter().any(|segment| {
                    segment.is_empty() || segment.len() > 128 || segment.contains('\0')
                })
            {
                return Err(invalid("invalid cluster member selector"));
            }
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
        Operation::ClusterBuckets { next, .. } => {
            if unit != ResultUnit::Cluster {
                return Err(invalid("ClusterBuckets requires a Cluster selection"));
            }
            validate_unit(next, unit)?;
        }
        Operation::ClusterMembers { .. } if unit != ResultUnit::Cluster => {
            return Err(invalid("ClusterMembers requires a Cluster selection"));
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
        Operation::Group { next, .. }
        | Operation::OptionalLevel { next, .. }
        | Operation::ClusterBuckets { next, .. } => find_node(next, id),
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

pub(crate) fn detect_preset_kind(definition: &ViewDefinition) -> Option<saved::SavedPresetKind> {
    // Only recognize definitions whose branch tree already matches the canonical
    // provider-id-sorted preset tree so one digest can never represent two
    // different branch listing or cursor orders.
    if definition.tree == presets::native_with_providers(&definition.providers).tree {
        return Some(saved::SavedPresetKind::Native);
    }
    if definition.tree == presets::date_type_with_providers(&definition.providers).tree {
        return Some(saved::SavedPresetKind::DateType);
    }
    None
}

fn compute_derived_plan_digest_raw(
    format: u32,
    root_key: &[u8],
    inputs: &PlanDigestInputs,
) -> Result<String, ConnectError> {
    if format == 0
        || root_key.is_empty()
        || root_key.len() > MAX_DERIVED_KEY_BYTES
        || inputs.definition_bytes.is_empty()
        || inputs.definition_bytes.len() > MAX_DERIVED_PLAN_BYTES
    {
        return Err(invalid("invalid derived plan digest inputs"));
    }
    if inputs.renderer_version.is_empty()
        || inputs.renderer_version.len() > MAX_RUNTIME_COMPONENT_ID_BYTES
        || inputs.renderer_version.contains('\0')
    {
        return Err(invalid("invalid derived plan renderer version"));
    }
    if inputs.runtime_components.len() > MAX_RUNTIME_COMPONENTS {
        return Err(invalid("derived plan runtime component budget exceeded"));
    }
    let mut canonical = BTreeMap::<&str, &[u8]>::new();
    for (id, bytes) in &inputs.runtime_components {
        if id.is_empty() || id.len() > MAX_RUNTIME_COMPONENT_ID_BYTES || id.contains('\0') {
            return Err(invalid("invalid derived plan runtime component id"));
        }
        if bytes.len() > MAX_DERIVED_PLAN_BYTES {
            return Err(invalid("derived plan runtime component exceeds 4 MiB"));
        }
        if let Some(existing) = canonical.insert(id.as_str(), bytes.as_slice())
            && existing != bytes.as_slice()
        {
            return Err(invalid("conflicting derived plan runtime component"));
        }
    }

    let mut hasher = blake3::Hasher::new_derive_key(PLAN_DIGEST_CONTEXT);
    hasher.update(&format.to_be_bytes());
    hasher.update(&(root_key.len() as u64).to_be_bytes());
    hasher.update(root_key);
    hasher.update(&(inputs.definition_bytes.len() as u64).to_be_bytes());
    hasher.update(&inputs.definition_bytes);
    hasher.update(&(inputs.renderer_version.len() as u64).to_be_bytes());
    hasher.update(inputs.renderer_version.as_bytes());
    hasher.update(&(canonical.len() as u64).to_be_bytes());
    for (id, bytes) in canonical {
        hasher.update(&(id.len() as u64).to_be_bytes());
        hasher.update(id.as_bytes());
        hasher.update(&(bytes.len() as u64).to_be_bytes());
        hasher.update(bytes);
    }
    Ok(hasher.finalize().to_hex().to_string())
}

const MAX_DISJOINT_DEPTH: usize = 16;

/// Enforce that every `Branch` with `independent: true` is provably mutually
/// exclusive with every earlier sibling branch, preventing duplicate/overlapping
/// directory entries when prior-branch negations are omitted at execution time.
fn validate_independent_branches(
    branches: &[Branch],
    directories: bool,
) -> Result<(), ConnectError> {
    let effective: Vec<ItemPredicate> = branches
        .iter()
        .map(|branch| effective_branch_predicate(branch, 0))
        .collect();
    for (index, branch) in branches.iter().enumerate() {
        if !branch.independent || index == 0 {
            continue;
        }
        for prior_index in 0..index {
            let disjoint = predicates_disjoint(&effective[prior_index], &effective[index], 0)
                || (!directories && branch_artifact_disjoint(&branches[prior_index], branch));
            if !disjoint {
                return Err(invalid(
                    "independent branch must be provably mutually exclusive with prior branches",
                ));
            }
        }
    }
    Ok(())
}

fn is_trivially_true(predicate: &ItemPredicate) -> bool {
    match predicate {
        ItemPredicate::And { predicates } => predicates.is_empty(),
        ItemPredicate::Filter { filter } => filter.types.is_empty() && filter.properties.is_empty(),
        _ => false,
    }
}

fn is_trivially_false(predicate: &ItemPredicate) -> bool {
    matches!(predicate, ItemPredicate::Or { predicates } if predicates.is_empty())
}

fn effective_branch_predicate(branch: &Branch, depth: usize) -> ItemPredicate {
    if depth >= MAX_DISJOINT_DEPTH {
        return branch.predicate.clone();
    }
    if let Operation::Branch { branches, .. } = &branch.next.operation
        && !branches.is_empty()
    {
        let child_union = predicate_or(
            branches
                .iter()
                .map(|child| effective_branch_predicate(child, depth + 1))
                .collect(),
        );
        if is_trivially_true(&branch.predicate) {
            return child_union;
        }
        return predicate_and(branch.predicate.clone(), child_union);
    }
    branch.predicate.clone()
}

fn is_single_valued_property(key: &str) -> bool {
    matches!(
        key,
        EXTERNAL_ID_PROPERTY
            | SOURCE_PROPERTY
            | CONFIRMED_PROPERTY
            | ROLE_PROPERTY
            | RELATION_KIND_PROPERTY
            | TAG_SCOPE_REF
            | PROVIDER_TAG_REF
            | PROVIDER_TAG_KEY
            | SOURCE_PROVIDER
            | SOURCE_KEY
            | SOURCE_URL
            | SOURCE_HOST
            | SOURCE_ROOT_ID
            | SOURCE_PARENT_DIR
            | SOURCE_REL_PATH
            | MEDIA_KIND
            | MEDIA_MIME
            | MEDIA_ROLE
            | DISPLAY_UNIT_REF
            | PAGE_ORDINAL
            | WIDTH
            | HEIGHT
            | DURATION_MS
            | RATING100
            | VARIANT_KEY
            | IS_PREFERRED
            | IS_PAID
            | VISIBILITY
            | SUMMARY_PROPERTY
            | BODY_FORMAT_PROPERTY
            | USER_NOTE_PROPERTY
            | MEDIA_ANALYZED_HASH
            | MEDIA_ANALYSIS_VERSION
            | MEDIA_FP_ALGO
            | MEDIA_FP_DIGEST
            | MEDIA_PDQ_HEX
            | MEDIA_CLARITY_SCORE
            | MEDIA_CLARITY_GRADE
            | MEDIA_CLARITY_FLAGS
            | MEDIA_EFFECTIVE_RESOLUTION
            | MEDIA_CODEC
            | MEDIA_BITRATE_BPS
            | MEDIA_FPS_MILLI
            | SIM_TIER
            | SIM_MEDIA_KIND
            | SIM_CLUSTER_KEY
            | SIM_CLUSTER_NUM
            | SIM_MEMBER_COUNT
            | SIM_ALGO_VERSION
            | SIM_RANK
            | SIM_SORT_ORDINAL
            | SIM_CLARITY_SCORE
            | SIM_CLARITY_GRADE
            | SIM_EFFECTIVE_RESOLUTION
            | SIM_SIMILARITY_BPS
            | SIM_OVERLAP_MS
            | SIM_MATCH_NOTE
            | SIM_RECLAIMABLE_BYTES
            | SIM_SAVINGS_BAND
    ) || TimeField::ALL
        .iter()
        .any(|field| key == field.property() || key == field.civil_property())
}

fn scalars_provably_distinct(left: &ItemScalar, right: &ItemScalar) -> bool {
    match (left, right) {
        (ItemScalar::Null, ItemScalar::Null) => false,
        (ItemScalar::Null, _) | (_, ItemScalar::Null) => true,
        (ItemScalar::Bool(a), ItemScalar::Bool(b)) => a != b,
        (ItemScalar::String(a), ItemScalar::String(b)) => a != b,
        (ItemScalar::Integer(a), ItemScalar::Integer(b)) => a != b,
        (ItemScalar::Unsigned(a), ItemScalar::Unsigned(b)) => a != b,
        (ItemScalar::Integer(a), ItemScalar::Unsigned(b))
        | (ItemScalar::Unsigned(b), ItemScalar::Integer(a)) => i128::from(*a) != i128::from(*b),
        (ItemScalar::Float(a), ItemScalar::Float(b)) => !a.is_nan() && !b.is_nan() && a != b,
        // Conservative across Float vs Integer/Unsigned to avoid precision traps.
        (ItemScalar::Float(_), ItemScalar::Integer(_) | ItemScalar::Unsigned(_))
        | (ItemScalar::Integer(_) | ItemScalar::Unsigned(_), ItemScalar::Float(_)) => false,
        // Distinct non-numeric scalar domains (e.g. Bool vs String, String vs Integer).
        _ => true,
    }
}

#[derive(Default)]
struct ConjunctFacts<'a> {
    single_eq: Vec<(&'a str, &'a ItemScalar)>,
    present_keys: BTreeSet<&'a str>,
    missing_keys: BTreeSet<&'a str>,
    negated: Vec<&'a ItemPredicate>,
    or_terms: Vec<&'a [ItemPredicate]>,
}

fn collect_conjunct_facts<'a>(
    predicate: &'a ItemPredicate,
    facts: &mut ConjunctFacts<'a>,
    depth: usize,
) {
    if depth >= MAX_DISJOINT_DEPTH {
        return;
    }
    match predicate {
        ItemPredicate::And { predicates } => {
            for child in predicates {
                collect_conjunct_facts(child, facts, depth + 1);
            }
        }
        ItemPredicate::Or { predicates } => {
            facts.or_terms.push(predicates.as_slice());
        }
        ItemPredicate::Not { predicate } => {
            facts.negated.push(predicate.as_ref());
        }
        ItemPredicate::Filter { filter } => {
            for prop in &filter.properties {
                if let Some(root) = prop.path.first() {
                    facts.present_keys.insert(root.as_str());
                }
                if prop.path.len() == 1
                    && prop.operator == ItemPropertyOperator::Eq
                    && is_single_valued_property(&prop.path[0])
                {
                    facts.single_eq.push((prop.path[0].as_str(), &prop.value));
                }
            }
        }
        ItemPredicate::PropertyState { property, state } => match state {
            ItemPropertyState::Present => {
                facts.present_keys.insert(property.as_str());
            }
            ItemPropertyState::Missing => {
                facts.missing_keys.insert(property.as_str());
            }
        },
        _ => {}
    }
}

fn predicates_disjoint(left: &ItemPredicate, right: &ItemPredicate, depth: usize) -> bool {
    if depth >= MAX_DISJOINT_DEPTH {
        return false;
    }
    if is_trivially_false(left) || is_trivially_false(right) {
        return true;
    }

    let mut left_facts = ConjunctFacts::default();
    let mut right_facts = ConjunctFacts::default();
    collect_conjunct_facts(left, &mut left_facts, 0);
    collect_conjunct_facts(right, &mut right_facts, 0);

    // Proof 1a: distinct `Eq` scalar values on a known single-valued property.
    for (lk, lv) in &left_facts.single_eq {
        for (rk, rv) in &right_facts.single_eq {
            if lk == rk && scalars_provably_distinct(lv, rv) {
                return true;
            }
        }
    }

    // Proof 1b: property required present vs required missing.
    if left_facts
        .present_keys
        .iter()
        .any(|k| right_facts.missing_keys.contains(k))
        || right_facts
            .present_keys
            .iter()
            .any(|k| left_facts.missing_keys.contains(k))
    {
        return true;
    }

    // Proof 2: syntactic negation (`Not(Q)` on one side, premise implies `Q` on the other).
    if left_facts
        .negated
        .iter()
        .any(|q| predicate_implies(right, q, depth + 1))
        || right_facts
            .negated
            .iter()
            .any(|q| predicate_implies(left, q, depth + 1))
    {
        return true;
    }

    // Distribute over `Or`: `Or(a_1, ..., a_m)` is disjoint from `right` iff every `a_k` is.
    for terms in &left_facts.or_terms {
        if terms
            .iter()
            .all(|term| predicates_disjoint(term, right, depth + 1))
        {
            return true;
        }
    }
    for terms in &right_facts.or_terms {
        if terms
            .iter()
            .all(|term| predicates_disjoint(left, term, depth + 1))
        {
            return true;
        }
    }

    false
}

fn predicate_implies(premise: &ItemPredicate, conclusion: &ItemPredicate, depth: usize) -> bool {
    if depth >= MAX_DISJOINT_DEPTH {
        return false;
    }
    if premise == conclusion || is_trivially_true(conclusion) || is_trivially_false(premise) {
        return true;
    }
    if let ItemPredicate::Or { predicates } = premise {
        return predicates
            .iter()
            .all(|sub| predicate_implies(sub, conclusion, depth + 1));
    }
    if let ItemPredicate::And { predicates } = conclusion {
        return predicates
            .iter()
            .all(|sub| predicate_implies(premise, sub, depth + 1));
    }
    if let ItemPredicate::And { predicates } = premise
        && predicates
            .iter()
            .any(|sub| predicate_implies(sub, conclusion, depth + 1))
    {
        return true;
    }
    if let ItemPredicate::Or { predicates } = conclusion
        && predicates
            .iter()
            .any(|sub| predicate_implies(premise, sub, depth + 1))
    {
        return true;
    }
    if let (ItemPredicate::Filter { filter: pf }, ItemPredicate::Filter { filter: cf }) =
        (premise, conclusion)
    {
        let types_ok = cf.types.iter().all(|ty| pf.types.contains(ty));
        let props_ok = cf
            .properties
            .iter()
            .all(|prop| pf.properties.contains(prop));
        return types_ok && props_ok;
    }
    if let (
        ItemPredicate::Filter { filter: pf },
        ItemPredicate::PropertyState {
            property,
            state: ItemPropertyState::Present,
        },
    ) = (premise, conclusion)
    {
        return pf
            .properties
            .iter()
            .any(|prop: &ItemPropertyFilter| prop.path.first().is_some_and(|k| k == property));
    }
    false
}

/// Proof 3 (for inline `directories: false` branches like `source_tree_node`
/// and `creator_media_hybrid_node`):
/// - `LocationTree` emits only artifacts matching its terminal location step,
///   while a sibling `Members { Directory { ExpandWork { artifact_predicate } } }`
///   emits only artifacts satisfying `Not(Exists(location_step))`.
/// - `ExpandWork { policy: p1 }` vs `Members { Directory { ExpandWork { policy: p2 } } }`
///   (optionally wrapped in a single-arm `Branch { directories: true }`) emit
///   provably disjoint artifact sets whenever `p1.artifact_predicate` and
///   `p2.artifact_predicate` are provably disjoint.
fn unwrap_single_dir_branch(node: &Node) -> &Node {
    match &node.operation {
        Operation::Branch {
            branches,
            directories: true,
        } if branches.len() == 1 => &branches[0].next,
        _ => node,
    }
}

fn branch_artifact_disjoint(prior: &Branch, current: &Branch) -> bool {
    let check_location_pair = |loc_branch: &Branch, work_branch: &Branch| -> bool {
        let Operation::LocationTree { tree, .. } = &loc_branch.next.operation else {
            return false;
        };
        let Some(location_step) = tree.location.last() else {
            return false;
        };
        let Operation::Members {
            open: MemberOpen::Directory { next },
            ..
        } = &unwrap_single_dir_branch(&work_branch.next).operation
        else {
            return false;
        };
        let Operation::ExpandWork { policy, .. } = &next.operation else {
            return false;
        };
        let Some(ItemPredicate::Not { predicate }) = &policy.artifact_predicate else {
            return false;
        };
        let ItemPredicate::Exists {
            relation,
            direction,
            edge_predicate,
            target_predicate,
        } = predicate.as_ref()
        else {
            return false;
        };
        *relation == location_step.relation
            && *direction == location_step.direction
            && *edge_predicate == location_step.edge_predicate
            && **target_predicate == location_step.target_predicate
    };
    let check_expand_pair = |flat_branch: &Branch, work_branch: &Branch| -> bool {
        let Operation::ExpandWork { policy: flat_p, .. } =
            &unwrap_single_dir_branch(&flat_branch.next).operation
        else {
            return false;
        };
        let Operation::Members {
            open: MemberOpen::Directory { next },
            ..
        } = &unwrap_single_dir_branch(&work_branch.next).operation
        else {
            return false;
        };
        let Operation::ExpandWork { policy: work_p, .. } = &next.operation else {
            return false;
        };
        match (&flat_p.artifact_predicate, &work_p.artifact_predicate) {
            (Some(p1), Some(p2)) => predicates_disjoint(p1, p2, 0),
            _ => false,
        }
    };
    check_location_pair(prior, current)
        || check_location_pair(current, prior)
        || check_expand_pair(prior, current)
        || check_expand_pair(current, prior)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::library::{
        ItemEdgePredicate, ItemRelationDirection,
        catalog::{
            ARTIFACT_TYPE, LOCATED_AT_RELATION, WORK_ARTIFACT_RELATION, WORK_TYPE,
            facts::ALIASES_PROPERTY,
        },
    };
    use weft_core::ErrorCode;

    fn test_provider(
        id: &str,
        label: &str,
        short_code: &str,
        layout: NativeViewLayout,
        date_creator_split_at: Option<u32>,
    ) -> ProviderViewSpec {
        ProviderViewSpec {
            id: id.into(),
            label: label.into(),
            short_code: Some(short_code.into()),
            layout,
            creator_role: None,
            group_as_work_in_date_type: false,
            date_keep_videos_flat: false,
            date_source_label: None,
            date_creator_split_at,
        }
    }

    fn branch_view(directories: bool, branches: Vec<Branch>) -> ViewDefinition {
        let mut def = presets::native();
        def.identity.id = "fixture:branch".into();
        def.tree = Node {
            id: "root".into(),
            operation: Operation::Branch {
                branches,
                directories,
            },
        };
        def
    }

    fn leaf_branch(id: &str, predicate: ItemPredicate, independent: bool) -> Branch {
        Branch {
            id: id.into(),
            label: id.into(),
            predicate,
            date_sources: Vec::new(),
            independent,
            omit_if_empty: false,
            next: Node {
                id: format!("leaf:{id}"),
                operation: Operation::Members {
                    name: names::NameTemplate {
                        tokens: vec![names::NameToken::Title],
                        separator: String::new(),
                    },
                    open: MemberOpen::File,
                },
            },
        }
    }

    #[test]
    fn independent_branch_validation_accepts_all_valid_disjoint_proofs_and_presets() {
        let providers = vec![
            test_provider(
                "alpha",
                "Alpha",
                "al",
                NativeViewLayout::CreatorWorks,
                Some(25),
            ),
            test_provider("beta", "Beta", "bt", NativeViewLayout::SourceTree, Some(30)),
            test_provider(
                "gamma",
                "Gamma",
                "gm",
                NativeViewLayout::CreatorMediaHybrid,
                None,
            ),
        ];
        validate(&presets::native_with_providers(&providers)).unwrap();
        validate(&presets::date_type_with_providers(&providers)).unwrap();
        validate(&presets::native()).unwrap();
        validate(&presets::date_type()).unwrap();
        validate(&presets::rated()).unwrap();
        validate(&presets::similar_media()).unwrap();

        // Proof 1a: distinct `Eq` values on known single-valued property.
        let distinct_eq = branch_view(
            true,
            vec![
                leaf_branch("a", presets::property(SOURCE_PROVIDER, "alpha"), true),
                leaf_branch("b", presets::property(SOURCE_PROVIDER, "beta"), true),
                leaf_branch(
                    "missing",
                    ItemPredicate::PropertyState {
                        property: SOURCE_PROVIDER.into(),
                        state: ItemPropertyState::Missing,
                    },
                    true,
                ),
            ],
        );
        validate(&distinct_eq).unwrap();

        // Proof 2: syntactic negation `Not(P)` against prior `P`.
        let negated = branch_view(
            false,
            vec![
                leaf_branch("video", presets::property(MEDIA_KIND, "video"), false),
                leaf_branch(
                    "non-video",
                    ItemPredicate::Not {
                        predicate: Box::new(presets::property(MEDIA_KIND, "video")),
                    },
                    true,
                ),
            ],
        );
        validate(&negated).unwrap();
    }

    #[test]
    fn independent_branch_validation_rejects_overlaps_and_misconfigurations() {
        // 1. Duplicate scalar `Eq` value on single-valued property.
        let dup_eq = branch_view(
            true,
            vec![
                leaf_branch("a1", presets::property(SOURCE_PROVIDER, "alpha"), true),
                leaf_branch("a2", presets::property(SOURCE_PROVIDER, "alpha"), true),
            ],
        );
        assert_eq!(
            validate(&dup_eq).unwrap_err().code,
            ErrorCode::InvalidArgument
        );

        // 2. Catch-all default predicate at index > 0 with `independent: true`.
        let catch_all = branch_view(
            false,
            vec![
                leaf_branch("a", presets::property(SOURCE_PROVIDER, "alpha"), false),
                leaf_branch("rest", ItemPredicate::default(), true),
            ],
        );
        assert_eq!(
            validate(&catch_all).unwrap_err().code,
            ErrorCode::InvalidArgument
        );

        // 3. Multi-valued item type tags cannot prove disjointness (items can carry multiple types).
        let multi_types = branch_view(
            true,
            vec![
                leaf_branch(
                    "w",
                    ItemFilter {
                        types: vec![WORK_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    true,
                ),
                leaf_branch(
                    "a",
                    ItemFilter {
                        types: vec![ARTIFACT_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    true,
                ),
            ],
        );
        assert_eq!(
            validate(&multi_types).unwrap_err().code,
            ErrorCode::InvalidArgument
        );

        // 4. Known multi-valued (`Cardinality::Many`) property `trove:aliases`.
        let many_prop = branch_view(
            true,
            vec![
                leaf_branch("a", presets::property(ALIASES_PROPERTY, "one"), true),
                leaf_branch("b", presets::property(ALIASES_PROPERTY, "two"), true),
            ],
        );
        assert_eq!(
            validate(&many_prop).unwrap_err().code,
            ErrorCode::InvalidArgument
        );

        // 5. Unknown/unregistered property cannot be assumed single-valued.
        let unknown_prop = branch_view(
            true,
            vec![
                leaf_branch("a", presets::property("custom:multi", "one"), true),
                leaf_branch("b", presets::property("custom:multi", "two"), true),
            ],
        );
        assert_eq!(
            validate(&unknown_prop).unwrap_err().code,
            ErrorCode::InvalidArgument
        );

        // 6. Overlapping `Or` disjuncts.
        let overlap_or = branch_view(
            false,
            vec![
                leaf_branch(
                    "ab",
                    predicate_or(vec![
                        presets::property(SOURCE_PROVIDER, "alpha"),
                        presets::property(SOURCE_PROVIDER, "beta"),
                    ]),
                    true,
                ),
                leaf_branch("b", presets::property(SOURCE_PROVIDER, "beta"), true),
            ],
        );
        assert_eq!(
            validate(&overlap_or).unwrap_err().code,
            ErrorCode::InvalidArgument
        );

        // 7. Overlapping `Exists` predicates without negation.
        let exists = |rel: &str| ItemPredicate::Exists {
            relation: rel.into(),
            direction: ItemRelationDirection::Outgoing,
            edge_predicate: ItemEdgePredicate::default(),
            target_predicate: Box::new(ItemPredicate::default()),
        };
        let overlap_exists = branch_view(
            false,
            vec![
                leaf_branch("e1", exists(WORK_ARTIFACT_RELATION), false),
                leaf_branch("e2", exists(LOCATED_AT_RELATION), true),
            ],
        );
        assert_eq!(
            validate(&overlap_exists).unwrap_err().code,
            ErrorCode::InvalidArgument
        );

        // 8a. `directories: true` on `LocationTree` + `ExpandWork` must fail even with `artifact_predicate`.
        let mut bad_dirs_source_tree = presets::native();
        {
            let Operation::Branch {
                branches: root_b, ..
            } = &mut bad_dirs_source_tree.tree.operation
            else {
                panic!("expected native root branch");
            };
            let Operation::Branch {
                branches: prov_b, ..
            } = &mut root_b[0].next.operation
            else {
                panic!("expected provider branch");
            };
            let local_branch = prov_b.iter_mut().find(|b| b.id == "local").unwrap();
            let Operation::Branch {
                directories: st_dirs,
                ..
            } = &mut local_branch.next.operation
            else {
                panic!("expected local source_tree branch");
            };
            *st_dirs = true;
        }
        assert_eq!(
            validate(&bad_dirs_source_tree).unwrap_err().code,
            ErrorCode::InvalidArgument
        );

        // 8b. Clearing `artifact_predicate` on `works` arm must fail!
        let mut bad_source_tree = presets::native();
        {
            let Operation::Branch {
                branches: root_b, ..
            } = &mut bad_source_tree.tree.operation
            else {
                panic!("expected native root branch");
            };
            let Operation::Branch {
                branches: prov_b, ..
            } = &mut root_b[0].next.operation
            else {
                panic!("expected provider branch");
            };
            let local_branch = prov_b.iter_mut().find(|b| b.id == "local").unwrap();
            let Operation::Branch { branches: st_b, .. } = &mut local_branch.next.operation else {
                panic!("expected local source_tree branch");
            };
            let Operation::Members {
                open: MemberOpen::Directory { next },
                ..
            } = &mut st_b[1].next.operation
            else {
                panic!("expected works members directory");
            };
            let Operation::ExpandWork { policy, .. } = &mut next.operation else {
                panic!("expected ExpandWork");
            };
            policy.artifact_predicate = None;
        }
        assert_eq!(
            validate(&bad_source_tree).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }

    #[test]
    fn derived_plan_digest_matches_weft_mount_catalog_framing_and_is_provider_order_independent() {
        let p_a = test_provider("alpha", "Alpha", "al", NativeViewLayout::CreatorWorks, None);
        let p_b = test_provider("beta", "Beta", "bt", NativeViewLayout::YearFlat, None);
        let registry = presets::registry().unwrap();
        let state = read::ViewReadState {
            space: crate::library::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "digest-check".into(),
            },
            version: weft_core::items::ItemReadVersion {
                epoch: "00000000-0000-0000-0000-000000000001".into(),
                change_head: 1,
            },
        };

        let def_ab = presets::native_with_providers(&[p_a.clone(), p_b.clone()]);
        let def_ba = presets::native_with_providers(&[p_b, p_a]);
        let matching = registry.compile(&def_ab.query).unwrap();

        let plan_ab = ViewPlan::from_compiled(def_ab, matching.clone(), &state).unwrap();
        let plan_ba = ViewPlan::from_compiled(def_ba, matching, &state).unwrap();

        assert_eq!(plan_ab.generation.plan, plan_ba.generation.plan);
        assert_eq!(
            plan_ab.derived_plan_digest(1, &plan_ab.root).unwrap(),
            plan_ba.derived_plan_digest(1, &plan_ba.root).unwrap()
        );

        // Verify exact byte-for-byte framing against `weft.mount.derived.plan-digest.v1`.
        let inputs = plan_ab.digest_inputs().unwrap();
        assert_eq!(inputs.renderer_version, renderer_version_tag());
        assert_eq!(inputs.runtime_components.len(), 3);
        assert_eq!(
            inputs.runtime_components[0],
            ("names:utf8-nfc-nfd".into(), b"[245,255]".to_vec())
        );
        assert_eq!(inputs.runtime_components[1].0, "provider:alpha");
        assert_eq!(inputs.runtime_components[2].0, "provider:beta");

        let root_key = serde_json::to_vec(&plan_ab.root).unwrap();
        let mut hasher = blake3::Hasher::new_derive_key("weft.mount.derived.plan-digest.v1");
        hasher.update(&1u32.to_be_bytes());
        hasher.update(&(root_key.len() as u64).to_be_bytes());
        hasher.update(&root_key);
        hasher.update(&(inputs.definition_bytes.len() as u64).to_be_bytes());
        hasher.update(&inputs.definition_bytes);
        hasher.update(&(inputs.renderer_version.len() as u64).to_be_bytes());
        hasher.update(inputs.renderer_version.as_bytes());
        hasher.update(&(inputs.runtime_components.len() as u64).to_be_bytes());
        for (id, bytes) in inputs.component_refs() {
            hasher.update(&(id.len() as u64).to_be_bytes());
            hasher.update(id.as_bytes());
            hasher.update(&(bytes.len() as u64).to_be_bytes());
            hasher.update(bytes);
        }
        let expected_hex = hasher.finalize().to_hex().to_string();
        assert_eq!(
            plan_ab.derived_plan_digest(1, &plan_ab.root).unwrap(),
            expected_hex
        );
    }

    #[test]
    fn cluster_bucket_helpers_and_validation_enforce_bounds() {
        assert_eq!(parse_cluster_key_num("G00001"), Some(1));
        assert_eq!(parse_cluster_key_num("G00100"), Some(100));
        assert_eq!(parse_cluster_key_num("G100001"), Some(100_001));
        assert_eq!(parse_cluster_key_num("G00000"), None);
        assert_eq!(parse_cluster_key_num("G"), None);
        assert_eq!(parse_cluster_key_num("X00001"), None);
        assert_eq!(parse_cluster_key_num("G0001a"), None);

        assert_eq!(cluster_bucket_label(1, 100), "G00001-G00100");
        assert_eq!(cluster_bucket_label(100, 100), "G00001-G00100");
        assert_eq!(cluster_bucket_label(101, 100), "G00101-G00200");
        assert_eq!(cluster_bucket_label(99_901, 100), "G099901-G100000");
        assert_eq!(cluster_bucket_label(100_001, 100), "G100001-G100100");

        // Final partial signed-integer bucket clamps its upper bound cleanly to `i64::MAX`.
        let max_num = i64::MAX as u64;
        let final_start = 9_223_372_036_854_775_801_u64;
        let final_label = format!("G{final_start}-G{max_num}");
        assert_eq!(cluster_bucket_label(max_num - 5, 100), final_label);
        assert_eq!(cluster_bucket_label(max_num, 100), final_label);
        assert_eq!(
            parse_cluster_bucket_range(&final_label, 100),
            Some((final_start, max_num))
        );
        assert_eq!(
            parse_cluster_bucket_bounds(&final_label, 100),
            Some((format!("G{final_start}"), format!("G{max_num}")))
        );
        // Unclamped final upper bound (> i64::MAX) and non-final partial ranges must be rejected.
        assert_eq!(
            parse_cluster_bucket_range("G9223372036854775801-G9223372036854775900", 100),
            None
        );
        assert_eq!(parse_cluster_bucket_range("G00001-G00007", 100), None);
        assert_eq!(
            cluster_bucket_label(max_num, 1),
            format!("G{max_num}-G{max_num}")
        );
        assert_eq!(
            parse_cluster_bucket_range(&format!("G{max_num}-G{max_num}"), 1),
            Some((max_num, max_num))
        );

        assert_eq!(
            parse_cluster_bucket_bounds("G00001-G00100", 100),
            Some(("G00001".into(), "G00100".into()))
        );
        assert_eq!(
            parse_cluster_bucket_bounds("G00101-G00200", 100),
            Some(("G00101".into(), "G00200".into()))
        );
        assert_eq!(
            parse_cluster_bucket_bounds("G100001-G100100", 100),
            Some(("G100001".into(), "G100100".into()))
        );
        assert_eq!(
            parse_cluster_bucket_bounds("G099901-G100000", 100),
            Some(("G99901".into(), "G100000".into()))
        );
        assert_eq!(parse_cluster_bucket_bounds("G00002-G00101", 100), None);
        assert_eq!(parse_cluster_bucket_bounds("G00001-G00200", 100), None);
        assert_eq!(parse_cluster_bucket_bounds("G1-G100", 100), None);
        assert_eq!(parse_cluster_bucket_bounds("G00001-G00100", 0), None);
        assert_eq!(parse_cluster_bucket_bounds("G00001-G00100", 1001), None);

        // Reject invalid bucket_size (0 or > 1000), empty key_path, and non-Cluster unit.
        let make_bucket_view = |bucket_size: u32, key_path: Vec<String>| {
            let mut view = presets::similar_media();
            view.tree = Node {
                id: "bucket-test:root".into(),
                operation: Operation::ClusterBuckets {
                    key_path,
                    bucket_size,
                    next: Box::new(Node {
                        id: "bucket-test:members".into(),
                        operation: Operation::ClusterMembers {
                            relation: crate::library::catalog::SIMILARITY_MEMBER_RELATION.into(),
                            order_path: vec![SIM_SORT_ORDINAL.into()],
                        },
                    }),
                },
            };
            view
        };
        let bad_zero = make_bucket_view(0, vec![SIM_CLUSTER_NUM.into()]);
        assert_eq!(
            validate(&bad_zero).unwrap_err().code,
            ErrorCode::InvalidArgument
        );

        let bad_large = make_bucket_view(MAX_CLUSTER_BUCKET_SIZE + 1, vec![SIM_CLUSTER_NUM.into()]);
        assert_eq!(
            validate(&bad_large).unwrap_err().code,
            ErrorCode::InvalidArgument
        );

        let bad_path = make_bucket_view(SIMILAR_MEDIA_BUCKET_SIZE, Vec::new());
        assert_eq!(
            validate(&bad_path).unwrap_err().code,
            ErrorCode::InvalidArgument
        );

        assert_eq!(
            validate_unit(&presets::similar_media().tree, ResultUnit::Work)
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
    }
}
