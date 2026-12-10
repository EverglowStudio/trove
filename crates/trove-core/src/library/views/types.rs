use super::{QueryRef, names::NameTemplate};
use crate::library::{
    ItemPredicate, ItemQueryOrder, ItemScalar, ItemSortDirection, ItemSpaceKey, ItemSummary,
    catalog::facts::MediaRole,
};
use serde::{Deserialize, Serialize};
pub use weft_core::items::{
    DateFamily, DateField, DateGranularity, DateGroupKey, DateMemberFilter, DateRelationStep,
    DateSourceReduce, DateSourceSelector, DateTimeZone, DateUnitSelector,
};

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultUnit {
    Work,
    Artifact,
    Representation,
    Occurrence,
    Cluster,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewRef {
    pub id: String,
    pub version: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatePolicy {
    pub fields: Vec<DateField>,
    pub reduce: DateSourceReduce,
    pub group_tz: DateTimeZone,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MinimumDate {
    pub field: DateField,
    pub day: DateGroupKey,
    pub reduce: DateSourceReduce,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewDefinition {
    pub identity: ViewRef,
    pub query: QueryRef,
    pub unit: DateUnitSelector,
    pub dates: DatePolicy,
    pub minimum_date: Option<MinimumDate>,
    pub order: Vec<ItemQueryOrder>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub providers: Vec<super::presets::ProviderViewSpec>,
    pub tree: Node,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    /// Immutable within a view ID. A label or sort change does not change this ID.
    pub id: String,
    pub operation: Operation,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    Branch {
        branches: Vec<Branch>,
        directories: bool,
    },
    Group {
        key: Grouping,
        direction: ItemSortDirection,
        next: Box<Node>,
    },
    /// Missing is an explicit group key; omit its level, not its candidates.
    OptionalLevel {
        key: Grouping,
        next: Box<Node>,
    },
    Adaptive {
        threshold: u32,
        count_unit: ResultUnit,
        flat: Box<Node>,
        split: Box<Node>,
    },
    Members {
        name: NameTemplate,
        open: MemberOpen,
    },
    ExpandWork {
        policy: RepresentationPolicy,
        name: NameTemplate,
    },
    /// Select bindings of the matched Artifact units. Unlike ExpandWork this
    /// never broadens a matched page/attachment into all Artifacts of its Work.
    Representations {
        policy: BindingPolicy,
        name: NameTemplate,
    },
    PreserveSourceTree {
        source: SourceTree,
        name: NameTemplate,
    },
    /// Traverse `trove:source_location` coordinates indexed by `trove:source_parent_dir`.
    LocationTree {
        tree: LocationTreeSpec,
        name: NameTemplate,
    },
    Occurrences {
        name: NameTemplate,
    },
    /// Partition `trove:similarity_cluster` units into aligned range directories
    /// (`G00001-G00100`, `G00101-G00200`, ...) derived from the indexed positive
    /// integer cluster-number property at `key_path`.
    ClusterBuckets {
        key_path: Vec<String>,
        bucket_size: u32,
        next: Box<Node>,
    },
    /// Expand `trove:similarity_cluster` units along `relation` (`trove:similarity_member -> trove:file`),
    /// ordered by the indexed integer edge property at `order_path`.
    ClusterMembers {
        relation: String,
        order_path: Vec<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Branch {
    pub id: String,
    pub label: String,
    pub predicate: ItemPredicate,
    /// Narrow date owners before reduction without changing publication's owner.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub date_sources: Vec<weft_core::items::ItemGroupConstraint>,
    /// When `true`, apply only `self.predicate` without negating earlier branches.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub independent: bool,
    /// When `true` on a directory branch (`directories: true`), omit the
    /// directory entry when no selected units match this branch.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub omit_if_empty: bool,
    pub next: Node,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Grouping {
    Calendar {
        granularity: DateGranularity,
    },
    /// A scalar or Ref identity on the selected unit, never arbitrary raw JSON.
    Property {
        source: DateSourceSelector,
        path: Vec<String>,
    },
    /// The endpoint UUID is the key; display titles never identify a creator.
    Relation {
        steps: Vec<DateRelationStep>,
    },
    /// Group by a related Item's identity and render a name from that exact Item.
    NamedRelation {
        steps: Vec<DateRelationStep>,
        name: NameTemplate,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MemberOpen {
    File,
    Directory { next: Box<Node> },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepresentationPolicy {
    pub roles: Vec<crate::library::catalog::facts::MediaRole>,
    /// Work -> Artifact; Artifact -> canonical file assertion. Each binding is
    /// an occurrence even when several bindings share the same File/CAS object.
    pub artifacts: String,
    pub files: String,
    pub order: Vec<ItemQueryOrder>,
    /// Optional predicate narrowing the `Work -> Artifact` step (e.g. restricting
    /// a `SourceTree` fallback arm to unlocated sibling Artifacts).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_predicate: Option<ItemPredicate>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum BindingPolicy {
    /// Use the dated media preset's shared roles, exact membership and ordering.
    DateType,
    #[serde(untagged)]
    Roles {
        relation: String,
        roles: Vec<MediaRole>,
        /// Time keys refer to exact integer properties of the binding Edge.
        order: Vec<ItemQueryOrder>,
    },
}

impl BindingPolicy {
    pub(super) fn parts(&self) -> (&str, Vec<MediaRole>, Vec<ItemQueryOrder>) {
        match self {
            Self::DateType => {
                let standard = super::presets::representations();
                (
                    super::presets::FILE_RELATION,
                    standard.roles,
                    standard.order,
                )
            }
            Self::Roles {
                relation,
                roles,
                order,
            } => (relation, roles.clone(), order.clone()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceTree {
    pub source: Vec<DateRelationStep>,
    /// Source -> canonical source View, distinct from the per-row Source identity.
    pub namespace_relation: String,
    /// Proven Source -> Path and Path -> File relations, never an inferred FK.
    pub path_relation: String,
    pub file_relation: String,
    pub path: Vec<String>,
    /// Indexed String/Many raw directory components on the same Source owner.
    pub component_path: Vec<String>,
    pub max_depth: u16,
}

impl SourceTree {
    pub fn namespace_steps(&self) -> Vec<DateRelationStep> {
        let mut steps = self.source.clone();
        steps.push(DateRelationStep {
            relation: self.namespace_relation.clone(),
            direction: crate::library::ItemRelationDirection::Outgoing,
            edge_predicate: crate::library::ItemEdgePredicate::default(),
            target_predicate: crate::library::ItemPredicate::default(),
        });
        steps
    }
}

/// Directory tree over `trove:source_location` items anchored to selected units.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocationTreeSpec {
    /// Steps from the selected unit to the `trove:source_location` item.
    /// The parent of the last step (or the unit itself when len == 1) owns the file binding.
    pub location: Vec<DateRelationStep>,
    /// Outgoing relation from the Artifact to its File representation (`trove:representation`).
    pub file_relation: String,
    /// Eligible media roles on the representation edge.
    pub roles: Vec<MediaRole>,
    /// Optional indexed root-id property path on the location item.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub root_id_path: Vec<String>,
    /// Indexed parent-directory property path on the location item (`trove:source_parent_dir`).
    pub parent_dir_path: Vec<String>,
    /// Relative path property path on the location item (`trove:source_rel_path`).
    pub rel_path: Vec<String>,
    pub max_depth: u16,
}

/// A derived namespace key, not an Item UUID or a path persisted in the graph.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectoryKey {
    pub library: ItemSpaceKey,
    pub view: String,
    pub node: String,
    pub groups: Vec<GroupBinding>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupBinding {
    pub node: String,
    pub value: GroupValue,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum GroupValue {
    Missing,
    Branch {
        id: String,
    },
    Date {
        key: DateGroupKey,
    },
    Scalar {
        value: ItemScalar,
    },
    Item {
        id: String,
    },
    SourcePath {
        namespace: String,
        components: Vec<String>,
    },
    LocationPath {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        root_id: Option<String>,
        components: Vec<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewGeneration {
    pub epoch: String,
    pub change_head: u64,
    /// Covers the full immutable definition and expanded referenced queries.
    pub plan: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum EntryIdentity {
    Directory {
        key: DirectoryKey,
    },
    Representation {
        work: String,
        artifact: String,
        binding: String,
        file: String,
        /// The extra occurrence shares the same logical media binding.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        alias: Option<String>,
    },
    Item {
        unit: ResultUnit,
        id: String,
    },
    SourceOccurrence {
        namespace: String,
        source: String,
        components: Vec<String>,
        path: String,
        binding: String,
        file: String,
    },
    /// A direct pair selection is anchored at one Source, without choosing a
    /// namespace from a neighboring or arbitrarily first View assertion.
    Occurrence {
        source: String,
        path: String,
        binding: String,
        file: String,
        components: Vec<String>,
    },
    /// A file positioned via `trove:located_at -> trove:source_location`.
    LocationOccurrence {
        work: String,
        artifact: String,
        location: String,
        binding: String,
        file: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        root_id: Option<String>,
        components: Vec<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ViewEntry {
    pub identity: EntryIdentity,
    pub name: String,
    pub target: ViewTarget,
    pub field_used: Option<String>,
    pub date_family: Option<DateFamily>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mtime_ns: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ViewTarget {
    Directory { key: DirectoryKey },
    File { item: ItemSummary },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ViewPage {
    pub directory: DirectoryKey,
    pub generation: ViewGeneration,
    pub entries: Vec<ViewEntry>,
    pub through: String,
    pub has_more: bool,
    pub read_only: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewPageRequest {
    pub view: ViewRef,
    pub directory: DirectoryKey,
    pub generation: Option<ViewGeneration>,
    pub after: String,
    pub limit: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewLookupRequest {
    pub view: ViewRef,
    pub directory: DirectoryKey,
    pub generation: ViewGeneration,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ViewLookup {
    pub generation: ViewGeneration,
    pub entry: Option<ViewEntry>,
}
