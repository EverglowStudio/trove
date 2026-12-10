//! Bounded read boundary. Missing shared capabilities fail explicitly; they
//! never fall back to per-Item gets or application-side result materialization.
use super::backend::QueryRead;
use super::*;
use crate::library::{ItemPredicate, ItemProperties, ItemQuery, ItemQueryOrder, ItemSummary};
use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use weft_core::{
    ConnectError,
    items::{
        AssertionDateGroups, AssertionGroups, CountSelectionAssertions, CountSelectionMembers,
        DateCount, DateCountMode, DateMemberPage, DateMemberRequest, DateMembers, DateQuery,
        FirstRelated, ItemAssertionCountRequest, ItemAssertionDateGroupRequest, ItemAssertionDates,
        ItemAssertionGroupLookupRequest, ItemAssertionGroupRequest, ItemAssertionOrder,
        ItemAssertionRequest, ItemAssertionSelection, ItemFirstRelatedRequest, ItemGroupConstraint,
        ItemGroupKey, ItemGroupLookupRequest, ItemGroupRequest, ItemGroupSelector,
        ItemPropertyOwner, ItemPropertyReadRequest, ItemReadVersion, ItemSelection,
        ItemSelectionCountRequest, ItemSelectionDateGroupRequest, ItemSelectionMemberRequest,
        ItemSelectionScope, LookupAssertionGroup, LookupSelectionGroup, ReadItemProperties,
        SelectionAssertions, SelectionDateGroups, SelectionGroups, SelectionMembers,
    },
};

#[derive(Clone, Debug, PartialEq)]
pub struct ViewReadState {
    pub space: crate::library::ItemSpaceKey,
    pub version: ItemReadVersion,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Selection {
    pub query: ItemQuery,
    pub binding: Option<DateRelationStep>,
    pub occurrence: Option<OccurrenceMatch>,
    pub unit: DateUnitSelector,
    pub dates: DatePolicy,
    pub minimum_date: Option<MinimumDate>,
    pub filter: DateMemberFilter,
    pub generation: ViewGeneration,
    pub groups: Vec<ItemGroupConstraint>,
    pub date_sources: Vec<ItemGroupConstraint>,
    pub unit_predicate: ItemPredicate,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PropertyOwner {
    Item { id: String },
    Edge { id: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PropertyRow {
    pub owner: PropertyOwner,
    pub properties: ItemProperties,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GroupRow {
    pub key: GroupValue,
    pub title: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GroupPage {
    pub entries: Vec<GroupRow>,
    pub through: String,
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RepresentationRow {
    /// Exact ItemSelection anchor used by the shared assertion identity.
    pub anchor: String,
    pub work: String,
    pub artifact: String,
    pub binding: String,
    pub file: ItemSummary,
    pub properties: ItemProperties,
    pub field_used: Option<String>,
    pub family: Option<DateFamily>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RepresentationPage {
    pub entries: Vec<RepresentationRow>,
    pub through: String,
    pub has_more: bool,
}

/// Additional bounded filename candidates. `owner` means the same terminal
/// binding Edge for representations and the exact Source Item for occurrences.
/// `unit` restricts the selected unit (e.g. Work title for `WorkFileLeaf`).
#[derive(Clone, Debug, Default)]
pub struct FileNamePredicate {
    pub unit: ItemPredicate,
    pub owner: ItemPredicate,
    pub file: ItemPredicate,
}

pub struct OccurrenceRow {
    pub source: String,
    pub path: String,
    pub binding: String,
    pub file: ItemSummary,
    pub properties: ItemProperties,
    pub field_used: Option<String>,
    pub family: Option<DateFamily>,
}
pub struct OccurrencePage {
    pub entries: Vec<OccurrenceRow>,
    pub through: String,
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[expect(
    clippy::large_enum_variant,
    reason = "bounded result pages expose their full file assertion as a public row"
)]
pub enum SourceTreeRow {
    Namespace {
        item: ItemSummary,
    },
    Directory {
        position: SourceTreePosition,
    },
    File {
        position: SourceTreePosition,
        /// The independent provenance row; multiple Sources may share one path.
        source: String,
        /// Existing Path Item selected through a proven source-owned assertion.
        path: String,
        /// Exact Path -> canonical File assertion, not an Artifact blob binding.
        edge: crate::library::ItemEdge,
        file: ItemSummary,
        /// Narrow properties of this source owner, never a sibling source.
        properties: ItemProperties,
        relative_path: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceTreePosition {
    pub namespace: String,
    pub components: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SourceTreeIdentity {
    Namespace {
        namespace: String,
    },
    /// Full BLAKE3 of the raw next component; return all collisions for name verification.
    Directory {
        value_hash: String,
    },
    /// Bounded raw-prefix lookup within one proven namespace. Only needed when
    /// a component exceeds the presentation byte budget.
    DirectoryPrefix {
        value_prefix: String,
    },
    File {
        source: String,
        path: String,
        binding: String,
    },
    Files {
        source_predicate: ItemPredicate,
        file_predicate: ItemPredicate,
    },
}

impl SourceTreePosition {
    pub fn validate_child(&self, parent: Option<&Self>, max: usize) -> Result<(), ConnectError> {
        names::canonical_uuid(&self.namespace)?;
        super::validate_components(&self.components, max)?;
        match parent {
            Some(parent)
                if parent.namespace != self.namespace
                    || self.components.len() != parent.components.len() + 1
                    || !self.components.starts_with(&parent.components) =>
            {
                Err(plan::invalid(
                    "source child is outside its exact namespace parent",
                ))
            }
            None if self.components.len() != 1 => {
                Err(plan::invalid("source root child must have one component"))
            }
            _ => Ok(()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SourceTreePage {
    pub entries: Vec<SourceTreeRow>,
    pub through: String,
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[expect(
    clippy::large_enum_variant,
    reason = "bounded result pages expose their file occurrence as a public row"
)]
pub enum LocationTreeRow {
    Directory {
        components: Vec<String>,
        name: String,
    },
    File {
        work: String,
        artifact: String,
        location: String,
        binding: String,
        file: ItemSummary,
        components: Vec<String>,
        root_id: Option<String>,
        properties: ItemProperties,
        relative_path: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LocationTreePage {
    pub entries: Vec<LocationTreeRow>,
    pub through: String,
    pub has_more: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClusterMemberBinding {
    pub work: String,
    pub work_title: String,
    pub artifact: String,
    pub artifact_title: String,
    pub binding: String,
    pub artifact_properties: ItemProperties,
    pub binding_properties: ItemProperties,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClusterMemberRow {
    pub cluster: String,
    pub edge_id: String,
    pub edge_properties: ItemProperties,
    pub file: ItemSummary,
    pub representation: Option<ClusterMemberBinding>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClusterMemberPage {
    pub entries: Vec<ClusterMemberRow>,
    pub through: String,
    pub has_more: bool,
}

/// These operations are SQL pages/snapshots, not callbacks per candidate. The
/// Library implementation borrows its existing Client and accepted-work owner.
#[allow(async_fn_in_trait)]
pub trait ViewRead {
    async fn occurrences(
        &self,
        selection: Selection,
        order: Vec<ItemQueryOrder>,
        filter: Option<FileNamePredicate>,
        after: String,
        limit: u32,
    ) -> Result<OccurrencePage, ConnectError>;
    async fn state(&self) -> Result<ViewReadState, ConnectError>;
    async fn groups(
        &self,
        selection: Selection,
        key: Grouping,
        parent: Option<DateGroupKey>,
        direction: crate::library::ItemSortDirection,
        after: String,
        limit: u32,
    ) -> Result<GroupPage, ConnectError>;
    async fn members(
        &self,
        selection: Selection,
        order: Vec<ItemQueryOrder>,
        after: String,
        limit: u32,
    ) -> Result<DateMemberPage, ConnectError>;
    async fn count(&self, selection: Selection, threshold: u32) -> Result<DateCount, ConnectError>;
    async fn properties(
        &self,
        owners: Vec<PropertyOwner>,
        generation: &ViewGeneration,
    ) -> Result<Vec<PropertyRow>, ConnectError>;
    async fn creator_names(
        &self,
        selection: &Selection,
        owners: &[(String, String)],
    ) -> Result<std::collections::BTreeMap<String, Option<String>>, ConnectError>;
    async fn representations(
        &self,
        selection: Selection,
        policy: RepresentationPolicy,
        filter: Option<FileNamePredicate>,
        after: String,
        limit: u32,
    ) -> Result<RepresentationPage, ConnectError>;
    async fn bindings(
        &self,
        selection: Selection,
        policy: BindingPolicy,
        filter: Option<FileNamePredicate>,
        after: String,
        limit: u32,
    ) -> Result<RepresentationPage, ConnectError>;
    async fn source_tree(
        &self,
        selection: Selection,
        source: SourceTree,
        position: Option<SourceTreePosition>,
        identity: Option<SourceTreeIdentity>,
        after: String,
        limit: u32,
    ) -> Result<SourceTreePage, ConnectError>;
    async fn group_name_candidates(
        &self,
        selection: Selection,
        key: Grouping,
        base: String,
    ) -> Result<Vec<GroupRow>, ConnectError>;
    async fn namespace_name_candidates(
        &self,
        selection: Selection,
        source: SourceTree,
        base: String,
    ) -> Result<Vec<SourceTreeRow>, ConnectError>;
    /// Can the global title candidate budget for *every* supplied namespace
    /// label be proved without doing a separate membership check for each?
    async fn namespace_title_budget(&self, _bases: Vec<String>) -> Result<bool, ConnectError> {
        Ok(false)
    }

    /// Batch-load ItemSummaries for up to 128 Item IDs at the current generation.
    async fn item_summaries(
        &self,
        _ids: Vec<String>,
        _generation: &ViewGeneration,
    ) -> Result<std::collections::BTreeMap<String, ItemSummary>, ConnectError> {
        Ok(std::collections::BTreeMap::new())
    }

    /// Compute latest semantic mtime_ns per group key for `native` directory entries.
    async fn group_latest_mtimes(
        &self,
        _selection: &Selection,
        _key: &Grouping,
        _groups: &[GroupValue],
    ) -> Result<std::collections::BTreeMap<String, i64>, ConnectError> {
        Ok(std::collections::BTreeMap::new())
    }

    /// List subdirectories and direct files under a `LocationTree` directory.
    async fn location_children(
        &self,
        _selection: Selection,
        _tree: LocationTreeSpec,
        _components: Vec<String>,
        _after: String,
        _limit: u32,
    ) -> Result<LocationTreePage, ConnectError> {
        Err(plan::invalid("location tree read is not supported"))
    }

    /// Cold lookup of matching subdirectories and files in a `LocationTree` directory.
    async fn location_lookup(
        &self,
        _selection: Selection,
        _tree: LocationTreeSpec,
        _components: Vec<String>,
        _base: String,
        _name: names::NameTemplate,
        _providers: Vec<presets::ProviderViewSpec>,
    ) -> Result<Vec<LocationTreeRow>, ConnectError> {
        Err(plan::invalid("location tree lookup is not supported"))
    }

    /// List similarity cluster member assertions ordered by an indexed integer edge property,
    /// batch-resolving each member File's live `(work, artifact, binding)` representation.
    async fn cluster_members(
        &self,
        _selection: Selection,
        _relation: String,
        _order_path: Vec<String>,
        _after: String,
        _limit: u32,
    ) -> Result<ClusterMemberPage, ConnectError> {
        Err(plan::invalid("cluster members read is not supported"))
    }

    /// Find the smallest positive integer value of `key_path` strictly greater
    /// than `min_exclusive` among units matching `selection` using a `LIMIT 1`
    /// ordered member probe (avoiding materializing/sorting all remaining groups).
    async fn next_cluster_bucket_num(
        &self,
        _selection: Selection,
        _key_path: Vec<String>,
        _min_exclusive: u64,
    ) -> Result<Option<u64>, ConnectError> {
        Err(plan::invalid("cluster bucket probe is not supported"))
    }
}

/// Narrow property set hydrated by view templates and collision sorting.
/// Deliberately excludes non-view properties (`trove:ext`, `trove:summary`,
/// `trove:body_format`, `trove:user_note`, `trove:locked_fields`) so slow-batch
/// metadata enrichment stays outside `ViewFootprint.properties` and hits
/// `Scope::Unchanged`.
pub const HYDRATION_PATHS: [&str; 24] = [
    "trove:source_rel_path",
    "trove:source_parent_dir",
    "trove:source_root_id",
    "trove:source_provider",
    "trove:source_key",
    "trove:source_host",
    "trove:media_kind",
    "trove:media_mime",
    "trove:media_role",
    "trove:display_unit_ref",
    "trove:page_ordinal",
    "trove:variant_key",
    "trove:is_preferred",
    "trove:presentation_facts",
    "trove:date_facts",
    "trove:role",
    "trove:time:first_import_ms",
    "trove:date:first_import_day",
    "trove:time:latest_import_ms",
    "trove:date:latest_import_day",
    "trove:time:published_ms",
    "trove:date:published_day",
    "trove:time:content_created_ms",
    "trove:date:content_created_day",
];

impl Selection {
    /// Apply a final-unit restriction early only when it is also the input
    /// unit. Dates still belong to that same Item, so indexed branch/name
    /// predicates can drive selection before date reduction. Ref/path and
    /// composite selections must keep their final-unit constraint here.
    pub(super) fn narrow_units(&mut self, predicate: ItemPredicate) {
        if self.unit == DateUnitSelector::Identity && !self.is_composite() {
            self.query.predicate = plan::predicate_and(self.query.predicate.clone(), predicate);
        } else {
            self.unit_predicate = plan::predicate_and(self.unit_predicate.clone(), predicate);
        }
    }
    fn is_composite(&self) -> bool {
        self.binding.is_some() || self.occurrence.is_some()
    }
    fn pair_steps(&self) -> Option<Vec<DateRelationStep>> {
        self.binding
            .as_ref()
            .map(|step| vec![step.clone()])
            .or_else(|| {
                self.occurrence
                    .as_ref()
                    .map(|query| vec![query.path.clone(), query.file.clone()])
            })
    }
    fn assertion_selection(
        &self,
        steps: Vec<DateRelationStep>,
    ) -> Result<ItemAssertionSelection, ConnectError> {
        if !self.is_composite() {
            return Ok(ItemAssertionSelection {
                scope: self.scope()?,
                steps,
                groups: Vec::new(),
                dates: None,
                expected: read_version(&self.generation),
            });
        }
        // Composite groups and date owners belong to the pair relation. Keeping
        // them out of the anchor Item scope prevents Item-count/date substitution.
        let dates = self.date_query()?;
        Ok(ItemAssertionSelection {
            scope: ItemSelectionScope {
                selection: ItemSelection::Query {
                    query: self.query.clone(),
                },
                groups: Vec::new(),
                unit_predicate: self.unit_predicate.clone(),
                generation: serde_json::to_string(&self.generation)
                    .map_err(|_| plan::invalid("generation encoding"))?,
            },
            steps,
            groups: self
                .groups
                .iter()
                .chain(&self.date_sources)
                .cloned()
                .collect(),
            dates: Some(ItemAssertionDates {
                fields: dates.fields,
                reduce: dates.reduce,
                constraints: dates.constraints,
                group_tz: dates.group_tz,
                filter: self.filter.clone(),
            }),
            expected: read_version(&self.generation),
        })
    }

    fn date_query(&self) -> Result<DateQuery, ConnectError> {
        let sources = self
            .date_sources
            .iter()
            .chain(&self.groups)
            .filter(|&_| !self.is_composite())
            .cloned()
            .collect::<Vec<_>>();
        let constraints = self
            .minimum_date
            .as_ref()
            .map(|minimum| {
                let DateGroupKey::Day { year, month, day } = minimum.day else {
                    return Err(plan::invalid("minimum date requires a civil day"));
                };
                let day = crate::library::catalog::normalize::civil_day(
                    i32::from(year),
                    u32::from(month),
                    u32::from(day),
                )
                .ok_or_else(|| plan::invalid("minimum date is outside the civil calendar"))?;
                let field =
                    super::lower::date_fields(std::slice::from_ref(&minimum.field), &sources)?
                        .pop()
                        .ok_or_else(|| plan::invalid("missing minimum date field"))?;
                Ok(weft_core::items::DateConstraint {
                    field,
                    reduce: minimum.reduce,
                    filter: DateMemberFilter::CalendarRange {
                        start_day: Some(day),
                        end_day: None,
                    },
                })
            })
            .transpose()?
            .into_iter()
            .collect();
        Ok(DateQuery {
            query: self.query.clone(),
            unit: self.unit.clone(),
            fields: super::lower::date_fields(&self.dates.fields, &sources)?,
            constraints,
            reduce: self.dates.reduce,
            group_tz: self.dates.group_tz.clone(),
            generation: serde_json::to_string(&self.generation)
                .map_err(|_| plan::invalid("generation encoding"))?,
        })
    }

    fn calendar_scope(&self) -> Result<ItemSelectionScope, ConnectError> {
        let mut scope = self.scope()?;
        scope.selection = ItemSelection::Dated {
            selection: self.date_query()?,
            filter: self.filter.clone(),
        };
        Ok(scope)
    }

    fn scope(&self) -> Result<ItemSelectionScope, ConnectError> {
        let selection = if self.minimum_date.is_none()
            && self.filter == DateMemberFilter::All
            && self.unit == DateUnitSelector::Identity
        {
            ItemSelection::Query {
                query: self.query.clone(),
            }
        } else {
            // The shared selection owns the final-unit constraints; do not apply
            // them to the input candidates before a Ref/path unit projection.
            ItemSelection::Dated {
                selection: self.date_query()?,
                filter: self.filter.clone(),
            }
        };
        Ok(ItemSelectionScope {
            selection,
            groups: self.groups.clone(),
            unit_predicate: self.unit_predicate.clone(),
            generation: serde_json::to_string(&self.generation)
                .map_err(|_| plan::invalid("generation encoding"))?,
        })
    }
}

impl<R: QueryRead> ViewRead for R {
    async fn occurrences(
        &self,
        selection: Selection,
        order: Vec<ItemQueryOrder>,
        filter: Option<FileNamePredicate>,
        after: String,
        limit: u32,
    ) -> Result<OccurrencePage, ConnectError> {
        plan::page_limit(&after, limit)?;
        if selection.occurrence.is_none() {
            return Err(plan::invalid("missing occurrence selection"));
        }
        let mut selection = selection;
        let mut steps = selection
            .pair_steps()
            .ok_or_else(|| plan::invalid("missing occurrence path"))?;
        if let Some(filter) = filter {
            selection.query.predicate =
                plan::predicate_and(selection.query.predicate, filter.owner);
            let terminal = steps
                .last_mut()
                .ok_or_else(|| plan::invalid("missing occurrence file"))?;
            terminal.target_predicate =
                plan::predicate_and(terminal.target_predicate.clone(), filter.file);
        }
        let relation = steps
            .last()
            .ok_or_else(|| plan::invalid("empty occurrence path"))?
            .relation
            .clone();
        let page = self
            .assertions_raw(SelectionAssertions {
                space: self.space(),
                request: ItemAssertionRequest {
                    selection: selection.assertion_selection(steps)?,
                    order: assertion_order(order)?,
                    identity: None,
                    after,
                    limit,
                },
            })
            .await?;
        check_version(
            &selection.generation,
            &page.version.epoch,
            page.version.change_head,
        )?;
        let owners = page
            .entries
            .iter()
            .map(|row| PropertyOwner::Item {
                id: row.unit_id.clone(),
            })
            .collect();
        let properties = self.properties(owners, &selection.generation).await?;
        if properties.len() != page.entries.len() {
            return Err(plan::invalid("occurrence hydration length"));
        }
        let entries = page
            .entries
            .into_iter()
            .zip(properties)
            .map(|(row, properties)| {
                if properties.owner
                    != (PropertyOwner::Item {
                        id: row.unit_id.clone(),
                    })
                    || row.edge.relation != relation
                    || !row.edge.alive
                    || !row.edge.visible
                    || row.edge.child != row.item.id
                    || row.item.file.is_none()
                {
                    return Err(plan::invalid("invalid source occurrence witness"));
                }
                Ok(OccurrenceRow {
                    source: row.unit_id,
                    path: row.edge.parent,
                    binding: row.edge.id,
                    file: row.item,
                    properties: properties.properties,
                    field_used: row.field_used,
                    family: row.family,
                })
            })
            .collect::<Result<_, ConnectError>>()?;
        Ok(OccurrencePage {
            entries,
            through: page.through,
            has_more: page.has_more,
        })
    }
    async fn state(&self) -> Result<ViewReadState, ConnectError> {
        self.read_state().await
    }

    async fn groups(
        &self,
        selection: Selection,
        key: Grouping,
        parent: Option<DateGroupKey>,
        direction: crate::library::ItemSortDirection,
        after: String,
        limit: u32,
    ) -> Result<GroupPage, ConnectError> {
        plan::page_limit(&after, limit)?;
        let Grouping::Calendar { granularity } = key else {
            let page = if let Some(steps) = selection.pair_steps() {
                self.assertion_groups_raw(AssertionGroups {
                    space: self.space(),
                    request: ItemAssertionGroupRequest {
                        selection: selection.assertion_selection(steps)?,
                        selector: selector(&key)?,
                        direction,
                        after,
                        limit,
                    },
                })
                .await?
            } else {
                self.groups_raw(SelectionGroups {
                    space: self.space(),
                    request: ItemGroupRequest {
                        scope: selection.scope()?,
                        selector: selector(&key)?,
                        direction,
                        after,
                        limit,
                    },
                })
                .await?
            };
            check_version(
                &selection.generation,
                &page.version.epoch,
                page.version.change_head,
            )?;
            let ids = page
                .entries
                .iter()
                .filter_map(|key| match key {
                    ItemGroupKey::Target { id } => Some(id.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            let titles = summaries(self, ids).await?;
            let entries = page
                .entries
                .into_iter()
                .map(|key| {
                    let (key, title) = match key {
                        ItemGroupKey::Target { id } => {
                            let title = titles.get(&id).ok_or_else(plan::stale)?.title.clone();
                            (GroupValue::Item { id }, title)
                        }
                        ItemGroupKey::Scalar { value } => {
                            let title = scalar_title(&value)?;
                            (GroupValue::Scalar { value }, title)
                        }
                        ItemGroupKey::Missing => (GroupValue::Missing, "unknown".into()),
                    };
                    Ok(GroupRow { key, title })
                })
                .collect::<Result<Vec<_>, ConnectError>>()?;
            return Ok(GroupPage {
                entries,
                through: page.through,
                has_more: page.has_more,
            });
        };
        if parent.is_none() && granularity != DateGranularity::Year {
            return Box::pin(super::calendar::flat_groups(
                self,
                selection,
                granularity,
                direction,
                after,
                limit,
            ))
            .await;
        }
        let page = if let Some(steps) = selection.pair_steps() {
            self.assertion_calendar_raw(AssertionDateGroups {
                space: self.space(),
                request: ItemAssertionDateGroupRequest {
                    selection: selection.assertion_selection(steps)?,
                    granularity,
                    parent,
                    direction,
                    after,
                    limit,
                },
            })
            .await?
        } else {
            self.calendar_groups_raw(SelectionDateGroups {
                space: self.space(),
                request: ItemSelectionDateGroupRequest {
                    scope: selection.calendar_scope()?,
                    granularity,
                    parent,
                    direction,
                    after,
                    limit,
                    expected: read_version(&selection.generation),
                },
            })
            .await?
        };
        check_version(
            &selection.generation,
            &page.version.epoch,
            page.version.change_head,
        )?;
        Ok(GroupPage {
            entries: page
                .entries
                .into_iter()
                .map(|key| GroupRow {
                    title: calendar_name(key),
                    key: GroupValue::Date { key },
                })
                .collect(),
            through: page.through,
            has_more: page.has_more,
        })
    }

    async fn members(
        &self,
        selection: Selection,
        order: Vec<ItemQueryOrder>,
        after: String,
        limit: u32,
    ) -> Result<DateMemberPage, ConnectError> {
        if selection.is_composite() {
            return Err(plan::invalid(
                "Item members cannot represent assertion pairs",
            ));
        }
        plan::page_limit(&after, limit)?;
        let page = self
            .members_raw(SelectionMembers {
                space: self.space(),
                request: ItemSelectionMemberRequest {
                    scope: selection.scope()?,
                    order,
                    after,
                    limit,
                },
            })
            .await?;
        check_version(
            &selection.generation,
            &page.version.epoch,
            page.version.change_head,
        )?;
        if page.entries.is_empty() {
            return Ok(DateMemberPage {
                entries: Vec::new(),
                through: page.through,
                has_more: page.has_more,
            });
        }
        // Metadata-only enrichment of the already selected final page. It does
        // not select/filter/order members in Rust and never issues per-unit reads.
        let mut dates = selection.date_query()?;
        dates.query = ItemQuery {
            scope: crate::library::ItemQueryScope::All,
            predicate: ItemPredicate::Ids {
                ids: page.entries.iter().map(|row| row.id.clone()).collect(),
            },
            order: Vec::new(),
        };
        dates.unit = DateUnitSelector::Identity;
        let metadata = self
            .date_members_raw(DateMembers {
                space: self.space(),
                request: DateMemberRequest {
                    selection: dates,
                    filter: DateMemberFilter::All,
                    order: Vec::new(),
                    after: String::new(),
                    limit: 128,
                },
            })
            .await?;
        if metadata.has_more || metadata.entries.len() != page.entries.len() {
            return Err(plan::stale());
        }
        let mut metadata = metadata
            .entries
            .into_iter()
            .map(|row| (row.item.id.clone(), row))
            .collect::<std::collections::BTreeMap<_, _>>();
        let entries = page
            .entries
            .into_iter()
            .map(|item| {
                let row = metadata.remove(&item.id).ok_or_else(plan::stale)?;
                Ok(weft_core::items::DateMember {
                    item,
                    field_used: row.field_used,
                    family: row.family,
                })
            })
            .collect::<Result<_, ConnectError>>()?;
        Ok(DateMemberPage {
            entries,
            through: page.through,
            has_more: page.has_more,
        })
    }

    async fn next_cluster_bucket_num(
        &self,
        mut selection: Selection,
        key_path: Vec<String>,
        min_exclusive: u64,
    ) -> Result<Option<u64>, ConnectError> {
        if selection.is_composite() {
            return Err(plan::invalid(
                "cluster buckets cannot run over assertion pairs",
            ));
        }
        if min_exclusive >= i64::MAX as u64 {
            return Ok(None);
        }
        selection.narrow_units(plan::cluster_bucket_gt_predicate(&key_path, min_exclusive));
        let page = self
            .members_raw(SelectionMembers {
                space: self.space(),
                request: ItemSelectionMemberRequest {
                    scope: selection.scope()?,
                    order: vec![ItemQueryOrder::Time {
                        path: key_path.clone(),
                        direction: crate::library::ItemSortDirection::Asc,
                    }],
                    after: String::new(),
                    limit: 1,
                },
            })
            .await?;
        check_version(
            &selection.generation,
            &page.version.epoch,
            page.version.change_head,
        )?;
        let Some(first) = page.entries.into_iter().next() else {
            return Ok(None);
        };
        let expected = read_version(&selection.generation);
        let props = self
            .properties_raw(ReadItemProperties {
                space: self.space(),
                request: ItemPropertyReadRequest {
                    owners: vec![ItemPropertyOwner::Item { id: first.id }],
                    paths: vec![key_path.clone()],
                    expected: expected.clone(),
                },
            })
            .await?;
        if props.version != expected {
            return Err(plan::stale());
        }
        let value = props
            .entries
            .into_iter()
            .next()
            .and_then(|entry| {
                entry
                    .values
                    .into_iter()
                    .find(|v| v.path == key_path)
                    .and_then(|v| v.value)
            })
            .ok_or_else(plan::stale)?;
        let num = value
            .as_i64()
            .filter(|&n| n >= 1 && (n as u64) > min_exclusive)
            .map(|n| n as u64)
            .ok_or_else(|| plan::invalid("cluster bucket key must be a positive integer"))?;
        Ok(Some(num))
    }

    async fn count(&self, selection: Selection, threshold: u32) -> Result<DateCount, ConnectError> {
        if let Some(steps) = selection.pair_steps() {
            return self
                .assertion_count_raw(CountSelectionAssertions {
                    space: self.space(),
                    request: ItemAssertionCountRequest {
                        selection: selection.assertion_selection(steps)?,
                        mode: DateCountMode::Threshold { threshold },
                    },
                })
                .await;
        }
        self.count_raw(CountSelectionMembers {
            space: self.space(),
            request: ItemSelectionCountRequest {
                scope: selection.scope()?,
                mode: DateCountMode::Threshold { threshold },
            },
        })
        .await
    }

    async fn properties(
        &self,
        owners: Vec<PropertyOwner>,
        generation: &ViewGeneration,
    ) -> Result<Vec<PropertyRow>, ConnectError> {
        if owners.len() > 128 {
            return Err(plan::invalid("hydration owner budget exceeded"));
        }
        let expected = ItemReadVersion {
            epoch: generation.epoch.clone(),
            change_head: generation.change_head,
        };
        let page = self
            .properties_raw(ReadItemProperties {
                space: self.space(),
                request: ItemPropertyReadRequest {
                    owners: owners
                        .into_iter()
                        .map(|owner| match owner {
                            PropertyOwner::Item { id } => ItemPropertyOwner::Item { id },
                            PropertyOwner::Edge { id } => ItemPropertyOwner::Edge { id },
                        })
                        .collect(),
                    paths: HYDRATION_PATHS
                        .iter()
                        .map(|path| vec![(*path).into()])
                        .collect(),
                    expected: expected.clone(),
                },
            })
            .await?;
        if page.version != expected {
            return Err(plan::stale());
        }
        page.entries
            .into_iter()
            .map(|entry| {
                let owner = match entry.owner {
                    ItemPropertyOwner::Item { id } => PropertyOwner::Item { id },
                    ItemPropertyOwner::Edge { id } => PropertyOwner::Edge { id },
                };
                let mut properties = ItemProperties::new();
                for value in entry.values {
                    if value.path.len() != 1 || !HYDRATION_PATHS.contains(&value.path[0].as_str()) {
                        return Err(plan::invalid("unexpected hydration path"));
                    }
                    if let Some(value_data) = value.value {
                        properties.insert(value.path[0].clone(), value_data);
                    }
                }
                Ok(PropertyRow { owner, properties })
            })
            .collect()
    }

    async fn creator_names(
        &self,
        selection: &Selection,
        owners: &[(String, String)],
    ) -> Result<std::collections::BTreeMap<String, Option<String>>, ConnectError> {
        if owners.len() > 128 {
            return Err(plan::invalid("creator hydration owner budget exceeded"));
        }
        let expected = read_version(&selection.generation);
        let mut names = std::collections::BTreeMap::new();
        let mut by_role: std::collections::BTreeMap<&str, Vec<String>> =
            std::collections::BTreeMap::new();
        for (id, role) in owners {
            by_role.entry(role.as_str()).or_default().push(id.clone());
        }
        // This partitions the selected page only; each SQL operation chooses a
        // first witness independently per unit, never a global first N edges.
        for (role, unit_ids) in by_role {
            let path = selector(&presets::creator_group(role))?;
            let ItemGroupSelector::Target { mut steps } = path.clone() else {
                unreachable!()
            };
            for group in selection
                .groups
                .iter()
                .filter(|group| group.selector == path)
            {
                let selected = match &group.key {
                    ItemGroupKey::Target { id } => ItemPredicate::Ids {
                        ids: vec![id.clone()],
                    },
                    ItemGroupKey::Missing => ItemPredicate::Or {
                        predicates: Vec::new(),
                    },
                    _ => return Err(plan::invalid("invalid creator group key")),
                };
                let terminal = steps
                    .last_mut()
                    .ok_or_else(|| plan::invalid("empty creator path"))?;
                terminal.target_predicate =
                    plan::predicate_and(terminal.target_predicate.clone(), selected);
            }
            let page = self
                .first_related_raw(FirstRelated {
                    space: self.space(),
                    request: ItemFirstRelatedRequest {
                        unit_ids: unit_ids.clone(),
                        steps,
                        expected: expected.clone(),
                    },
                })
                .await?;
            if page.version != expected || page.entries.len() != unit_ids.len() {
                return Err(plan::stale());
            }
            for (unit, row) in unit_ids.into_iter().zip(page.entries) {
                if row.unit_id != unit || row.target.is_some() != row.edge_id.is_some() {
                    return Err(plan::stale());
                }
                if let Some(edge) = &row.edge_id {
                    names::canonical_uuid(edge)?;
                }
                let name = row.target.map(|target| target.title);
                if let Some(previous) = names.insert(unit, name.clone())
                    && previous != name
                {
                    return Err(plan::stale());
                }
            }
        }
        Ok(names)
    }

    async fn representations(
        &self,
        selection: Selection,
        policy: RepresentationPolicy,
        filter: Option<FileNamePredicate>,
        after: String,
        limit: u32,
    ) -> Result<RepresentationPage, ConnectError> {
        let mut artifact_step = presets::step(
            &policy.artifacts,
            crate::library::ItemRelationDirection::Outgoing,
            Default::default(),
        );
        if let Some(predicate) = policy.artifact_predicate {
            artifact_step.target_predicate =
                plan::predicate_and(artifact_step.target_predicate, predicate);
        }
        let steps = vec![artifact_step, binding_step(&policy.files, &policy.roles)?];
        read_bindings(
            self,
            selection,
            steps,
            policy.order,
            filter,
            (after, limit),
            true,
        )
        .await
    }

    async fn bindings(
        &self,
        selection: Selection,
        policy: BindingPolicy,
        filter: Option<FileNamePredicate>,
        after: String,
        limit: u32,
    ) -> Result<RepresentationPage, ConnectError> {
        let (step, order) = direct_binding_step(&policy)?;
        read_bindings(
            self,
            selection,
            vec![step],
            order,
            filter,
            (after, limit),
            false,
        )
        .await
    }

    async fn source_tree(
        &self,
        selection: Selection,
        source: SourceTree,
        position: Option<SourceTreePosition>,
        identity: Option<SourceTreeIdentity>,
        after: String,
        limit: u32,
    ) -> Result<SourceTreePage, ConnectError> {
        use weft_core::items::{
            ItemSourceChild, ItemSourceChildIdentity, ItemSourceChildrenRequest,
            ItemSourceFileIdentity, ItemSourcePathPosition, SourceChildren,
        };
        plan::page_limit(&after, limit)?;
        let identity = match identity {
            None => None,
            Some(SourceTreeIdentity::Namespace { namespace }) => {
                Some(ItemSourceChildIdentity::Namespace {
                    namespace_id: namespace,
                })
            }
            Some(SourceTreeIdentity::File {
                source,
                path,
                binding,
            }) => {
                let parent = position
                    .as_ref()
                    .ok_or_else(|| plan::invalid("file lookup requires a namespace parent"))?;
                Some(ItemSourceChildIdentity::File {
                    identity: ItemSourceFileIdentity {
                        namespace_id: parent.namespace.clone(),
                        source_id: source,
                        path_id: path,
                        edge_id: binding,
                    },
                })
            }
            Some(SourceTreeIdentity::Files {
                source_predicate,
                file_predicate,
            }) => Some(ItemSourceChildIdentity::Files {
                source_predicate,
                file_predicate,
            }),
            Some(SourceTreeIdentity::Directory { value_hash }) => {
                Some(ItemSourceChildIdentity::DirectoryHash {
                    value_hash,
                    component_path: source.component_path.clone(),
                })
            }
            Some(SourceTreeIdentity::DirectoryPrefix { value_prefix }) => {
                Some(ItemSourceChildIdentity::DirectoryPrefix {
                    value_prefix,
                    component_path: source.component_path.clone(),
                })
            }
        };
        let page = self
            .source_children_raw(SourceChildren {
                space: self.space(),
                request: ItemSourceChildrenRequest {
                    scope: selection.scope()?,
                    source_steps: source.source.clone(),
                    namespace_relation: source.namespace_relation.clone(),
                    path_relation: source.path_relation.clone(),
                    file_relation: source.file_relation.clone(),
                    path: source.path.clone(),
                    position: position.as_ref().map(|p| ItemSourcePathPosition {
                        namespace_id: p.namespace.clone(),
                        components: p.components.clone(),
                    }),
                    identity,
                    after,
                    limit,
                    expected: read_version(&selection.generation),
                },
            })
            .await?;
        check_version(
            &selection.generation,
            &page.version.epoch,
            page.version.change_head,
        )?;
        let owners: Vec<_> = page
            .entries
            .iter()
            .filter_map(|row| match row {
                ItemSourceChild::File { identity, .. } => Some(ItemPropertyOwner::Item {
                    id: identity.source_id.clone(),
                }),
                _ => None,
            })
            .collect();
        let mut paths = HYDRATION_PATHS
            .iter()
            .map(|path| vec![(*path).into()])
            .collect::<Vec<Vec<String>>>();
        paths.push(source.path.clone());
        let hydrated = self
            .properties_raw(ReadItemProperties {
                space: self.space(),
                request: ItemPropertyReadRequest {
                    owners: owners.clone(),
                    paths: paths.clone(),
                    expected: page.version.clone(),
                },
            })
            .await?;
        if hydrated.version != page.version || hydrated.entries.len() != owners.len() {
            return Err(plan::stale());
        }
        let mut values = Vec::new();
        for (row, owner) in hydrated.entries.into_iter().zip(owners) {
            if row.owner != owner || row.values.len() != paths.len() {
                return Err(plan::invalid("source hydration shape"));
            }
            let mut properties = ItemProperties::new();
            let mut relative_path = None;
            for (index, (value, path)) in row.values.into_iter().zip(&paths).enumerate() {
                if &value.path != path {
                    return Err(plan::invalid("source hydration path"));
                }
                if index == HYDRATION_PATHS.len() {
                    relative_path = value
                        .value
                        .and_then(|value| value.as_str().map(str::to_owned));
                } else if let Some(value) = value.value {
                    properties.insert(path[0].clone(), value);
                }
            }
            values.push((
                properties,
                relative_path.ok_or_else(|| plan::invalid("source path is not a String"))?,
            ));
        }
        let mut values = values.into_iter();
        let entries = page
            .entries
            .into_iter()
            .map(|row| {
                Ok(match row {
                    ItemSourceChild::Namespace { item } => SourceTreeRow::Namespace { item },
                    ItemSourceChild::Directory { position } => SourceTreeRow::Directory {
                        position: SourceTreePosition {
                            namespace: position.namespace_id,
                            components: position.components,
                        },
                    },
                    ItemSourceChild::File {
                        identity,
                        component,
                        item,
                        edge,
                    } => {
                        let parent = position
                            .as_ref()
                            .ok_or_else(|| plan::invalid("file outside namespace"))?;
                        if identity.namespace_id != parent.namespace
                            || identity.path_id != edge.parent
                            || identity.edge_id != edge.id
                        {
                            return Err(plan::invalid("source file witness identity mismatch"));
                        }
                        let mut components = parent.components.clone();
                        components.push(component);
                        let (properties, relative_path) = values
                            .next()
                            .ok_or_else(|| plan::invalid("missing source hydration"))?;
                        SourceTreeRow::File {
                            position: SourceTreePosition {
                                namespace: identity.namespace_id,
                                components,
                            },
                            source: identity.source_id,
                            path: identity.path_id,
                            edge,
                            file: item,
                            properties,
                            relative_path,
                        }
                    }
                })
            })
            .collect::<Result<_, ConnectError>>()?;
        Ok(SourceTreePage {
            entries,
            through: page.through,
            has_more: page.has_more,
        })
    }

    async fn namespace_name_candidates(
        &self,
        selection: Selection,
        source: SourceTree,
        base: String,
    ) -> Result<Vec<SourceTreeRow>, ConnectError> {
        let (value, prefix) = readable_names::decode(&base)?;
        let page = self
            .query_items(
                ItemQuery {
                    scope: crate::library::ItemQueryScope::All,
                    predicate: ItemPredicate::Title { value, prefix },
                    order: Vec::new(),
                },
                String::new(),
                readable_names::BUCKET_LIMIT,
            )
            .await?;
        if page.has_more {
            return Err(super::executor::name_capacity());
        }
        let mut entries = Vec::new();
        for row in page.entries {
            // A title candidate is not proof of membership. Recheck its exact
            // namespace UUID against the entire retained source selection.
            let page = self
                .source_tree(
                    selection.clone(),
                    source.clone(),
                    None,
                    Some(SourceTreeIdentity::Namespace {
                        namespace: row.item.id,
                    }),
                    String::new(),
                    1,
                )
                .await?;
            if page.has_more {
                return Err(plan::stale());
            }
            entries.extend(page.entries);
        }
        Ok(entries)
    }

    async fn namespace_title_budget(&self, bases: Vec<String>) -> Result<bool, ConnectError> {
        for chunk in bases.chunks(8) {
            let predicates = chunk
                .iter()
                .map(|base| {
                    let (value, prefix) = readable_names::decode(base)?;
                    Ok(ItemPredicate::Title { value, prefix })
                })
                .collect::<Result<Vec<_>, ConnectError>>()?;
            // The original inverse bounds *all* Items with a matching title,
            // before restricting to visible namespaces. An exhausted union
            // proves that bound independently for every base in this chunk.
            let page = self
                .query_items(
                    ItemQuery {
                        scope: crate::library::ItemQueryScope::All,
                        predicate: ItemPredicate::Or { predicates },
                        order: Vec::new(),
                    },
                    String::new(),
                    readable_names::BUCKET_LIMIT,
                )
                .await?;
            if page.has_more {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn group_name_candidates(
        &self,
        selection: Selection,
        key: Grouping,
        base: String,
    ) -> Result<Vec<GroupRow>, ConnectError> {
        let (value, prefix) = readable_names::decode(&base)?;
        let mut rows = Vec::new();
        match &key {
            Grouping::Relation { steps } | Grouping::NamedRelation { steps, .. } => {
                // Restrict the target witness itself, not merely units that
                // happen to have another relation with the requested title.
                let mut steps = steps.clone();
                let terminal = steps
                    .last_mut()
                    .ok_or_else(|| plan::invalid("empty group path"))?;
                let title = match &key {
                    Grouping::NamedRelation { name, .. } => {
                        readable_names::title_predicate(&base, name)?
                    }
                    _ => ItemPredicate::Title {
                        value: value.clone(),
                        prefix,
                    },
                };
                terminal.target_predicate =
                    plan::predicate_and(terminal.target_predicate.clone(), title);
                let narrowed = Grouping::Relation { steps };
                let mut selected = selection.clone();
                selected.narrow_units(ItemPredicate::Not {
                    predicate: Box::new(group_predicate(&ItemGroupConstraint {
                        selector: selector(&narrowed)?,
                        key: ItemGroupKey::Missing,
                    })?),
                });
                let page = self
                    .groups(
                        selected,
                        narrowed,
                        None,
                        crate::library::ItemSortDirection::Asc,
                        String::new(),
                        readable_names::BUCKET_LIMIT,
                    )
                    .await?;
                if page.has_more {
                    return Err(super::executor::name_capacity());
                }
                rows.extend(
                    page.entries
                        .into_iter()
                        .filter(|row| !matches!(row.key, GroupValue::Missing)),
                );
            }
            Grouping::Property { .. } => {
                // Scalar display spellings are reversible within the component
                // budget. Probe every scalar type sharing this spelling; string
                // "1", integer 1 and float 1 remain distinct group identities.
                if prefix {
                    return Err(super::executor::name_capacity());
                }
                let mut values = vec![crate::library::ItemScalar::String(value.clone())];
                if value == "null" {
                    values.push(crate::library::ItemScalar::Null);
                }
                if let Ok(v) = value.parse::<bool>() {
                    values.push(crate::library::ItemScalar::Bool(v));
                }
                if let Ok(v) = value.parse::<i64>() {
                    values.push(crate::library::ItemScalar::Integer(v));
                } else if let Ok(v) = value.parse::<u64>() {
                    values.push(crate::library::ItemScalar::Unsigned(v));
                }
                if let Ok(v) = value.parse::<f64>()
                    && v.is_finite()
                {
                    values.push(crate::library::ItemScalar::Float(v));
                }
                let mut identities = std::collections::BTreeSet::new();
                for value in values {
                    let (value_kind, value_hash) = names::scalar_identity(&value)?;
                    if !identities.insert((value_kind.clone(), value_hash.clone())) {
                        continue;
                    }
                    let expected = read_version(&selection.generation);
                    let result = if let Some(steps) = selection.pair_steps() {
                        self.assertion_lookup_raw(LookupAssertionGroup {
                            space: self.space(),
                            request: ItemAssertionGroupLookupRequest {
                                selection: selection.assertion_selection(steps)?,
                                selector: selector(&key)?,
                                value_kind,
                                value_hash,
                            },
                        })
                        .await?
                    } else {
                        self.lookup_group_raw(LookupSelectionGroup {
                            space: self.space(),
                            request: ItemGroupLookupRequest {
                                scope: selection.scope()?,
                                selector: selector(&key)?,
                                value_kind,
                                value_hash,
                                expected: expected.clone(),
                            },
                        })
                        .await?
                    };
                    if result.version != expected {
                        return Err(plan::stale());
                    }
                    for key in result.entries {
                        let ItemGroupKey::Scalar { value } = key else {
                            return Err(plan::invalid("unexpected scalar lookup key"));
                        };
                        rows.push(GroupRow {
                            title: scalar_title(&value)?,
                            key: GroupValue::Scalar { value },
                        });
                    }
                }
            }
            Grouping::Calendar { .. } => {
                return Err(plan::invalid("calendar lookup uses calendar keys"));
            }
        }
        if value == "unknown" && !prefix {
            let mut missing = selection;
            missing.groups.push(ItemGroupConstraint {
                selector: selector(&key)?,
                key: ItemGroupKey::Missing,
            });
            if self.count(missing, 1).await?.value != 0 {
                rows.push(GroupRow {
                    key: GroupValue::Missing,
                    title: "unknown".into(),
                });
            }
        }
        let mut matched = std::collections::BTreeMap::new();
        for row in rows {
            if matches!(key, Grouping::NamedRelation { .. })
                || super::executor::group_name(&row)? == base
            {
                let identity =
                    serde_json::to_string(&row.key).map_err(|_| plan::invalid("group identity"))?;
                matched.insert(identity, row);
            }
        }
        if matched.len() > readable_names::BUCKET_LIMIT as usize {
            return Err(super::executor::name_capacity());
        }
        Ok(matched.into_values().collect())
    }

    async fn item_summaries(
        &self,
        ids: Vec<String>,
        _generation: &ViewGeneration,
    ) -> Result<std::collections::BTreeMap<String, ItemSummary>, ConnectError> {
        summaries(self, ids).await
    }

    async fn group_latest_mtimes(
        &self,
        selection: &Selection,
        key: &Grouping,
        groups: &[GroupValue],
    ) -> Result<std::collections::BTreeMap<String, i64>, ConnectError> {
        let mut out = std::collections::BTreeMap::new();
        if groups.is_empty() || selection.groups.len() >= 8 {
            return Ok(out);
        }
        let selector = match selector(key) {
            Ok(sel) => sel,
            Err(_) => return Ok(out),
        };
        let mut resolved = std::collections::BTreeSet::new();
        let batch_tz = date_layout::resolve_group_tz(&selection.dates.group_tz);
        let unit_prefix_len = selection
            .dates
            .fields
            .iter()
            .take_while(|field| {
                field.source == DateSourceSelector::Unit
                    && field.instant_path.as_deref().is_none_or(
                        |path| matches!(path, [key] if HYDRATION_PATHS.contains(&key.as_str())),
                    )
                    && field.civil_path.as_deref().is_none_or(
                        |path| matches!(path, [key] if HYDRATION_PATHS.contains(&key.as_str())),
                    )
            })
            .count();
        let all_unit_dates =
            !selection.dates.fields.is_empty() && unit_prefix_len == selection.dates.fields.len();

        if !selection.is_composite()
            && unit_prefix_len > 0
            && let Some(tz) = batch_tz.as_ref()
        {
            let unit_fields = &selection.dates.fields[..unit_prefix_len];
            match key {
                Grouping::Relation { steps } | Grouping::NamedRelation { steps, .. }
                    if !steps.is_empty() =>
                {
                    let target_ids: Vec<String> = groups
                        .iter()
                        .filter_map(|value| match value {
                            GroupValue::Item { id } => Some(id.clone()),
                            _ => None,
                        })
                        .collect::<std::collections::BTreeSet<_>>()
                        .into_iter()
                        .collect();
                    if !target_ids.is_empty() && target_ids.len() <= 128 {
                        for chunk in target_ids.chunks(32) {
                            batch_relation_group_mtimes(
                                self,
                                selection,
                                steps,
                                chunk,
                                unit_fields,
                                all_unit_dates,
                                tz,
                                &mut out,
                                &mut resolved,
                            )
                            .await?;
                        }
                    }
                }
                Grouping::Property {
                    source: DateSourceSelector::Unit,
                    path,
                } if all_unit_dates
                    && path.len() == 1
                    && HYDRATION_PATHS.contains(&path[0].as_str()) =>
                {
                    batch_property_group_mtimes(
                        self,
                        selection,
                        &path[0],
                        groups,
                        tz,
                        &mut out,
                        &mut resolved,
                    )
                    .await?;
                }
                _ => {}
            }
        }

        // Tier 2: bounded concurrent fallback for any unresolved groups (e.g.
        // large groups exceeding the batch page cap, Missing alongside relations,
        // or non-Unit date fields).
        let remaining: Vec<GroupValue> = groups
            .iter()
            .filter(|value| {
                serde_json::to_string(value)
                    .map(|identity| !resolved.contains(&identity))
                    .unwrap_or(false)
            })
            .cloned()
            .collect();
        if !remaining.is_empty() {
            let results = stream::iter(remaining)
                .map(|value| {
                    let selector = selector.clone();
                    async move {
                        let Ok(group_key_val) = group_key(&value) else {
                            return None;
                        };
                        let mut narrowed = selection.clone();
                        narrowed.groups.push(ItemGroupConstraint {
                            selector,
                            key: group_key_val,
                        });
                        let Ok(page) = Box::pin(self.groups(
                            narrowed,
                            Grouping::Calendar {
                                granularity: DateGranularity::Day,
                            },
                            None,
                            crate::library::ItemSortDirection::Desc,
                            String::new(),
                            1,
                        ))
                        .await
                        else {
                            return None;
                        };
                        let Some(GroupRow {
                            key: GroupValue::Date { key: day },
                            ..
                        }) = page.entries.first()
                        else {
                            return None;
                        };
                        let mtime_ns = date_layout::calendar_mtime_ns(*day)?;
                        let identity = serde_json::to_string(&value).ok()?;
                        Some((identity, mtime_ns))
                    }
                })
                .buffer_unordered(8)
                .collect::<Vec<_>>()
                .await;
            for (identity, mtime_ns) in results.into_iter().flatten() {
                out.insert(identity, mtime_ns);
            }
        }
        Ok(out)
    }

    async fn location_children(
        &self,
        selection: Selection,
        tree: LocationTreeSpec,
        components: Vec<String>,
        after: String,
        limit: u32,
    ) -> Result<LocationTreePage, ConnectError> {
        read_location_children(self, selection, tree, components, after, limit).await
    }

    async fn location_lookup(
        &self,
        selection: Selection,
        tree: LocationTreeSpec,
        components: Vec<String>,
        base: String,
        name: names::NameTemplate,
        providers: Vec<presets::ProviderViewSpec>,
    ) -> Result<Vec<LocationTreeRow>, ConnectError> {
        read_location_lookup(self, selection, tree, components, base, name, providers).await
    }

    async fn cluster_members(
        &self,
        selection: Selection,
        relation: String,
        order_path: Vec<String>,
        after: String,
        limit: u32,
    ) -> Result<ClusterMemberPage, ConnectError> {
        read_cluster_members(self, selection, relation, order_path, after, limit).await
    }
}

async fn hydrate_unit_properties<R: QueryRead>(
    library: &R,
    unit_ids: &std::collections::BTreeSet<String>,
    generation: &ViewGeneration,
) -> Result<std::collections::BTreeMap<String, ItemProperties>, ConnectError> {
    let mut out = std::collections::BTreeMap::new();
    if unit_ids.is_empty() {
        return Ok(out);
    }
    let ids: Vec<String> = unit_ids.iter().cloned().collect();
    for chunk in ids.chunks(128) {
        let rows = library
            .properties(
                chunk
                    .iter()
                    .map(|id| PropertyOwner::Item { id: id.clone() })
                    .collect(),
                generation,
            )
            .await?;
        for row in rows {
            if let PropertyOwner::Item { id } = row.owner {
                out.insert(id, row.properties);
            }
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
async fn batch_relation_group_mtimes<R: QueryRead>(
    library: &R,
    selection: &Selection,
    steps: &[DateRelationStep],
    target_ids: &[String],
    unit_fields: &[weft_core::items::DateField],
    all_unit_dates: bool,
    tz: &jiff::tz::TimeZone,
    out: &mut std::collections::BTreeMap<String, i64>,
    resolved: &mut std::collections::BTreeSet<String>,
) -> Result<(), ConnectError> {
    const MAX_PAGES: usize = 6;
    let mut narrowed_steps = steps.to_vec();
    let Some(last) = narrowed_steps.last_mut() else {
        return Ok(());
    };
    last.target_predicate = plan::predicate_and(
        last.target_predicate.clone(),
        ItemPredicate::Ids {
            ids: target_ids.to_vec(),
        },
    );
    let mut group_units: std::collections::BTreeMap<String, Vec<String>> =
        std::collections::BTreeMap::new();
    let mut unit_ids = std::collections::BTreeSet::new();
    let mut after = String::new();
    let mut exceeded = false;
    for page_idx in 0..MAX_PAGES {
        let page = library
            .assertions_raw(SelectionAssertions {
                space: library.space(),
                request: ItemAssertionRequest {
                    selection: selection.assertion_selection(narrowed_steps.clone())?,
                    order: Vec::new(),
                    identity: None,
                    after,
                    limit: 128,
                },
            })
            .await?;
        check_version(
            &selection.generation,
            &page.version.epoch,
            page.version.change_head,
        )?;
        for row in page.entries {
            unit_ids.insert(row.unit_id.clone());
            group_units
                .entry(row.item.id)
                .or_default()
                .push(row.unit_id);
        }
        if !page.has_more || page.through.is_empty() {
            break;
        }
        if page_idx + 1 == MAX_PAGES {
            exceeded = true;
            break;
        }
        after = page.through;
    }
    if exceeded {
        return Ok(());
    }
    let hydrated = hydrate_unit_properties(library, &unit_ids, &selection.generation).await?;
    let unit_mtimes: std::collections::BTreeMap<&str, i64> = hydrated
        .iter()
        .filter_map(|(id, props)| {
            date_layout::properties_calendar_mtime_ns(props, unit_fields, tz)
                .map(|mtime| (id.as_str(), mtime))
        })
        .collect();
    for target_id in target_ids {
        let Ok(identity) = serde_json::to_string(&GroupValue::Item {
            id: target_id.clone(),
        }) else {
            continue;
        };
        let units = group_units.get(target_id);
        if !all_unit_dates {
            // When lower-priority related date fields exist, only resolve this
            // group in batch if every member unit carries a higher-priority
            // unit date; otherwise leave it for the exact Tier 2 calendar probe.
            let Some(units) = units else {
                continue;
            };
            if units.is_empty()
                || !units
                    .iter()
                    .all(|uid| unit_mtimes.contains_key(uid.as_str()))
            {
                continue;
            }
        }
        if let Some(mtime_ns) = units
            .into_iter()
            .flatten()
            .filter_map(|uid| unit_mtimes.get(uid.as_str()).copied())
            .max()
        {
            out.insert(identity.clone(), mtime_ns);
        }
        resolved.insert(identity);
    }
    Ok(())
}

async fn batch_property_group_mtimes<R: QueryRead>(
    library: &R,
    selection: &Selection,
    property: &str,
    groups: &[GroupValue],
    tz: &jiff::tz::TimeZone,
    out: &mut std::collections::BTreeMap<String, i64>,
    resolved: &mut std::collections::BTreeSet<String>,
) -> Result<(), ConnectError> {
    use crate::library::{
        ItemFilter, ItemPropertyFilter, ItemPropertyOperator, ItemPropertyState, ItemScalar,
    };
    const MAX_PAGES: usize = 4;
    let mut predicates = Vec::new();
    let mut batch_identities = Vec::new();
    let mut requested_identities = std::collections::BTreeSet::new();
    let mut has_integer_key = false;
    let mut has_unsigned_key = false;
    for value in groups {
        let pred = match value {
            GroupValue::Scalar {
                value:
                    scalar @ (ItemScalar::String(_)
                    | ItemScalar::Bool(_)
                    | ItemScalar::Integer(_)
                    | ItemScalar::Unsigned(_)),
            } => {
                if matches!(scalar, ItemScalar::Integer(_)) {
                    has_integer_key = true;
                }
                if matches!(scalar, ItemScalar::Unsigned(_)) {
                    has_unsigned_key = true;
                }
                ItemFilter {
                    types: Vec::new(),
                    properties: vec![ItemPropertyFilter {
                        path: vec![property.to_owned()],
                        operator: ItemPropertyOperator::Eq,
                        value: scalar.clone(),
                    }],
                }
                .into()
            }
            GroupValue::Missing => ItemPredicate::PropertyState {
                property: property.to_owned(),
                state: ItemPropertyState::Missing,
            },
            _ => continue,
        };
        let Ok(identity) = serde_json::to_string(value) else {
            continue;
        };
        if requested_identities.insert(identity.clone()) {
            predicates.push(pred);
            batch_identities.push((identity, value.clone()));
        }
    }
    if predicates.is_empty() || predicates.len() > 64 {
        return Ok(());
    }
    let mut narrowed = selection.clone();
    narrowed.narrow_units(plan::predicate_or(predicates));
    let mut unit_ids = std::collections::BTreeSet::new();
    let mut after = String::new();
    let mut exceeded = false;
    for page_idx in 0..MAX_PAGES {
        let page = library
            .members_raw(SelectionMembers {
                space: library.space(),
                request: ItemSelectionMemberRequest {
                    scope: narrowed.scope()?,
                    order: Vec::new(),
                    after,
                    limit: 128,
                },
            })
            .await?;
        check_version(
            &selection.generation,
            &page.version.epoch,
            page.version.change_head,
        )?;
        for entry in page.entries {
            unit_ids.insert(entry.id);
        }
        if !page.has_more || page.through.is_empty() {
            break;
        }
        if page_idx + 1 == MAX_PAGES {
            exceeded = true;
            break;
        }
        after = page.through;
    }
    if exceeded {
        return Ok(());
    }
    let hydrated = hydrate_unit_properties(library, &unit_ids, &selection.generation).await?;
    let mut group_mtimes: std::collections::BTreeMap<String, i64> =
        std::collections::BTreeMap::new();
    let mut saw_null = false;
    for uid in &unit_ids {
        let Some(props) = hydrated.get(uid) else {
            continue;
        };
        let Some(mtime_ns) =
            date_layout::properties_calendar_mtime_ns(props, &selection.dates.fields, tz)
        else {
            continue;
        };
        let candidate = match props.get(property) {
            None => Some(GroupValue::Missing),
            Some(serde_json::Value::Null) => {
                saw_null = true;
                None
            }
            Some(serde_json::Value::String(s)) => Some(GroupValue::Scalar {
                value: ItemScalar::String(s.clone()),
            }),
            Some(serde_json::Value::Bool(b)) => Some(GroupValue::Scalar {
                value: ItemScalar::Bool(*b),
            }),
            Some(serde_json::Value::Number(n)) => {
                if has_integer_key && let Some(v) = n.as_i64() {
                    Some(GroupValue::Scalar {
                        value: ItemScalar::Integer(v),
                    })
                } else if has_unsigned_key && let Some(v) = n.as_u64() {
                    Some(GroupValue::Scalar {
                        value: ItemScalar::Unsigned(v),
                    })
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(gv) = candidate
            && let Ok(identity) = serde_json::to_string(&gv)
            && requested_identities.contains(&identity)
        {
            group_mtimes
                .entry(identity)
                .and_modify(|current| *current = (*current).max(mtime_ns))
                .or_insert(mtime_ns);
        }
    }
    for (identity, gv) in batch_identities {
        if saw_null && gv == GroupValue::Missing {
            continue;
        }
        if let Some(mtime_ns) = group_mtimes.get(&identity).copied() {
            out.insert(identity.clone(), mtime_ns);
        }
        resolved.insert(identity);
    }
    Ok(())
}

pub(super) fn direct_binding_step(
    policy: &BindingPolicy,
) -> Result<(DateRelationStep, Vec<ItemQueryOrder>), ConnectError> {
    let (relation, roles, order) = policy.parts();
    let step = binding_step(relation, &roles)?;
    Ok((step, order))
}

fn binding_step(
    relation: &str,
    roles: &[crate::library::catalog::facts::MediaRole],
) -> Result<DateRelationStep, ConnectError> {
    let predicates = roles
        .iter()
        .map(|role| {
            let value = serde_json::to_value(role).map_err(|_| plan::invalid("role encoding"))?;
            Ok(crate::library::ItemEdgePredicate::from(
                crate::library::ItemFilter {
                    types: Vec::new(),
                    properties: vec![crate::library::ItemPropertyFilter {
                        path: vec![crate::library::catalog::facts::MEDIA_ROLE.into()],
                        operator: crate::library::ItemPropertyOperator::Eq,
                        value: crate::library::ItemScalar::String(
                            value
                                .as_str()
                                .ok_or_else(|| plan::invalid("role encoding"))?
                                .into(),
                        ),
                    }],
                },
            ))
        })
        .collect::<Result<Vec<_>, ConnectError>>()?;
    Ok(presets::step(
        relation,
        crate::library::ItemRelationDirection::Outgoing,
        crate::library::ItemEdgePredicate::Or { predicates },
    ))
}

fn assertion_order(order: Vec<ItemQueryOrder>) -> Result<Vec<ItemAssertionOrder>, ConnectError> {
    order
        .into_iter()
        .map(|key| match key {
            ItemQueryOrder::Time { path, direction } => {
                Ok(ItemAssertionOrder::EdgeInteger { path, direction })
            }
            ItemQueryOrder::Title { direction } => Ok(ItemAssertionOrder::Title { direction }),
            ItemQueryOrder::Shuffle { .. } => Err(plan::invalid(
                "representation order does not support shuffle",
            )),
        })
        .collect::<Result<Vec<_>, _>>()
}

async fn read_bindings<R: QueryRead>(
    library: &R,
    mut selection: Selection,
    mut steps: Vec<DateRelationStep>,
    order: Vec<ItemQueryOrder>,
    filter: Option<FileNamePredicate>,
    (after, limit): (String, u32),
    whole_work: bool,
) -> Result<RepresentationPage, ConnectError> {
    plan::page_limit(&after, limit)?;
    if let Some(binding) = &selection.binding {
        let [step] = steps.as_mut_slice() else {
            return Err(plan::invalid(
                "direct binding query requires one terminal step",
            ));
        };
        if whole_work || binding.relation != step.relation || binding.direction != step.direction {
            return Err(plan::invalid(
                "view binding differs from matched representation",
            ));
        }
        // The compiled selection already includes this leaf policy's role
        // predicate, so count, groups and members use exactly the same steps.
        *step = binding.clone();
    }
    if let Some(filter) = filter {
        if filter.unit != ItemPredicate::default() {
            selection.narrow_units(filter.unit);
        }
        let terminal = steps
            .last_mut()
            .ok_or_else(|| plan::invalid("empty binding path"))?;
        terminal.edge_predicate = crate::library::ItemEdgePredicate::And {
            predicates: vec![
                terminal.edge_predicate.clone(),
                super::file_names::edge_predicate(filter.owner)?,
            ],
        };
        terminal.target_predicate =
            plan::predicate_and(terminal.target_predicate.clone(), filter.file);
        if !whole_work && selection.binding.is_none() {
            // Cold name probes can admit matching Artifact anchors before the
            // date query. The same filter still applies to the returned edge.
            selection.narrow_units(ItemPredicate::Exists {
                relation: terminal.relation.clone(),
                direction: terminal.direction,
                edge_predicate: terminal.edge_predicate.clone(),
                target_predicate: Box::new(terminal.target_predicate.clone()),
            });
        }
    }
    let order = assertion_order(order)?;
    let page = library
        .assertions_raw(SelectionAssertions {
            space: library.space(),
            request: ItemAssertionRequest {
                selection: selection.assertion_selection(steps)?,
                order,
                identity: None,
                after,
                limit,
            },
        })
        .await?;
    check_version(
        &selection.generation,
        &page.version.epoch,
        page.version.change_head,
    )?;
    // A new member can link its Work and File in one mutation. Resolve the
    // Work from that committed relation when a binding has no Work Ref.
    let mut works = std::collections::BTreeMap::new();
    if !whole_work {
        let unit_ids = page
            .entries
            .iter()
            .filter(|row| {
                !row.edge
                    .properties
                    .contains_key(crate::library::catalog::facts::DISPLAY_UNIT_REF)
            })
            .map(|row| row.unit_id.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        if !unit_ids.is_empty() {
            let expected = read_version(&selection.generation);
            let related = library
                .first_related_raw(FirstRelated {
                    space: library.space(),
                    request: ItemFirstRelatedRequest {
                        unit_ids: unit_ids.clone(),
                        steps: vec![presets::date_type_work(ItemPredicate::default())],
                        expected: expected.clone(),
                    },
                })
                .await?;
            if related.version != expected || related.entries.len() != unit_ids.len() {
                return Err(plan::stale());
            }
            for (unit, row) in unit_ids.into_iter().zip(related.entries) {
                if row.unit_id != unit || row.edge_id.is_none() {
                    return Err(plan::stale());
                }
                let work = row.target.ok_or_else(plan::stale)?;
                works.insert(unit, work.id);
            }
        }
    }
    let entries = page
        .entries
        .into_iter()
        .map(|row| {
            let work_ref = row
                .edge
                .properties
                .get(crate::library::catalog::facts::DISPLAY_UNIT_REF)
                .and_then(serde_json::Value::as_str);
            let work = work_ref
                .or_else(|| {
                    if whole_work {
                        Some(row.unit_id.as_str())
                    } else {
                        works.get(&row.unit_id).map(String::as_str)
                    }
                })
                .ok_or_else(|| plan::invalid("binding has no display unit"))?
                .to_owned();
            if (whole_work && work != row.unit_id)
                || (!whole_work && row.edge.parent != row.unit_id)
            {
                return Err(plan::invalid("binding conflicts with its selection anchor"));
            }
            Ok(RepresentationRow {
                anchor: row.unit_id,
                work,
                artifact: row.edge.parent,
                binding: row.edge.id,
                file: row.item,
                properties: row
                    .edge
                    .properties
                    .into_iter()
                    .filter(|(key, _)| HYDRATION_PATHS.contains(&key.as_str()))
                    .collect(),
                field_used: row.field_used,
                family: row.family,
            })
        })
        .collect::<Result<_, ConnectError>>()?;
    Ok(RepresentationPage {
        entries,
        through: page.through,
        has_more: page.has_more,
    })
}

pub(crate) fn selector(group: &Grouping) -> Result<ItemGroupSelector, ConnectError> {
    match group {
        Grouping::Property { source, path } => Ok(ItemGroupSelector::Property {
            source: source.clone(),
            path: path.clone(),
        }),
        Grouping::Relation { steps } | Grouping::NamedRelation { steps, .. } => {
            Ok(ItemGroupSelector::Target {
                steps: steps.clone(),
            })
        }
        Grouping::Calendar { .. } => Err(plan::invalid("calendar is not a scalar selector")),
    }
}

pub(crate) fn group_key(value: &GroupValue) -> Result<ItemGroupKey, ConnectError> {
    match value {
        GroupValue::Item { id } => Ok(ItemGroupKey::Target { id: id.clone() }),
        GroupValue::Scalar { value } => Ok(ItemGroupKey::Scalar {
            value: value.clone(),
        }),
        GroupValue::Missing => Ok(ItemGroupKey::Missing),
        _ => Err(plan::invalid("invalid scalar/relation group identity")),
    }
}

pub(crate) fn group_predicate(group: &ItemGroupConstraint) -> Result<ItemPredicate, ConnectError> {
    super::lower::group_predicate(group)
}

fn read_version(generation: &ViewGeneration) -> ItemReadVersion {
    ItemReadVersion {
        epoch: generation.epoch.clone(),
        change_head: generation.change_head,
    }
}

fn check_version(
    generation: &ViewGeneration,
    epoch: &str,
    change_head: u64,
) -> Result<(), ConnectError> {
    if generation.epoch != epoch || generation.change_head != change_head {
        return Err(plan::stale());
    }
    Ok(())
}

pub(crate) async fn summaries<R: QueryRead>(
    library: &R,
    ids: Vec<String>,
) -> Result<std::collections::BTreeMap<String, ItemSummary>, ConnectError> {
    if ids.is_empty() {
        return Ok(Default::default());
    }
    if ids.len() > 128 {
        return Err(plan::invalid("summary hydration exceeds 128 owners"));
    }
    let page = library
        .query_items(
            ItemQuery {
                scope: crate::library::ItemQueryScope::All,
                predicate: ItemPredicate::Ids { ids },
                order: Vec::new(),
            },
            String::new(),
            128,
        )
        .await?;
    if page.has_more {
        return Err(plan::invalid("summary hydration exceeded owner set"));
    }
    Ok(page
        .entries
        .into_iter()
        .map(|row| (row.item.id.clone(), row.item))
        .collect())
}

fn scalar_title(value: &crate::library::ItemScalar) -> Result<String, ConnectError> {
    use crate::library::ItemScalar;
    Ok(match value {
        ItemScalar::String(value) => value.clone(),
        ItemScalar::Null => "null".into(),
        ItemScalar::Bool(value) => value.to_string(),
        ItemScalar::Integer(value) => value.to_string(),
        ItemScalar::Unsigned(value) => value.to_string(),
        ItemScalar::Float(value) if value.is_finite() => value.to_string(),
        ItemScalar::Float(_) => return Err(plan::invalid("nonfinite scalar key")),
    })
}

pub(crate) fn calendar_name(key: DateGroupKey) -> String {
    match key {
        DateGroupKey::Year { year } => format!("{year:04}"),
        DateGroupKey::Month { year, month } => format!("{year:04}-{month:02}"),
        DateGroupKey::Day { year, month, day } => format!("{year:04}-{month:02}-{day:02}"),
        DateGroupKey::Unknown => "unknown-date".into(),
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LocationCursor {
    files: bool,
    after: String,
    #[serde(default)]
    inclusive: bool,
}

fn prepare_location_steps(
    mut selection: Selection,
    tree: &LocationTreeSpec,
) -> Result<(Selection, Vec<DateRelationStep>), ConnectError> {
    let binding = binding_step(&tree.file_relation, &tree.roles)?;
    let has_file = ItemPredicate::Exists {
        relation: binding.relation,
        direction: binding.direction,
        edge_predicate: binding.edge_predicate,
        target_predicate: Box::new(binding.target_predicate),
    };
    let mut steps = tree.location.clone();
    if steps.len() >= 2 {
        let idx = steps.len() - 2;
        let artifact_step = &mut steps[idx];
        artifact_step.target_predicate =
            plan::predicate_and(artifact_step.target_predicate.clone(), has_file);
    } else {
        selection.narrow_units(has_file);
    }
    Ok((selection, steps))
}

fn dir_property_range(path: &[String], dir: &str, after: &str, inclusive: bool) -> ItemPredicate {
    use crate::library::{ItemFilter, ItemPropertyFilter, ItemPropertyOperator, ItemScalar};
    let mut properties = Vec::new();
    if dir.is_empty() {
        properties.push(ItemPropertyFilter {
            path: path.to_vec(),
            operator: ItemPropertyOperator::Gt,
            value: ItemScalar::String(String::new()),
        });
    } else {
        properties.push(ItemPropertyFilter {
            path: path.to_vec(),
            operator: ItemPropertyOperator::Gte,
            value: ItemScalar::String(format!("{dir}/")),
        });
        properties.push(ItemPropertyFilter {
            path: path.to_vec(),
            operator: ItemPropertyOperator::Lt,
            value: ItemScalar::String(format!("{dir}0")),
        });
    }
    if !after.is_empty() {
        properties.push(ItemPropertyFilter {
            path: path.to_vec(),
            operator: if inclusive {
                ItemPropertyOperator::Gte
            } else {
                ItemPropertyOperator::Gt
            },
            value: ItemScalar::String(after.to_owned()),
        });
    }
    ItemFilter {
        types: Vec::new(),
        properties,
    }
    .into()
}

fn dir_eq_predicate(path: &[String], dir: &str) -> ItemPredicate {
    use crate::library::{ItemFilter, ItemPropertyFilter, ItemPropertyOperator, ItemScalar};
    ItemFilter {
        types: Vec::new(),
        properties: vec![ItemPropertyFilter {
            path: path.to_vec(),
            operator: ItemPropertyOperator::Eq,
            value: ItemScalar::String(dir.to_owned()),
        }],
    }
    .into()
}

async fn existing_exact_parent_dirs<R: QueryRead>(
    library: &R,
    selection: &Selection,
    location_steps: &[DateRelationStep],
    parent_dir_path: &[String],
    targets: &std::collections::BTreeSet<String>,
) -> Result<std::collections::BTreeSet<String>, ConnectError> {
    const BATCH_LIMIT: usize = 64;
    let mut existing = std::collections::BTreeSet::new();
    if targets.is_empty() {
        return Ok(existing);
    }
    let all_targets: Vec<&String> = targets.iter().collect();
    for chunk in all_targets.chunks(BATCH_LIMIT) {
        let mut steps = location_steps.to_vec();
        let last = steps
            .last_mut()
            .ok_or_else(|| plan::invalid("empty location path"))?;
        let chunk_predicate = plan::predicate_or(
            chunk
                .iter()
                .map(|dir| dir_eq_predicate(parent_dir_path, dir))
                .collect(),
        );
        last.target_predicate = plan::predicate_and(last.target_predicate.clone(), chunk_predicate);
        let mut after = String::new();
        loop {
            let page = library
                .groups_raw(SelectionGroups {
                    space: library.space(),
                    request: ItemGroupRequest {
                        scope: selection.scope()?,
                        selector: ItemGroupSelector::Property {
                            source: DateSourceSelector::Related {
                                steps: steps.clone(),
                                owner: weft_core::items::DateSourceOwner::Target,
                            },
                            path: parent_dir_path.to_vec(),
                        },
                        direction: crate::library::ItemSortDirection::Asc,
                        after,
                        // +1 absorbs ItemGroupKey::Missing when non-matching units exist.
                        limit: (chunk.len() + 1).min(128) as u32,
                    },
                })
                .await?;
            check_version(
                &selection.generation,
                &page.version.epoch,
                page.version.change_head,
            )?;
            for entry in page.entries {
                if let ItemGroupKey::Scalar {
                    value: crate::library::ItemScalar::String(value),
                } = entry
                    && targets.contains(&value)
                {
                    existing.insert(value);
                }
            }
            if !page.has_more || page.through.is_empty() {
                break;
            }
            after = page.through;
        }
    }
    Ok(existing)
}

async fn read_location_children<R: QueryRead>(
    library: &R,
    selection: Selection,
    tree: LocationTreeSpec,
    components: Vec<String>,
    after: String,
    limit: u32,
) -> Result<LocationTreePage, ConnectError> {
    plan::page_limit(&after, limit)?;
    if !components.is_empty() {
        super::validate_components(&components, usize::from(tree.max_depth))?;
    }
    let mut cursor: LocationCursor = if after.is_empty() {
        LocationCursor::default()
    } else {
        serde_json::from_str(&after).map_err(|_| plan::invalid("invalid location tree cursor"))?
    };
    let (selection, location_steps) = prepare_location_steps(selection, &tree)?;
    let dir = components.join("/");
    let dir_prefix = if dir.is_empty() {
        String::new()
    } else {
        format!("{dir}/")
    };
    let mut entries = Vec::new();

    if !cursor.files {
        let had_initial_after = !cursor.after.is_empty();
        let mut scan_after = cursor.after.clone();
        let mut scan_inclusive = cursor.inclusive;
        let mut seen_children = std::collections::BTreeSet::new();
        loop {
            let remaining = (limit as usize).saturating_sub(entries.len());
            if remaining == 0 {
                break;
            }
            let mut steps = location_steps.clone();
            let last = steps
                .last_mut()
                .ok_or_else(|| plan::invalid("empty location path"))?;
            last.target_predicate = plan::predicate_and(
                last.target_predicate.clone(),
                dir_property_range(&tree.parent_dir_path, &dir, &scan_after, scan_inclusive),
            );
            let page = library
                .groups_raw(SelectionGroups {
                    space: library.space(),
                    request: ItemGroupRequest {
                        scope: selection.scope()?,
                        selector: ItemGroupSelector::Property {
                            source: DateSourceSelector::Related {
                                steps,
                                owner: weft_core::items::DateSourceOwner::Target,
                            },
                            path: tree.parent_dir_path.clone(),
                        },
                        direction: crate::library::ItemSortDirection::Asc,
                        after: String::new(),
                        limit: remaining.clamp(1, 128) as u32,
                    },
                })
                .await?;
            check_version(
                &selection.generation,
                &page.version.epoch,
                page.version.change_head,
            )?;
            if page.entries.is_empty() {
                cursor = LocationCursor {
                    files: true,
                    after: String::new(),
                    inclusive: false,
                };
                break;
            }
            let mut parsed = Vec::with_capacity(page.entries.len());
            let mut exact_on_page = std::collections::BTreeSet::new();
            let mut candidate_exact_checks = std::collections::BTreeSet::new();
            for key in page.entries {
                let ItemGroupKey::Scalar {
                    value: crate::library::ItemScalar::String(p),
                } = key
                else {
                    continue;
                };
                let rest = if dir.is_empty() {
                    p.as_str()
                } else if let Some(rest) = p.strip_prefix(&dir_prefix) {
                    rest
                } else {
                    continue;
                };
                let (child, has_nested) = match rest.split_once('/') {
                    Some((child, _)) => (child.to_owned(), true),
                    None => (rest.to_owned(), false),
                };
                if child.is_empty() {
                    continue;
                }
                let full_child = if dir.is_empty() {
                    child.clone()
                } else {
                    format!("{dir}/{child}")
                };
                if !has_nested {
                    exact_on_page.insert(full_child.clone());
                } else if had_initial_after
                    && !seen_children.contains(&child)
                    && !exact_on_page.contains(&full_child)
                {
                    candidate_exact_checks.insert(full_child.clone());
                }
                parsed.push((p, child, full_child, has_nested));
            }
            let existing_exact = if candidate_exact_checks.is_empty() {
                std::collections::BTreeSet::new()
            } else {
                existing_exact_parent_dirs(
                    library,
                    &selection,
                    &location_steps,
                    &tree.parent_dir_path,
                    &candidate_exact_checks,
                )
                .await?
            };
            let mut last_raw: Option<String> = None;
            let mut last_jump: Option<String> = None;
            for (p, child, full_child, has_nested) in parsed {
                let already_emitted = seen_children.contains(&child)
                    || (has_nested && had_initial_after && existing_exact.contains(&full_child));
                if !already_emitted {
                    seen_children.insert(child.clone());
                    let mut child_components = components.clone();
                    child_components.push(child.clone());
                    entries.push(LocationTreeRow::Directory {
                        components: child_components,
                        name: child,
                    });
                    if entries.len() == limit as usize {
                        let next_cursor = if has_nested {
                            LocationCursor {
                                files: false,
                                after: format!("{full_child}0"),
                                inclusive: true,
                            }
                        } else {
                            LocationCursor {
                                files: false,
                                after: p,
                                inclusive: false,
                            }
                        };
                        return Ok(LocationTreePage {
                            entries,
                            through: serde_json::to_string(&next_cursor)
                                .map_err(|_| plan::invalid("location cursor encoding"))?,
                            has_more: true,
                        });
                    }
                }
                if has_nested {
                    last_jump = Some(format!("{full_child}0"));
                } else {
                    last_jump = None;
                }
                last_raw = Some(p);
            }
            if !page.has_more {
                cursor = LocationCursor {
                    files: true,
                    after: String::new(),
                    inclusive: false,
                };
                break;
            }
            if let Some(jump) = last_jump {
                scan_after = jump;
                scan_inclusive = true;
            } else if let Some(raw) = last_raw {
                scan_after = raw;
                scan_inclusive = false;
            } else {
                cursor = LocationCursor {
                    files: true,
                    after: String::new(),
                    inclusive: false,
                };
                break;
            }
        }
    }

    if entries.len() == limit as usize {
        return Ok(LocationTreePage {
            entries,
            through: serde_json::to_string(&cursor)
                .map_err(|_| plan::invalid("location cursor encoding"))?,
            has_more: true,
        });
    }

    // Phase 2: direct files whose `SOURCE_PARENT_DIR == dir`.
    let mut file_steps = location_steps;
    let last = file_steps
        .last_mut()
        .ok_or_else(|| plan::invalid("empty location path"))?;
    last.target_predicate = plan::predicate_and(
        last.target_predicate.clone(),
        dir_eq_predicate(&tree.parent_dir_path, &dir),
    );
    let page = library
        .assertions_raw(SelectionAssertions {
            space: library.space(),
            request: ItemAssertionRequest {
                selection: selection.assertion_selection(file_steps)?,
                order: Vec::new(),
                identity: None,
                after: cursor.after,
                limit: limit - entries.len() as u32,
            },
        })
        .await?;
    check_version(
        &selection.generation,
        &page.version.epoch,
        page.version.change_head,
    )?;
    let files =
        hydrate_location_files(library, &selection, &tree, &components, page.entries).await?;
    entries.extend(files);
    let through = if page.has_more {
        serde_json::to_string(&LocationCursor {
            files: true,
            after: page.through,
            inclusive: false,
        })
        .map_err(|_| plan::invalid("location cursor encoding"))?
    } else {
        String::new()
    };
    Ok(LocationTreePage {
        entries,
        through,
        has_more: page.has_more,
    })
}

async fn read_location_lookup<R: QueryRead>(
    library: &R,
    selection: Selection,
    tree: LocationTreeSpec,
    components: Vec<String>,
    base: String,
    name: names::NameTemplate,
    providers: Vec<presets::ProviderViewSpec>,
) -> Result<Vec<LocationTreeRow>, ConnectError> {
    if !components.is_empty() {
        super::validate_components(&components, usize::from(tree.max_depth))?;
    }
    let (selection, location_steps) = prepare_location_steps(selection, &tree)?;
    let dir = components.join("/");
    let dir_prefix = if dir.is_empty() {
        String::new()
    } else {
        format!("{dir}/")
    };
    let mut rows = Vec::new();
    let (value, prefix) = readable_names::decode(&base)?;

    // 1. Subdirectory lookup via indexed `SOURCE_PARENT_DIR`.
    if !value.is_empty() && !value.contains('/') {
        let mut steps = location_steps.clone();
        let last = steps
            .last_mut()
            .ok_or_else(|| plan::invalid("empty location path"))?;
        let target_prefix = if dir.is_empty() {
            value.clone()
        } else {
            format!("{dir}/{value}")
        };
        let predicate = if prefix {
            file_names::string_predicate(tree.parent_dir_path.clone(), target_prefix, true)?
        } else {
            plan::predicate_or(vec![
                dir_eq_predicate(&tree.parent_dir_path, &target_prefix),
                dir_property_range(&tree.parent_dir_path, &target_prefix, "", false),
            ])
        };
        last.target_predicate = plan::predicate_and(last.target_predicate.clone(), predicate);
        let page = library
            .groups_raw(SelectionGroups {
                space: library.space(),
                request: ItemGroupRequest {
                    scope: selection.scope()?,
                    selector: ItemGroupSelector::Property {
                        source: DateSourceSelector::Related {
                            steps,
                            owner: weft_core::items::DateSourceOwner::Target,
                        },
                        path: tree.parent_dir_path.clone(),
                    },
                    direction: crate::library::ItemSortDirection::Asc,
                    after: String::new(),
                    limit: if prefix {
                        readable_names::BUCKET_LIMIT
                    } else {
                        2
                    },
                },
            })
            .await?;
        check_version(
            &selection.generation,
            &page.version.epoch,
            page.version.change_head,
        )?;
        let mut dirs = std::collections::BTreeSet::new();
        for key in page.entries {
            let ItemGroupKey::Scalar {
                value: crate::library::ItemScalar::String(p),
            } = key
            else {
                continue;
            };
            let rest = if dir.is_empty() {
                p.as_str()
            } else if let Some(rest) = p.strip_prefix(&dir_prefix) {
                rest
            } else {
                continue;
            };
            let child = rest.split('/').next().unwrap_or_default();
            if !child.is_empty() && dirs.insert(child.to_owned()) {
                let mut child_components = components.clone();
                child_components.push(child.to_owned());
                rows.push(LocationTreeRow::Directory {
                    components: child_components,
                    name: child.to_owned(),
                });
            }
        }
    }

    // 2. Direct file lookup via `SOURCE_PARENT_DIR == dir` + leaf candidate predicate.
    let mut candidates =
        file_names::candidates_with(&base, &name, file_names::Context::Source, &providers)?;
    let mut seen_files = std::collections::BTreeSet::new();
    for candidate in &mut candidates {
        if let Some((leaf, leaf_prefix)) = candidate.leaf.take() {
            let rel = if dir.is_empty() {
                leaf
            } else {
                format!("{dir}/{leaf}")
            };
            candidate.owner = plan::predicate_and(
                candidate.owner.clone(),
                file_names::string_predicate(tree.rel_path.clone(), rel, leaf_prefix)?,
            );
        }
    }
    for chunk in candidates.chunks(16) {
        let mut steps = location_steps.clone();
        let last = steps
            .last_mut()
            .ok_or_else(|| plan::invalid("empty location path"))?;
        let owner_or = ItemPredicate::Or {
            predicates: chunk.iter().map(|c| c.owner.clone()).collect(),
        };
        last.target_predicate = plan::predicate_and(
            plan::predicate_and(
                last.target_predicate.clone(),
                dir_eq_predicate(&tree.parent_dir_path, &dir),
            ),
            owner_or,
        );
        let page = library
            .assertions_raw(SelectionAssertions {
                space: library.space(),
                request: ItemAssertionRequest {
                    selection: selection.assertion_selection(steps)?,
                    order: Vec::new(),
                    identity: None,
                    after: String::new(),
                    limit: readable_names::BUCKET_LIMIT,
                },
            })
            .await?;
        check_version(
            &selection.generation,
            &page.version.epoch,
            page.version.change_head,
        )?;
        if page.has_more {
            return Err(super::executor::name_capacity());
        }
        let files =
            hydrate_location_files(library, &selection, &tree, &components, page.entries).await?;
        for row in files {
            if let LocationTreeRow::File {
                ref work,
                ref artifact,
                ref location,
                ref binding,
                ..
            } = row
                && seen_files.insert((
                    work.clone(),
                    artifact.clone(),
                    location.clone(),
                    binding.clone(),
                ))
            {
                rows.push(row);
            }
        }
    }
    Ok(rows)
}

async fn hydrate_location_files<R: QueryRead>(
    library: &R,
    selection: &Selection,
    tree: &LocationTreeSpec,
    parent_components: &[String],
    assertions: Vec<weft_core::items::ItemAssertion>,
) -> Result<Vec<LocationTreeRow>, ConnectError> {
    if assertions.is_empty() {
        return Ok(Vec::new());
    }
    let mut loc_ids = std::collections::BTreeSet::new();
    let mut artifact_ids = std::collections::BTreeSet::new();
    for row in &assertions {
        loc_ids.insert(row.edge.child.clone());
        artifact_ids.insert(row.edge.parent.clone());
    }
    // 1. Batch-read hydrated properties for locations & artifacts (chunked by 128).
    let mut prop_map = std::collections::BTreeMap::<String, ItemProperties>::new();
    let all_owners: Vec<PropertyOwner> = loc_ids
        .iter()
        .chain(artifact_ids.iter())
        .cloned()
        .map(|id| PropertyOwner::Item { id })
        .collect();
    for chunk in all_owners.chunks(128) {
        let rows = library
            .properties(chunk.to_vec(), &selection.generation)
            .await?;
        for row in rows {
            if let PropertyOwner::Item { id } = row.owner {
                prop_map.insert(id, row.properties);
            }
        }
    }
    // 2. Batch-resolve preferred File representation per Artifact.
    let binding = binding_step(&tree.file_relation, &tree.roles)?;
    let expected = read_version(&selection.generation);
    let mut preferred = std::collections::BTreeMap::<
        String,
        (Option<bool>, weft_core::items::ItemEdge, ItemSummary),
    >::new();
    let art_vec: Vec<String> = artifact_ids.into_iter().collect();
    for chunk in art_vec.chunks(64) {
        let mut after = String::new();
        loop {
            let page = library
                .assertions_raw(SelectionAssertions {
                    space: library.space(),
                    request: ItemAssertionRequest {
                        selection: ItemAssertionSelection {
                            scope: ItemSelectionScope {
                                selection: ItemSelection::Query {
                                    query: ItemQuery {
                                        scope: crate::library::ItemQueryScope::All,
                                        predicate: ItemPredicate::Ids {
                                            ids: chunk.to_vec(),
                                        },
                                        order: Vec::new(),
                                    },
                                },
                                groups: Vec::new(),
                                unit_predicate: ItemPredicate::default(),
                                generation: serde_json::to_string(&selection.generation)
                                    .map_err(|_| plan::invalid("generation encoding"))?,
                            },
                            steps: vec![binding.clone()],
                            groups: Vec::new(),
                            dates: None,
                            expected: expected.clone(),
                        },
                        order: Vec::new(),
                        identity: None,
                        after: after.clone(),
                        limit: 128,
                    },
                })
                .await?;
            check_version(
                &selection.generation,
                &page.version.epoch,
                page.version.change_head,
            )?;
            for row in page.entries {
                if row.item.file.is_none() {
                    continue;
                }
                let is_pref = row
                    .edge
                    .properties
                    .get(crate::library::catalog::facts::IS_PREFERRED)
                    .and_then(serde_json::Value::as_bool);
                let rank = |pref: Option<bool>| match pref {
                    Some(true) => 0u8,
                    None => 1u8,
                    Some(false) => 2u8,
                };
                preferred
                    .entry(row.unit_id.clone())
                    .and_modify(|current| {
                        if (rank(is_pref), &row.edge.id) < (rank(current.0), &current.1.id) {
                            *current = (is_pref, row.edge.clone(), row.item.clone());
                        }
                    })
                    .or_insert((is_pref, row.edge, row.item));
            }
            if !page.has_more {
                break;
            }
            after = page.through;
        }
    }

    let rel_key = tree
        .rel_path
        .first()
        .map(String::as_str)
        .unwrap_or(crate::library::catalog::facts::SOURCE_REL_PATH);
    let root_key = tree.root_id_path.first().map(String::as_str);

    let mut out = Vec::with_capacity(assertions.len());
    for row in assertions {
        let artifact_id = row.edge.parent;
        let location_id = row.edge.child;
        let work_id = row.unit_id;
        let Some((_, file_edge, file)) = preferred.get(&artifact_id) else {
            continue;
        };
        let loc_props = prop_map.get(&location_id);
        let Some(relative_path) = loc_props
            .and_then(|p| p.get(rel_key))
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned)
        else {
            continue;
        };
        let file_components: Vec<String> = relative_path.split('/').map(str::to_owned).collect();
        super::validate_components(&file_components, usize::from(tree.max_depth))?;
        if file_components.len() != parent_components.len() + 1
            || !file_components.starts_with(parent_components)
        {
            continue;
        }
        let root_id = root_key
            .and_then(|key| loc_props?.get(key))
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned);
        let mut merged = prop_map.get(&artifact_id).cloned().unwrap_or_default();
        for (k, v) in &file_edge.properties {
            if HYDRATION_PATHS.contains(&k.as_str()) {
                merged.insert(k.clone(), v.clone());
            }
        }
        merged.insert(
            crate::library::catalog::facts::SOURCE_REL_PATH.into(),
            relative_path.clone().into(),
        );
        out.push(LocationTreeRow::File {
            work: work_id,
            artifact: artifact_id,
            location: location_id,
            binding: file_edge.id.clone(),
            file: file.clone(),
            components: file_components,
            root_id,
            properties: merged,
            relative_path,
        });
    }
    Ok(out)
}

async fn read_cluster_members<R: QueryRead>(
    library: &R,
    selection: Selection,
    relation: String,
    order_path: Vec<String>,
    after: String,
    limit: u32,
) -> Result<ClusterMemberPage, ConnectError> {
    use crate::library::{
        ItemEdgePredicate, ItemFilter, ItemRelationDirection, ItemSortDirection,
        catalog::{ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, FILE_TYPE, facts::*},
    };
    plan::page_limit(&after, limit)?;
    let mut member_step = presets::step(
        &relation,
        ItemRelationDirection::Outgoing,
        ItemEdgePredicate::default(),
    );
    member_step.target_predicate = ItemFilter {
        types: vec![FILE_TYPE.into()],
        properties: Vec::new(),
    }
    .into();
    let page = library
        .assertions_raw(SelectionAssertions {
            space: library.space(),
            request: ItemAssertionRequest {
                selection: selection.assertion_selection(vec![member_step])?,
                order: vec![ItemAssertionOrder::EdgeInteger {
                    path: order_path,
                    direction: ItemSortDirection::Asc,
                }],
                identity: None,
                after,
                limit,
            },
        })
        .await?;
    check_version(
        &selection.generation,
        &page.version.epoch,
        page.version.change_head,
    )?;
    if page.entries.is_empty() {
        return Ok(ClusterMemberPage {
            entries: Vec::new(),
            through: page.through,
            has_more: page.has_more,
        });
    }

    let file_ids: Vec<String> = page
        .entries
        .iter()
        .filter(|row| row.item.file.as_ref().is_some_and(|file| file.size > 0))
        .map(|row| row.item.id.clone())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();

    let expected = read_version(&selection.generation);
    let generation_json = serde_json::to_string(&selection.generation)
        .map_err(|_| plan::invalid("generation encoding"))?;

    // 1. Batch-resolve File <- Artifact (`trove:representation`) edges (chunked by 64).
    let mut file_to_candidates = std::collections::BTreeMap::<
        String,
        Vec<(String, String, weft_core::items::ItemEdge)>,
    >::new();
    let mut artifact_ids = std::collections::BTreeSet::<String>::new();
    let mut incoming_rep = presets::step(
        ARTIFACT_FILE_RELATION,
        ItemRelationDirection::Incoming,
        ItemEdgePredicate::default(),
    );
    incoming_rep.target_predicate = ItemFilter {
        types: vec![ARTIFACT_TYPE.into()],
        properties: Vec::new(),
    }
    .into();
    for chunk in file_ids.chunks(64) {
        let mut rep_after = String::new();
        loop {
            let rep_page = library
                .assertions_raw(SelectionAssertions {
                    space: library.space(),
                    request: ItemAssertionRequest {
                        selection: ItemAssertionSelection {
                            scope: ItemSelectionScope {
                                selection: ItemSelection::Query {
                                    query: ItemQuery {
                                        scope: crate::library::ItemQueryScope::All,
                                        predicate: ItemPredicate::Ids {
                                            ids: chunk.to_vec(),
                                        },
                                        order: Vec::new(),
                                    },
                                },
                                groups: Vec::new(),
                                unit_predicate: ItemPredicate::default(),
                                generation: generation_json.clone(),
                            },
                            steps: vec![incoming_rep.clone()],
                            groups: Vec::new(),
                            dates: None,
                            expected: expected.clone(),
                        },
                        order: Vec::new(),
                        identity: None,
                        after: rep_after,
                        limit: 128,
                    },
                })
                .await?;
            check_version(
                &selection.generation,
                &rep_page.version.epoch,
                rep_page.version.change_head,
            )?;
            for rep in rep_page.entries {
                if !rep.edge.alive
                    || !rep.edge.visible
                    || !rep.item.alive
                    || rep.edge.child != rep.unit_id
                {
                    continue;
                }
                let artifact_id = rep.item.id.clone();
                if rep.edge.parent != artifact_id {
                    continue;
                }
                artifact_ids.insert(artifact_id.clone());
                file_to_candidates.entry(rep.unit_id).or_default().push((
                    artifact_id,
                    rep.item.title,
                    rep.edge,
                ));
            }
            if !rep_page.has_more || rep_page.through.is_empty() {
                break;
            }
            rep_after = rep_page.through;
        }
    }

    // 2. Batch-resolve Artifact <- Work (`trove:has_artifact`) summaries (chunked by 128).
    let mut artifact_to_work = std::collections::BTreeMap::<String, ItemSummary>::new();
    let artifact_list: Vec<String> = artifact_ids.into_iter().collect();
    for chunk in artifact_list.chunks(128) {
        let related = library
            .first_related_raw(FirstRelated {
                space: library.space(),
                request: ItemFirstRelatedRequest {
                    unit_ids: chunk.to_vec(),
                    steps: vec![presets::date_type_work(ItemPredicate::default())],
                    expected: expected.clone(),
                },
            })
            .await?;
        if related.version != expected || related.entries.len() != chunk.len() {
            return Err(plan::stale());
        }
        for (artifact_id, row) in chunk.iter().zip(related.entries) {
            if row.unit_id != *artifact_id {
                return Err(plan::stale());
            }
            if let Some(work) = row.target
                && work.alive
            {
                artifact_to_work.insert(artifact_id.clone(), work);
            }
        }
    }

    // 3. Pick one deterministic live Work-owned binding per File.
    let role_rank = |edge: &weft_core::items::ItemEdge| -> u8 {
        match edge
            .properties
            .get(MEDIA_ROLE)
            .and_then(serde_json::Value::as_str)
        {
            Some("primary" | "attachment" | "ugoira") => 0,
            Some("cover") => 1,
            _ => 2,
        }
    };
    let pref_rank = |edge: &weft_core::items::ItemEdge| -> u8 {
        match edge
            .properties
            .get(IS_PREFERRED)
            .and_then(serde_json::Value::as_bool)
        {
            Some(true) => 0,
            None => 1,
            Some(false) => 2,
        }
    };

    let mut chosen_by_file = std::collections::BTreeMap::<
        String,
        (ItemSummary, String, String, weft_core::items::ItemEdge),
    >::new();
    let mut chosen_artifacts = std::collections::BTreeSet::<String>::new();
    for (file_id, candidates) in file_to_candidates {
        let best = candidates
            .into_iter()
            .filter_map(|(artifact_id, artifact_title, edge)| {
                let work = artifact_to_work.get(&artifact_id)?.clone();
                Some((work, artifact_id, artifact_title, edge))
            })
            .min_by(|a, b| {
                (role_rank(&a.3), pref_rank(&a.3), a.3.id.as_str()).cmp(&(
                    role_rank(&b.3),
                    pref_rank(&b.3),
                    b.3.id.as_str(),
                ))
            });
        if let Some((work, artifact_id, artifact_title, edge)) = best {
            chosen_artifacts.insert(artifact_id.clone());
            chosen_by_file.insert(file_id, (work, artifact_id, artifact_title, edge));
        }
    }

    // 4. Batch-hydrate HYDRATION_PATHS properties for chosen Artifacts (chunked by 128).
    let artifact_props =
        hydrate_unit_properties(library, &chosen_artifacts, &selection.generation).await?;

    let entries = page
        .entries
        .into_iter()
        .map(|row| {
            if !row.edge.alive
                || !row.edge.visible
                || row.edge.relation != relation
                || row.edge.parent != row.unit_id
                || row.edge.child != row.item.id
                || row.item.file.is_none()
            {
                return Err(plan::invalid("invalid similarity cluster member witness"));
            }
            let representation = chosen_by_file.get(&row.item.id).map(
                |(work, artifact_id, artifact_title, binding_edge)| {
                    let binding_properties = binding_edge
                        .properties
                        .iter()
                        .filter(|(k, _)| HYDRATION_PATHS.contains(&k.as_str()))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    ClusterMemberBinding {
                        work: work.id.clone(),
                        work_title: work.title.clone(),
                        artifact: artifact_id.clone(),
                        artifact_title: artifact_title.clone(),
                        binding: binding_edge.id.clone(),
                        artifact_properties: artifact_props
                            .get(artifact_id)
                            .cloned()
                            .unwrap_or_default(),
                        binding_properties,
                    }
                },
            );
            Ok(ClusterMemberRow {
                cluster: row.unit_id,
                edge_id: row.edge.id,
                edge_properties: row.edge.properties,
                file: row.item,
                representation,
            })
        })
        .collect::<Result<Vec<_>, ConnectError>>()?;

    Ok(ClusterMemberPage {
        entries,
        through: page.through,
        has_more: page.has_more,
    })
}
