//! Bounded read boundary. Missing shared capabilities fail explicitly; they
//! never fall back to per-Item gets or application-side result materialization.
use super::backend::QueryRead;
use super::*;
use crate::library::{ItemPredicate, ItemProperties, ItemQuery, ItemQueryOrder, ItemSummary};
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
#[derive(Clone, Debug)]
pub struct FileNamePredicate {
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
}

pub const HYDRATION_PATHS: [&str; 16] = [
    "trove:source_rel_path",
    "trove:source_provider",
    "trove:source_key",
    "trove:media_kind",
    "trove:media_mime",
    "trove:media_role",
    "trove:display_unit_ref",
    "trove:page_ordinal",
    "trove:presentation_facts",
    "trove:date_facts",
    "trove:role",
    date_layout::DateLeaf::CreatorFlat.property(),
    date_layout::DateLeaf::CreatorPage.property(),
    date_layout::DateLeaf::HistoricalVideo.property(),
    date_layout::ASSIGNED_LEAF,
    date_layout::FLAT_ALIAS_LEAF,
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
        let steps = vec![
            presets::step(
                &policy.artifacts,
                crate::library::ItemRelationDirection::Outgoing,
                Default::default(),
            ),
            binding_step(&policy.files, &policy.roles)?,
        ];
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
}

pub(super) fn direct_binding_step(
    policy: &BindingPolicy,
) -> Result<(DateRelationStep, Vec<ItemQueryOrder>), ConnectError> {
    use crate::library::{ItemEdgePredicate, ItemPropertyState};

    let (relation, roles, order) = policy.parts();
    let mut step = binding_step(relation, &roles)?;
    if *policy == BindingPolicy::DateType {
        let eligible = ItemEdgePredicate::PropertyState {
            property: super::date_layout::HISTORICAL_DATE_EXCLUDED.into(),
            state: ItemPropertyState::Missing,
        };
        step.edge_predicate = crate::library::ItemEdgePredicate::And {
            predicates: vec![step.edge_predicate, eligible],
        };
    }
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
