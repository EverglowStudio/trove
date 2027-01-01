use self::date_names::{DateCollisionKey, ExecutedEntry};
use super::{read::*, *};
use crate::library::{ItemPredicate, ItemProperties, catalog::facts::*};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::ConnectError;

mod batched_names;
mod date_names;
mod materialize;

pub use materialize::{
    DEFAULT_MATERIALIZE_MAX_ENTRIES, DEFAULT_MATERIALIZE_MEMORY_BUDGET_BYTES, MaterializeBudget,
    MaterializeStats, MaterializedDirectory,
};

pub(super) enum PageNames {
    Mount,
    Display,
}

#[derive(Clone, Copy)]
enum EntryTimes {
    Required,
    ForNaming,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    generation: ViewGeneration,
    directory: String,
    node: String,
    backend: String,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OptionalCursor {
    members: bool,
    after: String,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BranchCursor {
    branch: usize,
    after: String,
}

#[derive(Clone, Copy)]
struct DirectoryRead<'a> {
    plan: &'a ViewPlan,
    directory: &'a DirectoryKey,
    node: &'a Node,
}

pub struct ImportDayPartitions {
    pub direction: crate::library::ItemSortDirection,
    /// Re-list these days, including their direct video bindings.
    pub days: Vec<ViewEntry>,
    /// Rebuild only the affected non-video directories and descendants.
    pub subtrees: Vec<DirectoryKey>,
}

/// Generalized partitioned incremental refresh target for both `date-type`
/// (days and their non-video subtrees) and `native` (provider partitions).
#[derive(Clone, Debug, PartialEq)]
pub struct PartitionedViewRefresh {
    pub direction: crate::library::ItemSortDirection,
    pub root_entries: Vec<ViewEntry>,
    pub subtrees: Vec<DirectoryKey>,
}

impl From<ImportDayPartitions> for PartitionedViewRefresh {
    fn from(value: ImportDayPartitions) -> Self {
        Self {
            direction: value.direction,
            root_entries: value.days,
            subtrees: value.subtrees,
        }
    }
}

// The day split is transparent. Include its virtual binding in the real
// `other` directory key, exactly as page and lookup do.
fn date_other_key(day: &DirectoryKey, split: &Node) -> Option<DirectoryKey> {
    let Operation::Branch {
        branches,
        directories: false,
    } = &split.operation
    else {
        return None;
    };
    let arm = branches.first()?;
    let Operation::Branch {
        branches,
        directories: true,
    } = &arm.next.operation
    else {
        return None;
    };
    let [folder] = branches.as_slice() else {
        return None;
    };
    let child = |parent: &DirectoryKey, node: &Node, branch: &Branch| {
        plan::child_key(
            parent,
            node,
            GroupValue::Branch {
                id: branch.id.clone(),
            },
            &branch.next,
        )
    };
    Some(child(&child(day, split, arm), &arm.next, folder))
}

impl ViewPlan {
    /// Identify possible partitions of Items whose date and classification
    /// facts stayed fixed, even when a visibility change hid their last binding.
    pub fn retained_import_day_partitions(
        &self,
        members: &[ItemProperties],
    ) -> Option<ImportDayPartitions> {
        if !self.has_partitioned_import_days(&self.root) {
            return None;
        }
        let calendar = &self.definition.tree;
        let Operation::Group {
            direction, next, ..
        } = &calendar.operation
        else {
            return None;
        };
        let tz = date_layout::resolve_group_tz(&self.definition.dates.group_tz)?;
        let mut days = BTreeMap::new();
        let mut subtrees = BTreeMap::new();
        for properties in members {
            let key = date_layout::retained_import_day(properties, &tz)?;
            let label = read::calendar_name(key);
            let mtime_ns = date_layout::calendar_mtime_ns(key);
            let day = plan::child_key(&self.root, calendar, GroupValue::Date { key }, next);
            if properties
                .get(MEDIA_KIND)
                .and_then(serde_json::Value::as_str)
                != Some("video")
                && let std::collections::btree_map::Entry::Vacant(entry) =
                    subtrees.entry(label.clone())
            {
                entry.insert(date_other_key(&day, next)?);
            }
            days.entry(label.clone())
                .or_insert_with(|| directory_entry_with_mtime(day, label, mtime_ns));
        }
        Some(ImportDayPartitions {
            direction: *direction,
            days: days.into_values().collect(),
            subtrees: subtrees.into_values().collect(),
        })
    }

    /// Identify affected `native` provider partitions from retained Work
    /// properties, including works whose last binding was hidden or removed.
    pub fn retained_native_partitions(
        &self,
        works: &[ItemProperties],
    ) -> Option<PartitionedViewRefresh> {
        if !self.has_partitioned_native(&self.root) {
            return None;
        }
        let root_node = &self.definition.tree;
        let Operation::Branch {
            branches: root_arms,
            directories: false,
        } = &root_node.operation
        else {
            return None;
        };
        let registered_arm = root_arms.iter().find(|b| b.id == "registered")?;
        let unregistered_arm = root_arms.iter().find(|b| b.id == "unregistered")?;
        let Operation::Branch {
            branches: provider_branches,
            directories: true,
        } = &registered_arm.next.operation
        else {
            return None;
        };
        let Operation::Group {
            direction,
            next: unknown_next,
            ..
        } = &unregistered_arm.next.operation
        else {
            return None;
        };

        let reg_parent = plan::child_key(
            &self.root,
            root_node,
            GroupValue::Branch {
                id: registered_arm.id.clone(),
            },
            &registered_arm.next,
        );
        let unreg_parent = plan::child_key(
            &self.root,
            root_node,
            GroupValue::Branch {
                id: unregistered_arm.id.clone(),
            },
            &unregistered_arm.next,
        );

        let mut root_entries = BTreeMap::new();
        let mut subtrees = BTreeMap::new();
        for properties in works {
            let provider = match properties.get(SOURCE_PROVIDER) {
                Some(serde_json::Value::String(value)) => Some(value.as_str()),
                Some(_) => return None,
                None => None,
            };
            if let Some(provider_id) = provider
                && let Some(branch) = provider_branches.iter().find(|b| b.id == provider_id)
            {
                let label = date_layout::clean_directory_component(&branch.label).ok()?;
                let key = plan::child_key(
                    &reg_parent,
                    &registered_arm.next,
                    GroupValue::Branch {
                        id: branch.id.clone(),
                    },
                    &branch.next,
                );
                let dir_id = serde_json::to_string(&key).ok()?;
                let map_key = (label.clone(), dir_id);
                subtrees
                    .entry(map_key.clone())
                    .or_insert_with(|| key.clone());
                root_entries
                    .entry(map_key)
                    .or_insert_with(|| directory_entry(key, label));
            } else {
                let (value, label) = match provider {
                    Some(id) => (
                        GroupValue::Scalar {
                            value: crate::library::ItemScalar::String(id.to_owned()),
                        },
                        date_layout::clean_directory_component(id).ok()?,
                    ),
                    None => (GroupValue::Missing, "unknown".to_owned()),
                };
                let key =
                    plan::child_key(&unreg_parent, &unregistered_arm.next, value, unknown_next);
                let dir_id = serde_json::to_string(&key).ok()?;
                let map_key = (label.clone(), dir_id);
                subtrees
                    .entry(map_key.clone())
                    .or_insert_with(|| key.clone());
                root_entries
                    .entry(map_key)
                    .or_insert_with(|| directory_entry(key, label));
            }
        }
        Some(PartitionedViewRefresh {
            direction: *direction,
            root_entries: root_entries.into_values().collect(),
            subtrees: subtrees.into_values().collect(),
        })
    }
}

// Bind a narrow projection to compiled reads without changing the general
// ViewRead property contract or sharing a cache between readers.
type RepresentationProperties<R> =
    for<'r> fn(
        &'r R,
        Vec<PropertyOwner>,
        &'r ViewGeneration,
    ) -> futures::future::BoxFuture<'r, Result<Vec<PropertyRow>, ConnectError>>;

/// A short-lived reader borrowing the Library. Requests never retain a database
/// transaction, background worker, or unbounded list of members between pages.
pub struct Views<'a, R: ViewRead> {
    reader: &'a R,
    registry: QueryRegistry,
    definitions: Vec<ViewDefinition>,
    saved: Option<ViewPlan>,
    pub(super) representation_properties: Option<RepresentationProperties<R>>,
    retained_group_mtimes: Option<&'a BTreeMap<Vec<u8>, i64>>,
}

impl<'a, R: ViewRead> Views<'a, R> {
    pub fn new(
        reader: &'a R,
        registry: QueryRegistry,
        definitions: Vec<ViewDefinition>,
    ) -> Result<Self, ConnectError> {
        if definitions.is_empty() || definitions.len() > 32 {
            return Err(plan::invalid("view registry budget exceeded"));
        }
        let mut identities = std::collections::BTreeSet::new();
        for view in &definitions {
            if !identities.insert((&view.identity.id, view.identity.version)) {
                return Err(plan::invalid("duplicate view identity/version"));
            }
        }
        Ok(Self {
            reader,
            registry,
            definitions,
            saved: None,
            representation_properties: None,
            retained_group_mtimes: None,
        })
    }

    pub(crate) fn from_saved(reader: &'a R, plan: ViewPlan) -> Result<Self, ConnectError> {
        plan.validate_saved()?;
        Ok(Self {
            reader,
            registry: QueryRegistry::default(),
            definitions: vec![plan.definition.clone()],
            saved: Some(plan),
            representation_properties: None,
            retained_group_mtimes: None,
        })
    }

    /// Reuse proven semantic times from an installed native directory. Keys are
    /// complete serialized child paths, including provider and transparent arms.
    /// Membership, titles and collision ordinals still come from the current read.
    pub fn with_retained_group_mtimes(mut self, times: &'a BTreeMap<Vec<u8>, i64>) -> Self {
        self.retained_group_mtimes = Some(times);
        self
    }

    pub fn definitions(&self) -> &[ViewDefinition] {
        &self.definitions
    }

    pub async fn open(&self, view: &ViewRef) -> Result<ViewPlan, ConnectError> {
        if let Some(plan) = &self.saved {
            if *view != plan.definition.identity {
                return Err(plan::invalid("view differs from saved plan"));
            }
            plan.check_read_state(&self.reader.state().await?)?;
            return Ok(plan.clone());
        }
        let definition = self
            .definitions
            .iter()
            .find(|v| v.identity == *view)
            .ok_or_else(|| plan::invalid("unknown view identity/version"))?;
        ViewPlan::from_read_state(
            definition.clone(),
            &self.registry,
            &self.reader.state().await?,
        )
    }

    /// Resolve one saved directory without enumerating or materializing members.
    pub async fn validate_directory(
        &self,
        view: &ViewRef,
        directory: &DirectoryKey,
    ) -> Result<(), ConnectError> {
        let plan = self.open(view).await?;
        self.resolve(&plan, directory).await?;
        plan.check_read_state(&self.reader.state().await?)
    }

    /// Find the days to re-list and the non-video subtrees to rebuild using
    /// the same branch predicates and calendar as browsing.
    pub async fn import_day_partitions(
        &self,
        view: &ViewRef,
        artifacts: Vec<String>,
    ) -> Result<ImportDayPartitions, ConnectError> {
        let plan = self.open(view).await?;
        let (node, mut selection) = self.resolve(&plan, &plan.root).await?;
        let Operation::Group {
            key:
                key @ Grouping::Calendar {
                    granularity: DateGranularity::Day,
                },
            direction,
            next,
        } = &node.operation
        else {
            return Err(plan::invalid("view does not group by day"));
        };
        if !plan.has_partitioned_import_days(&plan.root) {
            return Err(plan::invalid("expected the import-day preset"));
        }
        let Operation::Branch {
            branches,
            directories: false,
        } = &next.operation
        else {
            return Err(plan::invalid("expected an inline day split"));
        };
        selection.narrow_units(ItemPredicate::Ids { ids: artifacts });
        let mut days = BTreeMap::new();
        let mut subtrees = Vec::new();
        for (index, branch) in branches.iter().enumerate() {
            let mut matching = selection.clone();
            matching.narrow_units(branch_predicate(branches, index));
            let mut after = String::new();
            loop {
                let page = Box::pin(self.reader.groups(
                    matching.clone(),
                    key.clone(),
                    None,
                    *direction,
                    after,
                    128,
                ))
                .await?;
                for row in page.entries {
                    let GroupValue::Date { key } = row.key else {
                        return Err(plan::invalid("calendar returned a non-date key"));
                    };
                    let day = plan::child_key(&plan.root, node, GroupValue::Date { key }, next);
                    if matches!(
                        branch.next.operation,
                        Operation::Branch {
                            directories: true,
                            ..
                        }
                    ) {
                        subtrees.push(
                            date_other_key(&day, next)
                                .ok_or_else(|| plan::invalid("expected a non-video directory"))?,
                        );
                    }
                    let mtime_ns = date_layout::calendar_mtime_ns(key);
                    days.entry(row.title.clone())
                        .or_insert_with(|| directory_entry_with_mtime(day, row.title, mtime_ns));
                }
                if !page.has_more {
                    break;
                }
                after = page.through;
            }
        }
        Ok(ImportDayPartitions {
            direction: *direction,
            days: days.into_values().collect(),
            subtrees,
        })
    }

    /// Find the provider partition subtrees reached by newly added or updated
    /// Work anchors in a `native` view.
    pub async fn native_partitions(
        &self,
        view: &ViewRef,
        works: Vec<String>,
    ) -> Result<PartitionedViewRefresh, ConnectError> {
        let plan = self.open(view).await?;
        if !plan.has_partitioned_native(&plan.root) {
            return Err(plan::invalid("view is not a partitioned native view"));
        }
        let mut all_properties = Vec::with_capacity(works.len());
        let unique: Vec<PropertyOwner> = works
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|id| PropertyOwner::Item { id })
            .collect();
        for chunk in unique.chunks(128) {
            let rows = self
                .reader
                .properties(chunk.to_vec(), &plan.generation)
                .await?;
            for row in rows {
                all_properties.push(row.properties);
            }
        }
        let mut partitions = plan
            .retained_native_partitions(&all_properties)
            .ok_or_else(|| plan::invalid("unable to resolve native partitions"))?;
        // Ensure unknown provider entries carry the same latest-member mtime as page/lookup
        // using a single batched group_latest_mtimes call.
        let unknown_values: Vec<GroupValue> = partitions
            .root_entries
            .iter()
            .filter_map(|entry| {
                let EntryIdentity::Directory { key } = &entry.identity else {
                    return None;
                };
                match key.groups.last() {
                    Some(GroupBinding {
                        value: group_val @ (GroupValue::Scalar { .. } | GroupValue::Missing),
                        ..
                    }) => Some(group_val.clone()),
                    _ => None,
                }
            })
            .collect();
        if !unknown_values.is_empty() {
            let (_, root_selection) = self.resolve(&plan, &plan.root).await?;
            let mtimes = self
                .reader
                .group_latest_mtimes(
                    &root_selection,
                    &Grouping::Property {
                        source: DateSourceSelector::Unit,
                        path: vec![SOURCE_PROVIDER.into()],
                    },
                    &unknown_values,
                )
                .await?;
            for entry in &mut partitions.root_entries {
                if let EntryIdentity::Directory { key } = &entry.identity
                    && let Some(GroupBinding {
                        value: group_val @ (GroupValue::Scalar { .. } | GroupValue::Missing),
                        ..
                    }) = key.groups.last()
                    && let Ok(id) = serde_json::to_string(group_val)
                {
                    entry.mtime_ns = mtimes.get(&id).copied();
                }
            }
        }
        Ok(partitions)
    }

    /// Generalized partitioned incremental refresh for both `date-type` and `native`.
    pub async fn partitioned_refresh(
        &self,
        view: &ViewRef,
        item_ids: Vec<String>,
    ) -> Result<PartitionedViewRefresh, ConnectError> {
        let plan = self.open(view).await?;
        if plan.has_partitioned_import_days(&plan.root) {
            Ok(self.import_day_partitions(view, item_ids).await?.into())
        } else if plan.has_partitioned_native(&plan.root) {
            self.native_partitions(view, item_ids).await
        } else {
            Err(plan::invalid("view does not support partitioned refresh"))
        }
    }

    /// Check a compiled directory against the live input before serving it again.
    pub async fn check_read_state(&self, plan: &ViewPlan) -> Result<(), ConnectError> {
        plan.check_read_state(&self.reader.state().await?)
    }

    async fn resolve_layout<'p>(
        &self,
        plan: &'p ViewPlan,
        directory: &DirectoryKey,
    ) -> Result<(&'p Node, Selection), ConnectError> {
        let (mut node, selection) = self.resolve(plan, directory).await?;
        // Adaptive nodes are transparent; the whole directory uses exactly one
        // selected layout in this generation. The count is a SQL T+1 probe.
        while let Operation::Adaptive {
            threshold,
            count_unit,
            flat,
            split,
        } = &node.operation
        {
            if *count_unit != plan.matching.result_unit {
                return Err(plan::invalid(
                    "adaptive count unit differs from selected unit",
                ));
            }
            let count = self.reader.count(selection.clone(), *threshold).await?;
            node = if plan::split_group(count.value, *threshold) {
                split
            } else {
                flat
            };
        }
        Ok((node, selection))
    }

    /// Compile one complete immutable directory in two bounded phases under a
    /// fixed input generation:
    /// - Phase 1 streams backend pages into a memory-bounded buffer (spilling
    ///   full entries and external candidate sort runs to anonymous temp files
    ///   when exceeding `budget.max_memory_bytes`), globally reserving literal
    ///   names and computing deterministic collision ordinals across all pages.
    /// - Phase 2 returns a `MaterializedDirectory` handle that streams final
    ///   disambiguated named pages (`read_page`) and serves O(log N) point
    ///   lookups (`lookup_name`) in deterministic order.
    pub async fn materialize_directory_bounded(
        &self,
        view: &ViewRef,
        directory: &DirectoryKey,
        generation: &ViewGeneration,
        budget: MaterializeBudget,
    ) -> Result<MaterializedDirectory, ConnectError> {
        Box::pin(self.materialize_directory_bounded_inner(view, directory, generation, budget))
            .await
    }

    async fn materialize_directory_bounded_inner(
        &self,
        view: &ViewRef,
        directory: &DirectoryKey,
        generation: &ViewGeneration,
        budget: MaterializeBudget,
    ) -> Result<MaterializedDirectory, ConnectError> {
        let plan = Box::pin(self.open(view)).await?;
        if generation != &plan.generation {
            return Err(plan::stale());
        }
        let (node, selection) = Box::pin(self.resolve_layout(&plan, directory)).await?;
        let mode = if matches!(
            &node.operation,
            Operation::Group {
                key: Grouping::Calendar { .. },
                ..
            } | Operation::ClusterBuckets { .. }
        ) {
            materialize::NamingMode::Calendar
        } else if date_names::clean_nfc_enabled(&plan) {
            materialize::NamingMode::DateNames
        } else {
            materialize::NamingMode::ReadableNames
        };
        let mut builder = Box::new(materialize::DirectoryMaterializer::new(mode, budget));
        let mut after = String::new();
        loop {
            let (page, through, has_more) = self
                .execute_entries(
                    DirectoryRead {
                        plan: &plan,
                        directory,
                        node,
                    },
                    selection.clone(),
                    after.clone(),
                    128,
                    EntryTimes::Required,
                )
                .await?;
            if page.len() > 128 {
                return Err(ConnectError::resource_exhausted(
                    "materialized directory entry limit",
                ));
            }
            builder.push_page(page)?;
            if !has_more {
                break;
            }
            if through.is_empty() || through == after {
                return Err(plan::invalid("directory listing cursor did not advance"));
            }
            after = through;
        }
        let materialized = builder.finish(plan.generation.clone())?;
        self.check_read_state(&plan).await?;
        Ok(materialized)
    }

    /// Compile one complete immutable directory in display order. All siblings
    /// are present, so duplicate ordinals use their rendered labels directly.
    pub async fn materialize_directory(
        &self,
        view: &ViewRef,
        directory: &DirectoryKey,
        generation: &ViewGeneration,
        max_entries: u32,
    ) -> Result<Vec<ViewEntry>, ConnectError> {
        self.materialize_directory_bounded(
            view,
            directory,
            generation,
            MaterializeBudget {
                max_entries,
                ..Default::default()
            },
        )
        .await?
        .into_vec()
    }

    pub async fn page(&self, request: ViewPageRequest) -> Result<ViewPage, ConnectError> {
        Box::pin(self.page_inner(request, PageNames::Mount)).await
    }

    pub(super) async fn page_inner(
        &self,
        request: ViewPageRequest,
        names: PageNames,
    ) -> Result<ViewPage, ConnectError> {
        plan::page_limit(&request.after, request.limit)?;
        let plan = Box::pin(self.open(&request.view)).await?;
        if request
            .generation
            .as_ref()
            .is_some_and(|g| *g != plan.generation)
        {
            return Err(plan::stale());
        }
        let (node, selection) = Box::pin(self.resolve_layout(&plan, &request.directory)).await?;
        let backend = decode_cursor(&request.after, &plan, &request.directory, &node.id)?;
        // These operations contain the generic reader's complete query futures.
        // Keep them out of the public page/lookup state machines, including
        // construction while a saved-view or native callback is being polled.
        let context = DirectoryRead {
            plan: &plan,
            directory: &request.directory,
            node,
        };
        let times = if matches!(names, PageNames::Display) && request.after.is_empty() {
            EntryTimes::ForNaming
        } else {
            EntryTimes::Required
        };
        let (mut executed, through, has_more) = self
            .execute_entries(context, selection.clone(), backend, request.limit, times)
            .await?;
        if executed.len() > request.limit as usize {
            return Err(name_capacity());
        }
        // Only an exhausted *initial* listing bounds every sibling, including
        // the other arms of a transparent branch. A final continuation does not.
        let complete = request.after.is_empty() && !has_more;
        let fixed_unique_names = matches!(
            &node.operation,
            Operation::Group {
                key: Grouping::Calendar { .. },
                ..
            } | Operation::ClusterBuckets { .. }
        );
        let entries = if date_names::clean_nfc_enabled(&plan) {
            // Location occurrences and member directories are keyed by identity in the UI.
            // Only mount lookups need sibling scans to allocate unique names for them.
            let literal_titles = match &node.operation {
                Operation::LocationTree { .. } => true,
                Operation::Members {
                    name,
                    open: MemberOpen::Directory { .. },
                } => matches!(name.tokens.as_slice(), [names::NameToken::Title]),
                _ => false,
            };
            if matches!(names, PageNames::Display) && literal_titles {
                for item in &mut executed {
                    item.normalize_literal();
                }
            } else if !fixed_unique_names && !executed.is_empty() {
                Box::pin(self.date_page_resolve(context, &selection, &mut executed, complete))
                    .await?;
            }
            executed.into_iter().map(|item| item.entry).collect()
        } else {
            let mut entries: Vec<ViewEntry> = executed.into_iter().map(|item| item.entry).collect();
            let mut bases = BTreeMap::<String, Vec<usize>>::new();
            for (index, entry) in entries.iter().enumerate() {
                let (base, _) = readable_names::parse(&entry.name)?;
                bases.entry(base).or_default().push(index);
            }
            if !fixed_unique_names && !bases.is_empty() {
                let complete = complete
                    && Box::pin(self.complete_name_proof(&plan, node, &request.directory, &bases))
                        .await?;
                if complete {
                    for (base, slots) in &bases {
                        // Use the cold allocator, but retain the listing's display order.
                        let mut ordered = BTreeMap::<_, Vec<usize>>::new();
                        for &slot in slots {
                            ordered
                                .entry(identity_key(&entries[slot])?)
                                .or_default()
                                .push(slot);
                        }
                        assign_bucket(base, ordered, |siblings, name| {
                            for slot in siblings {
                                entries[slot].name.clone_from(&name);
                            }
                        })?;
                    }
                } else {
                    let mut batched = if bases.len() > 1 {
                        let labels = bases.keys().cloned().collect::<Vec<_>>();
                        Box::pin(self.batch_name_buckets(
                            &plan,
                            &request.directory,
                            node,
                            &selection,
                            &labels,
                        ))
                        .await?
                    } else {
                        BTreeMap::new()
                    };
                    for (base, slots) in bases {
                        let bucket = match batched.remove(&base) {
                            Some(bucket) => bucket,
                            None => {
                                Box::pin(self.name_bucket(
                                    &plan,
                                    &request.directory,
                                    node,
                                    selection.clone(),
                                    &base,
                                    false,
                                ))
                                .await?
                            }
                        };
                        for slot in slots {
                            let entry = &mut entries[slot];
                            entry.name = bucket
                                .iter()
                                .find(|candidate| candidate.identity == entry.identity)
                                .ok_or_else(plan::stale)?
                                .name
                                .clone();
                        }
                    }
                }
            }
            entries
        };
        // A snapshot result is discarded if any graph/source/schema fact changed
        // while formatting the bounded page. No mixed-generation success escapes.
        plan.check_read_state(&self.reader.state().await?)?;
        let through = if has_more {
            let value = serde_json::to_string(&Cursor {
                generation: plan.generation.clone(),
                directory: digest(&request.directory)?,
                node: node.id.clone(),
                backend: through,
            })
            .map_err(|_| plan::invalid("cursor encoding"))?;
            if value.len() > 4096 {
                return Err(plan::invalid("view cursor exceeds 4096 bytes"));
            }
            value
        } else {
            String::new()
        };
        Ok(ViewPage {
            directory: request.directory,
            generation: plan.generation,
            entries,
            through,
            has_more,
            read_only: true,
        })
    }

    pub(super) async fn resolve_subroot_component(
        &self,
        plan: &ViewPlan,
        directory: DirectoryKey,
        component: &str,
    ) -> Result<DirectoryKey, ConnectError> {
        let request = ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory,
            generation: plan.generation.clone(),
            name: component.to_owned(),
        };
        let lookup = Box::pin(self.lookup_inner(request, EntryTimes::ForNaming)).await?;
        match lookup.entry.map(|entry| entry.target) {
            Some(ViewTarget::Directory { key }) => Ok(key),
            Some(ViewTarget::File { .. }) => Err(ConnectError::failed_precondition(format!(
                "subroot component `{component}` resolved to a file, not a directory"
            ))),
            None => Err(ConnectError::not_found(format!(
                "subroot directory `{component}` not found"
            ))),
        }
    }

    pub async fn lookup(&self, request: ViewLookupRequest) -> Result<ViewLookup, ConnectError> {
        Box::pin(self.lookup_inner(request, EntryTimes::Required)).await
    }

    async fn lookup_inner(
        &self,
        request: ViewLookupRequest,
        times: EntryTimes,
    ) -> Result<ViewLookup, ConnectError> {
        if request.name.is_empty()
            || request.name.len() > date_names::MAX_RAW_LOOKUP_COMPONENT_BYTES
            || request.name.contains(['/', '\0'])
        {
            return Err(plan::invalid("invalid lookup component"));
        }
        let plan = Box::pin(self.open(&request.view)).await?;
        if request.generation != plan.generation {
            return Err(plan::stale());
        }
        let clean_nfc = date_names::clean_nfc_enabled(&plan);
        let lookup_name = date_names::normalize_lookup_component(&request.name, clean_nfc)?;
        let (mut node, selection) = Box::pin(self.resolve(&plan, &request.directory)).await?;
        while let Operation::Adaptive {
            threshold,
            count_unit,
            flat,
            split,
        } = &node.operation
        {
            if *count_unit != plan.matching.result_unit {
                return Err(plan::invalid("adaptive unit mismatch"));
            }
            let count = Box::pin(self.reader.count(selection.clone(), *threshold)).await?;
            node = if plan::split_group(count.value, *threshold) {
                split
            } else {
                flat
            };
        }
        let entry = if clean_nfc {
            Box::pin(self.date_lookup(
                DirectoryRead {
                    plan: &plan,
                    directory: &request.directory,
                    node,
                },
                &selection,
                lookup_name.as_ref(),
                times,
            ))
            .await?
        } else if let Ok((base, _)) = readable_names::parse(lookup_name.as_ref()) {
            Box::pin(self.name_bucket(&plan, &request.directory, node, selection, &base, true))
                .await?
                .into_iter()
                .find(|entry| entry.name == lookup_name.as_ref())
        } else {
            None
        };
        plan.check_read_state(&self.reader.state().await?)?;
        Ok(ViewLookup {
            generation: plan.generation,
            entry,
        })
    }

    /// An exhausted listing bounds every *selection-local* candidate set by
    /// the page size. It does not prove an arbitrary template can be inverted,
    /// nor that a global namespace-title probe would stay within its budget.
    async fn complete_name_proof(
        &self,
        plan: &ViewPlan,
        node: &Node,
        directory: &DirectoryKey,
        bases: &BTreeMap<String, Vec<usize>>,
    ) -> Result<bool, ConnectError> {
        if matches!(node.operation, Operation::PreserveSourceTree { .. })
            && source_position(directory, node).is_none()
        {
            return self
                .reader
                .namespace_title_budget(bases.keys().cloned().collect())
                .await;
        }
        let mut pending = vec![node];
        while let Some(node) = pending.pop() {
            let (template, context) = match &node.operation {
                Operation::Branch {
                    branches,
                    directories: false,
                } => {
                    pending.extend(branches.iter().map(|branch| &branch.next));
                    continue;
                }
                Operation::Branch {
                    directories: true, ..
                }
                | Operation::Group {
                    key: Grouping::Calendar { .. },
                    ..
                }
                | Operation::ClusterBuckets { .. } => continue,
                Operation::Members {
                    name,
                    open: MemberOpen::Directory { .. },
                } => {
                    for base in bases.keys() {
                        if matches!(readable_names::title_predicate(base, name)?,
                            ItemPredicate::Or { predicates } if predicates.is_empty())
                        {
                            return Ok(false);
                        }
                    }
                    continue;
                }
                Operation::Members {
                    name,
                    open: MemberOpen::File,
                } => (name, file_names::Context::Member),
                Operation::Representations { name, .. } | Operation::ExpandWork { name, .. } => {
                    (name, file_names::Context::Binding)
                }
                Operation::Occurrences { name } => (name, file_names::Context::Source),
                Operation::PreserveSourceTree { name, .. } => {
                    if source_position(directory, node).is_none() {
                        return Ok(false);
                    }
                    (name, file_names::Context::Source)
                }
                Operation::LocationTree { name, .. } => (name, file_names::Context::Source),
                // A dynamic child or group can impose a separate lookup bound.
                // Its entries alone are not proof about that lookup.
                Operation::Adaptive { .. }
                | Operation::OptionalLevel { .. }
                | Operation::Group { .. }
                | Operation::ClusterMembers { .. } => return Ok(false),
            };
            // Composite file templates can have ambiguous token boundaries;
            // keep their full indexed admission and rendering checks.
            if !matches!(
                template.tokens.as_slice(),
                [names::NameToken::Title
                    | names::NameToken::OriginalName
                    | names::NameToken::WorkLeaf
                    | names::NameToken::FileHash]
            ) {
                return Ok(false);
            }
            for base in bases.keys() {
                let candidates = file_names::candidates_with(
                    base,
                    template,
                    context,
                    &plan.definition.providers,
                )?;
                if candidates.is_empty()
                    || candidates.iter().any(|candidate| {
                        candidate.leaf.as_ref().is_some_and(|(leaf, prefix)| {
                            leaf.contains('/') || (*prefix && leaf.is_empty())
                        })
                    })
                {
                    // A literal slash from a different transparent branch is
                    // not a valid PathLeaf for cold occurrence lookup.
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Transparent nodes contribute to one visible directory. Allocate across
    /// every contributing child, so a group and an ungrouped member cannot
    /// acquire the same name on different pages.
    async fn name_bucket(
        &self,
        plan: &ViewPlan,
        directory: &DirectoryKey,
        node: &Node,
        selection: Selection,
        base: &str,
        include_mtimes: bool,
    ) -> Result<Vec<ViewEntry>, ConnectError> {
        let mut pending = vec![(directory.clone(), node, selection)];
        let mut matches = Vec::new();
        while let Some((directory, node, mut selection)) = pending.pop() {
            let directory = &directory;
            let entries = match &node.operation {
                Operation::Members { name, open } => {
                    Box::pin(self.member_name_bucket(
                        DirectoryRead {
                            plan,
                            directory,
                            node,
                        },
                        &selection,
                        name,
                        open,
                        base,
                    ))
                    .await?
                }
                Operation::Group {
                    key: Grouping::Calendar { granularity },
                    next,
                    ..
                } => {
                    let Ok(key) = parse_calendar(base, *granularity) else {
                        continue;
                    };
                    if read::calendar_name(key) != base {
                        continue;
                    }
                    narrow(
                        &mut selection,
                        &Grouping::Calendar {
                            granularity: *granularity,
                        },
                        &GroupValue::Date { key },
                    )?;
                    if self.reader.count(selection, 1).await?.value == 0 {
                        Vec::new()
                    } else {
                        vec![directory_entry_with_mtime(
                            plan::child_key(directory, node, GroupValue::Date { key }, next),
                            base.into(),
                            date_layout::calendar_mtime_ns(key),
                        )]
                    }
                }
                Operation::Group { key, next, .. } => {
                    let rows = Box::pin(self.reader.group_name_candidates(
                        selection.clone(),
                        key.clone(),
                        base.into(),
                    ))
                    .await?;
                    Box::pin(self.group_entries(
                        DirectoryRead {
                            plan,
                            directory,
                            node,
                        },
                        &selection,
                        key,
                        next,
                        rows,
                        include_mtimes,
                    ))
                    .await?
                    .into_iter()
                    .map(|item| item.entry)
                    .filter(|row| row.name == base)
                    .collect()
                }
                Operation::OptionalLevel { key, next } => {
                    let mut known = selection.clone();
                    known.narrow_units(ItemPredicate::Not {
                        predicate: Box::new(read::group_predicate(
                            &weft_core::items::ItemGroupConstraint {
                                selector: read::selector(key)?,
                                key: weft_core::items::ItemGroupKey::Missing,
                            },
                        )?),
                    });
                    let rows = Box::pin(self.reader.group_name_candidates(
                        known.clone(),
                        key.clone(),
                        base.into(),
                    ))
                    .await?;
                    let entries = Box::pin(self.group_entries(
                        DirectoryRead {
                            plan,
                            directory,
                            node,
                        },
                        &known,
                        key,
                        next,
                        rows,
                        include_mtimes,
                    ))
                    .await?
                    .into_iter()
                    .map(|item| item.entry)
                    .filter(|row| row.name == base)
                    .collect::<Vec<_>>();
                    let child = plan::child_key(directory, node, GroupValue::Missing, next);
                    let (_, selected) = self.resolve(plan, &child).await?;
                    pending.push((child, next.as_ref(), selected));
                    entries
                }
                Operation::Branch {
                    branches,
                    directories: false,
                } => {
                    for branch in branches.iter().rev() {
                        let child = plan::child_key(
                            directory,
                            node,
                            GroupValue::Branch {
                                id: branch.id.clone(),
                            },
                            &branch.next,
                        );
                        let (_, selected) = self.resolve(plan, &child).await?;
                        pending.push((child, &branch.next, selected));
                    }
                    continue;
                }
                Operation::Branch {
                    branches,
                    directories: true,
                } => {
                    let inherited_mtime = inherited_calendar_mtime(directory);
                    let mut entries = Vec::new();
                    for (index, branch) in branches.iter().enumerate() {
                        if readable_names::component(&branch.label)? == base
                            && Box::pin(self.branch_directory_visible(&selection, branches, index))
                                .await?
                        {
                            entries.push(directory_entry_with_mtime(
                                plan::child_key(
                                    directory,
                                    node,
                                    GroupValue::Branch {
                                        id: branch.id.clone(),
                                    },
                                    &branch.next,
                                ),
                                base.into(),
                                inherited_mtime,
                            ));
                        }
                    }
                    entries
                }
                Operation::Adaptive {
                    threshold,
                    flat,
                    split,
                    ..
                } => {
                    let count = self.reader.count(selection.clone(), *threshold).await?;
                    let child = if plan::split_group(count.value, *threshold) {
                        split
                    } else {
                        flat
                    };
                    pending.push((directory.clone(), child.as_ref(), selection));
                    continue;
                }
                Operation::PreserveSourceTree { source, name } => {
                    Box::pin(self.source_name_bucket(
                        DirectoryRead {
                            plan,
                            directory,
                            node,
                        },
                        &selection,
                        source,
                        name,
                        source_position(directory, node).as_ref(),
                        base,
                    ))
                    .await?
                }
                Operation::LocationTree { tree, name } => {
                    Box::pin(self.location_name_bucket(
                        DirectoryRead {
                            plan,
                            directory,
                            node,
                        },
                        &selection,
                        tree,
                        name,
                        base,
                    ))
                    .await?
                }
                Operation::ExpandWork { name, .. }
                | Operation::Representations { name, .. }
                | Operation::Occurrences { name } => {
                    Box::pin(self.assertion_name_bucket(plan, node, &selection, name, base)).await?
                }
                Operation::ClusterBuckets {
                    key_path,
                    bucket_size,
                    next,
                } => {
                    let Some((start, end)) = plan::parse_cluster_bucket_range(base, *bucket_size)
                    else {
                        continue;
                    };
                    if Box::pin(self.cluster_bucket_exists(&selection, key_path, start, end))
                        .await?
                    {
                        vec![directory_entry_with_mtime(
                            plan::child_key(
                                directory,
                                node,
                                GroupValue::Scalar {
                                    value: crate::library::ItemScalar::String(base.to_owned()),
                                },
                                next,
                            ),
                            base.into(),
                            inherited_calendar_mtime(directory),
                        )]
                    } else {
                        Vec::new()
                    }
                }
                Operation::ClusterMembers {
                    relation,
                    order_path,
                } => {
                    let mut after = String::new();
                    let mut out = Vec::new();
                    loop {
                        let page = Box::pin(self.reader.cluster_members(
                            selection.clone(),
                            relation.clone(),
                            order_path.clone(),
                            after.clone(),
                            128,
                        ))
                        .await?;
                        for item in cluster_member_entries(page.entries)? {
                            if item.entry.name == base {
                                out.push(item.entry);
                                if out.len() > readable_names::BUCKET_LIMIT as usize {
                                    return Err(name_capacity());
                                }
                            }
                        }
                        if !page.has_more || page.through.is_empty() {
                            break;
                        }
                        after = page.through;
                    }
                    out
                }
            };
            matches.extend(entries.into_iter().map(|mut entry| {
                entry.name = base.into();
                entry
            }));
            if matches.len() > readable_names::BUCKET_LIMIT as usize {
                return Err(name_capacity());
            }
        }
        number_entries(matches, base)
    }

    async fn location_name_bucket(
        &self,
        context: DirectoryRead<'_>,
        selection: &Selection,
        tree: &LocationTreeSpec,
        name: &names::NameTemplate,
        base: &str,
    ) -> Result<Vec<ViewEntry>, ConnectError> {
        let DirectoryRead {
            plan,
            directory,
            node,
        } = context;
        let components = location_components(directory, node);
        let rows = self
            .reader
            .location_lookup(
                selection.clone(),
                tree.clone(),
                components,
                base.to_owned(),
                name.clone(),
                plan.definition.providers.clone(),
            )
            .await?;
        let entries = location_entries(
            rows,
            directory,
            node,
            name,
            &plan.definition.providers,
            false,
        )?;
        number_entries(entries, base)
    }

    async fn source_name_bucket(
        &self,
        context: DirectoryRead<'_>,
        selection: &Selection,
        source: &SourceTree,
        name: &names::NameTemplate,
        position: Option<&SourceTreePosition>,
        base: &str,
    ) -> Result<Vec<ViewEntry>, ConnectError> {
        let DirectoryRead {
            plan,
            directory,
            node,
        } = context;
        let rows = if let Some(position) = position {
            let (value, prefix) = readable_names::decode(base)?;
            if value.is_empty() {
                Vec::new()
            } else {
                let identity = if prefix {
                    SourceTreeIdentity::DirectoryPrefix {
                        value_prefix: value,
                    }
                } else {
                    SourceTreeIdentity::Directory {
                        value_hash: blake3::hash(value.as_bytes()).to_hex().to_string(),
                    }
                };
                let page = self
                    .reader
                    .source_tree(
                        selection.clone(),
                        source.clone(),
                        Some(position.clone()),
                        Some(identity),
                        String::new(),
                        readable_names::BUCKET_LIMIT,
                    )
                    .await?;
                if page.has_more {
                    return Err(name_capacity());
                }
                page.entries
            }
        } else {
            self.reader
                .namespace_name_candidates(selection.clone(), source.clone(), base.into())
                .await?
        };
        let mut entries = BTreeMap::new();
        for entry in source_entries(
            rows,
            directory,
            node,
            source,
            name,
            position,
            &plan.definition.providers,
            false,
        )? {
            let identity = serde_json::to_string(&entry.identity)
                .map_err(|_| plan::invalid("entry identity encoding"))?;
            entries.insert(identity, entry);
        }
        if let Some(position) = position {
            let mut candidates = file_names::candidates_with(
                base,
                name,
                file_names::Context::Source,
                &plan.definition.providers,
            )?;
            for candidate in &mut candidates {
                if let Some((leaf, prefix)) = candidate.leaf.take() {
                    let mut components = position.components.clone();
                    components.push(leaf);
                    candidate.owner = plan::predicate_and(
                        candidate.owner.clone(),
                        file_names::string_predicate(
                            source.path.clone(),
                            components.join("/"),
                            prefix,
                        )?,
                    );
                }
            }
            for chunk in candidates.chunks(16) {
                let filter = name_filter(chunk);
                let page = Box::pin(self.reader.source_tree(
                    selection.clone(),
                    source.clone(),
                    Some(position.clone()),
                    Some(SourceTreeIdentity::Files {
                        source_predicate: filter.owner,
                        file_predicate: filter.file,
                    }),
                    String::new(),
                    readable_names::BUCKET_LIMIT,
                ))
                .await?;
                if page.has_more {
                    return Err(name_capacity());
                }
                for entry in source_entries(
                    page.entries,
                    directory,
                    node,
                    source,
                    name,
                    Some(position),
                    &plan.definition.providers,
                    false,
                )? {
                    let identity = serde_json::to_string(&entry.identity)
                        .map_err(|_| plan::invalid("entry identity encoding"))?;
                    entries.insert(identity, entry);
                }
                if entries.len() > readable_names::BUCKET_LIMIT as usize {
                    return Err(name_capacity());
                }
            }
        }
        number_entries(entries.into_values().collect(), base)
    }

    async fn assertion_name_bucket(
        &self,
        plan: &ViewPlan,
        node: &Node,
        selection: &Selection,
        name: &names::NameTemplate,
        base: &str,
    ) -> Result<Vec<ViewEntry>, ConnectError> {
        let context = if matches!(node.operation, Operation::Occurrences { .. }) {
            file_names::Context::Source
        } else {
            file_names::Context::Binding
        };
        let mut candidates =
            file_names::candidates_with(base, name, context, &plan.definition.providers)?;
        for candidate in &mut candidates {
            if let Some((value, prefix)) = candidate.leaf.take() {
                candidate.owner = plan::predicate_and(
                    candidate.owner.clone(),
                    ItemPredicate::PathLeaf {
                        path: vec![SOURCE_REL_PATH.into()],
                        value,
                        prefix,
                    },
                );
            }
        }
        let mut entries = BTreeMap::new();
        for chunk in candidates.chunks(16) {
            let filter = Some(name_filter(chunk));
            let (rows, more) = match &node.operation {
                Operation::ExpandWork { policy, .. } => {
                    let page = Box::pin(self.reader.representations(
                        selection.clone(),
                        policy.clone(),
                        filter,
                        String::new(),
                        readable_names::BUCKET_LIMIT,
                    ))
                    .await?;
                    let hydrated = self
                        .hydrate_representation_entries(plan, selection, page.entries, name)
                        .await?;
                    (
                        hydrated.into_iter().map(|item| item.entry).collect(),
                        page.has_more,
                    )
                }
                Operation::Representations { policy, .. } => {
                    let page = Box::pin(self.reader.bindings(
                        selection.clone(),
                        policy.clone(),
                        filter,
                        String::new(),
                        readable_names::BUCKET_LIMIT,
                    ))
                    .await?;
                    let hydrated = self
                        .hydrate_representation_entries(plan, selection, page.entries, name)
                        .await?;
                    (
                        hydrated.into_iter().map(|item| item.entry).collect(),
                        page.has_more,
                    )
                }
                Operation::Occurrences { .. } => {
                    let page = Box::pin(self.reader.occurrences(
                        selection.clone(),
                        plan.definition.order.clone(),
                        filter,
                        String::new(),
                        readable_names::BUCKET_LIMIT,
                    ))
                    .await?;
                    (
                        occurrence_entries(page.entries, name, &plan.definition.providers, false)?,
                        page.has_more,
                    )
                }
                _ => return Err(plan::invalid("expected an assertion leaf")),
            };
            if more {
                return Err(name_capacity());
            }
            for entry in rows.into_iter().filter(|entry| entry.name == base) {
                let identity = serde_json::to_string(&entry.identity)
                    .map_err(|_| plan::invalid("entry identity encoding"))?;
                entries.insert(identity, entry);
            }
            if entries.len() > readable_names::BUCKET_LIMIT as usize {
                return Err(name_capacity());
            }
        }
        number_entries(entries.into_values().collect(), base)
    }

    async fn member_entries(
        &self,
        context: DirectoryRead<'_>,
        selection: &Selection,
        name: &names::NameTemplate,
        open: &MemberOpen,
        rows: Vec<weft_core::items::DateMember>,
    ) -> Result<Vec<ViewEntry>, ConnectError> {
        let DirectoryRead {
            plan,
            directory,
            node,
        } = context;
        let (mut facts, mtimes) = Box::pin(self.item_name_facts(
            plan,
            selection,
            name,
            rows.iter().map(|row| row.item.id.clone()).collect(),
        ))
        .await?;
        let clean_nfc = date_names::clean_nfc_enabled(plan);
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let mut naming = facts.remove(&row.item.id).ok_or_else(plan::stale)?;
            let mtime_ns = match open {
                MemberOpen::Directory { .. } => mtimes.get(&row.item.id).copied().flatten(),
                MemberOpen::File => None,
            };
            naming.title = row.item.title.clone();
            naming.file_hash = row.item.file.as_ref().map(|file| file.hash.clone());
            let rendered = match open {
                MemberOpen::Directory { .. } => {
                    if clean_nfc {
                        date_layout::render_clean_directory_template(
                            name,
                            &naming,
                            &plan.definition.providers,
                        )?
                    } else {
                        readable_names::render_with(name, &naming, &plan.definition.providers)?
                    }
                }
                MemberOpen::File => {
                    if clean_nfc {
                        date_layout::render_clean_file_template(
                            name,
                            &naming,
                            &plan.definition.providers,
                        )?
                    } else {
                        file_names::render_with(name, &naming, &plan.definition.providers)?
                    }
                }
            };
            let (identity, target) = match open {
                MemberOpen::Directory { next } => {
                    let key = plan::child_key(
                        directory,
                        node,
                        GroupValue::Item {
                            id: row.item.id.clone(),
                        },
                        next,
                    );
                    (
                        EntryIdentity::Directory { key: key.clone() },
                        ViewTarget::Directory { key },
                    )
                }
                MemberOpen::File if row.item.file.is_some() => (
                    EntryIdentity::Item {
                        unit: plan.matching.result_unit,
                        id: row.item.id.clone(),
                    },
                    ViewTarget::File { item: row.item },
                ),
                MemberOpen::File => {
                    return Err(plan::invalid("selected file unit has no canonical File"));
                }
            };
            entries.push(ViewEntry {
                identity,
                target,
                name: rendered,
                field_used: row.field_used,
                date_family: row.family,
                mtime_ns,
            });
        }
        Ok(entries)
    }

    async fn item_name_facts(
        &self,
        plan: &ViewPlan,
        selection: &Selection,
        name: &names::NameTemplate,
        ids: Vec<String>,
    ) -> Result<
        (
            BTreeMap<String, names::NameFacts>,
            BTreeMap<String, Option<i64>>,
        ),
        ConnectError,
    > {
        let owners = ids
            .iter()
            .cloned()
            .map(|id| PropertyOwner::Item { id })
            .collect::<Vec<_>>();
        let raw_props = property_map(
            self.reader
                .properties(owners.clone(), &plan.generation)
                .await?,
            &owners,
        )?;
        let mut facts = BTreeMap::new();
        let mut mtimes = BTreeMap::new();
        for id in ids {
            let props = &raw_props[&PropertyOwner::Item { id: id.clone() }];
            mtimes.insert(id.clone(), date_layout::work_mtime_ns(props));
            facts.insert(id, name_facts(props)?);
        }
        if name.tokens.iter().any(|token| {
            matches!(
                token,
                names::NameToken::Creator
                    | names::NameToken::DateCreator
                    | names::NameToken::DateSourceLabel
                    | names::NameToken::DateTitle
                    | names::NameToken::DateBody
            )
        }) {
            let owners = facts
                .iter()
                .map(|(id, naming)| {
                    let role = presets::creator_role_for(
                        naming.provider.as_deref(),
                        &plan.definition.providers,
                    );
                    (id.clone(), role.to_owned())
                })
                .collect::<Vec<_>>();
            let mut creators = self.reader.creator_names(selection, &owners).await?;
            for (id, naming) in &mut facts {
                naming.creator = creators.remove(id).ok_or_else(plan::stale)?;
            }
        }
        Ok((facts, mtimes))
    }

    async fn group_entries(
        &self,
        context: DirectoryRead<'_>,
        selection: &Selection,
        key: &Grouping,
        next: &Node,
        rows: Vec<GroupRow>,
        include_mtimes: bool,
    ) -> Result<Vec<ExecutedEntry>, ConnectError> {
        let DirectoryRead {
            plan,
            directory,
            node,
        } = context;
        let (mut facts, work_mtimes) = if let Grouping::NamedRelation { name, .. } = key {
            let owners = rows
                .iter()
                .filter_map(|row| match &row.key {
                    GroupValue::Item { id } => Some(id.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            if owners.is_empty() {
                (BTreeMap::new(), BTreeMap::new())
            } else {
                Box::pin(self.item_name_facts(plan, selection, name, owners)).await?
            }
        } else {
            (BTreeMap::new(), BTreeMap::new())
        };
        let group_mtimes = if include_mtimes
            && uses_semantic_group_mtimes(plan)
            && matches!(key, Grouping::Relation { .. } | Grouping::Property { .. })
            && !rows.is_empty()
        {
            let mut times = BTreeMap::new();
            let mut values = Vec::new();
            for row in &rows {
                if let Some(retained) = self.retained_group_mtimes
                    && let Some(time) = retained.get(
                        &serde_json::to_vec(&plan::child_key(
                            directory,
                            node,
                            row.key.clone(),
                            next,
                        ))
                        .map_err(|_| plan::invalid("directory key encoding"))?,
                    )
                {
                    times.insert(
                        serde_json::to_string(&row.key)
                            .map_err(|_| plan::invalid("group key encoding"))?,
                        *time,
                    );
                } else {
                    values.push(row.key.clone());
                }
            }
            if !values.is_empty() {
                times.extend(
                    self.reader
                        .group_latest_mtimes(selection, key, &values)
                        .await?,
                );
            }
            times
        } else {
            BTreeMap::new()
        };
        let clean_nfc = date_names::clean_nfc_enabled(plan);
        rows.into_iter()
            .map(|row| {
                let (label, mtime_ns, escaped) = match (key, &row.key) {
                    (_, GroupValue::Date { key: date_key }) => {
                        (row.title, date_layout::calendar_mtime_ns(*date_key), false)
                    }
                    (Grouping::NamedRelation { name, .. }, GroupValue::Item { id }) => {
                        let mut naming = facts.remove(id).ok_or_else(plan::stale)?;
                        let mtime = work_mtimes.get(id).copied().flatten();
                        naming.title = row.title;
                        if clean_nfc {
                            let rendered = date_layout::render_clean_directory_template(
                                name,
                                &naming,
                                &plan.definition.providers,
                            )?;
                            (rendered, mtime, false)
                        } else {
                            let rendered = readable_names::render_with(
                                name,
                                &naming,
                                &plan.definition.providers,
                            )?;
                            (rendered, mtime, !date_layout::is_date_work_template(name))
                        }
                    }
                    _ => {
                        let mtime = serde_json::to_string(&row.key)
                            .ok()
                            .and_then(|id| group_mtimes.get(&id).copied());
                        if clean_nfc {
                            (
                                date_layout::clean_directory_component(&row.title)?,
                                mtime,
                                false,
                            )
                        } else {
                            (group_name(&row)?, mtime, true)
                        }
                    }
                };
                Ok(ExecutedEntry::plain(
                    directory_entry_with_mtime(
                        plan::child_key(directory, node, row.key, next),
                        label,
                        mtime_ns,
                    ),
                    escaped,
                ))
            })
            .collect()
    }

    /// Read the complete bounded name bucket for a cold lookup or partial page.
    async fn member_name_bucket(
        &self,
        context: DirectoryRead<'_>,
        selection: &Selection,
        name: &names::NameTemplate,
        open: &MemberOpen,
        base: &str,
    ) -> Result<Vec<ViewEntry>, ConnectError> {
        let plan = context.plan;
        let predicate = match open {
            MemberOpen::Directory { .. } => readable_names::title_predicate(base, name)?,
            MemberOpen::File => ItemPredicate::Or {
                predicates: file_names::candidates_with(
                    base,
                    name,
                    file_names::Context::Member,
                    &plan.definition.providers,
                )?
                .into_iter()
                .map(|candidate| plan::predicate_and(candidate.owner, candidate.file))
                .collect(),
            },
        };
        let predicates = match predicate {
            ItemPredicate::Or { predicates } => predicates,
            predicate => vec![predicate],
        };
        let mut rows = BTreeMap::new();
        // Keep ordinary query validation budgets for the rest of the selection.
        let chunk_size = if matches!(open, MemberOpen::File) {
            8
        } else {
            32
        };
        for chunk in predicates.chunks(chunk_size) {
            let mut selected = selection.clone();
            selected.narrow_units(ItemPredicate::Or {
                predicates: chunk.to_vec(),
            });
            let page = Box::pin(self.reader.members(
                selected,
                Vec::new(),
                String::new(),
                readable_names::BUCKET_LIMIT,
            ))
            .await?;
            if page.has_more {
                return Err(name_capacity());
            }
            for row in page.entries {
                rows.insert(row.item.id.clone(), row);
            }
            if rows.len() > readable_names::BUCKET_LIMIT as usize {
                return Err(name_capacity());
            }
        }
        let entries = Box::pin(self.member_entries(
            context,
            selection,
            name,
            open,
            rows.into_values().collect(),
        ))
        .await?;
        number_entries(entries, base)
    }

    // A transparent branch recursively polls its children. Construct each selected
    // page future on the heap before polling so parent levels only hold their cursor.
    fn execute_entries<'p>(
        &'p self,
        context: DirectoryRead<'p>,
        selection: Selection,
        after: String,
        limit: u32,
        times: EntryTimes,
    ) -> impl Future<Output = Result<(Vec<ExecutedEntry>, String, bool), ConnectError>> + 'p {
        let DirectoryRead {
            plan,
            directory,
            node,
        } = context;
        if let Operation::Branch {
            branches,
            directories: false,
        } = &node.operation
        {
            let check_unique = matches!(times, EntryTimes::ForNaming)
                && after.is_empty()
                && directory == &plan.root
                && plan.has_partitioned_native(directory);
            futures::future::Either::Left(Box::pin(self.transparent_page(
                context,
                branches,
                after,
                limit,
                check_unique,
            )))
        } else {
            futures::future::Either::Right(Box::pin(
                self.node_page(plan, directory, node, selection, after, limit),
            ))
        }
    }

    async fn transparent_page(
        &self,
        read: DirectoryRead<'_>,
        branches: &[Branch],
        after: String,
        limit: u32,
        check_unique: bool,
    ) -> Result<(Vec<ExecutedEntry>, String, bool), ConnectError> {
        let DirectoryRead {
            plan,
            directory,
            node,
        } = read;
        let mut cursor: BranchCursor = if after.is_empty() {
            BranchCursor::default()
        } else {
            serde_json::from_str(&after).map_err(|_| plan::invalid("invalid branch cursor"))?
        };
        if cursor.branch >= branches.len() {
            return Err(plan::invalid("invalid branch cursor"));
        }
        // Transparent branches are disjoint SQL selections in explicit
        // priority order. Each stream applies its own final SQL order;
        // names/rows are never regrouped or sorted after fetching.
        let mut entries = Vec::new();
        while cursor.branch < branches.len() && entries.len() < limit as usize {
            let branch = &branches[cursor.branch];
            let child = plan::child_key(
                directory,
                node,
                GroupValue::Branch {
                    id: branch.id.clone(),
                },
                &branch.next,
            );
            let (_, branch_selection) = Box::pin(self.resolve(plan, &child)).await?;
            let remaining = limit - entries.len() as u32;
            // Only the final provider group can see every earlier sibling.
            let (page, through, more) = if check_unique
                && cursor.branch + 1 == branches.len()
                && let Operation::Group {
                    key: key @ Grouping::Property { .. },
                    direction,
                    next,
                } = &branch.next.operation
            {
                Box::pin(self.node_page_group(
                    DirectoryRead {
                        plan,
                        directory: &child,
                        node: &branch.next,
                    },
                    branch_selection,
                    key,
                    *direction,
                    next,
                    cursor.after,
                    remaining,
                    Some(&entries),
                ))
                .await?
            } else {
                self.execute_entries(
                    DirectoryRead {
                        plan,
                        directory: &child,
                        node: &branch.next,
                    },
                    branch_selection,
                    cursor.after,
                    remaining,
                    EntryTimes::Required,
                )
                .await?
            };
            entries.extend(page);
            if more {
                cursor.after = through;
                return Ok((
                    entries,
                    serde_json::to_string(&cursor).map_err(|_| plan::invalid("cursor encoding"))?,
                    true,
                ));
            }
            cursor.branch += 1;
            cursor.after = String::new();
        }
        let more = cursor.branch < branches.len();
        Ok((
            entries,
            serde_json::to_string(&cursor).map_err(|_| plan::invalid("cursor encoding"))?,
            more,
        ))
    }

    async fn node_page(
        &self,
        plan: &ViewPlan,
        directory: &DirectoryKey,
        node: &Node,
        selection: Selection,
        after: String,
        limit: u32,
    ) -> Result<(Vec<ExecutedEntry>, String, bool), ConnectError> {
        let context = DirectoryRead {
            plan,
            directory,
            node,
        };
        match &node.operation {
            Operation::Branch { branches, .. } => {
                Box::pin(self.node_page_branch(context, &selection, branches, &after, limit)).await
            }
            Operation::Group {
                key,
                direction,
                next,
            } => {
                Box::pin(self.node_page_group(
                    context, selection, key, *direction, next, after, limit, None,
                ))
                .await
            }
            Operation::OptionalLevel { key, next } => {
                Box::pin(self.node_page_optional_level(context, selection, key, next, after, limit))
                    .await
            }
            Operation::Members { name, open } => {
                Box::pin(self.node_page_members(context, selection, name, open, after, limit)).await
            }
            Operation::ExpandWork { policy, name } => {
                Box::pin(self.node_page_expand_work(context, selection, policy, name, after, limit))
                    .await
            }
            Operation::Representations { policy, name } => {
                Box::pin(
                    self.node_page_representations(context, selection, policy, name, after, limit),
                )
                .await
            }
            Operation::Occurrences { name } => {
                Box::pin(self.node_page_occurrences(context, selection, name, after, limit)).await
            }
            Operation::PreserveSourceTree { source, name } => {
                Box::pin(self.node_page_source_tree(context, selection, source, name, after, limit))
                    .await
            }
            Operation::LocationTree { tree, name } => {
                Box::pin(self.node_page_location_tree(context, selection, tree, name, after, limit))
                    .await
            }
            Operation::ClusterBuckets {
                key_path,
                bucket_size,
                next,
            } => {
                Box::pin(self.node_page_cluster_buckets(
                    context,
                    selection,
                    key_path,
                    *bucket_size,
                    next,
                    &after,
                    limit,
                ))
                .await
            }
            Operation::ClusterMembers {
                relation,
                order_path,
            } => {
                Box::pin(
                    self.node_page_cluster_members(selection, relation, order_path, after, limit),
                )
                .await
            }
            Operation::Adaptive {
                threshold,
                count_unit,
                flat,
                split,
            } => {
                Box::pin(self.node_page_adaptive(
                    context,
                    selection,
                    *threshold,
                    *count_unit,
                    flat,
                    split,
                    after,
                    limit,
                ))
                .await
            }
        }
    }

    pub(super) async fn branch_directory_visible(
        &self,
        selection: &Selection,
        branches: &[Branch],
        index: usize,
    ) -> Result<bool, ConnectError> {
        let branch = &branches[index];
        if !branch.omit_if_empty {
            return Ok(true);
        }
        let mut child_selection = selection.clone();
        child_selection
            .date_sources
            .extend(branch.date_sources.clone());
        if child_selection.date_sources.len() > 8 {
            return Err(plan::invalid("date source constraint budget exceeded"));
        }
        child_selection.narrow_units(branch_predicate(branches, index));
        Ok(self.reader.count(child_selection, 1).await?.value > 0)
    }

    async fn node_page_branch(
        &self,
        context: DirectoryRead<'_>,
        selection: &Selection,
        branches: &[Branch],
        after: &str,
        limit: u32,
    ) -> Result<(Vec<ExecutedEntry>, String, bool), ConnectError> {
        let DirectoryRead {
            plan,
            directory,
            node,
        } = context;
        let start = if after.is_empty() {
            0
        } else {
            branches
                .iter()
                .position(|b| b.id == after)
                .ok_or_else(|| plan::invalid("invalid branch cursor"))?
                + 1
        };
        // Fixed configured branches without `omit_if_empty` are not dynamic SQL
        // groups and do not run existence/count queries merely to render a directory.
        let inherited_mtime = inherited_calendar_mtime(directory);
        let clean_nfc = date_names::clean_nfc_enabled(plan);
        let mut entries = Vec::new();
        let mut last_id = String::new();
        let mut has_more = false;
        for (index, branch) in branches.iter().enumerate().skip(start) {
            if !Box::pin(self.branch_directory_visible(selection, branches, index)).await? {
                continue;
            }
            if entries.len() >= limit as usize {
                has_more = true;
                break;
            }
            let label = if clean_nfc {
                date_layout::clean_directory_component(&branch.label)?
            } else {
                readable_names::component(&branch.label)?
            };
            entries.push(ExecutedEntry::plain(
                directory_entry_with_mtime(
                    plan::child_key(
                        directory,
                        node,
                        GroupValue::Branch {
                            id: branch.id.clone(),
                        },
                        &branch.next,
                    ),
                    label,
                    inherited_mtime,
                ),
                !clean_nfc,
            ));
            last_id = branch.id.clone();
        }
        Ok((entries, last_id, has_more))
    }

    #[allow(clippy::too_many_arguments)]
    async fn node_page_group(
        &self,
        context: DirectoryRead<'_>,
        selection: Selection,
        key: &Grouping,
        direction: crate::library::ItemSortDirection,
        next: &Node,
        after: String,
        limit: u32,
        sibling_prefix: Option<&[ExecutedEntry]>,
    ) -> Result<(Vec<ExecutedEntry>, String, bool), ConnectError> {
        let parent = context
            .directory
            .groups
            .iter()
            .rev()
            .find_map(|g| match g.value {
                GroupValue::Date { key } => Some(key),
                _ => None,
            });
        let page = Box::pin(self.reader.groups(
            selection.clone(),
            key.clone(),
            parent,
            direction,
            after,
            limit,
        ))
        .await?;
        // Display and subroot resolution only need times to order colliding clean names.
        // Reuse the same group rows for exact rendering if any siblings collide.
        if let Some(prefix) = sibling_prefix
            && !page.has_more
        {
            let entries = Box::pin(self.group_entries(
                context,
                &selection,
                key,
                next,
                page.entries.clone(),
                false,
            ))
            .await?;
            let mut names = BTreeSet::new();
            if prefix
                .iter()
                .chain(&entries)
                .all(|item| names.insert(date_names::normalized_literal(item)))
            {
                return Ok((entries, page.through, false));
            }
        }
        let entries =
            Box::pin(self.group_entries(context, &selection, key, next, page.entries, true))
                .await?;
        Ok((entries, page.through, page.has_more))
    }

    async fn node_page_optional_level(
        &self,
        context: DirectoryRead<'_>,
        selection: Selection,
        key: &Grouping,
        next: &Node,
        after: String,
        limit: u32,
    ) -> Result<(Vec<ExecutedEntry>, String, bool), ConnectError> {
        let DirectoryRead {
            plan,
            directory,
            node,
        } = context;
        // Two disjoint SQL streams, in declared directory-first order.
        // Group keys and the missing-group members each finish their
        // grouping/order before LIMIT; nothing is regrouped or sorted here.
        let mut cursor: OptionalCursor = if after.is_empty() {
            OptionalCursor::default()
        } else {
            serde_json::from_str(&after)
                .map_err(|_| plan::invalid("invalid optional-level cursor"))?
        };
        let mut entries = Vec::new();
        if !cursor.members {
            let mut known = selection.clone();
            let missing_only = read::group_predicate(&weft_core::items::ItemGroupConstraint {
                selector: read::selector(key)?,
                key: weft_core::items::ItemGroupKey::Missing,
            })?;
            // NOT(missing) is conjoined with the original selection.
            known.narrow_units(ItemPredicate::Not {
                predicate: Box::new(missing_only),
            });
            let page = Box::pin(self.reader.groups(
                known.clone(),
                key.clone(),
                None,
                crate::library::ItemSortDirection::Asc,
                cursor.after,
                limit,
            ))
            .await?;
            entries = Box::pin(self.group_entries(context, &known, key, next, page.entries, true))
                .await?;
            if page.has_more {
                return Ok((
                    entries,
                    serde_json::to_string(&OptionalCursor {
                        members: false,
                        after: page.through,
                    })
                    .map_err(|_| plan::invalid("cursor encoding"))?,
                    true,
                ));
            }
            cursor = OptionalCursor {
                members: true,
                after: String::new(),
            };
            if entries.len() == limit as usize {
                return Ok((
                    entries,
                    serde_json::to_string(&cursor).map_err(|_| plan::invalid("cursor encoding"))?,
                    true,
                ));
            }
        }
        let mut missing = selection;
        narrow(&mut missing, key, &GroupValue::Missing)?;
        let virtual_parent = plan::child_key(directory, node, GroupValue::Missing, next);
        let (members, through, has_more) = self
            .execute_entries(
                DirectoryRead {
                    plan,
                    directory: &virtual_parent,
                    node: next,
                },
                missing,
                cursor.after,
                limit - entries.len() as u32,
                EntryTimes::Required,
            )
            .await?;
        entries.extend(members);
        Ok((
            entries,
            serde_json::to_string(&OptionalCursor {
                members: true,
                after: through,
            })
            .map_err(|_| plan::invalid("cursor encoding"))?,
            has_more,
        ))
    }

    async fn node_page_members(
        &self,
        context: DirectoryRead<'_>,
        selection: Selection,
        name: &names::NameTemplate,
        open: &MemberOpen,
        after: String,
        limit: u32,
    ) -> Result<(Vec<ExecutedEntry>, String, bool), ConnectError> {
        let plan = context.plan;
        let page = Box::pin(self.reader.members(
            selection.clone(),
            plan.definition.order.clone(),
            after,
            limit,
        ))
        .await?;
        let entries =
            Box::pin(self.member_entries(context, &selection, name, open, page.entries)).await?;
        let escaped = !date_names::clean_nfc_enabled(plan)
            && !date_layout::is_date_work_template(name)
            && !date_layout::is_date_flat_template(name);
        Ok((
            entries
                .into_iter()
                .map(|entry| ExecutedEntry::plain(entry, escaped))
                .collect(),
            page.through,
            page.has_more,
        ))
    }

    async fn node_page_expand_work(
        &self,
        context: DirectoryRead<'_>,
        selection: Selection,
        policy: &RepresentationPolicy,
        name: &names::NameTemplate,
        after: String,
        limit: u32,
    ) -> Result<(Vec<ExecutedEntry>, String, bool), ConnectError> {
        let plan = context.plan;
        if plan.matching.result_unit != ResultUnit::Work {
            return Err(plan::invalid("ExpandWork requires a Work selection"));
        }
        let page = Box::pin(self.reader.representations(
            selection.clone(),
            policy.clone(),
            None,
            after,
            limit,
        ))
        .await?;
        let entries =
            Box::pin(self.hydrate_representation_entries(plan, &selection, page.entries, name))
                .await?;
        Ok((entries, page.through, page.has_more))
    }

    async fn node_page_representations(
        &self,
        context: DirectoryRead<'_>,
        selection: Selection,
        policy: &BindingPolicy,
        name: &names::NameTemplate,
        after: String,
        limit: u32,
    ) -> Result<(Vec<ExecutedEntry>, String, bool), ConnectError> {
        let plan = context.plan;
        let page =
            Box::pin(
                self.reader
                    .bindings(selection.clone(), policy.clone(), None, after, limit),
            )
            .await?;
        let entries =
            Box::pin(self.hydrate_representation_entries(plan, &selection, page.entries, name))
                .await?;
        Ok((entries, page.through, page.has_more))
    }

    async fn node_page_occurrences(
        &self,
        context: DirectoryRead<'_>,
        selection: Selection,
        name: &names::NameTemplate,
        after: String,
        limit: u32,
    ) -> Result<(Vec<ExecutedEntry>, String, bool), ConnectError> {
        let plan = context.plan;
        let page = Box::pin(self.reader.occurrences(
            selection,
            plan.definition.order.clone(),
            None,
            after,
            limit,
        ))
        .await?;
        let clean_nfc = date_names::clean_nfc_enabled(plan);
        Ok((
            occurrence_entries(page.entries, name, &plan.definition.providers, clean_nfc)?
                .into_iter()
                .map(|entry| ExecutedEntry::plain(entry, !clean_nfc))
                .collect(),
            page.through,
            page.has_more,
        ))
    }

    async fn node_page_source_tree(
        &self,
        context: DirectoryRead<'_>,
        selection: Selection,
        source: &SourceTree,
        name: &names::NameTemplate,
        after: String,
        limit: u32,
    ) -> Result<(Vec<ExecutedEntry>, String, bool), ConnectError> {
        let DirectoryRead {
            plan,
            directory,
            node,
        } = context;
        let position = source_position(directory, node);
        let page = Box::pin(self.reader.source_tree(
            selection.clone(),
            source.clone(),
            position.clone(),
            None,
            after,
            limit,
        ))
        .await?;
        let clean_nfc = date_names::clean_nfc_enabled(plan);
        Ok((
            source_entries(
                page.entries,
                directory,
                node,
                source,
                name,
                position.as_ref(),
                &plan.definition.providers,
                clean_nfc,
            )?
            .into_iter()
            .map(|entry| ExecutedEntry::plain(entry, !clean_nfc))
            .collect(),
            page.through,
            page.has_more,
        ))
    }

    async fn node_page_location_tree(
        &self,
        context: DirectoryRead<'_>,
        selection: Selection,
        tree: &LocationTreeSpec,
        name: &names::NameTemplate,
        after: String,
        limit: u32,
    ) -> Result<(Vec<ExecutedEntry>, String, bool), ConnectError> {
        let DirectoryRead {
            plan,
            directory,
            node,
        } = context;
        let components = location_components(directory, node);
        let page = Box::pin(self.reader.location_children(
            selection.clone(),
            tree.clone(),
            components,
            after,
            limit,
        ))
        .await?;
        let clean_nfc = date_names::clean_nfc_enabled(plan);
        Ok((
            location_entries(
                page.entries,
                directory,
                node,
                name,
                &plan.definition.providers,
                clean_nfc,
            )?
            .into_iter()
            .map(|entry| ExecutedEntry::plain(entry, !clean_nfc))
            .collect(),
            page.through,
            page.has_more,
        ))
    }

    pub(super) async fn cluster_bucket_exists(
        &self,
        selection: &Selection,
        key_path: &[String],
        start: u64,
        end: u64,
    ) -> Result<bool, ConnectError> {
        let mut narrowed = selection.clone();
        narrowed.narrow_units(plan::cluster_bucket_predicate(key_path, start, end));
        Ok(self.reader.count(narrowed, 1).await?.value > 0)
    }

    #[allow(clippy::too_many_arguments)]
    async fn node_page_cluster_buckets(
        &self,
        context: DirectoryRead<'_>,
        selection: Selection,
        key_path: &[String],
        bucket_size: u32,
        next: &Node,
        after: &str,
        limit: u32,
    ) -> Result<(Vec<ExecutedEntry>, String, bool), ConnectError> {
        let DirectoryRead {
            directory, node, ..
        } = context;
        let mut min_exclusive: u64 = if after.is_empty() {
            0
        } else {
            let (_, end) = plan::parse_cluster_bucket_range(after, bucket_size)
                .ok_or_else(|| plan::invalid("invalid cluster bucket cursor"))?;
            end
        };
        let inherited_mtime = inherited_calendar_mtime(directory);
        let mut entries = Vec::with_capacity((limit as usize).min(128));
        let mut has_more = false;

        // Seek bucket-by-bucket over the indexed integer property in exact
        // numeric ASC order via a `LIMIT 1` ordered member probe (avoiding
        // materializing/deduping/sorting all remaining group keys per page).
        loop {
            if min_exclusive >= i64::MAX as u64 {
                break;
            }
            let Some(num) = Box::pin(self.reader.next_cluster_bucket_num(
                selection.clone(),
                key_path.to_vec(),
                min_exclusive,
            ))
            .await?
            else {
                break;
            };
            let (start, end) = plan::cluster_bucket_range(num, bucket_size);
            if entries.len() >= limit as usize {
                has_more = true;
                break;
            }
            let label = plan::cluster_bucket_label(start, bucket_size);
            entries.push(ExecutedEntry::plain(
                directory_entry_with_mtime(
                    plan::child_key(
                        directory,
                        node,
                        GroupValue::Scalar {
                            value: crate::library::ItemScalar::String(label.clone()),
                        },
                        next,
                    ),
                    label,
                    inherited_mtime,
                ),
                false,
            ));
            min_exclusive = end;
        }
        let through = entries
            .last()
            .map_or(String::new(), |item| item.entry.name.clone());
        Ok((entries, through, has_more))
    }

    async fn node_page_cluster_members(
        &self,
        selection: Selection,
        relation: &str,
        order_path: &[String],
        after: String,
        limit: u32,
    ) -> Result<(Vec<ExecutedEntry>, String, bool), ConnectError> {
        let mut cursor = after;
        loop {
            let page = Box::pin(self.reader.cluster_members(
                selection.clone(),
                relation.to_owned(),
                order_path.to_vec(),
                cursor,
                limit,
            ))
            .await?;
            let entries = cluster_member_entries(page.entries)?;
            if !entries.is_empty() || !page.has_more || page.through.is_empty() {
                return Ok((entries, page.through, page.has_more));
            }
            cursor = page.through;
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn node_page_adaptive(
        &self,
        context: DirectoryRead<'_>,
        selection: Selection,
        threshold: u32,
        count_unit: ResultUnit,
        flat: &Node,
        split: &Node,
        after: String,
        limit: u32,
    ) -> Result<(Vec<ExecutedEntry>, String, bool), ConnectError> {
        let DirectoryRead {
            plan, directory, ..
        } = context;
        if count_unit != plan.matching.result_unit {
            return Err(plan::invalid("adaptive unit mismatch"));
        }
        let count = Box::pin(self.reader.count(selection.clone(), threshold)).await?;
        let selected = if plan::split_group(count.value, threshold) {
            split
        } else {
            flat
        };
        self.execute_entries(
            DirectoryRead {
                plan,
                directory,
                node: selected,
            },
            selection,
            after,
            limit,
            EntryTimes::Required,
        )
        .await
    }

    async fn resolve<'p>(
        &self,
        plan: &'p ViewPlan,
        directory: &DirectoryKey,
    ) -> Result<(&'p Node, Selection), ConnectError> {
        plan.node(directory)?;
        let mut node = &plan.definition.tree;
        let mut selection = Selection {
            query: plan.matching.query.clone(),
            binding: plan.selection_binding()?,
            occurrence: plan.matching.occurrence.clone(),
            unit: plan.definition.unit.clone(),
            dates: plan.definition.dates.clone(),
            minimum_date: plan.definition.minimum_date.clone(),
            filter: DateMemberFilter::All,
            generation: plan.generation.clone(),
            groups: Vec::new(),
            date_sources: Vec::new(),
            unit_predicate: ItemPredicate::default(),
        };
        let mut remaining = directory.groups.iter().peekable();
        let mut source_position_seen = false;
        for _ in 0..272 {
            if node.id == directory.node && remaining.peek().is_none() {
                return Ok((node, selection));
            }
            if let Operation::Adaptive {
                threshold,
                count_unit,
                flat,
                split,
            } = &node.operation
            {
                if *count_unit != plan.matching.result_unit {
                    return Err(plan::invalid("adaptive unit mismatch"));
                }
                let count = self.reader.count(selection.clone(), *threshold).await?;
                node = if plan::split_group(count.value, *threshold) {
                    split
                } else {
                    flat
                };
                continue;
            }
            let binding = remaining
                .next()
                .filter(|b| b.node == node.id)
                .ok_or_else(|| plan::invalid("directory path does not follow the typed tree"))?;
            match (&node.operation, &binding.value) {
                (Operation::Branch { branches, .. }, GroupValue::Branch { id }) => {
                    let index = branches
                        .iter()
                        .position(|b| b.id == *id)
                        .ok_or_else(|| plan::invalid("unknown branch"))?;
                    let branch = &branches[index];
                    selection.date_sources.extend(branch.date_sources.clone());
                    if selection.date_sources.len() > 8 {
                        return Err(plan::invalid("date source constraint budget exceeded"));
                    }
                    // Identity inputs are already the final unit, including
                    // dated selections. Admit this branch before date reduction
                    // so indexed kind/provider constraints can drive the query.
                    // Projected and composite units remain constrained after
                    // projection through narrow_units' existing guard.
                    selection.narrow_units(branch_predicate(branches, index));
                    node = &branch.next;
                }
                (
                    Operation::ClusterBuckets {
                        key_path,
                        bucket_size,
                        next,
                    },
                    GroupValue::Scalar {
                        value: crate::library::ItemScalar::String(label),
                    },
                ) => {
                    let (start, end) = plan::parse_cluster_bucket_range(label, *bucket_size)
                        .ok_or_else(|| plan::invalid("invalid cluster bucket range"))?;
                    selection.narrow_units(plan::cluster_bucket_predicate(key_path, start, end));
                    node = next;
                }
                (
                    Operation::Group { key, next, .. } | Operation::OptionalLevel { key, next },
                    value,
                ) => {
                    narrow(&mut selection, key, value)?;
                    node = plan::group_next(next, value);
                }
                (
                    Operation::Members {
                        open: MemberOpen::Directory { next },
                        ..
                    },
                    GroupValue::Item { id },
                ) => {
                    names::canonical_uuid(id)?;
                    selection.narrow_units(ItemPredicate::Ids {
                        ids: vec![id.clone()],
                    });
                    node = next;
                }
                (
                    Operation::PreserveSourceTree { source, .. },
                    GroupValue::SourcePath {
                        namespace,
                        components,
                    },
                ) => {
                    if source_position_seen {
                        return Err(plan::invalid("duplicate source position"));
                    }
                    names::canonical_uuid(namespace)?;
                    if !components.is_empty() {
                        validate_components(components, usize::from(source.max_depth))?;
                    }
                    selection
                        .groups
                        .push(weft_core::items::ItemGroupConstraint {
                            selector: weft_core::items::ItemGroupSelector::Target {
                                steps: source.namespace_steps(),
                            },
                            key: weft_core::items::ItemGroupKey::Target {
                                id: namespace.clone(),
                            },
                        });
                    source_position_seen = true;
                }
                (
                    Operation::LocationTree { tree, .. },
                    GroupValue::LocationPath { components, .. },
                ) => {
                    if source_position_seen {
                        return Err(plan::invalid("duplicate location position"));
                    }
                    if !components.is_empty() {
                        validate_components(components, usize::from(tree.max_depth))?;
                    }
                    source_position_seen = true;
                }
                _ => return Err(plan::invalid("group identity does not match typed node")),
            }
        }
        Err(plan::invalid("view/source tree depth exceeded"))
    }
}

/// First matching branch wins, even when caller predicates overlap.
fn uses_semantic_group_mtimes(plan: &ViewPlan) -> bool {
    !date_names::is_date_type(plan)
        && plan.definition.unit == DateUnitSelector::Identity
        && !plan.definition.dates.fields.is_empty()
}

fn branch_predicate(branches: &[Branch], index: usize) -> ItemPredicate {
    let mut predicate = branches[index].predicate.clone();
    if branches[index].independent {
        return predicate;
    }
    // Apply De Morgan (`Not(b0) AND Not(b1) ...`) instead of `Not(Or(b0, b1, ...))`
    // so prior-branch exclusions flatten into the top-level `And` without adding
    // an extra predicate nesting level.
    for prior in &branches[..index] {
        predicate = plan::predicate_and(
            predicate,
            ItemPredicate::Not {
                predicate: Box::new(prior.predicate.clone()),
            },
        );
    }
    predicate
}

fn narrow(
    selection: &mut Selection,
    grouping: &Grouping,
    value: &GroupValue,
) -> Result<(), ConnectError> {
    if let (Grouping::Calendar { .. }, GroupValue::Date { key }) = (grouping, value) {
        if let DateMemberFilter::Group { key: parent } = selection.filter
            && !calendar_contains(parent, *key)
        {
            return Err(plan::invalid("calendar child lies outside its parent"));
        }
        selection.filter = DateMemberFilter::Group { key: *key };
        return Ok(());
    }
    if let GroupValue::Item { id } = value {
        names::canonical_uuid(id)?;
    }
    if selection.groups.len() >= 8 {
        return Err(plan::invalid("group constraint budget exceeded"));
    }
    selection
        .groups
        .push(weft_core::items::ItemGroupConstraint {
            selector: read::selector(grouping)?,
            key: read::group_key(value)?,
        });
    Ok(())
}

fn calendar_contains(parent: DateGroupKey, child: DateGroupKey) -> bool {
    match (parent, child) {
        (
            DateGroupKey::Year { year: a },
            DateGroupKey::Year { year: b }
            | DateGroupKey::Month { year: b, .. }
            | DateGroupKey::Day { year: b, .. },
        ) => a == b,
        (
            DateGroupKey::Month { year: a, month: am },
            DateGroupKey::Month { year: b, month: bm }
            | DateGroupKey::Day {
                year: b, month: bm, ..
            },
        ) => a == b && am == bm,
        _ => parent == child,
    }
}

fn decode_cursor(
    value: &str,
    plan: &ViewPlan,
    directory: &DirectoryKey,
    node: &str,
) -> Result<String, ConnectError> {
    if value.is_empty() {
        return Ok(String::new());
    }
    let cursor: Cursor =
        serde_json::from_str(value).map_err(|_| plan::invalid("invalid view cursor"))?;
    if cursor.generation != plan.generation {
        return Err(plan::stale());
    }
    if cursor.directory != digest(directory)? || cursor.node != node {
        return Err(plan::invalid("cursor belongs to another directory"));
    }
    Ok(cursor.backend)
}

fn property_map(
    rows: Vec<PropertyRow>,
    expected: &[PropertyOwner],
) -> Result<BTreeMap<PropertyOwner, crate::library::ItemProperties>, ConnectError> {
    let mut map = BTreeMap::new();
    for row in rows {
        if !expected.contains(&row.owner) || map.insert(row.owner, row.properties).is_some() {
            return Err(plan::invalid("invalid hydration owner set"));
        }
    }
    if map.len() != expected.len() {
        return Err(plan::stale());
    }
    Ok(map)
}

pub(crate) fn name_facts(
    properties: &crate::library::ItemProperties,
) -> Result<names::NameFacts, ConnectError> {
    let presentation = properties
        .get(PRESENTATION_FACTS)
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| plan::invalid("invalid presentation facts"))?
        .unwrap_or_default();
    let dates: BTreeMap<TimeField, TimeFact> = properties
        .get(DATE_FACTS)
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| plan::invalid("invalid date facts"))?
        .unwrap_or_default();
    let role = properties
        .get(MEDIA_ROLE)
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| plan::invalid("invalid media role"))?;
    let publication = dates
        .get(&TimeField::Published)
        .or_else(|| dates.get(&TimeField::ContentCreated))
        .cloned();
    Ok(names::NameFacts {
        presentation,
        publication,
        role,
        provider: properties
            .get(SOURCE_PROVIDER)
            .and_then(|v| v.as_str())
            .map(str::to_owned),
        source_host: properties
            .get(SOURCE_HOST)
            .and_then(|v| v.as_str())
            .map(str::to_owned),
        source_rel_path: properties
            .get(SOURCE_REL_PATH)
            .and_then(|v| v.as_str())
            .map(str::to_owned),
        mime: properties
            .get(MEDIA_MIME)
            .and_then(|v| v.as_str())
            .map(str::to_owned),
        page_ordinal: properties.get(PAGE_ORDINAL).and_then(|v| v.as_i64()),
        ..Default::default()
    })
}

fn needs_work_summary(name: &names::NameTemplate) -> bool {
    name.tokens.iter().any(|token| {
        matches!(
            token,
            names::NameToken::Title
                | names::NameToken::DateTitle
                | names::NameToken::DateBody
                | names::NameToken::WorkFileLeaf
        )
    })
}

fn needs_work_properties(name: &names::NameTemplate) -> bool {
    name.tokens.iter().any(|token| {
        matches!(
            token,
            names::NameToken::DateBody
                | names::NameToken::DateTitle
                | names::NameToken::DateSourceLabel
                | names::NameToken::DatePublication
                | names::NameToken::Publication
                | names::NameToken::WorkFileLeaf
                | names::NameToken::ProviderCode
                | names::NameToken::Creator
                | names::NameToken::DateCreator
        )
    })
}

fn needs_artifact_properties(name: &names::NameTemplate, is_date_type: bool) -> bool {
    is_date_type
        || name.tokens.iter().any(|token| {
            matches!(
                token,
                names::NameToken::DateBody
                    | names::NameToken::DateTitle
                    | names::NameToken::DateSourceLabel
                    | names::NameToken::WorkFileLeaf
                    | names::NameToken::WorkLeaf
                    | names::NameToken::ProviderCode
            )
        })
}

fn needs_creator_name(name: &names::NameTemplate) -> bool {
    name.tokens.iter().any(|token| {
        matches!(
            token,
            names::NameToken::Creator
                | names::NameToken::DateCreator
                | names::NameToken::DateSourceLabel
                | names::NameToken::DateBody
                | names::NameToken::DateTitle
        )
    })
}

impl<R: ViewRead> Views<'_, R> {
    /// Batch-hydrate Work summaries, Work/Artifact properties, and Creator names
    /// for a page of RepresentationRows with zero per-item N+1 queries.
    async fn hydrate_representation_entries(
        &self,
        plan: &ViewPlan,
        selection: &Selection,
        rows: Vec<RepresentationRow>,
        name: &names::NameTemplate,
    ) -> Result<Vec<ExecutedEntry>, ConnectError> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let is_date_type = date_names::is_date_type(plan);
        let clean_nfc = date_names::clean_nfc_enabled(plan);
        let need_work_sum = needs_work_summary(name);
        let need_work_props = needs_work_properties(name);
        let need_art_props = needs_artifact_properties(name, is_date_type);
        let need_creator = needs_creator_name(name);

        let mut work_ids = BTreeSet::new();
        let mut artifact_ids = BTreeSet::new();
        for row in &rows {
            for id in [
                &row.anchor,
                &row.work,
                &row.artifact,
                &row.binding,
                &row.file.id,
            ] {
                names::canonical_uuid(id)?;
            }
            if row.file.file.is_none() {
                return Err(plan::invalid("representation has no canonical File"));
            }
            if need_work_sum || need_work_props || need_creator {
                work_ids.insert(row.work.clone());
            }
            if need_art_props {
                artifact_ids.insert(row.artifact.clone());
            }
        }

        // Batch 1: Work summaries (deduped, max 1 query per 128 unique works).
        let mut work_summaries = BTreeMap::new();
        if need_work_sum && !work_ids.is_empty() {
            let ids: Vec<String> = work_ids.iter().cloned().collect();
            for chunk in ids.chunks(128) {
                let batch = self
                    .reader
                    .item_summaries(chunk.to_vec(), &plan.generation)
                    .await?;
                work_summaries.extend(batch);
            }
        }

        // Batch 2: Work + Artifact properties (deduped, chunked by 128).
        let mut item_props = BTreeMap::<String, ItemProperties>::new();
        if need_work_props || need_art_props {
            let mut owner_ids = BTreeSet::new();
            if need_work_props {
                owner_ids.extend(work_ids.iter().cloned());
            }
            if need_art_props {
                owner_ids.extend(artifact_ids.iter().cloned());
            }
            let owners: Vec<PropertyOwner> = owner_ids
                .into_iter()
                .map(|id| PropertyOwner::Item { id })
                .collect();
            for chunk in owners.chunks(128) {
                let batch = match self.representation_properties {
                    Some(read) => read(self.reader, chunk.to_vec(), &plan.generation).await?,
                    None => {
                        self.reader
                            .properties(chunk.to_vec(), &plan.generation)
                            .await?
                    }
                };
                for row in batch {
                    if let PropertyOwner::Item { id } = row.owner {
                        item_props.insert(id, row.properties);
                    }
                }
            }
        }

        // Batch 3: Creator names per unique Work (deduped, chunked by 128).
        let mut creators = BTreeMap::<String, Option<String>>::new();
        if need_creator && !work_ids.is_empty() {
            let role_owners: Vec<(String, String)> = work_ids
                .iter()
                .map(|work_id| {
                    let provider = item_props
                        .get(work_id)
                        .and_then(|p| p.get(SOURCE_PROVIDER))
                        .and_then(|v| v.as_str());
                    let role = presets::creator_role_for(provider, &plan.definition.providers);
                    (work_id.clone(), role.to_owned())
                })
                .collect();
            for chunk in role_owners.chunks(128) {
                let batch = self.reader.creator_names(selection, chunk).await?;
                creators.extend(batch);
            }
        }

        let providers = &plan.definition.providers;
        let escaped = !clean_nfc && !date_layout::is_date_flat_template(name);
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let edge_facts = name_facts(&row.properties)?;
            if row
                .properties
                .get(DISPLAY_UNIT_REF)
                .and_then(|value| value.as_str())
                .is_some_and(|id| id != row.work)
                || edge_facts
                    .presentation
                    .artifact_ref
                    .as_deref()
                    .is_some_and(|id| id != row.artifact)
                || edge_facts
                    .presentation
                    .work_ref
                    .as_deref()
                    .is_some_and(|id| id != row.work)
            {
                return Err(plan::invalid(
                    "binding presentation conflicts with its Work/Artifact path",
                ));
            }

            let work_props = item_props.get(&row.work);
            let art_props = item_props.get(&row.artifact);
            let work_facts = work_props.map(name_facts).transpose()?;
            let art_facts = art_props.map(name_facts).transpose()?;

            let mut facts = names::NameFacts {
                title: work_summaries
                    .get(&row.work)
                    .map(|item| item.title.clone())
                    .unwrap_or_default(),
                creator: creators.get(&row.work).cloned().flatten(),
                provider: art_facts
                    .as_ref()
                    .and_then(|f| f.provider.clone())
                    .or(edge_facts.provider)
                    .or_else(|| work_facts.as_ref().and_then(|f| f.provider.clone())),
                source_host: work_facts
                    .as_ref()
                    .and_then(|f| f.source_host.clone())
                    .or_else(|| art_facts.as_ref().and_then(|f| f.source_host.clone()))
                    .or(edge_facts.source_host),
                source_rel_path: art_facts
                    .as_ref()
                    .and_then(|f| f.source_rel_path.clone())
                    .or(edge_facts.source_rel_path)
                    .or_else(|| work_facts.as_ref().and_then(|f| f.source_rel_path.clone())),
                publication: work_facts
                    .as_ref()
                    .and_then(|f| f.publication.clone())
                    .or_else(|| art_facts.as_ref().and_then(|f| f.publication.clone()))
                    .or(edge_facts.publication),
                role: edge_facts
                    .role
                    .or_else(|| art_facts.as_ref().and_then(|f| f.role)),
                page_ordinal: edge_facts
                    .page_ordinal
                    .or_else(|| art_facts.as_ref().and_then(|f| f.page_ordinal)),
                mime: edge_facts
                    .mime
                    .or_else(|| art_facts.as_ref().and_then(|f| f.mime.clone()))
                    .or_else(|| {
                        row.file
                            .file
                            .as_ref()
                            .map(|f| f.media_type.clone())
                            .filter(|m| !m.is_empty())
                    }),
                file_hash: row.file.file.as_ref().map(|file| file.hash.clone()),
                ..Default::default()
            };

            // Merge presentation facts: Work collection -> Artifact -> Edge override.
            let mut presentation = work_facts.map(|f| f.presentation).unwrap_or_default();
            if let Some(art) = art_facts.map(|f| f.presentation) {
                if art.original_name.is_some() {
                    presentation.original_name = art.original_name;
                }
                if art.source_relative_path.is_some() {
                    presentation.source_relative_path = art.source_relative_path;
                }
                if presentation.collection.is_none() {
                    presentation.collection = art.collection;
                }
            }
            if edge_facts.presentation.original_name.is_some() {
                presentation.original_name = edge_facts.presentation.original_name;
            }
            if edge_facts.presentation.source_relative_path.is_some() {
                presentation.source_relative_path = edge_facts.presentation.source_relative_path;
            }
            if edge_facts.presentation.collection.is_some() {
                presentation.collection = edge_facts.presentation.collection;
            }
            if edge_facts.presentation.work_ref.is_some() {
                presentation.work_ref = edge_facts.presentation.work_ref;
            }
            if edge_facts.presentation.artifact_ref.is_some() {
                presentation.artifact_ref = edge_facts.presentation.artifact_ref;
            }
            facts.presentation = presentation;

            let first_import_ms = art_props
                .and_then(|p| p.get(TimeField::FirstImport.property()))
                .and_then(|v| v.as_i64())
                .or_else(|| {
                    row.properties
                        .get(TimeField::FirstImport.property())
                        .and_then(|v| v.as_i64())
                });
            let variant_key = row
                .properties
                .get(VARIANT_KEY)
                .and_then(|v| v.as_str())
                .map(str::to_owned)
                .or_else(|| {
                    art_props
                        .and_then(|p| p.get(VARIANT_KEY))
                        .and_then(|v| v.as_str())
                        .map(str::to_owned)
                });
            let artifact_id = row.artifact.clone();
            let rendered = if clean_nfc {
                date_layout::render_clean_file_template(name, &facts, providers)?
            } else {
                file_names::render_with(name, &facts, providers)?
            };
            let entry = ViewEntry {
                name: rendered,
                identity: EntryIdentity::Representation {
                    work: row.work,
                    artifact: row.artifact,
                    binding: row.binding,
                    file: row.file.id.clone(),
                    alias: None,
                },
                target: ViewTarget::File { item: row.file },
                field_used: row.field_used,
                date_family: row.family,
                mtime_ns: None,
            };
            let collision_key = if clean_nfc {
                Some(DateCollisionKey::for_representation(
                    &entry,
                    first_import_ms,
                    artifact_id,
                    variant_key,
                )?)
            } else {
                None
            };
            entries.push(ExecutedEntry {
                entry,
                collision_key,
                escaped,
            });
        }
        Ok(entries)
    }
}

fn cluster_member_entries(rows: Vec<ClusterMemberRow>) -> Result<Vec<ExecutedEntry>, ConnectError> {
    let mut entries = Vec::with_capacity(rows.len());
    for row in rows {
        names::canonical_uuid(&row.cluster)?;
        names::canonical_uuid(&row.edge_id)?;
        names::canonical_uuid(&row.file.id)?;
        // Never emit 0-byte empty stubs (or missing canonical File payloads) into
        // `similar-media`, even before upstream clustering dissolves an empty group.
        let Some(file_size) = row.file.file.as_ref().map(|f| f.size).filter(|&s| s > 0) else {
            continue;
        };
        let cluster_key = row
            .edge_properties
            .get(SIM_CLUSTER_KEY)
            .and_then(serde_json::Value::as_str)
            .unwrap_or("G00000");
        let rank = row
            .edge_properties
            .get(SIM_RANK)
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0);
        let sort_ordinal = row
            .edge_properties
            .get(SIM_SORT_ORDINAL)
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(i64::MAX);
        let clarity_score = row
            .edge_properties
            .get(SIM_CLARITY_SCORE)
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0);
        let clarity_grade = row
            .edge_properties
            .get(SIM_CLARITY_GRADE)
            .and_then(serde_json::Value::as_str)
            .unwrap_or("?");
        let effective_resolution = row
            .edge_properties
            .get(SIM_EFFECTIVE_RESOLUTION)
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0);
        let media_kind = row
            .edge_properties
            .get(SIM_MEDIA_KIND)
            .and_then(serde_json::Value::as_str)
            .unwrap_or("video");
        let match_note = row
            .edge_properties
            .get(SIM_MATCH_NOTE)
            .and_then(serde_json::Value::as_str);

        // Require a live visible `Work -> Artifact -> File` representation.
        // Never emit a bare unrepresented `trove:file` so soft-deleted members
        // disappear immediately and never resurrect even if derived similarity
        // edges remain live or are added later.
        let Some(rep) = row.representation else {
            continue;
        };
        for id in [&rep.work, &rep.artifact, &rep.binding] {
            names::canonical_uuid(id)?;
        }
        let art_facts = name_facts(&rep.artifact_properties)?;
        let edge_facts = name_facts(&rep.binding_properties)?;
        let original_name = edge_facts
            .presentation
            .original_name
            .or(art_facts.presentation.original_name);
        let mime = edge_facts.mime.or(art_facts.mime).or_else(|| {
            row.file
                .file
                .as_ref()
                .map(|f| f.media_type.clone())
                .filter(|m| !m.is_empty())
        });
        let role = edge_facts.role.or(art_facts.role);
        let title = if !rep.work_title.trim().is_empty() {
            rep.work_title
        } else if !rep.artifact_title.trim().is_empty() {
            rep.artifact_title
        } else {
            row.file.title.clone()
        };
        let identity = EntryIdentity::Representation {
            work: rep.work,
            artifact: rep.artifact,
            binding: rep.binding,
            file: row.file.id.clone(),
            alias: Some(row.edge_id.clone()),
        };

        let rendered =
            date_layout::render_similar_media_name(&date_layout::SimilarMediaNameInputs {
                cluster_key,
                rank,
                clarity_score,
                clarity_grade,
                effective_resolution,
                file_size,
                media_kind,
                match_note,
                title: &title,
                original_name: original_name.as_deref(),
                mime: mime.as_deref(),
                role,
            })?;
        let entry = ViewEntry {
            name: rendered,
            identity,
            target: ViewTarget::File { item: row.file },
            field_used: None,
            date_family: None,
            mtime_ns: None,
        };
        let collision_key = Some(DateCollisionKey {
            timestamp_ns: i128::from(sort_ordinal),
            artifact_id: row.cluster,
            variant_key: row.edge_id,
            identity: identity_key(&entry)?,
        });
        entries.push(ExecutedEntry {
            entry,
            collision_key,
            escaped: false,
        });
    }
    Ok(entries)
}

fn location_components(directory: &DirectoryKey, node: &Node) -> Vec<String> {
    directory
        .groups
        .iter()
        .rev()
        .find_map(|group| match &group.value {
            GroupValue::LocationPath { components, .. } if group.node == node.id => {
                Some(components.clone())
            }
            _ => None,
        })
        .unwrap_or_default()
}

fn location_entries(
    rows: Vec<LocationTreeRow>,
    directory: &DirectoryKey,
    node: &Node,
    name: &names::NameTemplate,
    providers: &[presets::ProviderViewSpec],
    clean_nfc: bool,
) -> Result<Vec<ViewEntry>, ConnectError> {
    rows.into_iter()
        .map(|row| match row {
            LocationTreeRow::Directory {
                components,
                name: dir_name,
            } => {
                let label = if clean_nfc {
                    date_layout::clean_directory_component(&dir_name)?
                } else {
                    readable_names::component(&dir_name)?
                };
                let key = plan::child_key(
                    directory,
                    node,
                    GroupValue::LocationPath {
                        root_id: None,
                        components,
                    },
                    node,
                );
                Ok(directory_entry(key, label))
            }
            LocationTreeRow::File {
                work,
                artifact,
                location,
                binding,
                file,
                components,
                root_id,
                properties,
                relative_path: _,
            } => {
                for id in [&work, &artifact, &location, &binding, &file.id] {
                    names::canonical_uuid(id)?;
                }
                let mut facts = name_facts(&properties)?;
                facts.presentation.original_name = components.last().cloned();
                facts.file_hash = file.file.as_ref().map(|f| f.hash.clone());
                let rendered = if clean_nfc {
                    date_layout::render_clean_file_template(name, &facts, providers)?
                } else {
                    file_names::render_with(name, &facts, providers)?
                };
                Ok(ViewEntry {
                    name: rendered,
                    identity: EntryIdentity::LocationOccurrence {
                        work,
                        artifact,
                        location,
                        binding,
                        file: file.id.clone(),
                        root_id,
                        components,
                    },
                    target: ViewTarget::File { item: file },
                    field_used: None,
                    date_family: None,
                    mtime_ns: None,
                })
            }
        })
        .collect()
}

fn source_position(directory: &DirectoryKey, node: &Node) -> Option<SourceTreePosition> {
    directory
        .groups
        .iter()
        .rev()
        .find_map(|group| match &group.value {
            GroupValue::SourcePath {
                namespace,
                components,
            } if group.node == node.id => Some(SourceTreePosition {
                namespace: namespace.clone(),
                components: components.clone(),
            }),
            _ => None,
        })
}

fn occurrence_entries(
    rows: Vec<OccurrenceRow>,
    name: &names::NameTemplate,
    providers: &[presets::ProviderViewSpec],
    clean_nfc: bool,
) -> Result<Vec<ViewEntry>, ConnectError> {
    rows.into_iter()
        .map(|row| {
            for id in [&row.source, &row.path, &row.binding, &row.file.id] {
                names::canonical_uuid(id)?;
            }
            let path = row
                .properties
                .get(SOURCE_REL_PATH)
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| plan::invalid("occurrence has no original source path"))?;
            let components: Vec<String> = path.split('/').map(str::to_owned).collect();
            validate_components(&components, 256)?;
            let mut facts = name_facts(&row.properties)?;
            facts.presentation.original_name = components.last().cloned();
            facts.file_hash = row.file.file.as_ref().map(|file| file.hash.clone());
            // Direct occurrences carry no selected namespace. Leave its optional
            // label absent while retaining the full Source/Path/Edge identity.
            let rendered = if clean_nfc {
                date_layout::render_clean_file_template(name, &facts, providers)?
            } else {
                file_names::render_with(name, &facts, providers)?
            };
            Ok(ViewEntry {
                name: rendered,
                identity: EntryIdentity::Occurrence {
                    source: row.source,
                    path: row.path,
                    binding: row.binding,
                    file: row.file.id.clone(),
                    components,
                },
                target: ViewTarget::File { item: row.file },
                field_used: row.field_used,
                date_family: row.family,
                mtime_ns: None,
            })
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn source_entries(
    rows: Vec<SourceTreeRow>,
    directory: &DirectoryKey,
    node: &Node,
    source: &SourceTree,
    name: &names::NameTemplate,
    parent: Option<&SourceTreePosition>,
    providers: &[presets::ProviderViewSpec],
    clean_nfc: bool,
) -> Result<Vec<ViewEntry>, ConnectError> {
    rows.into_iter()
        .map(|row| match row {
            SourceTreeRow::Namespace { item } => {
                if parent.is_some() {
                    return Err(plan::invalid("namespace inside a source path"));
                }
                names::canonical_uuid(&item.id)?;
                let name = if clean_nfc {
                    date_layout::clean_directory_component(&item.title)?
                } else {
                    readable_names::component(&item.title)?
                };
                let key = plan::child_key(
                    directory,
                    node,
                    GroupValue::SourcePath {
                        namespace: item.id,
                        components: Vec::new(),
                    },
                    node,
                );
                Ok(directory_entry(key, name))
            }
            SourceTreeRow::Directory { position } => {
                position.validate_child(
                    Some(parent.ok_or_else(|| plan::invalid("source child requires a namespace"))?),
                    usize::from(source.max_depth),
                )?;
                let title = position
                    .components
                    .last()
                    .ok_or_else(|| plan::invalid("empty source path"))?;
                let name = if clean_nfc {
                    date_layout::clean_directory_component(title)?
                } else {
                    readable_names::component(title)?
                };
                let key = plan::child_key(
                    directory,
                    node,
                    GroupValue::SourcePath {
                        namespace: position.namespace,
                        components: position.components,
                    },
                    node,
                );
                Ok(directory_entry(key, name))
            }
            SourceTreeRow::File {
                position,
                source: source_id,
                path,
                edge,
                file,
                properties,
                relative_path,
            } => {
                position.validate_child(
                    Some(parent.ok_or_else(|| plan::invalid("source child requires a namespace"))?),
                    usize::from(source.max_depth),
                )?;
                for id in [&source_id, &path, &edge.id, &file.id] {
                    names::canonical_uuid(id)?;
                }
                if file.file.is_none()
                    || !edge.alive
                    || !edge.visible
                    || edge.parent != path
                    || edge.child != file.id
                    || edge.relation != source.file_relation
                {
                    return Err(plan::invalid(
                        "source occurrence has no exact Path to File witness",
                    ));
                }
                let mut facts = name_facts(&properties)?;
                if relative_path != position.components.join("/") {
                    return Err(plan::invalid(
                        "source occurrence path differs from source-owned facts",
                    ));
                }
                // This original leaf is the same source's stored path component.
                facts.presentation.original_name = position.components.last().cloned();
                facts.file_hash = file.file.as_ref().map(|file| file.hash.clone());
                let rendered = if clean_nfc {
                    date_layout::render_clean_file_template(name, &facts, providers)?
                } else {
                    file_names::render_with(name, &facts, providers)?
                };
                Ok(ViewEntry {
                    name: rendered,
                    identity: EntryIdentity::SourceOccurrence {
                        namespace: position.namespace,
                        source: source_id,
                        components: position.components,
                        path,
                        binding: edge.id,
                        file: file.id.clone(),
                    },
                    target: ViewTarget::File { item: file },
                    field_used: None,
                    date_family: None,
                    mtime_ns: None,
                })
            }
        })
        .collect()
}

fn directory_entry(key: DirectoryKey, name: String) -> ViewEntry {
    directory_entry_with_mtime(key, name, None)
}

fn directory_entry_with_mtime(key: DirectoryKey, name: String, mtime_ns: Option<i64>) -> ViewEntry {
    ViewEntry {
        identity: EntryIdentity::Directory { key: key.clone() },
        target: ViewTarget::Directory { key },
        name,
        field_used: None,
        date_family: None,
        mtime_ns,
    }
}

fn inherited_calendar_mtime(directory: &DirectoryKey) -> Option<i64> {
    directory
        .groups
        .iter()
        .rev()
        .find_map(|group| match group.value {
            GroupValue::Date { key } => date_layout::calendar_mtime_ns(key),
            _ => None,
        })
}
pub(crate) fn digest(value: &impl Serialize) -> Result<String, ConnectError> {
    Ok(
        blake3::hash(&serde_json::to_vec(value).map_err(|_| plan::invalid("identity encoding"))?)
            .to_hex()
            .to_string(),
    )
}
pub(crate) fn group_name(row: &GroupRow) -> Result<String, ConnectError> {
    let base = readable_names::component(&row.title)?;
    if matches!(row.key, GroupValue::Scalar { .. }) && readable_names::decode(&base)?.1 {
        // The shared scalar owner exposes full-value digest lookup. Truncation
        // would discard that key; exceed the explicit component budget instead.
        return Err(name_capacity());
    }
    Ok(base)
}

pub(super) fn name_capacity() -> ConnectError {
    ConnectError::resource_exhausted(
        "readable view name bucket exceeds 128 candidates or component budget",
    )
}

fn name_filter(candidates: &[file_names::Candidate]) -> FileNamePredicate {
    // One selected template token contributes unit, owner, or File predicates.
    let unit = if candidates
        .iter()
        .all(|candidate| candidate.unit == ItemPredicate::default())
    {
        ItemPredicate::default()
    } else {
        ItemPredicate::Or {
            predicates: candidates
                .iter()
                .map(|candidate| candidate.unit.clone())
                .collect(),
        }
    };
    FileNamePredicate {
        unit,
        owner: ItemPredicate::Or {
            predicates: candidates
                .iter()
                .map(|candidate| candidate.owner.clone())
                .collect(),
        },
        file: ItemPredicate::Or {
            predicates: candidates
                .iter()
                .map(|candidate| candidate.file.clone())
                .collect(),
        },
    }
}

fn number_entries(entries: Vec<ViewEntry>, base: &str) -> Result<Vec<ViewEntry>, ConnectError> {
    let mut ordered = BTreeMap::new();
    for entry in entries.into_iter().filter(|entry| entry.name == base) {
        ordered.insert(identity_key(&entry)?, entry);
    }
    let mut entries = Vec::with_capacity(ordered.len());
    assign_bucket(base, ordered, |mut entry, name| {
        entry.name = name;
        entries.push(entry);
    })?;
    Ok(entries)
}

fn identity_key(entry: &ViewEntry) -> Result<String, ConnectError> {
    serde_json::to_string(&entry.identity).map_err(|_| plan::invalid("entry identity encoding"))
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) fn assign_materialized_names_pub(entries: &mut [ViewEntry]) -> Result<(), ConnectError> {
    assign_materialized_names(entries)
}

#[cfg(not(target_arch = "wasm32"))]
fn assign_materialized_names(entries: &mut [ViewEntry]) -> Result<(), ConnectError> {
    if let [only] = entries {
        let (base, _) = readable_names::parse(&only.name)?;
        only.name = readable_names::numbered(&base, 0)?;
        return Ok(());
    }
    let mut buckets = BTreeMap::<String, Vec<usize>>::new();
    for (slot, entry) in entries.iter().enumerate() {
        let (base, _) = readable_names::parse(&entry.name)?;
        buckets.entry(base).or_default().push(slot);
    }
    let mut used = BTreeSet::new();
    for (base, mut slots) in buckets {
        if slots.len() > 1 {
            let mut ordered = BTreeMap::new();
            for slot in slots.drain(..) {
                if ordered
                    .insert(identity_key(&entries[slot])?, slot)
                    .is_some()
                {
                    return Err(plan::invalid("duplicate materialized entry identity"));
                }
            }
            slots.extend(ordered.into_values());
        }
        for (rank, slot) in slots.into_iter().enumerate() {
            let name = readable_names::numbered_materialized(&base, rank, &used)?;
            if !used.insert(name.clone()) {
                return Err(plan::invalid("duplicate materialized directory name"));
            }
            entries[slot].name = name;
        }
    }
    Ok(())
}

fn assign_bucket<T>(
    base: &str,
    ordered: BTreeMap<String, T>,
    mut assign: impl FnMut(T, String),
) -> Result<(), ConnectError> {
    if ordered.len() > readable_names::BUCKET_LIMIT as usize {
        return Err(name_capacity());
    }
    for (rank, value) in ordered.into_values().enumerate() {
        assign(value, readable_names::numbered(base, rank)?);
    }
    Ok(())
}

pub fn validate_components(components: &[String], max: usize) -> Result<(), ConnectError> {
    if components.is_empty()
        || components.len() > max
        || components
            .iter()
            .any(|c| c.is_empty() || c == "." || c == ".." || c.contains(['/', '\0']))
    {
        return Err(plan::invalid("invalid source-relative components"));
    }
    Ok(())
}
fn parse_calendar(name: &str, granularity: DateGranularity) -> Result<DateGroupKey, ConnectError> {
    if name == "unknown-date" {
        return Ok(DateGroupKey::Unknown);
    }
    let invalid = || plan::invalid("invalid calendar name");
    let key = match granularity {
        DateGranularity::Year => DateGroupKey::Year {
            year: name.parse().map_err(|_| invalid())?,
        },
        DateGranularity::Month => {
            let (year, month) = name.rsplit_once('-').ok_or_else(invalid)?;
            let year = year.parse().map_err(|_| invalid())?;
            let month = month.parse::<u8>().map_err(|_| invalid())?;
            if !(1..=12).contains(&month) {
                return Err(invalid());
            }
            DateGroupKey::Month { year, month }
        }
        DateGranularity::Day => {
            let (rest, day) = name.rsplit_once('-').ok_or_else(invalid)?;
            let (year, month) = rest.rsplit_once('-').ok_or_else(invalid)?;
            let year = year.parse::<i16>().map_err(|_| invalid())?;
            let month = month.parse::<u8>().map_err(|_| invalid())?;
            let day = day.parse::<u8>().map_err(|_| invalid())?;
            chrono::NaiveDate::from_ymd_opt(i32::from(year), u32::from(month), u32::from(day))
                .ok_or_else(invalid)?;
            DateGroupKey::Day { year, month, day }
        }
    };
    if calendar_name(key) != name {
        return Err(plan::invalid("noncanonical calendar name"));
    }
    Ok(key)
}
