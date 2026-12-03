use super::{read::*, *};
use crate::library::{ItemPredicate, ItemProperties, catalog::facts::*};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::ConnectError;

mod batched_names;
mod date_names;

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

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AliasCursor {
    after: String,
    window: u32,
    consumed: usize,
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
    pub days: Vec<ViewEntry>,
    pub subtrees: Vec<DirectoryKey>,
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
        let Operation::Branch { branches, .. } = &next.operation else {
            return None;
        };
        let mut days = BTreeMap::new();
        let mut subtrees = BTreeMap::new();
        for properties in members {
            let Some(key) = date_layout::retained_import_day(properties)? else {
                continue;
            };
            let label = read::calendar_name(key);
            let day = plan::child_key(&self.root, calendar, GroupValue::Date { key }, next);
            let provider = properties
                .get(SOURCE_PROVIDER)
                .and_then(serde_json::Value::as_str);
            let grouped_video = self.definition.providers.iter().any(|spec| {
                spec.group_as_work_in_date_type
                    && !spec.date_keep_videos_flat
                    && provider.is_none_or(|provider| spec.id == provider)
            });
            let kind = match properties
                .get(MEDIA_KIND)
                .and_then(serde_json::Value::as_str)
            {
                Some("video") if !grouped_video => Some("video"),
                None | Some("video") => None,
                Some(_) => Some("other"),
            };
            for branch in branches
                .iter()
                .filter(|branch| kind.is_none_or(|kind| branch.id == kind))
            {
                subtrees
                    .entry((label.clone(), branch.id.clone()))
                    .or_insert_with(|| {
                        plan::child_key(
                            &day,
                            next,
                            GroupValue::Branch {
                                id: branch.id.clone(),
                            },
                            &branch.next,
                        )
                    });
            }
            days.entry(label.clone())
                .or_insert_with(|| directory_entry(day, label));
        }
        Some(ImportDayPartitions {
            direction: *direction,
            days: days.into_values().collect(),
            subtrees: subtrees.into_values().collect(),
        })
    }
}

/// A short-lived reader borrowing the Library. Requests never retain a database
/// transaction, background worker, or unbounded list of members between pages.
pub struct Views<'a, R: ViewRead> {
    reader: &'a R,
    registry: QueryRegistry,
    definitions: Vec<ViewDefinition>,
    saved: Option<ViewPlan>,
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
        })
    }

    pub(crate) fn from_saved(reader: &'a R, plan: ViewPlan) -> Result<Self, ConnectError> {
        plan.validate_saved()?;
        Ok(Self {
            reader,
            registry: QueryRegistry::default(),
            definitions: vec![plan.definition.clone()],
            saved: Some(plan),
        })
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

    /// Find the fixed type directories reached by newly added Artifact
    /// anchors, using the same first-match branches and calendar as browsing.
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
        let Operation::Branch {
            branches,
            directories: true,
        } = &next.operation
        else {
            return Err(plan::invalid("date root requires fixed type directories"));
        };
        if branches
            .last()
            .is_none_or(|branch| branch.predicate != ItemPredicate::default())
            || branches
                .iter()
                .any(|branch| !branch.date_sources.is_empty())
        {
            return Err(plan::invalid(
                "date type partitions must cover the whole day",
            ));
        }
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
                    let branch_key = GroupValue::Branch {
                        id: branch.id.clone(),
                    };
                    subtrees.push(plan::child_key(&day, next, branch_key, &branch.next));
                    days.entry(row.title.clone())
                        .or_insert_with(|| directory_entry(day, row.title));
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

    /// Compile one complete immutable directory in display order. All siblings
    /// are present, so duplicate ordinals use their rendered labels directly.
    pub async fn materialize_directory(
        &self,
        view: &ViewRef,
        directory: &DirectoryKey,
        generation: &ViewGeneration,
        max_entries: u32,
    ) -> Result<Vec<ViewEntry>, ConnectError> {
        let plan = self.open(view).await?;
        if generation != &plan.generation {
            return Err(plan::stale());
        }
        let (node, selection) = self.resolve_layout(&plan, directory).await?;
        let mut entries = Vec::new();
        let mut after = String::new();
        loop {
            let (page, through, has_more) = self
                .execute(
                    &plan,
                    directory,
                    node,
                    selection.clone(),
                    after.clone(),
                    128,
                )
                .await?;
            if page.len() > 128 || page.len() > max_entries as usize - entries.len() {
                return Err(ConnectError::resource_exhausted(
                    "materialized directory entry limit",
                ));
            }
            entries.extend(page);
            if !has_more {
                break;
            }
            if through.is_empty() || through == after {
                return Err(plan::invalid("directory listing cursor did not advance"));
            }
            after = through;
        }
        if date_names::enabled(&plan) {
            date_names::assign_materialized(&mut entries)?;
        } else if !matches!(
            &node.operation,
            Operation::Group {
                key: Grouping::Calendar { .. },
                ..
            }
        ) {
            assign_materialized_names(&mut entries)?;
        }
        self.check_read_state(&plan).await?;
        Ok(entries)
    }

    pub async fn page(&self, request: ViewPageRequest) -> Result<ViewPage, ConnectError> {
        plan::page_limit(&request.after, request.limit)?;
        let plan = self.open(&request.view).await?;
        if request
            .generation
            .as_ref()
            .is_some_and(|g| *g != plan.generation)
        {
            return Err(plan::stale());
        }
        let (node, selection) = self.resolve_layout(&plan, &request.directory).await?;
        let backend = decode_cursor(&request.after, &plan, &request.directory, &node.id)?;
        // These operations contain the generic reader's complete query futures.
        // Keep them out of the public page/lookup state machines, including
        // construction while a saved-view or native callback is being polled.
        let (mut entries, through, has_more) = self
            .execute(
                &plan,
                &request.directory,
                node,
                selection.clone(),
                backend,
                request.limit,
            )
            .await?;
        if entries.len() > request.limit as usize {
            return Err(name_capacity());
        }
        let mut bases = BTreeMap::<String, Vec<usize>>::new();
        let date_names = date_names::enabled(&plan);
        for (index, entry) in entries.iter().enumerate() {
            if date_names && date_names::wide_key(&entry.name) {
                continue;
            }
            let (base, _) = readable_names::parse(&entry.name)?;
            bases.entry(base).or_default().push(index);
        }
        // Only an exhausted *initial* listing bounds every sibling, including
        // the other arms of a transparent branch. A final continuation does not.
        let complete = request.after.is_empty() && !has_more;
        let calendar = matches!(
            &node.operation,
            Operation::Group {
                key: Grouping::Calendar { .. },
                ..
            }
        );
        if !calendar && !bases.is_empty() {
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
        if date_names {
            for entry in &mut entries {
                let (base, disambiguate) = if date_names::wide_key(&entry.name) {
                    (entry.name.clone(), true)
                } else {
                    let (base, rank) = readable_names::parse(&entry.name)?;
                    (base, rank != 0)
                };
                let literal = date_names::literal(&base);
                if disambiguate || date_names::has_normalization_alias(&literal) {
                    let bucket = Box::pin(self.date_allocated_bucket(
                        DirectoryRead {
                            plan: &plan,
                            directory: &request.directory,
                            node,
                        },
                        &selection,
                        &literal,
                    ))
                    .await?;
                    entry.name = bucket
                        .into_iter()
                        .find(|candidate| candidate.identity == entry.identity)
                        .ok_or_else(plan::stale)?
                        .name;
                } else {
                    entry.name = literal;
                }
            }
        }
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

    pub async fn lookup(&self, mut request: ViewLookupRequest) -> Result<ViewLookup, ConnectError> {
        if request.view.id == presets::DATE_TYPE_VIEW {
            date_names::normalize(&mut request.name);
        }
        if request.name.is_empty() || request.name.len() > 255 || request.name.contains(['/', '\0'])
        {
            return Err(plan::invalid("invalid lookup component"));
        }
        let plan = self.open(&request.view).await?;
        if request.generation != plan.generation {
            return Err(plan::stale());
        }
        let (mut node, selection) = self.resolve(&plan, &request.directory).await?;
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
            let count = self.reader.count(selection.clone(), *threshold).await?;
            node = if plan::split_group(count.value, *threshold) {
                split
            } else {
                flat
            };
        }
        let entry = if date_names::enabled(&plan) && date_names::needs_literal_lookup(&request.name)
        {
            let mut direct = BTreeMap::new();
            for key in date_names::literal_bases(&request.name)? {
                let bucket = Box::pin(self.name_bucket(
                    &plan,
                    &request.directory,
                    node,
                    selection.clone(),
                    &key,
                ))
                .await?;
                date_names::collect_named(&mut direct, bucket, &request.name)?;
            }
            if let Some(entry) = direct.into_values().next() {
                Some(entry)
            } else if let Some(base) = date_names::unnumber(&request.name) {
                Box::pin(self.date_allocated_bucket(
                    DirectoryRead {
                        plan: &plan,
                        directory: &request.directory,
                        node,
                    },
                    &selection,
                    &base,
                ))
                .await?
                .into_iter()
                .find(|entry| entry.name == request.name)
            } else {
                None
            }
        } else if let Ok((base, _)) = readable_names::parse(&request.name) {
            Box::pin(self.name_bucket(&plan, &request.directory, node, selection, &base))
                .await?
                .into_iter()
                .find(|entry| entry.name == request.name)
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
                } => continue,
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
                // A dynamic child or group can impose a separate lookup bound.
                // Its entries alone are not proof about that lookup.
                Operation::Adaptive { .. }
                | Operation::OptionalLevel { .. }
                | Operation::Group { .. } => return Ok(false),
            };
            // Composite file templates can have ambiguous token boundaries;
            // keep their full indexed admission and rendering checks.
            if !matches!(
                template.tokens.as_slice(),
                [names::NameToken::Title
                    | names::NameToken::OriginalName
                    | names::NameToken::WorkLeaf
                    | names::NameToken::FileHash
                    | names::NameToken::DateLeaf { .. }]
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
    ) -> Result<Vec<ViewEntry>, ConnectError> {
        let wide_date = date_names::enabled(plan) && date_names::wide_key(base);
        let mut pending = vec![(directory.clone(), node, selection)];
        let mut matches = Vec::new();
        while let Some((directory, node, mut selection)) = pending.pop() {
            let directory = &directory;
            if wide_date
                && !matches!(
                    &node.operation,
                    Operation::Representations { .. }
                        | Operation::Branch {
                            directories: false,
                            ..
                        }
                        | Operation::Adaptive { .. }
                        | Operation::OptionalLevel { .. },
                )
            {
                continue;
            }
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
                        vec![directory_entry(
                            plan::child_key(directory, node, GroupValue::Date { key }, next),
                            base.into(),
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
                    ))
                    .await?
                    .into_iter()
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
                    let rows = if wide_date {
                        Vec::new()
                    } else {
                        Box::pin(self.reader.group_name_candidates(
                            known.clone(),
                            key.clone(),
                            base.into(),
                        ))
                        .await?
                    };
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
                    ))
                    .await?
                    .into_iter()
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
                    let mut entries = Vec::new();
                    for branch in branches {
                        if readable_names::component(&branch.label)? == base {
                            entries.push(directory_entry(
                                plan::child_key(
                                    directory,
                                    node,
                                    GroupValue::Branch {
                                        id: branch.id.clone(),
                                    },
                                    &branch.next,
                                ),
                                base.into(),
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
                Operation::ExpandWork { name, .. }
                | Operation::Representations { name, .. }
                | Operation::Occurrences { name } => {
                    Box::pin(self.assertion_name_bucket(plan, node, &selection, name, base)).await?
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
        bucket_entries(matches, base, wide_date)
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
        let wide_date = date_names::enabled(plan) && date_names::wide_key(base);
        if wide_date && !matches!(name.tokens.as_slice(), [names::NameToken::DateLeaf { .. }]) {
            return Ok(Vec::new());
        }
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
                    (
                        representation_entries(page.entries, name, &plan.definition.providers)?,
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
                    (
                        representation_entries(page.entries, name, &plan.definition.providers)?,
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
                        occurrence_entries(page.entries, name, &plan.definition.providers)?,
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
        bucket_entries(entries.into_values().collect(), base, wide_date)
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
        let mut facts = Box::pin(self.item_name_facts(
            plan,
            selection,
            name,
            rows.iter().map(|row| row.item.id.clone()).collect(),
        ))
        .await?;
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let mut naming = facts.remove(&row.item.id).ok_or_else(plan::stale)?;
            naming.title = row.item.title.clone();
            naming.file_hash = row.item.file.as_ref().map(|file| file.hash.clone());
            let rendered = match open {
                MemberOpen::Directory { .. } => {
                    readable_names::render_with(name, &naming, &plan.definition.providers)?
                }
                MemberOpen::File => {
                    file_names::render_with(name, &naming, &plan.definition.providers)?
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
    ) -> Result<BTreeMap<String, names::NameFacts>, ConnectError> {
        let owners = ids
            .iter()
            .cloned()
            .map(|id| PropertyOwner::Item { id })
            .collect::<Vec<_>>();
        let facts = property_map(
            self.reader
                .properties(owners.clone(), &plan.generation)
                .await?,
            &owners,
        )?;
        let mut facts = ids
            .into_iter()
            .map(|id| {
                let naming = name_facts(&facts[&PropertyOwner::Item { id: id.clone() }])?;
                Ok((id, naming))
            })
            .collect::<Result<BTreeMap<_, _>, ConnectError>>()?;
        if name.tokens.iter().any(|token| {
            matches!(
                token,
                names::NameToken::Creator | names::NameToken::DateCreator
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
        Ok(facts)
    }

    async fn group_entries(
        &self,
        context: DirectoryRead<'_>,
        selection: &Selection,
        key: &Grouping,
        next: &Node,
        rows: Vec<GroupRow>,
    ) -> Result<Vec<ViewEntry>, ConnectError> {
        let DirectoryRead {
            plan,
            directory,
            node,
        } = context;
        let mut facts = if let Grouping::NamedRelation { name, .. } = key {
            let owners = rows
                .iter()
                .filter_map(|row| match &row.key {
                    GroupValue::Item { id } => Some(id.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>();
            if owners.is_empty() {
                BTreeMap::new()
            } else {
                Box::pin(self.item_name_facts(plan, selection, name, owners)).await?
            }
        } else {
            BTreeMap::new()
        };
        rows.into_iter()
            .map(|row| {
                let label = match (key, &row.key) {
                    (_, GroupValue::Date { .. }) => row.title,
                    (Grouping::NamedRelation { name, .. }, GroupValue::Item { id }) => {
                        let mut naming = facts.remove(id).ok_or_else(plan::stale)?;
                        naming.title = row.title;
                        readable_names::render_with(name, &naming, &plan.definition.providers)?
                    }
                    _ => group_name(&row)?,
                };
                Ok(directory_entry(
                    plan::child_key(directory, node, row.key, next),
                    label,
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
    fn execute<'p>(
        &'p self,
        plan: &'p ViewPlan,
        directory: &'p DirectoryKey,
        node: &'p Node,
        selection: Selection,
        after: String,
        limit: u32,
    ) -> impl Future<Output = Result<(Vec<ViewEntry>, String, bool), ConnectError>> + 'p {
        if let Operation::Branch {
            branches,
            directories: false,
        } = &node.operation
        {
            futures::future::Either::Left(Box::pin(self.transparent_page(
                DirectoryRead {
                    plan,
                    directory,
                    node,
                },
                branches,
                after,
                limit,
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
    ) -> Result<(Vec<ViewEntry>, String, bool), ConnectError> {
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
            let (_, branch_selection) = self.resolve(plan, &child).await?;
            let (page, through, more) = self
                .execute(
                    plan,
                    &child,
                    &branch.next,
                    branch_selection,
                    cursor.after,
                    limit - entries.len() as u32,
                )
                .await?;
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
    ) -> Result<(Vec<ViewEntry>, String, bool), ConnectError> {
        match &node.operation {
            Operation::Branch { branches, .. } => {
                let start = if after.is_empty() {
                    0
                } else {
                    branches
                        .iter()
                        .position(|b| b.id == after)
                        .ok_or_else(|| plan::invalid("invalid branch cursor"))?
                        + 1
                };
                // Fixed configured branches are not dynamic SQL groups and do not
                // run an N+1 existence/count query merely to render a directory.
                let selected = branches
                    .iter()
                    .skip(start)
                    .take(limit as usize)
                    .collect::<Vec<_>>();
                let entries = selected
                    .iter()
                    .map(|branch| {
                        Ok(directory_entry(
                            plan::child_key(
                                directory,
                                node,
                                GroupValue::Branch {
                                    id: branch.id.clone(),
                                },
                                &branch.next,
                            ),
                            readable_names::component(&branch.label)?,
                        ))
                    })
                    .collect::<Result<Vec<_>, ConnectError>>()?;
                let more = start + selected.len() < branches.len();
                Ok((
                    entries,
                    selected.last().map_or(String::new(), |b| b.id.clone()),
                    more,
                ))
            }
            Operation::Group {
                key,
                direction,
                next,
            } => {
                let parent = directory.groups.iter().rev().find_map(|g| match g.value {
                    GroupValue::Date { key } => Some(key),
                    _ => None,
                });
                let page = self
                    .reader
                    .groups(
                        selection.clone(),
                        key.clone(),
                        parent,
                        *direction,
                        after,
                        limit,
                    )
                    .await?;
                let entries = Box::pin(self.group_entries(
                    DirectoryRead {
                        plan,
                        directory,
                        node,
                    },
                    &selection,
                    key,
                    next,
                    page.entries,
                ))
                .await?;
                Ok((entries, page.through, page.has_more))
            }
            Operation::OptionalLevel { key, next } => {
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
                    let missing_only =
                        read::group_predicate(&weft_core::items::ItemGroupConstraint {
                            selector: read::selector(key)?,
                            key: weft_core::items::ItemGroupKey::Missing,
                        })?;
                    // NOT(missing) is conjoined with the original selection.
                    known.narrow_units(ItemPredicate::Not {
                        predicate: Box::new(missing_only),
                    });
                    let page = self
                        .reader
                        .groups(
                            known.clone(),
                            key.clone(),
                            None,
                            crate::library::ItemSortDirection::Asc,
                            cursor.after,
                            limit,
                        )
                        .await?;
                    entries = Box::pin(self.group_entries(
                        DirectoryRead {
                            plan,
                            directory,
                            node,
                        },
                        &known,
                        key,
                        next,
                        page.entries,
                    ))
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
                            serde_json::to_string(&cursor)
                                .map_err(|_| plan::invalid("cursor encoding"))?,
                            true,
                        ));
                    }
                }
                let mut missing = selection;
                narrow(&mut missing, key, &GroupValue::Missing)?;
                let virtual_parent = plan::child_key(directory, node, GroupValue::Missing, next);
                let (members, through, has_more) = self
                    .execute(
                        plan,
                        &virtual_parent,
                        next,
                        missing,
                        cursor.after,
                        limit - entries.len() as u32,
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
            Operation::Members { name, open } => {
                let page = self
                    .reader
                    .members(
                        selection.clone(),
                        plan.definition.order.clone(),
                        after,
                        limit,
                    )
                    .await?;
                let entries = self
                    .member_entries(
                        DirectoryRead {
                            plan,
                            directory,
                            node,
                        },
                        &selection,
                        name,
                        open,
                        page.entries,
                    )
                    .await?;
                Ok((entries, page.through, page.has_more))
            }
            Operation::ExpandWork { policy, name } => {
                if plan.matching.result_unit != ResultUnit::Work {
                    return Err(plan::invalid("ExpandWork requires a Work selection"));
                }
                let page = self
                    .reader
                    .representations(selection, policy.clone(), None, after, limit)
                    .await?;
                Ok((
                    representation_entries(page.entries, name, &plan.definition.providers)?,
                    page.through,
                    page.has_more,
                ))
            }
            Operation::Representations { policy, name } => {
                let filter = match name.tokens.as_slice() {
                    [names::NameToken::DateLeaf { layout }]
                        if *layout != date_layout::DateLeaf::FlatFile =>
                    {
                        Some(FileNamePredicate {
                            owner: date_layout::present(layout.property()),
                            file: ItemPredicate::default(),
                        })
                    }
                    _ => None,
                };
                let cursor = if let Some(encoded) = after.strip_prefix("alias:") {
                    if !file_names::is_flat_date(name) {
                        return Err(plan::invalid("alias cursor requires a flat date directory"));
                    }
                    let cursor: AliasCursor = serde_json::from_str(encoded)
                        .map_err(|_| plan::invalid("invalid alias cursor"))?;
                    plan::page_limit(&cursor.after, cursor.window)?;
                    if cursor.consumed == 0 || cursor.consumed >= 2 * cursor.window as usize {
                        return Err(plan::invalid("alias cursor is outside its page"));
                    }
                    cursor
                } else {
                    AliasCursor {
                        after,
                        window: limit,
                        consumed: 0,
                    }
                };
                let page = self
                    .reader
                    .bindings(
                        selection,
                        policy.clone(),
                        filter,
                        cursor.after.clone(),
                        cursor.window,
                    )
                    .await?;
                let entries =
                    representation_entries(page.entries, name, &plan.definition.providers)?;
                if cursor.consumed > 0 && cursor.consumed >= entries.len() {
                    return Err(plan::stale());
                }
                let consumed = cursor.consumed + limit as usize;
                if consumed < entries.len() {
                    // Replay only this bounded backend page when its aliases
                    // overflow the consumer's requested page.
                    let remaining = entries
                        .into_iter()
                        .skip(cursor.consumed)
                        .take(limit as usize)
                        .collect();
                    let after = serde_json::to_string(&AliasCursor { consumed, ..cursor })
                        .map_err(|_| plan::invalid("alias cursor encoding"))?;
                    Ok((remaining, format!("alias:{after}"), true))
                } else {
                    Ok((
                        entries.into_iter().skip(cursor.consumed).collect(),
                        page.through,
                        page.has_more,
                    ))
                }
            }
            Operation::Occurrences { name } => {
                let page = self
                    .reader
                    .occurrences(selection, plan.definition.order.clone(), None, after, limit)
                    .await?;
                Ok((
                    occurrence_entries(page.entries, name, &plan.definition.providers)?,
                    page.through,
                    page.has_more,
                ))
            }
            Operation::PreserveSourceTree { source, name } => {
                let position = source_position(directory, node);
                let page = self
                    .reader
                    .source_tree(
                        selection.clone(),
                        source.clone(),
                        position.clone(),
                        None,
                        after,
                        limit,
                    )
                    .await?;
                Ok((
                    source_entries(
                        page.entries,
                        directory,
                        node,
                        source,
                        name,
                        position.as_ref(),
                        &plan.definition.providers,
                    )?,
                    page.through,
                    page.has_more,
                ))
            }
            Operation::Adaptive {
                threshold,
                count_unit,
                flat,
                split,
            } => {
                if *count_unit != plan.matching.result_unit {
                    return Err(plan::invalid("adaptive unit mismatch"));
                }
                let count = self.reader.count(selection.clone(), *threshold).await?;
                let selected = if plan::split_group(count.value, *threshold) {
                    split
                } else {
                    flat
                };
                self.execute(plan, directory, selected, selection, after, limit)
                    .await
            }
        }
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
                _ => return Err(plan::invalid("group identity does not match typed node")),
            }
        }
        Err(plan::invalid("view/source tree depth exceeded"))
    }
}

/// First matching branch wins, even when caller predicates overlap.
fn branch_predicate(branches: &[Branch], index: usize) -> ItemPredicate {
    let predicate = branches[index].predicate.clone();
    if index == 0 {
        return predicate;
    }
    let prior = plan::predicate_or(
        branches[..index]
            .iter()
            .map(|branch| branch.predicate.clone())
            .collect(),
    );
    plan::predicate_and(
        predicate,
        ItemPredicate::Not {
            predicate: Box::new(prior),
        },
    )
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
    Ok(names::NameFacts {
        presentation,
        date_leaf_names: date_layout::DateLeaf::ALL
            .into_iter()
            .filter_map(|layout| {
                properties
                    .get(layout.property())?
                    .as_str()
                    .map(|name| (layout, name.to_owned()))
            })
            .collect(),
        publication: dates.get(&TimeField::Published).cloned(),
        role,
        provider: properties
            .get(SOURCE_PROVIDER)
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

fn representation_entries(
    rows: Vec<RepresentationRow>,
    name: &names::NameTemplate,
    providers: &[presets::ProviderViewSpec],
) -> Result<Vec<ViewEntry>, ConnectError> {
    let mut entries = Vec::with_capacity(rows.len());
    for row in rows {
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
        let mut facts = name_facts(&row.properties)?;
        facts.file_hash = row.file.file.as_ref().map(|file| file.hash.clone());
        if row
            .properties
            .get(DISPLAY_UNIT_REF)
            .and_then(|value| value.as_str())
            .is_some_and(|id| id != row.work)
            || facts
                .presentation
                .artifact_ref
                .as_deref()
                .is_some_and(|id| id != row.artifact)
            || facts
                .presentation
                .work_ref
                .as_deref()
                .is_some_and(|id| id != row.work)
        {
            return Err(plan::invalid(
                "binding presentation conflicts with its Work/Artifact path",
            ));
        }
        let entry = ViewEntry {
            name: file_names::render_with(name, &facts, providers)?,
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
        };
        if file_names::is_flat_date(name)
            && let Some(alias) = row.properties.get(date_layout::FLAT_ALIAS_LEAF)
        {
            let alias = alias
                .as_str()
                .ok_or_else(|| plan::invalid("invalid historical date alias"))?;
            if !date_names::wide_key(alias) {
                readable_names::parse(alias)?;
            }
            if alias == entry.name {
                return Err(plan::invalid(
                    "historical alias duplicates its primary name",
                ));
            }
            let mut alternate = entry.clone();
            alternate.name = alias.into();
            if let EntryIdentity::Representation {
                alias: identity, ..
            } = &mut alternate.identity
            {
                *identity = Some(alias.into());
            }
            entries.push(entry);
            entries.push(alternate);
        } else {
            entries.push(entry);
        }
    }
    Ok(entries)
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
            Ok(ViewEntry {
                name: file_names::render_with(name, &facts, providers)?,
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
            })
        })
        .collect()
}

fn source_entries(
    rows: Vec<SourceTreeRow>,
    directory: &DirectoryKey,
    node: &Node,
    source: &SourceTree,
    name: &names::NameTemplate,
    parent: Option<&SourceTreePosition>,
    providers: &[presets::ProviderViewSpec],
) -> Result<Vec<ViewEntry>, ConnectError> {
    rows.into_iter()
        .map(|row| match row {
            SourceTreeRow::Namespace { item } => {
                if parent.is_some() {
                    return Err(plan::invalid("namespace inside a source path"));
                }
                names::canonical_uuid(&item.id)?;
                let name = readable_names::component(&item.title)?;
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
                let name = readable_names::component(title)?;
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
                Ok(ViewEntry {
                    name: file_names::render_with(name, &facts, providers)?,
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
                })
            }
        })
        .collect()
}

fn directory_entry(key: DirectoryKey, name: String) -> ViewEntry {
    ViewEntry {
        identity: EntryIdentity::Directory { key: key.clone() },
        target: ViewTarget::Directory { key },
        name,
        field_used: None,
        date_family: None,
    }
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
    // One selected template token contributes either owner predicates or File
    // predicates. WorkLeaf's alternatives all constrain the same fact owner.
    FileNamePredicate {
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
    bucket_entries(entries, base, false)
}

fn bucket_entries(
    entries: Vec<ViewEntry>,
    base: &str,
    wide_date: bool,
) -> Result<Vec<ViewEntry>, ConnectError> {
    let mut ordered = BTreeMap::new();
    for entry in entries.into_iter().filter(|entry| entry.name == base) {
        ordered.insert(identity_key(&entry)?, entry);
    }
    if wide_date {
        return Ok(ordered.into_values().collect());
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
