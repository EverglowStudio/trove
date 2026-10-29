use super::{read::*, *};
use crate::library::{ItemPredicate, catalog::facts::*};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use weft_core::ConnectError;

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
                return Err(plan::invalid("view differs from retained plan"));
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
        let (mut node, selection) = self.resolve(&plan, &request.directory).await?;
        // Adaptive nodes are transparent; the whole directory uses exactly one
        // selected layout in this generation. The count is a SQL T+1 probe.
        loop {
            let Operation::Adaptive {
                threshold,
                count_unit,
                flat,
                split,
            } = &node.operation
            else {
                break;
            };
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
        let backend = decode_cursor(&request.after, &plan, &request.directory, &node.id)?;
        let (entries, through, has_more) = self
            .execute(
                &plan,
                &request.directory,
                node,
                selection,
                backend,
                request.limit,
            )
            .await?;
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

    pub async fn lookup(&self, request: ViewLookupRequest) -> Result<ViewLookup, ConnectError> {
        if request.name.is_empty() || request.name.len() > 255 || request.name.contains(['/', '\0'])
        {
            return Err(plan::invalid("invalid lookup component"));
        }
        let plan = self.open(&request.view).await?;
        if request.generation != plan.generation {
            return Err(plan::stale());
        }
        let (mut node, mut selection) = self.resolve(&plan, &request.directory).await?;
        loop {
            let Operation::Adaptive {
                threshold,
                count_unit,
                flat,
                split,
            } = &node.operation
            else {
                break;
            };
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
        let recognizable = match &node.operation {
            Operation::Members { .. } => names::name_identity(&request.name).is_ok(),
            Operation::ExpandWork { .. } | Operation::Representations { .. } => {
                names::name_pair_identity(&request.name).is_ok()
            }
            Operation::Group {
                key: Grouping::Calendar { granularity },
                ..
            } => parse_calendar(&request.name, *granularity)
                .is_ok_and(|key| read::calendar_name(key) == request.name),
            _ => true,
        };
        if !recognizable {
            plan.check_read_state(&self.reader.state().await?)?;
            return Ok(ViewLookup {
                generation: plan.generation,
                entry: None,
            });
        }
        let entry = match &node.operation {
            Operation::Members { .. } => {
                let id = names::name_identity(&request.name)?;
                selection.unit_predicate = plan::predicate_and(
                    selection.unit_predicate,
                    ItemPredicate::Ids { ids: vec![id] },
                );
                let (entries, _, _) = self
                    .execute(&plan, &request.directory, node, selection, String::new(), 1)
                    .await?;
                entries.into_iter().find(|entry| entry.name == request.name)
            }
            Operation::ExpandWork { policy, name } => {
                if plan.matching.result_unit != ResultUnit::Work {
                    return Err(plan::invalid("ExpandWork requires a Work selection"));
                }
                if let Ok((unit_id, edge_id)) = names::name_pair_identity(&request.name) {
                    let binding = weft_core::items::ItemAssertionIdentity { unit_id, edge_id };
                    match self
                        .reader
                        .representations(selection, policy.clone(), Some(binding), String::new(), 1)
                        .await
                    {
                        Ok(page) => representation_entries(page.entries, name)?
                            .into_iter()
                            .find(|entry| entry.name == request.name),
                        Err(error) if error.code == weft_core::ErrorCode::NotFound => None,
                        Err(error) => return Err(error),
                    }
                } else {
                    None
                }
            }
            Operation::Representations { policy, name } => {
                if let Ok((unit_id, edge_id)) = names::name_pair_identity(&request.name) {
                    let identity = weft_core::items::ItemAssertionIdentity { unit_id, edge_id };
                    let page = self
                        .reader
                        .bindings(selection, policy.clone(), Some(identity), String::new(), 1)
                        .await?;
                    representation_entries(page.entries, name)?
                        .into_iter()
                        .find(|entry| entry.name == request.name)
                } else {
                    None
                }
            }
            Operation::Occurrences { name } => {
                if let Ok((unit_id, _, edge_id)) = names::name_occurrence_identity(&request.name) {
                    let page = self
                        .reader
                        .occurrences(
                            selection,
                            plan.definition.order.clone(),
                            Some(weft_core::items::ItemAssertionIdentity { unit_id, edge_id }),
                            String::new(),
                            1,
                        )
                        .await?;
                    occurrence_entries(page.entries, name)?
                        .into_iter()
                        .find(|entry| entry.name == request.name)
                } else {
                    None
                }
            }
            Operation::Branch {
                branches,
                directories: false,
            } => {
                let mut found = None;
                for branch in branches {
                    let directory = plan::child_key(
                        &request.directory,
                        node,
                        GroupValue::Branch {
                            id: branch.id.clone(),
                        },
                        &branch.next,
                    );
                    let result = Box::pin(self.lookup(ViewLookupRequest {
                        view: request.view.clone(),
                        directory,
                        generation: request.generation.clone(),
                        name: request.name.clone(),
                    }))
                    .await?;
                    if result.entry.is_some() {
                        found = result.entry;
                        break;
                    }
                }
                found
            }
            Operation::Branch {
                branches,
                directories: true,
            } => {
                if let Some(branch) = branches.iter().find(|b| b.label == request.name) {
                    let key = plan::child_key(
                        &request.directory,
                        node,
                        GroupValue::Branch {
                            id: branch.id.clone(),
                        },
                        &branch.next,
                    );
                    Some(directory_entry(key, branch.label.clone()))
                } else {
                    None
                }
            }
            Operation::Group {
                key: Grouping::Calendar { granularity },
                next,
                ..
            } => {
                let key = parse_calendar(&request.name, *granularity)?;
                narrow(
                    &mut selection,
                    &Grouping::Calendar {
                        granularity: *granularity,
                    },
                    &GroupValue::Date { key },
                )?;
                if self.reader.count(selection, 1).await?.value == 0 {
                    None
                } else {
                    Some(directory_entry(
                        plan::child_key(&request.directory, node, GroupValue::Date { key }, next),
                        request.name,
                    ))
                }
            }
            Operation::OptionalLevel { key, next } => {
                if let Some(row) = self
                    .reader
                    .lookup_group(selection, key.clone(), request.name.clone())
                    .await?
                {
                    let child = plan::child_key(&request.directory, node, row.key, next);
                    Some(directory_entry(child, request.name))
                } else {
                    let directory =
                        plan::child_key(&request.directory, node, GroupValue::Missing, next);
                    Box::pin(self.lookup(ViewLookupRequest {
                        view: request.view.clone(),
                        directory,
                        generation: request.generation.clone(),
                        name: request.name,
                    }))
                    .await?
                    .entry
                }
            }
            Operation::Group { key, next, .. } => {
                let row = self
                    .reader
                    .lookup_group(selection, key.clone(), request.name.clone())
                    .await?;
                row.map(|row| {
                    let key = plan::child_key(&request.directory, node, row.key, next);
                    directory_entry(key, request.name)
                })
            }
            Operation::PreserveSourceTree { source, name } => {
                let position = source_position(&request.directory, node);
                let identity = if let Ok((source, path, binding)) =
                    names::name_occurrence_identity(&request.name)
                    && position.is_some()
                {
                    Some(SourceTreeIdentity::File {
                        source,
                        path,
                        binding,
                    })
                } else if let Ok((kind, value_hash)) = names::scalar_name_identity(&request.name)
                    && kind == "string"
                    && position.is_some()
                {
                    Some(SourceTreeIdentity::Directory { value_hash })
                } else if let Ok(namespace) = names::name_identity(&request.name)
                    && position.is_none()
                {
                    Some(SourceTreeIdentity::Namespace { namespace })
                } else {
                    None
                };
                if let Some(identity) = identity {
                    let limit = if matches!(&identity, SourceTreeIdentity::Directory { .. }) {
                        128
                    } else {
                        1
                    };
                    let page = self
                        .reader
                        .source_tree(
                            selection,
                            source.clone(),
                            position.clone(),
                            Some(identity),
                            String::new(),
                            limit,
                        )
                        .await?;
                    if page.has_more {
                        return Err(ConnectError::resource_exhausted(
                            "source lookup collisions exceed page",
                        ));
                    }
                    let mut matches = source_entries(
                        page.entries,
                        &request.directory,
                        node,
                        source,
                        name,
                        position.as_ref(),
                    )?
                    .into_iter()
                    .filter(|entry| entry.name == request.name);
                    let first = matches.next();
                    if matches.next().is_some() {
                        return Err(ConnectError::failed_precondition("ambiguous source name"));
                    }
                    first
                } else {
                    None
                }
            }
            Operation::Adaptive { .. } => unreachable!("adaptive resolved above"),
        };
        plan.check_read_state(&self.reader.state().await?)?;
        Ok(ViewLookup {
            generation: plan.generation,
            entry,
        })
    }

    async fn execute(
        &self,
        plan: &ViewPlan,
        directory: &DirectoryKey,
        node: &Node,
        selection: Selection,
        after: String,
        limit: u32,
    ) -> Result<(Vec<ViewEntry>, String, bool), ConnectError> {
        match &node.operation {
            Operation::Branch {
                branches,
                directories: false,
            } => {
                let mut cursor: BranchCursor = if after.is_empty() {
                    BranchCursor::default()
                } else {
                    serde_json::from_str(&after)
                        .map_err(|_| plan::invalid("invalid branch cursor"))?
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
                    let (page, through, more) = Box::pin(self.execute(
                        plan,
                        &child,
                        &branch.next,
                        branch_selection,
                        cursor.after,
                        limit - entries.len() as u32,
                    ))
                    .await?;
                    entries.extend(page);
                    if more {
                        cursor.after = through;
                        return Ok((
                            entries,
                            serde_json::to_string(&cursor)
                                .map_err(|_| plan::invalid("cursor encoding"))?,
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
            Operation::Branch {
                branches,
                directories: true,
            } => {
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
                        directory_entry(
                            plan::child_key(
                                directory,
                                node,
                                GroupValue::Branch {
                                    id: branch.id.clone(),
                                },
                                &branch.next,
                            ),
                            branch.label.clone(),
                        )
                    })
                    .collect();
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
                    .groups(selection, key.clone(), parent, *direction, after, limit)
                    .await?;
                let entries = page
                    .entries
                    .into_iter()
                    .map(|row| {
                        let child = plan::child_key(directory, node, row.key.clone(), next);
                        let name = if matches!(row.key, GroupValue::Date { .. }) {
                            row.title
                        } else {
                            group_name(&row)?
                        };
                        Ok(directory_entry(child, name))
                    })
                    .collect::<Result<Vec<_>, ConnectError>>()?;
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
                    known.unit_predicate = plan::predicate_and(
                        known.unit_predicate,
                        ItemPredicate::Not {
                            predicate: Box::new(missing_only),
                        },
                    );
                    let page = self
                        .reader
                        .groups(
                            known,
                            key.clone(),
                            None,
                            crate::library::ItemSortDirection::Asc,
                            cursor.after,
                            limit,
                        )
                        .await?;
                    for row in page.entries {
                        entries.push(directory_entry(
                            plan::child_key(directory, node, row.key.clone(), next),
                            group_name(&row)?,
                        ));
                    }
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
                let (members, through, has_more) = Box::pin(self.execute(
                    plan,
                    &virtual_parent,
                    next,
                    missing,
                    cursor.after,
                    limit - entries.len() as u32,
                ))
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
                let owners = page
                    .entries
                    .iter()
                    .map(|row| PropertyOwner::Item {
                        id: row.item.id.clone(),
                    })
                    .collect::<Vec<_>>();
                let facts = property_map(
                    self.reader
                        .properties(owners.clone(), &plan.generation)
                        .await?,
                    &owners,
                )?;
                let creators = if name.tokens.contains(&names::NameToken::Creator) {
                    let owners = page
                        .entries
                        .iter()
                        .map(|row| {
                            let properties = &facts[&PropertyOwner::Item {
                                id: row.item.id.clone(),
                            }];
                            (
                                row.item.id.clone(),
                                properties
                                    .get(SOURCE_PROVIDER)
                                    .and_then(|v| v.as_str())
                                    .map(str::to_owned),
                            )
                        })
                        .collect::<Vec<_>>();
                    Some(self.reader.creator_names(&selection, &owners).await?)
                } else {
                    None
                };
                let mut entries = Vec::with_capacity(page.entries.len());
                for row in page.entries {
                    let properties = &facts[&PropertyOwner::Item {
                        id: row.item.id.clone(),
                    }];
                    let mut naming = name_facts(properties)?;
                    naming.title = row.item.title.clone();
                    if let Some(creators) = &creators {
                        naming.creator =
                            creators.get(&row.item.id).ok_or_else(plan::stale)?.clone();
                    }
                    let rendered = names::stable_name(&name.render(&naming)?, &row.item.id)?;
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
                    representation_entries(page.entries, name)?,
                    page.through,
                    page.has_more,
                ))
            }
            Operation::Representations { policy, name } => {
                let page = self
                    .reader
                    .bindings(selection, policy.clone(), None, after, limit)
                    .await?;
                Ok((
                    representation_entries(page.entries, name)?,
                    page.through,
                    page.has_more,
                ))
            }
            Operation::Occurrences { name } => {
                let page = self
                    .reader
                    .occurrences(selection, plan.definition.order.clone(), None, after, limit)
                    .await?;
                Ok((
                    occurrence_entries(page.entries, name)?,
                    page.through,
                    page.has_more,
                ))
            }
            Operation::PreserveSourceTree { source, name } => {
                let position = source_position(directory, node);
                let page = self
                    .reader
                    .source_tree(
                        selection,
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
                Box::pin(self.execute(plan, directory, selected, selection, after, limit)).await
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
                    // First matching branch wins, even when caller predicates overlap.
                    let predicate = plan::predicate_and(
                        branch.predicate.clone(),
                        ItemPredicate::Not {
                            predicate: Box::new(ItemPredicate::Or {
                                predicates: branches[..index]
                                    .iter()
                                    .map(|b| b.predicate.clone())
                                    .collect(),
                            }),
                        },
                    );
                    selection.unit_predicate =
                        plan::predicate_and(selection.unit_predicate, predicate);
                    node = &branch.next;
                }
                (
                    Operation::Group { key, next, .. } | Operation::OptionalLevel { key, next },
                    value,
                ) => {
                    narrow(&mut selection, key, value)?;
                    node = next;
                }
                (
                    Operation::Members {
                        open: MemberOpen::Directory { next },
                        ..
                    },
                    GroupValue::Item { id },
                ) => {
                    names::canonical_uuid(id)?;
                    selection.unit_predicate = plan::predicate_and(
                        selection.unit_predicate,
                        ItemPredicate::Ids {
                            ids: vec![id.clone()],
                        },
                    );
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
) -> Result<Vec<ViewEntry>, ConnectError> {
    rows.into_iter()
        .map(|row| {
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
            let facts = name_facts(&row.properties)?;
            // No unique binding -> Source proof exists. An optional SourceLabel
            // is absent; it never selects a neighboring Source or its namespace.
            if row
                .properties
                .get(DISPLAY_UNIT_REF)
                .and_then(|value| value.as_str())
                != Some(row.work.as_str())
                || facts
                    .presentation
                    .artifact_ref
                    .as_deref()
                    .is_some_and(|id| id != row.artifact)
            {
                return Err(plan::invalid(
                    "binding presentation conflicts with its Work/Artifact path",
                ));
            }
            Ok(ViewEntry {
                name: names::stable_pair_name(&name.render(&facts)?, &row.anchor, &row.binding)?,
                identity: EntryIdentity::Representation {
                    work: row.work,
                    artifact: row.artifact,
                    binding: row.binding,
                    file: row.file.id.clone(),
                },
                target: ViewTarget::File { item: row.file },
                field_used: row.field_used,
                date_family: row.family,
            })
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
            // Direct occurrences carry no selected namespace. Leave its optional
            // label absent while retaining the full Source/Path/Edge identity.
            Ok(ViewEntry {
                name: names::stable_occurrence_name(
                    &name.render(&facts)?,
                    &row.source,
                    &row.path,
                    &row.binding,
                )?,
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
) -> Result<Vec<ViewEntry>, ConnectError> {
    rows.into_iter()
        .map(|row| match row {
            SourceTreeRow::Namespace { item } => {
                if parent.is_some() {
                    return Err(plan::invalid("namespace inside a source path"));
                }
                names::canonical_uuid(&item.id)?;
                let name = names::stable_name(&item.title, &item.id)?;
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
                let name = names::stable_scalar_name(
                    title,
                    &crate::library::ItemScalar::String(title.clone()),
                )?;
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
                Ok(ViewEntry {
                    name: names::stable_occurrence_name(
                        &name.render(&facts)?,
                        &source_id,
                        &path,
                        &edge.id,
                    )?,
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
fn derived_suffix(value: &impl Serialize) -> Result<String, ConnectError> {
    // This digest is only a name discriminator, never a fabricated graph Item.
    uuid::Uuid::parse_str(&digest(value)?[..32])
        .map(|id| id.to_string())
        .map_err(|_| plan::invalid("identity digest"))
}
pub(crate) fn group_name(row: &GroupRow) -> Result<String, ConnectError> {
    match &row.key {
        GroupValue::Scalar { value } => names::stable_scalar_name(&row.title, value),
        GroupValue::Item { id } => names::stable_name(&row.title, id),
        _ => names::stable_name(&row.title, &derived_suffix(&row.key)?),
    }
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
