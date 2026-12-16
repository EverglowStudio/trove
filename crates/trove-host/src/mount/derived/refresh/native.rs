//! Resolve overwritten provider facts from the installed native generation.
//! A content hash only locates candidates. The product identity and a complete
//! chain of directory backing slices must agree before a row can be used.
use super::*;
use trove_core::library::{
    catalog::{
        ARTIFACT_FILE_RELATION, SIMILARITY_MEMBER_RELATION, WORK_ARTIFACT_RELATION, WORK_TYPE,
    },
    views::{NativeViewLayout, NativeWorkOwnership},
};
use weft_storage::sea_orm::{
    ConnectionTrait, DatabaseTransaction, QueryResult,
    sea_query::{Alias, Expr, ExprTrait, Query, SelectStatement},
};

/// Keep one ownership decision for the entire window. A later edit may need a
/// previous parent from an earlier move, even across an unrelated analysis write.
pub(super) async fn narrow_similarity_endpoints(
    store: &Store,
    target: &DerivedInputVersion,
    from: &ItemReadVersion,
    footprint: &ViewFootprint,
    page: &mut ItemChangeSummaryPage,
) -> ItemResult<()> {
    // Storage bounds each page. Inspect only its checked prefix, retaining
    // the original plan if any commit in that prefix cannot be proven.
    let count = page.through.change_head - from.change_head;
    let summary = &mut page.summary;
    if count < 2
        || !summary.relations.contains(SIMILARITY_MEMBER_RELATION)
        || footprint.relations.contains(SIMILARITY_MEMBER_RELATION)
        || !footprint.matches_change_summary(summary)
        || summary.definitions_changed
        || summary.items_overflow
        || summary.edges_overflow
        || summary.sets_overflow
    {
        return Ok(());
    }

    let mut cursor = from.clone();
    let mut keep = BTreeSet::new();
    let mut unrelated = BTreeSet::new();
    while cursor != page.through {
        let end = cursor.change_head + 1;
        let Some(commit) = summary_window(store, target, &cursor, end, Some(footprint)).await?
        else {
            return Ok(());
        };
        if commit.through.change_head != end || commit.through.epoch != page.through.epoch {
            return Ok(());
        }
        let delta = commit.summary;
        if delta.relations.len() == 1
            && delta.relations.contains(SIMILARITY_MEMBER_RELATION)
            && !footprint.matches_change_summary(&delta)
        {
            unrelated.extend(delta.edge_endpoint_ids);
        } else {
            keep.extend(delta.edge_endpoint_ids);
        }
        cursor = commit.through;
    }
    // Never subtract an endpoint also present in a relevant operation. Keep
    // touched items, lifecycle, creation and reparenting witnesses intact.
    summary
        .edge_endpoint_ids
        .retain(|id| !unrelated.contains(id) || keep.contains(id));
    Ok(())
}

pub(super) fn record_full(reason: &'static str, pages: usize) {
    tracing::info!(
        target: "trove::views",
        category = "native_refresh",
        scope = "full",
        reason,
        pages,
        "native refresh planned"
    );
}

struct Installed {
    mount: String,
    generation: i64,
    root: i64,
}

async fn installed(
    tx: &DatabaseTransaction,
    previous: &DerivedBinding,
) -> ItemResult<Option<Installed>> {
    let input = &previous.input;
    let query = Query::select()
        .columns(["mount_id", "gen_seq", "root_inode", "plan"].map(Alias::new))
        .from(Alias::new("weft_mount_derived"))
        .and_where(Expr::col(Alias::new("generation_id")).eq(&previous.generation_id))
        .and_where(Expr::col(Alias::new("phase")).eq("current"))
        .and_where(Expr::col(Alias::new("app_id")).eq(&input.space.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&input.space.workspace_id))
        .and_where(Expr::col(Alias::new("input_epoch")).eq(&input.version.epoch))
        .and_where(Expr::col(Alias::new("input_head")).eq(input.version.change_head as i64))
        .limit(2)
        .to_owned();
    let rows = tx.query_all(&query).await?;
    let [row] = rows.as_slice() else {
        return Ok(None);
    };
    let encoded: String = row.try_get("", "plan")?;
    if serde_json::from_str::<DerivedPlan>(&encoded).ok().as_ref() != Some(&previous.plan) {
        return Ok(None);
    }
    Ok(Some(Installed {
        mount: row.try_get("", "mount_id")?,
        generation: row.try_get("", "gen_seq")?,
        root: row.try_get("", "root_inode")?,
    }))
}

fn occurrence_query(mount: &str, remaining: usize) -> SelectStatement {
    Query::select()
        .columns(["gen", "parent_inode", "parent_file_id", "product_key"].map(Alias::new))
        .from(Alias::new("weft_mount_vfs_entry"))
        .and_where(Expr::col(Alias::new("mount_id")).eq(mount))
        .limit(remaining as u64 + 1)
        .to_owned()
}

// A shared directory's physical parent may already have retired. Follow the
// inverse of the exact (children_gen, children_parent_inode) pointers instead.
// A matching file ID alone cannot establish reachability.
async fn installed_parents(
    tx: &DatabaseTransaction,
    current: &Installed,
    leaf: QueryResult,
    remaining: &mut usize,
) -> ItemResult<Option<BTreeSet<Vec<u8>>>> {
    let mut parents = BTreeSet::new();
    let mut stack = vec![(leaf, None::<Vec<u8>>)];
    while let Some((row, first)) = stack.pop() {
        let generation: i64 = row.try_get("", "gen")?;
        let inode: i64 = row.try_get("", "parent_inode")?;
        if (generation, inode) == (current.generation, current.root) {
            let Some(key) = first else { return Ok(None) };
            parents.insert(key);
            continue;
        }
        let file_id: i64 = row.try_get("", "parent_file_id")?;
        let mut query = occurrence_query(&current.mount, *remaining);
        query
            .and_where(Expr::col(Alias::new("file_id")).eq(file_id))
            .and_where(Expr::col(Alias::new("kind")).eq(1))
            .and_where(Expr::col(Alias::new("children_gen")).eq(generation))
            .and_where(Expr::col(Alias::new("children_parent_inode")).eq(inode))
            .and_where(Expr::col(Alias::new("gen")).lte(current.generation));
        let rows = tx.query_all(&query).await?;
        if rows.len() > *remaining {
            return Ok(None);
        }
        *remaining -= rows.len();
        for parent in rows {
            let key = match &first {
                Some(key) => key.clone(),
                None => parent.try_get("", "product_key")?,
            };
            stack.push((parent, Some(key)));
        }
    }
    Ok(Some(parents))
}

// One rendered representation witnesses all creator/collection copies of
// its Work. SourceTree is the exception and widens to the proven provider.
async fn work_parents(
    tx: &DatabaseTransaction,
    current: &Installed,
    space: &ItemSpaceKey,
    work: &str,
    remaining: &mut usize,
) -> ItemResult<Option<BTreeSet<Vec<u8>>>> {
    let artifacts =
        publication_edges_from(tx, space, work, WORK_ARTIFACT_RELATION, None, MAX_ITEM_PAGE)
            .await?;
    for artifact in artifacts {
        let files = publication_edges_from(
            tx,
            space,
            &artifact.child,
            ARTIFACT_FILE_RELATION,
            None,
            MAX_ITEM_PAGE,
        )
        .await?;
        if files.len() + 1 > *remaining {
            return Ok(None);
        }
        *remaining -= files.len() + 1;
        for binding in files {
            let Some(file) = publication_item(tx, space, &binding.child)
                .await?
                .and_then(|i| i.summary.file)
            else {
                continue;
            };
            let mut query = occurrence_query(&current.mount, *remaining);
            query
                .and_where(Expr::col(Alias::new("cas_hash")).eq(file.hash))
                .and_where(Expr::col(Alias::new("canonical_item_id")).eq(&binding.child))
                .and_where(Expr::col(Alias::new("kind")).eq(2))
                .and_where(Expr::col(Alias::new("gen")).lte(current.generation));
            let leaves = tx.query_all(&query).await?;
            if leaves.len() > *remaining {
                return Ok(None);
            }
            *remaining -= leaves.len();
            let mut parents = BTreeSet::new();
            for leaf in leaves {
                let raw: Vec<u8> = leaf.try_get("", "product_key")?;
                let Ok(identity) = decode(&raw, MAX_DERIVED_KEY_BYTES) else {
                    // Other views can use a different product key format.
                    if installed_parents(tx, current, leaf, remaining)
                        .await?
                        .is_some_and(|keys| keys.is_empty())
                    {
                        continue;
                    }
                    return Ok(None);
                };
                let (EntryIdentity::Representation { work: id, file, .. }
                | EntryIdentity::LocationOccurrence { work: id, file, .. }) = identity
                else {
                    continue;
                };
                if id != work || file != binding.child {
                    continue;
                }
                let Some(keys) = installed_parents(tx, current, leaf, remaining).await? else {
                    return Ok(None);
                };
                parents.extend(keys);
            }
            if !parents.is_empty() {
                return Ok(Some(parents));
            }
        }
    }
    Ok(Some(BTreeSet::new()))
}

pub(super) async fn previous_ownership(
    store: &Store,
    target: &DerivedInputVersion,
    plan: &ViewPlan,
    previous: &DerivedBinding,
    summary: &ItemChangeSummary,
) -> ItemResult<Result<Vec<NativeWorkOwnership>, &'static str>> {
    let tx = store.item_query_snapshot().await?;
    let result = async {
        let state = Store::item_state_in_transaction(&tx, &target.space).await?;
        if ItemReadVersion::from(&state) != target.version {
            return Err(ItemError::StaleVersion);
        }
        let mut works = Vec::new();
        for id in summary
            .touched_item_ids
            .difference(&summary.created_item_ids)
        {
            let Some(item) = publication_item(&tx, &target.space, id).await? else {
                return Ok(Err("item_unavailable"));
            };
            if item.summary.types.iter().any(|ty| ty == WORK_TYPE) {
                works.push(id);
            }
        }
        if works.is_empty() {
            return Ok(Ok(Vec::new()));
        }
        if previous.input.space != target.space
            || previous.input.version.epoch != target.version.epoch
            || compute_view_plan_digest(plan, &plan.root).ok().as_ref()
                != Some(&previous.plan.digest)
        {
            return Ok(Err("binding_changed"));
        }
        let Some(current) = installed(&tx, previous).await? else {
            return Ok(Err("generation_unavailable"));
        };
        let mut owners = Vec::new();
        let mut remaining = MAX_CHANGE_SUMMARY_IDS;
        for work in works {
            let Some(parents) =
                work_parents(&tx, &current, &target.space, work, &mut remaining).await?
            else {
                return Ok(Err("ownership_probe_incomplete"));
            };
            if parents.is_empty() {
                return Ok(Err("old_work_unproven"));
            }
            for raw in parents {
                let Some(owner) = decode(&raw, MAX_DERIVED_KEY_BYTES)
                    .ok()
                    .and_then(|parent| plan.native_ownership_from_parent(work, &parent))
                else {
                    return Ok(Err("old_group_invalid"));
                };
                owners.push(owner);
            }
        }
        Ok(Ok(owners))
    }
    .await;
    tx.rollback().await?;
    result
}

// Bound optional reuse across the whole refresh, independent of library size.
// A directory exceeding either limit is compiled by the regular page reader.
const MAX_ANCESTOR_ROWS: usize = 1024;
const MAX_NEW_DAYS: usize = 16;

// The pinned reader owns these proofs for exactly one input and saved plan.
// Cache complete listings only when their order and names cannot change.
pub(in crate::mount::derived) struct Ancestors {
    pub(in crate::mount::derived) plan: DerivedPlan,
    pub(in crate::mount::derived) directories: BTreeMap<Vec<u8>, CachedEntries>,
    pub(in crate::mount::derived) mtimes: BTreeMap<Vec<u8>, i64>,
}

struct Child {
    key: Vec<u8>,
    name: String,
    mtime: Option<i64>,
    backing: (i64, i64),
}

// Follow the exact backing pointers even when a previous partial refresh
// shared a provider or channel from an older generation. Never use a prefix
// of an oversized directory as evidence of complete membership.
async fn children(
    tx: &DatabaseTransaction,
    mount: &str,
    (generation, inode): (i64, i64),
    remaining: &mut usize,
) -> ItemResult<Option<Vec<Child>>> {
    use weft_storage::sea_orm::sea_query::Order;
    let query = Query::select()
        .columns(
            [
                "product_key",
                "name",
                "mtime_ns",
                "semantic_mtime",
                "children_gen",
                "children_parent_inode",
            ]
            .map(Alias::new),
        )
        .from(Alias::new("weft_mount_vfs_entry"))
        .and_where(Expr::col(Alias::new("mount_id")).eq(mount))
        .and_where(Expr::col(Alias::new("gen")).eq(generation))
        .and_where(Expr::col(Alias::new("parent_inode")).eq(inode))
        .and_where(Expr::col(Alias::new("kind")).eq(1))
        .order_by(Alias::new("sort_order"), Order::Asc)
        .limit(*remaining as u64 + 1)
        .to_owned();
    let rows = tx.query_all(&query).await?;
    if rows.len() > *remaining {
        *remaining = 0;
        return Ok(None);
    }
    *remaining -= rows.len();
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        result.push(Child {
            key: row.try_get("", "product_key")?,
            name: row.try_get("", "name")?,
            mtime: row
                .try_get::<bool>("", "semantic_mtime")?
                .then_some(row.try_get("", "mtime_ns")?),
            backing: (
                row.try_get("", "children_gen")?,
                row.try_get("", "children_parent_inode")?,
            ),
        });
    }
    Ok(Some(result))
}

impl Child {
    fn into_entry(self) -> CatalogResult<DerivedEntry> {
        let key = decode(&self.key, MAX_DERIVED_KEY_BYTES)?;
        Ok(DerivedEntry {
            identity: encode(&EntryIdentity::Directory { key }, MAX_DERIVED_KEY_BYTES)?,
            name: self.name,
            target: DerivedTarget::Directory(DerivedDirectory { key: self.key }),
            mtime_ns: self.mtime,
        })
    }
}

pub(in crate::mount::derived) async fn ancestors(
    snapshot: &ViewReadSnapshot,
    previous: &DerivedBinding,
    target: &DerivedInputVersion,
    refresh: &DerivedRefresh,
) -> CatalogResult<Option<Ancestors>> {
    let DerivedRefresh::Partial {
        plan: encoded,
        dirty_directories,
        dirty_subtrees,
        ..
    } = refresh
    else {
        return Ok(None);
    };
    if dirty_directories.len() > MAX_CHANGE_SUMMARY_IDS
        || previous.input.space != target.space
        || previous.input.version.epoch != target.version.epoch
        || target.version != *snapshot.items().version()
        || previous.plan.digest != encoded.digest
    {
        return Ok(None);
    }
    let plan = decode_plan(encoded)?;
    let root: DirectoryKey = decode(&encoded.root.key, MAX_DERIVED_KEY_BYTES)?;
    if !plan.has_partitioned_native(&root) {
        return Ok(None);
    }

    // Registered branches are fixed, including empty providers. An affected
    // unregistered provider can create, remove or rename a root sibling.
    let mut grouped_providers = BTreeSet::new();
    let mut additions = BTreeMap::<Vec<u8>, Vec<DirectoryKey>>::new();
    for raw in dirty_directories {
        if raw == &encoded.root.key {
            continue;
        }
        let key: DirectoryKey = decode(raw, MAX_DERIVED_KEY_BYTES)?;
        if !matches!(key.groups.first().map(|g| &g.value), Some(GroupValue::Branch { id }) if id == "registered")
        {
            return Ok(None);
        }
        if let [_, provider] = key.groups.as_slice()
            && let GroupValue::Branch { id } = &provider.value
            && plan.definition.providers.iter().any(|spec| {
                &spec.id == id
                    && matches!(
                        spec.layout,
                        NativeViewLayout::CreatorFlat
                            | NativeViewLayout::CreatorMediaHybrid
                            | NativeViewLayout::CreatorWorks
                            | NativeViewLayout::ChannelDateFlat
                    )
            })
            && !dirty_subtrees.contains(raw)
        {
            grouped_providers.insert(raw);
        }
        // Only the native localizer can emit a day as a dirty subtree. It
        // requires a created Work and a decisive unit date. A broader dirty
        // scope from ANY summary page overrides that proof below.
        if dirty_subtrees.contains(raw)
            && let [_, provider, _, channel, day] = key.groups.as_slice()
            && let GroupValue::Branch { id } = &provider.value
            && plan
                .definition
                .providers
                .iter()
                .any(|spec| &spec.id == id && spec.layout == NativeViewLayout::ChannelDateFlat)
            && matches!(channel.value, GroupValue::Item { .. })
            && matches!(
                day.value,
                GroupValue::Date {
                    key: DateGroupKey::Day { .. }
                }
            )
        {
            let mut parent = key.clone();
            parent.node = day.node.clone();
            parent.groups.pop();
            let parent = encode(&parent, MAX_DERIVED_KEY_BYTES)?;
            if dirty_directories.contains(&parent) && !dirty_subtrees.contains(&parent) {
                additions.entry(parent).or_default().push(key);
            }
        }
    }
    let Some((roots, mut mtimes, histories)) = snapshot
        .items()
        .read(async |store| -> ItemResult<_> {
            let tx = store.item_query_snapshot().await?;
            let result = async {
                let Some(current) = installed(&tx, previous).await? else {
                    return Ok(None);
                };
                let mut remaining = MAX_ANCESTOR_ROWS;
                let Some(roots) = children(
                    &tx,
                    &current.mount,
                    (current.generation, current.root),
                    &mut remaining,
                )
                .await?
                else {
                    return Ok(None);
                };
                let mut mtimes = BTreeMap::new();
                let mut histories = BTreeMap::new();
                for provider in &roots {
                    if remaining == 0 || !grouped_providers.contains(&provider.key) {
                        continue;
                    }
                    let Some(groups) =
                        children(&tx, &current.mount, provider.backing, &mut remaining).await?
                    else {
                        break;
                    };
                    for group in groups {
                        if !dirty_directories.contains(&group.key) {
                            if let Some(time) = group.mtime {
                                mtimes.insert(group.key, time);
                            }
                        } else if !dirty_subtrees.contains(&group.key)
                            && additions.contains_key(&group.key)
                            && histories.len() < MAX_CACHED_DIRECTORIES
                            && remaining > 0
                            && let Some(days) =
                                children(&tx, &current.mount, group.backing, &mut remaining).await?
                        {
                            histories.insert(group.key, days);
                        }
                    }
                }
                Ok(Some((roots, mtimes, histories)))
            }
            .await;
            tx.rollback().await?;
            result
        })
        .await?
    else {
        return Ok(None);
    };
    let roots = roots
        .into_iter()
        .map(Child::into_entry)
        .collect::<CatalogResult<Vec<_>>>()?;
    let mut directories = BTreeMap::from([(
        encoded.root.key.clone(),
        CachedEntries::Memory(Arc::new(roots)),
    )]);
    let compiler = ViewCompiler::pinned_for_compilation(snapshot, target.space.clone());
    let views = compiler.views(&plan).map_err(catalog_error)?;
    for (channel, days) in histories {
        if additions[&channel].len() > MAX_NEW_DAYS {
            continue;
        }
        // Only created Works with proven unit dates produce day-only dirty
        // subtrees. Confirm absent days against the exact saved query before
        // inserting them (filtered Works need not produce a visible day).
        let key: DirectoryKey = decode(&channel, MAX_DERIVED_KEY_BYTES)?;
        let mut ordered = BTreeMap::new();
        for day in days {
            let date: DirectoryKey = decode(&day.key, MAX_DERIVED_KEY_BYTES)?;
            ordered.insert(day_order(&date)?, day.into_entry()?);
        }
        for day in &additions[&channel] {
            let Some((year, month, day_of_month)) = day_order(day)? else {
                continue;
            };
            let sort = Some((year, month, day_of_month));
            if ordered.contains_key(&sort) {
                continue;
            }
            let found = views
                .lookup(ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: key.clone(),
                    generation: plan.generation.clone(),
                    name: format!("{year:04}-{month:02}-{day_of_month:02}"),
                })
                .await
                .map_err(catalog_error)?;
            if let Some(value) = found.entry {
                ordered.insert(sort, entry(value, &key)?);
            }
        }
        let entries: Vec<_> = ordered.into_values().rev().collect();
        if let Some(time) = entries.first().and_then(|item| item.mtime_ns) {
            mtimes.insert(channel.clone(), time);
        }
        directories.insert(channel, CachedEntries::Memory(Arc::new(entries)));
    }
    Ok(Some(Ancestors {
        plan: encoded.clone(),
        directories,
        mtimes,
    }))
}

fn day_order(key: &DirectoryKey) -> CatalogResult<Option<(i16, u8, u8)>> {
    match key.groups.last().map(|group| &group.value) {
        Some(GroupValue::Date {
            key: DateGroupKey::Day { year, month, day },
        }) => Ok(Some((*year, *month, *day))),
        Some(GroupValue::Date {
            key: DateGroupKey::Unknown,
        }) => Ok(None),
        _ => Err(CatalogError::Invalid),
    }
}
