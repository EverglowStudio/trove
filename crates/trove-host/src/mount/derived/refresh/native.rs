//! Resolve overwritten provider facts from the installed native generation.
//! A content hash only locates candidates. The product identity and a complete
//! chain of directory backing slices must agree before a row can be used.
use super::*;
use trove_core::library::{
    catalog::{ARTIFACT_FILE_RELATION, WORK_ARTIFACT_RELATION, WORK_TYPE},
    views::NativeWorkOwnership,
};
use weft_storage::sea_orm::{
    ConnectionTrait, DatabaseTransaction, QueryResult,
    sea_query::{Alias, Expr, ExprTrait, Query, SelectStatement},
};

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
