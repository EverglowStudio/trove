//! Recover affected partition anchors when a binding is hidden/revealed or a
//! retained Work is updated without moving between partitions.
use super::*;
use trove_core::library::catalog::{
    ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION, CATALOG_TYPE,
    CONFIRMED_PROPERTY, EXTERNAL_ID_PROPERTY, FILE_TYPE, IN_COLLECTION_RELATION,
    LOCATED_AT_RELATION, SOURCE_LOCATION_TYPE, SOURCE_PROPERTY, TAG_TYPE, WORK_ARTIFACT_RELATION,
    WORK_TAG_RELATION, WORK_TYPE,
    facts::{DATE_FACTS, DISPLAY_UNIT_REF, PRESENTATION_FACTS, SOURCE_KEY, SOURCE_PROVIDER},
    projection::PUBLICATION_PROVIDER,
};
use weft_storage::{
    items::publication::{
        publication_edges_between, publication_edges_from, publication_edges_to, publication_item,
    },
    sea_orm::DatabaseTransaction,
};

const MAX_AUTHOR_RETAINED_WORKS: usize = 8_192;
const MAX_AUTHOR_RETAINED_ARTIFACTS: usize = 16_384;

type BoxedItemFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = ItemResult<T>> + Send + 'a>>;

pub(super) struct MemberChanges {
    members: BTreeSet<String>,
    owners: BTreeSet<String>,
    existing_items: BTreeSet<String>,
    existing_titled: BTreeSet<String>,
    reused_tags: BTreeSet<String>,
    tagged_binding: Option<TaggedBinding>,
    claimed_files: BTreeSet<String>,
    created_item_ids: BTreeSet<String>,
    representation_metadata: bool,
    strict_work_children: bool,
    allow_empty_result: bool,
}

impl MemberChanges {
    pub(super) fn allow_empty_result(&self) -> bool {
        self.allow_empty_result
    }
}

pub(super) fn visibility_changes(
    footprint: &ViewFootprint,
    summary: &ItemChangeSummary,
) -> Option<MemberChanges> {
    // The current projection preserves previous date facts only across
    // visibility changes. Owner links, property and content edits can move
    // previous entries or affect indirectly related owners.
    if !summary.existing_edges_changed
        || !summary.added_edges.is_empty()
        || !summary.properties.is_empty()
        || !summary.title_item_ids.is_subset(&summary.created_item_ids)
        || !summary
            .untyped_item_ids
            .is_subset(&summary.created_item_ids)
        || summary
            .touched_types
            .iter()
            .any(|kind| !matches!(kind.as_str(), ARTIFACT_TYPE | CATALOG_TYPE | WORK_TYPE))
        || summary.files_changed
        || !summary.relations.contains(ARTIFACT_FILE_RELATION)
        || summary
            .relations
            .intersection(&footprint.relations)
            .any(|relation| relation != ARTIFACT_FILE_RELATION)
    {
        return None;
    }
    let touched: BTreeSet<_> = summary
        .touched_item_ids
        .difference(&summary.created_item_ids)
        .cloned()
        .collect();
    let mut members = summary.edge_endpoint_ids.clone();
    members.extend(touched.iter().cloned());
    Some(MemberChanges {
        members,
        owners: touched,
        existing_items: BTreeSet::new(),
        existing_titled: BTreeSet::new(),
        reused_tags: BTreeSet::new(),
        tagged_binding: None,
        claimed_files: BTreeSet::new(),
        created_item_ids: BTreeSet::new(),
        representation_metadata: false,
        strict_work_children: false,
        allow_empty_result: false,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TagChange {
    LinkOnly,
    Created,
    Updated,
}

// Only newly added assertions identify endpoint pairs. Require a single
// Work and verify the remaining roles at the target version.
struct TaggedBinding {
    work: String,
    tags: BTreeMap<String, TagChange>,
    artifact: String,
    file: String,
}

impl TaggedBinding {
    fn from_summary(summary: &ItemChangeSummary, existing: &mut BTreeSet<String>) -> Option<Self> {
        let work = &summary.added_edges.first()?.parent;
        let endpoints = &summary.edge_endpoint_ids;
        let tag_count = summary.added_edges.len();
        if tag_count > MAX_CHANGE_SUMMARY_IDS - 3
            || summary.relations.len() != 2
            || !summary.relations.contains(WORK_TAG_RELATION)
            || summary.edge_reparented
            || endpoints.len() != tag_count + 3
        {
            return None;
        }
        // Only exact children of the same Work can be set aside. Endpoint
        // order says nothing about which Tags were created, edited or reused.
        let mut tags = BTreeMap::new();
        for edge in &summary.added_edges {
            if edge.relation != WORK_TAG_RELATION
                || &edge.parent != work
                || !endpoints.contains(&edge.child)
            {
                return None;
            }
            let change = if summary.created_item_ids.contains(&edge.child) {
                TagChange::Created
            } else if existing.remove(&edge.child) {
                TagChange::Updated
            } else {
                TagChange::LinkOnly
            };
            if tags.insert(edge.child.clone(), change).is_some() {
                return None;
            }
        }
        let created = &summary.created_item_ids;
        if existing.len() != 2
            || !existing.contains(work)
            || !existing.is_subset(endpoints)
            || !created.is_subset(&summary.touched_item_ids)
            || !created.iter().all(|id| tags.contains_key(id))
        {
            return None;
        }
        let binding = Self {
            work: work.clone(),
            artifact: existing.iter().find(|id| *id != work)?.clone(),
            file: endpoints
                .difference(existing)
                .find(|id| !tags.contains_key(*id))?
                .clone(),
            tags,
        };
        let valid = if binding.changes_tags() {
            binding.changed_tag_summary(summary)
        } else {
            binding.link_only_summary(summary)
        };
        valid.then_some(binding)
    }

    fn link_only_summary(&self, summary: &ItemChangeSummary) -> bool {
        let allowed = [
            CONFIRMED_PROPERTY,
            DATE_FACTS,
            PRESENTATION_FACTS,
            SOURCE_PROPERTY,
            SOURCE_KEY,
        ];
        if summary.untyped_titles
            || !summary
                .properties
                .iter()
                .all(|key| allowed.contains(&key.as_str()))
        {
            return false;
        }
        // A complete summary records every rename's ID and unions title
        // evidence across commits. Never infer no rename from one empty set.
        if !summary.title_item_ids.is_empty() || !summary.title_types.is_empty() {
            return self.only_artifact_renamed(summary);
        }
        if self.tags.len() == 1 {
            return true;
        }
        // Two link-only assertions can accompany a metadata refresh of the
        // same Work and Artifact. Both Tags and all bindings are verified at
        // the pin before refreshing the Work's full set of retained days.
        self.tags.len() == 2
            && summary.properties.len() == allowed.len()
            && summary.touched_types.len() == 3
            && [CATALOG_TYPE, WORK_TYPE, ARTIFACT_TYPE]
                .iter()
                .all(|ty| summary.touched_types.contains(*ty))
            && summary.membership_types.is_empty()
            && !summary.untyped_membership
            && !summary.removed_membership_types_unknown
            && summary.removed_membership_types.is_empty()
            && summary.file_item_ids.is_empty()
    }

    // Without new Tags, a rename must identify the retained Artifact
    // exactly. The caller excludes title filters and revisits all siblings.
    fn only_artifact_renamed(&self, summary: &ItemChangeSummary) -> bool {
        summary.title_item_ids.len() == 1
            && summary.title_item_ids.contains(&self.artifact)
            && summary.title_types.len() == 2
            && summary.title_types.contains(CATALOG_TYPE)
            && summary.title_types.contains(ARTIFACT_TYPE)
    }

    fn changes_tags(&self) -> bool {
        self.tags
            .values()
            .any(|change| *change != TagChange::LinkOnly)
    }

    fn changed_tag_summary(&self, summary: &ItemChangeSummary) -> bool {
        let exactly = |actual: &BTreeSet<String>, expected: &[&str]| {
            actual.len() == expected.len() && expected.iter().all(|name| actual.contains(*name))
        };
        if !exactly(
            &summary.touched_types,
            &[CATALOG_TYPE, TAG_TYPE, WORK_TYPE, ARTIFACT_TYPE],
        ) || summary.untyped_membership
            || summary.removed_membership_types_unknown
            || !summary.removed_membership_types.is_empty()
            || summary.untyped_titles
            || !summary.file_item_ids.is_empty()
        {
            return false;
        }
        if summary.created_item_ids.is_empty() {
            let required = [
                CONFIRMED_PROPERTY,
                DATE_FACTS,
                PRESENTATION_FACTS,
                PUBLICATION_PROVIDER,
                SOURCE_PROPERTY,
                SOURCE_KEY,
            ];
            // SOURCE_PROVIDER can regroup an entire creator branch. The plan
            // must also prove provider changes local to the retained days.
            let provider_changed = summary.properties.contains(SOURCE_PROVIDER);
            // Every tag in this existing-only batch must be an update.
            // Keep mixed batches conservative when no Tag was created.
            return self
                .tags
                .values()
                .all(|change| *change == TagChange::Updated)
                && !summary.lifecycle_membership
                && summary.membership_item_ids.is_empty()
                && summary.membership_types.is_empty()
                && ((summary.title_item_ids.is_empty() && summary.title_types.is_empty())
                    || self.only_artifact_renamed(summary))
                && summary.properties.len() == required.len() + usize::from(provider_changed)
                && required.iter().all(|key| summary.properties.contains(*key));
        }
        let created = &summary.created_item_ids;
        let titles = &summary.title_item_ids;
        // A reused link adds no title of its own. All its assertions
        // and the Tag role still need verification at the final pin.
        let valid_titles = if titles == created {
            exactly(&summary.title_types, &[CATALOG_TYPE, TAG_TYPE])
                && self
                    .tags
                    .values()
                    .all(|change| *change != TagChange::Updated)
        } else {
            let (renamed, role) = if self.tags.len() == created.len() {
                (&self.artifact, ARTIFACT_TYPE)
            } else {
                (&self.work, WORK_TYPE)
            };
            titles.len() == created.len() + 1
                && created.is_subset(titles)
                && titles.contains(renamed)
                && exactly(&summary.title_types, &[CATALOG_TYPE, TAG_TYPE, role])
        };
        valid_titles
            && summary.lifecycle_membership
            && &summary.membership_item_ids == created
            && exactly(&summary.membership_types, &[CATALOG_TYPE, TAG_TYPE])
            && exactly(
                &summary.properties,
                &[
                    CONFIRMED_PROPERTY,
                    DATE_FACTS,
                    EXTERNAL_ID_PROPERTY,
                    PRESENTATION_FACTS,
                    PUBLICATION_PROVIDER,
                    SOURCE_PROPERTY,
                    SOURCE_KEY,
                    SOURCE_PROVIDER,
                ],
            )
    }

    async fn verified(
        &self,
        tx: &DatabaseTransaction,
        space: &ItemSpaceKey,
        edges_read: &mut usize,
    ) -> ItemResult<bool> {
        let Some(file) = publication_item(tx, space, &self.file).await? else {
            return Ok(false);
        };
        if !has_only_role(&file, ItemContentKind::File, FILE_TYPE) {
            return Ok(false);
        }
        // added_edges deduplicates endpoint pairs. An existing Tag can have
        // several assertions from this or earlier batches even if untouched.
        // The date view ignores this relation. Charge every assertion to the
        // shared edge budget and reject a full page that could hide more.
        for (tag, change) in &self.tags {
            if !exclusive_publication_tag(tx, space, tag).await? {
                return Ok(false);
            }
            let limit = match change {
                TagChange::Created => 2,
                TagChange::Updated | TagChange::LinkOnly => MAX_ITEM_PAGE,
            }
            .min((MAX_CHANGE_SUMMARY_IDS + 1 - *edges_read) as u32);
            let edges = publication_edges_between(
                tx,
                space,
                &self.work,
                WORK_TAG_RELATION,
                tag,
                None,
                limit,
            )
            .await?;
            if edges.is_empty()
                || edges.len() == limit as usize
                || edges.iter().any(|edge| !edge.visible)
            {
                return Ok(false);
            }
            *edges_read += edges.len();
        }
        for (parent, relation, child) in [
            (&self.work, WORK_ARTIFACT_RELATION, &self.artifact),
            (&self.artifact, ARTIFACT_FILE_RELATION, &self.file),
        ] {
            let edges =
                publication_edges_between(tx, space, parent, relation, child, None, 2).await?;
            if edges.len() != 1 || !edges[0].visible {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl MemberChanges {
    // An explicit display unit takes precedence over the current Work parent.
    // A split window can put the tag and a display target edit on different
    // pages. Check every page's changed Works and Artifacts at the final pin,
    // including references on hidden edges and previously moved bindings.
    async fn display_referrers(
        &self,
        tx: &DatabaseTransaction,
        space: &ItemSpaceKey,
        remaining: usize,
    ) -> ItemResult<Option<BTreeSet<String>>> {
        use weft_storage::sea_orm::{
            ConnectionTrait,
            sea_query::{Expr, ExprTrait, JoinType, Query},
        };
        let Some(space_id) = space_exists_in(tx, space).await? else {
            return Ok(None);
        };
        let property = Query::select()
            .column("name_id")
            .from("weft_item_name")
            .and_where(Expr::col("space_id").eq(space_id))
            .and_where(Expr::col("name").eq(DISPLAY_UNIT_REF))
            .to_owned();
        // Leave unknown owners unmatched so the left join fails closed.
        // Item keys and edge keys share the same numeric range in EAV.
        const EDGE_OWNER_KIND: i64 = 1;
        let mut changed_tags = BTreeSet::new();
        if let Some(binding) = &self.tagged_binding {
            for (tag, change) in &binding.tags {
                if *change != TagChange::LinkOnly {
                    changed_tags.insert(validate_uuid_bytes(tag)?);
                }
            }
        }
        // The member limit already charges these IDs, including the endpoints
        // removed from a tagged binding after role verification.
        let mut targets = Vec::with_capacity(self.existing_items.len() + changed_tags.len());
        for id in &self.existing_items {
            targets.push(validate_uuid_bytes(id)?);
        }
        targets.extend(changed_tags.iter().cloned());
        let query = Query::select()
            .column(("e", "parent_id"))
            .column(("r", "target_id"))
            .from_as("weft_item_eav_ref", "r")
            .join_as(
                JoinType::LeftJoin,
                "weft_item_edge",
                "e",
                Expr::col(("e", "space_id"))
                    .equals(("r", "space_id"))
                    .and(Expr::col(("e", "local_id")).equals(("r", "owner_key")))
                    .and(Expr::col(("r", "owner_kind")).eq(EDGE_OWNER_KIND)),
            )
            .and_where(Expr::col(("r", "space_id")).eq(space_id))
            .and_where(Expr::col(("r", "property_id")).in_subquery(property))
            .and_where(Expr::col(("r", "target_id")).is_in(targets))
            .limit((remaining + 1) as u64)
            .to_owned();
        let rows = tx.query_all(&query).await?;
        if rows.len() > remaining {
            return Ok(None);
        }
        let mut referrers = BTreeSet::new();
        for row in rows {
            // A created Tag can resolve a dangling reference. An edited Tag
            // can change a display name. Reject both even on known siblings.
            if !changed_tags.is_empty()
                && changed_tags.contains(row.try_get::<Vec<u8>>("", "target_id")?.as_slice())
            {
                return Ok(None);
            }
            let Some(parent) = row.try_get::<Option<Vec<u8>>>("", "parent_id")? else {
                return Ok(None);
            };
            let Ok(id) = uuid::Uuid::from_slice(&parent) else {
                return Ok(None);
            };
            let id = id.to_string();
            if !self.members.contains(&id) {
                return Ok(None);
            }
            referrers.insert(id);
        }
        Ok(Some(referrers))
    }
}

/// Localize edits to existing `Work`, `Artifact`, and `trove:representation`
/// edges when no import day, media branch or selection filter changes (for example,
/// idempotent subscription re-sync updating display-only `trove:date_facts`,
/// `trove:presentation_facts`, `trove:source_key`, binding order, or unfiltered titles).
#[inline(never)]
pub(super) fn representation_metadata_changes(
    plan: &ViewPlan,
    footprint: &ViewFootprint,
    summary: &ItemChangeSummary,
) -> Option<MemberChanges> {
    if !summary.existing_edges_changed
        || (footprint.filters_titles && !summary.title_item_ids.is_empty())
        || summary.files_changed
        || !summary.untyped_item_ids.is_empty()
        || !summary.relations.contains(ARTIFACT_FILE_RELATION)
        || summary
            .relations
            .intersection(&footprint.relations)
            .any(|relation| relation != ARTIFACT_FILE_RELATION)
    {
        return None;
    }
    let mut existing: BTreeSet<_> = summary
        .touched_item_ids
        .difference(&summary.created_item_ids)
        .cloned()
        .collect();
    // The footprint check above excludes any view that reads the tag relation.
    let tagged_binding = if summary.created_item_ids.is_empty() && summary.added_edges.is_empty() {
        None
    } else {
        Some(TaggedBinding::from_summary(summary, &mut existing)?)
    };
    if let Some(binding) = &tagged_binding
        && binding.changes_tags()
    {
        // The summary cannot attribute provider edits to the Tag. A change
        // on an old Artifact can regroup its whole creator branch, which the
        // retained day and non-video subtree refresh must cover in full.
        if footprint.types.contains(CATALOG_TYPE)
            || footprint.types.contains(TAG_TYPE)
            || binding
                .tags
                .keys()
                .any(|tag| footprint.item_ids.contains(tag))
            || !plan.import_day_provider_is_local()
            || summary
                .properties
                .intersection(&footprint.structural_properties)
                .any(|key| key != SOURCE_PROVIDER)
        {
            return None;
        }
    } else if summary.lifecycle_membership
        || !summary.membership_item_ids.is_empty()
        || summary
            .touched_types
            .iter()
            .any(|kind| !matches!(kind.as_str(), ARTIFACT_TYPE | CATALOG_TYPE | WORK_TYPE))
        || !summary
            .properties
            .is_disjoint(&footprint.structural_properties)
    {
        return None;
    }
    let mut members = summary.edge_endpoint_ids.clone();
    members.extend(existing.iter().cloned());
    Some(MemberChanges {
        members,
        owners: BTreeSet::new(),
        existing_items: existing,
        existing_titled: BTreeSet::new(),
        reused_tags: BTreeSet::new(),
        tagged_binding,
        claimed_files: BTreeSet::new(),
        created_item_ids: BTreeSet::new(),
        representation_metadata: true,
        strict_work_children: false,
        allow_empty_result: false,
    })
}

pub(super) fn publication_changes(
    footprint: &ViewFootprint,
    summary: &ItemChangeSummary,
) -> Option<MemberChanges> {
    if summary.existing_edges_changed || summary.files_changed {
        return None;
    }
    let mut added_bound_files = BTreeSet::new();
    let mut new_works = BTreeSet::new();
    let mut owners = BTreeSet::new();
    let mut members = BTreeSet::new();
    for edge in &summary.added_edges {
        let artifact = match edge.relation.as_str() {
            WORK_ARTIFACT_RELATION => {
                if summary.created_item_ids.contains(&edge.parent) {
                    new_works.insert(&edge.parent);
                }
                &edge.child
            }
            ARTIFACT_FILE_RELATION => {
                if summary.created_item_ids.contains(&edge.parent) {
                    added_bound_files.insert(edge.child.clone());
                }
                &edge.parent
            }
            AUTHORED_RELATION => {
                owners.insert(edge.child.clone());
                continue;
            }
            relation if !footprint.relations.contains(relation) => continue,
            _ => return None,
        };
        if !summary.created_item_ids.contains(artifact) {
            return None;
        }
        members.insert(artifact.clone());
    }
    let existing: BTreeSet<_> = summary
        .touched_item_ids
        .difference(&summary.created_item_ids)
        .cloned()
        .collect();
    let claimed_files: BTreeSet<_> = existing.intersection(&added_bound_files).cloned().collect();
    let existing_works: BTreeSet<_> = existing.difference(&claimed_files).cloned().collect();
    if !existing_works.is_disjoint(&summary.membership_item_ids) {
        return None;
    }
    if !claimed_files.is_disjoint(&summary.title_item_ids) {
        return None;
    }
    let existing_titled: BTreeSet<_> = existing_works
        .intersection(&summary.title_item_ids)
        .cloned()
        .collect();
    // A new Work may enrich a tag already present in the catalog. Only the
    // exact targets of its new tag edges qualify for the retained role check.
    let reused_tags = summary
        .added_edges
        .iter()
        .filter(|edge| {
            edge.relation == WORK_TAG_RELATION
                && new_works.contains(&edge.parent)
                && existing_works.contains(&edge.child)
        })
        .map(|edge| edge.child.clone())
        .collect();
    if members.is_empty() {
        // Pure metadata enrichment on existing Works (e.g. updating published_ms/date_facts)
        // without creating items or edges can still be localized to those Works' Artifacts.
        // Pure author edits (including author renames) bypass this path and flow to author_changes.
        if !summary.created_item_ids.is_empty()
            || !summary.added_edges.is_empty()
            || existing_works.is_empty()
            || !existing_titled.is_empty()
            || !summary.touched_types.contains(WORK_TYPE)
        {
            return None;
        }
    } else if owners.is_empty() && existing_works.is_empty() && claimed_files.is_empty() {
        return None;
    }
    Some(MemberChanges {
        members,
        owners,
        existing_items: existing_works,
        existing_titled,
        reused_tags,
        tagged_binding: None,
        claimed_files,
        created_item_ids: summary.created_item_ids.clone(),
        representation_metadata: false,
        strict_work_children: true,
        allow_empty_result: true,
    })
}

pub(super) type MemberCache = BTreeMap<String, Item>;

#[inline(never)]
pub(super) fn read<'a>(
    store: &'a Store,
    space: &'a ItemSpaceKey,
    version: &'a ItemReadVersion,
    changes: MemberChanges,
    cache: Option<&'a mut MemberCache>,
) -> BoxedItemFuture<'a, Option<Vec<ItemProperties>>> {
    Box::pin(async move {
        let tx = store.item_query_snapshot().await?;
        let result = Box::pin(read_at(&tx, space, version, changes, cache)).await;
        tx.rollback().await?;
        result
    })
}

#[inline(never)]
async fn read_at(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    mut changes: MemberChanges,
    mut cache: Option<&mut MemberCache>,
) -> ItemResult<Option<Vec<ItemProperties>>> {
    let state = Store::item_state_in_transaction(tx, space).await?;
    if ItemReadVersion::from(&state) != *version {
        return Err(ItemError::StaleVersion);
    }
    for id in &changes.existing_items {
        if changes.reused_tags.contains(id) {
            if changes.existing_titled.contains(id)
                || !Box::pin(exclusive_publication_tag(tx, space, id)).await?
            {
                return Ok(None);
            }
        } else if Box::pin(exclusive_work(tx, space, id)).await? {
            changes.owners.insert(id.clone());
        } else if changes.representation_metadata
            && Box::pin(exclusive_artifact(tx, space, id)).await?
        {
            continue;
        } else if !changes.representation_metadata
            && !changes.existing_titled.contains(id)
            && Box::pin(exclusive_pure_author(tx, space, id)).await?
        {
            // Pure author metadata enrichment (e.g. aliases/source_url) during work
            // publication with unchanged title and membership cannot affect existing
            // date-type entries.
            continue;
        } else {
            return Ok(None);
        }
    }
    for id in &changes.claimed_files {
        if !exclusive_claimed_file(tx, space, id, &changes.created_item_ids).await? {
            return Ok(None);
        }
    }
    let ids = &mut changes.members;
    let mut member_limit = MAX_CHANGE_SUMMARY_IDS;
    let mut edges_read = 0;
    if let Some(binding) = &changes.tagged_binding {
        // Both non-Tag rows passed the exclusive Work/Artifact checks above.
        // A tag may originate on any catalog item, so require this exact owner.
        if !changes.owners.contains(&binding.work)
            || changes.owners.contains(&binding.artifact)
            || !Box::pin(binding.verified(tx, space, &mut edges_read)).await?
        {
            return Ok(None);
        }
        // Still charge these endpoints to the ID budget. If a retained Work
        // edge also names one as a child, it must pass the Artifact check.
        for id in binding.tags.keys().chain([&binding.work, &binding.file]) {
            ids.remove(id);
            member_limit -= 1;
        }
    }
    if ids.len() > member_limit || edges_read > MAX_CHANGE_SUMMARY_IDS {
        return Ok(None);
    }
    for owner in &changes.owners {
        // A Work hidden as its last binding is removed can disappear from all
        // ordinary graph queries. Retained edges prove every potentially
        // affected sibling at the version of the visibility change.
        let mut after = None;
        loop {
            let limit = MAX_ITEM_PAGE.min((MAX_CHANGE_SUMMARY_IDS + 1 - edges_read) as u32);
            let page = publication_edges_from(
                tx,
                space,
                owner,
                WORK_ARTIFACT_RELATION,
                after.as_deref(),
                limit,
            )
            .await?;
            edges_read += page.len();
            if edges_read > MAX_CHANGE_SUMMARY_IDS {
                return Ok(None);
            }
            after = page.last().map(|edge| edge.id.clone());
            let more = page.len() == limit as usize;
            ids.extend(page.into_iter().map(|edge| edge.child));
            if ids.len() > member_limit {
                return Ok(None);
            }
            if !more {
                break;
            }
        }
    }
    let referrers = if changes.representation_metadata && !changes.existing_items.is_empty() {
        let remaining = MAX_CHANGE_SUMMARY_IDS - edges_read;
        let Some(referrers) = Box::pin(changes.display_referrers(tx, space, remaining)).await?
        else {
            return Ok(None);
        };
        referrers
    } else {
        BTreeSet::new()
    };
    let mut members = Vec::new();
    for id in changes.members {
        // Untagged summaries include File and Work endpoints as well. Only
        // an Artifact whose day we actually retain can cover a reference.
        let require_artifact = changes.tagged_binding.is_some() || referrers.contains(&id);
        // Keep at most one summary's worth of rows. Neither membership
        // nor strict_work_children is a property of a cached row.
        let item = if let Some(row) = cache.as_ref().and_then(|rows| rows.get(&id)) {
            row.clone()
        } else {
            let Some(item) = publication_item(tx, space, &id).await? else {
                return Ok(None);
            };
            if let Some(rows) = cache.as_deref_mut()
                && rows.len() < MAX_CHANGE_SUMMARY_IDS
            {
                rows.insert(id, item.clone());
            }
            item
        };
        if require_artifact && !has_only_role(&item, ItemContentKind::Metadata, ARTIFACT_TYPE) {
            return Ok(None);
        }
        if item.summary.types.iter().any(|kind| kind == ARTIFACT_TYPE) {
            members.push(item.properties);
        } else if changes.strict_work_children && item.summary.alive {
            return Ok(None);
        }
    }
    Ok(Some(members))
}

fn has_only_role(item: &Item, kind: ItemContentKind, role: &str) -> bool {
    item.summary.kind == kind
        && item.summary.types.iter().any(|ty| ty == role)
        && item
            .summary
            .types
            .iter()
            .all(|ty| ty == role || ty == CATALOG_TYPE)
}

async fn exclusive_work(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    id: &str,
) -> ItemResult<bool> {
    let Some(item) = publication_item(tx, space, id).await? else {
        return Ok(false);
    };
    // A changed unit or File could have moved between old and new positions.
    // An edited Work may only contribute through its outgoing member edges.
    if !has_only_role(&item, ItemContentKind::Metadata, WORK_TYPE) {
        return Ok(false);
    }
    for relation in [WORK_ARTIFACT_RELATION, ARTIFACT_FILE_RELATION] {
        if !publication_edges_to(tx, space, id, relation, None, 1)
            .await?
            .is_empty()
        {
            return Ok(false);
        }
    }
    // Date-type creator grouping follows `trove:authored` edges without
    // filtering target item type, so a Work with any retained outgoing
    // `trove:authored` edge can affect another Work's creator folder.
    if !publication_edges_from(tx, space, id, AUTHORED_RELATION, None, 1)
        .await?
        .is_empty()
    {
        return Ok(false);
    }
    Ok(true)
}

async fn exclusive_artifact(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    id: &str,
) -> ItemResult<bool> {
    let Some(item) = publication_item(tx, space, id).await? else {
        return Ok(false);
    };
    if !has_only_role(&item, ItemContentKind::Metadata, ARTIFACT_TYPE) {
        return Ok(false);
    }
    for relation in [WORK_ARTIFACT_RELATION, AUTHORED_RELATION] {
        if !publication_edges_from(tx, space, id, relation, None, 1)
            .await?
            .is_empty()
        {
            return Ok(false);
        }
    }
    if !publication_edges_to(tx, space, id, ARTIFACT_FILE_RELATION, None, 1)
        .await?
        .is_empty()
    {
        return Ok(false);
    }
    Ok(true)
}

async fn exclusive_publication_tag(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    id: &str,
) -> ItemResult<bool> {
    let Some(item) = publication_item(tx, space, id).await? else {
        return Ok(false);
    };
    if !item.summary.alive
        || !has_only_role(&item, ItemContentKind::Metadata, TAG_TYPE)
        || !publication_edges_from(tx, space, id, AUTHORED_RELATION, None, 1)
            .await?
            .is_empty()
    {
        return Ok(false);
    }
    no_placement_or_incoming_author_edges(tx, space, id).await
}

/// Prove that an existing item is strictly a live `trove:author` metadata node
/// without any work/artifact/file/source-location role or non-author structural edges.
async fn exclusive_pure_author(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    id: &str,
) -> ItemResult<bool> {
    let Some(item) = publication_item(tx, space, id).await? else {
        return Ok(false);
    };
    if !item.summary.alive
        || item.summary.kind != ItemContentKind::Metadata
        || !item.summary.types.iter().any(|kind| kind == AUTHOR_TYPE)
        || item.summary.types.iter().any(|kind| {
            matches!(
                kind.as_str(),
                WORK_TYPE | ARTIFACT_TYPE | FILE_TYPE | SOURCE_LOCATION_TYPE
            )
        })
    {
        return Ok(false);
    }
    no_placement_or_incoming_author_edges(tx, space, id).await
}

// Include hidden assertions. Probe each structural role directly so the cost
// does not grow with the number of Works sharing a popular tag or author.
async fn no_placement_or_incoming_author_edges(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    id: &str,
) -> ItemResult<bool> {
    for relation in [
        WORK_ARTIFACT_RELATION,
        ARTIFACT_FILE_RELATION,
        LOCATED_AT_RELATION,
        IN_COLLECTION_RELATION,
    ] {
        if !publication_edges_from(tx, space, id, relation, None, 1)
            .await?
            .is_empty()
            || !publication_edges_to(tx, space, id, relation, None, 1)
                .await?
                .is_empty()
        {
            return Ok(false);
        }
    }
    if !publication_edges_to(tx, space, id, AUTHORED_RELATION, None, 1)
        .await?
        .is_empty()
    {
        return Ok(false);
    }
    Ok(true)
}

fn predicate_requires_type(predicate: &weft_core::items::ItemPredicate, required: &str) -> bool {
    match predicate {
        weft_core::items::ItemPredicate::Filter { filter } => {
            filter.types.len() == 1 && filter.types[0] == required
        }
        weft_core::items::ItemPredicate::And { predicates } => predicates
            .iter()
            .any(|inner| predicate_requires_type(inner, required)),
        _ => false,
    }
}

/// Prove that every pre-existing touched item in `summary` is either a previously
/// unbound `File` claimed by newly created Artifacts in this exact commit, or (when
/// the native query strictly requires `trove:work` and this commit creates items) an
/// existing pure `trove:author` metadata node whose membership and title did not
/// change, so zero existing selected units had their provider/path/date edited.
pub(super) async fn only_claimed_files(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    plan: &ViewPlan,
    summary: &ItemChangeSummary,
) -> ItemResult<bool> {
    if summary.existing_edges_changed || summary.files_changed {
        return Ok(false);
    }
    // Every structural edge added in this commit must only attach newly created
    // Works/Artifacts/Locations (never re-homing a pre-existing Work into a new
    // creator/collection/location bucket without caller-provided `old_ownership`).
    for edge in &summary.added_edges {
        let safe = match edge.relation.as_str() {
            AUTHORED_RELATION => summary.created_item_ids.contains(&edge.child),
            WORK_ARTIFACT_RELATION | IN_COLLECTION_RELATION | LOCATED_AT_RELATION => {
                summary.created_item_ids.contains(&edge.parent)
                    && summary.created_item_ids.contains(&edge.child)
            }
            ARTIFACT_FILE_RELATION => summary.created_item_ids.contains(&edge.parent),
            _ => true,
        };
        if !safe {
            return Ok(false);
        }
    }
    let existing: Vec<String> = summary
        .touched_item_ids
        .difference(&summary.created_item_ids)
        .cloned()
        .collect();
    if existing.is_empty() || existing.len() > MAX_CHANGE_SUMMARY_IDS {
        return Ok(false);
    }
    if existing
        .iter()
        .any(|id| summary.title_item_ids.contains(id))
    {
        return Ok(false);
    }
    let allow_pure_author = !summary.created_item_ids.is_empty()
        && predicate_requires_type(&plan.matching.query.predicate, WORK_TYPE);
    let tx = store.item_query_snapshot().await?;
    let result = async {
        let state = Store::item_state_in_transaction(&tx, space).await?;
        if ItemReadVersion::from(&state) != *version {
            return Err(ItemError::StaleVersion);
        }
        for id in &existing {
            if exclusive_claimed_file(&tx, space, id, &summary.created_item_ids).await? {
                continue;
            }
            if allow_pure_author
                && !summary.membership_item_ids.contains(id)
                && exclusive_pure_author(&tx, space, id).await?
            {
                continue;
            }
            return Ok(false);
        }
        Ok(true)
    }
    .await;
    tx.rollback().await?;
    result
}

/// Prove that an existing `File` item modified during `project_metadata` (adding
/// `trove:catalog`/`trove:file` types and its claim key) was previously unbound
/// and is only referenced by Artifacts created in the very same commit.
async fn exclusive_claimed_file(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    id: &str,
    created_item_ids: &BTreeSet<String>,
) -> ItemResult<bool> {
    let Some(item) = publication_item(tx, space, id).await? else {
        return Ok(false);
    };
    if item.summary.kind != ItemContentKind::File
        || item
            .summary
            .types
            .iter()
            .any(|kind| !matches!(kind.as_str(), CATALOG_TYPE | FILE_TYPE))
    {
        return Ok(false);
    }
    for relation in [
        WORK_ARTIFACT_RELATION,
        ARTIFACT_FILE_RELATION,
        LOCATED_AT_RELATION,
        AUTHORED_RELATION,
        IN_COLLECTION_RELATION,
    ] {
        if !publication_edges_from(tx, space, id, relation, None, 1)
            .await?
            .is_empty()
        {
            return Ok(false);
        }
    }
    for relation in [WORK_ARTIFACT_RELATION, LOCATED_AT_RELATION] {
        if !publication_edges_to(tx, space, id, relation, None, 1)
            .await?
            .is_empty()
        {
            return Ok(false);
        }
    }
    let mut after = None;
    let mut edges_read = 0usize;
    loop {
        let limit = MAX_ITEM_PAGE.min((MAX_CHANGE_SUMMARY_IDS + 1 - edges_read) as u32);
        let page = publication_edges_to(
            tx,
            space,
            id,
            ARTIFACT_FILE_RELATION,
            after.as_deref(),
            limit,
        )
        .await?;
        edges_read += page.len();
        if edges_read > MAX_CHANGE_SUMMARY_IDS {
            return Ok(false);
        }
        after = page.last().map(|edge| edge.id.clone());
        let more = page.len() == limit as usize;
        if page
            .iter()
            .any(|edge| !created_item_ids.contains(&edge.parent))
        {
            return Ok(false);
        }
        if !more {
            break;
        }
    }
    Ok(true)
}

/// Detect pure edits to existing `trove:author` items (for example, renaming a
/// creator or pre-v21 subscription bindings whose legacy change summary lacked
/// `lifecycle_membership: false`) without edge, file, or view-property edits.
pub(super) fn author_changes(
    footprint: &ViewFootprint,
    summary: &ItemChangeSummary,
) -> Option<BTreeSet<String>> {
    if summary.existing_edges_changed
        || !summary.added_edges.is_empty()
        || !summary.relations.is_empty()
        || summary.files_changed
        || !summary.created_item_ids.is_empty()
        || !summary.untyped_item_ids.is_empty()
        || !summary.properties.is_disjoint(&footprint.properties)
        || summary.touched_item_ids.is_empty()
        || summary.touched_item_ids.len() > MAX_CHANGE_SUMMARY_IDS
        || !summary
            .membership_item_ids
            .is_subset(&summary.touched_item_ids)
    {
        return None;
    }
    let touches_non_author_role = |types: &BTreeSet<String>| {
        types.iter().any(|kind| {
            matches!(
                kind.as_str(),
                WORK_TYPE | ARTIFACT_TYPE | FILE_TYPE | SOURCE_LOCATION_TYPE
            )
        })
    };
    if touches_non_author_role(&summary.touched_types)
        || touches_non_author_role(&summary.membership_types)
    {
        return None;
    }
    Some(summary.touched_item_ids.clone())
}

/// Resolve the exact `date-type` day/branch partitions affected by edits to
/// existing `trove:author` items. Returns `Ok(None)` (fail-closed to `Full`)
/// if any touched item is dead, lacks `trove:author`, carries another structural
/// role/edge, or exceeds bounded traversal caps.
#[inline(never)]
pub(super) fn read_author_partitions<'a>(
    store: &'a Store,
    space: &'a ItemSpaceKey,
    version: &'a ItemReadVersion,
    plan: &'a ViewPlan,
    authors: BTreeSet<String>,
) -> BoxedItemFuture<'a, Option<ImportDayPartitions>> {
    Box::pin(async move {
        let Some(base) = plan.retained_import_day_partitions(&[]) else {
            return Ok(None);
        };
        let tx = store.item_query_snapshot().await?;
        let result =
            read_author_partitions_at(&tx, space, version, plan, base.direction, authors).await;
        tx.rollback().await?;
        result
    })
}

async fn read_author_partitions_at(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    plan: &ViewPlan,
    direction: ItemSortDirection,
    authors: BTreeSet<String>,
) -> ItemResult<Option<ImportDayPartitions>> {
    let state = Store::item_state_in_transaction(tx, space).await?;
    if ItemReadVersion::from(&state) != *version {
        return Err(ItemError::StaleVersion);
    }
    let mut works = BTreeSet::new();
    let mut authored_edges_read = 0usize;
    for author_id in &authors {
        if !exclusive_pure_author(tx, space, author_id).await? {
            return Ok(None);
        }
        let mut after = None;
        loop {
            let remaining = MAX_AUTHOR_RETAINED_WORKS + 1 - authored_edges_read;
            let limit = MAX_ITEM_PAGE.min(remaining as u32);
            let page = publication_edges_from(
                tx,
                space,
                author_id,
                AUTHORED_RELATION,
                after.as_deref(),
                limit,
            )
            .await?;
            authored_edges_read += page.len();
            if authored_edges_read > MAX_AUTHOR_RETAINED_WORKS {
                return Ok(None);
            }
            after = page.last().map(|edge| edge.id.clone());
            let more = page.len() == limit as usize;
            for edge in page {
                works.insert(edge.child);
            }
            if !more {
                break;
            }
        }
    }

    let mut artifacts = BTreeSet::new();
    let mut artifact_edges_read = 0usize;
    for work_id in &works {
        let mut after = None;
        loop {
            let remaining = MAX_AUTHOR_RETAINED_ARTIFACTS + 1 - artifact_edges_read;
            let limit = MAX_ITEM_PAGE.min(remaining as u32);
            let page = publication_edges_from(
                tx,
                space,
                work_id,
                WORK_ARTIFACT_RELATION,
                after.as_deref(),
                limit,
            )
            .await?;
            artifact_edges_read += page.len();
            if artifact_edges_read > MAX_AUTHOR_RETAINED_ARTIFACTS {
                return Ok(None);
            }
            after = page.last().map(|edge| edge.id.clone());
            let more = page.len() == limit as usize;
            for edge in page {
                artifacts.insert(edge.child);
            }
            if !more {
                break;
            }
        }
    }

    let mut days = BTreeMap::<String, ViewEntry>::new();
    let mut subtrees = BTreeMap::<Vec<u8>, DirectoryKey>::new();
    for artifact_id in artifacts {
        let Some(item) = publication_item(tx, space, &artifact_id).await? else {
            return Ok(None);
        };
        if !item.summary.alive {
            continue;
        }
        if !item.summary.types.iter().any(|kind| kind == ARTIFACT_TYPE) {
            return Ok(None);
        }
        let Some(part) =
            plan.retained_import_day_partitions(std::slice::from_ref(&item.properties))
        else {
            return Ok(None);
        };
        for day in part.days {
            days.entry(day.name.clone()).or_insert(day);
        }
        for subtree in part.subtrees {
            let Ok(encoded) = serde_json::to_vec(&subtree) else {
                return Ok(None);
            };
            subtrees.entry(encoded).or_insert(subtree);
        }
    }
    Ok(Some(ImportDayPartitions {
        direction,
        days: days.into_values().collect(),
        subtrees: subtrees.into_values().collect(),
    }))
}

#[cfg(test)]
impl Namespace {
    pub(in crate::mount::derived) async fn summary_requires_full_for_test(
        &self,
        plan: ViewPlan,
        target: DerivedInputVersion,
        summary: ItemChangeSummary,
    ) -> bool {
        let footprint = ViewFootprint::of(&plan, &plan.root).unwrap();
        let decision = self
            .read_refresh(None, move |store| {
                Box::pin(async move {
                    scope(
                        store, &target, None, &plan, &plan.root, &footprint, &summary,
                    )
                    .await
                })
            })
            .await
            .unwrap();
        matches!(decision, Scope::Full(_))
    }
}
