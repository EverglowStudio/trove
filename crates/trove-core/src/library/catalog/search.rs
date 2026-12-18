//! Search the public Catalog fields in the current Library scope.

mod index;
mod projection;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod rpc;
mod text;

use super::{
    ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, Catalog, FILE_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
    facts::{
        IS_PREFERRED, MEDIA_KIND, MEDIA_ROLE, PAGE_ORDINAL, PRESENTATION_FACTS, PresentationFacts,
        RATING100, VARIANT_KEY,
    },
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use weft_core::{ConnectError, ErrorCode, items::*, service::Owner};
use weft_storage::Store;

pub use projection::ALIASES_PROPERTY;
use projection::Document;
#[cfg(not(target_arch = "wasm32"))]
pub use rpc::{READINESS_PATH, SEARCH_PATH, SearchService};
use text::{LiteralQuery, QueryText};

const HIT_BATCH: usize = 64;
const MAX_CURSOR_BYTES: usize = 1024;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchRequest {
    pub text: String,
    pub scope: ItemQueryScope,
    #[serde(default)]
    pub predicate: ItemPredicate,
    #[serde(default)]
    pub after: String,
    pub limit: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchKind {
    Work,
    Person,
    PublicIdentity,
    Tag,
    File,
    Directory,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchField {
    PublicIdentifier,
    Title,
    Alias,
    FileName,
    RelativePath,
    Author,
    Tag,
    Summary,
}

/// Ordered from strongest to weakest, before the field and stable Item identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchMatch {
    Identifier,
    Exact,
    Original,
    Pinyin,
    Initials,
    Typo,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchHit {
    pub item_id: String,
    pub kind: SearchKind,
    pub title: String,
    pub field: SearchField,
    pub matched_as: SearchMatch,
    pub snippet: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchPage {
    pub version: ItemReadVersion,
    pub total: u64,
    pub hits: Vec<SearchHit>,
    pub next: Option<String>,
}

/// Point-in-time synchronization status comparing the live Item graph watermark,
/// replicated `trove:work_body` sync readiness/cursor, and local `trove_search`
/// watermark so hosts and verification tools can track convergence distinctly.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchReadiness {
    pub space: ItemSpaceKey,
    pub graph_version: ItemReadVersion,
    pub graph_pending: u32,
    pub body_cursor: ItemBodyChangeCursor,
    pub body_sync: ItemBodySyncReadiness,
    pub search_version: Option<ItemReadVersion>,
    pub search_body_cursor: Option<ItemBodyChangeCursor>,
    pub search_incarnation: Option<String>,
    pub index_caught_up: bool,
    pub building: bool,
}

impl SearchReadiness {
    /// True when the graph has no pending batches, every alive `trove:work_body`
    /// is selected and `Ready` with zero pending body batches, and the local
    /// search index has caught up to both the graph and body watermarks.
    pub fn is_fully_ready(&self) -> bool {
        self.index_caught_up && self.body_sync.is_ready()
    }
}

/// Result of one bounded search warmup / incremental catch-up step.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchWarmupStep {
    pub version: ItemReadVersion,
    pub body_cursor: Option<ItemBodyChangeCursor>,
    pub incarnation: String,
    pub ready: bool,
    pub progressed: bool,
}

/// One ordered playable media member of a resolved `SearchKind::Work` hit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkMediaMember {
    pub artifact_id: String,
    pub artifact_title: String,
    pub binding_id: String,
    pub file_id: String,
    pub file: ItemFile,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_ordinal: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_preferred: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant_key: Option<String>,
}

/// Live visible Work binding attached to a resolved `SearchKind::File` hit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkFileBinding {
    pub work_id: String,
    pub work_title: String,
    pub artifact_id: String,
    pub artifact_title: String,
    pub binding_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rating100: Option<i64>,
}

/// Typed, version-checked target resolved from a `SearchHit`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResolvedSearchHit {
    Directory {
        item_id: String,
        title: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        path_hint: Option<String>,
        read_version: ItemReadVersion,
    },
    Work {
        work_id: String,
        title: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rating100: Option<i64>,
        members: Vec<WorkMediaMember>,
        read_version: ItemReadVersion,
    },
    File {
        file_id: String,
        title: String,
        file: ItemFile,
        /// All live visible Work bindings (empty => orphan/isolated file, >1 => disambiguate).
        work_bindings: Vec<WorkFileBinding>,
        /// True when `work_bindings` is empty: previewable within scope, NOT rateable.
        isolated: bool,
        read_version: ItemReadVersion,
    },
    Entity {
        item_id: String,
        entity_kind: SearchKind,
        title: String,
        read_version: ItemReadVersion,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Rank {
    summary: bool,
    matched_as: SearchMatch,
    field: SearchField,
    id: String,
}

impl Rank {
    fn priority(matched_as: SearchMatch, field: SearchField) -> i32 {
        let matches = SearchMatch::Typo as i32 + 1;
        let fields = SearchField::Summary as i32 + 1;
        (i32::from(field == SearchField::Summary) * matches + matched_as as i32) * fields
            + field as i32
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    binding: String,
    version: ItemReadVersion,
    body_cursor: Option<ItemBodyChangeCursor>,
    rank: Rank,
}

#[derive(Clone, Copy)]
struct DirectoryScope<'a> {
    root: &'a str,
    depth: ItemQueryDepth,
}

struct SearchEvidence<'a> {
    items: BTreeSet<String>,
    directory: Option<DirectoryScope<'a>>,
    name_parents: Option<BTreeSet<String>>,
}

fn cursor_error() -> ConnectError {
    ConnectError::invalid_argument("invalid catalog search cursor")
}

fn validate(request: &SearchRequest) -> Result<QueryText, ConnectError> {
    if !(1..=MAX_ITEM_PAGE).contains(&request.limit)
        || request.after.len() > MAX_CURSOR_BYTES
        || !matches!(
            request.scope,
            ItemQueryScope::All | ItemQueryScope::Reachable { .. }
        )
    {
        return Err(ConnectError::invalid_argument(
            "invalid catalog search page",
        ));
    }
    // Validate the predicate tree and scope with the same limits as Catalog queries.
    ItemQueryPageRequest {
        query: ItemQuery {
            scope: request.scope.clone(),
            predicate: request.predicate.clone(),
            order: Vec::new(),
        },
        after: String::new(),
        limit: request.limit,
        paths: Vec::new(),
    }
    .validate()
    .map_err(item_error)?;
    QueryText::new(&request.text)
}

/// Provision the derived layout on the existing PostgreSQL database during
/// offline migration. Native and browser SQLite provision on first use.
pub async fn provision_search_index(store: &Store) -> Result<(), ConnectError> {
    index::provision(store).await
}

/// Check the existing derived tables at strict host startup without writing DDL.
#[cfg(not(target_arch = "wasm32"))]
pub async fn validate_search_index(store: &Store) -> Result<(), ConnectError> {
    index::validate_layout(store).await
}

/// Inspect graph watermark, `trove:work_body` sync readiness/watermark, and local
/// search index watermark inside an existing `Store` without writing DDL.
pub async fn search_readiness_in_store(
    store: &Store,
    space: &ItemSpaceKey,
) -> Result<SearchReadiness, ConnectError> {
    index::readiness(store, space).await
}

/// Inspect graph watermark, `trove:work_body` sync readiness/watermark, and local
/// search index watermark through a storage `Owner` without writing DDL.
pub async fn search_readiness(
    owner: &Owner,
    space: ItemSpaceKey,
) -> Result<SearchReadiness, ConnectError> {
    owner
        .storage(move |store| Box::pin(async move { index::readiness(store, &space).await }))
        .await
}

/// Execute at most one bounded search index warmup or incremental catch-up step
/// directly against a `Store`.
pub async fn step_search_warmup_in_store(
    store: &Store,
    space: &ItemSpaceKey,
) -> Result<SearchWarmupStep, ConnectError> {
    let (state, progressed) = index::synchronize_step(store, space, false).await?;
    let ready = state.ready();
    let incarnation = state.rebuild_id().to_owned();
    Ok(SearchWarmupStep {
        ready,
        version: state.version,
        body_cursor: state.body_cursor,
        incarnation,
        progressed,
    })
}

/// Execute at most one bounded search index warmup or incremental catch-up step
/// through a storage `Owner`, releasing the owner immediately afterwards so
/// background warmup tasks can yield cleanly between turns.
pub async fn step_search_warmup(
    owner: &Owner,
    space: ItemSpaceKey,
) -> Result<SearchWarmupStep, ConnectError> {
    owner
        .storage(move |store| {
            Box::pin(async move { step_search_warmup_in_store(store, &space).await })
        })
        .await
}

/// Repeatedly advance bounded search warmup steps, yielding between turns so
/// concurrent writers and mount operations are not starved, until the index is
/// ready or `max_steps` is reached.
pub async fn warm_search_until_ready(
    owner: &Owner,
    space: ItemSpaceKey,
    max_steps: Option<usize>,
) -> Result<SearchWarmupStep, ConnectError> {
    let mut steps = 0usize;
    let mut restarts = 0usize;
    let mut previous_incarnation: Option<String> = None;
    loop {
        let step = step_search_warmup(owner, space.clone()).await?;
        steps += 1;
        if step.ready || max_steps.is_some_and(|limit| steps >= limit) {
            return Ok(step);
        }
        if previous_incarnation
            .as_deref()
            .is_some_and(|id| id != step.incarnation)
        {
            restarts += 1;
            if restarts == 3 {
                return Err(item_error(ItemError::StaleVersion));
            }
        }
        previous_incarnation = Some(step.incarnation);
        #[cfg(not(target_arch = "wasm32"))]
        tokio::task::yield_now().await;
    }
}

pub(super) fn item_error(error: ItemError) -> ConnectError {
    match error {
        ItemError::InvalidKey | ItemError::InvalidPage | ItemError::InvalidVersion => {
            ConnectError::invalid_argument(error.to_string())
        }
        ItemError::StaleVersion => ConnectError::aborted("catalog changed; restart search"),
        ItemError::NotFound => ConnectError::not_found("catalog search space not found"),
        ItemError::Capacity => ConnectError::resource_exhausted(error.to_string()),
        ItemError::RebuildRequired | ItemError::PropertyNotIndexed { .. } => {
            ConnectError::failed_precondition(error.to_string())
        }
        _ => ConnectError::internal("catalog search storage failed"),
    }
}

impl Catalog<'_> {
    /// Return unique, ranked Items in the current caller's scope. Continuations
    /// belong to that exact query and one committed Item version.
    pub async fn search(&self, request: SearchRequest) -> Result<SearchPage, ConnectError> {
        if let Some(owner) = &self.library.search_owner {
            return search(owner, self.library.space(), request).await;
        }
        #[cfg(not(target_arch = "wasm32"))]
        return rpc::search(&self.library.client, self.library.space(), request).await;
        #[cfg(target_arch = "wasm32")]
        Err(ConnectError::unimplemented(
            "catalog search requires a search-enabled library",
        ))
    }

    /// Rebuild the local, disposable index from the current Item projection.
    pub async fn rebuild_search(&self) -> Result<ItemReadVersion, ConnectError> {
        let owner = self.library.search_owner.as_ref().ok_or_else(|| {
            ConnectError::failed_precondition("catalog search rebuild requires the local owner")
        })?;
        Ok(prepare(owner, &self.library.space(), true).await?.version)
    }

    /// Inspect graph watermark, `trove:work_body` sync readiness, and local search
    /// watermark without blocking or triggering index rebuild work.
    ///
    /// Uses the local Owner directly when present, and calls the `CatalogSearch/Readiness`
    /// Connect RPC over UDS or remote transport otherwise.
    pub async fn search_readiness(&self) -> Result<SearchReadiness, ConnectError> {
        if let Some(owner) = &self.library.search_owner {
            return search_readiness(owner, self.library.space()).await;
        }
        #[cfg(not(target_arch = "wasm32"))]
        return rpc::readiness(&self.library.client, self.library.space()).await;
        #[cfg(target_arch = "wasm32")]
        Err(ConnectError::unimplemented(
            "catalog search readiness requires a search-enabled library",
        ))
    }

    /// Resolve a `SearchHit` into its live visible Directory, Work content sequence,
    /// or File + Work bindings, validating optional `read_version` against the live graph.
    pub async fn resolve_search_hit(
        &self,
        hit: &SearchHit,
        read_version: Option<&ItemReadVersion>,
    ) -> Result<ResolvedSearchHit, ConnectError> {
        self.resolve_search_hit_checked(hit, &ItemQueryScope::All, read_version, None)
            .await
    }

    /// Resolve a `SearchHit` within an explicit authorization `scope`, checking optional
    /// `read_version` and optional `expected_file` (hash + size) so deleted, revoked, or
    /// replaced hits can never silently open another file.
    pub async fn resolve_search_hit_checked(
        &self,
        hit: &SearchHit,
        scope: &ItemQueryScope,
        read_version: Option<&ItemReadVersion>,
        expected_file: Option<&ItemFile>,
    ) -> Result<ResolvedSearchHit, ConnectError> {
        let current_version = ItemReadVersion::from(&self.library.state().await?);
        if let Some(expected) = read_version
            && *expected != current_version
        {
            return Err(ConnectError::aborted(
                "catalog version changed since search hit; re-run search",
            ));
        }

        // Verify authorization & visibility inside `scope` at `current_version`.
        let allowed = crate::library::views::engine::batch::filter_ids_in_scope(
            self.library,
            scope,
            std::slice::from_ref(&hit.item_id),
            &current_version,
        )
        .await?;
        if !allowed.contains(&hit.item_id) {
            return Err(ConnectError::not_found(
                "search hit item is not accessible in current scope",
            ));
        }

        let item = self.library.get(hit.item_id.clone()).await?;
        if !item.summary.alive {
            return Err(ConnectError::not_found("search hit item was removed"));
        }

        let resolved = match hit.kind {
            SearchKind::Directory => {
                if item.summary.kind != ItemContentKind::Metadata {
                    return Err(ConnectError::failed_precondition(
                        "search hit is no longer a directory",
                    ));
                }
                let path_hint = self
                    .resolve_directory_path_hint(&item, scope, &current_version)
                    .await?;
                ResolvedSearchHit::Directory {
                    item_id: item.summary.id,
                    title: item.summary.title,
                    path_hint,
                    read_version: current_version.clone(),
                }
            }
            SearchKind::Work => {
                if !item.summary.types.iter().any(|t| t == WORK_TYPE) {
                    return Err(ConnectError::failed_precondition(
                        "search hit is no longer a work",
                    ));
                }
                let rating100 = item.properties.get(RATING100).and_then(Value::as_i64);
                let members = self
                    .resolve_work_media_members(&item.summary.id, scope, &current_version)
                    .await?;
                ResolvedSearchHit::Work {
                    work_id: item.summary.id,
                    title: item.summary.title,
                    rating100,
                    members,
                    read_version: current_version.clone(),
                }
            }
            SearchKind::File => {
                if item.summary.kind != ItemContentKind::File {
                    return Err(ConnectError::failed_precondition(
                        "search hit is no longer a file",
                    ));
                }
                let file = item.summary.file.clone().ok_or_else(|| {
                    ConnectError::failed_precondition("search hit file payload is missing")
                })?;
                if let Some(exp) = expected_file
                    && (file.hash != exp.hash || file.size != exp.size)
                {
                    return Err(ConnectError::aborted(
                        "file content hash or size changed since search hit",
                    ));
                }
                let work_bindings = self
                    .resolve_file_work_bindings(&item.summary.id, scope, &current_version)
                    .await?;
                let isolated = work_bindings.is_empty();
                ResolvedSearchHit::File {
                    file_id: item.summary.id,
                    title: item.summary.title,
                    file,
                    work_bindings,
                    isolated,
                    read_version: current_version.clone(),
                }
            }
            SearchKind::Person | SearchKind::PublicIdentity | SearchKind::Tag => {
                ResolvedSearchHit::Entity {
                    item_id: item.summary.id,
                    entity_kind: hit.kind,
                    title: item.summary.title,
                    read_version: current_version.clone(),
                }
            }
        };

        let final_version = ItemReadVersion::from(&self.library.state().await?);
        if final_version != current_version {
            return Err(ConnectError::aborted(
                "catalog version changed during search hit resolution",
            ));
        }
        Ok(resolved)
    }

    async fn resolve_directory_path_hint(
        &self,
        item: &Item,
        scope: &ItemQueryScope,
        read_version: &ItemReadVersion,
    ) -> Result<Option<String>, ConnectError> {
        let mut segments = vec![item.summary.title.clone()];
        let mut current = item.summary.id.clone();
        let mut visited = BTreeSet::from([current.clone()]);

        for _ in 0..64 {
            let parents = self
                .library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::Parents {
                            child: current.clone(),
                            relation: DIRECTORY_RELATION.into(),
                        },
                        predicate: ItemPredicate::default(),
                        order: Vec::new(),
                    },
                    String::new(),
                    16,
                )
                .await?;
            let mut next_parent: Option<(String, String, Option<String>)> = None;
            for entry in parents.entries {
                if !entry.item.alive {
                    continue;
                }
                let Some(edge) = entry.edge else {
                    continue;
                };
                if !edge.alive || !edge.visible || visited.contains(&entry.item.id) {
                    continue;
                }
                if !self
                    .id_visible_in_scope(&entry.item.id, scope, read_version)
                    .await?
                {
                    continue;
                }
                let edge_name = (!edge.name.is_empty()).then_some(edge.name);
                next_parent = Some((entry.item.id, entry.item.title, edge_name));
                break;
            }
            let Some((parent_id, parent_title, edge_name)) = next_parent else {
                break;
            };
            if let Some(name) = edge_name
                && let Some(last) = segments.last_mut()
            {
                *last = name;
            }
            visited.insert(parent_id.clone());
            segments.push(parent_title);
            current = parent_id;
        }

        segments.reverse();
        let non_empty: Vec<String> = segments
            .into_iter()
            .filter(|s| !s.is_empty())
            .collect();
        Ok((!non_empty.is_empty()).then(|| non_empty.join("/")))
    }

    async fn resolve_work_media_members(
        &self,
        work_id: &str,
        scope: &ItemQueryScope,
        read_version: &ItemReadVersion,
    ) -> Result<Vec<WorkMediaMember>, ConnectError> {
        use crate::library::views::engine::batch;

        let art_map = batch::fetch_assertions_batched(
            self.library,
            &[work_id.to_owned()],
            WORK_ARTIFACT_RELATION,
            ItemRelationDirection::Outgoing,
            Some(ARTIFACT_TYPE),
            Vec::new(),
            read_version,
        )
        .await?;
        let Some(art_rows) = art_map.get(work_id) else {
            return Ok(Vec::new());
        };
        let mut artifact_ids = Vec::new();
        let mut artifact_titles = BTreeMap::new();
        for row in art_rows {
            if self
                .id_visible_in_scope(&row.item.id, scope, read_version)
                .await?
            {
                artifact_ids.push(row.item.id.clone());
                artifact_titles.insert(row.item.id.clone(), row.item.title.clone());
            }
        }
        artifact_ids.sort();
        artifact_ids.dedup();
        if artifact_ids.is_empty() {
            return Ok(Vec::new());
        }

        let art_props = batch::fetch_item_properties_batched(
            self.library,
            &artifact_ids,
            &[MEDIA_KIND, MEDIA_ROLE, PAGE_ORDINAL, PRESENTATION_FACTS],
            read_version,
        )
        .await?;
        let rep_map = batch::fetch_assertions_batched(
            self.library,
            &artifact_ids,
            ARTIFACT_FILE_RELATION,
            ItemRelationDirection::Outgoing,
            Some(FILE_TYPE),
            Vec::new(),
            read_version,
        )
        .await?;

        let mut members = Vec::new();
        for art_id in artifact_ids {
            let Some(file_rows) = rep_map.get(&art_id) else {
                continue;
            };
            let a_props = art_props.get(&art_id);
            let mut candidates: Vec<(u8, u8, String, WorkMediaMember)> = Vec::new();
            for row in file_rows {
                if row.item.kind != ItemContentKind::File {
                    continue;
                }
                let Some(item_file) = row.item.file.clone() else {
                    continue;
                };
                if !self
                    .id_visible_in_scope(&row.item.id, scope, read_version)
                    .await?
                {
                    continue;
                }
                let is_preferred = row
                    .edge
                    .properties
                    .get(IS_PREFERRED)
                    .and_then(Value::as_bool);
                let variant_key = row
                    .edge
                    .properties
                    .get(VARIANT_KEY)
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let media_role = row
                    .edge
                    .properties
                    .get(MEDIA_ROLE)
                    .and_then(Value::as_str)
                    .or_else(|| a_props.and_then(|p| p.get(MEDIA_ROLE)).and_then(Value::as_str))
                    .map(str::to_owned);
                let media_kind = a_props
                    .and_then(|p| p.get(MEDIA_KIND))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let page_ordinal = a_props
                    .and_then(|p| p.get(PAGE_ORDINAL))
                    .and_then(Value::as_i64);
                let original_name = row
                    .edge
                    .properties
                    .get(PRESENTATION_FACTS)
                    .or_else(|| a_props.and_then(|p| p.get(PRESENTATION_FACTS)))
                    .and_then(|v| serde_json::from_value::<PresentationFacts>(v.clone()).ok())
                    .and_then(|p| p.original_name);

                let pref_rank = match is_preferred {
                    Some(true) => 0,
                    None => 1,
                    Some(false) => 2,
                };
                let role_rank = match media_role.as_deref() {
                    Some("primary" | "attachment" | "ugoira") | None => 0,
                    Some("cover") => 1,
                    _ => 2,
                };
                candidates.push((
                    pref_rank,
                    role_rank,
                    row.edge.id.clone(),
                    WorkMediaMember {
                        artifact_id: art_id.clone(),
                        artifact_title: artifact_titles.get(&art_id).cloned().unwrap_or_default(),
                        binding_id: row.edge.id.clone(),
                        file_id: row.item.id.clone(),
                        file: item_file,
                        media_kind,
                        media_role,
                        page_ordinal,
                        original_name,
                        is_preferred,
                        variant_key,
                    },
                ));
            }
            if let Some((_, _, _, best)) = candidates
                .into_iter()
                .min_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)))
            {
                members.push(best);
            }
        }
        members.sort_by(|a, b| {
            let role_group = |role: Option<&str>| match role {
                Some("cover") => 1u8,
                _ => 0u8,
            };
            (
                role_group(a.media_role.as_deref()),
                a.page_ordinal.is_none(),
                a.page_ordinal.unwrap_or(i64::MAX),
                a.artifact_id.as_str(),
            )
                .cmp(&(
                    role_group(b.media_role.as_deref()),
                    b.page_ordinal.is_none(),
                    b.page_ordinal.unwrap_or(i64::MAX),
                    b.artifact_id.as_str(),
                ))
        });
        Ok(members)
    }

    async fn resolve_file_work_bindings(
        &self,
        file_id: &str,
        scope: &ItemQueryScope,
        read_version: &ItemReadVersion,
    ) -> Result<Vec<WorkFileBinding>, ConnectError> {
        use crate::library::views::engine::batch;

        let rep_map = batch::fetch_assertions_batched(
            self.library,
            &[file_id.to_owned()],
            ARTIFACT_FILE_RELATION,
            ItemRelationDirection::Incoming,
            Some(ARTIFACT_TYPE),
            Vec::new(),
            read_version,
        )
        .await?;
        let Some(rep_rows) = rep_map.get(file_id) else {
            return Ok(Vec::new());
        };
        let mut artifact_ids = Vec::new();
        for row in rep_rows {
            if self
                .id_visible_in_scope(&row.item.id, scope, read_version)
                .await?
            {
                artifact_ids.push(row.item.id.clone());
            }
        }
        artifact_ids.sort();
        artifact_ids.dedup();
        if artifact_ids.is_empty() {
            return Ok(Vec::new());
        }

        let work_map = batch::fetch_assertions_batched(
            self.library,
            &artifact_ids,
            WORK_ARTIFACT_RELATION,
            ItemRelationDirection::Incoming,
            Some(WORK_TYPE),
            Vec::new(),
            read_version,
        )
        .await?;
        let mut work_ids = BTreeSet::new();
        for rows in work_map.values() {
            for row in rows {
                if self
                    .id_visible_in_scope(&row.item.id, scope, read_version)
                    .await?
                {
                    work_ids.insert(row.item.id.clone());
                }
            }
        }
        let work_id_list: Vec<String> = work_ids.iter().cloned().collect();
        let work_props = batch::fetch_item_properties_batched(
            self.library,
            &work_id_list,
            &[RATING100],
            read_version,
        )
        .await?;

        let mut bindings = Vec::new();
        let mut seen = BTreeSet::new();
        for rep in rep_rows {
            let art_id = &rep.item.id;
            let Some(works) = work_map.get(art_id) else {
                continue;
            };
            let media_role = rep
                .edge
                .properties
                .get(MEDIA_ROLE)
                .and_then(Value::as_str)
                .map(str::to_owned);
            for w in works {
                if !work_ids.contains(&w.item.id) {
                    continue;
                }
                if !seen.insert((w.item.id.clone(), art_id.clone(), rep.edge.id.clone())) {
                    continue;
                }
                let rating100 = work_props
                    .get(&w.item.id)
                    .and_then(|p| p.get(RATING100))
                    .and_then(Value::as_i64);
                bindings.push(WorkFileBinding {
                    work_id: w.item.id.clone(),
                    work_title: w.item.title.clone(),
                    artifact_id: art_id.clone(),
                    artifact_title: rep.item.title.clone(),
                    binding_id: rep.edge.id.clone(),
                    media_role: media_role.clone(),
                    rating100,
                });
            }
        }
        bindings.sort_by(|a, b| {
            (a.work_id.as_str(), a.artifact_id.as_str(), a.binding_id.as_str()).cmp(&(
                b.work_id.as_str(),
                b.artifact_id.as_str(),
                b.binding_id.as_str(),
            ))
        });
        Ok(bindings)
    }

    async fn id_visible_in_scope(
        &self,
        item_id: &str,
        scope: &ItemQueryScope,
        read_version: &ItemReadVersion,
    ) -> Result<bool, ConnectError> {
        if *scope == ItemQueryScope::All {
            return Ok(true);
        }
        let allowed = crate::library::views::engine::batch::filter_ids_in_scope(
            self.library,
            scope,
            &[item_id.to_owned()],
            read_version,
        )
        .await?;
        Ok(allowed.contains(item_id))
    }

    /// Execute at most one bounded search warmup / incremental catch-up step
    /// against the local search owner.
    pub async fn step_search_warmup(&self) -> Result<SearchWarmupStep, ConnectError> {
        let owner = self.library.search_owner.as_ref().ok_or_else(|| {
            ConnectError::failed_precondition("catalog search warmup requires the local owner")
        })?;
        step_search_warmup(owner, self.library.space()).await
    }

    /// Warm the local search index in bounded yielding steps until caught up.
    pub async fn warm_search(&self) -> Result<SearchWarmupStep, ConnectError> {
        let owner = self.library.search_owner.as_ref().ok_or_else(|| {
            ConnectError::failed_precondition("catalog search warmup requires the local owner")
        })?;
        warm_search_until_ready(owner, self.library.space(), None).await
    }

    /// Serve a search query immediately when the local index already matches the
    /// current graph and body watermarks, or return `Ok(None)` without blocking
    /// foreground callers on a cold rebuild or pending catch-up.
    pub async fn search_if_ready(
        &self,
        request: SearchRequest,
    ) -> Result<Option<SearchPage>, ConnectError> {
        let owner = self.library.search_owner.as_ref().ok_or_else(|| {
            ConnectError::failed_precondition(
                "non-blocking catalog search requires the local owner",
            )
        })?;
        let query = validate(&request)?;
        let space = self.library.space();
        owner
            .storage(move |store| {
                Box::pin(async move {
                    let Some(state) = index::ready_current_state(store, &space).await? else {
                        return Ok(None);
                    };
                    page(store, &space, state, request, &query).await.map(Some)
                })
            })
            .await
    }
}

async fn search(
    owner: &Owner,
    space: ItemSpaceKey,
    request: SearchRequest,
) -> Result<SearchPage, ConnectError> {
    let query = validate(&request)?;
    for _ in 0..3 {
        let (space, request, query) = (space.clone(), request.clone(), query.clone());
        let first_page = request.after.is_empty();
        let result = async {
            let state = prepare(owner, &space, false).await?;
            owner
                .storage(move |store| {
                    Box::pin(async move { page(store, &space, state, request, &query).await })
                })
                .await
        }
        .await;
        if !first_page
            || result
                .as_ref()
                .err()
                .is_none_or(|error| error.code != ErrorCode::Aborted)
        {
            return result;
        }
    }
    Err(ConnectError::aborted("catalog changed; restart search"))
}

async fn prepare(
    owner: &Owner,
    space: &ItemSpaceKey,
    mut force: bool,
) -> Result<index::State, ConnectError> {
    let mut restarts = 0;
    let mut previous = None;
    loop {
        let space = space.clone();
        let state = owner
            .storage(move |store| {
                Box::pin(async move { index::synchronize(store, &space, force).await })
            })
            .await?;
        if state.ready() {
            return Ok(state);
        }
        if previous.as_ref().is_some_and(|id| id != state.rebuild_id()) {
            restarts += 1;
            if restarts == 3 {
                return Err(item_error(ItemError::StaleVersion));
            }
        }
        previous = Some(state.rebuild_id().to_owned());
        force = false;
    }
}

async fn allowed(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    scope: ItemQueryScope,
    predicate: ItemPredicate,
    ids: Vec<String>,
) -> Result<BTreeSet<String>, ConnectError> {
    let mut found = BTreeSet::new();
    for batch in ids.chunks(HIT_BATCH) {
        let query = ItemQuery {
            scope: scope.clone(),
            predicate: ItemPredicate::And {
                predicates: vec![
                    ItemPredicate::Ids {
                        ids: batch.to_vec(),
                    },
                    predicate.clone(),
                ],
            },
            order: Vec::new(),
        };
        let rows = store
            .item_query_checked(space, version, &query, "", HIT_BATCH as u32)
            .await
            .map_err(item_error)?;
        found.extend(rows.entries.into_iter().map(|row| row.item.id));
    }
    Ok(found)
}

async fn page(
    store: &Store,
    space: &ItemSpaceKey,
    state: index::State,
    request: SearchRequest,
    query: &QueryText,
) -> Result<SearchPage, ConnectError> {
    let version = state.version.clone();
    let binding = blake3::hash(
        &serde_json::to_vec(&(
            index::FORMAT,
            space,
            &request.scope,
            &request.predicate,
            &request.text,
        ))
        .map_err(|_| cursor_error())?,
    )
    .to_hex()
    .to_string();
    let after = if request.after.is_empty() {
        None
    } else {
        let cursor: Cursor = serde_json::from_slice(
            &URL_SAFE_NO_PAD
                .decode(&request.after)
                .map_err(|_| cursor_error())?,
        )
        .map_err(|_| cursor_error())?;
        if cursor.binding != binding {
            return Err(cursor_error());
        }
        if cursor.version != version || cursor.body_cursor != state.body_cursor {
            return Err(item_error(ItemError::StaleVersion));
        }
        Some(cursor.rank)
    };
    if version.epoch.is_empty() {
        return Ok(SearchPage {
            version,
            total: 0,
            hits: Vec::new(),
            next: None,
        });
    }

    let constrained = !matches!(request.scope, ItemQueryScope::All)
        || request.predicate != ItemPredicate::default();
    let mut keys = query.keys();
    if !constrained
        && let Some(alternate) = query.alternate_keys()
        && index::posting_cost(store, space, alternate.difference(&keys)).await?
            < index::posting_cost(store, space, keys.difference(&alternate)).await?
    {
        keys = alternate;
    }
    let authorized = if constrained {
        let scope = ItemQuery {
            scope: request.scope.clone(),
            predicate: request.predicate.clone(),
            order: Vec::new(),
        };
        let rows = store
            .item_query_checked(space, &version, &scope, "", HIT_BATCH as u32)
            .await
            .map_err(item_error)?;
        (!rows.has_more).then(|| rows.entries.into_iter().map(|row| row.item.id).collect())
    } else {
        None
    };
    let mut found = BTreeMap::new();
    let mut total = 0;
    let limit = request.limit as usize;
    let mut counted_literal = None;
    if !constrained && let Some(literal) = query.literal() {
        let term = literal.term();
        // The ready generation is built from the live All selection at this
        // exact Item revision. The ranked rows count that same selection.
        // Scopes that can hide Items or evidence still use graph admission.
        let first =
            index::literal_page(store, space, &state, term, after.as_ref(), limit + 1).await?;
        total = first.count;
        let admitted = allowed(
            store,
            space,
            &version,
            request.scope.clone(),
            request.predicate.clone(),
            first
                .documents
                .iter()
                .map(|(doc, _)| doc.item_id.clone())
                .collect(),
        )
        .await?;
        for (document, priority) in first.documents {
            if !admitted.contains(&document.item_id) {
                return Err(item_error(ItemError::StaleVersion));
            }
            let (rank, hit) = match_document(store, space, &document, query, None)
                .await?
                .filter(|(rank, _)| Rank::priority(rank.matched_as, rank.field) == priority)
                .ok_or_else(|| ConnectError::internal("catalog literal rank is inconsistent"))?;
            found.insert(rank, hit);
        }
        match literal {
            LiteralQuery::Han(_) => keys.clear(),
            LiteralQuery::Latin(_) if total > 0 => {
                counted_literal = Some(term);
                if total >= HIT_BATCH as u64 {
                    index::remove_covered_keys(store, space, &mut keys, term, total).await?;
                }
            }
            LiteralQuery::Latin(_) => {}
        }
    }
    let mut last = String::new();
    // Check every candidate batch before counting or taking the top page.
    loop {
        let documents = index::candidates(
            store,
            space,
            &state,
            &keys,
            authorized.as_ref(),
            counted_literal,
            &last,
        )
        .await?;
        if documents.is_empty() {
            break;
        }
        last.clone_from(
            &documents
                .last()
                .expect("candidate batch is nonempty")
                .item_id,
        );
        let admitted = if let Some(ids) = &authorized {
            ids.clone()
        } else {
            allowed(
                store,
                space,
                &version,
                request.scope.clone(),
                request.predicate.clone(),
                documents.iter().map(|doc| doc.item_id.clone()).collect(),
            )
            .await?
        };
        let evidence = evidence(
            store,
            space,
            &version,
            &request.scope,
            &documents,
            &admitted,
        )
        .await?;
        for document in documents
            .iter()
            .filter(|doc| admitted.contains(&doc.item_id))
        {
            if let Some((rank, hit)) =
                match_document(store, space, document, query, evidence.as_ref()).await?
            {
                total += 1;
                if after.as_ref().is_none_or(|after| &rank > after) {
                    found.insert(rank, hit);
                    if found.len() > limit + 1 {
                        found.pop_last();
                    }
                }
            }
        }
    }
    let mut next = None;
    if found.len() > limit {
        found.pop_last();
        let cursor = Cursor {
            binding,
            version: version.clone(),
            body_cursor: state.body_cursor.clone(),
            rank: found
                .last_key_value()
                .expect("nonempty page retains a continuation")
                .0
                .clone(),
        };
        next =
            Some(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&cursor).map_err(|_| cursor_error())?));
    }
    if index::version(store, space).await? != version
        || index::state(store, space).await?.as_ref() != Some(&state)
    {
        return Err(item_error(ItemError::StaleVersion));
    }
    Ok(SearchPage {
        version,
        total,
        hits: found.into_values().collect(),
        next,
    })
}

async fn match_document(
    store: &Store,
    space: &ItemSpaceKey,
    document: &projection::Document,
    query: &QueryText,
    evidence: Option<&SearchEvidence<'_>>,
) -> Result<Option<(Rank, SearchHit)>, ConnectError> {
    let mut best = document.hit(query, evidence);
    // Any non-Summary field or exact Summary hit already outranks or ties `work_body`.
    let needs_body = !document.body_items.is_empty()
        && match &best {
            None => true,
            Some((rank, _)) => rank.summary && rank.matched_as > SearchMatch::Exact,
        };
    if !needs_body {
        return Ok(best);
    }
    for body_id in &document.body_items {
        let key = ItemBodyKey {
            space: space.clone(),
            item_id: body_id.clone(),
        };
        match store.item_body_get(&key).await {
            Ok(snapshot) => {
                if snapshot.state.availability == ItemBodyAvailability::Ready
                    && let Some(text) = snapshot.text
                    && let Some(candidate) = document.hit_body_text(&text, query, evidence)
                {
                    let replace = match &best {
                        None => true,
                        Some((cur_rank, cur_hit)) => {
                            candidate.0 < *cur_rank
                                || (candidate.0 == *cur_rank
                                    && candidate.1.snippet < cur_hit.snippet)
                        }
                    };
                    if replace {
                        best = Some(candidate);
                    }
                }
            }
            Err(ItemError::NotFound | ItemError::BodyNotReady) => {}
            Err(error) => return Err(item_error(error)),
        }
    }
    Ok(best)
}

async fn evidence<'a>(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    scope: &'a ItemQueryScope,
    documents: &[Document],
    admitted: &BTreeSet<String>,
) -> Result<Option<SearchEvidence<'a>>, ConnectError> {
    let ItemQueryScope::Reachable {
        root,
        relation,
        direction,
        depth,
        ..
    } = scope
    else {
        return Ok(None);
    };
    let documents = || {
        documents
            .iter()
            .filter(|doc| admitted.contains(&doc.item_id))
    };
    let ids: BTreeSet<_> = documents()
        .flat_map(Document::dependencies)
        .cloned()
        .collect();
    let reachable = |depth| ItemQueryScope::Reachable {
        root: root.clone(),
        relation: relation.clone(),
        direction: *direction,
        depth,
        include_self: true,
    };
    let visible = allowed(
        store,
        space,
        version,
        reachable(*depth),
        ItemPredicate::default(),
        ids.into_iter().collect(),
    )
    .await?;
    let directory = (relation == DIRECTORY_RELATION
        && *direction == ItemRelationDirection::Outgoing)
        .then_some(DirectoryScope {
            root,
            depth: *depth,
        });
    let name_parents = if let Some(DirectoryScope {
        depth: ItemQueryDepth::UpTo { hops },
        ..
    }) = directory
    {
        // A placement at the boundary needs one more hop than its parent.
        let parents = documents()
            .flat_map(Document::directory_name_parents)
            .filter(|id| visible.contains(*id))
            .cloned()
            .collect::<BTreeSet<_>>();
        Some(if let Some(hops) = hops.checked_sub(1) {
            allowed(
                store,
                space,
                version,
                reachable(ItemQueryDepth::UpTo { hops }),
                ItemPredicate::default(),
                parents.into_iter().collect(),
            )
            .await?
        } else {
            BTreeSet::new()
        })
    } else {
        None
    };
    Ok(Some(SearchEvidence {
        items: visible,
        directory,
        name_parents,
    }))
}
