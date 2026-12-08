//! Search the public Catalog fields in the current Library scope.

mod index;
mod projection;
#[cfg(not(target_arch = "wasm32"))]
mod rpc;
mod text;

use super::Catalog;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::{ConnectError, ErrorCode, items::*, service::Owner};
use weft_storage::Store;

pub use projection::ALIASES_PROPERTY;
use projection::Document;
#[cfg(not(target_arch = "wasm32"))]
pub use rpc::SearchService;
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
    pub async fn search_readiness(&self) -> Result<SearchReadiness, ConnectError> {
        let owner = self.library.search_owner.as_ref().ok_or_else(|| {
            ConnectError::failed_precondition("catalog search readiness requires the local owner")
        })?;
        search_readiness(owner, self.library.space()).await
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
