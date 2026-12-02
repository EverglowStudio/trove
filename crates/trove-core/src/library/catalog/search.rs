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
use text::QueryText;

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

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Rank {
    summary: bool,
    matched_as: SearchMatch,
    field: SearchField,
    id: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    binding: String,
    version: ItemReadVersion,
    rank: Rank,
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
        let space = self.library.space();
        owner
            .storage(move |store| {
                Box::pin(async move { Ok(index::synchronize(store, &space, true).await?.version) })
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
        let result = owner
            .storage(move |store| {
                Box::pin(async move {
                    let state = index::synchronize(store, &space, false).await?;
                    page(store, &space, state, request, &query).await
                })
            })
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
        &serde_json::to_vec(&(space, &request.scope, &request.predicate, &request.text))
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
        if cursor.version != version {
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

    let keys = query.keys();
    let mut found = BTreeMap::new();
    let mut total = 0;
    let mut last = String::new();
    let limit = request.limit as usize;
    // Check every candidate batch before counting or taking the top page.
    loop {
        let documents = index::candidates(store, space, &state, &keys, &last, HIT_BATCH).await?;
        if documents.is_empty() {
            break;
        }
        last.clone_from(
            &documents
                .last()
                .expect("candidate batch is nonempty")
                .item_id,
        );
        let admitted = allowed(
            store,
            space,
            &version,
            request.scope.clone(),
            request.predicate.clone(),
            documents.iter().map(|doc| doc.item_id.clone()).collect(),
        )
        .await?;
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
            if let Some((rank, hit)) = document.hit(query, evidence.as_ref()) {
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

async fn evidence(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    scope: &ItemQueryScope,
    documents: &[Document],
    admitted: &BTreeSet<String>,
) -> Result<Option<BTreeSet<String>>, ConnectError> {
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
    let ids: BTreeSet<_> = documents
        .iter()
        .filter(|doc| admitted.contains(&doc.item_id))
        .flat_map(Document::dependencies)
        .cloned()
        .collect();
    let visible = allowed(
        store,
        space,
        version,
        ItemQueryScope::Reachable {
            root: root.clone(),
            relation: relation.clone(),
            direction: *direction,
            depth: *depth,
            include_self: true,
        },
        ItemPredicate::default(),
        ids.into_iter().collect(),
    )
    .await?;
    Ok(Some(visible))
}
