//! Deterministic offline [`FixtureMetadataLookup`] backend for zero-network
//! CI, unit, and E2E enrichment contract tests.
//!
//! Packs responses using `trove_integration_sdk::pack_lookup_response` so byte
//! budgets, `truncated = true`, and `next_query_index` continuation loops behave
//! identically to live out-of-process plugins.

use super::{
    fetch::{
        MetadataLookupBackend, MetadataLookupInvocation, MetadataLookupProviderInfo,
        MetadataLookupResult,
    },
    store::AuthScopeKey,
};
use crate::{Error, Result};
use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
};
use trove_integration_protocol::{
    MetadataCandidate, MetadataLookupEntry, MetadataLookupKey, MetadataLookupStatus,
    NormalizedMetadataPatch,
};

/// Canonical matching key used to register deterministic fixture lookup entries.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct FixtureLookupKey {
    pub provider_id: String,
    /// Optional auth scope matcher (`None` matches any auth scope; `Some("anon")` or
    /// `Some("acct:...")` matches only that exact auth scope!).
    pub auth_scope: Option<String>,
    pub lookup_key: String,
}

/// Registered fixture response entry.
#[derive(Clone, Debug)]
pub struct FixtureLookupEntry {
    pub status: MetadataLookupStatus,
    pub candidates: Vec<MetadataCandidate>,
    pub retry_after_ms: Option<u64>,
    pub auth_required: bool,
    pub diagnostic: Option<String>,
}

/// Recorded invocation observed by [`FixtureMetadataLookup`] for test assertions.
#[derive(Clone, Debug)]
pub struct RecordedLookupCall {
    pub workspace_id: String,
    pub provider_id: String,
    pub auth_scope: AuthScopeKey,
    pub query_ids: Vec<String>,
    pub lookup_keys: Vec<String>,
    pub requested_fields: Vec<Vec<String>>,
    pub max_response_bytes: u32,
}

#[derive(Default)]
struct FixtureState {
    providers: BTreeMap<String, MetadataLookupProviderInfo>,
    entries: BTreeMap<FixtureLookupKey, FixtureLookupEntry>,
    calls: Vec<RecordedLookupCall>,
    /// Optional artificial override for `max_response_bytes` during response packing
    /// (clamped to protocol bounds) to force `truncated` / `next_query_index` pagination.
    response_byte_cap_override: Option<u32>,
}

/// Thread-safe deterministic offline `MetadataLookupBackend` stub.
#[derive(Clone, Default)]
pub struct FixtureMetadataLookup {
    state: Arc<Mutex<FixtureState>>,
}

impl FixtureMetadataLookup {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_provider(&self, info: MetadataLookupProviderInfo) {
        let mut state = self.state.lock().expect("fixture lock");
        state.providers.insert(info.provider_id.clone(), info);
    }

    /// Force response packing to use a tighter byte cap (e.g. `MIN_METADATA_RESPONSE_BYTES`)
    /// so multi-query batches exercise `truncated = true` + `next_query_index` continuation.
    pub fn set_response_byte_cap_override(&self, cap: Option<u32>) {
        let mut state = self.state.lock().expect("fixture lock");
        state.response_byte_cap_override = cap;
    }

    /// Register a deterministic response for `(provider_id, auth_scope, lookup_key)`.
    ///
    /// `lookup_key` uses [`canonical_lookup_key_string`] format (matching `MetadataLookupKey`).
    pub fn insert_response(
        &self,
        provider_id: impl Into<String>,
        auth_scope: Option<AuthScopeKey>,
        key: &MetadataLookupKey,
        entry: FixtureLookupEntry,
    ) -> Result<()> {
        let scope_str = match auth_scope {
            Some(scope) => Some(scope.canonical_string()?),
            None => None,
        };
        let canonical = canonical_lookup_key_string(key)?;
        let mut state = self.state.lock().expect("fixture lock");
        state.entries.insert(
            FixtureLookupKey {
                provider_id: provider_id.into(),
                auth_scope: scope_str,
                lookup_key: canonical,
            },
            entry,
        );
        Ok(())
    }

    pub fn recorded_calls(&self) -> Vec<RecordedLookupCall> {
        self.state.lock().expect("fixture lock").calls.clone()
    }

    pub fn clear_recorded_calls(&self) {
        self.state.lock().expect("fixture lock").calls.clear();
    }
}

/// Deterministic canonical string representation of a `MetadataLookupKey` shared
/// across fetch-cache keying and fixture matching.
pub fn canonical_lookup_key_string(key: &MetadataLookupKey) -> Result<String> {
    serde_json::to_string(key).map_err(|_| Error::Schema)
}

fn filter_patch_for_requested_fields(
    patch: &NormalizedMetadataPatch,
    requested: &[String],
) -> NormalizedMetadataPatch {
    if requested.is_empty() || requested.iter().any(|f| f == "*") {
        return patch.clone();
    }
    let has = |field: &str| requested.iter().any(|f| f == field);
    NormalizedMetadataPatch {
        title: has("title").then(|| patch.title.clone()).flatten(),
        aliases: if has("aliases") {
            patch.aliases.clone()
        } else {
            Vec::new()
        },
        summary: has("summary").then(|| patch.summary.clone()).flatten(),
        body_text: if has("body") || has("body_text") {
            patch.body_text.clone()
        } else {
            None
        },
        body_format: if has("body_format") || has("body") || has("body_text") {
            patch.body_format.clone()
        } else {
            None
        },
        published_ms: if has("published_at") || has("published_ms") {
            patch.published_ms
        } else {
            None
        },
        published_day: if has("published_at") || has("published_day") {
            patch.published_day.clone()
        } else {
            None
        },
        source_url: has("source_url")
            .then(|| patch.source_url.clone())
            .flatten(),
        content_rating: has("content_rating")
            .then(|| patch.content_rating.clone())
            .flatten(),
        is_ai_generated: has("is_ai_generated")
            .then_some(patch.is_ai_generated)
            .flatten(),
        width: has("width").then_some(patch.width).flatten(),
        height: has("height").then_some(patch.height).flatten(),
        duration_ms: has("duration_ms").then_some(patch.duration_ms).flatten(),
        authors: if has("authors") {
            patch.authors.clone()
        } else {
            Vec::new()
        },
        tags: if has("tags") {
            patch.tags.clone()
        } else {
            Vec::new()
        },
        collections: if has("collections") || has("collection") {
            patch.collections.clone()
        } else {
            Vec::new()
        },
        ext: if has("ext") || requested.iter().any(|f| f.starts_with("ext.")) {
            patch.ext.clone()
        } else {
            None
        },
    }
}

impl MetadataLookupBackend for FixtureMetadataLookup {
    fn list_providers(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<MetadataLookupProviderInfo>>> + Send + '_>> {
        Box::pin(async move {
            let state = self.state.lock().expect("fixture lock");
            Ok(state.providers.values().cloned().collect())
        })
    }

    fn lookup_metadata(
        &self,
        invocation: MetadataLookupInvocation,
    ) -> Pin<Box<dyn Future<Output = Result<MetadataLookupResult>> + Send + '_>> {
        Box::pin(async move {
            if invocation.cancel.is_cancelled() {
                return Err(Error::Ingest(weft_ingest::Error::Cancelled));
            }
            let effective_auth_scope = invocation.auth_scope.clone();
            let auth_scope_str = invocation.auth_scope.canonical_string()?;
            let mut state = self.state.lock().expect("fixture lock");
            let provider = state
                .providers
                .get(&invocation.provider_id)
                .cloned()
                .ok_or(Error::NotFound)?;

            if invocation.queries.is_empty()
                || invocation.queries.len() > provider.max_batch_size as usize
            {
                return Err(Error::Invalid("fixture metadata batch out of bounds"));
            }

            let mut recorded_keys = Vec::with_capacity(invocation.queries.len());
            let mut entries = Vec::with_capacity(invocation.queries.len());
            for query in &invocation.queries {
                let canonical = canonical_lookup_key_string(&query.key)?;
                recorded_keys.push(canonical.clone());

                // Exact auth_scope match wins over wildcard (None) entry.
                let exact_key = FixtureLookupKey {
                    provider_id: invocation.provider_id.clone(),
                    auth_scope: Some(auth_scope_str.clone()),
                    lookup_key: canonical.clone(),
                };
                let wildcard_key = FixtureLookupKey {
                    provider_id: invocation.provider_id.clone(),
                    auth_scope: None,
                    lookup_key: canonical,
                };
                let matched = state
                    .entries
                    .get(&exact_key)
                    .or_else(|| state.entries.get(&wildcard_key))
                    .cloned();

                let entry = match matched {
                    Some(found) => {
                        let mut candidates: Vec<MetadataCandidate> = found
                            .candidates
                            .into_iter()
                            .take(query.max_candidates as usize)
                            .map(|mut cand| {
                                cand.metadata = filter_patch_for_requested_fields(
                                    &cand.metadata,
                                    &query.requested_fields,
                                );
                                cand
                            })
                            .collect();
                        if found.status != MetadataLookupStatus::Verified
                            && found.status != MetadataLookupStatus::Conflict
                        {
                            candidates.clear();
                        }
                        MetadataLookupEntry {
                            query_id: query.query_id.clone(),
                            status: found.status,
                            candidates,
                            retry_after_ms: found.retry_after_ms,
                            auth_required: found.auth_required,
                            diagnostic: found.diagnostic,
                            rule_version: provider.rule_version.clone(),
                        }
                    }
                    None => MetadataLookupEntry {
                        query_id: query.query_id.clone(),
                        status: MetadataLookupStatus::Unavailable,
                        candidates: Vec::new(),
                        retry_after_ms: None,
                        auth_required: false,
                        diagnostic: Some("not found in fixture".into()),
                        rule_version: provider.rule_version.clone(),
                    },
                };
                entries.push(entry);
            }

            let byte_cap = state
                .response_byte_cap_override
                .map(|cap| cap.min(invocation.max_response_bytes))
                .unwrap_or(invocation.max_response_bytes);

            state.calls.push(RecordedLookupCall {
                workspace_id: invocation.workspace_id,
                provider_id: invocation.provider_id,
                auth_scope: invocation.auth_scope,
                query_ids: invocation
                    .queries
                    .iter()
                    .map(|q| q.query_id.clone())
                    .collect(),
                lookup_keys: recorded_keys,
                requested_fields: invocation
                    .queries
                    .iter()
                    .map(|q| q.requested_fields.clone())
                    .collect(),
                max_response_bytes: byte_cap,
            });
            drop(state);

            let response = trove_integration_sdk::pack_lookup_response(entries, byte_cap)
                .map_err(Error::from)?;
            Ok(MetadataLookupResult {
                response,
                effective_auth_scope,
            })
        })
    }
}
