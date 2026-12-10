//! Stage 2 (`fetch`): Cache-first metadata lookup completely outside any CRDT
//! write lock, with strict `auth_scope` + library + `covered_fields` isolation,
//! live anonymous & authenticated `ExecutionBinding::Account` plugin dispatch,
//! cooperative cancellation, non-skipping query-level resume, lossy-packing protection,
//! and pre-cache public-fact validation.

use super::{
    DerivedLookupKey, EnrichmentAuthor, EnrichmentCandidatePatch, EnrichmentEngine, EnrichmentTag,
    FetchReport, FetchRequest, compute_candidate_digest,
    fixture::canonical_lookup_key_string,
    store::{
        AuthScopeKey, FetchCacheWrite, RunStatsDelta, normalize_covered_fields, parse_source_tier,
        source_tier_rank,
    },
};
use crate::{Error, Management, Result, store};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use trove_core::library::catalog::{facts, identity};
use trove_integration_protocol::{
    AnonymousBinding, Capability, CapabilitySpec, DEFAULT_METADATA_RESPONSE_BYTES, Descriptor,
    ExecutionBinding, FrozenBinding, MAX_METADATA_BATCH_SIZE, MAX_METADATA_CANDIDATES,
    MAX_METADATA_RESPONSE_BYTES, MIN_METADATA_RESPONSE_BYTES, MetadataCandidate,
    MetadataEntityKind, MetadataLookupAuthMode, MetadataLookupEntry, MetadataLookupKey,
    MetadataLookupKeyKind, MetadataLookupQuery, MetadataLookupRequest, MetadataLookupResponse,
    MetadataLookupStatus, MetadataSourceTier, RecordRef, RemoteAccount, TypedRef, digest_bytes,
};
use trove_integration_sdk::Client;
use uuid::Uuid;
use weft_plugin_host::Attempt;
use weft_route::{AcquireRoute, RouteError, RoutePermit, RouteSelection};

/// Exact diagnostic emitted by `trove_integration_sdk::pack_lookup_response` Phase 4
/// when a single entry could not fit in `max_response_bytes`.
const OVERSIZED_ENTRY_DIAGNOSTIC: &str = "metadata entry exceeded response byte budget";

/// Metadata lookup capability descriptor exposed by a backend provider.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataLookupProviderInfo {
    pub provider_id: String,
    pub capability_version: u32,
    pub rule_version: String,
    pub auth_mode: MetadataLookupAuthMode,
    pub key_kinds: Vec<MetadataLookupKeyKind>,
    pub max_batch_size: u32,
    #[serde(default)]
    pub url_patterns: Vec<String>,
}

/// One batched lookup request dispatched to a [`MetadataLookupBackend`].
#[derive(Clone, Debug)]
pub struct MetadataLookupInvocation {
    pub workspace_id: String,
    pub provider_id: String,
    pub auth_scope: AuthScopeKey,
    pub queries: Vec<MetadataLookupQuery>,
    pub max_response_bytes: u32,
    pub cancel: CancellationToken,
}

/// Result returned by [`MetadataLookupBackend::lookup_metadata`], pairing the
/// protocol response with the exact host-validated `effective_auth_scope` (including
/// live `credential_revision` for authenticated executions).
#[derive(Clone, Debug)]
pub struct MetadataLookupResult {
    pub response: MetadataLookupResponse,
    pub effective_auth_scope: AuthScopeKey,
}

/// Host-bound authenticated execution inputs produced by an [`AuthenticatedLookupBinder`]
/// for executing `ExecutionBinding::Account(FrozenBinding)` over `Client::lookup_metadata`.
pub struct BoundAuthenticatedLookup {
    pub attempt: Attempt,
    pub binding: FrozenBinding,
    pub context: Vec<u8>,
    pub permit: RoutePermit,
    pub auth_scope: AuthScopeKey,
}

/// Host-owned resolver that binds an authenticated `AuthScopeKey::Account` to a
/// validated `Attempt`, `FrozenBinding`, credential+route context bytes, and live
/// `weft_route::RoutePermit`.
pub trait AuthenticatedLookupBinder: Send + Sync {
    #[allow(clippy::too_many_arguments)]
    fn bind_authenticated_lookup<'a>(
        &'a self,
        workspace_id: &'a str,
        descriptor: &'a Descriptor,
        capability_version: u32,
        requested_scope: &'a AuthScopeKey,
        route_selection: &'a RouteSelection,
        cancel: CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<BoundAuthenticatedLookup>> + Send + 'a>>;
}

/// Default host binder backed directly by [`Management`]'s validated account credential
/// store (`ManagementStore::account_lookup_snapshot`) and `weft-route` runtime.
pub struct ManagementAccountLookupBinder {
    management: Arc<Management>,
}

impl ManagementAccountLookupBinder {
    pub fn new(management: Arc<Management>) -> Self {
        Self { management }
    }
}

impl AuthenticatedLookupBinder for ManagementAccountLookupBinder {
    fn bind_authenticated_lookup<'a>(
        &'a self,
        workspace_id: &'a str,
        descriptor: &'a Descriptor,
        capability_version: u32,
        requested_scope: &'a AuthScopeKey,
        route_selection: &'a RouteSelection,
        cancel: CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<BoundAuthenticatedLookup>> + Send + 'a>> {
        Box::pin(async move {
            let AuthScopeKey::Account {
                library_id,
                account_id,
                credential_revision: requested_rev,
            } = requested_scope
            else {
                return Err(Error::Invalid("expected account auth scope"));
            };
            if library_id != workspace_id {
                return Err(Error::Invalid(
                    "auth_scope library_id does not match execution workspace_id",
                ));
            }
            if cancel.is_cancelled() {
                return Err(Error::Ingest(weft_ingest::Error::Cancelled));
            }
            let routes = self
                .management
                .routes
                .as_ref()
                .ok_or(Error::Invalid("route runtime is not attached"))?;

            let provider_id = &descriptor.provider.provider_id;
            let (account_revision, account, live_cred_rev, cred_bytes) = tokio::select! { biased;
                _ = cancel.cancelled() => return Err(Error::Ingest(weft_ingest::Error::Cancelled)),
                snap = self.management.store.account_lookup_snapshot(account_id, provider_id) => snap?,
            };
            if live_cred_rev == 0 {
                return Err(Error::Invalid("account credential revision is zero"));
            }
            if *requested_rev != 0 && *requested_rev != live_cred_rev {
                return Err(Error::Conflict);
            }
            let account_uuid = Uuid::parse_str(&account.id).map_err(|_| Error::Schema)?;
            let CapabilitySpec::MetadataLookup { formats, .. } = descriptor
                .capability(Capability::MetadataLookup)
                .map_err(Error::from)?
            else {
                return Err(Error::Invalid("provider lacks metadata_lookup capability"));
            };
            let state_format = formats
                .first()
                .cloned()
                .ok_or(Error::Invalid("provider metadata_lookup has no state format"))?;

            let attempt = Attempt::new(Uuid::now_v7().to_string(), 1)?;
            attempt.bind_account_ref(Some(&account.id))?;
            let invocation = attempt.invocation();

            let permit = acquire_route_cancellable(
                routes,
                provider_id,
                invocation.request_id,
                invocation.attempt,
                route_selection,
                &cancel,
            )
            .await?;

            let mut context_map = store::credential_context(&cred_bytes)?;
            let route_val = match serde_json::to_value(permit.lease()) {
                Ok(val) => val,
                Err(_) => {
                    return Error::combine(
                        Err(Error::Schema),
                        permit.release().await.map_err(Error::from),
                    );
                }
            };
            context_map.insert("route".into(), route_val);
            let context = match serde_json::to_vec(&context_map) {
                Ok(bytes) if bytes.len() <= store::MAX_CONTEXT_BYTES => bytes,
                Ok(_) => {
                    return Error::combine(
                        Err(Error::Capacity),
                        permit.release().await.map_err(Error::from),
                    );
                }
                Err(_) => {
                    return Error::combine(
                        Err(Error::Schema),
                        permit.release().await.map_err(Error::from),
                    );
                }
            };

            let remote_account = if account.remote_id.trim().is_empty() {
                None
            } else {
                Some(RemoteAccount {
                    reference: TypedRef {
                        format: descriptor.account_format.clone(),
                        key: account.remote_id.clone(),
                    },
                    revision: account_revision.max(1),
                })
            };

            let binding = FrozenBinding {
                workspace_id: workspace_id.to_owned(),
                node_id: self.management.store.node_id.clone(),
                provider: descriptor.provider.clone(),
                source: RecordRef {
                    id: Uuid::now_v7(),
                    revision: 1,
                },
                account: RecordRef {
                    id: account_uuid,
                    revision: account_revision.max(1),
                },
                remote_account,
                credential_revision: live_cred_rev,
                subscription: None,
                association: None,
                selection_digest: digest_bytes(b"trove:metadata-lookup:v1"),
                identity_format: descriptor.identity_format.clone(),
                capability: Capability::MetadataLookup,
                capability_version,
                state_format,
            };

            Ok(BoundAuthenticatedLookup {
                attempt,
                binding,
                context,
                permit,
                auth_scope: AuthScopeKey::Account {
                    library_id: workspace_id.to_owned(),
                    account_id: account.id,
                    credential_revision: live_cred_rev,
                },
            })
        })
    }
}

/// Object-safe lookup backend implemented by both [`PluginMetadataLookup`] (live
/// host plugins + `weft-route`) and [`super::FixtureMetadataLookup`] (offline CI/E2E).
pub trait MetadataLookupBackend: Send + Sync {
    fn list_providers(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<MetadataLookupProviderInfo>>> + Send + '_>>;

    fn lookup_metadata(
        &self,
        invocation: MetadataLookupInvocation,
    ) -> Pin<Box<dyn Future<Output = Result<MetadataLookupResult>> + Send + '_>>;
}

/// Live out-of-process plugin adapter executing `trove.integration.v1`
/// `LookupMetadata` calls over `weft-plugin-host` with a mandatory live
/// `weft_route::RoutePermit` for both anonymous and authenticated bindings.
pub struct PluginMetadataLookup {
    management: Arc<Management>,
    route_selection: RouteSelection,
    call_timeout: Duration,
    auth_binder: Arc<dyn AuthenticatedLookupBinder>,
}

impl PluginMetadataLookup {
    pub fn new(
        management: Arc<Management>,
        route_selection: RouteSelection,
        call_timeout: Duration,
    ) -> Self {
        let auth_binder: Arc<dyn AuthenticatedLookupBinder> =
            Arc::new(ManagementAccountLookupBinder::new(management.clone()));
        Self {
            management,
            route_selection,
            call_timeout,
            auth_binder,
        }
    }

    pub fn with_authenticated_binder(
        mut self,
        binder: Arc<dyn AuthenticatedLookupBinder>,
    ) -> Self {
        self.auth_binder = binder;
        self
    }

    async fn attach_client(&self, provider_id: &str) -> Result<Client> {
        let handle = self.management.healthy_plugin_handle(provider_id).await?;
        let attempt = Attempt::new(Uuid::now_v7().to_string(), 1)?;
        Client::attach(handle, &attempt, self.call_timeout)
            .await
            .map_err(Error::from)
    }
}

async fn acquire_route_cancellable(
    routes: &weft_route::RouteRuntime,
    plugin_id: &str,
    request_id: String,
    attempt: u64,
    selection: &RouteSelection,
    cancel: &CancellationToken,
) -> Result<RoutePermit> {
    if cancel.is_cancelled() {
        return Err(Error::Ingest(weft_ingest::Error::Cancelled));
    }
    let acquisition_stop = CancellationToken::new();
    let acquiring = routes.acquire(
        AcquireRoute {
            plugin_id: plugin_id.to_owned(),
            request_id,
            attempt,
            selection: selection.clone(),
        },
        acquisition_stop.clone(),
    );
    tokio::pin!(acquiring);
    let acquired = tokio::select! { biased;
        _ = cancel.cancelled() => {
            acquisition_stop.cancel();
            match acquiring.await {
                Ok(permit) => {
                    return Error::combine(
                        Err(Error::Ingest(weft_ingest::Error::Cancelled)),
                        permit.release().await.map_err(Error::from),
                    );
                }
                Err(error) => Err(error),
            }
        }
        res = &mut acquiring => res,
    };
    acquired.map_err(|error| {
        if matches!(error, RouteError::Cancelled) && cancel.is_cancelled() {
            Error::Ingest(weft_ingest::Error::Cancelled)
        } else {
            Error::from(error)
        }
    })
}

impl MetadataLookupBackend for PluginMetadataLookup {
    fn list_providers(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<MetadataLookupProviderInfo>>> + Send + '_>> {
        Box::pin(async move {
            let ids = self.management.registered_plugin_ids().await;
            let mut out = Vec::new();
            for plugin_id in ids {
                let Ok(client) = self.attach_client(&plugin_id).await else {
                    continue;
                };
                if let Ok(CapabilitySpec::MetadataLookup {
                    version,
                    key_kinds,
                    max_batch_size,
                    url_patterns,
                    auth_mode,
                    rule_version,
                    ..
                }) = client.descriptor().capability(Capability::MetadataLookup)
                {
                    out.push(MetadataLookupProviderInfo {
                        provider_id: plugin_id,
                        capability_version: *version,
                        rule_version: rule_version.clone(),
                        auth_mode: *auth_mode,
                        key_kinds: key_kinds.clone(),
                        max_batch_size: *max_batch_size,
                        url_patterns: url_patterns.clone(),
                    });
                }
            }
            Ok(out)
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
            let routes = self
                .management
                .routes
                .as_ref()
                .ok_or(Error::Invalid("route runtime is not attached"))?;
            let client = self.attach_client(&invocation.provider_id).await?;
            let descriptor = client.descriptor().clone();
            let CapabilitySpec::MetadataLookup {
                version, auth_mode, ..
            } = descriptor
                .capability(Capability::MetadataLookup)
                .map_err(Error::from)?
            else {
                return Err(Error::Invalid("provider lacks metadata_lookup capability"));
            };
            let cap_version = *version;
            let cap_auth_mode = *auth_mode;
            let max_response_bytes = invocation
                .max_response_bytes
                .clamp(MIN_METADATA_RESPONSE_BYTES, MAX_METADATA_RESPONSE_BYTES);

            let (attempt, permit, binding, context, effective_auth_scope) =
                match &invocation.auth_scope {
                    AuthScopeKey::Anonymous => {
                        if cap_auth_mode == MetadataLookupAuthMode::RequiredAccount {
                            return Err(Error::Invalid(
                                "provider requires authenticated account binding",
                            ));
                        }
                        let attempt = Attempt::new(Uuid::now_v7().to_string(), 1)?;
                        let inv = attempt.invocation();
                        let permit = acquire_route_cancellable(
                            routes,
                            &invocation.provider_id,
                            inv.request_id,
                            inv.attempt,
                            &self.route_selection,
                            &invocation.cancel,
                        )
                        .await?;
                        let (context, route_digest) =
                            match trove_integration_sdk::encode_anonymous_route_context(
                                permit.lease(),
                            ) {
                                Ok(pair) => pair,
                                Err(err) => {
                                    return Error::combine(
                                        Err(Error::from(err)),
                                        permit.release().await.map_err(Error::from),
                                    );
                                }
                            };
                        (
                            attempt,
                            permit,
                            ExecutionBinding::Anonymous(AnonymousBinding {
                                workspace_id: invocation.workspace_id.clone(),
                                route_digest,
                                capability_version: cap_version,
                            }),
                            context,
                            AuthScopeKey::Anonymous,
                        )
                    }
                    scope @ AuthScopeKey::Account { .. } => {
                        if cap_auth_mode == MetadataLookupAuthMode::Anonymous {
                            return Err(Error::Invalid(
                                "provider only supports anonymous metadata lookup",
                            ));
                        }
                        let bound = self
                            .auth_binder
                            .bind_authenticated_lookup(
                                &invocation.workspace_id,
                                &descriptor,
                                cap_version,
                                scope,
                                &self.route_selection,
                                invocation.cancel.clone(),
                            )
                            .await?;
                        // Verify bound auth_scope agrees with FrozenBinding & workspace.
                        let expected_scope = AuthScopeKey::Account {
                            library_id: bound.binding.workspace_id.clone(),
                            account_id: bound.binding.account.id.to_string(),
                            credential_revision: bound.binding.credential_revision,
                        };
                        if bound.binding.workspace_id != invocation.workspace_id
                            || bound.auth_scope != expected_scope
                        {
                            return Error::combine(
                                Err(Error::Invalid(
                                    "authenticated lookup binding disagrees with effective auth_scope",
                                )),
                                bound.permit.release().await.map_err(Error::from),
                            );
                        }
                        (
                            bound.attempt,
                            bound.permit,
                            ExecutionBinding::Account(bound.binding),
                            bound.context,
                            bound.auth_scope,
                        )
                    }
                };

            let request = MetadataLookupRequest {
                binding,
                queries: invocation.queries,
                max_response_bytes,
            };
            let call_res = {
                let call = client.lookup_metadata(
                    &attempt,
                    &permit,
                    request,
                    context,
                    self.call_timeout,
                );
                tokio::pin!(call);
                tokio::select! { biased;
                    _ = invocation.cancel.cancelled() => {
                        attempt.cancel();
                        let _ = call.await;
                        Err(Error::Ingest(weft_ingest::Error::Cancelled))
                    }
                    res = &mut call => res.map_err(Error::from),
                }
            };

            let release = permit.release().await.map_err(Error::from);
            let response = Error::combine(call_res, release)?;
            Ok(MetadataLookupResult {
                response,
                effective_auth_scope,
            })
        })
    }
}

/// Query-level resume cursor storing blake3 digests of already-finished
/// `(target_id, provider_id, auth_scope_str, canonical_key)` items in this run so
/// cancellation mid-batch or between providers NEVER skips unfinished keys on earlier Works!
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct FetchCursor {
    #[serde(default)]
    completed_queries: BTreeSet<String>,
}

fn fetch_query_digest(
    target_id: &str,
    provider_id: &str,
    auth_scope_str: &str,
    canonical_key: &str,
) -> String {
    let payload = serde_json::to_vec(&(target_id, provider_id, auth_scope_str, canonical_key))
        .unwrap_or_default();
    blake3::hash(&payload).to_hex().to_string()
}

struct PendingBatchItem {
    target_id: String,
    work_item_id: String,
    query: MetadataLookupQuery,
    canonical_key: String,
    covered_fields: Vec<String>,
    query_digest: String,
    exact_canonical_key: bool,
}

impl EnrichmentEngine {
    /// Stage 2: Cache-first metadata fetch (completely outside CRDT write lock).
    ///
    /// Enforces `auth_scope` + library isolation + `covered_fields` superset check,
    /// validates every candidate & diagnostic BEFORE writing `trove_enrich_fetch_cache`,
    /// handles byte-trimmed/lossy responses without poisoning wider caches, loops
    /// automatically through `truncated` / `next_query_index` continuations, and supports
    /// lossless query-level `--resume` after cancellation.
    pub async fn fetch(&self, request: FetchRequest) -> Result<FetchReport> {
        let run = self.store.require_run(&request.run_id).await?;
        let started_from_cancelled = run.state == "cancelled";
        validate_auth_scope_for_library(&self.routing_policy.default_auth_scope, &run.library_id)?;
        for scope in request.auth_scopes.values() {
            validate_auth_scope_for_library(scope, &run.library_id)?;
        }

        let backend = self
            .lookup_backend
            .as_ref()
            .ok_or(Error::Invalid("no metadata lookup backend configured"))?;

        let all_providers = backend.list_providers().await?;
        let providers = filter_and_order_providers(
            all_providers,
            &request.providers,
            &self.routing_policy.provider_order,
        );

        let mut completed_queries = if request.resume {
            run.cursor_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<FetchCursor>(raw).ok())
                .map(|c| c.completed_queries)
                .unwrap_or_default()
        } else {
            BTreeSet::new()
        };

        let mut active_auth_scopes: BTreeMap<String, String> =
            serde_json::from_str(&run.active_auth_scopes_json).unwrap_or_default();
        for provider in &providers {
            if let Some(scope) = resolve_provider_auth_scope(
                provider,
                &request.auth_scopes,
                &self.routing_policy.default_auth_scope,
                self.routing_policy.allow_anonymous,
            ) {
                let slug = canonical_provider_scope_key(&provider.provider_id);
                active_auth_scopes.insert(slug, scope.canonical_string()?);
            }
        }

        let targets = self.store.list_targets(&request.run_id).await?;
        let requested_fields = request.requested_fields.clone();
        let covered_fields = normalize_covered_fields(&requested_fields);
        let max_candidates = request.max_candidates.clamp(1, MAX_METADATA_CANDIDATES);
        let max_response_bytes = request
            .max_response_bytes
            .unwrap_or(DEFAULT_METADATA_RESPONSE_BYTES)
            .clamp(MIN_METADATA_RESPONSE_BYTES, MAX_METADATA_RESPONSE_BYTES);

        let mut report = FetchReport {
            run_id: request.run_id.clone(),
            ..Default::default()
        };

        // Group cache misses by `(provider_id, auth_scope_str)` so each batch shares
        // a uniform provider capability and auth scope boundary.
        let mut pending_batches: BTreeMap<
            (String, String),
            (MetadataLookupProviderInfo, AuthScopeKey, Vec<PendingBatchItem>),
        > = BTreeMap::new();
        let mut touched_works = BTreeSet::new();
        let mut queued_backend_queries = 0usize;
        let mut hit_query_limit = false;

        'targets: for target in &targets {
            if self.stop.is_cancelled() {
                report.cancelled = true;
                break;
            }

            let derived_keys: Vec<DerivedLookupKey> =
                serde_json::from_str(&target.derived_keys_json).map_err(|_| Error::Schema)?;
            if derived_keys.is_empty() {
                continue;
            }

            // Scalar short-circuit: only considers candidates matching active auth scopes!
            if request.short_circuit_settled_scalars
                && self
                    .scalars_settled_by_official(
                        &request.run_id,
                        &target.work_item_id,
                        &requested_fields,
                        &active_auth_scopes,
                    )
                    .await?
            {
                report.short_circuited_targets += 1;
                continue;
            }

            let mut target_had_query = false;
            for provider in &providers {
                let Some(auth_scope) = resolve_provider_auth_scope(
                    provider,
                    &request.auth_scopes,
                    &self.routing_policy.default_auth_scope,
                    self.routing_policy.allow_anonymous,
                ) else {
                    continue;
                };
                validate_auth_scope_for_library(&auth_scope, &run.library_id)?;
                let auth_scope_str = auth_scope.canonical_string()?;

                // Select only keys matching both provider capability AND account-scope binding!
                let matched_keys = select_keys_for_provider(&derived_keys, provider, &auth_scope);
                for (key, exact_canonical_key) in matched_keys {
                    let canonical_key = canonical_lookup_key_string(&key)?;
                    let clue_cache_key =
                        if !exact_canonical_key
                            && matches!(key, MetadataLookupKey::CanonicalExternalId { .. })
                        {
                            Some(format!("clue:{canonical_key}"))
                        } else {
                            None
                        };
                    let digest_key = clue_cache_key.as_deref().unwrap_or(&canonical_key);
                    let q_digest = fetch_query_digest(
                        &target.target_id,
                        &provider.provider_id,
                        &auth_scope_str,
                        digest_key,
                    );
                    if request.resume && completed_queries.contains(&q_digest) {
                        continue;
                    }
                    target_had_query = true;

                    let cache_hit = if let Some(ref ck) = clue_cache_key {
                        match self
                            .store
                            .lookup_fetch_cache(
                                &provider.provider_id,
                                provider.capability_version,
                                &provider.rule_version,
                                &auth_scope,
                                ck,
                                &requested_fields,
                            )
                            .await?
                        {
                            Some(hit) => Some(hit),
                            None => {
                                self.store
                                    .lookup_fetch_cache(
                                        &provider.provider_id,
                                        provider.capability_version,
                                        &provider.rule_version,
                                        &auth_scope,
                                        &canonical_key,
                                        &requested_fields,
                                    )
                                    .await?
                            }
                        }
                    } else {
                        self.store
                            .lookup_fetch_cache(
                                &provider.provider_id,
                                provider.capability_version,
                                &provider.rule_version,
                                &auth_scope,
                                &canonical_key,
                                &requested_fields,
                            )
                            .await?
                    };
                    if let Some(hit) = cache_hit {
                        match hit.status {
                            MetadataLookupStatus::Verified => {
                                report.cache_hits += 1;
                                let validated = validate_entry_candidates(
                                    &provider.provider_id,
                                    &provider.url_patterns,
                                    &auth_scope,
                                    &key,
                                    exact_canonical_key,
                                    &hit.candidates,
                                    hit.lossy,
                                )?;
                                let inserted = self
                                    .persist_validated_candidates(
                                        &request.run_id,
                                        &target.target_id,
                                        &target.work_item_id,
                                        &provider.provider_id,
                                        &auth_scope_str,
                                        &validated,
                                        hit.lossy,
                                    )
                                    .await?;
                                report.candidates_stored += inserted;
                                touched_works.insert(target.work_item_id.clone());
                            }
                            MetadataLookupStatus::Unavailable | MetadataLookupStatus::Retryable => {
                                report.negative_cache_hits += 1;
                            }
                            MetadataLookupStatus::Conflict => {
                                report.cache_hits += 1;
                                self.store
                                    .set_target_status(
                                        &request.run_id,
                                        &target.work_item_id,
                                        "conflict_pending",
                                    )
                                    .await?;
                            }
                        }
                        completed_queries.insert(q_digest);
                        continue;
                    }

                    if request
                        .max_queries
                        .is_some_and(|cap| queued_backend_queries >= cap)
                    {
                        if target_had_query {
                            report.targets_processed += 1;
                        }
                        hit_query_limit = true;
                        break 'targets;
                    }
                    queued_backend_queries += 1;
                    report.cache_misses += 1;
                    let batch_key = (provider.provider_id.clone(), auth_scope_str.clone());
                    let (_, _, items) = pending_batches.entry(batch_key).or_insert_with(|| {
                        (provider.clone(), auth_scope.clone(), Vec::new())
                    });
                    let query_id = format!("q-{}", items.len());
                    items.push(PendingBatchItem {
                        target_id: target.target_id.clone(),
                        work_item_id: target.work_item_id.clone(),
                        query: MetadataLookupQuery {
                            query_id,
                            key,
                            requested_fields: requested_fields.clone(),
                            max_candidates,
                        },
                        canonical_key,
                        covered_fields: covered_fields.clone(),
                        query_digest: q_digest,
                        exact_canonical_key,
                    });
                }
            }
            if target_had_query {
                report.targets_processed += 1;
            }
        }

        // Dispatch batched cache misses to `MetadataLookupBackend` with cooperative
        // cancellation and automatic `truncated` / `next_query_index` continuation.
        for ((_provider_id, _req_scope_str), (provider, auth_scope, all_items)) in pending_batches {
            let max_batch =
                (provider.max_batch_size as usize).clamp(1, MAX_METADATA_BATCH_SIZE as usize);
            for chunk in all_items.chunks(max_batch) {
                let mut offset = 0usize;
                while offset < chunk.len() {
                    if self.stop.is_cancelled() {
                        report.cancelled = true;
                        break;
                    }
                    let slice = &chunk[offset..];
                    let queries: Vec<MetadataLookupQuery> =
                        slice.iter().map(|item| item.query.clone()).collect();
                    let lookup_result = match backend
                        .lookup_metadata(MetadataLookupInvocation {
                            workspace_id: run.library_id.clone(),
                            provider_id: provider.provider_id.clone(),
                            auth_scope: auth_scope.clone(),
                            queries,
                            max_response_bytes,
                            cancel: self.stop.child_token(),
                        })
                        .await
                    {
                        Ok(res) => res,
                        Err(Error::Ingest(weft_ingest::Error::Cancelled))
                            if self.stop.is_cancelled() =>
                        {
                            report.cancelled = true;
                            break;
                        }
                        Err(err) => return Err(err),
                    };
                    report.backend_calls += 1;

                    let effective_scope = lookup_result.effective_auth_scope;
                    validate_auth_scope_for_library(&effective_scope, &run.library_id)?;
                    let effective_scope_str = effective_scope.canonical_string()?;
                    active_auth_scopes.insert(
                        canonical_provider_scope_key(&provider.provider_id),
                        effective_scope_str.clone(),
                    );
                    let response = lookup_result.response;

                    let consumed = if response.truncated {
                        let next_idx = response
                            .next_query_index
                            .ok_or(Error::Evidence(
                                "truncated metadata response missing next_query_index",
                            ))? as usize;
                        if next_idx == 0
                            || next_idx != response.entries.len()
                            || next_idx >= slice.len()
                        {
                            return Err(Error::Evidence(
                                "invalid truncated metadata response boundary",
                            ));
                        }
                        report.continuations += 1;
                        next_idx
                    } else {
                        if response.entries.len() != slice.len() {
                            return Err(Error::Evidence(
                                "non-truncated metadata response entry count mismatch",
                            ));
                        }
                        slice.len()
                    };

                    let now = self.store.now_ms();
                    for (entry_idx, (item, entry)) in slice[..consumed]
                        .iter()
                        .zip(response.entries.iter())
                        .enumerate()
                    {
                        if entry.query_id != item.query.query_id {
                            return Err(Error::Evidence("metadata response query_id mismatch"));
                        }

                        // P1-4: Validate diagnostic AND every candidate through `facts::validate_public_*`
                        // and P1-9 identity checks BEFORE writing ANY `trove_enrich_fetch_cache` row!
                        if let Some(diag) = entry.diagnostic.as_deref() {
                            facts::validate_public_text(diag, "metadata lookup diagnostic")
                                .map_err(|e| Error::Catalog(Arc::new(e)))?;
                        }

                        // P1-7: Detect byte-budget trimming / lossy packing.
                        let (is_oversized_unavailable, entry_lossy) = detect_entry_lossiness(
                            entry,
                            entry_idx,
                            response.entries.len(),
                            response.truncated,
                            max_response_bytes,
                        )?;

                        let validated_candidates = if matches!(
                            entry.status,
                            MetadataLookupStatus::Verified | MetadataLookupStatus::Conflict
                        ) {
                            validate_entry_candidates(
                                &provider.provider_id,
                                &provider.url_patterns,
                                &effective_scope,
                                &item.query.key,
                                item.exact_canonical_key,
                                &entry.candidates,
                                entry_lossy,
                            )?
                        } else {
                            Vec::new()
                        };

                        let (expires_at_ms, retry_after_abs) = match entry.status {
                            MetadataLookupStatus::Verified | MetadataLookupStatus::Conflict => {
                                (now.saturating_add(self.routing_policy.verified_ttl_ms), None)
                            }
                            MetadataLookupStatus::Unavailable => {
                                (now.saturating_add(self.routing_policy.negative_ttl_ms), None)
                            }
                            MetadataLookupStatus::Retryable => {
                                let delay = entry
                                    .retry_after_ms
                                    .map(|ms| i64::try_from(ms).unwrap_or(i64::MAX))
                                    .unwrap_or(self.routing_policy.retry_cooldown_ms);
                                let until = now.saturating_add(delay);
                                (until, Some(until))
                            }
                        };

                        // P1-7: Never cache Phase-4 budget exhaustion as `Unavailable`, and for
                        // byte-trimmed entries record ONLY concrete non-lossy populated fields
                        // (NEVER `"*"` or `"body"`/`"body_text"`) so wider budgets never hit
                        // a lossy cache entry!
                        if !is_oversized_unavailable {
                            let cache_covered_fields = if entry_lossy {
                                lossy_entry_covered_fields(&entry.candidates)
                            } else {
                                item.covered_fields.clone()
                            };
                            let mut cached_candidates = entry.candidates.clone();
                            if entry_lossy {
                                for cand in &mut cached_candidates {
                                    cand.metadata.body_text = None;
                                }
                            }
                            if !entry_lossy || !cache_covered_fields.is_empty() {
                                let cache_key = select_fetch_cache_write_key(
                                    &provider.provider_id,
                                    &item.query.key,
                                    item.exact_canonical_key,
                                    &item.canonical_key,
                                    &cached_candidates,
                                );
                                self.store
                                    .put_fetch_cache(FetchCacheWrite {
                                        provider_id: provider.provider_id.clone(),
                                        capability_version: provider.capability_version,
                                        rule_version: provider.rule_version.clone(),
                                        auth_scope: effective_scope_str.clone(),
                                        canonical_key: cache_key,
                                        covered_fields: cache_covered_fields,
                                        lossy: entry_lossy,
                                        status: entry.status,
                                        candidates: cached_candidates,
                                        fetched_at_ms: now,
                                        expires_at_ms,
                                        retry_after_ms: retry_after_abs,
                                        diagnostic: entry.diagnostic.clone(),
                                    })
                                    .await?;
                            }
                        }

                        match entry.status {
                            MetadataLookupStatus::Verified => {
                                report.verified_entries += 1;
                                let inserted = self
                                    .persist_validated_candidates(
                                        &request.run_id,
                                        &item.target_id,
                                        &item.work_item_id,
                                        &provider.provider_id,
                                        &effective_scope_str,
                                        &validated_candidates,
                                        entry_lossy,
                                    )
                                    .await?;
                                report.candidates_stored += inserted;
                                touched_works.insert(item.work_item_id.clone());
                            }
                            MetadataLookupStatus::Retryable => {
                                report.retryable_entries += 1;
                            }
                            MetadataLookupStatus::Unavailable => {
                                report.unavailable_entries += 1;
                            }
                            MetadataLookupStatus::Conflict => {
                                report.conflict_entries += 1;
                                self.store
                                    .set_target_status(
                                        &request.run_id,
                                        &item.work_item_id,
                                        "conflict_pending",
                                    )
                                    .await?;
                            }
                        }
                        completed_queries.insert(item.query_digest.clone());
                    }

                    offset += consumed;
                }
                if report.cancelled {
                    break;
                }
            }
            if report.cancelled {
                break;
            }
        }

        for work_id in &touched_works {
            if let Some(target) = self.store.get_target(&request.run_id, work_id).await?
                && target.status == "scanned"
            {
                self.store
                    .set_target_status(&request.run_id, work_id, "fetched")
                    .await?;
            }
        }

        self.store
            .set_run_active_auth_scopes(&request.run_id, &active_auth_scopes)
            .await?;

        let next_cursor = if report.cancelled || hit_query_limit {
            Some(
                serde_json::to_string(&FetchCursor { completed_queries })
                    .map_err(|_| Error::Schema)?,
            )
        } else {
            None
        };
        let stats_delta = RunStatsDelta {
            fetched_count: report.targets_processed as i64,
            cache_hit_count: report.cache_hits as i64,
            cache_miss_count: report.cache_misses as i64,
            negative_cache_hit_count: report.negative_cache_hits as i64,
            candidate_count: report.candidates_stored as i64,
            ..Default::default()
        };
        if report.cancelled || self.stop.is_cancelled() {
            report.cancelled = true;
            self.store
                .update_run_state(
                    &request.run_id,
                    "cancelled",
                    Some(next_cursor),
                    None,
                    &stats_delta,
                )
                .await?;
        } else if started_from_cancelled {
            self.store
                .update_run_state(
                    &request.run_id,
                    "fetched",
                    Some(next_cursor),
                    None,
                    &stats_delta,
                )
                .await?;
        } else {
            let (_, preserved_cancelled) = self
                .store
                .update_run_state_unless_cancelled(
                    &request.run_id,
                    "fetched",
                    Some(next_cursor),
                    None,
                    &stats_delta,
                )
                .await?;
            if preserved_cancelled {
                report.cancelled = true;
            }
        }

        Ok(report)
    }

    async fn scalars_settled_by_official(
        &self,
        run_id: &str,
        work_item_id: &str,
        requested_fields: &[String],
        active_auth_scopes: &BTreeMap<String, String>,
    ) -> Result<bool> {
        if requested_fields.is_empty() {
            return Ok(false);
        }
        let existing = self
            .store
            .list_candidates_for_work(run_id, work_item_id)
            .await?;
        let mut official_fields = BTreeSet::new();
        for cand in existing {
            if cand.lossy {
                continue;
            }
            if !candidate_matches_active_auth_scope(&cand.source_kind, &cand.source_id, &cand.auth_scope, active_auth_scopes) {
                continue;
            }
            let tier = parse_source_tier(&cand.source_tier)?;
            if source_tier_rank(tier) < source_tier_rank(MetadataSourceTier::Official) {
                continue;
            }
            let Ok(patch) = serde_json::from_str::<EnrichmentCandidatePatch>(&cand.patch_json)
            else {
                continue;
            };
            if patch.title.is_some() {
                official_fields.insert("title");
            }
            if patch.summary.is_some() {
                official_fields.insert("summary");
            }
            if patch.body_text.is_some() {
                official_fields.insert("body");
                official_fields.insert("body_text");
            }
            if patch.published_ms.is_some() || patch.published_at.is_some() {
                official_fields.insert("published_at");
                official_fields.insert("published_ms");
            }
            if patch.source_url.is_some() {
                official_fields.insert("source_url");
            }
        }
        if official_fields.is_empty() {
            return Ok(false);
        }
        const SCALAR_FIELDS: &[&str] = &[
            "title",
            "summary",
            "body",
            "body_text",
            "published_at",
            "published_ms",
            "source_url",
        ];
        Ok(requested_fields.iter().all(|f| {
            SCALAR_FIELDS.contains(&f.as_str()) && official_fields.contains(f.as_str())
        }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn persist_validated_candidates(
        &self,
        run_id: &str,
        target_id: &str,
        work_item_id: &str,
        provider_id: &str,
        auth_scope_str: &str,
        validated: &[ValidatedCandidate],
        lossy: bool,
    ) -> Result<usize> {
        let canonical_provider = identity::canonical_publication_provider(provider_id)
            .unwrap_or_else(|_| provider_id.to_owned());
        let source_id = format!("provider:{canonical_provider}");
        let mut inserted = 0usize;
        for item in validated {
            let digest = compute_candidate_digest(
                "provider_lookup",
                &source_id,
                Some(&item.canonical_ext),
                &item.patch,
            )?;
            let patch_json = serde_json::to_string(&item.patch).map_err(|_| Error::Schema)?;
            let raw_conf = item.confidence_bps.min(10_000);
            let distance_bps = 10_000u16.saturating_sub(raw_conf);
            let rec = if raw_conf >= 8_500 {
                "strong"
            } else if raw_conf >= 6_500 {
                "medium"
            } else if raw_conf >= 4_000 {
                "low"
            } else {
                "none"
            };
            self.store
                .insert_candidate(
                    run_id,
                    target_id,
                    work_item_id,
                    "provider_lookup",
                    &source_id,
                    auth_scope_str,
                    item.source_tier,
                    item.matched_kind,
                    Some(&item.canonical_ext),
                    raw_conf,
                    distance_bps,
                    raw_conf,
                    lossy,
                    rec,
                    "{}",
                    &patch_json,
                    &digest,
                )
                .await?;
            inserted += 1;
        }
        Ok(inserted)
    }
}

pub(crate) fn validate_auth_scope_for_library(
    scope: &AuthScopeKey,
    run_library_id: &str,
) -> Result<()> {
    let _ = scope.canonical_string()?;
    if let AuthScopeKey::Account { library_id, .. } = scope
        && library_id != run_library_id
    {
        return Err(Error::Invalid(
            "auth_scope library_id does not match run library_id",
        ));
    }
    Ok(())
}

pub(crate) fn canonical_provider_scope_key(provider_id: &str) -> String {
    identity::canonical_publication_provider(provider_id)
        .unwrap_or_else(|_| provider_id.to_owned())
}

pub(crate) fn candidate_matches_active_auth_scope(
    source_kind: &str,
    source_id: &str,
    cand_auth_scope: &str,
    active_auth_scopes: &BTreeMap<String, String>,
) -> bool {
    if source_kind != "provider_lookup" {
        return true;
    }
    let provider_part = source_id.strip_prefix("provider:").unwrap_or(source_id);
    let key = canonical_provider_scope_key(provider_part);
    match active_auth_scopes.get(&key) {
        Some(active) => cand_auth_scope == active,
        None => cand_auth_scope == "anon",
    }
}

fn detect_entry_lossiness(
    entry: &MetadataLookupEntry,
    entry_idx: usize,
    returned_entries: usize,
    truncated: bool,
    max_response_bytes: u32,
) -> Result<(bool, bool)> {
    if entry.status == MetadataLookupStatus::Unavailable
        && entry.diagnostic.as_deref() == Some(OVERSIZED_ENTRY_DIAGNOSTIC)
    {
        return Ok((true, true));
    }
    let entry_bytes = serde_json::to_vec(entry).map_err(|_| Error::Schema)?.len();
    let budget = max_response_bytes as usize;
    let budget_saturated_first =
        entry_idx == 0 && (returned_entries == 1 || truncated) && entry_bytes.saturating_add(512) >= budget;
    let missing_body_with_format = entry
        .candidates
        .iter()
        .any(|c| c.metadata.body_format.is_some() && c.metadata.body_text.is_none());
    Ok((false, budget_saturated_first || missing_body_with_format))
}

fn lossy_entry_covered_fields(candidates: &[MetadataCandidate]) -> Vec<String> {
    let mut covered = BTreeSet::new();
    for cand in candidates {
        let m = &cand.metadata;
        if m.title.is_some() {
            covered.insert("title".to_owned());
        }
        if m.published_ms.is_some() || m.published_day.is_some() {
            covered.insert("published_at".to_owned());
        }
        if m.source_url.is_some() {
            covered.insert("source_url".to_owned());
        }
        if m.content_rating.is_some() {
            covered.insert("content_rating".to_owned());
        }
        if m.is_ai_generated.is_some() {
            covered.insert("is_ai_generated".to_owned());
        }
        // Deliberately OMIT `"*"`, `"body"`, `"body_text"`, `"summary"`, `"ext"`, `"tags"`,
        // `"authors"`, and `"aliases"` on lossy entries because `pack_lookup_response`
        // may have truncated or shed them to stay under `max_response_bytes`.
    }
    covered.into_iter().collect()
}

struct ValidatedCandidate {
    canonical_ext: String,
    source_tier: MetadataSourceTier,
    matched_kind: &'static str,
    confidence_bps: u16,
    patch: EnrichmentCandidatePatch,
}

fn validate_entry_candidates(
    provider_id: &str,
    provider_url_patterns: &[String],
    auth_scope: &AuthScopeKey,
    queried_key: &MetadataLookupKey,
    exact_canonical_key: bool,
    candidates: &[MetadataCandidate],
    lossy: bool,
) -> Result<Vec<ValidatedCandidate>> {
    let canonical_provider = identity::canonical_publication_provider(provider_id)
        .unwrap_or_else(|_| provider_id.to_owned());
    let account_scope = match auth_scope {
        AuthScopeKey::Anonymous => None,
        AuthScopeKey::Account { account_id, .. } => Some(account_id.clone()),
    };

    let mut out = Vec::with_capacity(candidates.len());
    for cand in candidates {
        // P1-9: Reject non-Work candidates when staging Work enrichment candidates.
        if cand.entity_kind != MetadataEntityKind::Work {
            return Err(Error::Evidence(
                "metadata lookup candidate entity_kind must be Work",
            ));
        }
        if cand.canonical_external_id.trim().is_empty() {
            return Err(Error::Evidence(
                "metadata lookup candidate missing canonical_external_id",
            ));
        }
        facts::validate_public_text(&cand.canonical_external_id, "candidate canonical_external_id")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;

        // P1-9: For exact `work_external_id` `CanonicalExternalId` lookups, verify returned
        // canonical identity matches the queried provider AND key byte-for-byte.
        // For unnormalized `ext.clues` lookups (`exact_canonical_key == false`), allow the
        // provider to normalize the raw clue (e.g. `post_id:123` -> `provider:post:123`)
        // while still enforcing provider equivalence or declared host-overlay claim!
        if let MetadataLookupKey::CanonicalExternalId {
            provider: q_prov,
            key: q_key,
        } = queried_key
        {
            if exact_canonical_key {
                if !identity::providers_equivalent(&canonical_provider, q_prov)
                    || cand.canonical_external_id != *q_key
                {
                    return Err(Error::Evidence(
                        "metadata lookup candidate canonical_external_id does not match queried key",
                    ));
                }
            } else if !identity::providers_equivalent(&canonical_provider, q_prov)
                && !url_patterns_claim_clue_provider(provider_url_patterns, q_prov)
            {
                return Err(Error::Evidence(
                    "metadata lookup candidate provider does not match queried clue provider",
                ));
            }
        }

        // P1-4: Validate provenance fields recursively before caching!
        facts::validate_public_text(&cand.provenance.provider_id, "candidate provenance provider")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
        facts::validate_public_text(
            &cand.provenance.endpoint_kind,
            "candidate provenance endpoint_kind",
        )
        .map_err(|e| Error::Catalog(Arc::new(e)))?;
        if let Some(url) = cand.provenance.canonical_url.as_deref() {
            facts::validate_public_url(url, "candidate provenance canonical_url")
                .map_err(|e| Error::Catalog(Arc::new(e)))?;
        }
        if let Some(raw_ref) = cand.provenance.raw_ref.as_deref() {
            facts::validate_public_text(raw_ref, "candidate provenance raw_ref")
                .map_err(|e| Error::Catalog(Arc::new(e)))?;
        }

        let mut patch =
            convert_and_validate_candidate(cand, &canonical_provider, account_scope.clone())?;
        if lossy {
            // Never allow a byte-trimmed `body_text` to stage automatic body replacement!
            patch.body_text = None;
        }
        let scoped_ns = identity::canonical_entity_namespace(
            &canonical_provider,
            &identity::AccountScope::from_optional(account_scope.as_deref())
                .map_err(|e| Error::Catalog(Arc::new(e)))?,
        )
        .unwrap_or_else(|_| canonical_provider.clone());
        let canonical_ext = format!("{scoped_ns}::{}", cand.canonical_external_id);
        out.push(ValidatedCandidate {
            canonical_ext,
            source_tier: cand.source_tier,
            matched_kind: matched_key_kind_str(cand.matched_key),
            confidence_bps: cand.confidence_bps,
            patch,
        });
    }
    Ok(out)
}

fn convert_and_validate_candidate(
    cand: &MetadataCandidate,
    canonical_provider: &str,
    account_scope: Option<String>,
) -> Result<EnrichmentCandidatePatch> {
    let m = &cand.metadata;
    if let Some(title) = &m.title {
        facts::validate_public_text(title, "candidate title")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
    }
    for alias in &m.aliases {
        facts::validate_public_text(alias, "candidate alias")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
    }
    if let Some(summary) = &m.summary {
        facts::validate_public_text(summary, "candidate summary")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
    }
    if let Some(body) = &m.body_text {
        facts::validate_public_text(body, "candidate body_text")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
    }
    if let Some(fmt) = &m.body_format {
        facts::validate_body_format(fmt).map_err(|e| Error::Catalog(Arc::new(e)))?;
    }
    if let Some(day) = &m.published_day {
        facts::validate_public_text(day, "candidate published_day")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
    }
    if let Some(url) = &m.source_url {
        facts::validate_public_url(url, "candidate source_url")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
    }
    let mut ext = serde_json::Map::new();
    if let Some(val) = &m.ext {
        let Some(map) = val.as_object() else {
            return Err(Error::Invalid("candidate ext must be a JSON object"));
        };
        for (k, v) in map {
            ext.insert(k.clone(), v.clone());
        }
    }
    if let Some(rating) = &m.content_rating {
        facts::validate_public_text(rating, "candidate content_rating")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
        ext.insert("content_rating".into(), Value::String(rating.clone()));
    }
    if let Some(is_ai) = m.is_ai_generated {
        ext.insert("is_ai_generated".into(), Value::Bool(is_ai));
    }
    if !ext.is_empty() {
        facts::validate_ext(&ext).map_err(|e| Error::Catalog(Arc::new(e)))?;
    }

    let mut authors = Vec::with_capacity(m.authors.len());
    for author in &m.authors {
        if let Some(ext_id) = author.external_id.as_deref() {
            facts::validate_public_text(ext_id, "candidate author external_id")
                .map_err(|e| Error::Catalog(Arc::new(e)))?;
        }
        facts::validate_public_text(&author.display_name, "candidate author name")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
        if let Some(username) = author.username.as_deref() {
            facts::validate_public_text(username, "candidate author username")
                .map_err(|e| Error::Catalog(Arc::new(e)))?;
        }
        facts::validate_public_text(&author.role, "candidate author role")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
        for alias in &author.aliases {
            facts::validate_public_text(alias, "candidate author alias")
                .map_err(|e| Error::Catalog(Arc::new(e)))?;
        }
        if let Some(url) = &author.source_url {
            facts::validate_public_url(url, "candidate author source_url")
                .map_err(|e| Error::Catalog(Arc::new(e)))?;
        }
        if let Some(a_ext) = &author.ext {
            let Some(map) = a_ext.as_object() else {
                return Err(Error::Invalid("candidate author ext must be a JSON object"));
            };
            facts::validate_ext(map).map_err(|e| Error::Catalog(Arc::new(e)))?;
        }
        authors.push(EnrichmentAuthor {
            external_id: author.external_id.clone(),
            display_name: author.display_name.clone(),
            role: author.role.clone(),
            aliases: author.aliases.clone(),
            source_url: author.source_url.clone(),
        });
    }

    let mut tags = Vec::with_capacity(m.tags.len());
    for tag in &m.tags {
        facts::validate_public_text(&tag.key, "candidate tag key")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
        if let Some(ns) = &tag.namespace {
            facts::validate_public_text(ns, "candidate tag namespace")
                .map_err(|e| Error::Catalog(Arc::new(e)))?;
        }
        if let Some(dn) = &tag.display_name {
            facts::validate_public_text(dn, "candidate tag display_name")
                .map_err(|e| Error::Catalog(Arc::new(e)))?;
        }
        for alias in &tag.aliases {
            facts::validate_public_text(alias, "candidate tag alias")
                .map_err(|e| Error::Catalog(Arc::new(e)))?;
        }
        let mut aliases = tag.aliases.clone();
        if let Some(tr) = &tag.translated_name
            && !aliases.contains(tr)
        {
            facts::validate_public_text(tr, "candidate tag translated_name")
                .map_err(|e| Error::Catalog(Arc::new(e)))?;
            aliases.push(tr.clone());
        }
        tags.push(EnrichmentTag {
            namespace: tag.namespace.clone(),
            key: tag.key.clone(),
            display_name: tag.display_name.clone(),
            aliases,
        });
    }

    for col in &m.collections {
        facts::validate_public_text(&col.title, "candidate collection title")
            .map_err(|e| Error::Catalog(Arc::new(e)))?;
        if let Some(ext_id) = col.external_id.as_deref() {
            facts::validate_public_text(ext_id, "candidate collection external_id")
                .map_err(|e| Error::Catalog(Arc::new(e)))?;
        }
    }

    Ok(EnrichmentCandidatePatch {
        provider_id: Some(canonical_provider.to_owned()),
        canonical_work_external_id: Some(cand.canonical_external_id.clone()),
        account_scope,
        title: m.title.clone(),
        aliases: m.aliases.clone(),
        summary: m.summary.clone(),
        body_text: m.body_text.clone(),
        body_format: m.body_format.clone(),
        published_ms: m.published_ms,
        published_at: m.published_day.clone(),
        source_url: m.source_url.clone(),
        content_rating: m.content_rating.clone(),
        is_ai_generated: m.is_ai_generated,
        authors,
        tags,
        ext,
        field_confidence_bps: cand.field_confidence_bps.clone(),
    })
}

fn filter_and_order_providers(
    providers: Vec<MetadataLookupProviderInfo>,
    requested: &[String],
    policy_order: &[String],
) -> Vec<MetadataLookupProviderInfo> {
    let filter: BTreeSet<&str> = requested.iter().map(String::as_str).collect();
    let mut filtered: Vec<MetadataLookupProviderInfo> = providers
        .into_iter()
        .filter(|p| {
            filter.is_empty()
                || filter.contains(p.provider_id.as_str())
                || identity::canonical_provider_slug(&p.provider_id)
                    .ok()
                    .is_some_and(|slug| filter.contains(slug.as_str()))
        })
        .collect();
    filtered.sort_by(|a, b| {
        let pos_a = policy_order
            .iter()
            .position(|id| identity::providers_equivalent(id, &a.provider_id))
            .unwrap_or(usize::MAX);
        let pos_b = policy_order
            .iter()
            .position(|id| identity::providers_equivalent(id, &b.provider_id))
            .unwrap_or(usize::MAX);
        pos_a
            .cmp(&pos_b)
            .then_with(|| a.provider_id.cmp(&b.provider_id))
    });
    filtered
}

fn resolve_provider_auth_scope(
    provider: &MetadataLookupProviderInfo,
    explicit: &BTreeMap<String, AuthScopeKey>,
    default_scope: &AuthScopeKey,
    allow_anonymous: bool,
) -> Option<AuthScopeKey> {
    let configured = explicit.get(&provider.provider_id).or_else(|| {
        identity::canonical_provider_slug(&provider.provider_id)
            .ok()
            .and_then(|slug| explicit.get(&slug))
    });
    match provider.auth_mode {
        MetadataLookupAuthMode::Anonymous => allow_anonymous.then_some(AuthScopeKey::Anonymous),
        MetadataLookupAuthMode::RequiredAccount => match configured.unwrap_or(default_scope) {
            scope @ AuthScopeKey::Account { .. } => Some(scope.clone()),
            AuthScopeKey::Anonymous => None,
        },
        MetadataLookupAuthMode::OptionalAccount => match configured.unwrap_or(default_scope) {
            scope @ AuthScopeKey::Account { .. } => Some(scope.clone()),
            AuthScopeKey::Anonymous => allow_anonymous.then_some(AuthScopeKey::Anonymous),
        },
    }
}

fn url_patterns_claim_clue_provider(url_patterns: &[String], clue_provider: &str) -> bool {
    let slug = clue_provider.trim().to_ascii_lowercase();
    if slug.len() < 2
        || !slug
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return false;
    }
    let prefix = format!("{slug}.");
    url_patterns.iter().any(|pat| {
        let p = pat.trim().to_ascii_lowercase();
        p.strip_prefix("host:")
            .is_some_and(|host| host.starts_with(&prefix))
    })
}

fn provider_accepts_clue_source(
    provider: &MetadataLookupProviderInfo,
    clue_provider: &str,
    from_clues: bool,
) -> bool {
    identity::providers_equivalent(clue_provider, &provider.provider_id)
        || (from_clues && url_patterns_claim_clue_provider(&provider.url_patterns, clue_provider))
}

fn select_keys_for_provider(
    derived_keys: &[DerivedLookupKey],
    provider: &MetadataLookupProviderInfo,
    auth_scope: &AuthScopeKey,
) -> Vec<(MetadataLookupKey, bool)> {
    let mut out = Vec::new();
    for dk in derived_keys {
        if !provider.key_kinds.contains(&dk.key.kind()) {
            continue;
        }
        // P1-1: Account-scoped canonical Works MUST ONLY be queried under the exact
        // matching `AuthScopeKey::Account { account_id, .. }`!
        if let Some(req_acct) = dk.required_account_scope.as_deref() {
            match auth_scope {
                AuthScopeKey::Account { account_id, .. } if account_id == req_acct => {}
                _ => continue,
            }
        }
        let from_clues = dk.origin == "ext.clues";
        if let Some(target_prov) = dk.target_provider.as_deref()
            && !provider_accepts_clue_source(provider, target_prov, from_clues)
        {
            continue;
        }
        if let MetadataLookupKey::CanonicalExternalId { provider: kp, .. } = &dk.key
            && !provider_accepts_clue_source(provider, kp, from_clues)
        {
            continue;
        }
        if let MetadataLookupKey::Url { url } = &dk.key
            && !provider.url_patterns.is_empty()
            && !url_matches_any_pattern(url, &provider.url_patterns)
        {
            continue;
        }
        out.push((dk.key.clone(), !from_clues));
    }
    out
}

fn select_fetch_cache_write_key(
    provider_id: &str,
    queried_key: &MetadataLookupKey,
    exact_canonical_key: bool,
    base_canonical_key: &str,
    candidates: &[MetadataCandidate],
) -> String {
    if !exact_canonical_key
        && let MetadataLookupKey::CanonicalExternalId {
            provider: q_prov,
            key: q_key,
        } = queried_key
    {
        let canonical_provider = identity::canonical_publication_provider(provider_id)
            .unwrap_or_else(|_| provider_id.to_owned());
        let normalized_or_overlay = !identity::providers_equivalent(&canonical_provider, q_prov)
            || candidates
                .iter()
                .any(|cand| cand.canonical_external_id != *q_key);
        if normalized_or_overlay {
            return format!("clue:{base_canonical_key}");
        }
    }
    base_canonical_key.to_owned()
}

fn url_matches_any_pattern(url: &str, patterns: &[String]) -> bool {
    let Ok(parsed) = url::Url::parse(url) else {
        return false;
    };
    let scheme = parsed.scheme().to_ascii_lowercase();
    let host = parsed.host_str().unwrap_or("").to_ascii_lowercase();
    let authority = match parsed.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.clone(),
    };
    let path_and_query = match parsed.query() {
        Some(q) => format!("{}?{q}", parsed.path()).to_ascii_lowercase(),
        None => parsed.path().to_ascii_lowercase(),
    };
    let full_lower = url.to_ascii_lowercase();
    patterns.iter().any(|pat| {
        let p = pat.trim().to_ascii_lowercase();
        if p.is_empty() || p == "*" {
            return true;
        }
        if let Some(host_pat) = p.strip_prefix("host:") {
            if host_pat.contains('*') {
                glob_matches(host_pat, &host)
            } else {
                host == host_pat || host.ends_with(&format!(".{host_pat}"))
            }
        } else if let Some((pat_scheme, rest)) = p.split_once("://") {
            if pat_scheme != scheme {
                return false;
            }
            let (pat_auth, pat_path) = match rest.find('/') {
                Some(idx) => (&rest[..idx], Some(&rest[idx..])),
                None => (rest, None),
            };
            // Match authority separately from path so wildcards in the host segment
            // can never cross `/` into the path of an unrelated host.
            let auth_target = if pat_auth.contains(':') {
                authority.as_str()
            } else {
                host.as_str()
            };
            let auth_ok = if pat_auth.contains('*') {
                glob_matches(pat_auth, auth_target)
            } else {
                auth_target == pat_auth
            };
            if !auth_ok {
                return false;
            }
            match pat_path {
                Some(pp) => {
                    if pp.contains('*') {
                        glob_matches(pp, &path_and_query)
                    } else if pp.ends_with('/') {
                        path_and_query.starts_with(pp)
                    } else {
                        path_and_query == pp
                    }
                }
                None => true,
            }
        } else if p.contains('*') {
            glob_matches(&p, &host)
        } else {
            host == p || host.ends_with(&format!(".{p}")) || full_lower.contains(&p)
        }
    })
}

/// Linear-time wildcard glob matcher (`*` matches zero or more bytes).
fn glob_matches(pattern: &str, text: &str) -> bool {
    let p = pattern.as_bytes();
    let t = text.as_bytes();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;
    while ti < t.len() {
        if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == b'*' {
            star_pi = Some(pi);
            pi += 1;
            star_ti = ti;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

fn matched_key_kind_str(kind: MetadataLookupKeyKind) -> &'static str {
    match kind {
        MetadataLookupKeyKind::CanonicalExternalId => "canonical_external_id",
        MetadataLookupKeyKind::Url => "url",
        MetadataLookupKeyKind::ContentHash => "content_hash",
        MetadataLookupKeyKind::ReleaseCode => "release_code",
        MetadataLookupKeyKind::TitleHints => "title_hints",
    }
}

#[cfg(test)]
mod pattern_tests {
    use super::*;

    #[test]
    fn url_matches_any_pattern_supports_mid_pattern_wildcards() {
        let patterns = vec![
            "https://mirror*.example.test/v/*".to_owned(),
            "https://*.video.example.test/watch/*".to_owned(),
            "host:api*.example.net".to_owned(),
        ];
        assert!(url_matches_any_pattern(
            "https://mirror36.example.test/v/69q17",
            &patterns
        ));
        assert!(url_matches_any_pattern(
            "https://mirror.example.test/v/abc",
            &patterns
        ));
        assert!(!url_matches_any_pattern(
            "https://mirror36.example.test/other/69q17",
            &patterns
        ));
        assert!(url_matches_any_pattern(
            "https://ja.video.example.test/watch/123",
            &patterns
        ));
        assert!(url_matches_any_pattern(
            "https://api2.example.net/items/9",
            &patterns
        ));
        assert!(!url_matches_any_pattern(
            "https://unrelated.example.org/v/1",
            &patterns
        ));
        // Host wildcards must NEVER match across the `/` authority boundary!
        assert!(!url_matches_any_pattern(
            "https://evil.test/mirror1.example.test/v/123",
            &patterns
        ));
        assert!(!url_matches_any_pattern(
            "https://mirror1.evil.test/example.test/v/123",
            &patterns
        ));
        assert!(!url_matches_any_pattern(
            "https://evil.test/a.video.example.test/watch/123",
            &patterns
        ));
        assert!(!url_matches_any_pattern(
            "http://mirror36.example.test/v/69q17",
            &patterns
        ));
    }

    #[test]
    fn clue_routing_and_normalization_work_without_weakening_exact_work_identity_checks() {
        let generic_web = MetadataLookupProviderInfo {
            provider_id: "trove.browser".into(),
            capability_version: 1,
            rule_version: "v1".into(),
            auth_mode: MetadataLookupAuthMode::Anonymous,
            key_kinds: vec![
                MetadataLookupKeyKind::CanonicalExternalId,
                MetadataLookupKeyKind::Url,
            ],
            max_batch_size: 10,
            url_patterns: vec!["host:video-site.example".into(), "*".into()],
        };
        let site_a = MetadataLookupProviderInfo {
            provider_id: "trove.site-a".into(),
            capability_version: 1,
            rule_version: "v1".into(),
            auth_mode: MetadataLookupAuthMode::Anonymous,
            key_kinds: vec![MetadataLookupKeyKind::CanonicalExternalId],
            max_batch_size: 10,
            url_patterns: vec![],
        };

        let clue_for_site_a = DerivedLookupKey {
            target_provider: Some("site-a".into()),
            required_account_scope: None,
            origin: "ext.clues".into(),
            key: MetadataLookupKey::CanonicalExternalId {
                provider: "site-a".into(),
                key: "post_id:888999".into(),
            },
        };
        let clue_for_overlay = DerivedLookupKey {
            target_provider: Some("video-site".into()),
            required_account_scope: None,
            origin: "ext.clues".into(),
            key: MetadataLookupKey::CanonicalExternalId {
                provider: "video-site".into(),
                key: "video_id:abc123".into(),
            },
        };
        let exact_clue = DerivedLookupKey {
            target_provider: Some("site-a".into()),
            required_account_scope: None,
            origin: "ext.clues.canonical".into(),
            key: MetadataLookupKey::CanonicalExternalId {
                provider: "site-a".into(),
                key: "site-a:post:888999".into(),
            },
        };
        let exact_work = DerivedLookupKey {
            target_provider: Some("trove.site-a".into()),
            required_account_scope: None,
            origin: "work_external_id".into(),
            key: MetadataLookupKey::CanonicalExternalId {
                provider: "trove.site-a".into(),
                key: "site-a:post:888999".into(),
            },
        };

        // Overlay clue routes to generic_web via declared `host:video-site.example` pattern,
        // while `site-a` clue does NOT leak into generic_web!
        let web_keys = select_keys_for_provider(
            &[clue_for_site_a.clone(), clue_for_overlay.clone()],
            &generic_web,
            &AuthScopeKey::Anonymous,
        );
        assert_eq!(web_keys.len(), 1);
        assert_eq!(web_keys[0], (clue_for_overlay.key.clone(), false));

        // Site-A receives its raw clue (`exact_canonical_key = false`), explicit canonical clue
        // (`exact_canonical_key = true`), and exact work key (`exact_canonical_key = true`).
        let a_keys = select_keys_for_provider(
            &[clue_for_site_a.clone(), exact_clue.clone(), exact_work.clone()],
            &site_a,
            &AuthScopeKey::Anonymous,
        );
        assert_eq!(a_keys.len(), 3);
        assert!(!a_keys[0].1);
        assert!(a_keys[1].1);
        assert!(a_keys[2].1);

        // Cache write key partitions normalized clue responses (`clue:...`) from exact
        // canonical refreshes while allowing byte-identical clue hits to share the base key.
        let normalized_cand = MetadataCandidate {
            entity_kind: MetadataEntityKind::Work,
            canonical_external_id: "site-a:post:888999".into(),
            source_tier: MetadataSourceTier::Official,
            matched_key: MetadataLookupKeyKind::CanonicalExternalId,
            confidence_bps: 9800,
            provenance: trove_integration_protocol::MetadataProvenance {
                provider_id: "trove.site-a".into(),
                endpoint_kind: "public_api".into(),
                fetched_at_ms: 1_700_000_000_000,
                canonical_url: None,
                raw_ref: None,
            },
            metadata: Default::default(),
            field_confidence_bps: Default::default(),
        };
        let raw_base = canonical_lookup_key_string(&clue_for_site_a.key).unwrap();
        let norm_cache_key = select_fetch_cache_write_key(
            "trove.site-a",
            &clue_for_site_a.key,
            false,
            &raw_base,
            std::slice::from_ref(&normalized_cand),
        );
        assert_eq!(norm_cache_key, format!("clue:{raw_base}"));
        let exact_base = canonical_lookup_key_string(&exact_work.key).unwrap();
        let exact_cache_key = select_fetch_cache_write_key(
            "trove.site-a",
            &exact_work.key,
            false,
            &exact_base,
            std::slice::from_ref(&normalized_cand),
        );
        assert_eq!(exact_cache_key, exact_base);

        // Clue lookup normalizes `post_id:888999` -> `site-a:post:888999` cleanly!
        assert!(
            validate_entry_candidates(
                "trove.site-a",
                &[],
                &AuthScopeKey::Anonymous,
                &clue_for_site_a.key,
                false,
                std::slice::from_ref(&normalized_cand),
                false,
            )
            .is_ok()
        );

        // Exact work_external_id lookup STILL strictly rejects any key mismatch!
        let swapped = MetadataCandidate {
            canonical_external_id: "site-a:post:999999".into(),
            ..normalized_cand
        };
        assert!(
            validate_entry_candidates(
                "trove.site-a",
                &[],
                &AuthScopeKey::Anonymous,
                &exact_work.key,
                true,
                &[swapped],
                false,
            )
            .is_err()
        );
    }
}
