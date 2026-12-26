//! Host-owned enrichment runtime state, cancellation tracking, and typed RPC handlers
//! for controlled promotion, catalog metadata patching, 4-stage enrichment, and
//! Person / Tag taxonomy graph operations.

use crate::{
    Error, LocalPromotion, Management, Result, WorkMemberPromotionResult, WorkPromotionOutcome,
    WorkPromotionRequest,
    api::*,
    enrichment::{
        AcceptThreshold, ApplyReport, ApplyRequest, ApplyWorkOutcome, AuthScopeKey,
        EnrichmentAuthor, EnrichmentEngine, EnrichmentRunStatus, EnrichmentStore, EnrichmentTag,
        FetchReport, FetchRequest, FieldRoutingPolicy, ManualResolution, MetadataLookupBackend,
        PluginMetadataLookup, PreviewConflict, PreviewDecisionItem, PreviewReport, PreviewRequest,
        ResolveDecisionRequest, ScanReport, ScanRequest,
        apply::{append_author_mutations, append_tag_mutations},
    },
    recently_deleted::TrashScope,
    store,
};
use serde_json::{Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use trove_core::library::{
    ItemMutation, ItemRef,
    catalog::{
        EXTERNAL_ID_PROPERTY, WORK_TYPE, facts,
        person::{MergePersonsResult, PersonIdentityLink},
        projection::{
            PromotionOutcome, PromotionSourceClass, PromotionSourcePolicy, WorkBodyPatch,
            WorkBodyVersion, WorkMetadataPatch,
        },
        taxonomy::{TagRelationAssertion, TagTaxonomyRelation, TaxonomyConflict},
    },
};
use weft_core::{
    files::FileStore,
    items::{ItemVersion, MAX_ITEM_BODY_BYTES},
};
use weft_route::RouteSelection;

const MAX_PROMOTION_METADATA_BYTES: usize = 64 * 1024;
const MAX_POST_PROMOTION_PATCH_BYTES: usize = 512 * 1024;
const MAX_EXT_SET_JSON_BYTES: usize = 64 * 1024;
const MAX_VERSION_JSON_BYTES: usize = 16 * 1024;
const MAX_EXT_UNSET_KEYS: usize = 128;
const MAX_LOCK_FIELDS: usize = 64;
const MAX_ALIASES_PATCH: usize = 64;
const MAX_PATCH_AUTHORS: usize = 64;
const MAX_PATCH_TAGS: usize = 256;
const MAX_SCAN_WORK_IDS: usize = 4_096;
const MAX_SCAN_PROVIDERS: usize = 64;
const MAX_SCAN_LIMIT: u32 = 100_000;
const MAX_FETCH_PROVIDERS: usize = 64;
const MAX_FETCH_FIELDS: usize = 64;
const MAX_FETCH_ACCOUNTS: usize = 64;
const MAX_FETCH_QUERIES: u32 = 100_000;
const MAX_PROMOTION_ARTIFACT_MAP_WORKS: usize = 1_024;
const MAX_PROMOTION_ARTIFACT_MAP_ENTRIES: usize = 256;
const DEFAULT_PLUGIN_LOOKUP_TIMEOUT: Duration = Duration::from_secs(60);

fn catalog_err(err: connectrpc::ConnectError) -> Error {
    Error::Catalog(Arc::new(err))
}

fn require_scope(scope: Option<&TrashScope>, workspace_id: &str) -> Result<()> {
    if let Some(scope) = scope {
        scope.require(workspace_id)?;
    }
    Ok(())
}

#[derive(Default)]
struct RunRegistry {
    active_runs: BTreeMap<String, CancellationToken>,
    cancelling_runs: BTreeMap<String, usize>,
}

/// Host-owned enrichment runtime state embedded inside [`Management`].
pub(crate) struct EnrichmentRuntime {
    promotion_policy: Mutex<PromotionSourcePolicy>,
    data_root: Mutex<Option<PathBuf>>,
    file_store: Mutex<Option<FileStore>>,
    lookup_backend: Mutex<Option<Arc<dyn MetadataLookupBackend>>>,
    routing_policy: Mutex<FieldRoutingPolicy>,
    preset_store: Mutex<Option<EnrichmentStore>>,
    store_slot: tokio::sync::Mutex<Option<EnrichmentStore>>,
    run_registry: Arc<Mutex<RunRegistry>>,
}

impl Default for EnrichmentRuntime {
    fn default() -> Self {
        Self {
            promotion_policy: Mutex::new(PromotionSourcePolicy::standard()),
            data_root: Mutex::new(None),
            file_store: Mutex::new(None),
            lookup_backend: Mutex::new(None),
            routing_policy: Mutex::new(FieldRoutingPolicy::default()),
            preset_store: Mutex::new(None),
            store_slot: tokio::sync::Mutex::new(None),
            run_registry: Arc::new(Mutex::new(RunRegistry::default())),
        }
    }
}

struct ActiveRunGuard {
    run_registry: Arc<Mutex<RunRegistry>>,
    run_id: String,
}

impl Drop for ActiveRunGuard {
    fn drop(&mut self) {
        let mut registry = self.run_registry.lock().expect("enrichment run registry");
        registry.active_runs.remove(&self.run_id);
    }
}

struct CancelRunGuard {
    run_registry: Arc<Mutex<RunRegistry>>,
    run_id: String,
}

impl Drop for CancelRunGuard {
    fn drop(&mut self) {
        let mut registry = self.run_registry.lock().expect("enrichment run registry");
        if let Some(count) = registry.cancelling_runs.get_mut(&self.run_id) {
            if *count <= 1 {
                registry.cancelling_runs.remove(&self.run_id);
            } else {
                *count -= 1;
            }
        }
    }
}

impl Management {
    /// Builder setter for the host-owned [`PromotionSourcePolicy`] (default:
    /// [`PromotionSourcePolicy::standard`], allowing `Local` and `GenericWebPage`).
    pub fn with_promotion_policy(self: Arc<Self>, policy: PromotionSourcePolicy) -> Arc<Self> {
        self.set_promotion_policy(policy);
        self
    }

    /// Replace the host-owned [`PromotionSourcePolicy`].
    pub fn set_promotion_policy(&self, policy: PromotionSourcePolicy) {
        *self
            .enrichment
            .promotion_policy
            .lock()
            .expect("enrichment promotion policy") = policy;
    }

    /// Read a snapshot of the host-owned [`PromotionSourcePolicy`].
    pub fn promotion_policy(&self) -> PromotionSourcePolicy {
        self.enrichment
            .promotion_policy
            .lock()
            .expect("enrichment promotion policy")
            .clone()
    }

    /// Builder setter for the local `<data_root>` hosting `enrichment.sqlite`.
    pub fn with_enrichment_data_root(self: Arc<Self>, data_root: PathBuf) -> Arc<Self> {
        self.set_enrichment_data_root(data_root);
        self
    }

    /// Configure the local `<data_root>` hosting `enrichment.sqlite`.
    pub fn set_enrichment_data_root(&self, data_root: PathBuf) {
        *self
            .enrichment
            .data_root
            .lock()
            .expect("enrichment data root") = Some(data_root);
    }

    /// Builder setter injecting an already-opened [`EnrichmentStore`] (e.g. in tests).
    pub fn with_enrichment_store(self: Arc<Self>, store: EnrichmentStore) -> Arc<Self> {
        self.set_enrichment_store(store);
        self
    }

    /// Inject an already-opened [`EnrichmentStore`].
    pub fn set_enrichment_store(&self, store: EnrichmentStore) {
        *self
            .enrichment
            .preset_store
            .lock()
            .expect("enrichment preset store") = Some(store);
    }

    /// Builder setter injecting a CAS [`FileStore`] used by `EnrichScan` sidecar reading.
    pub fn with_enrichment_file_store(self: Arc<Self>, file_store: FileStore) -> Arc<Self> {
        self.set_enrichment_file_store(file_store);
        self
    }

    /// Configure the CAS [`FileStore`] used by `EnrichScan` sidecar reading.
    pub fn set_enrichment_file_store(&self, file_store: FileStore) {
        *self
            .enrichment
            .file_store
            .lock()
            .expect("enrichment file store") = Some(file_store);
    }

    /// Builder setter injecting an offline/test [`MetadataLookupBackend`] (e.g.
    /// [`crate::enrichment::FixtureMetadataLookup`]). When unset, live RPC calls
    /// dispatch via [`PluginMetadataLookup`] backed by registered plugins + `weft-route`.
    pub fn with_metadata_lookup_backend(
        self: Arc<Self>,
        backend: Arc<dyn MetadataLookupBackend>,
    ) -> Arc<Self> {
        self.set_metadata_lookup_backend(backend);
        self
    }

    /// Configure an explicit [`MetadataLookupBackend`] override.
    pub fn set_metadata_lookup_backend(&self, backend: Arc<dyn MetadataLookupBackend>) {
        *self
            .enrichment
            .lookup_backend
            .lock()
            .expect("enrichment lookup backend") = Some(backend);
    }

    /// Builder setter configuring the default [`FieldRoutingPolicy`] for enrichment runs.
    pub fn with_enrichment_routing_policy(
        self: Arc<Self>,
        policy: FieldRoutingPolicy,
    ) -> Arc<Self> {
        self.set_enrichment_routing_policy(policy);
        self
    }

    /// Configure the default [`FieldRoutingPolicy`] for enrichment runs.
    pub fn set_enrichment_routing_policy(&self, policy: FieldRoutingPolicy) {
        *self
            .enrichment
            .routing_policy
            .lock()
            .expect("enrichment routing policy") = policy;
    }

    /// Lazily open or return the host's local `<data_root>/enrichment.sqlite` handle.
    pub async fn enrichment_store(&self) -> Result<EnrichmentStore> {
        let _open_guard = self.acquire_owner_generation_guard()?;
        // Standby and fenced hosts must never open or mutate `enrichment.sqlite`.
        self.store.verify_sidecar_writable().await?;
        if let Some(preset) = self
            .enrichment
            .preset_store
            .lock()
            .expect("enrichment preset store")
            .clone()
        {
            return Ok(preset.with_management_owner(&self.store, self.owner_gate.clone()));
        }
        let mut slot = self.enrichment.store_slot.lock().await;
        if let Some(existing) = slot.as_ref() {
            return Ok(existing.clone());
        }
        if let Some(preset) = self
            .enrichment
            .preset_store
            .lock()
            .expect("enrichment preset store")
            .clone()
        {
            return Ok(preset.with_management_owner(&self.store, self.owner_gate.clone()));
        }
        let root = self
            .enrichment
            .data_root
            .lock()
            .expect("enrichment data root")
            .clone()
            .or_else(|| {
                self.store
                    .operations
                    .as_ref()
                    .and_then(|ops| ops.logs.parent().map(std::path::Path::to_path_buf))
            })
            .ok_or(Error::Invalid("enrichment data_root is not configured"))?;
        let opened = EnrichmentStore::open_in_data_root(&root)
            .await?
            .with_management_owner(&self.store, self.owner_gate.clone());
        *slot = Some(opened.clone());
        Ok(opened)
    }

    pub(crate) fn cancel_enrichment_runs(&self) {
        let registry = self
            .enrichment
            .run_registry
            .lock()
            .expect("enrichment run registry");
        for token in registry.active_runs.values() {
            token.cancel();
        }
    }

    pub(crate) async fn close_enrichment(&self) {
        self.cancel_enrichment_runs();
        let opened = self.enrichment.store_slot.lock().await.take();
        if let Some(store) = opened
            && let Err(error) = store.close().await
        {
            self.retain_fault(error, "close_enrichment");
        }
    }

    async fn enrichment_file_store(&self) -> Option<FileStore> {
        if let Some(existing) = self
            .enrichment
            .file_store
            .lock()
            .expect("enrichment file store")
            .clone()
        {
            return Some(existing);
        }
        let cas_path = self.store.operations.as_ref().map(|ops| ops.cas.clone())?;
        if !cas_path.exists() {
            return None;
        }
        let opened = tokio::task::spawn_blocking(move || FileStore::open(&cas_path))
            .await
            .ok()?
            .ok()?;
        let mut slot = self
            .enrichment
            .file_store
            .lock()
            .expect("enrichment file store");
        Some(slot.get_or_insert(opened).clone())
    }

    fn enrichment_routing_policy(&self) -> FieldRoutingPolicy {
        self.enrichment
            .routing_policy
            .lock()
            .expect("enrichment routing policy")
            .clone()
    }

    fn build_lookup_backend(
        self: &Arc<Self>,
        route_selection: RouteSelection,
    ) -> Arc<dyn MetadataLookupBackend> {
        if let Some(injected) = self
            .enrichment
            .lookup_backend
            .lock()
            .expect("enrichment lookup backend")
            .clone()
        {
            return injected;
        }
        Arc::new(PluginMetadataLookup::new(
            self.clone(),
            route_selection,
            DEFAULT_PLUGIN_LOOKUP_TIMEOUT,
        ))
    }

    fn acquire_run_token(
        &self,
        run_id: &str,
        gen_guard: &super::lifecycle::OwnerGenerationGuard,
    ) -> Result<(CancellationToken, ActiveRunGuard)> {
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let mut registry = self
            .enrichment
            .run_registry
            .lock()
            .expect("enrichment run registry");
        if registry.cancelling_runs.contains_key(run_id) {
            return Err(catalog_err(connectrpc::ConnectError::failed_precondition(
                "enrichment run is being cancelled",
            )));
        }
        if registry.active_runs.contains_key(run_id) {
            return Err(Error::Conflict);
        }
        let token = gen_guard.cancel_token().child_token();
        registry
            .active_runs
            .insert(run_id.to_owned(), token.clone());
        Ok((
            token,
            ActiveRunGuard {
                run_registry: self.enrichment.run_registry.clone(),
                run_id: run_id.to_owned(),
            },
        ))
    }

    fn begin_run_cancel(&self, run_id: &str) -> CancelRunGuard {
        let mut registry = self
            .enrichment
            .run_registry
            .lock()
            .expect("enrichment run registry");
        *registry
            .cancelling_runs
            .entry(run_id.to_owned())
            .or_insert(0) += 1;
        if let Some(token) = registry.active_runs.get(run_id) {
            token.cancel();
        }
        CancelRunGuard {
            run_registry: self.enrichment.run_registry.clone(),
            run_id: run_id.to_owned(),
        }
    }

    async fn resolve_account_bindings(
        &self,
        library_id: &str,
        bindings: &[EnrichAccountBinding],
    ) -> Result<BTreeMap<String, AuthScopeKey>> {
        if bindings.len() > MAX_FETCH_ACCOUNTS {
            return Err(Error::Invalid("too many enrichment account bindings"));
        }
        let mut out = BTreeMap::new();
        for binding in bindings {
            store::known_fields(binding)?;
            store::text(&binding.provider, 128)?;
            store::text(&binding.account_id, 256)?;
            let credential_revision = if binding.credential_revision > 0 {
                binding.credential_revision
            } else if store::uuid(&binding.account_id).is_ok() {
                match self.store.credential_state(&binding.account_id).await {
                    Ok(status) if status.present && status.revision > 0 => status.revision,
                    _ => 0,
                }
            } else {
                0
            };
            let scope = AuthScopeKey::Account {
                library_id: library_id.to_owned(),
                account_id: binding.account_id.clone(),
                credential_revision,
            };
            scope.canonical_string()?;
            if out.insert(binding.provider.clone(), scope).is_some() {
                return Err(Error::Invalid(
                    "duplicate provider entry in enrichment account bindings",
                ));
            }
        }
        Ok(out)
    }

    // --- 1. Promotion & Catalog Metadata Patching ---

    pub(crate) async fn rpc_promote_local_member(
        &self,
        scope: Option<&TrashScope>,
        request: PromoteLocalMemberRequest,
    ) -> Result<PromoteLocalMemberResponse> {
        let _work = self.admit_work()?;
        store::known_fields(&request)?;
        store::text(&request.workspace_id, 256)?;
        require_scope(scope, &request.workspace_id)?;
        store::uuid(&request.source_artifact_id)?;
        store::text(&request.provider, 128)?;
        if request.metadata_json.is_empty()
            || request.metadata_json.len() > MAX_PROMOTION_METADATA_BYTES
        {
            return Err(Error::Invalid(
                "promotion metadata_json must be non-empty and within 64 KiB",
            ));
        }
        if let Some(acct) = request.account_scope.as_deref() {
            store::text(acct, 256)?;
        }
        let policy = self.promotion_policy();
        let outcome = self
            .promote_member_with_policy(
                LocalPromotion {
                    workspace_id: &request.workspace_id,
                    source_artifact_id: &request.source_artifact_id,
                    provider: &request.provider,
                    metadata_json: &request.metadata_json,
                    view: None,
                    account_scope: request.account_scope.as_deref(),
                },
                &policy,
            )
            .await?;
        Ok(encode_promotion_outcome(outcome))
    }

    pub(crate) async fn rpc_promote_work(
        &self,
        scope: Option<&TrashScope>,
        request: PromoteWorkRequest,
    ) -> Result<PromoteWorkResponse> {
        let _work = self.admit_work()?;
        store::known_fields(&request)?;
        store::text(&request.workspace_id, 256)?;
        require_scope(scope, &request.workspace_id)?;
        store::uuid(&request.source_work_id)?;
        store::text(&request.provider, 128)?;
        store::text(&request.target_work_external_id, 2048)?;
        if request.artifact_media_map.len() > MAX_PROMOTION_ARTIFACT_MAP_ENTRIES {
            return Err(Error::Invalid("artifact_media_map exceeds limit"));
        }
        let mut artifact_media_map = BTreeMap::new();
        for (art_id, media_ext) in &request.artifact_media_map {
            store::uuid(art_id)?;
            store::text(media_ext, 2048)?;
            artifact_media_map.insert(art_id.clone(), media_ext.clone());
        }
        if let Some(title) = request.work_title.as_deref() {
            store::text(title, 4096)?;
            facts::validate_public_text(title, "promotion work title").map_err(catalog_err)?;
        }
        if let Some(acct) = request.account_scope.as_deref() {
            store::text(acct, 256)?;
        }
        let post_patch: Option<WorkMetadataPatch> = match request.post_promotion_patch_json.as_ref()
        {
            Some(bytes) => {
                if bytes.is_empty() || bytes.len() > MAX_POST_PROMOTION_PATCH_BYTES {
                    return Err(Error::Invalid(
                        "post_promotion_patch_json must be non-empty and within 512 KiB",
                    ));
                }
                let parsed: WorkMetadataPatch = serde_json::from_slice(bytes)
                    .map_err(|_| Error::Invalid("invalid post_promotion_patch_json"))?;
                if parsed.force_locked || !parsed.unlock_fields.is_empty() {
                    return Err(Error::Invalid(
                        "post_promotion_patch_json cannot set force_locked or unlock_fields",
                    ));
                }
                parsed.validate().map_err(catalog_err)?;
                Some(parsed)
            }
            None => None,
        };
        let policy = self.promotion_policy();
        let outcome = self
            .promote_work(WorkPromotionRequest {
                workspace_id: &request.workspace_id,
                source_work_id: &request.source_work_id,
                provider: &request.provider,
                target_work_external_id: &request.target_work_external_id,
                artifact_media_map: &artifact_media_map,
                work_title: request.work_title.as_deref(),
                artifact_metadata_json: None,
                post_promotion_patch: post_patch.as_ref(),
                view: None,
                account_scope: request.account_scope.as_deref(),
                policy: &policy,
                dry_run: request.dry_run,
            })
            .await?;
        Ok(encode_work_promotion_outcome(outcome))
    }

    pub(crate) async fn rpc_patch_catalog_metadata(
        &self,
        scope: Option<&TrashScope>,
        request: PatchCatalogMetadataRequest,
        allow_lock_override: bool,
    ) -> Result<PatchCatalogMetadataResponse> {
        store::known_fields(&request)?;
        store::text(&request.workspace_id, 256)?;
        require_scope(scope, &request.workspace_id)?;
        let (gen_guard, _work) = if request.dry_run {
            (None, None)
        } else {
            let gen_guard = self.acquire_owner_generation_guard()?;
            let work = self.admit_work()?;
            (Some(gen_guard), Some(work))
        };
        store::uuid(&request.item_id)?;
        if (request.force_locked || !request.unlock_fields.is_empty()) && !allow_lock_override {
            return Err(catalog_err(connectrpc::ConnectError::permission_denied(
                "catalog lock override (force_locked / unlock_fields) requires local operator or explicit host authorization",
            )));
        }
        if request.body_text.is_some() && request.retire_body {
            return Err(Error::Invalid(
                "body_text and retire_body are mutually exclusive",
            ));
        }
        if let Some(body) = request.body_text.as_deref() {
            if body.len() > MAX_ITEM_BODY_BYTES {
                return Err(Error::Invalid("body_text exceeds MAX_ITEM_BODY_BYTES"));
            }
            facts::validate_public_text(body, "work body").map_err(catalog_err)?;
        }
        if request.ext_unset.len() > MAX_EXT_UNSET_KEYS {
            return Err(Error::Invalid("ext_unset exceeds maximum key count"));
        }
        for key in &request.ext_unset {
            store::text(key, 128)?;
        }
        if request.lock_fields.len() > MAX_LOCK_FIELDS
            || request.unlock_fields.len() > MAX_LOCK_FIELDS
        {
            return Err(Error::Invalid("locked field list exceeds maximum count"));
        }
        if request.aliases.len() > MAX_ALIASES_PATCH {
            return Err(Error::Invalid("aliases exceeds maximum count"));
        }
        if request.authors.len() > MAX_PATCH_AUTHORS {
            return Err(Error::Invalid("authors exceeds maximum count"));
        }
        if request.tags.len() > MAX_PATCH_TAGS {
            return Err(Error::Invalid("tags exceeds maximum count"));
        }
        if let Some(prov) = request.assertion_provider.as_deref() {
            store::text(prov, 128)?;
        }

        let ext_set: Map<String, Value> = match request.ext_set_json.as_ref() {
            Some(bytes) => {
                if bytes.is_empty()
                    || bytes.len() > MAX_EXT_SET_JSON_BYTES
                    || std::str::from_utf8(bytes)
                        .map(str::trim)
                        .unwrap_or("")
                        .is_empty()
                {
                    return Err(Error::Invalid(
                        "ext_set_json must be non-empty JSON within 64 KiB",
                    ));
                }
                let parsed: Value = serde_json::from_slice(bytes)
                    .map_err(|_| Error::Invalid("invalid ext_set_json"))?;
                let Value::Object(map) = parsed else {
                    return Err(Error::Invalid("ext_set_json must be a JSON object"));
                };
                map
            }
            None => Map::new(),
        };

        let expected_graph_version: Option<ItemVersion> =
            match request.expected_graph_version_json.as_ref() {
                Some(bytes) => {
                    if bytes.is_empty()
                        || bytes.len() > MAX_VERSION_JSON_BYTES
                        || std::str::from_utf8(bytes)
                            .map(str::trim)
                            .unwrap_or("")
                            .is_empty()
                    {
                        return Err(Error::Invalid(
                            "expected_graph_version_json must be non-empty JSON within 16 KiB",
                        ));
                    }
                    let ver: ItemVersion = serde_json::from_slice(bytes)
                        .map_err(|_| Error::Invalid("invalid expected_graph_version_json"))?;
                    Some(ver)
                }
                None => None,
            };

        let expected_body_version: Option<WorkBodyVersion> =
            match request.expected_body_version_json.as_ref() {
                Some(bytes) => {
                    if bytes.is_empty()
                        || bytes.len() > MAX_VERSION_JSON_BYTES
                        || std::str::from_utf8(bytes)
                            .map(str::trim)
                            .unwrap_or("")
                            .is_empty()
                    {
                        return Err(Error::Invalid(
                            "expected_body_version_json must be non-empty JSON within 16 KiB",
                        ));
                    }
                    let ver: WorkBodyVersion = serde_json::from_slice(bytes)
                        .map_err(|_| Error::Invalid("invalid expected_body_version_json"))?;
                    Some(ver)
                }
                None => None,
            };

        let mut authors = Vec::with_capacity(request.authors.len());
        for a in &request.authors {
            store::known_fields(a)?;
            store::text(&a.display_name, 512)?;
            facts::validate_public_text(&a.display_name, "patch author name")
                .map_err(catalog_err)?;
            let role = if a.role.trim().is_empty() {
                "author".to_owned()
            } else {
                store::text(&a.role, 128)?;
                facts::validate_public_text(&a.role, "patch author role").map_err(catalog_err)?;
                a.role.trim().to_owned()
            };
            if let Some(ext_id) = a.external_id.as_deref() {
                store::text(ext_id, 512)?;
                facts::validate_public_text(ext_id, "patch author external_id")
                    .map_err(catalog_err)?;
            }
            for alias in &a.aliases {
                store::text(alias, 512)?;
                facts::validate_public_text(alias, "patch author alias").map_err(catalog_err)?;
            }
            if let Some(url) = a.source_url.as_deref() {
                facts::validate_public_url(url, "patch author url").map_err(catalog_err)?;
            }
            authors.push(EnrichmentAuthor {
                external_id: a.external_id.clone(),
                display_name: a.display_name.clone(),
                role,
                aliases: a.aliases.clone(),
                source_url: a.source_url.clone(),
            });
        }

        let mut tags = Vec::with_capacity(request.tags.len());
        for t in &request.tags {
            store::known_fields(t)?;
            store::text(&t.key, 256)?;
            facts::validate_public_text(&t.key, "patch tag key").map_err(catalog_err)?;
            if let Some(ns) = t.namespace.as_deref() {
                store::text(ns, 128)?;
                facts::validate_public_text(ns, "patch tag namespace").map_err(catalog_err)?;
            }
            if let Some(dn) = t.display_name.as_deref() {
                store::text(dn, 256)?;
                facts::validate_public_text(dn, "patch tag display_name").map_err(catalog_err)?;
            }
            for alias in &t.aliases {
                store::text(alias, 256)?;
                facts::validate_public_text(alias, "patch tag alias").map_err(catalog_err)?;
            }
            tags.push(EnrichmentTag {
                namespace: t.namespace.clone(),
                key: t.key.clone(),
                display_name: t.display_name.clone(),
                aliases: t.aliases.clone(),
            });
        }

        let touches_conflict_fields = !request.dry_run
            && (request.body_text.is_some()
                || request.retire_body
                || request.body_format.is_some()
                || request.summary.is_some()
                || !request.lock_fields.is_empty()
                || !request.unlock_fields.is_empty()
                || request.force_locked);
        let projection_lock =
            touches_conflict_fields.then(|| self.projection_lock(&request.workspace_id));
        let projection_guard = match &projection_lock {
            Some(lock) => Some(lock.lock().await),
            None => None,
        };
        if let Some(guard) = gen_guard.as_ref() {
            guard.verify_local_active(&self.store.writer_fence)?;
        }

        let library = self.store.library(&request.workspace_id)?;
        let catalog = library.catalog();
        let observed_version = library.state().await.map_err(catalog_err)?.applied_version;
        if let Some(expected) = &expected_graph_version
            && observed_version != *expected
        {
            return Err(catalog_err(connectrpc::ConnectError::aborted(
                "catalog graph version changed before patch",
            )));
        }

        let item = catalog
            .get(request.item_id.clone())
            .await
            .map_err(catalog_err)?;
        if !item.summary.alive {
            return Err(catalog_err(connectrpc::ConnectError::invalid_argument(
                "target catalog item is not alive",
            )));
        }

        let is_work = item.summary.types.iter().any(|t| t == WORK_TYPE);
        if !is_work {
            // For non-work catalog items (e.g. Tag, Person, PublicIdentity), only `ext`
            // patching is supported via `PatchCatalogMetadata`.
            let has_work_only = request.title.is_some()
                || request.summary.is_some()
                || request.body_text.is_some()
                || request.retire_body
                || request.body_format.is_some()
                || request.published_ms.is_some()
                || request.published_at.is_some()
                || request.source_url.is_some()
                || request.source_host.is_some()
                || request.is_paid.is_some()
                || request.visibility.is_some()
                || request.rating100.is_some()
                || request.user_note.is_some()
                || !request.aliases.is_empty()
                || !request.lock_fields.is_empty()
                || !request.unlock_fields.is_empty()
                || expected_body_version.is_some()
                || !authors.is_empty()
                || !tags.is_empty();
            if has_work_only {
                return Err(catalog_err(connectrpc::ConnectError::invalid_argument(
                    "work metadata fields require an alive trove:work item",
                )));
            }
            let existing_ext = item
                .properties
                .get(facts::EXT_PROPERTY)
                .and_then(Value::as_object);
            let ext_muts = facts::ext_patch_and_unset_mutations(
                ItemRef::Id(request.item_id.clone()),
                existing_ext,
                &ext_set,
                &request.ext_unset,
            )
            .map_err(catalog_err)?;
            let mut applied_fields = Vec::new();
            if !ext_muts.is_empty() {
                for k in ext_set.keys() {
                    applied_fields.push(format!("ext.{k}"));
                }
                for k in &request.ext_unset {
                    if existing_ext.is_some_and(|m| m.contains_key(k)) {
                        applied_fields.push(format!("ext.{k}"));
                    }
                }
                applied_fields.sort();
                applied_fields.dedup();
            }
            let changed = !ext_muts.is_empty();
            let final_version = if request.dry_run || !changed {
                observed_version
            } else {
                if let Some(guard) = gen_guard.as_ref() {
                    guard.verify_local_active(&self.store.writer_fence)?;
                }
                let payload = serde_json::to_vec(&(&observed_version, &request.item_id, &ext_muts))
                    .map_err(|_| Error::Schema)?;
                let cmd = format!("trove:catalog:item-ext-patch:{}", blake3::hash(&payload));
                match library.apply(cmd, Some(observed_version), ext_muts).await {
                    Ok(receipt) => receipt.state.applied_version,
                    Err(err) => {
                        if err.code == connectrpc::ErrorCode::FailedPrecondition
                            && self.store.verify_sidecar_writable().await.is_err()
                        {
                            return Err(Error::Fenced);
                        }
                        return Err(catalog_err(err));
                    }
                }
            };
            return Ok(PatchCatalogMetadataResponse {
                item_id: request.item_id,
                applied_fields,
                skipped_locked_fields: Vec::new(),
                work_body_id: None,
                graph_version_json: serde_json::to_vec(&final_version)
                    .map_err(|_| Error::Schema)?,
                changed,
                dry_run: request.dry_run,
                ..Default::default()
            });
        }

        let body = if request.retire_body {
            WorkBodyPatch::Retire
        } else if let Some(text) = request.body_text {
            WorkBodyPatch::Set { text }
        } else {
            WorkBodyPatch::Unchanged
        };
        let patch = WorkMetadataPatch {
            title: request.title,
            summary: request.summary,
            suppress_body_summary: false,
            body,
            body_format: request.body_format,
            published_at: request.published_at,
            published_at_ms: request.published_ms,
            source_url: request.source_url,
            source_host: request.source_host,
            is_paid: request.is_paid,
            visibility: request.visibility,
            rating100: request.rating100,
            clear_rating100: false,
            user_note: request.user_note,
            aliases: (!request.aliases.is_empty()).then_some(request.aliases),
            ext_set,
            ext_unset: request.ext_unset,
            lock_fields: request.lock_fields,
            unlock_fields: request.unlock_fields,
            force_locked: request.force_locked,
        };

        let pinned_graph_version =
            expected_graph_version.unwrap_or_else(|| observed_version.clone());

        let locked = facts::read_locked_fields(&item);
        let mut skipped_locked: BTreeSet<String> = BTreeSet::new();
        if !authors.is_empty() && !patch.force_locked && facts::is_field_locked(&locked, "authors")
        {
            skipped_locked.insert("authors".to_owned());
            authors.clear();
        }
        if !tags.is_empty() && !patch.force_locked && facts::is_field_locked(&locked, "tags") {
            skipped_locked.insert("tags".to_owned());
            tags.clear();
        }

        let provider_slug = request
            .assertion_provider
            .as_deref()
            .or_else(|| {
                item.properties
                    .get(facts::SOURCE_PROVIDER)
                    .and_then(Value::as_str)
            })
            .unwrap_or("local")
            .to_owned();

        let mut rel_mutations: Vec<ItemMutation> = Vec::new();
        let mut rel_applied_fields: Vec<String> = Vec::new();
        // Only an explicit source assertion may turn an operator-supplied
        // reference patch into graph edges. Use the same plan for dry-run.
        if let (Some(provider), Some(refs)) = (
            request.assertion_provider.as_deref(),
            patch.ext_set.get("references"),
        ) && (patch.force_locked
            || (!facts::is_field_locked(&locked, "ext.references")
                && !facts::is_field_locked(&locked, "ext")))
        {
            rel_mutations = catalog
                .provider_reference_mutations(&request.item_id, &item.properties, refs, provider)
                .await
                .map_err(catalog_err)?;
            if !rel_mutations.is_empty() {
                rel_applied_fields.push("ext.references".to_owned());
            }
        }
        if !tags.is_empty() {
            let before = rel_mutations.len();
            append_tag_mutations(
                &library,
                &request.item_id,
                &provider_slug,
                &tags,
                "rpc-patch",
                &mut rel_mutations,
            )
            .await?;
            if rel_mutations.len() > before {
                rel_applied_fields.push("tags".to_owned());
            }
        }
        if !authors.is_empty() {
            let before = rel_mutations.len();
            append_author_mutations(
                &library,
                &request.item_id,
                &provider_slug,
                &authors,
                "rpc-patch",
                &mut rel_mutations,
            )
            .await?;
            if rel_mutations.len() > before {
                rel_applied_fields.push("authors".to_owned());
            }
        }

        if request.dry_run {
            let planned = catalog
                .plan_work_metadata_patch(
                    &request.item_id,
                    &patch,
                    expected_body_version.as_ref(),
                    None,
                )
                .await
                .map_err(catalog_err)?;
            for f in planned.skipped_locked_fields {
                skipped_locked.insert(f);
            }
            let mut applied_fields = planned.applied_fields;
            applied_fields.extend(rel_applied_fields);
            applied_fields.sort();
            applied_fields.dedup();
            let work_body_id = if request.retire_body || planned.created_body_temp_id.is_some() {
                None
            } else {
                planned.existing_body_id
            };
            let changed = !planned.mutations.is_empty()
                || planned.pending_body_text.is_some()
                || !rel_mutations.is_empty();
            return Ok(PatchCatalogMetadataResponse {
                item_id: request.item_id,
                applied_fields,
                skipped_locked_fields: skipped_locked.into_iter().collect(),
                work_body_id,
                graph_version_json: serde_json::to_vec(&observed_version)
                    .map_err(|_| Error::Schema)?,
                changed,
                dry_run: true,
                ..Default::default()
            });
        }

        let has_rel_mutations = !rel_mutations.is_empty();
        let lock_fields_requested = !patch.lock_fields.is_empty();
        let unlock_body_requested = allow_lock_override
            && patch.unlock_fields.iter().any(|f| f == "body")
            && matches!(patch.body, WorkBodyPatch::Unchanged)
            && patch.summary.is_none();
        let unlock_summary_requested = patch.unlock_fields.iter().any(|f| f == "summary");
        if let Some(guard) = gen_guard.as_ref() {
            guard.verify_local_active(&self.store.writer_fence)?;
        }
        let patch_result = match catalog
            .patch_work_metadata_with_extra_mutations(
                &request.item_id,
                &patch,
                rel_mutations,
                Some(pinned_graph_version),
                expected_body_version.as_ref(),
            )
            .await
        {
            Ok(result) => result,
            Err(err) => {
                if err.code == connectrpc::ErrorCode::FailedPrecondition
                    && self.store.verify_sidecar_writable().await.is_err()
                {
                    return Err(Error::Fenced);
                }
                return Err(catalog_err(err));
            }
        };

        let mut affected_to_wake = Vec::new();
        if lock_fields_requested || unlock_body_requested {
            let item_work_key = item
                .properties
                .get(EXTERNAL_ID_PROPERTY)
                .and_then(Value::as_str);
            let active_fences = self
                .store
                .work_body_conflict_fences_for_work_item_or_key(
                    &request.workspace_id,
                    &request.item_id,
                    item_work_key,
                )
                .await?;
            if !active_fences.is_empty() {
                let post_item = catalog
                    .get(request.item_id.clone())
                    .await
                    .map_err(catalog_err)?;
                let post_locked = facts::read_locked_fields(&post_item);
                let post_body_unlocked = !facts::is_field_locked(&post_locked, "body");
                let post_summary_unlocked = !facts::is_field_locked(&post_locked, "summary");
                for fence in active_fences {
                    let origin_state = self
                        .store
                        .target_projection_body_state(
                            &fence.workspace_id,
                            &fence.command_id,
                            &fence.target_key,
                        )
                        .await?;
                    let resolved_by_lock = lock_fields_requested
                        && catalog
                            .is_work_body_conflict_resolved_by_lock(
                                &request.item_id,
                                origin_state.as_ref().map(|s| &s.baseline),
                            )
                            .await
                            .map_err(catalog_err)?;
                    let summary_matches_origin = origin_state.as_ref().is_some_and(|s| {
                        let current_summary_hash = post_item
                            .properties
                            .get(facts::SUMMARY_PROPERTY)
                            .and_then(Value::as_str)
                            .map(|text| blake3::hash(text.as_bytes()).to_hex().to_string());
                        current_summary_hash == s.baseline.initial_summary_hash
                            || current_summary_hash == s.baseline.expected_provider_summary_hash
                    });
                    let resolved_by_explicit_unlock = unlock_body_requested
                        && post_body_unlocked
                        && (post_summary_unlocked || summary_matches_origin)
                        && (unlock_summary_requested || summary_matches_origin);
                    if (resolved_by_lock || resolved_by_explicit_unlock)
                        && let Some(affected) = self
                            .store
                            .clear_work_body_conflict_atomically(
                                &request.workspace_id,
                                &fence.work_key,
                                &fence.conflict_id,
                            )
                            .await?
                    {
                        affected_to_wake.extend(affected);
                    }
                }
            }
        }
        drop(projection_guard);
        if !affected_to_wake.is_empty() {
            self.wake_after_body_conflict_resolution(&affected_to_wake)
                .await;
        }

        let mut applied_fields = patch_result.applied_fields;
        if has_rel_mutations {
            applied_fields.extend(rel_applied_fields);
        }
        applied_fields.sort();
        applied_fields.dedup();
        for f in patch_result.skipped_locked_fields {
            skipped_locked.insert(f);
        }

        Ok(PatchCatalogMetadataResponse {
            item_id: request.item_id,
            applied_fields,
            skipped_locked_fields: skipped_locked.into_iter().collect(),
            work_body_id: patch_result.work_body_id,
            graph_version_json: serde_json::to_vec(&patch_result.graph_version)
                .map_err(|_| Error::Schema)?,
            changed: patch_result.changed,
            dry_run: false,
            ..Default::default()
        })
    }

    // --- 2. 4-Stage Enrichment Pipeline ---

    pub(crate) async fn rpc_enrich_scan(
        self: &Arc<Self>,
        scope: Option<&TrashScope>,
        request: EnrichScanRequest,
    ) -> Result<EnrichScanResponse> {
        let gen_guard = self.acquire_owner_generation_guard()?;
        let _work = self.admit_work()?;
        store::known_fields(&request)?;
        store::text(&request.workspace_id, 256)?;
        require_scope(scope, &request.workspace_id)?;
        if request.work_ids.len() > MAX_SCAN_WORK_IDS {
            return Err(Error::Invalid("work_ids exceeds limit"));
        }
        for id in &request.work_ids {
            store::uuid(id)?;
        }
        if request.source_providers.len() > MAX_SCAN_PROVIDERS {
            return Err(Error::Invalid("source_providers exceeds limit"));
        }
        for provider in &request.source_providers {
            store::text(provider, 128)?;
        }
        let limit = match request.limit {
            Some(0) => return Err(Error::Invalid("scan limit must be positive")),
            Some(n) if n > MAX_SCAN_LIMIT => {
                return Err(Error::Invalid("scan limit exceeds maximum"));
            }
            Some(n) => Some(n as usize),
            None => None,
        };
        if let Some(resume_id) = request.resume_run_id.as_deref() {
            store::uuid(resume_id)?;
        }

        let (skip_sidecars, skip_archives) =
            resolve_scan_source_filters(request.from_sidecars, request.from_archives);
        let library = self.store.library(&request.workspace_id)?;
        let routing_policy = self.enrichment_routing_policy();
        let mut scan_request = ScanRequest {
            work_ids: request.work_ids,
            source_providers: request.source_providers,
            limit,
            pure_meta_only: request.pure_meta_only,
            resume_run_id: request.resume_run_id.clone(),
            skip_sidecars,
            skip_archives,
        };

        let (store, token, _guard, run_id) = if let Some(resume_id) = request.resume_run_id {
            let (tok, guard) = self.acquire_run_token(&resume_id, &gen_guard)?;
            let store = self.enrichment_store().await?;
            let existing = store.require_run(&resume_id).await?;
            if existing.library_id != request.workspace_id {
                return Err(Error::Conflict);
            }
            if existing.state == "cancelled" {
                return Err(catalog_err(connectrpc::ConnectError::failed_precondition(
                    "enrichment run has been cancelled",
                )));
            }
            (store, tok, guard, resume_id)
        } else {
            let store = self.enrichment_store().await?;
            let options_json = serde_json::to_string(&scan_request).map_err(|_| Error::Schema)?;
            let route_policy_json =
                serde_json::to_string(&routing_policy).map_err(|_| Error::Schema)?;
            let mode = if scan_request.pure_meta_only {
                "pure_meta_only"
            } else {
                "full"
            };
            let created = store
                .create_run(
                    &request.workspace_id,
                    mode,
                    &route_policy_json,
                    &options_json,
                )
                .await?;
            let (tok, guard) = self.acquire_run_token(&created.run_id, &gen_guard)?;
            (store, tok, guard, created.run_id)
        };
        scan_request.resume_run_id = Some(run_id);

        let mut engine = EnrichmentEngine::new(store)
            .with_routing_policy(routing_policy)
            .with_promotion_policy(self.promotion_policy())
            .with_cancellation(token);
        if let Some(file_store) = self.enrichment_file_store().await {
            engine = engine.with_file_store(file_store);
        }

        let report = engine.scan(&library, scan_request).await?;
        Ok(encode_scan_report(report))
    }

    pub(crate) async fn rpc_enrich_fetch(
        self: &Arc<Self>,
        scope: Option<&TrashScope>,
        request: EnrichFetchRequest,
    ) -> Result<EnrichFetchResponse> {
        let gen_guard = self.acquire_owner_generation_guard()?;
        let _work = self.admit_work()?;
        store::known_fields(&request)?;
        store::uuid(&request.run_id)?;
        if request.providers.len() > MAX_FETCH_PROVIDERS {
            return Err(Error::Invalid("providers exceeds limit"));
        }
        for provider in &request.providers {
            store::text(provider, 128)?;
        }
        if request.requested_fields.len() > MAX_FETCH_FIELDS {
            return Err(Error::Invalid("requested_fields exceeds limit"));
        }
        for field in &request.requested_fields {
            store::text(field, 128)?;
        }
        if request.max_candidates == Some(0) {
            return Err(Error::Invalid("max_candidates must be positive"));
        }
        let max_queries = match request.max_queries {
            Some(0) => return Err(Error::Invalid("max_queries must be positive")),
            Some(n) if n > MAX_FETCH_QUERIES => {
                return Err(Error::Invalid("max_queries exceeds maximum"));
            }
            Some(n) => Some(n as usize),
            None => None,
        };
        let route_selection = parse_lookup_route(request.route.as_option())?;

        // Register the run's CancellationToken BEFORE any async work (including
        // store/account lookup) so `EnrichCancel` can always observe and abort it.
        let (token, _guard) = self.acquire_run_token(&request.run_id, &gen_guard)?;
        let store = self.enrichment_store().await?;
        let run = store.require_run(&request.run_id).await?;
        require_scope(scope, &run.library_id)?;
        if token.is_cancelled() {
            return Ok(EnrichFetchResponse {
                run_id: request.run_id,
                cancelled: true,
                ..Default::default()
            });
        }
        if run.state == "cancelled" {
            return Err(catalog_err(connectrpc::ConnectError::failed_precondition(
                "enrichment run has been cancelled",
            )));
        }

        let auth_scopes = self
            .resolve_account_bindings(&run.library_id, &request.accounts)
            .await?;
        if token.is_cancelled() {
            return Ok(EnrichFetchResponse {
                run_id: request.run_id,
                cancelled: true,
                ..Default::default()
            });
        }
        let backend = self.build_lookup_backend(route_selection);
        let engine = EnrichmentEngine::new(store)
            .with_lookup_backend(backend)
            .with_routing_policy(self.enrichment_routing_policy())
            .with_promotion_policy(self.promotion_policy())
            .with_cancellation(token);

        let report = engine
            .fetch(FetchRequest {
                run_id: request.run_id,
                providers: request.providers,
                requested_fields: request.requested_fields,
                auth_scopes,
                max_candidates: request.max_candidates.unwrap_or(4),
                max_response_bytes: request.max_response_bytes,
                short_circuit_settled_scalars: request
                    .short_circuit_settled_scalars
                    .unwrap_or(true),
                resume: request.resume,
                max_queries,
            })
            .await?;
        Ok(encode_fetch_report(report))
    }

    pub(crate) async fn rpc_enrich_preview(
        self: &Arc<Self>,
        scope: Option<&TrashScope>,
        request: EnrichPreviewRequest,
    ) -> Result<EnrichPreviewResponse> {
        let gen_guard = self.acquire_owner_generation_guard()?;
        let _work = self.admit_work()?;
        store::known_fields(&request)?;
        store::uuid(&request.run_id)?;
        let accept_threshold = parse_accept_threshold(request.accept_threshold)?;

        let (token, _guard) = self.acquire_run_token(&request.run_id, &gen_guard)?;
        let store = self.enrichment_store().await?;
        let run = store.require_run(&request.run_id).await?;
        require_scope(scope, &run.library_id)?;
        if run.state == "cancelled" || token.is_cancelled() {
            return Err(catalog_err(connectrpc::ConnectError::failed_precondition(
                "enrichment run has been cancelled",
            )));
        }

        let active_auth_scopes = if request.active_accounts.is_empty() {
            None
        } else {
            Some(
                self.resolve_account_bindings(&run.library_id, &request.active_accounts)
                    .await?,
            )
        };
        let library = self.store.library(&run.library_id)?;
        let engine = EnrichmentEngine::new(store)
            .with_routing_policy(self.enrichment_routing_policy())
            .with_promotion_policy(self.promotion_policy())
            .with_cancellation(token);

        let report = engine
            .preview(
                &library,
                PreviewRequest {
                    run_id: request.run_id,
                    accept_threshold,
                    pure_meta_only: request.pure_meta_only,
                    active_auth_scopes,
                },
            )
            .await?;
        Ok(encode_preview_report(report, request.only_conflicts))
    }

    pub(crate) async fn rpc_enrich_resolve_decision(
        &self,
        scope: Option<&TrashScope>,
        request: EnrichResolveDecisionRequest,
    ) -> Result<EnrichResolveDecisionResponse> {
        let gen_guard = self.acquire_owner_generation_guard()?;
        let _work = self.admit_work()?;
        store::known_fields(&request)?;
        store::uuid(&request.run_id)?;
        store::uuid(&request.work_item_id)?;
        store::text(&request.field_path, 128)?;
        if let Some(cand_id) = request.candidate_id.as_deref() {
            store::uuid(cand_id)?;
        }
        let resolution = match request
            .resolution
            .as_known()
            .ok_or(Error::Invalid("unknown enrichment manual resolution"))?
        {
            EnrichManualResolution::ENRICH_MANUAL_RESOLUTION_APPLY => ManualResolution::Apply,
            EnrichManualResolution::ENRICH_MANUAL_RESOLUTION_REJECT => ManualResolution::Reject,
            EnrichManualResolution::ENRICH_MANUAL_RESOLUTION_SKIP => ManualResolution::Skip,
            EnrichManualResolution::ENRICH_MANUAL_RESOLUTION_UNSPECIFIED => {
                return Err(Error::Invalid("enrichment resolution action is required"));
            }
        };

        let (token, _guard) = self.acquire_run_token(&request.run_id, &gen_guard)?;
        let store = self.enrichment_store().await?;
        let run = store.require_run(&request.run_id).await?;
        require_scope(scope, &run.library_id)?;
        if run.state == "cancelled" || token.is_cancelled() {
            return Err(catalog_err(connectrpc::ConnectError::failed_precondition(
                "enrichment run has been cancelled",
            )));
        }

        let engine = EnrichmentEngine::new(store)
            .with_routing_policy(self.enrichment_routing_policy())
            .with_promotion_policy(self.promotion_policy());
        let decision = engine
            .resolve_decision(ResolveDecisionRequest {
                run_id: request.run_id,
                work_item_id: request.work_item_id,
                field_path: request.field_path,
                resolution,
                candidate_id: request.candidate_id,
            })
            .await?;
        Ok(EnrichResolveDecisionResponse {
            decision: Some(encode_decision_item(decision)).into(),
            ..Default::default()
        })
    }

    pub(crate) async fn rpc_enrich_apply(
        self: &Arc<Self>,
        scope: Option<&TrashScope>,
        request: EnrichApplyRequest,
    ) -> Result<EnrichApplyResponse> {
        let gen_guard = self.acquire_owner_generation_guard()?;
        let _work = self.admit_work()?;
        store::known_fields(&request)?;
        store::uuid(&request.run_id)?;
        let explicit_threshold = parse_optional_accept_threshold(request.accept_threshold)?;
        if request.promotion_artifact_maps.len() > MAX_PROMOTION_ARTIFACT_MAP_WORKS {
            return Err(Error::Invalid("promotion_artifact_maps exceeds limit"));
        }
        let mut promotion_artifact_maps = BTreeMap::new();
        for (work_id, entry) in &request.promotion_artifact_maps {
            store::uuid(work_id)?;
            store::known_fields(entry)?;
            if entry.artifact_to_media_external_id.len() > MAX_PROMOTION_ARTIFACT_MAP_ENTRIES {
                return Err(Error::Invalid(
                    "per-work promotion artifact map exceeds limit",
                ));
            }
            let mut inner = BTreeMap::new();
            for (art_id, media_ext) in &entry.artifact_to_media_external_id {
                store::uuid(art_id)?;
                store::text(media_ext, 2048)?;
                inner.insert(art_id.clone(), media_ext.clone());
            }
            promotion_artifact_maps.insert(work_id.clone(), inner);
        }

        // Acquire per-run exclusivity token BEFORE any async work.
        let (token, _guard) = self.acquire_run_token(&request.run_id, &gen_guard)?;
        let store = self.enrichment_store().await?;
        let run = store.require_run(&request.run_id).await?;
        require_scope(scope, &run.library_id)?;
        let library = self.store.library(&run.library_id)?;

        if request.dry_run {
            // Strictly read-only dry-run: NEVER mutate `trove_enrich_decision` or
            // advance `preview_generation`.
            let engine = EnrichmentEngine::new(store)
                .with_routing_policy(self.enrichment_routing_policy())
                .with_promotion_policy(self.promotion_policy());
            let preview = if explicit_threshold.is_none() && run.preview_generation > 0 {
                engine
                    .preview_persisted_snapshot(&request.run_id, request.pure_meta_only)
                    .await?
            } else {
                engine
                    .preview_dry_run(
                        &library,
                        PreviewRequest {
                            run_id: request.run_id.clone(),
                            accept_threshold: explicit_threshold.unwrap_or(AcceptThreshold::Strong),
                            pure_meta_only: request.pure_meta_only,
                            active_auth_scopes: None,
                        },
                    )
                    .await?
            };
            return Ok(EnrichApplyResponse {
                run_id: request.run_id,
                dry_run: true,
                dry_run_preview: Some(encode_preview_report(preview, false)).into(),
                ..Default::default()
            });
        }

        if token.is_cancelled() {
            return Ok(EnrichApplyResponse {
                run_id: request.run_id,
                cancelled: true,
                ..Default::default()
            });
        }
        if run.state == "cancelled" {
            return Err(catalog_err(connectrpc::ConnectError::failed_precondition(
                "enrichment run has been cancelled",
            )));
        }

        let engine = EnrichmentEngine::new(store)
            .with_routing_policy(self.enrichment_routing_policy())
            .with_promotion_policy(self.promotion_policy())
            .with_cancellation(token.clone());

        if let Some(threshold) = explicit_threshold {
            engine
                .preview(
                    &library,
                    PreviewRequest {
                        run_id: request.run_id.clone(),
                        accept_threshold: threshold,
                        pure_meta_only: request.pure_meta_only,
                        active_auth_scopes: None,
                    },
                )
                .await?;
            if token.is_cancelled() {
                return Ok(EnrichApplyResponse {
                    run_id: request.run_id,
                    cancelled: true,
                    ..Default::default()
                });
            }
        }

        let report = engine
            .apply(
                &library,
                Some(self.as_ref()),
                ApplyRequest {
                    run_id: request.run_id,
                    pure_meta_only: request.pure_meta_only,
                    resume: request.resume,
                    promotion_artifact_maps,
                    ..Default::default()
                },
            )
            .await?;
        Ok(encode_apply_report(report))
    }

    pub(crate) async fn rpc_enrich_status(
        &self,
        scope: Option<&TrashScope>,
        request: EnrichStatusRequest,
    ) -> Result<EnrichStatusResponse> {
        let _gen_guard = self.acquire_owner_generation_guard()?;
        store::known_fields(&request)?;
        store::uuid(&request.run_id)?;
        let store = self.enrichment_store().await?;
        let run = store.require_run(&request.run_id).await?;
        require_scope(scope, &run.library_id)?;
        let engine = EnrichmentEngine::new(store);
        let status = engine.status(&request.run_id).await?;
        Ok(encode_run_status(status))
    }

    pub(crate) async fn rpc_enrich_cancel(
        &self,
        scope: Option<&TrashScope>,
        request: EnrichCancelRequest,
    ) -> Result<EnrichCancelResponse> {
        let _gen_guard = self.acquire_owner_generation_guard()?;
        store::known_fields(&request)?;
        store::uuid(&request.run_id)?;
        let store = self.enrichment_store().await?;
        let run = store.require_run(&request.run_id).await?;
        require_scope(scope, &run.library_id)?;
        let _cancel_guard = self.begin_run_cancel(&request.run_id);
        let engine = EnrichmentEngine::new(store);
        let status = engine.cancel(&request.run_id).await?;
        Ok(EnrichCancelResponse {
            status: Some(encode_run_status(status)).into(),
            ..Default::default()
        })
    }

    // --- 3. Person & Tag Taxonomy Graph ---

    pub(crate) async fn rpc_link_person_identity(
        &self,
        scope: Option<&TrashScope>,
        request: LinkPersonIdentityRequest,
    ) -> Result<PersonMutationResponse> {
        store::known_fields(&request)?;
        store::text(&request.workspace_id, 256)?;
        require_scope(scope, &request.workspace_id)?;
        store::uuid(&request.person_id)?;
        store::uuid(&request.identity_id)?;
        let library = self.store.library(&request.workspace_id)?;
        let edge_id = library
            .catalog()
            .link_person_identity(
                &request.person_id,
                &request.identity_id,
                PersonIdentityLink {
                    source: request.source,
                    confirmed: request.confirmed,
                    confidence: request.confidence,
                },
            )
            .await
            .map_err(catalog_err)?;
        Ok(PersonMutationResponse {
            edge_id: Some(edge_id),
            ..Default::default()
        })
    }

    pub(crate) async fn rpc_unlink_person_identity(
        &self,
        scope: Option<&TrashScope>,
        request: UnlinkPersonIdentityRequest,
    ) -> Result<PersonMutationResponse> {
        store::known_fields(&request)?;
        store::text(&request.workspace_id, 256)?;
        require_scope(scope, &request.workspace_id)?;
        store::uuid(&request.person_id)?;
        store::uuid(&request.identity_id)?;
        let library = self.store.library(&request.workspace_id)?;
        let removed_edge_ids = library
            .catalog()
            .unlink_person_identity(
                &request.person_id,
                &request.identity_id,
                request.source.as_deref(),
            )
            .await
            .map_err(catalog_err)?;
        Ok(PersonMutationResponse {
            removed_edge_ids,
            ..Default::default()
        })
    }

    pub(crate) async fn rpc_merge_persons(
        &self,
        scope: Option<&TrashScope>,
        request: MergePersonsRequest,
    ) -> Result<PersonMutationResponse> {
        store::known_fields(&request)?;
        store::text(&request.workspace_id, 256)?;
        require_scope(scope, &request.workspace_id)?;
        store::uuid(&request.source_person_id)?;
        store::uuid(&request.target_person_id)?;
        let library = self.store.library(&request.workspace_id)?;
        let merged = library
            .catalog()
            .merge_persons(&request.source_person_id, &request.target_person_id)
            .await
            .map_err(catalog_err)?;
        Ok(encode_merge_persons(merged))
    }

    pub(crate) async fn rpc_set_tag_alias(
        &self,
        scope: Option<&TrashScope>,
        request: SetTagAliasRequest,
    ) -> Result<TagTaxonomyMutationResponse> {
        store::known_fields(&request)?;
        store::text(&request.workspace_id, 256)?;
        require_scope(scope, &request.workspace_id)?;
        store::uuid(&request.alias_tag_id)?;
        store::uuid(&request.canonical_tag_id)?;
        let library = self.store.library(&request.workspace_id)?;
        let edge_id = library
            .catalog()
            .set_tag_alias(
                &request.alias_tag_id,
                &request.canonical_tag_id,
                TagRelationAssertion {
                    source: request.source,
                    confirmed: request.confirmed,
                    confidence: request.confidence,
                },
            )
            .await
            .map_err(catalog_err)?;
        Ok(TagTaxonomyMutationResponse {
            edge_id: Some(edge_id),
            ..Default::default()
        })
    }

    pub(crate) async fn rpc_remove_tag_alias(
        &self,
        scope: Option<&TrashScope>,
        request: RemoveTagAliasRequest,
    ) -> Result<TagTaxonomyMutationResponse> {
        store::known_fields(&request)?;
        store::text(&request.workspace_id, 256)?;
        require_scope(scope, &request.workspace_id)?;
        store::uuid(&request.alias_tag_id)?;
        if let Some(canonical_id) = request.canonical_tag_id.as_deref() {
            store::uuid(canonical_id)?;
        }
        let library = self.store.library(&request.workspace_id)?;
        let removed_edge_ids = library
            .catalog()
            .remove_tag_alias(
                &request.alias_tag_id,
                request.canonical_tag_id.as_deref(),
                request.source.as_deref(),
            )
            .await
            .map_err(catalog_err)?;
        Ok(TagTaxonomyMutationResponse {
            removed_edge_ids,
            ..Default::default()
        })
    }

    pub(crate) async fn rpc_set_tag_parent(
        &self,
        scope: Option<&TrashScope>,
        request: SetTagParentRequest,
    ) -> Result<TagTaxonomyMutationResponse> {
        store::known_fields(&request)?;
        store::text(&request.workspace_id, 256)?;
        require_scope(scope, &request.workspace_id)?;
        store::uuid(&request.child_tag_id)?;
        store::uuid(&request.parent_tag_id)?;
        let library = self.store.library(&request.workspace_id)?;
        let edge_id = library
            .catalog()
            .set_tag_parent(
                &request.child_tag_id,
                &request.parent_tag_id,
                TagRelationAssertion {
                    source: request.source,
                    confirmed: request.confirmed,
                    confidence: request.confidence,
                },
            )
            .await
            .map_err(catalog_err)?;
        Ok(TagTaxonomyMutationResponse {
            edge_id: Some(edge_id),
            ..Default::default()
        })
    }

    pub(crate) async fn rpc_remove_tag_parent(
        &self,
        scope: Option<&TrashScope>,
        request: RemoveTagParentRequest,
    ) -> Result<TagTaxonomyMutationResponse> {
        store::known_fields(&request)?;
        store::text(&request.workspace_id, 256)?;
        require_scope(scope, &request.workspace_id)?;
        store::uuid(&request.child_tag_id)?;
        store::uuid(&request.parent_tag_id)?;
        let library = self.store.library(&request.workspace_id)?;
        let removed_edge_ids = library
            .catalog()
            .remove_tag_parent(
                &request.child_tag_id,
                &request.parent_tag_id,
                request.source.as_deref(),
            )
            .await
            .map_err(catalog_err)?;
        Ok(TagTaxonomyMutationResponse {
            removed_edge_ids,
            ..Default::default()
        })
    }

    pub(crate) async fn rpc_list_tag_taxonomy_conflicts(
        &self,
        scope: Option<&TrashScope>,
        request: ListTagTaxonomyConflictsRequest,
    ) -> Result<ListTagTaxonomyConflictsResponse> {
        store::known_fields(&request)?;
        store::text(&request.workspace_id, 256)?;
        require_scope(scope, &request.workspace_id)?;
        let library = self.store.library(&request.workspace_id)?;
        let resolved = library
            .catalog()
            .load_and_resolve_tag_taxonomy()
            .await
            .map_err(catalog_err)?;
        let conflicts = resolved
            .conflicts
            .into_iter()
            .map(encode_taxonomy_conflict)
            .collect();
        Ok(ListTagTaxonomyConflictsResponse {
            conflicts,
            resolved_alias_count: resolved.canonical_by_tag.len() as u64,
            resolved_parent_node_count: resolved.parents_by_tag.len() as u64,
            ..Default::default()
        })
    }
}

fn resolve_scan_source_filters(
    from_sidecars: Option<bool>,
    from_archives: Option<bool>,
) -> (bool, bool) {
    match (from_sidecars, from_archives) {
        (None, None) => (false, false),
        (Some(true), None) => (false, true),
        (None, Some(true)) => (true, false),
        (Some(false), None) => (true, false),
        (None, Some(false)) => (false, true),
        (Some(s), Some(a)) => (!s, !a),
    }
}

fn parse_lookup_route(choice: Option<&RouteChoice>) -> Result<RouteSelection> {
    let Some(route) = choice else {
        return Ok(RouteSelection::Direct);
    };
    store::known_fields(route)?;
    match &route.selection {
        Some(route_choice::Selection::Direct(true)) => Ok(RouteSelection::Direct),
        Some(route_choice::Selection::Node(id)) => {
            weft_route::validate_route_id(id)
                .map_err(|_| Error::Invalid("invalid enrichment route node"))?;
            Ok(RouteSelection::Node(id.clone()))
        }
        Some(route_choice::Selection::Pool(id)) => {
            weft_route::validate_route_id(id)
                .map_err(|_| Error::Invalid("invalid enrichment route pool"))?;
            Ok(RouteSelection::Pool(id.clone()))
        }
        None => Err(Error::Invalid(
            "enrichment route must specify direct=true, node, or pool",
        )),
        _ => Err(Error::Invalid(
            "metadata lookup requires a network route (direct, node, or pool)",
        )),
    }
}

fn parse_accept_threshold(
    value: buffa::EnumValue<EnrichAcceptThreshold>,
) -> Result<AcceptThreshold> {
    match value
        .as_known()
        .ok_or(Error::Invalid("unknown accept_threshold"))?
    {
        EnrichAcceptThreshold::ENRICH_ACCEPT_THRESHOLD_UNSPECIFIED
        | EnrichAcceptThreshold::ENRICH_ACCEPT_THRESHOLD_STRONG => Ok(AcceptThreshold::Strong),
        EnrichAcceptThreshold::ENRICH_ACCEPT_THRESHOLD_MEDIUM => Ok(AcceptThreshold::Medium),
    }
}

fn parse_optional_accept_threshold(
    value: buffa::EnumValue<EnrichAcceptThreshold>,
) -> Result<Option<AcceptThreshold>> {
    match value
        .as_known()
        .ok_or(Error::Invalid("unknown accept_threshold"))?
    {
        EnrichAcceptThreshold::ENRICH_ACCEPT_THRESHOLD_UNSPECIFIED => Ok(None),
        EnrichAcceptThreshold::ENRICH_ACCEPT_THRESHOLD_STRONG => Ok(Some(AcceptThreshold::Strong)),
        EnrichAcceptThreshold::ENRICH_ACCEPT_THRESHOLD_MEDIUM => Ok(Some(AcceptThreshold::Medium)),
    }
}

fn encode_promotion_outcome(outcome: PromotionOutcome) -> PromoteLocalMemberResponse {
    match outcome {
        PromotionOutcome::CreatedCanonical {
            work_id,
            artifact_id,
            retired_artifact_id,
            retired_work_id,
            retired_binding_edge_ids,
            created_binding_edge_ids,
        } => PromoteLocalMemberResponse {
            outcome: PromotionOutcomeKind::PROMOTION_OUTCOME_KIND_CREATED_CANONICAL.into(),
            work_id: Some(work_id),
            artifact_id: Some(artifact_id),
            retired_artifact_id: Some(retired_artifact_id),
            retired_work_id,
            retired_binding_edge_ids,
            created_binding_edge_ids,
            ..Default::default()
        },
        PromotionOutcome::MergedIntoExisting {
            work_id,
            artifact_id,
            retired_artifact_id,
            retired_work_id,
            retired_binding_edge_ids,
            created_binding_edge_ids,
            added_variants,
            added_locations,
        } => PromoteLocalMemberResponse {
            outcome: PromotionOutcomeKind::PROMOTION_OUTCOME_KIND_MERGED_INTO_EXISTING.into(),
            work_id: Some(work_id),
            artifact_id: Some(artifact_id),
            retired_artifact_id: Some(retired_artifact_id),
            retired_work_id,
            retired_binding_edge_ids,
            created_binding_edge_ids,
            added_variants,
            added_locations: added_locations as u64,
            ..Default::default()
        },
        PromotionOutcome::SuppressedByDeletion { member_external_id } => {
            PromoteLocalMemberResponse {
                outcome: PromotionOutcomeKind::PROMOTION_OUTCOME_KIND_SUPPRESSED_BY_DELETION.into(),
                suppressed_namespace: Some(member_external_id.namespace),
                suppressed_external_id: Some(member_external_id.value),
                ..Default::default()
            }
        }
        PromotionOutcome::Conflict { reason } => PromoteLocalMemberResponse {
            outcome: PromotionOutcomeKind::PROMOTION_OUTCOME_KIND_CONFLICT.into(),
            conflict_reason: Some(reason),
            ..Default::default()
        },
    }
}

fn encode_member_result(item: WorkMemberPromotionResult) -> WorkMemberPromotionOutcome {
    WorkMemberPromotionOutcome {
        source_artifact_id: item.source_artifact_id,
        target_media_external_id: item.target_media_external_id,
        result: Some(encode_promotion_outcome(item.outcome)).into(),
        ..Default::default()
    }
}

fn format_source_class(class: &PromotionSourceClass) -> String {
    match class {
        PromotionSourceClass::Local => "local".into(),
        PromotionSourceClass::GenericWebPage => "browser".into(),
        PromotionSourceClass::LegacyImportShell { provider } => {
            format!("legacy_import_shell:{provider}")
        }
    }
}

fn encode_work_promotion_outcome(outcome: WorkPromotionOutcome) -> PromoteWorkResponse {
    match outcome {
        WorkPromotionOutcome::DryRun {
            source_work_id,
            source_class,
            planned_members,
        } => PromoteWorkResponse {
            outcome: WorkPromotionOutcomeKind::WORK_PROMOTION_OUTCOME_KIND_DRY_RUN.into(),
            source_work_id: Some(source_work_id),
            source_class: Some(format_source_class(&source_class)),
            planned_members: planned_members
                .into_iter()
                .map(
                    |(source_artifact_id, target_media_external_id)| PlannedWorkPromotionMember {
                        source_artifact_id,
                        target_media_external_id,
                        ..Default::default()
                    },
                )
                .collect(),
            ..Default::default()
        },
        WorkPromotionOutcome::Promoted {
            canonical_work_id,
            member_results,
            retired_source_work,
            metadata_applied_fields,
            metadata_skipped_locked_fields,
        } => PromoteWorkResponse {
            outcome: WorkPromotionOutcomeKind::WORK_PROMOTION_OUTCOME_KIND_PROMOTED.into(),
            canonical_work_id: Some(canonical_work_id),
            retired_source_work,
            member_results: member_results
                .into_iter()
                .map(encode_member_result)
                .collect(),
            metadata_applied_fields,
            metadata_skipped_locked_fields,
            ..Default::default()
        },
        WorkPromotionOutcome::SuppressedByDeletion { member_results } => PromoteWorkResponse {
            outcome: WorkPromotionOutcomeKind::WORK_PROMOTION_OUTCOME_KIND_SUPPRESSED_BY_DELETION
                .into(),
            member_results: member_results
                .into_iter()
                .map(encode_member_result)
                .collect(),
            ..Default::default()
        },
        WorkPromotionOutcome::Conflict {
            reason,
            member_results,
        } => PromoteWorkResponse {
            outcome: WorkPromotionOutcomeKind::WORK_PROMOTION_OUTCOME_KIND_CONFLICT.into(),
            conflict_reason: Some(reason),
            member_results: member_results
                .into_iter()
                .map(encode_member_result)
                .collect(),
            ..Default::default()
        },
    }
}

fn encode_scan_report(report: ScanReport) -> EnrichScanResponse {
    EnrichScanResponse {
        run_id: report.run_id,
        scanned_works: report.scanned_works as u64,
        sidecar_candidates: report.sidecar_candidates as u64,
        archive_sidecar_candidates: report.archive_sidecar_candidates as u64,
        derived_keys_total: report.derived_keys_total as u64,
        skipped_tampered_sidecars: report.skipped_tampered_sidecars as u64,
        cancelled: report.cancelled,
        ..Default::default()
    }
}

fn encode_fetch_report(report: FetchReport) -> EnrichFetchResponse {
    EnrichFetchResponse {
        run_id: report.run_id,
        targets_processed: report.targets_processed as u64,
        cache_hits: report.cache_hits as u64,
        cache_misses: report.cache_misses as u64,
        negative_cache_hits: report.negative_cache_hits as u64,
        short_circuited_targets: report.short_circuited_targets as u64,
        backend_calls: report.backend_calls as u64,
        continuations: report.continuations as u64,
        verified_entries: report.verified_entries as u64,
        retryable_entries: report.retryable_entries as u64,
        unavailable_entries: report.unavailable_entries as u64,
        conflict_entries: report.conflict_entries as u64,
        candidates_stored: report.candidates_stored as u64,
        cancelled: report.cancelled,
        ..Default::default()
    }
}

fn encode_decision_item(item: PreviewDecisionItem) -> EnrichDecisionItem {
    EnrichDecisionItem {
        decision_id: item.decision_id,
        work_item_id: item.work_item_id,
        field_path: item.field_path,
        action: item.action,
        chosen_candidate_id: item.chosen_candidate_id,
        chosen_candidate_digest: item.chosen_candidate_digest,
        proposed_value_json: item.proposed_value_json,
        base_value_json: item.base_value_json,
        decided_by: item.decided_by,
        ..Default::default()
    }
}

fn encode_preview_report(report: PreviewReport, only_conflicts: bool) -> EnrichPreviewResponse {
    let mut conflict_works = BTreeSet::new();
    let conflicts: Vec<EnrichPreviewConflict> = report
        .conflicts
        .into_iter()
        .map(|conflict| match conflict {
            PreviewConflict::ReverseIndexCollision {
                canonical_external_id,
                work_item_ids,
            } => {
                for id in &work_item_ids {
                    conflict_works.insert(id.clone());
                }
                EnrichPreviewConflict {
                    kind: EnrichConflictKind::ENRICH_CONFLICT_KIND_REVERSE_INDEX_COLLISION.into(),
                    canonical_external_id: Some(canonical_external_id),
                    work_item_ids,
                    ..Default::default()
                }
            }
            PreviewConflict::UpstreamConflict {
                work_item_id,
                reason,
            } => {
                conflict_works.insert(work_item_id.clone());
                EnrichPreviewConflict {
                    kind: EnrichConflictKind::ENRICH_CONFLICT_KIND_UPSTREAM_CONFLICT.into(),
                    work_item_id: Some(work_item_id),
                    reason: Some(reason),
                    ..Default::default()
                }
            }
        })
        .collect();

    let (lane_a_pure_meta, lane_b_view_fields, lane_b_promotions, decisions) = if only_conflicts {
        let filtered_decisions = report
            .decisions
            .into_iter()
            .filter(|d| d.action == "conflict_pending" || conflict_works.contains(&d.work_item_id))
            .map(encode_decision_item)
            .collect();
        (Vec::new(), Vec::new(), Vec::new(), filtered_decisions)
    } else {
        (
            report
                .lane_a_pure_meta
                .into_iter()
                .map(|item| EnrichPreviewLaneItem {
                    work_item_id: item.work_item_id,
                    fields: item.fields,
                    ..Default::default()
                })
                .collect(),
            report
                .lane_b_view_fields
                .into_iter()
                .map(|item| EnrichPreviewLaneItem {
                    work_item_id: item.work_item_id,
                    fields: item.fields,
                    ..Default::default()
                })
                .collect(),
            report
                .lane_b_promotions
                .into_iter()
                .map(|item| EnrichPreviewPromotionItem {
                    work_item_id: item.work_item_id,
                    target_provider: item.target_provider,
                    target_work_external_id: item.target_work_external_id,
                    account_scope: item.account_scope,
                    confidence_bps: u32::from(item.confidence_bps),
                    ..Default::default()
                })
                .collect(),
            report
                .decisions
                .into_iter()
                .map(encode_decision_item)
                .collect(),
        )
    };

    EnrichPreviewResponse {
        run_id: report.run_id,
        lane_a_pure_meta,
        lane_b_view_fields,
        lane_b_promotions,
        locked_skipped_count: report.locked_skipped_count as u64,
        owned_skipped_count: report.owned_skipped_count as u64,
        manual_rejected_count: report.manual_rejected_count as u64,
        conflicts,
        cache_hits: report.cache_hits as u64,
        cache_misses: report.cache_misses as u64,
        negative_cache_hits: report.negative_cache_hits as u64,
        decisions,
        ..Default::default()
    }
}

fn encode_apply_report(report: ApplyReport) -> EnrichApplyResponse {
    EnrichApplyResponse {
        run_id: report.run_id,
        dry_run: false,
        lane_a_batches_committed: report.lane_a_batches_committed as u64,
        lane_b_batches_committed: report.lane_b_batches_committed as u64,
        applied_works: report.applied_works as u64,
        promoted_works: report.promoted_works as u64,
        suppressed_promotions: report.suppressed_promotions as u64,
        conflicted_works: report.conflicted_works as u64,
        locked_fields_skipped: report.locked_fields_skipped as u64,
        resumed_intents_completed: report.resumed_intents_completed as u64,
        cancelled: report.cancelled,
        work_outcomes: report
            .work_outcomes
            .into_iter()
            .map(|outcome| match outcome {
                ApplyWorkOutcome::Applied {
                    work_item_id,
                    applied_fields,
                } => EnrichApplyWorkOutcome {
                    kind: EnrichApplyOutcomeKind::ENRICH_APPLY_OUTCOME_KIND_APPLIED.into(),
                    work_item_id,
                    applied_fields,
                    ..Default::default()
                },
                ApplyWorkOutcome::Promoted {
                    source_work_id,
                    canonical_work_id,
                    metadata_applied_fields,
                } => EnrichApplyWorkOutcome {
                    kind: EnrichApplyOutcomeKind::ENRICH_APPLY_OUTCOME_KIND_PROMOTED.into(),
                    work_item_id: source_work_id,
                    canonical_work_id: Some(canonical_work_id),
                    applied_fields: metadata_applied_fields,
                    ..Default::default()
                },
                ApplyWorkOutcome::SuppressedByDeletion { work_item_id } => EnrichApplyWorkOutcome {
                    kind: EnrichApplyOutcomeKind::ENRICH_APPLY_OUTCOME_KIND_SUPPRESSED_BY_DELETION
                        .into(),
                    work_item_id,
                    ..Default::default()
                },
                ApplyWorkOutcome::Conflicted {
                    work_item_id,
                    reason,
                } => EnrichApplyWorkOutcome {
                    kind: EnrichApplyOutcomeKind::ENRICH_APPLY_OUTCOME_KIND_CONFLICTED.into(),
                    work_item_id,
                    reason: Some(reason),
                    ..Default::default()
                },
            })
            .collect(),
        ..Default::default()
    }
}

fn encode_run_status(status: EnrichmentRunStatus) -> EnrichStatusResponse {
    EnrichStatusResponse {
        run_id: status.run_id,
        library_id: status.library_id,
        state: status.state,
        mode: status.mode,
        scanned_count: status.scanned_count,
        fetched_count: status.fetched_count,
        cache_hit_count: status.cache_hit_count,
        cache_miss_count: status.cache_miss_count,
        negative_cache_hit_count: status.negative_cache_hit_count,
        candidate_count: status.candidate_count,
        applied_count: status.applied_count,
        skipped_locked_count: status.skipped_locked_count,
        conflict_count: status.conflict_count,
        pending_resume_intents: status.pending_resume_intents as u64,
        last_error: status.last_error,
        created_at_ms: status.created_at_ms,
        updated_at_ms: status.updated_at_ms,
        ..Default::default()
    }
}

fn encode_merge_persons(result: MergePersonsResult) -> PersonMutationResponse {
    PersonMutationResponse {
        target_person_id: Some(result.target_person_id),
        retired_person_id: Some(result.retired_person_id),
        migrated_identity_ids: result.migrated_identity_ids,
        deduplicated_identity_ids: result.deduplicated_identity_ids,
        migrated_authored_work_ids: result.migrated_authored_work_ids,
        merged_aliases: result.merged_aliases,
        ..Default::default()
    }
}

fn encode_taxonomy_conflict(conflict: TaxonomyConflict) -> TagTaxonomyConflict {
    match conflict {
        TaxonomyConflict::MultipleAliasTargets {
            alias_tag_id,
            winning_edge_id,
            winning_target_tag_id,
            dropped_edge_id,
            dropped_target_tag_id,
        } => TagTaxonomyConflict {
            kind: TagTaxonomyConflictKind::TAG_TAXONOMY_CONFLICT_KIND_MULTIPLE_ALIAS_TARGETS.into(),
            relation: TagTaxonomyRelationKind::TAG_TAXONOMY_RELATION_KIND_ALIAS.into(),
            alias_tag_id: Some(alias_tag_id),
            winning_edge_id: Some(winning_edge_id),
            winning_target_tag_id: Some(winning_target_tag_id),
            dropped_edge_id,
            dropped_target_tag_id: Some(dropped_target_tag_id),
            ..Default::default()
        },
        TaxonomyConflict::CycleBroken {
            relation,
            dropped_edge_id,
            from_tag_id,
            to_tag_id,
        } => TagTaxonomyConflict {
            kind: TagTaxonomyConflictKind::TAG_TAXONOMY_CONFLICT_KIND_CYCLE_BROKEN.into(),
            relation: match relation {
                TagTaxonomyRelation::Alias => {
                    TagTaxonomyRelationKind::TAG_TAXONOMY_RELATION_KIND_ALIAS.into()
                }
                TagTaxonomyRelation::Parent => {
                    TagTaxonomyRelationKind::TAG_TAXONOMY_RELATION_KIND_PARENT.into()
                }
            },
            dropped_edge_id,
            from_tag_id: Some(from_tag_id),
            to_tag_id: Some(to_tag_id),
            ..Default::default()
        },
    }
}
