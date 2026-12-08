//! Verified offline version-pin ledger registration into `weft-ingest` using exact
//! `trove-management` publication scopes (`crates/trove-management/src/store/jobs.rs:61`).
use super::{
    bundle::{BoxError, IngestLedgerRow},
    progress::ProgressEmitter,
    snapshot::is_valid_cas_hash,
};
use sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Query},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
use trove_core::library::{
    Library,
    catalog::{
        ExternalId, SubscriptionKind, facts,
        identity::{self, AccountScope},
    },
};
use weft_core::{files::FileStore, items::ItemSpaceKey, service::Owner};
use weft_ingest::{
    JobStore, MAX_OFFLINE_VERSION_PIN_BATCH, OfflineVersionPinEntry, OfflineVersionPinOutcome,
    OfflineVersionPinScope,
};
use weft_storage::{Store, items::LocalFileStatus};

/// Exact `weft_publication_object` primary reference tuple `(namespace, publication_scope, target_key)`.
type PinRefKey = (String, String, String);

/// Explicit funnel and registration counters reported on `ImportReport`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VersionPinStats {
    pub input: usize,
    pub pinned: usize,
    pub mappable: usize,
    pub ready: usize,
    pub inserted: usize,
    pub already_present: usize,
    pub conflicts: usize,
}

/// Canonical imported File metadata retained in memory for exact ledger mapping.
#[derive(Clone, Debug)]
pub struct ImportedFileTarget {
    pub file_row_id: i64,
    pub artifact_row_id: i64,
    pub work_row_id: Option<i64>,
    pub file_uuid: String,
    pub blake3_hex: String,
    pub size_bytes: u64,
    pub provider_slug: String,
    pub artifact_scope: AccountScope,
    pub media_ns: String,
    pub media_val: String,
    pub variant_key: String,
    pub is_preferred: bool,
}

/// Authoritative scope and file mappings built from committed bundle entities.
#[derive(Clone, Debug, Default)]
pub struct ImportedScopeContext {
    pub files: Vec<ImportedFileTarget>,
    /// Populated only when a work has a single unique imported author `(author_uuid, author_scope)`.
    /// Used ONLY to match an existing live `trove:subscription` (`PublicIdentity`) item in the
    /// target library — NEVER used as a fallback `source_id` without a `trove:subscription` item.
    pub work_unique_author: BTreeMap<i64, (String, AccountScope)>,
}

/// Compute the exact `weft-ingest` `publication_scope` digest used by
/// `trove-management` (`crates/trove-management/src/store/jobs.rs:61`).
pub fn management_publication_scope(
    source_id: &str,
    provider: &str,
    workspace: &str,
    publication_node_id: &str,
) -> Result<String, BoxError> {
    if source_id.is_empty()
        || provider.is_empty()
        || workspace.is_empty()
        || publication_node_id.is_empty()
    {
        return Err("management publication_scope requires non-empty scope fields".into());
    }
    let encoded = serde_json::to_vec(&(
        "trove.management-file.scope.v2",
        source_id,
        provider,
        publication_node_id,
        "trove",
        workspace,
    ))?;
    if encoded.len() > 8 * 1024 {
        return Err("management publication_scope input exceeds 8 KiB record budget".into());
    }
    Ok(blake3::hash(&encoded).to_hex().to_string())
}

fn is_canonical_uuid(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|u| u.to_string() == value && !u.is_nil())
}

fn is_default_scope_label(raw: &str) -> bool {
    raw.is_empty() || matches!(raw, "shared" | "default" | "acct-default")
}

fn canonical_ingest_plugin_id(raw_provider: &str) -> Result<(String, String), BoxError> {
    let slug = identity::canonical_provider_slug(raw_provider)?;
    let plugin_id = if identity::is_local_provider(&slug) {
        identity::LOCAL_IMPORT_PLUGIN_ID.to_owned()
    } else {
        identity::canonical_publication_provider(raw_provider)?
    };
    Ok((slug, plugin_id))
}

fn merge_ledger_scopes(lhs: &AccountScope, rhs: &AccountScope) -> Option<AccountScope> {
    match (lhs, rhs) {
        (AccountScope::Shared, other) | (other, AccountScope::Shared) => Some(other.clone()),
        (AccountScope::Account(a), AccountScope::Account(b)) if a == b => {
            Some(AccountScope::Account(a.clone()))
        }
        _ => None,
    }
}

fn scope_allows_target(
    target_scope: &AccountScope,
    raw_acct: &str,
    ns_scope: &AccountScope,
) -> bool {
    match target_scope {
        AccountScope::Account(art_acct) => {
            // Account-private files MUST NEVER match a shared row or a different account.
            if let AccountScope::Account(ns_acct) = ns_scope
                && ns_acct != art_acct
            {
                return false;
            }
            if !is_default_scope_label(raw_acct) {
                raw_acct == art_acct
            } else {
                matches!(ns_scope, AccountScope::Account(ns_acct) if ns_acct == art_acct)
            }
        }
        AccountScope::Shared => matches!(ns_scope, AccountScope::Shared),
    }
}

struct FileLookupIndex<'a> {
    files: &'a [ImportedFileTarget],
    by_file_row_id: BTreeMap<i64, usize>,
    by_artifact_variant: BTreeMap<(i64, String), usize>,
    by_artifact_preferred: BTreeMap<i64, usize>,
    by_external_id: BTreeMap<(String, AccountScope, String, String, String), Vec<usize>>,
    by_blob: BTreeMap<(String, AccountScope, String, u64), Vec<usize>>,
}

impl<'a> FileLookupIndex<'a> {
    fn build(files: &'a [ImportedFileTarget]) -> Self {
        let mut by_file_row_id = BTreeMap::new();
        let mut by_artifact_variant = BTreeMap::new();
        let mut by_artifact_preferred = BTreeMap::new();
        let mut by_external_id: BTreeMap<_, Vec<usize>> = BTreeMap::new();
        let mut by_blob: BTreeMap<_, Vec<usize>> = BTreeMap::new();

        for (idx, file) in files.iter().enumerate() {
            by_file_row_id.insert(file.file_row_id, idx);
            by_artifact_variant.insert((file.artifact_row_id, file.variant_key.clone()), idx);
            if file.is_preferred {
                by_artifact_preferred.insert(file.artifact_row_id, idx);
            } else {
                by_artifact_preferred
                    .entry(file.artifact_row_id)
                    .or_insert(idx);
            }
            by_external_id
                .entry((
                    file.provider_slug.clone(),
                    file.artifact_scope.clone(),
                    file.media_ns.clone(),
                    file.media_val.clone(),
                    file.variant_key.clone(),
                ))
                .or_default()
                .push(idx);
            by_blob
                .entry((
                    file.provider_slug.clone(),
                    file.artifact_scope.clone(),
                    file.blake3_hex.clone(),
                    file.size_bytes,
                ))
                .or_default()
                .push(idx);
        }

        Self {
            files,
            by_file_row_id,
            by_artifact_variant,
            by_artifact_preferred,
            by_external_id,
            by_blob,
        }
    }

    fn resolve_target(
        &self,
        row: &IngestLedgerRow,
        provider_slug: &str,
        publication_provider: &str,
        row_hash: &str,
        row_size: u64,
    ) -> Option<&'a ImportedFileTarget> {
        let raw_acct = row.account_scope.trim();
        let variant_key = row
            .variant_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(facts::DEFAULT_VARIANT_KEY);

        let (resolved_ns, ns_scope) = if let Some(ext_ns) = row
            .external_ns
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            identity::resolve_namespace_account_scope(publication_provider, ext_ns).ok()?
        } else {
            (publication_provider.to_owned(), AccountScope::Shared)
        };

        let explicit_acct_scope = if is_default_scope_label(raw_acct) {
            AccountScope::Shared
        } else {
            AccountScope::account(raw_acct).unwrap_or(AccountScope::Shared)
        };
        let effective_scope = merge_ledger_scopes(&ns_scope, &explicit_acct_scope)?;

        // 1. Direct bundle `files.id` match.
        if let Some(fid) = row.file_id {
            let target = self.files.get(*self.by_file_row_id.get(&fid)?)?;
            if target.provider_slug != provider_slug
                || !scope_allows_target(&target.artifact_scope, raw_acct, &ns_scope)
            {
                return None;
            }
            return Some(target);
        }

        // 2. Direct bundle `artifacts.id` + variant match.
        if let Some(aid) = row.artifact_id {
            let idx = if row
                .variant_key
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty())
            {
                self.by_artifact_variant
                    .get(&(aid, variant_key.to_owned()))
                    .copied()?
            } else {
                self.by_artifact_preferred.get(&aid).copied().or_else(|| {
                    self.by_artifact_variant
                        .get(&(aid, variant_key.to_owned()))
                        .copied()
                })?
            };
            let target = self.files.get(idx)?;
            if target.provider_slug != provider_slug
                || !scope_allows_target(&target.artifact_scope, raw_acct, &ns_scope)
            {
                return None;
            }
            return Some(target);
        }

        // 3. Canonical `(external_ns, external_val)` match with strict cross-account isolation.
        if let Some(ext_val) = row
            .external_val
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let scoped_ns = identity::scoped_entity_external_id(
                publication_provider,
                &effective_scope,
                &ExternalId {
                    namespace: resolved_ns.clone(),
                    value: ext_val.to_owned(),
                },
            )
            .map(|id| id.namespace)
            .unwrap_or_else(|_| resolved_ns.clone());
            let exact_key = (
                provider_slug.to_owned(),
                effective_scope.clone(),
                scoped_ns,
                ext_val.to_owned(),
                variant_key.to_owned(),
            );
            if let Some(indices) = self.by_external_id.get(&exact_key) {
                return (indices.len() == 1).then(|| &self.files[indices[0]]);
            }
            // Only fall back to Shared artifacts when the namespace itself carried no
            // account scope (never cross-matching another account's private artifact).
            if ns_scope == AccountScope::Shared && effective_scope != AccountScope::Shared {
                let shared_ns = identity::scoped_entity_external_id(
                    publication_provider,
                    &AccountScope::Shared,
                    &ExternalId {
                        namespace: resolved_ns.clone(),
                        value: ext_val.to_owned(),
                    },
                )
                .map(|id| id.namespace)
                .unwrap_or(resolved_ns);
                let shared_key = (
                    provider_slug.to_owned(),
                    AccountScope::Shared,
                    shared_ns,
                    ext_val.to_owned(),
                    variant_key.to_owned(),
                );
                if let Some(indices) = self.by_external_id.get(&shared_key) {
                    return (indices.len() == 1).then(|| &self.files[indices[0]]);
                }
            }
            return None;
        }

        // 4. Unique blob match ONLY when no file/artifact/external ID was provided.
        let exact_blob_key = (
            provider_slug.to_owned(),
            effective_scope.clone(),
            row_hash.to_owned(),
            row_size,
        );
        if let Some(indices) = self.by_blob.get(&exact_blob_key) {
            return (indices.len() == 1).then(|| &self.files[indices[0]]);
        }
        if ns_scope == AccountScope::Shared && effective_scope != AccountScope::Shared {
            let shared_blob_key = (
                provider_slug.to_owned(),
                AccountScope::Shared,
                row_hash.to_owned(),
                row_size,
            );
            if let Some(indices) = self.by_blob.get(&shared_blob_key) {
                return (indices.len() == 1).then(|| &self.files[indices[0]]);
            }
        }
        None
    }
}

#[derive(Clone, Debug)]
struct CatalogSubscriptionEntry {
    item_id: String,
    plugin_id: String,
    scope: AccountScope,
    account_ref: Option<String>,
}

/// Authoritative index of live `trove:subscription` Catalog items in the target library.
#[derive(Clone, Debug, Default)]
struct SubscriptionLookup {
    /// Indexed by `(canonical_plugin_id, subscription_external_val)`.
    by_provider_and_target: BTreeMap<(String, String), Vec<CatalogSubscriptionEntry>>,
    /// Indexed by `item_id` strictly for live `SubscriptionKind::PublicIdentity` items.
    public_identity_by_item_id: BTreeMap<String, CatalogSubscriptionEntry>,
}

fn subscription_matches_scope(
    sub: &CatalogSubscriptionEntry,
    effective_scope: &AccountScope,
) -> bool {
    match effective_scope {
        AccountScope::Account(acct) => match &sub.scope {
            AccountScope::Account(sub_acct) => sub_acct == acct,
            AccountScope::Shared => sub.account_ref.as_deref() == Some(acct.as_str()),
        },
        AccountScope::Shared => sub.scope == AccountScope::Shared && sub.account_ref.is_none(),
    }
}

impl SubscriptionLookup {
    fn resolve_by_target(
        &self,
        plugin_id: &str,
        effective_scope: &AccountScope,
        canonical_target_key: &str,
    ) -> Option<String> {
        let entries = self
            .by_provider_and_target
            .get(&(plugin_id.to_owned(), canonical_target_key.to_owned()))?;
        let mut matched: Option<&str> = None;
        for entry in entries {
            if !subscription_matches_scope(entry, effective_scope) {
                continue;
            }
            if matched.is_some() {
                // Ambiguous match across multiple subscriptions: fail closed (unmappable).
                return None;
            }
            matched = Some(entry.item_id.as_str());
        }
        matched.map(str::to_owned)
    }

    fn resolve_public_identity_item(
        &self,
        author_uuid: &str,
        plugin_id: &str,
        effective_scope: &AccountScope,
    ) -> Option<String> {
        let entry = self.public_identity_by_item_id.get(author_uuid)?;
        if entry.plugin_id != plugin_id || !subscription_matches_scope(entry, effective_scope) {
            return None;
        }
        Some(entry.item_id.clone())
    }
}

async fn load_catalog_subscriptions(
    target_url: &str,
    workspace_id: &str,
) -> Result<SubscriptionLookup, BoxError> {
    let owner = Owner::open_existing(target_url).await?;
    let load_res: Result<SubscriptionLookup, BoxError> = async {
        let library = Library::local(owner.clone(), workspace_id);
        let catalog = library.catalog();
        let mut lookup = SubscriptionLookup::default();
        let mut cursor = String::new();
        loop {
            let page = catalog.subscriptions(cursor, 128).await?;
            for entry in page.entries {
                let Ok(sub) = catalog.subscription(entry.item.id).await else {
                    continue;
                };
                if !is_canonical_uuid(&sub.item_id) {
                    continue;
                }
                let Ok((_, plugin_id)) =
                    canonical_ingest_plugin_id(&sub.subscription.source_provider)
                else {
                    continue;
                };
                let Ok((_, sub_scope)) = identity::resolve_namespace_account_scope(
                    &sub.subscription.source_provider,
                    &sub.subscription.external_id.namespace,
                ) else {
                    continue;
                };
                let target_key = sub.subscription.external_id.value.trim().to_owned();
                if target_key.is_empty() {
                    continue;
                }
                let record = CatalogSubscriptionEntry {
                    item_id: sub.item_id.clone(),
                    plugin_id: plugin_id.clone(),
                    scope: sub_scope,
                    account_ref: sub.subscription.config.account_ref.clone(),
                };
                lookup
                    .by_provider_and_target
                    .entry((plugin_id, target_key))
                    .or_default()
                    .push(record.clone());
                if sub.subscription.kind == SubscriptionKind::PublicIdentity {
                    lookup
                        .public_identity_by_item_id
                        .insert(sub.item_id, record);
                }
            }
            if !page.has_more || page.through.is_empty() {
                break;
            }
            cursor = page.through;
        }
        Ok(lookup)
    }
    .await;
    let close_res = owner.close().await;
    let lookup = load_res?;
    close_res?;
    Ok(lookup)
}

/// Resolve the authoritative management `source_id` / `trove:subscription` item UUID.
///
/// Accepts ONLY:
/// 1. An explicit canonical UUID supplied in `ingest_ledger.source_id` or `subscription_id`, OR
/// 2. An existing live `trove:subscription` Catalog item in the target library matching
///    `(provider, canonical_target_key)` (or the work's unique subscribed `PublicIdentity` item).
///
/// NEVER falls back to an unsubscribed creator UUID, `source_locations.root_id`, or account label.
fn resolve_source_id(
    row: &IngestLedgerRow,
    plugin_id: &str,
    canonical_target_key: &str,
    target: &ImportedFileTarget,
    ctx: &ImportedScopeContext,
    subscriptions: &SubscriptionLookup,
) -> Option<String> {
    let raw_acct = row.account_scope.trim();
    let explicit_acct_scope = if is_default_scope_label(raw_acct) {
        AccountScope::Shared
    } else {
        AccountScope::account(raw_acct).ok()?
    };
    let effective_scope = merge_ledger_scopes(&target.artifact_scope, &explicit_acct_scope)?;

    // 1. Explicit authoritative management `source_id` / `subscription_id` column.
    let explicit_source = row
        .source_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let explicit_sub = row
        .subscription_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    match (explicit_source, explicit_sub) {
        (Some(src), Some(sub)) if src != sub => return None,
        (Some(id), _) | (None, Some(id)) => {
            if !is_canonical_uuid(id) {
                return None;
            }
            return Some(id.to_owned());
        }
        (None, None) => {}
    }

    // 2. Authoritative live `trove:subscription` item matching `(provider, canonical_target_key)`.
    if let Some(sub_id) =
        subscriptions.resolve_by_target(plugin_id, &effective_scope, canonical_target_key)
    {
        return Some(sub_id);
    }

    // 3. Authoritative live `trove:subscription` (`PublicIdentity`) attached to the work's unique author.
    if let Some(work_id) = target.work_row_id
        && let Some((author_uuid, author_scope)) = ctx.work_unique_author.get(&work_id)
        && author_scope == &target.artifact_scope
        && let Some(sub_id) =
            subscriptions.resolve_public_identity_item(author_uuid, plugin_id, &effective_scope)
    {
        return Some(sub_id);
    }

    None
}

struct ResolvedPinCandidate {
    entry: OfflineVersionPinEntry,
    ref_key: PinRefKey,
    imported_hash: String,
    imported_size: u64,
}

async fn load_existing_item_bindings(
    store: &Store,
    space: &ItemSpaceKey,
) -> Result<BTreeMap<String, PinRefKey>, BoxError> {
    let query = Query::select()
        .columns([
            (Alias::new("o"), Alias::new("item_id")),
            (Alias::new("o"), Alias::new("namespace")),
            (Alias::new("o"), Alias::new("publication_scope")),
            (Alias::new("o"), Alias::new("target_key")),
        ])
        .from_as(Alias::new("weft_publication_object"), Alias::new("o"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_publication_scope"),
            Alias::new("s"),
            Cond::all()
                .add(
                    Expr::col((Alias::new("s"), Alias::new("namespace")))
                        .equals((Alias::new("o"), Alias::new("namespace"))),
                )
                .add(
                    Expr::col((Alias::new("s"), Alias::new("publication_scope")))
                        .equals((Alias::new("o"), Alias::new("publication_scope"))),
                ),
        )
        .and_where(Expr::col((Alias::new("s"), Alias::new("app_id"))).eq(&space.app_id))
        .and_where(Expr::col((Alias::new("s"), Alias::new("workspace_id"))).eq(&space.workspace_id))
        .to_owned();
    let rows = store.connection().query_all(&query).await?;
    let mut bindings = BTreeMap::new();
    for row in rows {
        let item_id: String = row.try_get("", "item_id")?;
        let namespace: String = row.try_get("", "namespace")?;
        let publication_scope: String = row.try_get("", "publication_scope")?;
        let target_key: String = row.try_get("", "target_key")?;
        bindings.insert(item_id, (namespace, publication_scope, target_key));
    }
    Ok(bindings)
}

async fn is_file_verified_ready(
    store: &Store,
    file_store: &FileStore,
    space: &ItemSpaceKey,
    item_id: &str,
    expected_hash: &str,
    expected_size: u64,
    memo: &mut BTreeMap<(String, String, u64), bool>,
) -> Result<bool, BoxError> {
    let cache_key = (item_id.to_owned(), expected_hash.to_owned(), expected_size);
    if let Some(&cached) = memo.get(&cache_key) {
        return Ok(cached);
    }
    let db_ready = Store::item_local_file_in(store.connection(), space, item_id)
        .await?
        .is_some_and(|local| {
            local.status == LocalFileStatus::Ready
                && local.hash == expected_hash
                && local.verified_bytes == expected_size
        });
    if !db_ready {
        memo.insert(cache_key, false);
        return Ok(false);
    }
    let cas_clone = file_store.clone();
    let hash_owned = expected_hash.to_owned();
    let cas_ready = tokio::task::spawn_blocking(move || {
        cas_clone.open_reader(&hash_owned).is_ok_and(|reader| {
            reader.manifest().hash == hash_owned && reader.manifest().size == expected_size
        })
    })
    .await
    .map_err(|err| format!("CAS readiness probe join error: {err}"))?;
    memo.insert(cache_key, cas_ready);
    Ok(cas_ready)
}

#[allow(clippy::too_many_arguments)]
async fn flush_pin_chunk(
    jobs: &JobStore,
    store: &Store,
    file_store: &FileStore,
    space: &ItemSpaceKey,
    chunk: &mut Vec<ResolvedPinCandidate>,
    chunk_item_refs: &mut BTreeMap<String, PinRefKey>,
    claimed_item_binding: &mut BTreeMap<String, PinRefKey>,
    ready_memo: &mut BTreeMap<(String, String, u64), bool>,
    stats: &mut VersionPinStats,
) -> Result<(), BoxError> {
    if chunk.is_empty() {
        return Ok(());
    }
    let entries: Vec<OfflineVersionPinEntry> = chunk.iter().map(|c| c.entry.clone()).collect();
    let report = jobs
        .register_offline_version_pins_verified(file_store, &entries)
        .await?;
    if report.outcomes.len() != chunk.len() {
        return Err(format!(
            "offline version pin report outcome count mismatch: expected {}, got {}",
            chunk.len(),
            report.outcomes.len()
        )
        .into());
    }
    for (cand, outcome) in chunk.drain(..).zip(report.outcomes) {
        match outcome {
            OfflineVersionPinOutcome::Inserted => {
                stats.ready += 1;
                stats.inserted += 1;
                claimed_item_binding.insert(cand.entry.item_id, cand.ref_key);
            }
            OfflineVersionPinOutcome::AlreadyPresent => {
                stats.ready += 1;
                stats.already_present += 1;
                claimed_item_binding.insert(cand.entry.item_id, cand.ref_key);
            }
            OfflineVersionPinOutcome::ConflictDifferentHash => {
                stats.conflicts += 1;
                if is_file_verified_ready(
                    store,
                    file_store,
                    space,
                    &cand.entry.item_id,
                    &cand.imported_hash,
                    cand.imported_size,
                    ready_memo,
                )
                .await?
                {
                    stats.ready += 1;
                }
            }
            OfflineVersionPinOutcome::SkippedNotReady => {}
        }
    }
    chunk_item_refs.clear();
    Ok(())
}

/// Register verified historical version pins from `ingest_ledger` into `weft-ingest`
/// via `JobStore::register_offline_version_pins_verified`.
///
/// Requires a physical CAS manifest in `cas_target_root`, an alive canonical `File` item,
/// `LocalFileStatus::Ready`, and an exact `trove-management` scope binding on the local node.
/// Never writes fake or unverified pins.
pub async fn register_offline_version_pins(
    target_url: &str,
    space: &ItemSpaceKey,
    cas_target_root: Option<&Path>,
    ledger_rows: &[IngestLedgerRow],
    scope_ctx: &ImportedScopeContext,
    progress: &ProgressEmitter,
) -> Result<VersionPinStats, BoxError> {
    let mut stats = VersionPinStats {
        input: ledger_rows.len(),
        ..VersionPinStats::default()
    };
    if ledger_rows.is_empty() {
        return Ok(stats);
    }

    progress.emit_transition("version_pins", None, 0, 0, Some("mapping"));
    let subscriptions = load_catalog_subscriptions(target_url, &space.workspace_id).await?;
    let store = Store::open_existing(target_url).await?;
    let result: Result<VersionPinStats, BoxError> = async {
        let node_id = store.identity().await?;
        let index = FileLookupIndex::build(&scope_ctx.files);
        let mut candidates = Vec::new();

        for row in ledger_rows {
            let Some(version_pin) = row
                .version_pin
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            stats.pinned += 1;

            if version_pin.len() > 4096 || version_pin.contains('\0') {
                continue;
            }
            let Ok((provider_slug, plugin_id)) = canonical_ingest_plugin_id(&row.provider_id)
            else {
                continue;
            };
            let publication_provider = if identity::is_local_provider(&provider_slug) {
                identity::LOCAL_PUBLICATION_PROVIDER.to_owned()
            } else {
                plugin_id.clone()
            };
            let row_hash = row.blake3_hex.trim().to_ascii_lowercase();
            if !is_valid_cas_hash(&row_hash) {
                continue;
            }
            let Ok(row_size) = u64::try_from(row.size_bytes) else {
                continue;
            };

            let (canonical_id, expected_target_key) = if let Some(explicit_canonical) = row
                .canonical_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let tk = row.target_key.trim();
                let explicit_tk = is_valid_cas_hash(tk).then(|| tk.to_owned());
                (explicit_canonical.to_owned(), explicit_tk)
            } else {
                let tk = row.target_key.trim();
                if tk.is_empty() {
                    continue;
                }
                (tk.to_owned(), None)
            };

            let Some(target) = index.resolve_target(
                row,
                &provider_slug,
                &publication_provider,
                &row_hash,
                row_size,
            ) else {
                continue;
            };
            let Some(source_id) = resolve_source_id(
                row,
                &plugin_id,
                &canonical_id,
                target,
                scope_ctx,
                &subscriptions,
            ) else {
                continue;
            };
            let Ok(pub_scope) =
                management_publication_scope(&source_id, &plugin_id, &space.workspace_id, &node_id)
            else {
                continue;
            };

            let entry = OfflineVersionPinEntry {
                scope: OfflineVersionPinScope {
                    namespace: "trove".into(),
                    publication_scope: pub_scope,
                    plugin_id,
                    target_node: node_id.clone(),
                    space: space.clone(),
                },
                canonical_id,
                target_key: expected_target_key,
                version_pin: version_pin.to_owned(),
                item_id: target.file_uuid.clone(),
                file_hash: row_hash,
                file_size: row_size,
            };
            let Ok(target_key) = entry.validate() else {
                continue;
            };
            stats.mappable += 1;
            let ref_key = (
                entry.scope.namespace.clone(),
                entry.scope.publication_scope.clone(),
                target_key,
            );
            candidates.push(ResolvedPinCandidate {
                entry,
                ref_key,
                imported_hash: target.blake3_hex.clone(),
                imported_size: target.size_bytes,
            });
        }

        // Physical CAS manifest verification is mandatory: without `--cas-target-root`
        // we never register unverified pins.
        let Some(cas_root) = cas_target_root else {
            return Ok(stats);
        };
        if candidates.is_empty() {
            return Ok(stats);
        }

        let cas_root_owned = cas_root.to_path_buf();
        let file_store = tokio::task::spawn_blocking(move || FileStore::open(&cas_root_owned))
            .await
            .map_err(|err| format!("CAS open join error for offline version pins: {err}"))??;

        {
            use weft_storage::sea_orm::TransactionTrait;
            let tx = store.connection().begin().await?;
            JobStore::ensure_schema(&tx).await?;
            tx.commit().await?;
        }
        let jobs = JobStore::new(&store);
        let mut claimed_item_binding = load_existing_item_bindings(&store, space).await?;
        let mut ready_memo: BTreeMap<(String, String, u64), bool> = BTreeMap::new();
        let mut chunk: Vec<ResolvedPinCandidate> =
            Vec::with_capacity(MAX_OFFLINE_VERSION_PIN_BATCH);
        let mut chunk_item_refs: BTreeMap<String, PinRefKey> = BTreeMap::new();
        let mut batch_num = 0_u64;
        let mut processed = 0_u64;

        for cand in candidates {
            processed += 1;

            // Detect ledger-vs-canonical-file hash/size disagreement before CAS check so
            // a stale hash missing from CAS is still accounted as a conflict when the
            // canonical imported File itself is verified Ready.
            if cand.entry.file_hash != cand.imported_hash
                || cand.entry.file_size != cand.imported_size
            {
                if is_file_verified_ready(
                    &store,
                    &file_store,
                    space,
                    &cand.entry.item_id,
                    &cand.imported_hash,
                    cand.imported_size,
                    &mut ready_memo,
                )
                .await?
                {
                    stats.ready += 1;
                    stats.conflicts += 1;
                }
                continue;
            }

            // Avoid intra-batch `item_bound_in_space` rollback when two distinct targets
            // point at the same canonical File item: flush earlier candidates first so we
            // know whether the File item was actually bound.
            if chunk_item_refs
                .get(&cand.entry.item_id)
                .is_some_and(|prev| prev != &cand.ref_key)
            {
                flush_pin_chunk(
                    &jobs,
                    &store,
                    &file_store,
                    space,
                    &mut chunk,
                    &mut chunk_item_refs,
                    &mut claimed_item_binding,
                    &mut ready_memo,
                    &mut stats,
                )
                .await?;
                batch_num += 1;
            }

            if claimed_item_binding
                .get(&cand.entry.item_id)
                .is_some_and(|prev| prev != &cand.ref_key)
            {
                if is_file_verified_ready(
                    &store,
                    &file_store,
                    space,
                    &cand.entry.item_id,
                    &cand.imported_hash,
                    cand.imported_size,
                    &mut ready_memo,
                )
                .await?
                {
                    stats.ready += 1;
                    stats.conflicts += 1;
                }
                continue;
            }

            chunk_item_refs
                .entry(cand.entry.item_id.clone())
                .or_insert_with(|| cand.ref_key.clone());
            chunk.push(cand);

            if chunk.len() >= MAX_OFFLINE_VERSION_PIN_BATCH {
                flush_pin_chunk(
                    &jobs,
                    &store,
                    &file_store,
                    space,
                    &mut chunk,
                    &mut chunk_item_refs,
                    &mut claimed_item_binding,
                    &mut ready_memo,
                    &mut stats,
                )
                .await?;
                batch_num += 1;
                let cursor = format!("batch:{batch_num}");
                progress.emit_tick("version_pins", None, processed, batch_num, Some(&cursor));
            }
        }

        if !chunk.is_empty() {
            flush_pin_chunk(
                &jobs,
                &store,
                &file_store,
                space,
                &mut chunk,
                &mut chunk_item_refs,
                &mut claimed_item_binding,
                &mut ready_memo,
                &mut stats,
            )
            .await?;
            batch_num += 1;
            let cursor = format!("batch:{batch_num}");
            progress.emit_tick("version_pins", None, processed, batch_num, Some(&cursor));
        }

        Ok(stats)
    }
    .await;

    let close_res = store.close().await;
    let stats = result?;
    close_res?;
    Ok(stats)
}

/// Collect unique `(work_id -> (author_uuid, author_scope))` and canonical imported File targets
/// from bundle rows.
pub fn build_scope_context(
    files: &[super::bundle::FileRow],
    artifact_by_id: &BTreeMap<i64, &super::bundle::ArtifactRow>,
    resolved_artifacts: &BTreeMap<i64, (String, String, AccountScope)>,
    edges: &[super::bundle::EdgeRow],
    author_scopes: &BTreeMap<i64, AccountScope>,
    state: &super::state::ImportState,
) -> ImportedScopeContext {
    let mut work_authors: BTreeMap<i64, BTreeSet<i64>> = BTreeMap::new();
    for edge in edges {
        if matches!(
            edge.relation.as_str(),
            "trove:authored_by" | trove_core::library::catalog::AUTHORED_RELATION
        ) {
            if edge.from_table == "works" && edge.to_table == "authors" {
                work_authors
                    .entry(edge.from_id)
                    .or_default()
                    .insert(edge.to_id);
            } else if edge.from_table == "authors" && edge.to_table == "works" {
                work_authors
                    .entry(edge.to_id)
                    .or_default()
                    .insert(edge.from_id);
            }
        }
    }
    let mut work_unique_author = BTreeMap::new();
    for (wid, author_ids) in work_authors {
        if author_ids.len() == 1
            && let Some(&aid) = author_ids.iter().next()
            && let Some(author_uuid) = state.get_item("authors", aid)
            && let Some(scope) = author_scopes.get(&aid)
        {
            work_unique_author.insert(wid, (author_uuid.to_owned(), scope.clone()));
        }
    }

    let mut imported_files = Vec::with_capacity(files.len());
    for row in files {
        let Some(file_uuid) = state.get_item("files", row.id) else {
            continue;
        };
        let Some(&artifact) = artifact_by_id.get(&row.artifact_id) else {
            continue;
        };
        let Some((provider_slug, publication_provider, artifact_scope)) =
            resolved_artifacts.get(&row.artifact_id)
        else {
            continue;
        };
        let blake3_hex = row.blake3_hex.trim().to_ascii_lowercase();
        let Ok(size_bytes) = u64::try_from(row.size_bytes) else {
            continue;
        };
        let media_val = artifact.external_val.trim().to_owned();
        let media_ns = identity::scoped_entity_external_id(
            publication_provider,
            artifact_scope,
            &ExternalId {
                namespace: artifact.external_ns.trim().to_owned(),
                value: media_val.clone(),
            },
        )
        .map(|id| id.namespace)
        .unwrap_or_else(|_| artifact.external_ns.trim().to_owned());
        let variant_key = if row.variant_key.trim().is_empty() {
            facts::DEFAULT_VARIANT_KEY.to_owned()
        } else {
            row.variant_key.trim().to_owned()
        };
        imported_files.push(ImportedFileTarget {
            file_row_id: row.id,
            artifact_row_id: row.artifact_id,
            work_row_id: artifact.work_id,
            file_uuid: file_uuid.to_owned(),
            blake3_hex,
            size_bytes,
            provider_slug: provider_slug.clone(),
            artifact_scope: artifact_scope.clone(),
            media_ns,
            media_val,
            variant_key,
            is_preferred: row.is_preferred,
        });
    }

    ImportedScopeContext {
        files: imported_files,
        work_unique_author,
    }
}
