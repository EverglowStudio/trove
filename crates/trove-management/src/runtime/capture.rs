//! One ephemeral Capture, owned by the existing management execution.
use super::{execution, *};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::watch;
use trove_browser_contract::{
    Capture, encode_ingest_context, http_url, media_id, page_id, unix_ms,
};
use weft_plugin_host::Attempt;
use weft_route::{AcquireRoute, RouteError, RouteLease, RoutePermit, RouteSelection};

mod writeback;
pub use writeback::CaptureWritebackPage;

// No Debug and no serialized product record: these fields contain upstream
// authorization material, not node Account credentials or durable job input.
pub(super) struct Input {
    capture: Box<Capture>,
    media_id: String,
    selection: RouteSelection,
    pub(super) replay_retry: bool,
    // A browser-authenticated first start may switch to its stripped selector
    // only with the same eligible node account observed at admission.
    replay_account: Option<AccountRevision>,
}

impl Input {
    pub(super) fn from_replay_spec(
        spec: &store::CaptureReplaySpec,
        route_override: Option<&RouteChoice>,
    ) -> Result<(Self, store::ReplayRouteSelection)> {
        let route = match route_override {
            Some(choice) if choice.selection.is_some() => {
                store::ReplayRouteSelection::from_route_choice(choice)?
            }
            _ => spec.route.clone(),
        };
        let capture = spec.materialize_capture(now()?)?;
        Ok((
            Self {
                capture: Box::new(capture),
                media_id: spec.media_id.clone(),
                selection: route.to_route_selection(),
                replay_retry: true,
                replay_account: None,
            },
            route,
        ))
    }

    pub(super) async fn build_replay_spec(
        &mut self,
        store: &ManagementStore,
        registry: &PluginRegistry,
        binding: &Binding,
    ) -> Option<store::CaptureReplaySpec> {
        if !store::jobs::capture_has_non_allowlisted_headers(&self.capture) {
            return store::CaptureReplaySpec::from_capture(
                &self.capture,
                &self.media_id,
                &self.selection,
                false,
            );
        }
        if self.capture.provider == "browser" || self.capture.observed_snapshot.is_some() {
            return None;
        }
        let candidate = store::CaptureReplaySpec::from_capture(
            &self.capture,
            &self.media_id,
            &self.selection,
            true,
        )?;
        let stripped_capture = candidate.materialize_capture(now().ok()?).ok()?;
        let (_, account_policy) = registry
            .resolve(&binding.request.plugin_id, Some(&binding.request.artifact))
            .await
            .ok()?;
        let fallback = resolve_fallback_node_account(
            store,
            &binding.request.plugin_id,
            &stripped_capture,
            account_policy.as_deref(),
        )
        .await
        .ok()??;
        self.replay_account = Some(fallback.revision);
        Some(candidate)
    }

    // A route wait can consume the remaining lifetime. A stripped selector
    // requires the exact account bound to this attempt and rechecked after acquire.
    fn after_route(
        &self,
        replay: Option<&store::CaptureReplaySpec>,
        bound: Option<&AccountRevision>,
        now_ms: u64,
    ) -> Result<Option<Capture>> {
        if store::jobs::capture_has_non_allowlisted_headers(&self.capture)
            && (bound.is_none() || bound != self.replay_account.as_ref())
        {
            return Ok(None);
        }
        queued_capture(&self.capture, replay, now_ms)
    }

    pub(super) fn take(request: &mut Start) -> Result<Option<Self>> {
        let Some(input) = std::mem::take(&mut request.captured_file).into_option() else {
            return Ok(None);
        };
        if !request.anonymous || request.account_id.is_some() || !request.context_json.is_empty() {
            return Err(Error::Invalid(
                "captured file requires anonymous without other context",
            ));
        }
        let selection = match request.route.as_option().and_then(|r| r.selection.as_ref()) {
            Some(route_choice::Selection::Direct(true)) => RouteSelection::Direct,
            Some(route_choice::Selection::Node(id)) => RouteSelection::Node(id.clone()),
            Some(route_choice::Selection::Pool(id)) => RouteSelection::Pool(id.clone()),
            _ => {
                return Err(Error::Invalid(
                    "captured file requires direct, node or pool",
                ));
            }
        };
        if input.capture_v1_json.len() > store::MAX_CONTEXT_BYTES {
            return Err(Error::Capacity);
        }
        let capture = Capture::parse(&input.capture_v1_json, now()?).map_err(contract_error)?;
        let matches_single_media = capture.media.len() == 1
            && media_id(&capture, &capture.media[0]).map_err(contract_error)? == input.media_id;
        let matches_observed_snapshot = capture.provider != "browser"
            && capture.observed_snapshot.as_ref().is_some_and(|snapshot| {
                let page_match = page_id(&capture)
                    .map(|pid| pid == input.media_id)
                    .unwrap_or(false);
                let work_match = input.media_id == snapshot.work_id
                    || input.media_id == format!("{}:work:{}", capture.provider, snapshot.work_id);
                page_match || work_match
            });
        if !matches_single_media && !matches_observed_snapshot {
            return Err(Error::Invalid(
                "captured file requires one media or observed snapshot identity",
            ));
        }
        Ok(Some(Self {
            capture: Box::new(capture),
            media_id: input.media_id,
            selection,
            replay_retry: false,
            replay_account: None,
        }))
    }

    pub(super) async fn check_binding(
        &self,
        store: &ManagementStore,
        binding: &Binding,
    ) -> Result<()> {
        let record = store
            .get(Key {
                kind: "source".into(),
                id: binding.source_id.clone(),
                ..Default::default()
            })
            .await?;
        let Some(record::Value::Source(source)) = record.value else {
            return Err(Error::Schema);
        };
        if !source.enabled {
            return Err(Error::Disabled);
        }
        let request = &binding.request;
        if record.revision != binding.source_revision
            || source.id != binding.source_id
            || source.provider != format!("trove.{}", self.capture.provider)
            || source.provider != request.plugin_id
            || source.execution_node_id != store.node_id
            || source.execution_node_id != request.target_node
            || source.remote_id != self.media_id
            || source.remote_id != request.source
            || source.workspace_id != request.space.workspace_id
            || request.space.app_id != "trove"
            || source.parent_item_id != request.parent_item_id
            || source.entry_name != request.name
            || request.expected_root.is_some()
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}

// Leave the plugin at least half of its admission window for initial discovery.
// Only an accepted, secret-free selector can issue a new envelope. In particular,
// a generic browser handoff and a passive snapshot keep their original deadline.
fn queued_capture(
    capture: &Capture,
    replay: Option<&store::CaptureReplaySpec>,
    now_ms: u64,
) -> Result<Option<Capture>> {
    if capture.provider == "browser"
        || capture.observed_snapshot.is_some()
        || capture.expires_at_ms.saturating_sub(now_ms)
            > trove_browser_contract::MAX_LIFETIME_MS / 2
    {
        return Ok(None);
    }
    replay
        .map(|spec| spec.materialize_capture(now_ms))
        .transpose()
}

fn now() -> Result<u64> {
    unix_ms().map_err(contract_error)
}

fn contract_error(error: trove_browser_contract::Error) -> Error {
    match error {
        trove_browser_contract::Error::Capacity => Error::Capacity,
        trove_browser_contract::Error::Expired => {
            Error::Ingest(weft_ingest::Error::ContextPreparation(Arc::new(
                connectrpc::ConnectError::unauthenticated("captured file has expired"),
            )))
        }
        _ => Error::Invalid("invalid captured file"),
    }
}

// Concrete preparation state, including the retained permit and first typed
// error. No second execution registry, task, runtime or durable lease.
struct Preparation {
    input: Input,
    store: ManagementStore,
    account_policy: Option<Arc<CaptureAccountPolicy>>,
    binding: Binding,
    routes: Arc<RouteRuntime>,
    revoked: watch::Sender<Option<CancellationToken>>,
    permit: Mutex<Option<RoutePermit>>,
    failure: Mutex<Option<Error>>,
    entered: AtomicBool,
}

impl Preparation {
    fn writeback(&self) -> bool {
        cfg!(target_os = "macos")
            && self.store.connection.get_database_backend() == sea_orm::DbBackend::Sqlite
            && self.binding.request.incremental.is_none()
            && self.binding.placement.is_none()
    }

    fn callback(self: &Arc<Self>) -> weft_ingest::ContextPreparation {
        let retained = self.clone();
        Arc::new(move |attempt, stopped| {
            let retained = retained.clone();
            async move {
                let result = if retained.entered.swap(true, Ordering::AcqRel) {
                    Err(Error::Conflict)
                } else {
                    retained.prepare(&attempt, &stopped).await
                };
                result.map_err(|error| {
                    let code = error.code();
                    retained
                        .failure
                        .lock()
                        .expect("capture preparation error")
                        .get_or_insert(error);
                    connectrpc::ConnectError::new(code, "captured file preparation failed")
                })
            }
            .boxed()
        })
    }

    async fn prepare(&self, attempt: &Attempt, stopped: &CancellationToken) -> Result<Vec<u8>> {
        current(attempt, stopped)?;
        let replay = self.binding.capture_replay.as_ref();
        // Choose the account before binding the invocation. Never mix the
        // original browser headers with a node account or change it under lease.
        let stripped = if self.input.replay_account.is_some() {
            queued_capture(&self.input.capture, replay, now()?)?
        } else {
            None
        };
        let capture = stripped.as_ref().unwrap_or(&self.input.capture);
        let fallback = tokio::select! { biased;
            _ = stopped.cancelled() => return Err(Error::Ingest(weft_ingest::Error::Cancelled)),
            result = resolve_fallback_node_account(
                &self.store,
                &self.binding.request.plugin_id,
                capture,
                self.account_policy.as_deref(),
            ) => result?,
        };
        current(attempt, stopped)?;
        if stripped.is_some()
            && fallback.as_ref().map(|a| &a.revision) != self.input.replay_account.as_ref()
        {
            return Err(Error::Conflict);
        }
        attempt
            .bind_account_ref(
                fallback
                    .as_ref()
                    .map(|account| account.revision.account_id.as_str()),
            )
            .map_err(|e| Error::Ingest(weft_ingest::Error::Provider(e)))?;
        let invocation = attempt.invocation();
        // External capture starts accept only attempt 1; internal replay retries
        // constructed from a secret-free durable CaptureReplaySpec advance attempt.
        let valid_attempt = if self.input.replay_retry {
            invocation.attempt >= 1
        } else {
            invocation.attempt == 1
        };
        if !valid_attempt || invocation.request_id != self.binding.request.key.request_id()? {
            return Err(Error::Conflict);
        }
        let permit = acquire_capture_route(
            &self.routes,
            AcquireRoute {
                plugin_id: self.binding.request.plugin_id.clone(),
                request_id: invocation.request_id,
                attempt: invocation.attempt,
                selection: self.input.selection.clone(),
            },
            stopped,
        )
        .await?;
        let lease = permit.lease().clone();
        let cancellation = permit.cancellation();
        // Store BEFORE Source/account/clock/encoding checks: even a post-acquire
        // rejection must reach explicit Release ACK, after the original RunHandle joins.
        *self.permit.lock().expect("capture route") = Some(permit);
        self.revoked.send_replace(Some(cancellation));
        self.input.check_binding(&self.store, &self.binding).await?;
        current(attempt, stopped)?;
        if let Some(selected) = &fallback {
            let rechecked = tokio::select! { biased;
                _ = stopped.cancelled() => return Err(Error::Ingest(weft_ingest::Error::Cancelled)),
                result = resolve_fallback_node_account(
                    &self.store,
                    &self.binding.request.plugin_id,
                    capture,
                    self.account_policy.as_deref(),
                ) => result?,
            };
            match rechecked {
                Some(current_account)
                    if current_account.revision == selected.revision
                        && current_account.context == selected.context => {}
                _ => return Err(Error::Conflict),
            }
            current(attempt, stopped)?;
        }
        let now_ms = now()?;
        let fresh = self.input.after_route(
            replay,
            fallback.as_ref().map(|account| &account.revision),
            now_ms,
        )?;
        let bytes = encode_capture_context(
            fresh.as_ref().unwrap_or(capture),
            &lease,
            now_ms,
            fallback.as_ref().map(|account| &account.context),
        )?;
        // Enroll the validated attempt before the provider receives any input.
        // A process exit immediately after publication is recoverable from the Job target.
        if self.writeback() {
            self.store
                .enroll_capture_writeback(&self.binding, self.input.replay_retry)
                .await?;
        }
        current(attempt, stopped)?;
        Ok(bytes)
    }

    fn restore<T>(&self, result: Result<T>) -> Result<T> {
        let cause = self
            .failure
            .lock()
            .expect("capture preparation error")
            .clone();
        match (result, cause) {
            (Err(error), Some(cause)) => Err(restore_cause(error, &cause)),
            (Ok(_), Some(cause)) => Err(cause),
            (result, None) => result,
        }
    }
}

fn current(attempt: &Attempt, stopped: &CancellationToken) -> Result<()> {
    if stopped.is_cancelled() {
        return Err(Error::Ingest(weft_ingest::Error::Cancelled));
    }
    attempt
        .ensure_current()
        .map_err(|e| Error::Ingest(weft_ingest::Error::Provider(e)))
}

const MAX_FALLBACK_ACCOUNTS: u64 = 64;

/// Provider-declared origin scopes and top-level account context keys extracted
/// from a validated `browser-credentials.v1.json` declaration.
pub(super) struct CaptureAccountPolicy {
    collection: trove_browser_contract::rules::CollectionRule,
    allowed_keys: std::collections::BTreeSet<String>,
}

impl CaptureAccountPolicy {
    pub(super) fn from_declaration(
        declaration: &trove_browser_contract::rules::Declaration,
    ) -> Self {
        use std::collections::BTreeSet;
        use trove_browser_contract::rules::ContextGuard;

        let mut allowed_keys = BTreeSet::new();
        let mut forbidden_keys = BTreeSet::new();
        let mut root_only_keys: Option<BTreeSet<String>> = None;

        for key in declaration.context.initial.keys() {
            allowed_keys.insert(key.clone());
        }
        for replace in &declaration.context.replace {
            if let Some(root) = replace.path.first() {
                allowed_keys.insert(root.clone());
            }
        }
        for guard in &declaration.context.guards {
            match guard {
                ContextGuard::Equals { path, .. }
                | ContextGuard::AllowedOrigin { path, .. }
                | ContextGuard::OriginMatches { path }
                | ContextGuard::CookieSession { path, .. }
                | ContextGuard::KindIfPresent { path, .. } => {
                    if let Some(root) = path.first() {
                        allowed_keys.insert(root.clone());
                    }
                }
                ContextGuard::OneOfPresent { paths } => {
                    for path in paths {
                        if let Some(root) = path.first() {
                            allowed_keys.insert(root.clone());
                        }
                    }
                }
                ContextGuard::Absent { path } => {
                    if path.len() == 1 {
                        forbidden_keys.insert(path[0].clone());
                    }
                }
                ContextGuard::OnlyKeys { path, keys } => {
                    if path.is_empty() {
                        let set: BTreeSet<String> = keys.iter().cloned().collect();
                        allowed_keys.extend(set.iter().cloned());
                        root_only_keys = Some(match root_only_keys {
                            Some(existing) => existing.intersection(&set).cloned().collect(),
                            None => set,
                        });
                    } else if let Some(root) = path.first() {
                        allowed_keys.insert(root.clone());
                    }
                }
            }
        }
        if let Some(only) = root_only_keys {
            allowed_keys.retain(|key| only.contains(key));
        }
        for forbidden in forbidden_keys {
            allowed_keys.remove(&forbidden);
        }
        for &reserved in RESERVED_CAPTURE_ACCOUNT_KEYS {
            allowed_keys.remove(reserved);
        }
        Self {
            collection: declaration.collection.clone(),
            allowed_keys,
        }
    }
}

const RESERVED_CAPTURE_ACCOUNT_KEYS: &[&str] = &[
    "version",
    "capture",
    "route",
    trove_core::library::catalog::SUBSCRIPTION_RUN_CONTEXT_KEY,
    "filters",
    "since_id",
    "skip_keys",
    "retry_keys",
];

#[derive(PartialEq, Eq)]
struct AccountRevision {
    account_id: String,
    account_revision: u64,
    credential_revision: u64,
}

// Secret-bearing fallback node account material; deliberately omits Debug/Serialize.
struct FallbackAccount {
    revision: AccountRevision,
    context: serde_json::Map<String, serde_json::Value>,
}

fn can_attach_node_account(capture: &Capture) -> bool {
    capture.provider != "browser"
        && capture.observed_snapshot.is_none()
        && !has_page_auth_headers(capture)
}

fn has_page_auth_headers(capture: &Capture) -> bool {
    capture.page.headers.as_ref().is_some_and(|headers| {
        headers.values.iter().any(|header| {
            let name = header.name.trim();
            name.eq_ignore_ascii_case("cookie") || name.eq_ignore_ascii_case("authorization")
        })
    })
}

fn capture_page_origin(capture: &Capture) -> Result<String> {
    Ok(http_url(&capture.page.url)
        .map_err(contract_error)?
        .origin()
        .ascii_serialization())
}

fn parse_exact_origin(raw: &str) -> Option<String> {
    if raw.is_empty() || raw.trim() != raw || raw.chars().any(char::is_control) {
        return None;
    }
    let parsed = reqwest::Url::parse(raw).ok()?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
        || parsed.query().is_some()
        || !(parsed.path().is_empty() || parsed.path() == "/")
    {
        return None;
    }
    let checked = http_url(raw).ok()?;
    Some(checked.origin().ascii_serialization())
}

fn credential_matches_origin(
    context: &serde_json::Map<String, serde_json::Value>,
    page_origin: &str,
    policy: &CaptureAccountPolicy,
) -> bool {
    let mut has_explicit_origin = false;
    for field in ["site", "web_base"] {
        if let Some(value) = context.get(field) {
            let Some(raw) = value.as_str() else {
                return false;
            };
            if parse_exact_origin(raw).as_deref() != Some(page_origin) {
                return false;
            }
            has_explicit_origin = true;
        }
    }
    if has_explicit_origin {
        return true;
    }
    policy.collection.validate_origin(page_origin).is_ok()
}

fn filter_allowed_account_context(
    context: &serde_json::Map<String, serde_json::Value>,
    policy: &CaptureAccountPolicy,
) -> serde_json::Map<String, serde_json::Value> {
    context
        .iter()
        .filter(|(key, _)| policy.allowed_keys.contains(key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

async fn resolve_fallback_node_account(
    store: &ManagementStore,
    plugin_id: &str,
    capture: &Capture,
    policy: Option<&CaptureAccountPolicy>,
) -> Result<Option<FallbackAccount>> {
    use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect};
    use store::entities::record as rows;

    let Some(policy) = policy else {
        return Ok(None);
    };
    if !can_attach_node_account(capture) || policy.allowed_keys.is_empty() {
        return Ok(None);
    }
    let page_origin = capture_page_origin(capture)?;
    let tx = store.begin().await?;
    let result = async {
        ManagementStore::lock(&tx).await?;
        let ids: Vec<String> = rows::Entity::find()
            .select_only()
            .column(rows::Column::Id)
            .filter(rows::Column::Kind.eq("account"))
            .filter(rows::Column::Provider.eq(plugin_id))
            .order_by_asc(rows::Column::Id)
            .limit(MAX_FALLBACK_ACCOUNTS + 1)
            .into_tuple()
            .all(&tx)
            .await?;
        if ids.len() > MAX_FALLBACK_ACCOUNTS as usize {
            return Ok(None);
        }
        let mut matched: Option<FallbackAccount> = None;
        for account_id in ids {
            let record = match store::read(&tx, "account", &account_id).await {
                Ok(record) => record,
                Err(Error::NotFound) => continue,
                Err(error) => return Err(error),
            };
            let Some(record::Value::Account(account)) = record.value else {
                continue;
            };
            if !account.enabled || account.provider != plugin_id {
                continue;
            }
            let snapshot = match store
                .credential_snapshot_in(&tx, &account.id, plugin_id)
                .await
            {
                Ok(snapshot) => snapshot,
                Err(
                    Error::Disabled
                    | Error::NotFound
                    | Error::Conflict
                    | Error::CredentialUnavailable(_),
                ) => continue,
                Err(error) => return Err(error),
            };
            let raw_context = match store::credential_context(&snapshot.payload) {
                Ok(context) => context,
                Err(_) => continue,
            };
            if !credential_matches_origin(&raw_context, &page_origin, policy) {
                continue;
            }
            let filtered = filter_allowed_account_context(&raw_context, policy);
            if filtered.is_empty() {
                continue;
            }
            if matched.is_some() {
                // Ambiguous ready accounts for this provider/origin: fail closed.
                return Ok(None);
            }
            matched = Some(FallbackAccount {
                revision: AccountRevision {
                    account_id: account.id,
                    account_revision: snapshot.account_revision,
                    credential_revision: snapshot.credential_revision,
                },
                context: filtered,
            });
        }
        Ok(matched)
    }
    .await;
    store::finish(tx, result).await
}

fn encode_capture_context(
    capture: &Capture,
    lease: &RouteLease,
    now_ms: u64,
    fallback: Option<&serde_json::Map<String, serde_json::Value>>,
) -> Result<Vec<u8>> {
    let base = encode_ingest_context(capture, lease, now_ms).map_err(contract_error)?;
    let bytes = match fallback {
        None => base,
        Some(account) => {
            let mut context: serde_json::Map<String, serde_json::Value> =
                serde_json::from_slice(&base).map_err(|_| Error::Schema)?;
            for (key, value) in account {
                // Preserve the capture envelope's authoritative version, capture, and route,
                // and never admit reserved subscription or account job selector keys.
                if RESERVED_CAPTURE_ACCOUNT_KEYS.contains(&key.as_str()) {
                    continue;
                }
                context.insert(key.clone(), value.clone());
            }
            serde_json::to_vec(&context).map_err(|_| Error::Invalid("context JSON"))?
        }
    };
    if bytes.len() > store::MAX_CONTEXT_BYTES {
        return Err(Error::Capacity);
    }
    Ok(bytes)
}

// Replace the callback's safe transport envelope with its original typed
// cause, preserving real Ingest/SQL cleanup errors on their own branch.
fn restore_cause(error: Error, cause: &Error) -> Error {
    match error {
        Error::Ingest(weft_ingest::Error::ContextPreparation(_)) => cause.clone(),
        Error::Ingest(weft_ingest::Error::Cleanup {
            cause: primary,
            cleanup,
        }) => Error::Cleanup {
            cause: Arc::new(restore_cause(
                Error::Ingest(primary.as_ref().clone()),
                cause,
            )),
            cleanup: Arc::new(Error::Ingest(cleanup.as_ref().clone())),
        },
        other if execution::interrupted(&other) => cause.clone(),
        other => Error::Cleanup {
            cause: Arc::new(cause.clone()),
            cleanup: Arc::new(other),
        },
    }
}

async fn acquire_capture_route(
    routes: &RouteRuntime,
    request: AcquireRoute,
    stopped: &CancellationToken,
) -> Result<RoutePermit> {
    // Dropping a pending acquisition cancels its request. Once granted, keep
    // the permit until the original attempt joins. Linking it to writer stop
    // would turn a handoff pause into an independent route withdrawal.
    tokio::select! { biased;
        _ = stopped.cancelled() => Err(Error::Ingest(weft_ingest::Error::Cancelled)),
        permit = routes.acquire(request, CancellationToken::new()) => Ok(permit?),
    }
}

async fn revocation(receiver: &mut watch::Receiver<Option<CancellationToken>>) {
    loop {
        let token = receiver.borrow().clone();
        if let Some(token) = token {
            token.cancelled().await;
            return;
        }
        if receiver.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stop {
    Cancel,
    Shutdown,
    Revoked,
}

impl Stop {
    fn finish(self, joined: Result<JobRecord>) -> Result<JobRecord> {
        match (self, joined) {
            (Self::Revoked, Err(error)) if !execution::interrupted(&error) => Err(error),
            (Self::Revoked, _) => Err(Error::Route(RouteError::Cancelled)),
            (_, joined) => joined,
        }
    }
}

async fn stopping(
    control: &execution::Control,
    receiver: &mut watch::Receiver<Option<CancellationToken>>,
) -> Stop {
    tokio::select! { biased;
        _ = control.cancel.cancelled() => Stop::Cancel,
        _ = control.shutdown.cancelled() => Stop::Shutdown,
        _ = revocation(receiver) => {
            // Recheck after polling revocation: shutdown can arrive between
            // the two polls. Select the original close/join path before issuing
            // any withdrawal; do not relabel an already selected revocation.
            if control.shutdown.is_cancelled() {
                Stop::Shutdown
            } else {
                Stop::Revoked
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute(
    store: ManagementStore,
    ingest: &IngestRuntime,
    routes: Option<Arc<RouteRuntime>>,
    registry: &PluginRegistry,
    binding: &Binding,
    input: Input,
    control: &execution::Control,
) -> Result<JobRecord> {
    Box::pin(execute_inner(
        store, ingest, routes, registry, binding, input, control,
    ))
    .await
}

#[allow(clippy::too_many_arguments)]
async fn execute_inner(
    store: ManagementStore,
    ingest: &IngestRuntime,
    routes: Option<Arc<RouteRuntime>>,
    registry: &PluginRegistry,
    binding: &Binding,
    input: Input,
    control: &execution::Control,
) -> Result<JobRecord> {
    if control.cancel.is_cancelled() {
        return execution::withdraw(ingest, binding).await;
    }
    if control.pause.is_cancelled() {
        return execution::pause_receipt(ingest, binding, &control.progress).await;
    }
    if control.shutdown.is_cancelled() {
        return execution::normalize(
            ingest,
            binding,
            Err(Error::Ingest(weft_ingest::Error::Closed)),
        )
        .await;
    }
    let routes = routes.ok_or(Error::Invalid("route runtime is not attached"))?;
    let capture_concurrency = if input.capture.observed_snapshot.is_some() {
        control.per_provider
    } else {
        1
    };
    let _scratch_guard = match &control.scratch_admission {
        Some(scratch)
            if registry
                .plugin_uses_scratch(&binding.request.plugin_id, &binding.request.artifact)
                .await =>
        {
            let bytes =
                scratch.reservation_for_job(&binding.request, None, None, capture_concurrency);
            match scratch
                .acquire(bytes, &control.cancel, &control.pause, &control.shutdown)
                .await
            {
                Ok(guard) => Some(guard),
                Err(ScratchWaitError::Cancelled) => {
                    return execution::withdraw(ingest, binding).await;
                }
                Err(ScratchWaitError::Paused) => {
                    return execution::pause_receipt(ingest, binding, &control.progress).await;
                }
                Err(ScratchWaitError::Closed) => {
                    return execution::normalize(
                        ingest,
                        binding,
                        Err(Error::Ingest(weft_ingest::Error::Closed)),
                    )
                    .await;
                }
                Err(ScratchWaitError::ExceedsBudget) => return Err(Error::Capacity),
                Err(ScratchWaitError::Io(error)) => return Err(Error::Io(Arc::new(error))),
                Err(ScratchWaitError::Worker(error)) => {
                    return Err(Error::Worker(Arc::new(error)));
                }
            }
        }
        _ => None,
    };
    if control.cancel.is_cancelled() {
        return execution::withdraw(ingest, binding).await;
    }
    if control.pause.is_cancelled() {
        return execution::pause_receipt(ingest, binding, &control.progress).await;
    }
    if control.shutdown.is_cancelled() {
        return execution::normalize(
            ingest,
            binding,
            Err(Error::Ingest(weft_ingest::Error::Closed)),
        )
        .await;
    }
    // Resolve the live plugin AFTER scratch admission so waiting captures observe
    // any plugin respawn that occurred during the scratch wait.
    let (plugin, account_policy) = registry
        .resolve(&binding.request.plugin_id, Some(&binding.request.artifact))
        .await?;
    if plugin.manifest().plugin_id != binding.request.plugin_id
        || plugin.manifest().artifact != binding.request.artifact
    {
        return Err(Error::Conflict);
    }
    if let Some(root) = binding.request.expected_root.as_ref() {
        store
            .reserve_publication_owner(ingest.jobs(), &binding.request, None, root)
            .await?;
    }
    let (tx, mut rx) = watch::channel(None);
    let retained = Arc::new(Preparation {
        input,
        store,
        account_policy,
        binding: binding.clone(),
        routes,
        revoked: tx,
        permit: Mutex::new(None),
        failure: Mutex::new(None),
        entered: AtomicBool::new(false),
    });
    let prepare = retained.callback();
    let running = async {
        // Await admission even if cancel/close arrives during its SQL read.
        let handle = match ingest.start_with_context(&binding.request.key, plugin, prepare).await {
            Ok(handle) => handle,
            Err(error) => return execution::normalize(ingest, binding, Err(error.into())).await,
        };
        let waiting = async {
            tokio::select! { biased;
                reason = stopping(control, &mut rx) => {
                    control.progress.draining();
                    let joined = match reason {
                        Stop::Cancel | Stop::Revoked => cancel_join(ingest, binding, &handle, &retained).await,
                        Stop::Shutdown => {
                            ingest.begin_close();
                            retained.restore(handle.wait().await.map(|s| JobRecord::Full(Box::new(s))).map_err(Error::from))
                        }
                    };
                    reason.finish(joined)
                }
                result = handle.wait() => retained.restore(result.map(|s| JobRecord::Full(Box::new(s))).map_err(Error::from)),
            }
        };
        let outcome = control.progress.observe(handle.progress(), waiting).await;
        execution::normalize(ingest, binding, outcome).await
    }.await;
    let permit = retained.permit.lock().expect("capture route").take();
    let release = match permit {
        Some(permit) => permit.release().await.map_err(Error::from),
        None => Ok(()),
    };
    let result = Error::combine(running, release);
    if retained.writeback() {
        // Freeze the proof before a joined Job can be compacted. The coordinator
        // also reconciles the admission marker after an interrupted publication.
        let frozen = retained
            .store
            .freeze_capture_writeback(&binding.request.key.command_id)
            .await;
        return Error::combine(result, frozen.map(|_| ()));
    }
    result
}

async fn cancel_join(
    ingest: &IngestRuntime,
    binding: &Binding,
    handle: &weft_ingest::RunHandle,
    retained: &Preparation,
) -> Result<JobRecord> {
    let cancelled = ingest
        .cancel_and_wait(&binding.request.key)
        .await
        .map_err(Error::from);
    // cancel_and_wait can itself fail (including concurrent close); always join
    // the original handle as well before permitting route release.
    let joined = handle
        .wait()
        .await
        .map(|s| JobRecord::Full(Box::new(s)))
        .map_err(Error::from);
    let cancelled = retained.restore(cancelled);
    match retained.restore(joined) {
        Err(error) if !execution::interrupted(&error) => {
            Error::combine(Err(error), cancelled.map(|_| ()))
        }
        _ => cancelled,
    }
}

#[cfg(test)]
mod close_contract;
#[cfg(test)]
mod input_contract;
