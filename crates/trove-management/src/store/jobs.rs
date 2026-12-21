use super::{entities::binding, *};
use sea_orm::ActiveModelTrait;
use trove_browser_contract::{
    Capture, CapturedMedia, CapturedPage, CapturedPageMetadata, ObservedSnapshot, ScopedHeaders,
    VERSION as CAPTURE_VERSION, media_id as capture_media_id, page_id as capture_page_id,
};
use weft_ingest::jobs::{JobKey as DurableKey, JobRecord, SubmitJob};
use weft_route::RouteSelection;
use weft_storage::items::ItemSpaceKey;

/// Strict allowlist of non-secret HTTP request headers permitted in a persisted
/// `CaptureReplaySpec`. Cookies, `authorization`, and any custom/session tokens
/// are strictly excluded and rejected at validation time.
pub(crate) const ALLOWED_REPLAY_HEADERS: &[&str] = &[
    "user-agent",
    "accept",
    "accept-language",
    "referer",
    "origin",
];

const MAX_CAPTURE_REPLAY_BINDING_BYTES: usize = MAX_CONTEXT_BYTES + MAX_RECORD_BYTES;

pub(crate) fn is_allowed_replay_header(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    ALLOWED_REPLAY_HEADERS.contains(&lower.as_str())
}

pub(crate) fn capture_has_non_allowlisted_headers(capture: &Capture) -> bool {
    let page_has = capture.page.headers.as_ref().is_some_and(|headers| {
        headers
            .values
            .iter()
            .any(|header| !is_allowed_replay_header(&header.name))
    });
    let media_has = capture.media.iter().any(|media| {
        media
            .headers
            .values
            .iter()
            .any(|header| !is_allowed_replay_header(&header.name))
    });
    page_has || media_has
}

fn filter_non_secret_headers(headers: &ScopedHeaders) -> ScopedHeaders {
    ScopedHeaders {
        origin: headers.origin.clone(),
        values: headers
            .values
            .iter()
            .filter(|header| is_allowed_replay_header(&header.name))
            .cloned()
            .collect(),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub(crate) enum ReplayRouteSelection {
    Direct,
    Node(String),
    Pool(String),
}

impl ReplayRouteSelection {
    pub(crate) fn from_route_selection(selection: &RouteSelection) -> Option<Self> {
        match selection {
            RouteSelection::Direct => Some(Self::Direct),
            RouteSelection::Node(id) => Some(Self::Node(id.clone())),
            RouteSelection::Pool(id) => Some(Self::Pool(id.clone())),
        }
    }

    pub(crate) fn from_route_choice(choice: &RouteChoice) -> Result<Self> {
        match choice.selection.as_ref() {
            Some(route_choice::Selection::Direct(true)) => Ok(Self::Direct),
            Some(route_choice::Selection::Node(id)) => {
                weft_route::validate_route_id(id)
                    .map_err(|_| Error::Invalid("invalid retry route node id"))?;
                Ok(Self::Node(id.clone()))
            }
            Some(route_choice::Selection::Pool(id)) => {
                weft_route::validate_route_id(id)
                    .map_err(|_| Error::Invalid("invalid retry route pool id"))?;
                Ok(Self::Pool(id.clone()))
            }
            _ => Err(Error::Invalid("retry route requires direct, node or pool")),
        }
    }

    pub(crate) fn to_route_selection(&self) -> RouteSelection {
        match self {
            Self::Direct => RouteSelection::Direct,
            Self::Node(id) => RouteSelection::Node(id.clone()),
            Self::Pool(id) => RouteSelection::Pool(id.clone()),
        }
    }

    pub(crate) fn to_route_choice(&self) -> RouteChoice {
        RouteChoice {
            selection: Some(match self {
                Self::Direct => route_choice::Selection::Direct(true),
                Self::Node(id) => route_choice::Selection::Node(id.clone()),
                Self::Pool(id) => route_choice::Selection::Pool(id.clone()),
            }),
            ..Default::default()
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        match self {
            Self::Direct => Ok(()),
            Self::Node(id) | Self::Pool(id) => {
                weft_route::validate_route_id(id).map_err(|_| Error::Schema)
            }
        }
    }
}

/// Strictly secret-free durable browser capture replay specification.
///
/// Persisted on `Binding` only when all retained headers pass `ALLOWED_REPLAY_HEADERS`.
/// Ephemeral cookies and `authorization` headers are never stored; account-backed
/// providers attach fresh live credentials from the Management credential store on retry.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CaptureReplaySpec {
    pub provider: String,
    pub media_id: String,
    pub route: ReplayRouteSelection,
    pub page: CapturedPage,
    pub media: Vec<CapturedMedia>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_metadata: Option<CapturedPageMetadata>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub selected_asset_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_snapshot: Option<ObservedSnapshot>,
}

impl CaptureReplaySpec {
    pub(crate) fn from_capture(
        capture: &Capture,
        media_id: &str,
        route: &RouteSelection,
        allow_stripped_for_node_account: bool,
    ) -> Option<Self> {
        let route = ReplayRouteSelection::from_route_selection(route)?;
        let has_non_allowlisted = capture_has_non_allowlisted_headers(capture);
        if has_non_allowlisted
            && (!allow_stripped_for_node_account
                || capture.provider == "browser"
                || capture.observed_snapshot.is_some())
        {
            return None;
        }
        let spec = Self {
            provider: capture.provider.clone(),
            media_id: media_id.to_owned(),
            route,
            page: CapturedPage {
                url: capture.page.url.clone(),
                title: capture.page.title.clone(),
                source_key: capture.page.source_key.clone(),
                headers: capture.page.headers.as_ref().map(filter_non_secret_headers),
            },
            media: capture
                .media
                .iter()
                .map(|item| CapturedMedia {
                    url: item.url.clone(),
                    display_name: item.display_name.clone(),
                    source_key: item.source_key.clone(),
                    headers: filter_non_secret_headers(&item.headers),
                })
                .collect(),
            page_metadata: capture.page_metadata.clone(),
            selected_asset_ids: capture.selected_asset_ids.clone(),
            observed_snapshot: capture.observed_snapshot.clone(),
        };
        let plugin_id = format!("trove.{}", capture.provider);
        spec.validate_non_secret(&plugin_id, media_id)
            .ok()
            .map(|()| spec)
    }

    pub(crate) fn with_route(&self, route: ReplayRouteSelection) -> Self {
        let mut cloned = self.clone();
        cloned.route = route;
        cloned
    }

    pub(crate) fn materialize_capture(&self, now_ms: u64) -> Result<Capture> {
        let capture = Capture {
            version: CAPTURE_VERSION,
            capture_id: uuid::Uuid::now_v7().to_string(),
            provider: self.provider.clone(),
            captured_at_ms: now_ms,
            expires_at_ms: now_ms.saturating_add(trove_browser_contract::MAX_LIFETIME_MS),
            page: self.page.clone(),
            media: self.media.clone(),
            page_metadata: self.page_metadata.clone(),
            selected_asset_ids: self.selected_asset_ids.clone(),
            observed_snapshot: self.observed_snapshot.clone(),
        };
        capture.validate(now_ms).map_err(|_| Error::Schema)?;
        Ok(capture)
    }

    pub(crate) fn validate_non_secret(&self, plugin_id: &str, source: &str) -> Result<()> {
        use trove_core::library::catalog::facts::{
            validate_replay_public_text, validate_replay_public_url,
        };

        fn check_public_url(raw: &str, field: &str) -> Result<()> {
            validate_replay_public_url(raw, field).map_err(|_| Error::Schema)
        }
        fn check_public_origin(raw: &str, field: &str) -> Result<()> {
            check_public_url(raw, field)?;
            let parsed = reqwest::Url::parse(raw).map_err(|_| Error::Schema)?;
            if parsed.query().is_some()
                || parsed.fragment().is_some()
                || !matches!(parsed.path(), "" | "/")
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        fn check_public_text(raw: &str, field: &str) -> Result<()> {
            validate_replay_public_text(raw, field).map_err(|_| Error::Schema)
        }
        fn check_scoped_headers(headers: &ScopedHeaders) -> Result<()> {
            let ScopedHeaders { origin, values } = headers;
            check_public_origin(origin, "capture replay header origin")?;
            for header in values {
                if !is_allowed_replay_header(&header.name) {
                    return Err(Error::Schema);
                }
                let lower = header.name.trim().to_ascii_lowercase();
                if lower == "origin" {
                    check_public_origin(&header.value, "capture replay origin header")?;
                } else if lower == "referer" {
                    check_public_url(&header.value, "capture replay referer header")?;
                } else {
                    check_public_text(&header.value, "capture replay header value")?;
                }
            }
            Ok(())
        }

        let Self {
            provider,
            media_id,
            route,
            page,
            media,
            page_metadata,
            selected_asset_ids,
            observed_snapshot,
        } = self;

        if format!("trove.{provider}") != plugin_id || media_id != source {
            return Err(Error::Schema);
        }
        route.validate()?;

        let CapturedPage {
            url: page_url,
            title: page_title,
            source_key: page_source_key,
            headers: page_headers,
        } = page;
        check_public_url(page_url, "capture replay page url")?;
        check_public_text(page_title, "capture replay page title")?;
        if let Some(key) = page_source_key {
            check_public_text(key, "capture replay page source key")?;
        }
        if let Some(headers) = page_headers {
            check_scoped_headers(headers)?;
        }
        for CapturedMedia {
            url,
            display_name,
            source_key,
            headers,
        } in media
        {
            check_public_url(url, "capture replay media url")?;
            check_public_text(display_name, "capture replay media display name")?;
            if let Some(key) = source_key {
                check_public_text(key, "capture replay media source key")?;
            }
            check_scoped_headers(headers)?;
        }
        if let Some(trove_browser_contract::CapturedPageMetadata {
            title,
            author,
            summary,
            published_at,
            tags,
            canonical_url,
        }) = page_metadata
        {
            if let Some(title) = title {
                check_public_text(title, "capture replay metadata title")?;
            }
            if let Some(author) = author {
                check_public_text(author, "capture replay metadata author")?;
            }
            if let Some(summary) = summary {
                check_public_text(summary, "capture replay metadata summary")?;
            }
            if let Some(published_at) = published_at {
                check_public_text(published_at, "capture replay metadata published_at")?;
            }
            for tag in tags {
                check_public_text(tag, "capture replay metadata tag")?;
            }
            if let Some(canonical_url) = canonical_url {
                check_public_url(canonical_url, "capture replay metadata canonical_url")?;
            }
        }
        for asset_id in selected_asset_ids {
            check_public_text(asset_id, "capture replay selected asset id")?;
        }
        if let Some(trove_browser_contract::ObservedSnapshot {
            schema,
            work_id,
            canonical_url,
            author,
            title,
            body,
            published_at,
            tags,
            references,
            assets,
        }) = observed_snapshot
        {
            if let Some(refs) = references {
                for id in refs.identifiers() {
                    check_public_text(id, "capture replay reference id")?;
                }
            }
            check_public_text(schema, "capture replay snapshot schema")?;
            check_public_text(work_id, "capture replay snapshot work_id")?;
            check_public_url(canonical_url, "capture replay snapshot canonical_url")?;
            if let Some(trove_browser_contract::ObservedAuthor {
                id,
                display_name,
                handle,
                profile_url,
            }) = author
            {
                check_public_text(id, "capture replay snapshot author id")?;
                if let Some(name) = display_name {
                    check_public_text(name, "capture replay snapshot author display_name")?;
                }
                if let Some(handle) = handle {
                    check_public_text(handle, "capture replay snapshot author handle")?;
                }
                if let Some(profile_url) = profile_url {
                    check_public_url(profile_url, "capture replay snapshot author profile_url")?;
                }
            }
            if let Some(title) = title {
                check_public_text(title, "capture replay snapshot title")?;
            }
            if let Some(body) = body {
                check_public_text(body, "capture replay snapshot body")?;
            }
            if let Some(published_at) = published_at {
                check_public_text(published_at, "capture replay snapshot published_at")?;
            }
            for tag in tags {
                check_public_text(tag, "capture replay snapshot tag")?;
            }
            for trove_browser_contract::ObservedAsset {
                asset_id,
                kind: _,
                url,
                display_name,
                mime_type,
                width: _,
                height: _,
                duration_ms: _,
                bitrate_bps: _,
                size_bytes: _,
                index: _,
            } in assets
            {
                check_public_text(asset_id, "capture replay snapshot asset_id")?;
                check_public_url(url, "capture replay snapshot asset url")?;
                if let Some(name) = display_name {
                    check_public_text(name, "capture replay snapshot asset display_name")?;
                }
                if let Some(mime) = mime_type {
                    check_public_text(mime, "capture replay snapshot asset mime_type")?;
                }
            }
        }

        let encoded = serde_json::to_vec(self).map_err(|_| Error::Schema)?;
        if encoded.len() > MAX_CONTEXT_BYTES {
            return Err(Error::Schema);
        }
        let sample = self.materialize_capture(1_700_000_000_000)?;
        let matches_single_media = sample.media.len() == 1
            && capture_media_id(&sample, &sample.media[0]).map_err(|_| Error::Schema)?
                == self.media_id;
        let matches_observed_snapshot = sample.provider != "browser"
            && sample.observed_snapshot.as_ref().is_some_and(|snapshot| {
                let page_match = capture_page_id(&sample)
                    .map(|pid| pid == self.media_id)
                    .unwrap_or(false);
                let work_match = self.media_id == snapshot.work_id
                    || self.media_id == format!("{}:work:{}", sample.provider, snapshot.work_id);
                page_match || work_match
            });
        if !matches_single_media && !matches_observed_snapshot {
            return Err(Error::Schema);
        }
        Ok(())
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Binding {
    pub executor: String,
    pub start_on_submit: bool,
    pub recovery_start: Option<Start>,
    pub source_id: String,
    pub source_revision: u64,
    pub request: SubmitJob,
    pub placement: Option<crate::placement::PlacementSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture_writeback: Option<CaptureWriteback>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture_replay: Option<CaptureReplaySpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view: Option<trove_core::library::views::ProviderViewSpec>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub view_frozen: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaced_by_command_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaces_command_id: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub browser_capture: bool,
}

pub(crate) enum BindReplacementOutcome {
    Created { binding: Box<Binding> },
    AlreadyReplaced(String),
}

#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CaptureWriteback {
    AwaitingPublication,
    NoPublication,
    Published {
        receipt: weft_mount_catalog::FileReceipt,
        acknowledged: bool,
    },
}

impl CaptureWriteback {
    pub(crate) const PENDING: &'static str = "capture_pending";
    pub(crate) fn phase(&self) -> &'static str {
        match self {
            Self::NoPublication => "capture_no_publication",
            Self::Published {
                acknowledged: true, ..
            } => "capture_acknowledged",
            _ => Self::PENDING,
        }
    }
}
fn anonymous_start(command_id: &str, provider: &str) -> Start {
    Start {
        command_id: command_id.to_owned(),
        anonymous: true,
        route: Some(RouteChoice {
            selection: Some(if provider == "weft.local-import" {
                route_choice::Selection::Local(true)
            } else {
                route_choice::Selection::Direct(true)
            }),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

pub(crate) fn publication_scope(
    source_id: &str,
    provider: &str,
    workspace: &str,
    publication_node_id: &str,
) -> Result<String> {
    Ok(blake3::hash(&encode(&(
        "trove.management-file.scope.v2",
        source_id,
        provider,
        publication_node_id,
        "trove",
        workspace,
    ))?)
    .to_hex()
    .to_string())
}

pub(crate) fn job_key(command_id: &str) -> Result<DurableKey> {
    uuid(command_id)?;
    Ok(DurableKey {
        namespace: "trove".into(),
        command_id: command_id.into(),
    })
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JobOriginSqlFilter {
    Subscription,
    NonSubscription,
}

#[derive(Clone, Copy)]
pub(crate) enum RecoverySqlFilter<'a> {
    Plugin(&'a str),
    Placement,
    Restored(&'a std::collections::BTreeSet<String>),
    Adopted,
}

pub(crate) struct RecoverableBinding {
    pub(crate) binding: Binding,
    pub(crate) has_pending_projections: bool,
}

/// Compact read-only binding metadata used by rolling host controllers to
/// preserve pinned executors, enforce restartability on handoff, and resolve
/// policy-bridge workspace/account scopes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobBindingInfo {
    pub executor: String,
    pub workspace_id: String,
    pub plugin_id: String,
    pub is_subscription: bool,
    pub has_recovery_start: bool,
}

impl JobBindingInfo {
    /// Whether `Management` owns a durable recovery/settlement path capable of
    /// adopting this job across a rolling host handoff.
    ///
    /// Subscription jobs are owned by the subscription scheduler; ordinary jobs
    /// require a persisted `recovery_start`. Captures and explicit starts with
    /// nonempty `context_json` (`recovery_start.is_none()`) return `false`.
    pub fn is_handoff_adoptable(&self) -> bool {
        self.is_subscription || self.has_recovery_start
    }
}

impl ManagementStore {
    /// Read compact binding metadata for `command_id` without exposing private
    /// credentials or full control blobs. Returns `Ok(None)` when absent or invalid.
    pub async fn job_binding_info(&self, command_id: &str) -> Result<Option<JobBindingInfo>> {
        if uuid(command_id).is_err() {
            return Ok(None);
        }
        let Some(row) = binding::Entity::find_by_id(command_id.to_owned())
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        let binding = binding_projection::decode(&row)?;
        Ok(Some(JobBindingInfo {
            executor: binding.executor,
            workspace_id: binding.request.space.workspace_id,
            plugin_id: binding.request.plugin_id,
            is_subscription: binding.request.incremental.is_some(),
            has_recovery_start: binding.recovery_start.is_some(),
        }))
    }

    /// Persist the product binding and its ingest submission in one transaction.
    #[cfg(test)]
    pub(crate) async fn bind_job(&self, submit: Submit) -> Result<(Binding, JobRecord)> {
        self.bind_submission(submit, None, None, None, None, None)
            .await
    }
    pub(crate) async fn bind_job_with_frozen_view(
        &self,
        submit: Submit,
        frozen_view: Option<(String, Option<trove_core::library::views::ProviderViewSpec>)>,
    ) -> Result<(Binding, JobRecord)> {
        self.bind_submission(submit, None, None, None, frozen_view, None)
            .await
    }
    /// Atomically bind a replacement command `B` for a failed command `A` and
    /// record `A.replaced_by_command_id = Some(B)` + `B.replaces_command_id = Some(A)`
    /// in the same SQL transaction so restarts, rollbacks, and concurrent retries
    /// can never create duplicate replacement commands.
    pub(crate) async fn bind_replacement_retry_job(
        &self,
        original_command_id: &str,
        mut submit: Submit,
        capture_replay: Option<CaptureReplaySpec>,
        recovery_start: Option<Start>,
        frozen_view: Option<trove_core::library::views::ProviderViewSpec>,
    ) -> Result<BindReplacementOutcome> {
        uuid(original_command_id)?;
        validate::known_fields(&submit)?;
        let key = job_key(&submit.command_id)?;
        if submit.command_id == original_command_id {
            return Err(Error::Conflict);
        }
        uuid(&submit.source_id)?;
        let defaults = self.plugin_defaults.read().await;
        if defaults.is_none() || !submit.artifact.is_empty() {
            text(&submit.artifact, 256)?;
        }
        submit.start = Some(false);
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let orig_row = binding::Entity::find_by_id(original_command_id.to_owned())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let mut orig_binding = binding_projection::decode(&orig_row)?;
            if orig_binding.request.incremental.is_some() || orig_binding.placement.is_some() {
                return Err(Error::Conflict);
            }
            if let Some(existing) = orig_binding.replaced_by_command_id.clone() {
                return Ok(BindReplacementOutcome::AlreadyReplaced(existing));
            }
            let orig_job =
                weft_ingest::JobStore::query_connection(&tx, &orig_binding.request.key).await?;
            if orig_job.state() != weft_ingest::JobState::Failed {
                return Err(Error::Conflict);
            }
            if orig_binding.source_id != submit.source_id {
                return Err(Error::Conflict);
            }
            let source = read(&tx, "source", &submit.source_id).await?;
            let revision = source.revision;
            let Some(record::Value::Source(source)) = source.value else {
                return Err(Error::Schema);
            };
            if source.execution_node_id != self.node_id {
                return Err(Error::Conflict);
            }
            if !source.enabled {
                return Err(Error::Disabled);
            }
            if let Some(defaults) = defaults.as_ref() {
                let current = defaults
                    .plugins
                    .get(&source.provider)
                    .ok_or(Error::NotFound)?;
                if submit.artifact.is_empty() {
                    submit.artifact.clone_from(current);
                } else if current != &submit.artifact {
                    return Err(Error::Conflict);
                }
            }
            let browser_capture = submit.browser_capture
                || orig_binding.browser_capture
                || orig_binding.capture_replay.is_some()
                || orig_binding.capture_writeback.is_some()
                || capture_replay.is_some();
            submit.browser_capture = browser_capture;
            let digest = blake3::hash(&encode(&submit)?).to_hex().to_string();
            let publication_scope = publication_scope(
                &source.id,
                &source.provider,
                &source.workspace_id,
                &self.node_id,
            )?;
            let new_binding = Binding {
                executor: executor(defaults.as_ref())?,
                start_on_submit: false,
                recovery_start,
                source_id: source.id,
                source_revision: revision,
                placement: None,
                capture_writeback: None,
                capture_replay,
                view: frozen_view,
                view_frozen: true,
                replaced_by_command_id: None,
                replaces_command_id: Some(original_command_id.to_owned()),
                browser_capture,
                request: SubmitJob {
                    key,
                    incremental: None,
                    publication_scope,
                    expected_root: None,
                    target_node: self.node_id.clone(),
                    plugin_id: source.provider,
                    artifact: submit.artifact,
                    space: ItemSpaceKey {
                        app_id: "trove".into(),
                        workspace_id: source.workspace_id,
                    },
                    parent_item_id: source.parent_item_id,
                    source: source.remote_id,
                    name: source.entry_name,
                    max_file_bytes: submit.max_file_bytes,
                },
            };
            new_binding.request.validate()?;
            let mut new_row = binding::ActiveModel {
                command_id: Set(submit.command_id),
                digest: Set(digest),
                source_id: Set(submit.source_id),
                ..Default::default()
            };
            binding_projection::set(&mut new_row, &new_binding)?;
            binding::Entity::insert(new_row)
                .exec_without_returning(&tx)
                .await?;

            orig_binding.replaced_by_command_id = Some(new_binding.request.key.command_id.clone());
            let mut orig_active: binding::ActiveModel = orig_row.into();
            binding_projection::set(&mut orig_active, &orig_binding)?;
            orig_active.update(&tx).await?;

            let _record = weft_ingest::jobs::JobStore::submit_in_transaction(
                &tx,
                &new_binding.request,
                self.job_budget,
            )
            .await
            .map_err(Error::from)?;
            weft_storage::notify_changed(&tx).await?;
            Ok(BindReplacementOutcome::Created {
                binding: Box::new(new_binding),
            })
        }
        .await;
        finish(tx, result).await
    }

    /// Atomically clear BOTH `original.replaced_by_command_id` and
    /// `replacement.replaces_command_id` ONLY when `replacement_command_id` is
    /// confirmed terminally `Cancelled` with `attempt == 0`. Fails closed on
    /// query errors and never unlinks a live or pending replacement.
    pub(crate) async fn clear_replacement_if_unstarted(
        &self,
        original_command_id: &str,
        replacement_command_id: &str,
    ) -> Result<()> {
        uuid(original_command_id)?;
        uuid(replacement_command_id)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let Some(orig_row) = binding::Entity::find_by_id(original_command_id.to_owned())
                .one(&tx)
                .await?
            else {
                return Ok(());
            };
            let mut orig_binding = binding_projection::decode(&orig_row)?;
            if orig_binding.replaced_by_command_id.as_deref() != Some(replacement_command_id) {
                return Ok(());
            }
            let repl_key = job_key(replacement_command_id)?;
            let repl_job = weft_ingest::JobStore::query_connection(&tx, &repl_key).await?;
            let confirmed_unstarted_cancelled = matches!(
                repl_job,
                JobRecord::Full(ref snapshot)
                    if snapshot.state == weft_ingest::JobState::Cancelled && snapshot.attempt == 0
            );
            if !confirmed_unstarted_cancelled {
                return Ok(());
            }
            orig_binding.replaced_by_command_id = None;
            let mut orig_active: binding::ActiveModel = orig_row.into();
            binding_projection::set(&mut orig_active, &orig_binding)?;
            orig_active.update(&tx).await?;

            if let Some(repl_row) = binding::Entity::find_by_id(replacement_command_id.to_owned())
                .one(&tx)
                .await?
            {
                let mut repl_binding = binding_projection::decode(&repl_row)?;
                if repl_binding.replaces_command_id.as_deref() == Some(original_command_id) {
                    repl_binding.replaces_command_id = None;
                    let mut repl_active: binding::ActiveModel = repl_row.into();
                    binding_projection::set(&mut repl_active, &repl_binding)?;
                    repl_active.update(&tx).await?;
                }
            }
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    /// Durably freeze the bound plugin version's `ProviderViewSpec` (including
    /// explicitly freezing `None` when the plugin declares no view) on first
    /// admission across every execution path (explicit `start`, `dispatch`, etc.).
    pub(crate) async fn freeze_binding_view(
        &self,
        command_id: &str,
        view: Option<trove_core::library::views::ProviderViewSpec>,
    ) -> Result<()> {
        uuid(command_id)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let Some(row) = binding::Entity::find_by_id(command_id.to_owned())
                .one(&tx)
                .await?
            else {
                return Err(Error::NotFound);
            };
            let mut binding = binding_projection::decode(&row)?;
            if binding.view_frozen || binding.request.incremental.is_some() {
                return Ok(());
            }
            binding.view = view;
            binding.view_frozen = true;
            let mut active: binding::ActiveModel = row.into();
            binding_projection::set(&mut active, &binding)?;
            active.update(&tx).await?;
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    #[cfg(test)]
    pub(crate) async fn bind_file_job(
        &self,
        submit: Submit,
        placement: Option<crate::placement::PlacementIntent>,
    ) -> Result<Binding> {
        self.bind_file_job_with_frozen_view(submit, placement, None)
            .await
    }

    pub(crate) async fn bind_file_job_with_frozen_view(
        &self,
        submit: Submit,
        placement: Option<crate::placement::PlacementIntent>,
        frozen_view: Option<(String, Option<trove_core::library::views::ProviderViewSpec>)>,
    ) -> Result<Binding> {
        self.bind_submission(submit, placement, None, None, frozen_view, None)
            .await
            .map(|(binding, _)| binding)
    }

    async fn bind_submission(
        &self,
        mut submit: Submit,
        placement: Option<crate::placement::PlacementIntent>,
        initial_capture_replay: Option<CaptureReplaySpec>,
        initial_recovery_start: Option<Start>,
        initial_frozen_view: Option<(String, Option<trove_core::library::views::ProviderViewSpec>)>,
        replaces_command_id: Option<String>,
    ) -> Result<(Binding, JobRecord)> {
        validate::known_fields(&submit)?;
        let key = job_key(&submit.command_id)?;
        uuid(&submit.source_id)?;
        let defaults = self.plugin_defaults.read().await;
        if defaults.is_none() || !submit.artifact.is_empty() {
            text(&submit.artifact, 256)?;
        }
        let start_on_submit = submit.start.unwrap_or(true);
        submit.start = Some(start_on_submit);
        if initial_capture_replay.is_some() {
            submit.browser_capture = true;
        }
        let browser_capture = submit.browser_capture;
        let placement = placement.map(|intent| intent.canonical()).transpose()?;
        if let Some(intent) = &placement
            && (intent.submit() != submit || intent.key.execution_node_id != self.node_id)
        {
            return Err(Error::Conflict);
        }
        let tx = self.begin().await?;
        let result = async {
            let digest = |submit: &Submit| -> Result<String> {
                match &placement {
                    Some(intent) => intent.digest(),
                    None => Ok(blake3::hash(&encode(submit)?).to_hex().to_string()),
                }
            };
            Self::lock(&tx).await?;
            if let Some(row) = binding::Entity::find_by_id(submit.command_id.clone())
                .one(&tx)
                .await?
            {
                let binding = binding_projection::decode(&row)?;
                if submit.artifact.is_empty() {
                    submit.artifact.clone_from(&binding.request.artifact);
                }
                if row.digest != digest(&submit)? || binding.request.target_node != self.node_id {
                    return Err(Error::Conflict);
                }
                match (&placement, &binding.placement) {
                    (Some(intent), Some(saved)) if &saved.intent == intent => {
                        saved.validate_binding(&binding)?
                    }
                    (None, None) => {}
                    _ => return Err(Error::Conflict),
                }
                return Ok(binding);
            }
            let source = read(&tx, "source", &submit.source_id).await?;
            let revision = source.revision;
            let Some(record::Value::Source(source)) = source.value else {
                return Err(Error::Schema);
            };
            if source.execution_node_id != self.node_id {
                return Err(Error::Conflict);
            }
            if placement
                .as_ref()
                .is_some_and(|intent| intent.expected_source_revision != revision)
            {
                return Err(Error::Conflict);
            }
            // The platform reserves quota in this binding transaction and releases
            // it only in the final compaction transaction. Retain the binding for replay.
            if !source.enabled {
                return Err(Error::Disabled);
            }
            if let Some(defaults) = defaults.as_ref() {
                let current = defaults
                    .plugins
                    .get(&source.provider)
                    .ok_or(Error::NotFound)?;
                if submit.artifact.is_empty() {
                    submit.artifact.clone_from(current);
                } else if current != &submit.artifact {
                    return Err(Error::Conflict);
                }
            }
            let digest = digest(&submit)?;
            let publication_scope = publication_scope(
                &source.id,
                &source.provider,
                &source.workspace_id,
                &self.node_id,
            )?;
            let (view, view_frozen) = match initial_frozen_view {
                Some((expected_artifact, view)) if expected_artifact == submit.artifact => {
                    (view, true)
                }
                _ => (None, false),
            };
            let mut binding = Binding {
                executor: executor(defaults.as_ref())?,
                start_on_submit,
                recovery_start: initial_recovery_start.or_else(|| {
                    start_on_submit.then(|| anonymous_start(&submit.command_id, &source.provider))
                }),
                source_id: source.id,
                source_revision: revision,
                placement: None,
                capture_writeback: None,
                capture_replay: initial_capture_replay,
                view,
                view_frozen,
                replaced_by_command_id: None,
                replaces_command_id,
                browser_capture,
                request: SubmitJob {
                    key,
                    incremental: None,
                    publication_scope,
                    expected_root: placement
                        .as_ref()
                        .map(|intent| intent.expected_root.clone()),
                    target_node: self.node_id.clone(),
                    plugin_id: source.provider,
                    artifact: submit.artifact,
                    space: ItemSpaceKey {
                        app_id: "trove".into(),
                        workspace_id: source.workspace_id,
                    },
                    parent_item_id: source.parent_item_id,
                    source: source.remote_id,
                    name: source.entry_name,
                    max_file_bytes: submit.max_file_bytes,
                },
            };
            binding.request.validate()?;
            if let Some(intent) = placement {
                binding.placement = Some(crate::placement::PlacementSnapshot::pending(
                    intent,
                    &binding.request,
                )?);
            }
            let mut row = binding::ActiveModel {
                command_id: Set(submit.command_id),
                digest: Set(digest),
                source_id: Set(submit.source_id),
                ..Default::default()
            };
            binding_projection::set(&mut row, &binding)?;
            binding::Entity::insert(row)
                .exec_without_returning(&tx)
                .await?;
            // The platform job shares this transaction. Wake other PostgreSQL
            // owners on commit even when this job has no running provider.
            weft_storage::notify_changed(&tx).await?;
            Ok(binding)
        }
        .await;
        let result = match result {
            Ok(binding) => weft_ingest::jobs::JobStore::submit_in_transaction(
                &tx,
                &binding.request,
                self.job_budget,
            )
            .await
            .map(|record| (binding, record))
            .map_err(Error::from),
            Err(error) => Err(error),
        };
        finish(tx, result).await
    }
    /// Only selectors and strictly secret-free capture replay specs are persisted.
    /// Raw browser cookies/authorization headers and per-call plugin context stay
    /// in the live owner and are never written to SQL.
    pub(crate) async fn remember_start(
        &self,
        start: &Start,
        captured: bool,
        is_replay_retry: bool,
        capture_replay: Option<&CaptureReplaySpec>,
        frozen_view: Option<Option<&trove_core::library::views::ProviderViewSpec>>,
    ) -> Result<()> {
        let selectors = if captured || !start.context_json.is_empty() {
            None
        } else {
            let mut selectors = start.clone();
            selectors.return_on_admission = false;
            Some(selectors)
        };
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = binding::Entity::find_by_id(start.command_id.clone())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let mut binding = binding_projection::decode(&row)?;
            // A superseded binding cannot start a new attempt through ordinary StartJob.
            if binding.replaced_by_command_id.is_some() {
                let job =
                    weft_ingest::JobStore::query_connection(&tx, &binding.request.key).await?;
                return match job.state() {
                    weft_ingest::JobState::Completed | weft_ingest::JobState::Cancelled => Ok(()),
                    _ => Err(Error::Conflict),
                };
            }
            // A one-shot capture cannot start a new provider attempt with ordinary selectors.
            // Replaying a terminal job only observes its already committed result.
            if binding.capture_writeback.is_some() && !captured {
                let job =
                    weft_ingest::JobStore::query_connection(&tx, &binding.request.key).await?;
                return match job.state() {
                    weft_ingest::JobState::Completed | weft_ingest::JobState::Cancelled => Ok(()),
                    _ => Err(Error::Conflict),
                };
            }
            if captured {
                let job =
                    weft_ingest::JobStore::query_connection(&tx, &binding.request.key).await?;
                if !is_replay_retry {
                    match &job {
                        JobRecord::Full(snapshot)
                            if snapshot.state == weft_ingest::JobState::Pending
                                && snapshot.attempt == 0 => {}
                        record
                            if matches!(
                                record.state(),
                                weft_ingest::JobState::Completed | weft_ingest::JobState::Cancelled
                            ) =>
                        {
                            return Ok(());
                        }
                        _ => return Err(Error::Conflict),
                    }
                } else {
                    let valid = matches!(
                        &job,
                        JobRecord::Full(snapshot)
                            if (snapshot.state == weft_ingest::JobState::Pending
                                && snapshot.attempt == 0)
                                || (snapshot.state == weft_ingest::JobState::Failed
                                    && snapshot.attempt >= 1)
                    );
                    if !valid {
                        return Err(Error::Conflict);
                    }
                }
            }
            weft_ingest::jobs::JobStore::resume_by_user_in_transaction(&tx, &binding.request.key)
                .await?;
            let mut changed = false;
            if binding.recovery_start != selectors {
                binding.recovery_start = selectors;
                changed = true;
            }
            if let Some(replay) = capture_replay {
                if let Some(existing) = &binding.capture_replay {
                    if !is_replay_retry {
                        return Err(Error::Conflict);
                    }
                    // Internal retries may update only the authorized route; all other
                    // capture fields remain immutable from the original admission.
                    let existing_bytes = serde_json::to_vec(existing).map_err(|_| Error::Schema)?;
                    let normalized_bytes =
                        serde_json::to_vec(&replay.with_route(existing.route.clone()))
                            .map_err(|_| Error::Schema)?;
                    if existing_bytes != normalized_bytes {
                        return Err(Error::Conflict);
                    }
                    if existing.route != replay.route {
                        binding.capture_replay = Some(existing.with_route(replay.route.clone()));
                        changed = true;
                    }
                } else if is_replay_retry {
                    return Err(Error::Conflict);
                } else {
                    binding.capture_replay = Some(replay.clone());
                    changed = true;
                }
            }
            if let Some(view_opt) = frozen_view
                && !binding.view_frozen
                && binding.request.incremental.is_none()
            {
                binding.view = view_opt.cloned();
                binding.view_frozen = true;
                changed = true;
            }
            if !changed {
                return Ok(());
            }
            let mut active: binding::ActiveModel = row.into();
            binding_projection::set(&mut active, &binding)?;
            active.update(&tx).await?;
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn job_diagnostic(&self, id: &str) -> Result<Option<String>> {
        Ok(binding::Entity::find_by_id(id.to_owned())
            .select_only()
            .column(binding::Column::DiagnosticLabel)
            .into_tuple::<Option<String>>()
            .one(&self.connection)
            .await?
            .flatten())
    }

    pub(crate) async fn set_job_diagnostic(&self, id: &str, label: Option<&str>) -> Result<()> {
        self.persist_job_failure(id, label, None, None, None)
            .await
            .map(|_| ())
    }

    pub(crate) async fn persist_job_failure(
        &self,
        id: &str,
        label: Option<&str>,
        binding_with_wait: Option<&str>,
        error_id: Option<&str>,
        previous_provider_attempt: Option<u64>,
    ) -> Result<bool> {
        let tx = self.begin().await?;
        let result = async {
            use super::entities::subscription_run;
            records::record_job_error(&tx, id, error_id).await?;
            let binding = binding::Entity::update_many()
                .col_expr(
                    binding::Column::DiagnosticLabel,
                    Expr::val(binding_with_wait.or(label)),
                )
                .filter(binding::Column::CommandId.eq(id))
                .exec(&tx)
                .await?;
            subscription_run::Entity::update_many()
                .col_expr(subscription_run::Column::DiagnosticLabel, Expr::val(label))
                .filter(subscription_run::Column::CommandId.eq(id))
                .exec(&tx)
                .await?;
            // Confirm the attempt under the same transaction as its diagnostic.
            // A stale failure or a persisted label alone cannot settle this run.
            let Some(previous) = previous_provider_attempt else {
                return Ok(false);
            };
            let record = weft_ingest::JobStore::query_connection(&tx, &job_key(id)?).await?;
            Ok(binding.rows_affected == 1
                && matches!(record, JobRecord::Full(job)
                if job.state == weft_ingest::JobState::Failed && job.failure.is_some()
                    && job.attempt > previous && job.lease_until_ms.is_none()))
        }
        .await;
        let confirmed = finish(tx, result).await?;
        if let Some(label) = label {
            crate::error::remember_stored_label(label.to_owned())?;
        }
        Ok(confirmed)
    }

    /// Page this product's file intents; external jobs share the weft-ingest
    /// namespace but have their own typed Management queries and receipts.
    pub(crate) async fn binding_ids(&self, after: &str, limit: u32) -> Result<Vec<String>> {
        self.binding_ids_ordered(after, limit, false)
            .await
            .map(|(ids, _)| ids)
    }

    /// Page this product's file intents in either ascending (`command_id ASC`) or
    /// descending (`command_id DESC`, newest first) cursor order using a `limit + 1` probe.
    pub(crate) async fn binding_ids_ordered(
        &self,
        after: &str,
        limit: u32,
        newest_first: bool,
    ) -> Result<(Vec<String>, bool)> {
        if !after.is_empty() {
            uuid(after)?;
        }
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(Error::Invalid("invalid page size"));
        }
        let mut query = binding::Entity::find()
            .select_only()
            .column(binding::Column::CommandId);
        if !after.is_empty() {
            query = if newest_first {
                query.filter(binding::Column::CommandId.lt(after))
            } else {
                query.filter(binding::Column::CommandId.gt(after))
            };
        }
        query = if newest_first {
            query.order_by_desc(binding::Column::CommandId)
        } else {
            query.order_by_asc(binding::Column::CommandId)
        };
        let mut ids = query
            .limit(u64::from(limit) + 1)
            .into_tuple::<String>()
            .all(&self.connection)
            .await?;
        let has_more = ids.len() > limit as usize;
        if has_more {
            ids.pop();
        }
        Ok((ids, has_more))
    }

    /// Page matching product file intents filtered server-side by job state,
    /// provider_id, workspace_id, and/or origin BEFORE pagination and binding decode.
    /// Returns `(ids, has_more)` using a `limit + 1` probe so continuation cursors never stall.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn filtered_binding_ids(
        &self,
        after: &str,
        limit: u32,
        state: Option<&str>,
        provider_id: Option<&str>,
        workspace_id: Option<&str>,
        origin: Option<JobOriginSqlFilter>,
        newest_first: bool,
    ) -> Result<(Vec<String>, bool)> {
        use sea_orm::sea_query::{Cond, JoinType, Order, Query};
        if !after.is_empty() {
            uuid(after)?;
        }
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(Error::Invalid("invalid page size"));
        }
        let mut query = Query::select();
        query
            .column(("b", "command_id"))
            .from_as("trove_management_binding", "b")
            .join_as(
                JoinType::InnerJoin,
                "weft_ingest_job",
                "j",
                Cond::all()
                    .add(Expr::col(("j", "namespace")).eq("trove"))
                    .add(Expr::col(("j", "command_id")).equals(("b", "command_id"))),
            );
        match origin {
            Some(JobOriginSqlFilter::Subscription) => {
                query.join_as(
                    JoinType::InnerJoin,
                    "trove_subscription_run_history",
                    "r",
                    Expr::col(("r", "command_id")).equals(("b", "command_id")),
                );
            }
            Some(JobOriginSqlFilter::NonSubscription) => {
                query
                    .join_as(
                        JoinType::LeftJoin,
                        "trove_subscription_run_history",
                        "r",
                        Expr::col(("r", "command_id")).equals(("b", "command_id")),
                    )
                    .and_where(Expr::col(("r", "command_id")).is_null());
            }
            None => {}
        }
        if !after.is_empty() {
            if newest_first {
                query.and_where(Expr::col(("b", "command_id")).lt(after));
            } else {
                query.and_where(Expr::col(("b", "command_id")).gt(after));
            }
        }
        query
            .order_by(
                ("b", "command_id"),
                if newest_first {
                    Order::Desc
                } else {
                    Order::Asc
                },
            )
            .limit(u64::from(limit) + 1);
        if let Some(state) = state {
            query.and_where(Expr::col(("j", "state")).eq(state));
        }
        if let Some(provider) = provider_id {
            query.and_where(Expr::col(("j", "plugin_id")).eq(provider));
        }
        if let Some(workspace) = workspace_id {
            query
                .and_where(Expr::col(("j", "app_id")).eq("trove"))
                .and_where(Expr::col(("j", "workspace_id")).eq(workspace));
        }
        let mut ids = self
            .connection
            .query_all(&query)
            .await?
            .into_iter()
            .map(|row| row.try_get_by_index::<String>(0))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let has_more = ids.len() > limit as usize;
        if has_more {
            ids.pop();
        }
        Ok((ids, has_more))
    }

    /// Batched SQL page of non-subscription bindings that need download recovery,
    /// placement processing tail recovery, or pending Catalog projection drain.
    /// Skips compacted, already-completed & already-projected historical rows in SQL.
    #[cfg(test)]
    pub(crate) async fn recoverable_bindings_page(
        &self,
        after: &str,
        limit: u32,
        filter: RecoverySqlFilter<'_>,
        has_catalog: bool,
    ) -> Result<(Vec<Result<RecoverableBinding>>, Option<String>)> {
        let empty = std::collections::BTreeSet::new();
        self.recoverable_bindings_page_with_adopted(after, limit, filter, has_catalog, &empty)
            .await
    }

    /// Variant of [`Self::recoverable_bindings_page`] that also includes adopted
    /// `Running` non-subscription jobs whose live claims are registered on this host.
    pub(crate) async fn recoverable_bindings_page_with_adopted(
        &self,
        after: &str,
        limit: u32,
        filter: RecoverySqlFilter<'_>,
        has_catalog: bool,
        adopted_claim_ids: &std::collections::BTreeSet<String>,
    ) -> Result<(Vec<Result<RecoverableBinding>>, Option<String>)> {
        use sea_orm::sea_query::{Alias, CaseStatement, Cond, JoinType, Order, Query};
        if limit == 0 || limit > MAX_PAGE {
            return Err(Error::Invalid("invalid recovery page limit"));
        }
        if matches!(filter, RecoverySqlFilter::Restored(ids) if ids.is_empty())
            || (matches!(filter, RecoverySqlFilter::Adopted) && adopted_claim_ids.is_empty())
        {
            return Ok((Vec::new(), None));
        }

        let pending_target_subquery = || {
            let mut sub = Query::select();
            sub.expr(Expr::val(1i32))
                .from_as("weft_ingest_target", "t")
                .and_where(Expr::col(("t", "namespace")).eq("trove"))
                .and_where(Expr::col(("t", "command_id")).equals(("b", "command_id")))
                .and_where(Expr::col(("t", "projectable")).eq(true))
                .and_where(Expr::col(("t", "projected")).eq(false))
                .and_where(Expr::col(("t", "item_id")).is_not_null());
            sub
        };

        let pending_proj_expr: sea_orm::sea_query::SimpleExpr = if has_catalog {
            CaseStatement::new()
                .case(Expr::exists(pending_target_subquery()), Expr::val(1i32))
                .finally(Expr::val(0i32))
                .into()
        } else {
            Expr::val(0i32)
        };

        let mut actionable = Cond::any()
            .add(
                Cond::all()
                    .add(Expr::col(("j", "paused_by_user")).eq(false))
                    .add(Expr::col(("j", "state")).is_in(["pending", "paused"])),
            )
            .add(
                Cond::all()
                    .add(Expr::col(("j", "paused_by_user")).eq(false))
                    .add(Expr::col(("j", "state")).eq("completed"))
                    .add(Expr::col(("b", "release_phase")).is_not_null())
                    .add(Expr::col(("b", "output_hash")).is_null()),
            );
        if !adopted_claim_ids.is_empty() {
            actionable = actionable.add(
                Cond::all()
                    .add(Expr::col(("j", "paused_by_user")).eq(false))
                    .add(Expr::col(("j", "state")).eq("running"))
                    .add(
                        Expr::col(("b", "command_id"))
                            .is_in(adopted_claim_ids.iter().cloned().collect::<Vec<_>>()),
                    ),
            );
        }
        if has_catalog {
            actionable = actionable.add(
                Cond::all()
                    .add(Expr::col(("j", "state")).is_in([
                        "completed",
                        "cancelled",
                        "failed",
                        "paused",
                    ]))
                    .add(Expr::exists(pending_target_subquery())),
            );
        }

        let mut query = Query::select();
        query
            .column(("b", "command_id"))
            .column(("b", "digest"))
            .column(("b", "source_id"))
            .column(("b", "payload"))
            .column(("b", "original_hash"))
            .column(("b", "original_size"))
            .column(("b", "output_hash"))
            .column(("b", "output_size"))
            .column(("b", "release_phase"))
            .column(("b", "diagnostic_label"))
            .expr_as(pending_proj_expr, Alias::new("has_pending_projections"))
            .from_as("trove_management_binding", "b")
            .join_as(
                JoinType::InnerJoin,
                "weft_ingest_job",
                "j",
                Cond::all()
                    .add(Expr::col(("j", "namespace")).eq("trove"))
                    .add(Expr::col(("j", "command_id")).equals(("b", "command_id"))),
            )
            .join_as(
                JoinType::LeftJoin,
                "trove_subscription_run_history",
                "r",
                Expr::col(("r", "command_id")).equals(("b", "command_id")),
            )
            .and_where(Expr::col(("b", "command_id")).gt(after))
            .and_where(Expr::col(("r", "command_id")).is_null())
            .and_where(Expr::col(("j", "target_node")).eq(&self.node_id))
            .and_where(Expr::col(("j", "details")).is_not_in([
                "compacting",
                "compacted",
                "compacting_settled_full",
                "compacting_archived",
                "compacted_unsuccessful",
            ]))
            .cond_where(actionable)
            .order_by(("b", "command_id"), Order::Asc)
            .limit(u64::from(limit));

        match filter {
            RecoverySqlFilter::Plugin(id) => {
                query.and_where(Expr::col(("j", "plugin_id")).eq(id));
            }
            RecoverySqlFilter::Restored(ids) => {
                query.and_where(
                    Expr::col(("j", "plugin_id")).is_in(ids.iter().cloned().collect::<Vec<_>>()),
                );
            }
            RecoverySqlFilter::Placement => {
                query.and_where(Expr::col(("b", "release_phase")).is_not_null());
            }
            RecoverySqlFilter::Adopted => {
                query.and_where(
                    Expr::col(("b", "command_id"))
                        .is_in(adopted_claim_ids.iter().cloned().collect::<Vec<_>>()),
                );
            }
        }

        let fetched = self.connection.query_all(&query).await?;
        let raw_len = fetched.len();
        let mut last_id = None;
        let mut decoded_rows: Vec<(Result<Binding>, bool)> = Vec::with_capacity(raw_len);
        let mut source_ids = std::collections::BTreeSet::new();

        for row in fetched {
            let command_id: String = row.try_get("", "command_id")?;
            last_id = Some(command_id.clone());
            let has_pending: i32 = row.try_get("", "has_pending_projections")?;
            let model = binding::Model {
                command_id,
                digest: row.try_get("", "digest")?,
                source_id: row.try_get("", "source_id")?,
                payload: row.try_get("", "payload")?,
                original_hash: row.try_get("", "original_hash")?,
                original_size: row.try_get("", "original_size")?,
                output_hash: row.try_get("", "output_hash")?,
                output_size: row.try_get("", "output_size")?,
                release_phase: row.try_get("", "release_phase")?,
                diagnostic_label: row.try_get("", "diagnostic_label")?,
            };
            match binding_projection::decode(&model) {
                Ok(value) => {
                    if value.request.incremental.is_none() {
                        source_ids.insert(value.source_id.clone());
                    }
                    decoded_rows.push((Ok(value), has_pending != 0));
                }
                Err(error) => decoded_rows.push((Err(error), false)),
            }
        }

        // Batch-validate all referenced Source rows in one query instead of N point SELECTs.
        let mut sources = std::collections::BTreeMap::new();
        if !source_ids.is_empty() {
            let rows = rows::Entity::find()
                .filter(rows::Column::Id.is_in(source_ids))
                .all(&self.connection)
                .await?;
            for row in rows {
                if row.kind == "source" {
                    sources.insert(row.id.clone(), from_row(row));
                }
            }
        }

        let mut results = Vec::with_capacity(decoded_rows.len());
        for (item, has_pending_projections) in decoded_rows {
            match item {
                Err(error) => results.push(Err(error)),
                Ok(value) => {
                    if value.request.incremental.is_some() {
                        if value.request.target_node != self.node_id {
                            results.push(Err(Error::Conflict));
                        } else {
                            results.push(Ok(RecoverableBinding {
                                binding: value,
                                has_pending_projections,
                            }));
                        }
                        continue;
                    }
                    match sources.get(&value.source_id) {
                        None => results.push(Err(Error::NotFound)),
                        Some(Err(error)) => results.push(Err(error.clone())),
                        Some(Ok(record)) => {
                            let Some(record::Value::Source(source)) = &record.value else {
                                results.push(Err(Error::Schema));
                                continue;
                            };
                            if source.execution_node_id != self.node_id
                                || value.request.target_node != source.execution_node_id
                            {
                                results.push(Err(Error::Conflict));
                            } else {
                                results.push(Ok(RecoverableBinding {
                                    binding: value,
                                    has_pending_projections,
                                }));
                            }
                        }
                    }
                }
            }
        }

        let next = (raw_len == limit as usize).then_some(last_id).flatten();
        Ok((results, next))
    }

    pub(crate) async fn binding(&self, command_id: &str) -> Result<Binding> {
        self.binding_connection(&self.connection, command_id).await
    }

    pub(crate) async fn binding_connection(
        &self,
        connection: &impl ConnectionTrait,
        command_id: &str,
    ) -> Result<Binding> {
        uuid(command_id)?;
        let row = binding::Entity::find_by_id(command_id.to_owned())
            .one(connection)
            .await?
            .ok_or(Error::NotFound)?;
        let value = binding_projection::decode(&row)?;
        if value.request.incremental.is_some() {
            if value.request.target_node != self.node_id {
                return Err(Error::Conflict);
            }
            return Ok(value);
        }
        let source = read(connection, "source", &value.source_id).await?;
        let Some(record::Value::Source(source)) = source.value else {
            return Err(Error::Schema);
        };
        if source.execution_node_id != self.node_id
            || value.request.target_node != source.execution_node_id
        {
            return Err(Error::Conflict);
        }
        Ok(value)
    }
}

// Only placement/incremental bindings use the existing one-MiB control budget,
// and secret-free capture replay bindings use the bounded capture context budget.
// The ordinary record limit and all public record mutation limits stay unchanged.
pub(crate) fn encode_binding(binding: &Binding) -> Result<Vec<u8>> {
    if binding.placement.is_none() && binding.request.incremental.is_none() {
        if binding.capture_replay.is_none() {
            return encode(binding);
        }
        let bytes = serde_json::to_vec(binding).map_err(|_| Error::Schema)?;
        if bytes.len() > MAX_CAPTURE_REPLAY_BINDING_BYTES {
            return Err(Error::Capacity);
        }
        return Ok(bytes);
    }
    let bytes = serde_json::to_vec(binding).map_err(|_| Error::Schema)?;
    if bytes.len() > weft_ingest::jobs::MAX_CONTROL_BYTES {
        return Err(Error::Capacity);
    }
    Ok(bytes)
}
pub(crate) fn decode_binding(bytes: &[u8]) -> Result<Binding> {
    if bytes.len() > weft_ingest::jobs::MAX_CONTROL_BYTES {
        return Err(Error::Schema);
    }
    let binding: Binding = serde_json::from_slice(bytes).map_err(|_| Error::Schema)?;
    if binding.placement.is_none() && binding.request.incremental.is_none() {
        let limit = if binding.capture_replay.is_some() {
            MAX_CAPTURE_REPLAY_BINDING_BYTES
        } else {
            MAX_RECORD_BYTES
        };
        if bytes.len() > limit {
            return Err(Error::Schema);
        }
    }
    // M5 reads only the exact persisted encoding. This also rejects ignored
    // unknown fields in nested external types and noncanonical envelopes.
    if encode_binding(&binding).map_err(|_| Error::Schema)? != bytes {
        return Err(Error::Schema);
    }
    Ok(binding)
}
