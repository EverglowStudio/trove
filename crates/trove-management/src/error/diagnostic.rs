//! Private, bounded classifications. Never format an original error or its payload.
use super::Error;
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    fmt, io,
    sync::{Arc, OnceLock, RwLock},
};
use trove_core::library::views::ProviderDiagnosticRule;
use weft_host_logging::diagnostic::{Diagnostic, Step as SharedStep};
use weft_storage::{DatabaseCategory, DatabaseCode, DatabaseError};

#[derive(Clone, Default)]
pub(crate) struct ProviderDiagnostics(Arc<RwLock<BTreeMap<String, Vec<ProviderDiagnosticRule>>>>);

impl ProviderDiagnostics {
    pub(crate) fn register(&self, plugin_id: &str, rules: Vec<ProviderDiagnosticRule>) {
        let mut map = self
            .0
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if rules.is_empty() {
            map.remove(plugin_id);
        } else {
            map.insert(plugin_id.to_owned(), rules);
        }
    }

    pub(crate) fn unregister(&self, plugin_id: &str) {
        let mut map = self
            .0
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.remove(plugin_id);
    }

    pub(crate) fn registered_wait_ms(&self, provider: &str, rpc: &connectrpc::ConnectError) -> i64 {
        rpc.message
            .as_deref()
            .and_then(|text| self.match_rule(provider, rpc.code, text))
            .and_then(|matched| crate::store::retry::provider_wait_ms(&matched.to_string()))
            .unwrap_or(0)
    }

    fn match_rule(
        &self,
        plugin_id: &str,
        code: connectrpc::ErrorCode,
        message: &str,
    ) -> Option<Cause> {
        let code_str = code.as_str();
        let map = self
            .0
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for rule in map.get(plugin_id)? {
            if rule.code != code_str {
                continue;
            }
            if let Some(exact) = &rule.message_exact {
                if message == exact {
                    return Some(Cause::owned(rule.label.clone()));
                }
                continue;
            }
            if let Some(prefix) = &rule.message_prefix
                && let Some(rest) = message.strip_prefix(prefix)
            {
                match rule.http_status.as_deref() {
                    Some("5xx") => {
                        if let [b'5', tens @ b'0'..=b'9', ones @ b'0'..=b'9'] = rest.as_bytes() {
                            return Some(Cause {
                                http_status: Some(
                                    500 + u16::from(*tens - b'0') * 10 + u16::from(*ones - b'0'),
                                ),
                                ..Cause::owned(rule.label.clone())
                            });
                        }
                    }
                    Some("any") => {
                        if matches!(rest.as_bytes(), [b'1'..=b'5', b'0'..=b'9', b'0'..=b'9']) {
                            return Some(Cause::owned(rule.label.clone()));
                        }
                    }
                    None => {
                        let label =
                            numeric_detail(rule, rest).unwrap_or_else(|| rule.label.clone());
                        return Some(Cause::owned(label));
                    }
                    Some(_) => {}
                }
            }
        }
        None
    }

    fn validates_label(&self, label: &str) -> bool {
        let registry = self.0.read().unwrap_or_else(|e| e.into_inner());
        registry.values().flatten().any(|rule| {
            rule.label == label
                || matches_numeric_detail(rule, label)
                || rule.http_status.as_deref() == Some("5xx")
                    && known_http_label(label, &rule.label)
        })
    }
}

// Only the two fixed numeric grammars below may cross the private error boundary.
// Never include the raw suffix, resource URI or an arbitrary provider message.
fn counter(input: &str) -> Option<u64> {
    if input.len() > 20 || !input.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let n = input.parse::<u64>().ok()?;
    (n.to_string() == input).then_some(n)
}

fn numeric_detail(rule: &ProviderDiagnosticRule, suffix: &str) -> Option<String> {
    let name = &rule.label;
    if rule.code != "resource_exhausted" || rule.message_prefix.is_none() {
        return None;
    }
    let label = if name.ends_with(".budget") {
        let (used, limit) = suffix.strip_prefix("used=")?.split_once(" limit=")?;
        format!("{name}/used_{}/limit_{}", counter(used)?, counter(limit)?)
    } else if name.ends_with(".http_429") {
        let delay = counter(suffix.strip_prefix("retry_after=")?)?.min(86400);
        format!("{name}/retry_after_{delay}")
    } else {
        return None;
    };
    label_syntax(&label).then_some(label)
}

fn matches_numeric_detail(rule: &ProviderDiagnosticRule, label: &str) -> bool {
    let Some(rest) = label.strip_prefix(&rule.label) else {
        return false;
    };
    let input = if let Some(pair) = rest.strip_prefix("/used_") {
        let Some((used, limit)) = pair.split_once("/limit_") else {
            return false;
        };
        format!("used={used} limit={limit}")
    } else if let Some(delay) = rest.strip_prefix("/retry_after_") {
        format!("retry_after={delay}")
    } else {
        return false;
    };
    numeric_detail(rule, &input).as_deref() == Some(label)
}

fn label_syntax(label: &str) -> bool {
    (1..=128).contains(&label.len())
        && label
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._/-".contains(&b))
}

// These values originate only in typed writes to Management's private SQL tables.
static STORED_LABELS: OnceLock<RwLock<BTreeSet<String>>> = OnceLock::new();

pub(crate) fn remember_stored_label(label: String) -> super::Result<()> {
    if !label_syntax(&label) {
        return Err(Error::Schema);
    }
    STORED_LABELS
        .get_or_init(Default::default)
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .insert(label);
    Ok(())
}

pub(crate) fn publication_label(kind: &weft_ingest::jobs::FailureKind) -> &'static str {
    use weft_ingest::jobs::FailureKind::*;
    match kind {
        Authentication => "publication/authentication",
        Route => "publication/route",
        Provider => "publication/provider",
        Protocol => "publication/protocol",
        SourceChanged => "publication/source_changed",
        Disk => "publication/disk",
        Database => "publication/database",
        Item => "publication/item",
        Capacity => "publication/capacity",
        Worker => "publication/worker",
    }
}

fn known_http_label(label: &str, prefix: &str) -> bool {
    label
        .strip_prefix(prefix)
        .is_some_and(|s| matches!(s.as_bytes(), [b'_', b'5', b'0'..=b'9', b'0'..=b'9']))
}

pub(crate) fn validate_diagnostic_label<'a>(
    label: &'a str,
    diagnostics: Option<&ProviderDiagnostics>,
) -> Option<&'a str> {
    if !label_syntax(label) {
        return None;
    }
    if label
        .strip_prefix("plugin.rpc/")
        .or_else(|| label.strip_prefix("plugin.protocol/"))
        .or_else(|| label.strip_prefix("connect/"))
        .is_some_and(|code| code.parse::<connectrpc::ErrorCode>().is_ok())
        || matches!(
            label,
            "scheduler/dispatched"
                | "scheduler/account_busy"
                | "scheduler/capacity"
                | "scheduler/provider_missing"
                | "scheduler/storage"
                | "publication/authentication"
                | "publication/route"
                | "publication/provider"
                | "publication/protocol"
                | "publication/source_changed"
                | "publication/disk"
                | "publication/database"
                | "publication/item"
                | "publication/capacity"
                | "publication/worker"
                | "plugin.respawned"
                | "plugin.crashed"
                | "plugin.cleanup"
                | "plugin.quarantined"
                | "plugin.worker_stopped"
                | "plugin.timeout"
                | "plugin.closed"
                | "plugin.identity"
                | "plugin.rpc/unavailable/browser.media_io"
                | "plugin.rpc/unavailable/sdk.closing"
                | "plugin.rpc/unavailable/host.progress_observation_ended"
                | "plugin.rpc/unavailable/host.progress_terminal_missing"
                | "plugin.rpc/aborted/sdk.instance_changed"
                | "plugin.rpc/aborted/sdk.inactive_lease"
                | "plugin.rpc/aborted/sdk.cancelled_invocation"
                | "plugin.rpc/aborted/sdk.duplicate_attempt"
                | "plugin.rpc/aborted/sdk.echo_mismatch"
                | "inventory/collection_mismatch"
                | "inventory/delete_rule_in_flight_pull"
                | "inventory/delete_rule_active_auto_cancel_reservations"
                | "inventory/delete_rule_pending_auto_cancel_candidates"
                | "inventory/delete_rule_pending_billing_fences"
        )
        || known_http_label(label, "plugin.rpc/unavailable/browser.media_http")
    {
        return Some(label);
    }
    if STORED_LABELS.get().is_some_and(|labels| {
        labels
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains(label)
    }) {
        return Some(label);
    }
    diagnostics
        .is_some_and(|registry| registry.validates_label(label))
        .then_some(label)
}

struct Cause {
    kind: Cow<'static, str>,
    code: Option<&'static str>,
    io: Option<(io::ErrorKind, Option<i32>)>,
    http_status: Option<u16>,
    database: Option<(DatabaseCategory, Option<DatabaseCode>)>,
}

impl Cause {
    fn plain(kind: &'static str) -> Self {
        Self {
            kind: Cow::Borrowed(kind),
            code: None,
            io: None,
            http_status: None,
            database: None,
        }
    }

    fn owned(kind: String) -> Self {
        Self {
            kind: Cow::Owned(kind),
            code: None,
            io: None,
            http_status: None,
            database: None,
        }
    }

    fn connect(kind: &'static str, code: connectrpc::ErrorCode) -> Self {
        Self {
            kind: Cow::Borrowed(kind),
            code: Some(code.as_str()),
            io: None,
            http_status: None,
            database: None,
        }
    }

    fn plugin_rpc(
        error: &weft_plugin_sdk::ConnectError,
        plugin_id: Option<&str>,
        diagnostics: Option<&ProviderDiagnostics>,
    ) -> Self {
        if let Some(id) = plugin_id
            && let Some(registry) = diagnostics
            && let Some(matched) = error
                .message
                .as_deref()
                .and_then(|text| registry.match_rule(id, error.code, text))
        {
            return matched;
        }
        if error.code == connectrpc::ErrorCode::Unavailable {
            match error.message.as_deref() {
                Some("browser HTTP failed on the selected route") => {
                    return Self::plain("plugin.rpc/unavailable/browser.media_io");
                }
                Some("plugin is closing") => {
                    return Self::plain("plugin.rpc/unavailable/sdk.closing");
                }
                Some("progress observation ended before call drain") => {
                    return Self::plain("plugin.rpc/unavailable/host.progress_observation_ended");
                }
                Some("progress terminal missing") => {
                    return Self::plain("plugin.rpc/unavailable/host.progress_terminal_missing");
                }
                Some(message) => {
                    if let Some(status) = message.strip_prefix("browser upstream HTTP ")
                        && let [b'5', tens @ b'0'..=b'9', ones @ b'0'..=b'9'] = status.as_bytes()
                    {
                        return Self {
                            http_status: Some(
                                500 + u16::from(*tens - b'0') * 10 + u16::from(*ones - b'0'),
                            ),
                            ..Self::plain("plugin.rpc/unavailable/browser.media_http")
                        };
                    }
                }
                None => {}
            }
        }
        if error.code == connectrpc::ErrorCode::Aborted {
            match error.message.as_deref() {
                Some("plugin process instance changed") => {
                    return Self::plain("plugin.rpc/aborted/sdk.instance_changed");
                }
                Some("plugin invocation lease is not active") => {
                    return Self::plain("plugin.rpc/aborted/sdk.inactive_lease");
                }
                Some("plugin invocation was cancelled") => {
                    return Self::plain("plugin.rpc/aborted/sdk.cancelled_invocation");
                }
                Some("duplicate or stale plugin attempt") => {
                    return Self::plain("plugin.rpc/aborted/sdk.duplicate_attempt");
                }
                Some("stale or mismatched plugin attempt") => {
                    return Self::plain("plugin.rpc/aborted/sdk.echo_mismatch");
                }
                _ => {}
            }
        }
        Self::connect("plugin.rpc", error.code)
    }

    fn io(kind: &'static str, error: &io::Error) -> Self {
        Self {
            kind: Cow::Borrowed(kind),
            code: None,
            io: Some((error.kind(), error.raw_os_error())),
            http_status: None,
            database: None,
        }
    }

    fn database(kind: &'static str, error: &DatabaseError) -> Self {
        Self {
            database: Some((error.category(), error.code().cloned())),
            ..Self::plain(kind)
        }
    }

    fn worker(kind: &'static str, error: &tokio::task::JoinError) -> Self {
        let code = if error.is_cancelled() {
            "cancelled"
        } else if error.is_panic() {
            "panic"
        } else {
            "unknown"
        };
        Self {
            kind: Cow::Borrowed(kind),
            code: Some(code),
            io: None,
            http_status: None,
            database: None,
        }
    }
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.kind)?;
        if let Some(status) = self.http_status {
            write!(f, "_{status}")?;
        }
        if let Some(code) = self.code {
            write!(f, "/{code}")?;
        }
        if let Some((category, code)) = &self.database {
            write!(f, "/{}", category.as_str())?;
            if let Some(code) = code {
                write!(f, "/{}={}", code.backend().as_str(), code.value())?;
            }
        }
        if let Some((kind, errno)) = self.io {
            write!(f, "/{kind:?}")?;
            if let Some(errno) = errno {
                write!(f, "/errno={errno}")?;
            }
        }
        Ok(())
    }
}

enum Node<'a> {
    Management(&'a Error),
    Ingest(&'a weft_ingest::Error),
    Plugin(&'a weft_plugin_host::Error),
    Job(&'a weft_ingest::jobs::JobError),
    Store(&'a weft_storage::StoreError),
    Item(&'a weft_storage::items::ItemError),
    ManagedFile(&'a weft_core::managed_files::ManagedFileError),
    File(&'a weft_core::files::FileError),
    Route(&'a weft_route::RouteError),
    Protocol(&'a trove_integration_protocol::Error),
    Log(&'a weft_host_logging::InitError),
    LogOutput(&'a weft_host_logging::OutputError),
    Leaf(Cause),
}

enum Step<'a> {
    Leaf(Cause),
    Next(Node<'a>),
    Label(&'static str, &'static str, Node<'a>),
    Pair(Node<'a>, &'static str, Node<'a>),
}

impl<'a> Node<'a> {
    fn step(self, plugin_id: Option<&str>, diagnostics: Option<&ProviderDiagnostics>) -> Step<'a> {
        use Step::{Label, Leaf, Next, Pair};
        match self {
            Self::Leaf(cause) => Leaf(cause),
            Self::Management(error) => match error {
                Error::Invalid(_) => Leaf(Cause::plain("management.invalid")),
                Error::LogCursorExpired => Leaf(Cause::plain("management.log.cursor_expired")),
                Error::LogCorrupt => Leaf(Cause::plain("management.log.corrupt")),
                Error::BrowserCredential(error) => Leaf(Cause::plain(match error.as_ref() {
                    trove_browser_contract::Error::Capacity => {
                        "management.invalid/browser.capacity"
                    }
                    trove_browser_contract::Error::Expired => "management.invalid/browser.expired",
                    _ => "management.invalid/browser.contract",
                })),
                Error::Evidence(_) => Leaf(Cause::plain("management.evidence")),
                Error::CredentialUnavailable(error) => Leaf(Cause::plain(match error {
                    crate::account_private::CredentialUnavailable::Missing => {
                        "management.credentials.missing"
                    }
                    crate::account_private::CredentialUnavailable::Conflict => {
                        "management.credentials.conflict"
                    }
                    crate::account_private::CredentialUnavailable::Deleted => {
                        "management.credentials.deleted"
                    }
                    crate::account_private::CredentialUnavailable::Bootstrapping => {
                        "management.credentials.bootstrapping"
                    }
                })),
                Error::Catalog(error)
                    if error.code == connectrpc::ErrorCode::FailedPrecondition =>
                {
                    match error.message.as_deref() {
                        Some(crate::account_inventory::COLLECTION_MISMATCH_STATUS) => {
                            Leaf(Cause::plain("inventory/collection_mismatch"))
                        }
                        Some(crate::account_inventory::DELETE_RULE_IN_FLIGHT_PULL) => {
                            Leaf(Cause::plain("inventory/delete_rule_in_flight_pull"))
                        }
                        Some(crate::account_inventory::DELETE_RULE_ACTIVE_AUTO_CANCELS) => Leaf(
                            Cause::plain("inventory/delete_rule_active_auto_cancel_reservations"),
                        ),
                        Some(
                            crate::account_inventory::DELETE_RULE_PENDING_AUTO_CANCEL_CANDIDATES,
                        ) => Leaf(Cause::plain(
                            "inventory/delete_rule_pending_auto_cancel_candidates",
                        )),
                        Some(crate::account_inventory::DELETE_RULE_PENDING_BILLING_FENCES) => {
                            Leaf(Cause::plain("inventory/delete_rule_pending_billing_fences"))
                        }
                        _ => Leaf(Cause::plain("management.subscription.catalog")),
                    }
                }
                Error::Catalog(_) => Leaf(Cause::plain("management.subscription.catalog")),
                Error::PrivateWake(_) => Leaf(Cause::plain("management.private.wake_after_commit")),
                Error::PrivatePull(_) => Leaf(Cause::plain("management.private.pull")),
                Error::Private(error) => Leaf(Cause::plain(match error {
                    weft_account_private::PrivateError::Invalid => "management.private.invalid",
                    weft_account_private::PrivateError::Capacity => "management.private.capacity",
                    weft_account_private::PrivateError::Conflict => "management.private.conflict",
                    weft_account_private::PrivateError::BindingMismatch => {
                        "management.private.binding_mismatch"
                    }
                    weft_account_private::PrivateError::PermissionDenied => {
                        "management.private.permission_denied"
                    }
                    weft_account_private::PrivateError::NotFound => "management.private.not_found",
                    weft_account_private::PrivateError::InvalidPhase => {
                        "management.private.invalid_phase"
                    }
                    weft_account_private::PrivateError::Bootstrapping => {
                        "management.private.bootstrapping"
                    }
                    weft_account_private::PrivateError::CommandMismatch => {
                        "management.private.command_mismatch"
                    }
                    weft_account_private::PrivateError::Schema => "management.private.schema",
                    weft_account_private::PrivateError::Database => "management.private.database",
                })),
                Error::Conflict => Leaf(Cause::plain("management.conflict")),
                Error::NotFound => Leaf(Cause::plain("management.not_found")),
                Error::TrashExpired => Leaf(Cause::plain("management.failed_precondition")),
                Error::Disabled => Leaf(Cause::plain("management.disabled")),
                Error::Schema => Leaf(Cause::plain("management.schema")),
                Error::Capacity => Leaf(Cause::plain("management.capacity")),
                Error::Closed => Leaf(Cause::plain("management.closed")),
                Error::Fenced => Leaf(Cause::plain("management.fenced")),
                Error::Database(error) => Leaf(Cause::database("management.database", error)),
                Error::Job(error) => Next(Self::Job(error)),
                Error::Ingest(error) => Next(Self::Ingest(error)),
                Error::Plugin(error) => Next(Self::Plugin(error)),
                Error::Route(error) => Next(Self::Route(error)),
                Error::Store(error) => Next(Self::Store(error)),
                Error::Log(error) => Next(Self::Log(error)),
                Error::WorkerLost => Leaf(Cause::plain("management.worker")),
                Error::Worker(error) => Leaf(Cause::worker("management.worker", error)),
                Error::IntegrationProtocol(error) => Next(Self::Protocol(error)),
                Error::IntegrationCall(error) => match &error.source {
                    trove_integration_sdk::CallFailure::Protocol(error) => {
                        Next(Self::Protocol(error))
                    }
                    trove_integration_sdk::CallFailure::Transport(error) => {
                        Next(Self::Plugin(error))
                    }
                },
                Error::Io(error) => Leaf(Cause::io("management.io", error)),
                Error::Cleanup { cause, cleanup } => Pair(
                    Self::Management(cause),
                    "management.cleanup",
                    Self::Management(cleanup),
                ),
            },
            Self::Ingest(error) => {
                use weft_ingest::Error as E;
                match error {
                    E::Closed => Leaf(Cause::plain("ingest.closed")),
                    E::Fenced => Leaf(Cause::plain("ingest.fenced")),
                    E::HandedOff => Leaf(Cause::plain("ingest.handed_off")),
                    E::ProviderLost => Leaf(Cause::plain("plugin.crashed")),
                    E::Cancelled => Leaf(Cause::plain("ingest.cancelled")),
                    E::Capacity => Leaf(Cause::plain("ingest.capacity")),
                    E::DownloadAdmission(error) => {
                        Leaf(Cause::connect("ingest.download_admission", error.code))
                    }
                    E::Invalid(_) => Leaf(Cause::plain("ingest.invalid")),
                    E::SourceChanged => Leaf(Cause::plain("ingest.source_changed")),
                    E::Job(error) => Next(Self::Job(error)),
                    E::Item(error) => Next(Self::Item(error)),
                    E::Provider(error) => Next(Self::Plugin(error)),
                    E::Io(error) => Leaf(Cause::io("ingest.io", error)),
                    E::Cas(error) => Next(Self::ManagedFile(error)),
                    E::Worker(error) => Leaf(Cause::worker("ingest.worker", error)),
                    E::Storage(error) => Next(Self::Store(error)),
                    E::ContextPreparation(error) => {
                        Leaf(Cause::connect("ingest.context_preparation", error.code))
                    }
                    E::Completion(error) => Leaf(Cause::connect("ingest.completion", error.code)),
                    E::Cleanup { cause, cleanup } => {
                        Pair(Self::Ingest(cause), "ingest.cleanup", Self::Ingest(cleanup))
                    }
                }
            }
            Self::Plugin(error) => {
                use weft_plugin_host::Error as E;
                match error {
                    E::Cancelled => Leaf(Cause::plain("plugin.cancelled")),
                    E::Timeout => Leaf(Cause::plain("plugin.timeout")),
                    E::RemoteTimeout(error) => {
                        Leaf(Cause::connect("plugin.remote_timeout", error.code))
                    }
                    E::StaleAttempt => Leaf(Cause::plain("plugin.stale_attempt")),
                    E::Closed => Leaf(Cause::plain("plugin.closed")),
                    E::Capacity => Leaf(Cause::plain("plugin.capacity")),
                    E::Invalid(_) => Leaf(Cause::plain("plugin.invalid")),
                    E::Identity => Leaf(Cause::plain("plugin.identity")),
                    E::Crashed(_) => Leaf(Cause::plain("plugin.crashed")),
                    E::Protocol(error) => Leaf(Cause::connect("plugin.protocol", error.code)),
                    E::Rpc(error) => Leaf(Cause::plugin_rpc(error, plugin_id, diagnostics)),
                    E::Cleanup(error) => Pair(
                        Self::Leaf(Cause::plain("plugin.cleanup")),
                        "plugin.cleanup",
                        Self::Plugin(error),
                    ),
                    E::CallCleanup { cause, cleanup } => Pair(
                        Self::Plugin(cause),
                        "plugin.call_cleanup",
                        Self::Plugin(cleanup),
                    ),
                    E::CallObservation { cause, observation } => Pair(
                        Self::Plugin(cause),
                        "plugin.call_observation",
                        Self::Plugin(observation),
                    ),
                    E::Io(error) => Leaf(Cause::io("plugin.io", error)),
                    E::WorkerStopped => Leaf(Cause::plain("plugin.worker_stopped")),
                }
            }
            Self::Job(error) => {
                use weft_ingest::jobs::JobError as E;
                match error {
                    E::Invalid(_) => Leaf(Cause::plain("job.invalid")),
                    E::Conflict => Leaf(Cause::plain("job.conflict")),
                    E::Capacity => Leaf(Cause::plain("job.capacity")),
                    E::FileSizeLimit { .. } => Leaf(Cause::plain("job.file_size_limit")),
                    E::NotFound => Leaf(Cause::plain("job.not_found")),
                    E::LeaseLost => Leaf(Cause::plain("job.lease_lost")),
                    E::Schema => Leaf(Cause::plain("job.schema")),
                    E::Fenced => Leaf(Cause::plain("job.fenced")),
                    E::SourceChanged => Leaf(Cause::plain("job.source_changed")),
                    E::Item(error) => Next(Self::Item(error)),
                    E::Cleanup { primary, cleanup } => {
                        Pair(Self::Job(primary), "job.cleanup", Self::Job(cleanup))
                    }
                    E::Database(error) => Leaf(Cause::database("job.database", error)),
                }
            }
            Self::Store(error) => {
                use weft_storage::StoreError as E;
                match error {
                    E::InvalidDatabase => Leaf(Cause::plain("store.invalid_database")),
                    E::Schema => Leaf(Cause::plain("store.schema")),
                    E::Fenced => Leaf(Cause::plain("store.fenced")),
                    E::Database(error) => Leaf(Cause::database("store.database", error)),
                    E::BrowserStorage => Leaf(Cause::plain("store.browser_storage")),
                    E::Cleanup { primary, cleanup } => {
                        Pair(Self::Store(primary), "store.cleanup", Self::Store(cleanup))
                    }
                }
            }
            Self::Item(error) => {
                use weft_storage::items::ItemError as E;
                Leaf(Cause::plain(match error {
                    E::InvalidKey => "item.invalid_key",
                    E::InvalidMutation => "item.invalid_mutation",
                    E::InvalidVersion => "item.invalid_version",
                    E::InvalidBatch => "item.invalid_batch",
                    E::InvalidPage => "item.invalid_page",
                    E::NotFound => "item.not_found",
                    E::Conflict => "item.conflict",
                    E::BodyNotReady => "item.body_not_ready",
                    E::StaleVersion => "item.stale_version",
                    E::Capacity => "item.capacity",
                    E::Schema => "item.schema",
                    E::SchemaViolation => "item.schema_violation",
                    E::RebuildRequired => "item.rebuild_required",
                    E::PropertyNotIndexed { .. } => "item.property_not_indexed",
                    E::Crdt => "item.crdt",
                    E::Fenced => "item.fenced",
                    E::Database(error) => return Leaf(Cause::database("item.database", error)),
                }))
            }
            Self::ManagedFile(error) => {
                use weft_core::managed_files::ManagedFileError as E;
                match error {
                    E::Closed => Leaf(Cause::plain("cas.closed")),
                    E::Capacity => Leaf(Cause::plain("cas.capacity")),
                    E::File(error) => Next(Self::File(error)),
                    E::Worker(_) => Leaf(Cause::plain("cas.worker")),
                }
            }
            Self::File(error) => {
                use weft_core::files::{ExactFileState as S, FileError as E, ReleaseStage as R};
                match error {
                    E::Io(error) => Leaf(Cause::io("file.io", error)),
                    E::Invalid(_) => Leaf(Cause::plain("file.invalid")),
                    E::Integrity(_) => Leaf(Cause::plain("file.integrity")),
                    E::Busy => Leaf(Cause::plain("file.busy")),
                    E::Fenced => Leaf(Cause::plain("file.fenced")),
                    E::Release {
                        stage,
                        state,
                        source,
                    } => Label(
                        match stage {
                            R::Validate => "validate",
                            R::RemoveBlob => "remove_blob",
                            R::SyncBlobParent => "sync_blob_parent",
                            R::RemoveManifest => "remove_manifest",
                            R::SyncManifestParent => "sync_manifest_parent",
                        },
                        match state {
                            S::BothPresent => "both_present",
                            S::BlobMissing => "blob_missing",
                            S::ManifestMissing => "manifest_missing",
                            S::BothMissing => "both_missing",
                            S::Unknown => "unknown",
                        },
                        Self::File(source),
                    ),
                    E::Cancelled => Leaf(Cause::plain("file.cancelled")),
                    E::Remote(error) => Leaf(Cause::connect("file.remote", error.code)),
                    E::Task(_) => Leaf(Cause::plain("file.task")),
                    E::Worker(error) => Leaf(Cause::worker("file.worker", error)),
                }
            }
            Self::Route(error) => {
                use weft_route::RouteError as E;
                Leaf(Cause::plain(match error {
                    E::Invalid => "route.invalid",
                    E::Unavailable => "route.unavailable",
                    E::Cancelled => "route.cancelled",
                    E::Capacity => "route.capacity",
                    E::StaleAttempt => "route.stale_attempt",
                    E::Storage => "route.storage",
                    E::Controller => "route.controller",
                    E::Artifact => "route.artifact",
                    E::Engine => "route.engine",
                    E::Shutdown => "route.shutdown",
                    E::Subscription => "route.subscription",
                }))
            }
            Self::Protocol(error) => {
                use trove_integration_protocol::Error as E;
                Leaf(Cause::plain(match error {
                    E::Invalid(_) => "integration.invalid",
                    E::Unsupported(_) => "integration.unsupported",
                    E::Limit(_) => "integration.limit",
                    E::Mismatch(_) => "integration.mismatch",
                    E::Encoding(_) => "integration.encoding",
                }))
            }
            Self::LogOutput(error) => {
                let cause = Cause::io("logging.output", &error.source);
                match &error.rollback {
                    Some(rollback) => Pair(
                        Self::Leaf(cause),
                        "logging.rollback",
                        Self::Leaf(Cause::io("logging.io", rollback)),
                    ),
                    None => Leaf(cause),
                }
            }
            Self::Log(error) => {
                use weft_host_logging::{Failure, InitError as E};
                match error {
                    E::Output(error) => Next(Self::LogOutput(error)),
                    E::InstallCleanup(error) => Pair(
                        Self::Log(&error.install),
                        "logging.install_cleanup",
                        match &error.cleanup {
                            Failure::Output(error) => Self::LogOutput(error),
                            Failure::WorkerStopped => {
                                Self::Leaf(Cause::plain("logging.worker_stopped"))
                            }
                        },
                    ),
                    E::AlreadyOwned => Leaf(Cause::plain("logging.already_owned")),
                    E::RuntimeRequired => Leaf(Cause::plain("logging.runtime_required")),
                    E::InvalidFilter => Leaf(Cause::plain("logging.invalid_filter")),
                    E::SubscriberGone => Leaf(Cause::plain("logging.subscriber_gone")),
                    E::GlobalSubscriberInstalled => {
                        Leaf(Cause::plain("logging.global_subscriber_installed"))
                    }
                    E::Closed => Leaf(Cause::plain("logging.closed")),
                }
            }
        }
    }
}

pub(super) fn project(error: &Error) -> Diagnostic {
    project_for(error, None, None)
}

pub(crate) fn plugin_failure_label(
    error: &weft_plugin_host::Error,
    plugin_id: &str,
    diagnostics: &ProviderDiagnostics,
) -> String {
    let wrapped = Error::Plugin(error.clone());
    project_for(&wrapped, Some(plugin_id), Some(diagnostics)).primary
}

pub(super) fn project_for(
    error: &Error,
    plugin_id: Option<&str>,
    diagnostics: Option<&ProviderDiagnostics>,
) -> Diagnostic {
    Diagnostic::project(Node::Management(error), |node| {
        match node.step(plugin_id, diagnostics) {
            Step::Leaf(cause) => SharedStep::Leaf(cause.to_string().into()),
            Step::Next(next) => SharedStep::Next(next),
            Step::Label(stage, state, next) => {
                SharedStep::Label(format!("file.release/{stage}/{state}:"), next)
            }
            Step::Pair(cause, layer, cleanup) => SharedStep::Pair(cause, layer, cleanup),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Failure;
    use serde_json::Value;
    use std::{fs, sync::Arc, time::Duration};
    use weft_host_logging::{
        ACTIVE_FILE, Counts, Logging, MAX_ERROR_DEPTH, MAX_FIELD_BYTES, MAX_FIELDS,
        MAX_RECORD_BYTES,
    };

    const SECRET: &str = "DIAGNOSTIC_SECRET_Bearer_password=https://credential.invalid/private";
    // Same close deadline as the existing public host-logging contracts.
    const CLOSE_TIMEOUT: Duration = Duration::from_secs(10);

    struct MustNotFormat;

    impl fmt::Debug for MustNotFormat {
        fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
            panic!("original I/O payload Debug must not run");
        }
    }

    impl fmt::Display for MustNotFormat {
        fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
            panic!("original I/O payload Display must not run");
        }
    }

    impl std::error::Error for MustNotFormat {}

    async fn emit(cause: Error) -> (Failure, Value) {
        let expected_code = cause.code();
        let directory = tempfile::tempdir().expect("private log fixture");
        let logging = Logging::open(directory.path(), "info").expect("original logging owner");
        let failure = tracing::dispatcher::with_default(&logging.dispatch(), || {
            Failure::record(cause, "typed_diagnostic_contract")
        });
        let counts = tokio::time::timeout(CLOSE_TIMEOUT, logging.close())
            .await
            .expect("original close deadline")
            .expect("actual writer drain and sync");
        assert_eq!(counts, Counts::default(), "no hidden rejected event");
        let bytes = fs::read(directory.path().join(ACTIVE_FILE)).expect("actual JSONL readback");
        assert!(bytes.ends_with(b"\n"));
        assert_eq!(bytes.split_inclusive(|byte| *byte == b'\n').count(), 1);
        assert!(bytes.len() <= MAX_RECORD_BYTES);
        let text = std::str::from_utf8(&bytes).expect("UTF-8 record");
        assert!(!text.contains(SECRET));
        assert!(!text.contains("credential.invalid"));
        let record: Value = serde_json::from_slice(&bytes).expect("complete JSON record");
        assert_eq!(record["target"], "trove::management");
        let fields = &record["fields"];
        assert!(fields.as_object().unwrap().len() <= MAX_FIELDS);
        assert_eq!(fields["error_id"], failure.id);
        assert_eq!(fields["operation"], "typed_diagnostic_contract");
        for name in ["error", "cleanup_error"] {
            let value = fields[name].as_str().expect("fixed diagnostic tokens");
            assert!(value.is_ascii());
            assert!(value.len() <= MAX_FIELD_BYTES);
        }
        assert_eq!(failure.connect_error().code, expected_code);
        assert_eq!(
            failure.connect_error().message,
            Some(format!("operation failed; error_id={}", failure.id))
        );
        (failure, record)
    }

    fn assert_safe_database_chain(error: &(dyn std::error::Error + 'static)) {
        let mut current = Some(error);
        let mut found = false;
        while let Some(error) = current {
            assert!(error.downcast_ref::<sea_orm::DbErr>().is_none());
            assert!(!error.to_string().contains(SECRET));
            assert!(!format!("{error:?}").contains(SECRET));
            if error.downcast_ref::<DatabaseError>().is_some() {
                found = true;
                assert!(error.source().is_none());
            }
            current = error.source();
        }
        assert!(found, "the safe database source must survive wrapping");
    }

    #[tokio::test]
    async fn property_not_indexed_diagnostic_omits_property_payload_and_retains_cleanup() {
        use weft_ingest::jobs::JobError;
        use weft_storage::items::ItemError;

        let item = ItemError::PropertyNotIndexed {
            property: SECRET.repeat(MAX_FIELD_BYTES),
        };
        for cause in [
            Error::Job(JobError::Item(item.clone())),
            Error::Ingest(weft_ingest::Error::Item(item.clone())),
            Error::Ingest(weft_ingest::Error::Job(JobError::Item(item.clone()))),
        ] {
            let (_, record) = emit(cause).await;
            assert_eq!(record["fields"]["error"], "item.property_not_indexed");
            assert_eq!(record["fields"]["cleanup_error"], "");
            assert_eq!(record["fields"]["diagnostic_truncated"], false);
        }

        let cause = Arc::new(Error::Ingest(weft_ingest::Error::Item(item.clone())));
        let cleanup = Arc::new(Error::Job(JobError::Item(item.clone())));
        let (failure, record) = emit(Error::Cleanup {
            cause: cause.clone(),
            cleanup: cleanup.clone(),
        })
        .await;
        assert_eq!(record["fields"]["error"], "item.property_not_indexed");
        assert_eq!(
            record["fields"]["cleanup_error"],
            "management.cleanup=item.property_not_indexed"
        );
        assert_eq!(record["fields"]["diagnostic_truncated"], false);
        let Error::Cleanup {
            cause: retained,
            cleanup: retained_cleanup,
        } = &failure.cause
        else {
            panic!("both original typed branches retained");
        };
        assert!(Arc::ptr_eq(retained, &cause));
        assert!(Arc::ptr_eq(retained_cleanup, &cleanup));
        let Error::Ingest(weft_ingest::Error::Item(retained_item)) = retained.as_ref() else {
            panic!("original Item error retained");
        };
        assert_eq!(retained_item, &item);
    }

    #[tokio::test]
    async fn sqlite_database_errors_keep_safe_codes_and_separate_cleanup() {
        use sea_orm::{
            ConnectOptions, ConnectionTrait, Database,
            sea_query::{Alias, ColumnDef, Query, Table},
        };
        use weft_ingest::jobs::JobError;
        use weft_storage::{StoreError, items::ItemError};

        let mut options = ConnectOptions::new("sqlite::memory:");
        options.max_connections(1).sqlx_logging(false);
        let connection = Database::connect(options).await.unwrap();
        connection
            .execute(
                Table::create()
                    .table(Alias::new(SECRET))
                    .col(ColumnDef::new(Alias::new("id")).integer().primary_key()),
            )
            .await
            .unwrap();
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new(SECRET))
            .columns([Alias::new("id")])
            .values_panic([7.into()]);
        connection.execute(&insert).await.unwrap();
        let raw = connection.execute(&insert).await.unwrap_err();
        let database = DatabaseError::from(raw.clone());
        connection.clone().close().await.unwrap();
        let closed = DatabaseError::from(connection.execute(&insert).await.unwrap_err());
        assert_eq!(closed.category(), DatabaseCategory::PoolClosed);

        for (error, origin) in [
            (Error::from(raw), "management.database"),
            (Error::from(database.clone()), "management.database"),
            (Error::Job(JobError::from(database.clone())), "job.database"),
            (
                Error::Ingest(weft_ingest::Error::Job(JobError::from(database.clone()))),
                "job.database",
            ),
            (
                Error::Store(StoreError::from(database.clone())),
                "store.database",
            ),
            (
                Error::Ingest(weft_ingest::Error::Storage(StoreError::from(
                    database.clone(),
                ))),
                "store.database",
            ),
            (
                Error::Ingest(weft_ingest::Error::Item(ItemError::from(database.clone()))),
                "item.database",
            ),
            (
                Error::Job(JobError::Item(ItemError::from(database.clone()))),
                "item.database",
            ),
        ] {
            assert_safe_database_chain(&error);
            assert_eq!(error.database_code().as_deref(), Some("1555"));
            let (failure, record) = emit(error).await;
            assert_eq!(
                record["fields"]["error"],
                format!("{origin}/execution/sqlite=1555")
            );
            assert_eq!(record["fields"]["cleanup_error"], "");
            assert_eq!(record["fields"]["diagnostic_truncated"], false);
            assert_eq!(
                failure.connect_error().code,
                connectrpc::ErrorCode::Internal
            );
            assert_safe_database_chain(&failure);
        }

        let primary = Arc::new(JobError::from(database.clone()));
        let cleanup = Arc::new(JobError::from(closed));
        let error = Error::Ingest(weft_ingest::Error::Job(JobError::Cleanup {
            primary: primary.clone(),
            cleanup: cleanup.clone(),
        }));
        assert_eq!(error.database_code().as_deref(), Some("1555"));
        let (failure, record) = emit(error).await;
        assert_eq!(
            record["fields"]["error"],
            "job.database/execution/sqlite=1555"
        );
        assert_eq!(
            record["fields"]["cleanup_error"],
            "job.cleanup=job.database/pool_closed"
        );
        let Error::Ingest(weft_ingest::Error::Job(JobError::Cleanup {
            primary: retained,
            cleanup: retained_cleanup,
        })) = &failure.cause
        else {
            panic!("both original database branches must survive");
        };
        assert!(Arc::ptr_eq(retained, &primary));
        assert!(Arc::ptr_eq(retained_cleanup, &cleanup));
        let cleanup_only = Error::Cleanup {
            cause: Arc::new(Error::Conflict),
            cleanup: Arc::new(Error::from(database)),
        };
        assert_eq!(cleanup_only.database_code(), None);
        assert_eq!(cleanup_only.code(), connectrpc::ErrorCode::Aborted);
    }

    #[tokio::test]
    async fn database_classification_never_formats_private_conversion_causes() {
        let error = Error::from(sea_orm::DbErr::TryIntoErr {
            from: SECRET,
            into: SECRET,
            source: Arc::new(MustNotFormat),
        });
        assert_safe_database_chain(&error);
        assert_eq!(error.database_code(), None);
        let (_, record) = emit(error).await;
        assert_eq!(record["fields"]["error"], "management.database/conversion");
        assert_eq!(record["fields"]["cleanup_error"], "");
    }

    fn release_diagnostic_error(error: weft_core::files::FileError) -> Error {
        Error::Ingest(weft_ingest::Error::Cas(Arc::new(
            weft_core::managed_files::ManagedFileError::File(error),
        )))
    }

    #[tokio::test]
    async fn timeout_diagnostics_distinguish_host_and_connect_origins_without_payload() {
        use weft_plugin_host::Error as E;
        let rpc = Arc::new(
            weft_plugin_sdk::ConnectError::deadline_exceeded(SECRET).with_source(MustNotFormat),
        );
        for (cause, expected) in [
            (E::Timeout, "plugin.timeout"),
            (
                E::RemoteTimeout(rpc.clone()),
                "plugin.remote_timeout/deadline_exceeded",
            ),
        ] {
            let (failure, record) = emit(Error::Plugin(cause)).await;
            assert_eq!(record["fields"]["error"], expected);
            assert_eq!(record["fields"]["cleanup_error"], "");
            assert_eq!(record["fields"]["diagnostic_truncated"], false);
            assert_eq!(
                failure.connect_error().code,
                connectrpc::ErrorCode::DeadlineExceeded
            );
            if let Error::Plugin(E::RemoteTimeout(retained)) = &failure.cause {
                assert!(Arc::ptr_eq(retained, &rpc));
                assert!(Arc::ptr_eq(
                    &retained.source_arc().unwrap(),
                    &rpc.source_arc().unwrap()
                ));
                assert_eq!(retained.message.as_deref(), Some(SECRET));
            } else {
                assert!(matches!(&failure.cause, Error::Plugin(E::Timeout)));
                assert_eq!(expected, "plugin.timeout");
            }
        }
    }

    #[tokio::test]
    async fn remote_timeout_diagnostic_preserves_primary_observation_and_cleanup_arcs() {
        use weft_plugin_host::Error as E;
        for local_primary in [false, true] {
            let primary = Arc::new(if local_primary {
                E::Timeout
            } else {
                E::from(weft_plugin_sdk::ConnectError::deadline_exceeded(SECRET))
            });
            let observation = Arc::new(E::from(
                weft_plugin_sdk::ConnectError::deadline_exceeded(SECRET).with_source(MustNotFormat),
            ));
            let cleanup = Arc::new(E::from(
                weft_plugin_sdk::ConnectError::deadline_exceeded(SECRET).with_source(MustNotFormat),
            ));
            let (failure, record) = emit(Error::Ingest(weft_ingest::Error::Provider(
                E::CallCleanup {
                    cause: Arc::new(E::CallObservation {
                        cause: primary.clone(),
                        observation: observation.clone(),
                    }),
                    cleanup: cleanup.clone(),
                },
            )))
            .await;
            assert_eq!(
                record["fields"]["error"],
                if local_primary {
                    "plugin.timeout"
                } else {
                    "plugin.remote_timeout/deadline_exceeded"
                }
            );
            assert_eq!(
                record["fields"]["cleanup_error"],
                concat!(
                    "plugin.call_observation=plugin.remote_timeout/deadline_exceeded;",
                    "plugin.call_cleanup=plugin.remote_timeout/deadline_exceeded"
                )
            );
            assert_eq!(record["fields"]["diagnostic_truncated"], false);
            assert_eq!(
                failure.connect_error().code,
                connectrpc::ErrorCode::DeadlineExceeded
            );
            let Error::Ingest(weft_ingest::Error::Provider(E::CallCleanup {
                cause,
                cleanup: retained_cleanup,
            })) = &failure.cause
            else {
                panic!("original call and cleanup branches required");
            };
            let E::CallObservation {
                cause: retained_primary,
                observation: retained_observation,
            } = cause.as_ref()
            else {
                panic!("original primary and observation branches required");
            };
            assert!(Arc::ptr_eq(retained_primary, &primary));
            assert!(Arc::ptr_eq(retained_observation, &observation));
            assert!(Arc::ptr_eq(retained_cleanup, &cleanup));
        }
    }

    #[test]
    fn release_labels_keep_every_stage_state_source_and_the_original_bounds() {
        use weft_core::files::{ExactFileState as S, FileError as E, ReleaseStage as R};
        for (stage, stage_label) in [
            (R::Validate, "validate"),
            (R::RemoveBlob, "remove_blob"),
            (R::SyncBlobParent, "sync_blob_parent"),
            (R::RemoveManifest, "remove_manifest"),
            (R::SyncManifestParent, "sync_manifest_parent"),
        ] {
            for (state, state_label) in [
                (S::BothPresent, "both_present"),
                (S::BlobMissing, "blob_missing"),
                (S::ManifestMissing, "manifest_missing"),
                (S::BothMissing, "both_missing"),
                (S::Unknown, "unknown"),
            ] {
                let error = release_diagnostic_error(E::Release {
                    stage,
                    state,
                    source: Box::new(E::Remote(weft_core::ConnectError::unavailable(SECRET))),
                });
                let diagnostic = project(&error);
                assert_eq!(
                    diagnostic.primary,
                    format!("file.release/{stage_label}/{state_label}:file.remote/unavailable")
                );
                assert_eq!(diagnostic.cleanup, "");
                assert!(!diagnostic.truncated);
                assert!(diagnostic.primary.len() <= MAX_FIELD_BYTES);
                assert!(!diagnostic.primary.contains(SECRET));
            }
        }
        let mut nested = E::Invalid(SECRET);
        for _ in 0..MAX_ERROR_DEPTH + 1 {
            nested = E::Release {
                stage: R::Validate,
                state: S::Unknown,
                source: Box::new(nested),
            };
        }
        let diagnostic = project(&release_diagnostic_error(nested));
        assert!(diagnostic.truncated);
        assert_eq!(diagnostic.primary, "diagnostic.truncated");
        assert_eq!(diagnostic.cleanup, "");
        assert!(diagnostic.primary.len() <= MAX_FIELD_BYTES);
    }

    #[tokio::test]
    async fn release_nested_source_preserves_outer_primary_cleanup_and_typed_arcs() {
        use weft_core::files::{ExactFileState as S, FileError as E, ReleaseStage as R};
        let cause = Arc::new(release_diagnostic_error(E::Release {
            stage: R::RemoveManifest,
            state: S::BlobMissing,
            source: Box::new(E::Io(io::Error::new(
                io::ErrorKind::PermissionDenied,
                MustNotFormat,
            ))),
        }));
        let cleanup = Arc::new(release_diagnostic_error(E::Release {
            stage: R::SyncManifestParent,
            state: S::BothMissing,
            source: Box::new(E::Cancelled),
        }));
        let (failure, record) = emit(Error::Cleanup {
            cause: cause.clone(),
            cleanup: cleanup.clone(),
        })
        .await;
        assert_eq!(
            record["fields"]["error"],
            "file.release/remove_manifest/blob_missing:file.io/PermissionDenied"
        );
        assert_eq!(
            record["fields"]["cleanup_error"],
            "management.cleanup=file.release/sync_manifest_parent/both_missing:file.cancelled"
        );
        assert_eq!(record["fields"]["diagnostic_truncated"], false);
        let Error::Cleanup {
            cause: retained,
            cleanup: retained_cleanup,
        } = &failure.cause
        else {
            panic!("both original typed branches required");
        };
        assert!(Arc::ptr_eq(retained, &cause));
        assert!(Arc::ptr_eq(retained_cleanup, &cleanup));
    }

    #[tokio::test]
    async fn observation_error_keeps_both_original_branches_without_provider_text() {
        use weft_plugin_host::Error as E;
        let cause = Arc::new(E::Cancelled);
        let observation = Arc::new(E::Rpc(Arc::new(
            weft_plugin_sdk::ConnectError::unavailable(SECRET),
        )));
        let (failure, record) = emit(Error::Ingest(weft_ingest::Error::Provider(
            E::CallObservation {
                cause: cause.clone(),
                observation: observation.clone(),
            },
        )))
        .await;
        assert_eq!(
            failure.connect_error().code,
            connectrpc::ErrorCode::Canceled
        );
        assert_eq!(record["fields"]["error"], "plugin.cancelled");
        assert_eq!(
            record["fields"]["cleanup_error"],
            "plugin.call_observation=plugin.rpc/unavailable"
        );
        let Error::Ingest(weft_ingest::Error::Provider(E::CallObservation {
            cause: retained_cause,
            observation: retained_observation,
        })) = failure.cause
        else {
            panic!("original branches required");
        };
        assert!(Arc::ptr_eq(&cause, &retained_cause));
        assert!(Arc::ptr_eq(&observation, &retained_observation));
    }

    #[tokio::test]
    async fn nested_primary_and_all_cleanup_layers_are_logged_without_provider_text() {
        let rpc = Arc::new(weft_plugin_sdk::ConnectError::unauthenticated(format!(
            "{SECRET}{}",
            "x".repeat(MAX_FIELD_BYTES * 2)
        )));
        let cause = Arc::new(Error::Ingest(weft_ingest::Error::Cleanup {
            cause: Arc::new(weft_ingest::Error::Provider(
                weft_plugin_host::Error::CallCleanup {
                    cause: Arc::new(weft_plugin_host::Error::Rpc(rpc.clone())),
                    cleanup: Arc::new(weft_plugin_host::Error::Io(Arc::new(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        MustNotFormat,
                    )))),
                },
            )),
            cleanup: Arc::new(weft_ingest::Error::Completion(Arc::new(
                weft_core::ConnectError::unavailable(SECRET),
            ))),
        }));
        let cleanup = Arc::new(Error::Route(weft_route::RouteError::Cancelled));
        let (failure, record) = emit(Error::Cleanup {
            cause: cause.clone(),
            cleanup: cleanup.clone(),
        })
        .await;
        let fields = &record["fields"];
        assert_eq!(fields["error"], "plugin.rpc/unauthenticated");
        assert_eq!(
            fields["cleanup_error"],
            concat!(
                "plugin.call_cleanup=plugin.io/PermissionDenied;",
                "ingest.cleanup=ingest.completion/unavailable;",
                "management.cleanup=route.cancelled"
            )
        );
        assert_eq!(fields["diagnostic_truncated"], false);
        assert_eq!(
            failure.connect_error().code,
            connectrpc::ErrorCode::Unauthenticated
        );
        let Error::Cleanup {
            cause: retained,
            cleanup: retained_cleanup,
        } = &failure.cause
        else {
            panic!("original typed combination retained");
        };
        assert!(Arc::ptr_eq(retained, &cause));
        assert!(Arc::ptr_eq(retained_cleanup, &cleanup));
        assert!(
            rpc.message.as_deref().unwrap().contains(SECRET),
            "projection never edits the typed payload"
        );
    }

    #[tokio::test]
    async fn direct_ingest_branches_keep_connect_code_and_real_errno() {
        let cause = Arc::new(weft_ingest::Error::ContextPreparation(Arc::new(
            weft_core::ConnectError::permission_denied(SECRET),
        )));
        let cleanup = Arc::new(weft_ingest::Error::Io(Arc::new(
            io::Error::from_raw_os_error(2),
        )));
        let (failure, record) = emit(Error::Ingest(weft_ingest::Error::Cleanup {
            cause: cause.clone(),
            cleanup: cleanup.clone(),
        }))
        .await;
        assert_eq!(
            record["fields"]["error"],
            "ingest.context_preparation/permission_denied"
        );
        assert_eq!(
            record["fields"]["cleanup_error"],
            "ingest.cleanup=ingest.io/NotFound/errno=2"
        );
        assert_eq!(record["fields"]["diagnostic_truncated"], false);
        let Error::Ingest(weft_ingest::Error::Cleanup {
            cause: retained,
            cleanup: retained_cleanup,
        }) = &failure.cause
        else {
            panic!("both original ingest branches retained");
        };
        assert!(Arc::ptr_eq(retained, &cause));
        assert!(Arc::ptr_eq(retained_cleanup, &cleanup));
    }

    #[tokio::test]
    async fn job_and_store_cleanup_values_remain_separate_typed_branches() {
        use weft_ingest::jobs::JobError;
        use weft_storage::{StoreError, items::ItemError};
        let (_, record) = emit(Error::Cleanup {
            cause: Arc::new(Error::Job(JobError::Cleanup {
                primary: Arc::new(JobError::LeaseLost),
                cleanup: Arc::new(JobError::Item(ItemError::from(sea_orm::DbErr::Custom(
                    SECRET.into(),
                )))),
            })),
            cleanup: Arc::new(Error::Store(StoreError::Cleanup {
                primary: Box::new(StoreError::Schema),
                cleanup: Box::new(StoreError::from(sea_orm::DbErr::ConnectionAcquire(
                    sea_orm::ConnAcquireErr::ConnectionClosed,
                ))),
            })),
        })
        .await;
        assert_eq!(record["fields"]["error"], "job.lease_lost");
        assert_eq!(
            record["fields"]["cleanup_error"],
            "job.cleanup=item.database/internal;management.cleanup=store.schema;store.cleanup=store.database/pool_closed"
        );
        assert_eq!(record["fields"]["diagnostic_truncated"], false);
    }

    #[tokio::test]
    async fn file_size_limit_diagnostic_keeps_typed_payload_and_cleanup_branches() {
        use weft_ingest::jobs::JobError;
        let job = JobError::FileSizeLimit {
            observed: u64::MAX,
            limit: 1024,
        };
        for cause in [
            Error::Job(job.clone()),
            Error::Ingest(weft_ingest::Error::Job(job.clone())),
        ] {
            let (failure, record) = emit(cause).await;
            assert_eq!(record["fields"]["error"], "job.file_size_limit");
            assert_eq!(record["fields"]["cleanup_error"], "");
            assert_eq!(record["fields"]["diagnostic_truncated"], false);
            assert_eq!(
                failure.connect_error().code,
                connectrpc::ErrorCode::ResourceExhausted
            );
        }
        let cause = Arc::new(weft_ingest::Error::Job(job));
        let cleanup = Arc::new(weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(
            Arc::new(weft_plugin_sdk::ConnectError::unavailable(SECRET)),
        )));
        let (failure, record) = emit(Error::Ingest(weft_ingest::Error::Cleanup {
            cause: cause.clone(),
            cleanup: cleanup.clone(),
        }))
        .await;
        assert_eq!(record["fields"]["error"], "job.file_size_limit");
        assert_eq!(
            record["fields"]["cleanup_error"],
            "ingest.cleanup=plugin.rpc/unavailable"
        );
        assert_eq!(record["fields"]["diagnostic_truncated"], false);
        assert_eq!(
            failure.connect_error().code,
            connectrpc::ErrorCode::ResourceExhausted
        );
        let Error::Ingest(weft_ingest::Error::Cleanup {
            cause: retained,
            cleanup: retained_cleanup,
        }) = &failure.cause
        else {
            panic!("both original ingest branches retained");
        };
        assert!(Arc::ptr_eq(retained, &cause));
        assert!(Arc::ptr_eq(retained_cleanup, &cleanup));
        assert!(matches!(
            retained.as_ref(),
            weft_ingest::Error::Job(JobError::FileSizeLimit {
                observed: u64::MAX,
                limit: 1024,
            })
        ));
    }

    #[tokio::test]
    async fn deep_and_branched_inputs_share_the_original_budget_and_keep_an_event() {
        let mut deep = Error::Conflict;
        for _ in 0..MAX_ERROR_DEPTH + 1 {
            deep = Error::Cleanup {
                cause: Arc::new(deep),
                cleanup: Arc::new(Error::NotFound),
            };
        }
        let (_, record) = emit(deep).await;
        assert_eq!(record["fields"]["error"], "diagnostic.truncated");
        assert_eq!(record["fields"]["diagnostic_truncated"], true);

        let mut shared = Arc::new(Error::Conflict);
        for _ in 0..4 {
            shared = Arc::new(Error::Cleanup {
                cause: shared.clone(),
                cleanup: shared.clone(),
            });
        }
        let (_, record) = emit((*shared).clone()).await;
        assert_eq!(record["fields"]["error"], "management.conflict");
        assert_eq!(record["fields"]["diagnostic_truncated"], true);
    }

    #[tokio::test]
    async fn logging_installation_keeps_cleanup_and_rollback_without_private_paths() {
        use weft_host_logging::{Failure, InitError, InstallCleanup, OutputError};
        for (cleanup, expected) in [
            (
                Failure::WorkerStopped,
                "logging.install_cleanup=logging.worker_stopped",
            ),
            (
                Failure::Output(OutputError {
                    operation: SECRET,
                    path: SECRET.into(),
                    source: Arc::new(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        MustNotFormat,
                    )),
                    rollback: Some(Arc::new(io::Error::from_raw_os_error(2))),
                }),
                "logging.install_cleanup=logging.output/PermissionDenied;logging.rollback=logging.io/NotFound/errno=2",
            ),
        ] {
            let error = InitError::InstallCleanup(Box::new(InstallCleanup {
                install: InitError::GlobalSubscriberInstalled,
                cleanup,
            }));
            let (_, record) = emit(error.into()).await;
            assert_eq!(
                record["fields"]["error"],
                "logging.global_subscriber_installed"
            );
            assert_eq!(record["fields"]["cleanup_error"], expected);
            assert_eq!(record["fields"]["diagnostic_truncated"], false);
        }
    }

    #[tokio::test]
    async fn opaque_payloads_and_log_paths_never_reach_the_event() {
        let cases = [
            (Error::Invalid(SECRET), "management.invalid"),
            (
                Error::from(sea_orm::DbErr::Custom(SECRET.into())),
                "management.database/internal",
            ),
            (
                Error::IntegrationProtocol(Arc::new(trove_integration_protocol::Error::Invalid(
                    SECRET,
                ))),
                "integration.invalid",
            ),
            (
                Error::Plugin(weft_plugin_host::Error::Protocol(Arc::new(
                    weft_plugin_sdk::ConnectError::invalid_argument(SECRET),
                ))),
                "plugin.protocol/invalid_argument",
            ),
            (
                Error::Ingest(weft_ingest::Error::Cas(Arc::new(
                    weft_core::managed_files::ManagedFileError::File(
                        weft_core::files::FileError::Remote(weft_core::ConnectError::unavailable(
                            SECRET,
                        )),
                    ),
                ))),
                "file.remote/unavailable",
            ),
            (
                Error::Log(Arc::new(weft_host_logging::InitError::Output(
                    weft_host_logging::OutputError {
                        operation: SECRET,
                        path: SECRET.into(),
                        source: Arc::new(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            MustNotFormat,
                        )),
                        rollback: Some(Arc::new(io::Error::from_raw_os_error(2))),
                    },
                ))),
                "logging.output/PermissionDenied",
            ),
        ];
        for (error, expected) in cases {
            let (_, record) = emit(error).await;
            assert_eq!(record["fields"]["error"], expected);
            assert_eq!(record["fields"]["diagnostic_truncated"], false);
        }
    }

    #[tokio::test]
    async fn generic_sdk_host_and_browser_rpc_messages_emit_fixed_labels() {
        for (code, message, expected) in [
            (
                connectrpc::ErrorCode::Unavailable,
                "browser HTTP failed on the selected route",
                "plugin.rpc/unavailable/browser.media_io",
            ),
            (
                connectrpc::ErrorCode::Unavailable,
                "browser upstream HTTP 503",
                "plugin.rpc/unavailable/browser.media_http_503",
            ),
            (
                connectrpc::ErrorCode::Unavailable,
                "plugin is closing",
                "plugin.rpc/unavailable/sdk.closing",
            ),
            (
                connectrpc::ErrorCode::Unavailable,
                "progress observation ended before call drain",
                "plugin.rpc/unavailable/host.progress_observation_ended",
            ),
            (
                connectrpc::ErrorCode::Unavailable,
                "progress terminal missing",
                "plugin.rpc/unavailable/host.progress_terminal_missing",
            ),
            (
                connectrpc::ErrorCode::Aborted,
                "plugin process instance changed",
                "plugin.rpc/aborted/sdk.instance_changed",
            ),
            (
                connectrpc::ErrorCode::Aborted,
                "plugin invocation lease is not active",
                "plugin.rpc/aborted/sdk.inactive_lease",
            ),
            (
                connectrpc::ErrorCode::Aborted,
                "plugin invocation was cancelled",
                "plugin.rpc/aborted/sdk.cancelled_invocation",
            ),
            (
                connectrpc::ErrorCode::Aborted,
                "duplicate or stale plugin attempt",
                "plugin.rpc/aborted/sdk.duplicate_attempt",
            ),
            (
                connectrpc::ErrorCode::Aborted,
                "stale or mismatched plugin attempt",
                "plugin.rpc/aborted/sdk.echo_mismatch",
            ),
        ] {
            let rpc = Arc::new(weft_plugin_sdk::ConnectError::new(code, message));
            let (failure, record) =
                emit(Error::Plugin(weft_plugin_host::Error::Rpc(rpc.clone()))).await;
            assert_eq!(record["fields"]["error"], expected);
            assert_eq!(record["fields"]["diagnostic_truncated"], false);
            assert!(matches!(
                &failure.cause,
                Error::Plugin(weft_plugin_host::Error::Rpc(retained)) if Arc::ptr_eq(retained, &rpc)
            ));
        }
    }

    #[test]
    fn only_the_bound_manifest_can_classify_a_provider_message() {
        let a = "synthetic.provider-a";
        let b = "synthetic.provider-b";
        let diagnostics = ProviderDiagnostics::default();
        let sibling = ProviderDiagnostics::default();
        for (id, label) in [(a, "synthetic.first"), (b, "synthetic.second")] {
            diagnostics.register(
                id,
                vec![ProviderDiagnosticRule {
                    code: "failed_precondition".into(),
                    message_exact: Some("identical private detail".into()),
                    message_prefix: None,
                    label: label.into(),
                    http_status: None,
                }],
            );
        }
        sibling.register(a, Vec::new());
        sibling.unregister(a);
        let error = Error::Plugin(weft_plugin_host::Error::Rpc(Arc::new(
            weft_plugin_sdk::ConnectError::failed_precondition("identical private detail"),
        )));
        for (id, label) in [
            (Some(a), "synthetic.first"),
            (Some(b), "synthetic.second"),
            (
                Some("synthetic.unregistered"),
                "plugin.rpc/failed_precondition",
            ),
            (None, "plugin.rpc/failed_precondition"),
        ] {
            assert_eq!(project_for(&error, id, Some(&diagnostics)).primary, label);
        }
        assert_eq!(
            project_for(&error, Some(a), Some(&sibling)).primary,
            "plugin.rpc/failed_precondition"
        );
        for bad in [
            "",
            "unknown.slug",
            "http://synthetic.invalid",
            "secret?param",
            "bad=token",
            "UPPER",
            &"a".repeat(129),
        ] {
            assert_eq!(validate_diagnostic_label(bad, Some(&diagnostics)), None);
        }
        diagnostics.unregister(a);
        diagnostics.unregister(b);
    }

    #[test]
    fn only_registered_canonical_limit_details_leave_the_provider_boundary() {
        let registry = ProviderDiagnostics::default();
        let rules =
            [("Budget ", "input.budget"), ("Rate ", "remote.http_429")].map(|(prefix, kind)| {
                ProviderDiagnosticRule {
                    code: "resource_exhausted".into(),
                    message_exact: None,
                    message_prefix: Some(prefix.into()),
                    label: format!("plugin.rpc/resource_exhausted/{kind}"),
                    http_status: None,
                }
            });
        registry.register("test", rules.into());
        for (message, expected) in [
            (
                "Budget used=3000000000 limit=2147483648",
                "input.budget/used_3000000000/limit_2147483648",
            ),
            ("Rate retry_after=75", "remote.http_429/retry_after_75"),
            (
                "Rate retry_after=86401",
                "remote.http_429/retry_after_86400",
            ),
            ("Budget used=5 limit=10?secret", "input.budget"),
            ("Budget used=010 limit=10", "input.budget"),
            ("Budget used=18446744073709551616 limit=0", "input.budget"),
            ("Rate retry_after=-1", "remote.http_429"),
        ] {
            let cause = registry
                .match_rule("test", connectrpc::ErrorCode::ResourceExhausted, message)
                .unwrap()
                .to_string();
            assert_eq!(cause, format!("plugin.rpc/resource_exhausted/{expected}"));
            assert_eq!(
                validate_diagnostic_label(&cause, Some(&registry)),
                Some(cause.as_str())
            );
        }
        assert!(
            !registry.validates_label(
                "plugin.rpc/resource_exhausted/input.budget/used_2/limit_3/anything"
            )
        );
    }

    #[tokio::test]
    async fn manifest_registered_diagnostic_rules_match_exact_and_prefix_and_clear_on_unregister() {
        let plugin_id = "trove.synthetic-diag-test";
        let diagnostics = ProviderDiagnostics::default();
        diagnostics.register(
            plugin_id,
            vec![
                ProviderDiagnosticRule {
                    code: "unauthenticated".into(),
                    message_exact: Some("Synthetic session expired".into()),
                    message_prefix: None,
                    label: "plugin.rpc/unauthenticated/synthetic.http_401".into(),
                    http_status: None,
                },
                ProviderDiagnosticRule {
                    code: "unavailable".into(),
                    message_exact: None,
                    message_prefix: Some("Synthetic upstream HTTP ".into()),
                    label: "plugin.rpc/unavailable/synthetic.http".into(),
                    http_status: Some("5xx".into()),
                },
                ProviderDiagnosticRule {
                    code: "failed_precondition".into(),
                    message_exact: None,
                    message_prefix: Some("unexpected Synthetic HTTP ".into()),
                    label: "plugin.rpc/failed_precondition/synthetic.http_status".into(),
                    http_status: Some("any".into()),
                },
            ],
        );

        let emit = |error| {
            crate::runtime::operations::JOB_LOG.scope(
                crate::runtime::operations::JobLog {
                    job_id: uuid::Uuid::now_v7().to_string(),
                    subscription_id: None,
                    provider_id: plugin_id.into(),
                    diagnostics: Some(diagnostics.clone()),
                },
                emit(error),
            )
        };
        let exact = Arc::new(weft_plugin_sdk::ConnectError::unauthenticated(
            "Synthetic session expired",
        ));
        let (_, record) = emit(Error::Plugin(weft_plugin_host::Error::Rpc(exact))).await;
        assert_eq!(
            record["fields"]["error"],
            "plugin.rpc/unauthenticated/synthetic.http_401"
        );

        let five_xx = Arc::new(weft_plugin_sdk::ConnectError::unavailable(
            "Synthetic upstream HTTP 502",
        ));
        let (_, record) = emit(Error::Plugin(weft_plugin_host::Error::Rpc(five_xx))).await;
        assert_eq!(
            record["fields"]["error"],
            "plugin.rpc/unavailable/synthetic.http_502"
        );

        let non_5xx = Arc::new(weft_plugin_sdk::ConnectError::unavailable(
            "Synthetic upstream HTTP 404",
        ));
        let (_, record) = emit(Error::Plugin(weft_plugin_host::Error::Rpc(non_5xx))).await;
        assert_eq!(record["fields"]["error"], "plugin.rpc/unavailable");

        let any_http = Arc::new(weft_plugin_sdk::ConnectError::failed_precondition(
            "unexpected Synthetic HTTP 418",
        ));
        let (_, record) = emit(Error::Plugin(weft_plugin_host::Error::Rpc(any_http))).await;
        assert_eq!(
            record["fields"]["error"],
            "plugin.rpc/failed_precondition/synthetic.http_status"
        );

        let bad_http = Arc::new(weft_plugin_sdk::ConnectError::failed_precondition(
            "unexpected Synthetic HTTP 999",
        ));
        let (_, record) = emit(Error::Plugin(weft_plugin_host::Error::Rpc(bad_http))).await;
        assert_eq!(record["fields"]["error"], "plugin.rpc/failed_precondition");

        let wrong_code = Arc::new(weft_plugin_sdk::ConnectError::internal(
            "Synthetic session expired",
        ));
        let (_, record) = emit(Error::Plugin(weft_plugin_host::Error::Rpc(wrong_code))).await;
        assert_eq!(record["fields"]["error"], "plugin.rpc/internal");

        let sdk_aborted = Arc::new(weft_plugin_sdk::ConnectError::aborted(
            "plugin process instance changed",
        ));
        let (_, record) = emit(Error::Plugin(weft_plugin_host::Error::Rpc(sdk_aborted))).await;
        assert_eq!(
            record["fields"]["error"],
            "plugin.rpc/aborted/sdk.instance_changed"
        );

        let sdk_closing = Arc::new(weft_plugin_sdk::ConnectError::unavailable(
            "plugin is closing",
        ));
        let (_, record) = emit(Error::Plugin(weft_plugin_host::Error::Rpc(sdk_closing))).await;
        assert_eq!(
            record["fields"]["error"],
            "plugin.rpc/unavailable/sdk.closing"
        );

        diagnostics.unregister(plugin_id);
        let after_remove = Arc::new(weft_plugin_sdk::ConnectError::unauthenticated(
            "Synthetic session expired",
        ));
        let (_, record) = emit(Error::Plugin(weft_plugin_host::Error::Rpc(after_remove))).await;
        assert_eq!(record["fields"]["error"], "plugin.rpc/unauthenticated");
    }
}
