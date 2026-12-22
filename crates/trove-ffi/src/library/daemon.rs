//! Daemon client backing connecting to an already-running local Trove daemon over UDS.
//!
//! Never opens a second `TroveHost`, SQLite database, or shared daemon `media-cache`.
//! Owns an app-private `FileCache` at the caller-provided `media_cache_root` and
//! delegates fixed-version media reads through `FileCache::open_remote` over either:
//! - the local daemon's scoped UDS `FileService` + `FileHttp` (`LibraryLocation::Local`), or
//! - an authenticated paired HTTPS peer (`LibraryLocation::Pair`).

use super::{
    LibraryCloseReport, LibraryEntry, LibraryError, LibraryLocation, TroveLibrary,
    authorized::{
        AuthorizedFileBindings, BoundItemFile, LivePairingAuth, cache_error, map_pairing_error,
        open_authorized_remote_media,
    },
    runtime::{Backing, Media, Runtime, record},
};
use std::{
    path::{Component, Path, PathBuf},
    sync::{Arc, Mutex, atomic::Ordering},
};
use weft_core::{
    client::Client,
    items::{GetItem, ItemFile, ItemSpaceKey},
    transport::Transport,
};
use weft_file_cache::{CacheLimits, FileCache};
use weft_media::Representation;

type Result<T> = std::result::Result<T, LibraryError>;

pub(super) struct Daemon {
    pub cache: Arc<FileCache>,
    pub location: LibraryLocation,
    pub platform_sock: PathBuf,
    pub management_sock: Option<String>,
    pairing_auth: Option<LivePairingAuth>,
    grant: Mutex<Option<Box<trove_host::LocalFileGrantLease>>>,
}

impl Daemon {
    pub(super) fn pairing_identity(&self) -> Option<(PathBuf, String, String, String)> {
        match self.pairing_auth.as_ref()? {
            LivePairingAuth::Daemon {
                management_sock,
                workspace,
                pairing_id,
                expected,
            } => Some((
                resolve_comparable_path(Path::new(management_sock)),
                workspace.clone(),
                pairing_id.clone(),
                expected.base_url.clone(),
            )),
            LivePairingAuth::Native { .. } => None,
        }
    }
}

pub async fn connect_daemon(
    platform_sock: String,
    management_sock: Option<String>,
    workspace: String,
    file_grant_token: Option<String>,
    media_cache_root: String,
    location: LibraryLocation,
) -> Result<Arc<TroveLibrary>> {
    validate(
        &platform_sock,
        management_sock.as_deref(),
        &workspace,
        file_grant_token.as_deref(),
        &media_cache_root,
        &location,
    )?;

    // The owned opening task retains and cleans up a late client/cache if the FFI observer detaches.
    tokio::spawn(async move {
        let mut grant = None;
        let (client, pairing_auth) = match &location {
            LibraryLocation::Local => {
                let token = match file_grant_token {
                    Some(token) => token,
                    None => {
                        let mgmt = management_sock
                            .as_deref()
                            .ok_or(LibraryError::InvalidInput)?;
                        let (lease, token) =
                            trove_host::LocalFileGrantLease::acquire(Path::new(mgmt), &workspace)
                                .await?;
                        grant = Some(Box::new(lease));
                        token
                    }
                };
                let headers = trove_host::file_grant_headers(&workspace, &token)
                    .map_err(|_| LibraryError::InvalidInput)?;
                (Client::unix_with_headers(&platform_sock, headers)?, None)
            }
            LibraryLocation::Pair { pairing_id } => {
                let mgmt = management_sock
                    .as_deref()
                    .ok_or(LibraryError::InvalidInput)?;
                let endpoint =
                    trove_host::resolve_local_paired_endpoint(mgmt, &workspace, pairing_id)
                        .await
                        .map_err(map_pairing_error)?;
                let client = endpoint.connect_client().map_err(LibraryError::from)?;
                let http = client.connection().is_some_and(|(transport, config)| {
                    matches!(transport, Transport::Http(_))
                        && matches!(config.base_uri().scheme_str(), Some("http" | "https"))
                });
                if !http {
                    client.close().await;
                    return Err(LibraryError::Unsupported);
                }
                let auth = LivePairingAuth::Daemon {
                    management_sock: mgmt.to_owned(),
                    workspace: workspace.clone(),
                    pairing_id: pairing_id.clone(),
                    expected: endpoint,
                };
                (client, Some(auth))
            }
        };

        let cache_root = PathBuf::from(media_cache_root);
        let cache = tokio::task::spawn_blocking(move || {
            FileCache::open(cache_root, CacheLimits::default())
        })
        .await;
        let cache = match cache
            .map_err(|_| LibraryError::Worker)
            .and_then(|value| value.map_err(cache_error))
        {
            Ok(cache) => Arc::new(cache),
            Err(error) => {
                client.close().await;
                if let Some(lease) = grant {
                    let _ = lease.close().await;
                }
                return Err(error);
            }
        };

        let canonical_platform_sock = resolve_comparable_path(Path::new(&platform_sock));
        let inner = Runtime::new(
            client,
            workspace,
            Backing::Daemon(Daemon {
                cache,
                location,
                platform_sock: canonical_platform_sock,
                management_sock,
                pairing_auth,
                grant: Mutex::new(grant),
            }),
        );
        let mut refresh_err = None;
        for _ in 0..3 {
            match inner.refresh().await {
                Ok(()) => {
                    refresh_err = None;
                    break;
                }
                Err(error @ (LibraryError::NotReady | LibraryError::Cancelled)) => {
                    refresh_err = Some(error);
                }
                Err(error) => {
                    refresh_err = Some(error);
                    break;
                }
            }
        }
        if let Some(error) = refresh_err {
            let report = inner.close().await;
            return Err(report.first_error.unwrap_or(error));
        }
        Ok(Arc::new(TroveLibrary { inner }))
    })
    .await
    .map_err(|_| LibraryError::Worker)?
}

fn validate(
    platform_sock: &str,
    management_sock: Option<&str>,
    workspace: &str,
    file_grant_token: Option<&str>,
    media_cache_root: &str,
    location: &LibraryLocation,
) -> Result<()> {
    if !super::valid_scope(workspace)
        || matches!(location, LibraryLocation::Pair { pairing_id } if !super::valid_scope(pairing_id))
    {
        return Err(LibraryError::InvalidInput);
    }
    if !valid_path_str(platform_sock) || !valid_path_str(media_cache_root) {
        return Err(LibraryError::InvalidInput);
    }
    if let Some(mgmt) = management_sock
        && !valid_path_str(mgmt)
    {
        return Err(LibraryError::InvalidInput);
    }
    if let Some(token) = file_grant_token {
        trove_host::file_grant_headers(workspace, token).map_err(|_| LibraryError::InvalidInput)?;
    }
    match location {
        LibraryLocation::Local => {
            if file_grant_token.is_none() && management_sock.is_none() {
                return Err(LibraryError::InvalidInput);
            }
        }
        LibraryLocation::Pair { .. } => {
            if management_sock.is_none() {
                return Err(LibraryError::InvalidInput);
            }
        }
    }
    // Enforce that the app-private media cache is strictly disjoint from the daemon's own
    // `media-cache` (and daemon data root).
    let app_cache = resolve_comparable_path(Path::new(media_cache_root));
    for sock in [Some(platform_sock), management_sock].into_iter().flatten() {
        let sock_path = resolve_comparable_path(Path::new(sock));
        if let Some(daemon_root) = sock_path.parent() {
            let daemon_media_cache = daemon_root.join("media-cache");
            if paths_overlap(&app_cache, &daemon_media_cache) || app_cache == daemon_root {
                return Err(LibraryError::InvalidInput);
            }
        }
    }
    Ok(())
}

fn valid_path_str(value: &str) -> bool {
    !value.trim().is_empty() && !value.contains('\0')
}

fn paths_overlap(a: &Path, b: &Path) -> bool {
    a == b || a.starts_with(b) || b.starts_with(a)
}

/// Resolve the deepest existing ancestor canonically and normalize any non-existent tail lexically,
/// so symlinked temp dirs (e.g. `/var` vs `/private/var` on macOS) compare accurately.
fn resolve_comparable_path(path: &Path) -> PathBuf {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    };
    let normalized = lexical_normalize(&abs);
    let mut probe = normalized.as_path();
    let mut tail = Vec::new();
    while !probe.exists() {
        let Some(name) = probe.file_name() else {
            return normalized;
        };
        tail.push(name.to_os_string());
        let Some(parent) = probe.parent() else {
            return normalized;
        };
        probe = parent;
    }
    let mut resolved = std::fs::canonicalize(probe).unwrap_or_else(|_| probe.to_path_buf());
    for part in tail.into_iter().rev() {
        resolved.push(part);
    }
    lexical_normalize(&resolved)
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Construct a Connect `ManagementServiceClient<Transport>` over a local Unix socket path.
pub(crate) fn unix_management_client(
    management_sock: &str,
) -> std::result::Result<
    (
        Client,
        trove_management::api::ManagementServiceClient<Transport>,
    ),
    LibraryError,
> {
    if !valid_path_str(management_sock) {
        return Err(LibraryError::InvalidInput);
    }
    let client = Client::unix(management_sock)?;
    let (transport, config) = client.connection().ok_or(LibraryError::Unsupported)?;
    let config = config
        .with_default_max_message_size(trove_management::rpc::MAX_CONTROL_BYTES * 2)
        .with_default_element_memory_limit(trove_management::rpc::MAX_CONTROL_BYTES * 4);
    Ok((
        client,
        trove_management::api::ManagementServiceClient::new(transport, config),
    ))
}

impl Daemon {
    pub async fn verify_pairing_active(&self) -> Result<()> {
        if let Some(auth) = &self.pairing_auth {
            auth.verify_active_timed().await?;
        }
        Ok(())
    }

    pub async fn verify_pairing_active_ui(&self) -> std::result::Result<(), trove_ui::UiError> {
        if let Some(auth) = &self.pairing_auth {
            auth.verify_active_ui_timed().await?;
        }
        Ok(())
    }

    pub async fn open_item(
        &self,
        client: &Client,
        space: ItemSpaceKey,
        entry: LibraryEntry,
    ) -> Result<Media> {
        self.verify_pairing_active().await?;
        let expected = entry.file.as_ref().ok_or(LibraryError::InvalidInput)?;
        let get = GetItem {
            space,
            item_id: entry.item_id.clone(),
        };
        let actual = client.item_get_file_meta(get.clone()).await?;
        if actual.hash != expected.hash || actual.size != expected.size {
            return Err(LibraryError::VersionChanged);
        }
        let bindings = AuthorizedFileBindings {
            source: BoundItemFile {
                item: get,
                expected_hash: actual.hash.clone(),
                expected_size: actual.size,
            },
            derived_output: None,
        };
        self.open_fixed(client, actual, entry, Representation::Original, bindings)
            .await
    }

    pub async fn open_fixed(
        &self,
        client: &Client,
        file: ItemFile,
        entry: LibraryEntry,
        representation: Representation,
        bindings: AuthorizedFileBindings,
    ) -> Result<Media> {
        open_authorized_remote_media(
            &self.cache,
            client,
            file,
            entry,
            representation,
            self.pairing_auth.clone(),
            bindings,
        )
        .await
    }

    pub async fn close(
        &self,
        client: &Client,
        mut report: LibraryCloseReport,
    ) -> LibraryCloseReport {
        match self.cache.close().await {
            Ok(()) => report.cache_closed = true,
            Err(error) => record(&mut report, cache_error(error)),
        }
        report.client_cleanup_acknowledged = client.close().await;
        report.client_local_drained = client.stats.calls.load(Ordering::Relaxed) == 0
            && client.stats.watches.load(Ordering::Relaxed) == 0
            && client.stats.buffered.load(Ordering::Relaxed) == 0
            && client.stats.closed.load(Ordering::Relaxed);
        if !report.client_local_drained {
            record(&mut report, LibraryError::Worker);
        }
        let grant = self.grant.lock().expect("daemon grant").take();
        if let Some(lease) = grant {
            // Await orderly release when possible. close consumes the local stream even
            // on disconnect or timeout, so missing daemon acknowledgement is not a
            // local drain failure. Preserve the independent client and media results.
            let _ = lease.close().await;
        }
        // Never closes the external daemon (`host_closed` remains `None`).
        report
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_rejects_empty_fields_and_overlapping_daemon_media_cache() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("platform.sock");
        let sock_str = sock.to_str().unwrap();
        let mgmt = dir.path().join("management.sock");
        let mgmt_str = mgmt.to_str().unwrap();
        let valid_grant = "a".repeat(64);
        let disjoint_cache = dir.path().join("app-private-cache");
        let disjoint_str = disjoint_cache.to_str().unwrap();

        // Explicit grant token works without management_sock.
        assert!(
            validate(
                sock_str,
                None,
                "ws-1",
                Some(&valid_grant),
                disjoint_str,
                &LibraryLocation::Local
            )
            .is_ok()
        );
        // Missing explicit grant token is allowed ONLY when management_sock is provided.
        assert!(
            validate(
                sock_str,
                Some(mgmt_str),
                "ws-1",
                None,
                disjoint_str,
                &LibraryLocation::Local
            )
            .is_ok()
        );
        assert_eq!(
            validate(
                sock_str,
                None,
                "ws-1",
                None,
                disjoint_str,
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        // Paired location requires management_sock (with or without explicit local file grant).
        assert!(
            validate(
                sock_str,
                Some(mgmt_str),
                "ws-1",
                None,
                disjoint_str,
                &LibraryLocation::Pair {
                    pairing_id: "peer-1".into()
                }
            )
            .is_ok()
        );
        assert_eq!(
            validate(
                sock_str,
                None,
                "ws-1",
                Some(&valid_grant),
                disjoint_str,
                &LibraryLocation::Pair {
                    pairing_id: "peer-1".into()
                }
            ),
            Err(LibraryError::InvalidInput)
        );
        assert_eq!(
            validate(
                "",
                None,
                "ws-1",
                Some(&valid_grant),
                disjoint_str,
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        assert_eq!(
            validate(
                sock_str,
                None,
                "",
                Some(&valid_grant),
                disjoint_str,
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        assert_eq!(
            validate(
                sock_str,
                Some(mgmt_str),
                "ws-1",
                Some(""),
                disjoint_str,
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        assert_eq!(
            validate(
                sock_str,
                None,
                "ws-1",
                Some(&valid_grant),
                "",
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        assert_eq!(
            validate(
                sock_str,
                Some(""),
                "ws-1",
                Some(&valid_grant),
                disjoint_str,
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        // Overlapping daemon `media-cache` and daemon root MUST be rejected!
        let daemon_cache = dir.path().join("media-cache");
        assert_eq!(
            validate(
                sock_str,
                None,
                "ws-1",
                Some(&valid_grant),
                daemon_cache.to_str().unwrap(),
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        assert_eq!(
            validate(
                sock_str,
                None,
                "ws-1",
                Some(&valid_grant),
                daemon_cache.join("sub").to_str().unwrap(),
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
        assert_eq!(
            validate(
                sock_str,
                None,
                "ws-1",
                Some(&valid_grant),
                dir.path().to_str().unwrap(),
                &LibraryLocation::Local
            ),
            Err(LibraryError::InvalidInput)
        );
    }
}
