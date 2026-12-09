//! Private JSON configuration loader for `--browser-bridge <FILE>` in `trove-daemon`.
use crate::host_support::{Error, Result, peer, private_file};
use serde::Deserialize;
use std::{
    collections::HashSet,
    path::{Component, Path, PathBuf},
};
use trove_host::browser_capture::{
    Destination, NativeBridgeConfig, RemoteBridgePeer, paired_management_client,
};
use trove_management::api::{RouteChoice, route_choice};
use weft_core::peer::PeerScope;
use weft_storage::pairings::PairingRecord;

const DEFAULT_LOCAL_LABEL: &str = "Local";
const DEFAULT_LOCAL_MAX_FILE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
const DEFAULT_REMOTE_MAX_FILE_BYTES: u64 = 16 * 1024 * 1024 * 1024;
const MAX_REMOTES: usize = 16;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BridgeFileConfig {
    extension_origin: String,
    #[serde(default)]
    native_dir: Option<PathBuf>,
    #[serde(default)]
    browser_id: Option<String>,
    #[serde(default)]
    local_label: Option<String>,
    local_workspace_id: String,
    #[serde(default)]
    local_parent_item_id: Option<String>,
    #[serde(default)]
    local_max_file_bytes: Option<u64>,
    #[serde(default)]
    remotes: Vec<RemotePeerConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemotePeerConfig {
    node_id: String,
    label: String,
    workspace_id: String,
    #[serde(default)]
    parent_item_id: Option<String>,
    #[serde(default)]
    max_file_bytes: Option<u64>,
    #[serde(default)]
    has_scheduler: Option<bool>,
    #[serde(default)]
    default_route_mode: Option<String>,
    pair_file: PathBuf,
    management_token_file: PathBuf,
}

struct ValidatedRemote {
    node_id: String,
    label: String,
    workspace_id: String,
    parent_item_id: Option<String>,
    max_file_bytes: u64,
    has_scheduler: bool,
    default_route_mode: Option<String>,
    record: PairingRecord,
    management_token: String,
}

struct ValidatedBridge {
    native_dir: PathBuf,
    extension_origin: String,
    browser_id: Option<String>,
    local_label: String,
    local_destination: Destination,
    remotes: Vec<ValidatedRemote>,
    protected_files: Vec<PathBuf>,
}

/// Validated `--browser-bridge` inputs plus owned remote `weft_core::client::Client`
/// handles that must be closed after `NativeBridge::close()` and before `TroveHost::close()`.
pub(super) struct PreparedBridge {
    config: Option<NativeBridgeConfig>,
    clients: Vec<weft_core::client::Client>,
    pub(super) protected_files: Vec<PathBuf>,
}

impl PreparedBridge {
    pub(super) fn take_config(&mut self) -> Option<NativeBridgeConfig> {
        self.config.take()
    }

    pub(super) async fn close_clients(mut self) {
        self.config = None;
        for client in self.clients {
            client.close().await;
        }
    }
}

pub(super) async fn load(path: PathBuf) -> Result<PreparedBridge> {
    let validated = tokio::task::spawn_blocking(move || read_and_validate(&path)).await??;
    build_prepared(validated).await
}

async fn build_prepared(validated: ValidatedBridge) -> Result<PreparedBridge> {
    let mut clients: Vec<weft_core::client::Client> = Vec::with_capacity(validated.remotes.len());
    let mut remotes = Vec::with_capacity(validated.remotes.len());
    for remote in validated.remotes {
        let client = match peer::client(&remote.record) {
            Ok(client) => client,
            Err(error) => {
                drop(remotes);
                for opened in clients {
                    opened.close().await;
                }
                return Err(error);
            }
        };
        let rpc = match paired_management_client(&client, &remote.management_token) {
            Ok(rpc) => rpc,
            Err(_) => {
                drop(remotes);
                client.close().await;
                for opened in clients {
                    opened.close().await;
                }
                return Err(Error::Invalid(
                    "invalid browser bridge remote management authorization",
                ));
            }
        };
        clients.push(client);
        remotes.push(RemoteBridgePeer {
            node_id: remote.node_id,
            label: remote.label,
            workspace_id: remote.workspace_id,
            parent_item_id: remote.parent_item_id,
            max_file_bytes: remote.max_file_bytes,
            has_scheduler: remote.has_scheduler,
            default_route_mode: remote.default_route_mode,
            rpc,
        });
    }
    Ok(PreparedBridge {
        config: Some(NativeBridgeConfig {
            native_dir: validated.native_dir,
            extension_origin: validated.extension_origin,
            browser_id: validated.browser_id,
            local_label: validated.local_label,
            local_destination: validated.local_destination,
            remotes,
            poll_interval: None,
        }),
        clients,
        protected_files: validated.protected_files,
    })
}

fn read_and_validate(path: &Path) -> Result<ValidatedBridge> {
    let raw: BridgeFileConfig = private_file::json(path)?;
    validate_extension_origin(&raw.extension_origin)?;
    let native_dir = match raw.native_dir {
        Some(dir) => {
            validate_canonical_native_dir(&dir)?;
            dir
        }
        None => resolve_default_native_dir()?,
    };
    if let Some(ref browser_id) = raw.browser_id {
        validate_uuid(browser_id)?;
    }
    let local_label = raw
        .local_label
        .unwrap_or_else(|| DEFAULT_LOCAL_LABEL.to_owned());
    validate_label(&local_label)?;
    validate_workspace_id(&raw.local_workspace_id)?;
    if let Some(ref parent_id) = raw.local_parent_item_id {
        validate_item_id(parent_id)?;
    }
    let local_max_file_bytes = raw
        .local_max_file_bytes
        .unwrap_or(DEFAULT_LOCAL_MAX_FILE_BYTES);
    validate_max_file_bytes(local_max_file_bytes)?;
    if raw.remotes.len() > MAX_REMOTES {
        return Err(Error::Invalid(
            "browser bridge remote peer count exceeds maximum (16)",
        ));
    }

    // Validate all pure remote configuration fields before opening any peer or token files.
    let mut seen_nodes = HashSet::with_capacity(raw.remotes.len());
    for remote in &raw.remotes {
        validate_node_id(&remote.node_id)?;
        if !seen_nodes.insert(remote.node_id.as_str()) {
            return Err(Error::Invalid("duplicate browser bridge remote node_id"));
        }
        validate_label(&remote.label)?;
        validate_workspace_id(&remote.workspace_id)?;
        let scope = PeerScope {
            app_id: "trove".into(),
            workspace_id: remote.workspace_id.clone(),
        };
        scope
            .validate()
            .map_err(|_| Error::Invalid("invalid browser bridge remote peer scope"))?;
        if let Some(ref parent_id) = remote.parent_item_id {
            validate_item_id(parent_id)?;
        }
        let max_file_bytes = remote
            .max_file_bytes
            .unwrap_or(DEFAULT_REMOTE_MAX_FILE_BYTES);
        validate_max_file_bytes(max_file_bytes)?;
        if let Some(ref mode) = remote.default_route_mode {
            validate_route_mode(mode)?;
        }
    }

    let mut protected_files = vec![native_dir.clone()];
    let mut validated_remotes = Vec::with_capacity(raw.remotes.len());
    for remote in raw.remotes {
        let (record, mut peer_files) =
            peer::read_with_paths(&remote.pair_file, &remote.workspace_id)?;
        record.validate().map_err(|_| {
            Error::Invalid("invalid browser bridge remote peer identity, origin or credentials")
        })?;
        let management_token = private_file::text(&remote.management_token_file, 514, true)?;
        protected_files.push(remote.pair_file);
        protected_files.append(&mut peer_files);
        protected_files.push(remote.management_token_file);
        validated_remotes.push(ValidatedRemote {
            node_id: remote.node_id,
            label: remote.label,
            workspace_id: remote.workspace_id,
            parent_item_id: remote.parent_item_id,
            max_file_bytes: remote
                .max_file_bytes
                .unwrap_or(DEFAULT_REMOTE_MAX_FILE_BYTES),
            has_scheduler: remote.has_scheduler.unwrap_or(true),
            default_route_mode: remote.default_route_mode,
            record,
            management_token,
        });
    }

    Ok(ValidatedBridge {
        native_dir,
        extension_origin: raw.extension_origin,
        browser_id: raw.browser_id,
        local_label,
        local_destination: Destination {
            workspace_id: raw.local_workspace_id,
            parent_item_id: raw.local_parent_item_id,
            route: RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            },
            max_file_bytes: local_max_file_bytes,
        },
        remotes: validated_remotes,
        protected_files,
    })
}

fn validate_extension_origin(origin: &str) -> Result<()> {
    let id = origin
        .strip_prefix("chrome-extension://")
        .ok_or(Error::Invalid("invalid browser bridge extension_origin"))?;
    if id.len() != 32 || !id.bytes().all(|b| (b'a'..=b'p').contains(&b)) {
        return Err(Error::Invalid("invalid browser bridge extension_origin"));
    }
    Ok(())
}

fn resolve_default_native_dir() -> Result<PathBuf> {
    let dir = trove_browser_helper::native::default_directory()
        .map_err(|_| Error::Invalid("invalid default browser bridge native_dir"))?;
    if !dir.is_absolute()
        || dir
            .components()
            .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
    {
        return Err(Error::Invalid("invalid default browser bridge native_dir"));
    }
    match std::fs::symlink_metadata(&dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(Error::Invalid("invalid default browser bridge native_dir"));
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(Error::io("inspect browser bridge native_dir", error)),
    }
    Ok(dir)
}

fn validate_canonical_native_dir(path: &Path) -> Result<()> {
    if !path.is_absolute() {
        return Err(Error::Invalid("browser bridge native_dir must be absolute"));
    }
    let components: Vec<_> = path.components().collect();
    if components.len() < 2
        || components
            .iter()
            .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
    {
        return Err(Error::Invalid(
            "browser bridge native_dir must be a clean canonical path without ..",
        ));
    }
    let mut current = PathBuf::new();
    let mut last_existing = None;
    for component in components {
        match component {
            Component::RootDir => current.push(component.as_os_str()),
            Component::Normal(segment) => {
                current.push(segment);
                match std::fs::symlink_metadata(&current) {
                    Ok(meta) => {
                        if meta.file_type().is_symlink() {
                            return Err(Error::Invalid(
                                "browser bridge native_dir must not contain symlinks",
                            ));
                        }
                        if !meta.is_dir() {
                            return Err(Error::Invalid(
                                "browser bridge native_dir must be a directory",
                            ));
                        }
                        last_existing = Some(current.clone());
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
                    Err(error) => {
                        return Err(Error::io("inspect browser bridge native_dir", error));
                    }
                }
            }
            _ => {
                return Err(Error::Invalid(
                    "browser bridge native_dir must be a clean canonical path without ..",
                ));
            }
        }
    }
    if let Some(existing) = last_existing {
        let canonical = std::fs::canonicalize(&existing)
            .map_err(|error| Error::io("canonicalize browser bridge native_dir", error))?;
        if canonical != existing {
            return Err(Error::Invalid(
                "browser bridge native_dir must be canonical without symlinks",
            ));
        }
    }
    Ok(())
}

fn validate_uuid(value: &str) -> Result<()> {
    let parsed = uuid::Uuid::parse_str(value)
        .map_err(|_| Error::Invalid("invalid browser bridge browser_id UUID"))?;
    if parsed.hyphenated().to_string() != value {
        return Err(Error::Invalid("invalid browser bridge browser_id UUID"));
    }
    Ok(())
}

fn validate_label(value: &str) -> Result<()> {
    if value.is_empty() || value.len() > 128 || value.chars().any(char::is_control) {
        return Err(Error::Invalid("invalid browser bridge node label"));
    }
    Ok(())
}

fn validate_workspace_id(value: &str) -> Result<()> {
    if value.is_empty() || value.len() > 128 || value.chars().any(char::is_control) {
        return Err(Error::Invalid("invalid browser bridge workspace_id"));
    }
    Ok(())
}

fn validate_item_id(value: &str) -> Result<()> {
    if value.is_empty() || value.len() > 128 || value.chars().any(char::is_control) {
        return Err(Error::Invalid("invalid browser bridge parent_item_id"));
    }
    Ok(())
}

fn validate_node_id(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b))
    {
        return Err(Error::Invalid("invalid browser bridge remote node_id"));
    }
    Ok(())
}

fn validate_max_file_bytes(value: u64) -> Result<()> {
    if value == 0 || value > i64::MAX as u64 {
        return Err(Error::Invalid("invalid browser bridge max_file_bytes"));
    }
    Ok(())
}

fn validate_route_mode(value: &str) -> Result<()> {
    if value == "direct" {
        return Ok(());
    }
    if let Some(id) = value
        .strip_prefix("pool:")
        .or_else(|| value.strip_prefix("node:"))
        && !id.is_empty()
        && value.len() <= 128
        && !id.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Ok(());
    }
    Err(Error::Invalid("invalid browser bridge default_route_mode"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        io::Write,
        os::unix::fs::{OpenOptionsExt, PermissionsExt, symlink},
    };

    const VALID_ORIGIN: &str = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const REMOTE_WORKSPACE: &str = "nas-main";

    fn write_private(path: &Path, bytes: &[u8]) {
        fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)
            .unwrap()
            .write_all(bytes)
            .unwrap();
    }

    fn write_remote_credentials(root: &Path, url: &str) -> (PathBuf, PathBuf) {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])
            .unwrap()
            .cert;
        let cert_path = root.join("cert.pem");
        let bearer_path = root.join("bearer.token");
        let mgmt_path = root.join("mgmt.token");
        let pair_path = root.join("pair.json");
        write_private(&cert_path, cert.pem().as_bytes());
        write_private(&bearer_path, format!("{}\n", "a".repeat(32)).as_bytes());
        fs::set_permissions(&bearer_path, fs::Permissions::from_mode(0o400)).unwrap();
        write_private(&mgmt_path, format!("{}\n", "b".repeat(32)).as_bytes());
        fs::set_permissions(&mgmt_path, fs::Permissions::from_mode(0o400)).unwrap();
        let pair = serde_json::json!({
            "workspace_id": REMOTE_WORKSPACE,
            "pairing_id": "nas-lan",
            "base_url": url,
            "trusted_cert_file": cert_path,
            "token_file": bearer_path,
        });
        write_private(&pair_path, &serde_json::to_vec(&pair).unwrap());
        (pair_path, mgmt_path)
    }

    #[tokio::test]
    async fn valid_config_loads_defaults_and_remote_peer_without_network_contact() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let offline = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        offline.set_nonblocking(true).unwrap();

        // 1) Minimal local-only config exercises defaults.
        let minimal_path = root.join("minimal.json");
        write_private(
            &minimal_path,
            &serde_json::to_vec(&serde_json::json!({
                "extension_origin": VALID_ORIGIN,
                "local_workspace_id": "ws-local",
            }))
            .unwrap(),
        );
        let mut minimal = load(minimal_path).await.unwrap();
        let cfg = minimal.take_config().unwrap();
        assert!(minimal.protected_files.contains(&cfg.native_dir));
        assert_eq!(cfg.extension_origin, VALID_ORIGIN);
        assert!(cfg.browser_id.is_none());
        assert_eq!(cfg.local_label, "Local");
        assert_eq!(cfg.local_destination.workspace_id, "ws-local");
        assert_eq!(
            cfg.local_destination.max_file_bytes,
            DEFAULT_LOCAL_MAX_FILE_BYTES
        );
        assert!(cfg.remotes.is_empty());
        minimal.close_clients().await;

        // 2) Full config with canonical non-existent native_dir, explicit browser_id, and remote.
        let native_dir = root.join("future-native-dir");
        let browser_id = uuid::Uuid::now_v7().to_string();
        let (pair_file, mgmt_token_file) =
            write_remote_credentials(&root, &format!("https://{}", offline.local_addr().unwrap()));
        let full_path = root.join("full.json");
        write_private(
            &full_path,
            &serde_json::to_vec(&serde_json::json!({
                "extension_origin": VALID_ORIGIN,
                "native_dir": native_dir,
                "browser_id": browser_id,
                "local_label": "Studio Mac",
                "local_workspace_id": "ws-local",
                "local_parent_item_id": "folder-local-1",
                "local_max_file_bytes": 1024,
                "remotes": [{
                    "node_id": "nas-1",
                    "label": "Home NAS",
                    "workspace_id": REMOTE_WORKSPACE,
                    "parent_item_id": "folder-nas-1",
                    "default_route_mode": "pool:jp",
                    "pair_file": pair_file,
                    "management_token_file": mgmt_token_file,
                }],
            }))
            .unwrap(),
        );
        let mut prepared = load(full_path).await.unwrap();
        assert_eq!(prepared.protected_files.len(), 5);
        assert!(prepared.protected_files.contains(&native_dir));
        let cfg = prepared.take_config().unwrap();
        assert_eq!(cfg.native_dir, native_dir);
        assert_eq!(cfg.browser_id.as_deref(), Some(browser_id.as_str()));
        assert_eq!(cfg.local_label, "Studio Mac");
        assert_eq!(
            cfg.local_destination.parent_item_id.as_deref(),
            Some("folder-local-1")
        );
        assert_eq!(cfg.local_destination.max_file_bytes, 1024);
        assert_eq!(cfg.remotes.len(), 1);
        assert_eq!(cfg.remotes[0].node_id, "nas-1");
        assert_eq!(cfg.remotes[0].label, "Home NAS");
        assert_eq!(cfg.remotes[0].max_file_bytes, DEFAULT_REMOTE_MAX_FILE_BYTES);
        assert!(cfg.remotes[0].has_scheduler);
        assert_eq!(
            cfg.remotes[0].default_route_mode.as_deref(),
            Some("pool:jp")
        );
        drop(cfg);
        prepared.close_clients().await;
        assert_eq!(
            offline.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }

    #[tokio::test]
    async fn rejects_unknown_fields_bad_origin_bad_paths_and_invalid_route_modes() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let (pair_file, mgmt_token_file) = write_remote_credentials(&root, "https://localhost");

        let real_dir = root.join("real-native");
        fs::create_dir(&real_dir).unwrap();
        let sym_dir = root.join("sym-native");
        symlink(&real_dir, &sym_dir).unwrap();
        let regular_file = root.join("not-a-dir");
        write_private(&regular_file, b"file");

        let check_err = async |name: &str, value: serde_json::Value| -> Error {
            let path = root.join(format!("{name}.json"));
            write_private(&path, &serde_json::to_vec(&value).unwrap());
            match load(path).await {
                Ok(prepared) => {
                    prepared.close_clients().await;
                    panic!("expected error for case {name}");
                }
                Err(error) => error,
            }
        };

        // 1) Unknown top-level field rejected.
        assert!(matches!(
            check_err(
                "unknown-top",
                serde_json::json!({
                    "extension_origin": VALID_ORIGIN,
                    "local_workspace_id": "ws-local",
                    "extra_field": true,
                }),
            )
            .await,
            Error::Invalid("invalid role configuration JSON")
        ));

        // 2) Unknown remote field rejected.
        assert!(matches!(
            check_err(
                "unknown-remote",
                serde_json::json!({
                    "extension_origin": VALID_ORIGIN,
                    "local_workspace_id": "ws-local",
                    "remotes": [{
                        "node_id": "nas-1",
                        "label": "NAS",
                        "workspace_id": REMOTE_WORKSPACE,
                        "pair_file": pair_file,
                        "management_token_file": mgmt_token_file,
                        "bogus": 1,
                    }],
                }),
            )
            .await,
            Error::Invalid("invalid role configuration JSON")
        ));

        // 3) Bad extension_origin variants rejected.
        for (idx, bad_origin) in [
            "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/",
            "https://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "chrome-extension://short",
            "chrome-extension://zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
            "chrome-extension://AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        ]
        .into_iter()
        .enumerate()
        {
            assert!(matches!(
                check_err(
                    &format!("bad-origin-{idx}"),
                    serde_json::json!({
                        "extension_origin": bad_origin,
                        "local_workspace_id": "ws-local",
                    }),
                )
                .await,
                Error::Invalid("invalid browser bridge extension_origin")
            ));
        }

        // 4) Bad / symlinked native_dir paths rejected.
        for (idx, bad_path) in [
            PathBuf::from("relative/native"),
            root.join("real-native/../escaped"),
            sym_dir.clone(),
            sym_dir.join("child-not-created-yet"),
            regular_file.clone(),
            PathBuf::from("/"),
        ]
        .into_iter()
        .enumerate()
        {
            let err = check_err(
                &format!("bad-dir-{idx}"),
                serde_json::json!({
                    "extension_origin": VALID_ORIGIN,
                    "native_dir": bad_path,
                    "local_workspace_id": "ws-local",
                }),
            )
            .await;
            assert!(
                matches!(err, Error::Invalid(_)),
                "case bad-dir-{idx} expected Error::Invalid, got {err:?}"
            );
        }

        // 5) Invalid default_route_mode variants rejected.
        for (idx, bad_mode) in [
            "",
            "pool:",
            "node:",
            "proxy:jp",
            "direct ",
            "pool:has space",
            "node:bad\0id",
        ]
        .into_iter()
        .enumerate()
        {
            assert!(matches!(
                check_err(
                    &format!("bad-route-{idx}"),
                    serde_json::json!({
                        "extension_origin": VALID_ORIGIN,
                        "local_workspace_id": "ws-local",
                        "remotes": [{
                            "node_id": "nas-1",
                            "label": "NAS",
                            "workspace_id": REMOTE_WORKSPACE,
                            "default_route_mode": bad_mode,
                            "pair_file": pair_file,
                            "management_token_file": mgmt_token_file,
                        }],
                    }),
                )
                .await,
                Error::Invalid("invalid browser bridge default_route_mode")
            ));
        }

        // 6) Invalid browser_id and local_workspace_id rejected.
        assert!(matches!(
            check_err(
                "bad-browser-id",
                serde_json::json!({
                    "extension_origin": VALID_ORIGIN,
                    "browser_id": "not-a-uuid",
                    "local_workspace_id": "ws-local",
                }),
            )
            .await,
            Error::Invalid("invalid browser bridge browser_id UUID")
        ));
        for (idx, bad_ws) in ["", "bad\0ws", &"w".repeat(129)].into_iter().enumerate() {
            assert!(matches!(
                check_err(
                    &format!("bad-ws-{idx}"),
                    serde_json::json!({
                        "extension_origin": VALID_ORIGIN,
                        "local_workspace_id": bad_ws,
                    }),
                )
                .await,
                Error::Invalid("invalid browser bridge workspace_id")
            ));
        }

        // 7) >16 remotes rejected.
        let too_many: Vec<_> = (0..17)
            .map(|i| {
                serde_json::json!({
                    "node_id": format!("nas-{i}"),
                    "label": format!("NAS {i}"),
                    "workspace_id": REMOTE_WORKSPACE,
                    "pair_file": pair_file,
                    "management_token_file": mgmt_token_file,
                })
            })
            .collect();
        assert!(matches!(
            check_err(
                "too-many-remotes",
                serde_json::json!({
                    "extension_origin": VALID_ORIGIN,
                    "local_workspace_id": "ws-local",
                    "remotes": too_many,
                }),
            )
            .await,
            Error::Invalid("browser bridge remote peer count exceeds maximum (16)")
        ));

        // 8) Non-private permissions on bridge config JSON rejected.
        let world_readable = root.join("public.json");
        write_private(
            &world_readable,
            &serde_json::to_vec(&serde_json::json!({
                "extension_origin": VALID_ORIGIN,
                "local_workspace_id": "ws-local",
            }))
            .unwrap(),
        );
        fs::set_permissions(&world_readable, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(matches!(
            load(world_readable).await,
            Err(Error::Invalid(
                "a regular owner-only input file is required"
            ))
        ));
    }
}
