//! Operator-owned startup configuration; registration and cleanup stay with Host.
use crate::{Error, Result};
use nix::{fcntl::OFlag, unistd::AccessFlags};
use serde::{Deserialize, Deserializer, de};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, OpenOptions},
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Component, Path, PathBuf},
};
use subtle::ConstantTimeEq;
use weft_plugin_host::{Endpoint, Registration};

#[cfg(feature = "nas")]
#[path = "plugin_release.rs"]
pub(crate) mod release;

// These are the existing plugin SDK registry and browser declaration limits.
const MAX_PLUGINS: usize = 64;
const MAX_DECLARATION_BYTES: usize = 32 * 1024;
const MAX_ENVIRONMENT_BYTES: usize = 64 * 1024;

/// Managed environment variable injected for a verified companion remux worker.
pub const REMUX_WORKER_ENV: &str = "WEFT_MEDIA_REMUX_WORKER";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    plugins: Vec<Plugin>,
}

impl Config {
    fn decode(bytes: &[u8]) -> Result<Self> {
        serde_json::from_slice(bytes).map_err(|_| Error::Invalid("invalid startup plugin manifest"))
    }
}

// No Debug: environment values must never enter startup diagnostics.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Plugin {
    plugin_id: String,
    artifact: String,
    executable: PathBuf,
    #[serde(deserialize_with = "environment")]
    env: BTreeMap<String, String>,
    browser_credentials: Option<PathBuf>,
    #[serde(default)]
    companions: Option<Companions>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Companions {
    #[serde(default)]
    remux_worker: Option<CompanionExecutable>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CompanionExecutable {
    path: PathBuf,
    sha256: String,
}

impl Plugin {
    fn validate(&self) -> Result<()> {
        if [&self.plugin_id, &self.artifact].into_iter().any(|value| {
            value.is_empty() || value.len() > 256 || value.chars().any(char::is_control)
        }) {
            return Err(Error::Invalid("invalid startup plugin identity"));
        }
        if self.env.contains_key(REMUX_WORKER_ENV) {
            return Err(Error::Invalid(
                "managed companion environment variable is reserved",
            ));
        }
        if self
            .env
            .iter()
            .any(|(key, value)| key.is_empty() || key.contains(['=', '\0']) || value.contains('\0'))
            || serde_json::to_vec(&self.env)
                .map_err(|_| Error::Invalid("invalid plugin environment"))?
                .len()
                > MAX_ENVIRONMENT_BYTES
        {
            return Err(Error::Invalid("invalid plugin environment"));
        }
        Ok(())
    }

    fn into_registration(self, remux_worker: Option<PathBuf>) -> Registration {
        let mut registration =
            Registration::executable(self.plugin_id, self.artifact, self.executable);
        if let Endpoint::Executable(executable) = &mut registration.endpoint {
            executable.env = self
                .env
                .into_iter()
                .map(|(key, value)| (key.into(), value.into()))
                .collect();
            if let Some(worker_path) = remux_worker {
                executable
                    .env
                    .insert(REMUX_WORKER_ENV.into(), worker_path.into_os_string());
            }
        }
        registration
    }
}

struct Prepared {
    registration: Registration,
    declaration: Option<Vec<u8>>,
}

pub struct Manifest(Vec<Prepared>);

impl Manifest {
    pub fn read(path: &Path, local_import: bool) -> Result<Self> {
        let bytes = read_file(path, trove_management::rpc::MAX_CONTROL_BYTES)?;
        Self::prepare(
            &bytes,
            MAX_PLUGINS - usize::from(local_import),
            false,
            path.parent(),
        )
    }

    /// The NAS registers every configured provider on its single Management host.
    pub fn from_nas_bytes(bytes: &[u8]) -> Result<Self> {
        Self::prepare(bytes, MAX_PLUGINS, true, None)
    }

    /// Parse a NAS startup manifest anchored at its path for release-directory containment.
    pub fn from_nas_bytes_at(path: &Path, bytes: &[u8]) -> Result<Self> {
        Self::prepare(bytes, MAX_PLUGINS, true, path.parent())
    }

    fn prepare(
        bytes: &[u8],
        slots: usize,
        allow_local_import: bool,
        manifest_dir: Option<&Path>,
    ) -> Result<Self> {
        let config = Config::decode(bytes)?;
        if config.plugins.len() > slots {
            return Err(Error::Invalid("startup plugin registry capacity exceeded"));
        }
        let mut ids = BTreeSet::new();
        let mut prepared = Vec::with_capacity(config.plugins.len());
        for mut plugin in config.plugins {
            plugin.validate()?;
            if !allow_local_import && plugin.plugin_id == weft_file_host::LOCAL_IMPORT_PLUGIN {
                return Err(Error::Invalid(
                    "local-import requires its dedicated daemon options",
                ));
            }
            if !ids.insert(plugin.plugin_id.clone()) {
                return Err(Error::Invalid("duplicate startup plugin"));
            }
            regular_file(&plugin.executable)?;
            let remux_worker = match plugin.companions.take().and_then(|c| c.remux_worker) {
                Some(companion) => {
                    let (anchor_dir, release_root) = resolve_release_root(manifest_dir)?;
                    verify_contained_regular_file(
                        anchor_dir,
                        &release_root,
                        &plugin.executable,
                        "plugin executable escapes release directory",
                        "absolute regular startup file required",
                    )?;
                    Some(verify_companion_executable(
                        anchor_dir,
                        &release_root,
                        &companion,
                    )?)
                }
                None => None,
            };
            let declaration = plugin
                .browser_credentials
                .as_deref()
                .map(|path| read_file(path, MAX_DECLARATION_BYTES))
                .transpose()?;
            prepared.push(Prepared {
                registration: plugin.into_registration(remux_worker),
                declaration,
            });
        }
        Ok(Self(prepared))
    }

    fn into_inputs(self) -> Result<Vec<trove_management::PluginInput>> {
        self.0
            .into_iter()
            .map(|plugin| {
                let declaration = plugin
                    .declaration
                    .as_deref()
                    .map(serde_json::from_slice)
                    .transpose()
                    .map_err(|_| Error::Invalid("invalid startup browser declaration"))?;
                Ok((plugin.registration, declaration))
            })
            .collect()
    }

    pub async fn restore(self, management: &trove_management::Management) -> Result<()> {
        management.register_batch(self.into_inputs()?).await?;
        Ok(())
    }

    #[cfg(feature = "nas")]
    pub async fn restore_nas_versions(
        self,
        management: &trove_management::Management,
        path: PathBuf,
        plugins_file: PathBuf,
    ) -> Result<()> {
        let executor_anchor = plugins_file.clone();
        management
            .restore_nas_plugin_versions(
                path,
                self.into_inputs()?,
                move |name| release::load(&plugins_file, name),
                move |version: &str| release::load_executor(&executor_anchor, version),
            )
            .await?;
        Ok(())
    }

    /// Return transfer-worker endpoints for all plugins declared in this manifest.
    #[cfg(feature = "nas")]
    pub fn transfer_endpoints(
        &self,
    ) -> Vec<(String, String, crate::rolling::TransferPluginEndpoint)> {
        self.0
            .iter()
            .filter_map(|prepared| {
                let endpoint = registration_to_transfer_endpoint(&prepared.registration)?;
                Some((
                    prepared.registration.plugin_id.clone(),
                    prepared.registration.artifact.clone(),
                    endpoint,
                ))
            })
            .collect()
    }
}

#[cfg(feature = "nas")]
fn registration_to_transfer_endpoint(
    registration: &Registration,
) -> Option<crate::rolling::TransferPluginEndpoint> {
    match &registration.endpoint {
        Endpoint::Executable(exec) => {
            if exec.inherited_fd.is_some() {
                return None;
            }
            let args = exec
                .args
                .iter()
                .map(|a| a.to_str().map(str::to_owned))
                .collect::<Option<Vec<_>>>()?;
            let env = exec
                .env
                .iter()
                .map(|(k, v)| Some((k.to_str()?.to_owned(), v.to_str()?.to_owned())))
                .collect::<Option<BTreeMap<_, _>>>()?;
            Some(crate::rolling::TransferPluginEndpoint::Executable {
                path: exec.path.clone(),
                args,
                env,
                cwd: exec.cwd.clone(),
            })
        }
        Endpoint::DevelopmentSocket(socket_path) => {
            Some(crate::rolling::TransferPluginEndpoint::DevelopmentSocket {
                socket_path: socket_path.clone(),
            })
        }
    }
}

/// Load and verify a sealed NAS plugin release endpoint by release name.
#[cfg(feature = "nas")]
pub fn load_nas_release_transfer_endpoint(
    plugins_file: &Path,
    release_name: &str,
) -> trove_management::Result<(String, String, crate::rolling::TransferPluginEndpoint)> {
    let (registration, _) = release::load(plugins_file, release_name)?;
    let endpoint = registration_to_transfer_endpoint(&registration).ok_or(
        trove_management::Error::Invalid("plugin release endpoint is not transferable"),
    )?;
    Ok((registration.plugin_id, registration.artifact, endpoint))
}

/// Load and verify a sealed NAS executor release executable by its 64-char SHA-256 digest.
#[cfg(feature = "nas")]
pub fn load_nas_executor_binary(
    plugins_file: &Path,
    version: &str,
) -> trove_management::Result<PathBuf> {
    release::load_executor(plugins_file, version)
}

fn regular_file(path: &Path) -> Result<()> {
    if !path.is_absolute() || !std::fs::metadata(path)?.is_file() {
        return Err(Error::Invalid("absolute regular startup file required"));
    }
    Ok(())
}

fn resolve_release_root(manifest_dir: Option<&Path>) -> Result<(&Path, PathBuf)> {
    let dir = manifest_dir.ok_or(Error::Invalid(
        "companion executable requires an anchored manifest path",
    ))?;
    let canonical_manifest = std::fs::canonicalize(dir)?;
    if canonical_manifest.parent().is_none() {
        return Err(Error::Invalid(
            "plugin manifest must reside in an isolated release directory",
        ));
    }
    Ok((dir, canonical_manifest))
}

fn verify_contained_regular_file(
    manifest_dir: &Path,
    release_root: &Path,
    path: &Path,
    err_escape: &'static str,
    err_missing: &'static str,
) -> Result<(PathBuf, std::fs::Metadata)> {
    if !path.is_absolute()
        || path
            .components()
            .any(|component| matches!(component, Component::ParentDir | Component::CurDir))
    {
        return Err(Error::Invalid(err_escape));
    }
    let rel = path
        .strip_prefix(release_root)
        .or_else(|_| path.strip_prefix(manifest_dir))
        .map_err(|_| Error::Invalid(err_escape))?;
    let components: Vec<_> = rel.components().collect();
    if components.is_empty() {
        return Err(Error::Invalid(err_escape));
    }
    let mut current = release_root.to_path_buf();
    let mut leaf_meta = None;
    for (idx, component) in components.iter().enumerate() {
        let Component::Normal(segment) = component else {
            return Err(Error::Invalid(err_escape));
        };
        current.push(segment);
        let meta = std::fs::symlink_metadata(&current).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                Error::Invalid(err_missing)
            } else {
                Error::from(error)
            }
        })?;
        if meta.file_type().is_symlink() {
            return Err(Error::Invalid(err_escape));
        }
        if idx + 1 == components.len() {
            if !meta.is_file() {
                return Err(Error::Invalid(err_missing));
            }
            leaf_meta = Some(meta);
        } else if !meta.is_dir() {
            return Err(Error::Invalid(err_missing));
        }
    }
    let canonical = std::fs::canonicalize(&current).map_err(|_| Error::Invalid(err_missing))?;
    if canonical != current || !canonical.starts_with(release_root) || canonical == release_root {
        return Err(Error::Invalid(err_escape));
    }
    Ok((canonical, leaf_meta.ok_or(Error::Invalid(err_missing))?))
}

pub(crate) fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn sha256_file(file: &mut File) -> Result<String> {
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 16 * 1024];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn verify_companion_executable(
    manifest_dir: &Path,
    release_root: &Path,
    companion: &CompanionExecutable,
) -> Result<PathBuf> {
    if !is_sha256_hex(&companion.sha256) {
        return Err(Error::Invalid("invalid companion executable sha256"));
    }
    let (canonical, before) = verify_contained_regular_file(
        manifest_dir,
        release_root,
        &companion.path,
        "companion executable path escapes release directory",
        "companion executable missing or not a regular file",
    )?;
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags((OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK).bits())
        .open(&canonical)
        .map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                Error::Invalid("companion executable missing or not a regular file")
            } else {
                Error::from(error)
            }
        })?;
    let opened = file.metadata()?;
    if !opened.is_file()
        || before.dev() != opened.dev()
        || before.ino() != opened.ino()
        || opened.len() == 0
    {
        return Err(Error::Invalid(
            "companion executable missing or not a regular file",
        ));
    }
    if opened.permissions().mode() & 0o111 == 0
        || nix::unistd::access(&canonical, AccessFlags::X_OK).is_err()
    {
        return Err(Error::Invalid("companion executable is not executable"));
    }
    let digest = sha256_file(&mut file)?;
    let after = std::fs::symlink_metadata(&canonical)
        .map_err(|_| Error::Invalid("companion executable missing or not a regular file"))?;
    if after.file_type().is_symlink() || after.dev() != opened.dev() || after.ino() != opened.ino()
    {
        return Err(Error::Invalid("companion executable digest mismatch"));
    }
    if !bool::from(digest.as_bytes().ct_eq(companion.sha256.as_bytes())) {
        return Err(Error::Invalid("companion executable digest mismatch"));
    }
    Ok(canonical)
}

fn read_file(path: &Path, limit: usize) -> Result<Vec<u8>> {
    regular_file(path)?;
    read_bounded(File::open(path)?, limit)
}

fn read_bounded(file: File, limit: usize) -> Result<Vec<u8>> {
    if !file.metadata()?.is_file() {
        return Err(Error::Invalid("regular startup file required"));
    }
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.is_empty() || bytes.len() > limit {
        return Err(Error::Invalid("startup file empty or exceeds input limit"));
    }
    Ok(bytes)
}

fn environment<'de, D>(deserializer: D) -> std::result::Result<BTreeMap<String, String>, D::Error>
where
    D: Deserializer<'de>,
{
    struct Environment;
    impl<'de> de::Visitor<'de> for Environment {
        type Value = BTreeMap<String, String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a string environment map without duplicate keys")
        }

        fn visit_map<M>(self, mut map: M) -> std::result::Result<Self::Value, M::Error>
        where
            M: de::MapAccess<'de>,
        {
            let mut environment = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, String>()? {
                if environment.insert(key, value).is_some() {
                    return Err(de::Error::custom("duplicate plugin environment key"));
                }
            }
            Ok(environment)
        }
    }
    deserializer.deserialize_map(Environment)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    struct Fixture {
        root: tempfile::TempDir,
        entry: Value,
    }

    impl Fixture {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let executable = root.path().join("provider");
            std::fs::write(&executable, b"not executed by parsing tests").unwrap();
            let entry = json!({
                "plugin_id": "trove.fixture", "artifact": "fixture:fixed",
                "executable": executable, "env": {"TMPDIR": "/tmp"}
            });
            Self { root, entry }
        }

        fn read(&self, value: &Value, local_import: bool) -> Result<Manifest> {
            let path = self.root.path().join("plugins.json");
            std::fs::write(&path, serde_json::to_vec(value).unwrap()).unwrap();
            Manifest::read(&path, local_import)
        }
    }

    #[test]
    fn startup_plugins_preserve_registration_and_explicit_environment() {
        let fixture = Fixture::new();
        let manifest = fixture
            .read(&json!({"plugins": [fixture.entry.clone()]}), false)
            .unwrap();
        let plugin = manifest.0.into_iter().next().unwrap();
        assert_eq!(plugin.registration.plugin_id, "trove.fixture");
        assert_eq!(plugin.registration.artifact, "fixture:fixed");
        let Endpoint::Executable(executable) = plugin.registration.endpoint else {
            panic!("startup must use the original owned executable endpoint");
        };
        assert_eq!(executable.path, fixture.root.path().join("provider"));
        assert_eq!(
            executable.env,
            BTreeMap::from([("TMPDIR".into(), "/tmp".into())])
        );
        assert!(executable.args.is_empty());
        assert!(executable.cwd.is_none());
        assert!(executable.inherited_fd.is_none());
        assert!(plugin.declaration.is_none());
    }

    #[test]
    fn startup_plugins_reject_unknown_duplicate_and_invalid_fields() {
        let fixture = Fixture::new();
        assert!(
            fixture
                .read(&json!({"plugins": [], "unknown": true}), false)
                .is_err()
        );
        assert!(
            fixture
                .read(
                    &json!({"plugins": [fixture.entry.clone(), fixture.entry.clone()]}),
                    false
                )
                .is_err()
        );
        for (key, value) in [
            ("unknown", json!(true)),
            ("plugin_id", json!("")),
            ("artifact", json!("bad\nidentity")),
            ("executable", json!("relative-provider")),
            ("executable", json!(fixture.root.path())),
            ("executable", json!(fixture.root.path().join("missing"))),
            ("browser_credentials", json!("relative-rule.json")),
            ("env", json!({"": "value"})),
            ("env", json!({"BAD=KEY": "value"})),
            ("env", json!({"BAD\0KEY": "value"})),
            ("env", json!({"KEY": "bad\0value"})),
            ("env", json!({"KEY": 7})),
            ("env", json!({"KEY": "x".repeat(MAX_ENVIRONMENT_BYTES)})),
        ] {
            let mut entry = fixture.entry.clone();
            entry[key] = value;
            assert!(
                fixture.read(&json!({"plugins": [entry]}), false).is_err(),
                "{key}"
            );
        }
        let mut entry = fixture.entry.clone();
        entry.as_object_mut().unwrap().remove("env");
        assert!(fixture.read(&json!({"plugins": [entry]}), false).is_err());
        assert!(serde_json::from_str::<Plugin>(
            r#"{"plugin_id":"trove.fixture","artifact":"fixed","executable":"/provider","env":{"KEY":"one","KEY":"two"}}"#
        ).is_err());
    }

    #[test]
    fn startup_plugins_keep_registry_capacity_and_local_import_separate() {
        let fixture = Fixture::new();
        let entries: Vec<_> = (0..MAX_PLUGINS)
            .map(|index| {
                let mut entry = fixture.entry.clone();
                entry["plugin_id"] = json!(format!("trove.fixture{index}"));
                entry
            })
            .collect();
        assert!(fixture.read(&json!({"plugins": entries}), false).is_ok());
        assert!(fixture.read(&json!({"plugins": entries}), true).is_err());
        assert!(
            fixture
                .read(&json!({"plugins": &entries[..63]}), true)
                .is_ok()
        );
        let mut too_many = entries;
        let mut extra = fixture.entry.clone();
        extra["plugin_id"] = json!("trove.extra");
        too_many.push(extra);
        assert!(fixture.read(&json!({"plugins": too_many}), false).is_err());
        let mut local = fixture.entry.clone();
        local["plugin_id"] = json!(weft_file_host::LOCAL_IMPORT_PLUGIN);
        for enabled in [false, true] {
            assert!(
                fixture
                    .read(&json!({"plugins": [local.clone()]}), enabled)
                    .is_err()
            );
        }
    }

    #[test]
    fn startup_plugins_bound_config_and_declaration_files() {
        let fixture = Fixture::new();
        let path = fixture.root.path().join("oversized.json");
        std::fs::write(
            &path,
            vec![b' '; trove_management::rpc::MAX_CONTROL_BYTES + 1],
        )
        .unwrap();
        assert!(Manifest::read(&path, false).is_err());
        assert!(Manifest::read(fixture.root.path(), false).is_err());
        std::fs::write(&path, vec![b' '; MAX_DECLARATION_BYTES + 1]).unwrap();
        let mut entry = fixture.entry.clone();
        entry["browser_credentials"] = json!(path);
        assert!(fixture.read(&json!({"plugins": [entry]}), false).is_err());
    }

    fn write_worker(path: &Path, content: &[u8], mode: u32) -> String {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, content).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        format!("{:x}", Sha256::digest(content))
    }

    #[test]
    fn startup_plugins_verify_remux_worker_companion_and_inject_managed_env() {
        let fixture = Fixture::new();
        for (rel, mode) in [("remux_worker", 0o700), ("companions/remux_worker", 0o755)] {
            let worker = fixture.root.path().join(rel);
            let sha = write_worker(&worker, b"#!/bin/sh\nexit 0\n", mode);
            let mut entry = fixture.entry.clone();
            entry["companions"] = json!({
                "remux_worker": {"path": worker, "sha256": sha}
            });
            let manifest = fixture.read(&json!({"plugins": [entry]}), false).unwrap();
            let plugin = manifest.0.into_iter().next().unwrap();
            let Endpoint::Executable(executable) = plugin.registration.endpoint else {
                panic!("expected executable endpoint");
            };
            assert_eq!(
                executable.env.get(std::ffi::OsStr::new(REMUX_WORKER_ENV)),
                Some(&std::fs::canonicalize(&worker).unwrap().into_os_string()),
            );
            assert_eq!(
                executable.env.get(std::ffi::OsStr::new("TMPDIR")),
                Some(&std::ffi::OsString::from("/tmp")),
            );
        }

        // Optional / null companions deserialize cleanly without injecting the managed env.
        for companions in [json!(null), json!({}), json!({"remux_worker": null})] {
            let mut entry = fixture.entry.clone();
            entry["companions"] = companions;
            let manifest = fixture.read(&json!({"plugins": [entry]}), false).unwrap();
            let plugin = manifest.0.into_iter().next().unwrap();
            let Endpoint::Executable(executable) = plugin.registration.endpoint else {
                panic!("expected executable endpoint");
            };
            assert!(
                !executable
                    .env
                    .contains_key(std::ffi::OsStr::new(REMUX_WORKER_ENV))
            );
        }

        // Anchored NAS bytes API verifies companions; unanchored from_nas_bytes fails closed.
        let worker = fixture.root.path().join("nas_worker");
        let sha = write_worker(&worker, b"#!/bin/sh\necho nas\n", 0o700);
        let mut entry = fixture.entry.clone();
        entry["companions"] = json!({"remux_worker": {"path": worker, "sha256": sha}});
        let raw = serde_json::to_vec(&json!({"plugins": [entry]})).unwrap();
        let manifest_path = fixture.root.path().join("plugins.json");
        assert!(matches!(
            Manifest::from_nas_bytes(&raw),
            Err(Error::Invalid(
                "companion executable requires an anchored manifest path"
            ))
        ));
        let manifest = Manifest::from_nas_bytes_at(&manifest_path, &raw).unwrap();
        let plugin = manifest.0.into_iter().next().unwrap();
        let Endpoint::Executable(executable) = plugin.registration.endpoint else {
            panic!("expected executable endpoint");
        };
        assert_eq!(
            executable.env.get(std::ffi::OsStr::new(REMUX_WORKER_ENV)),
            Some(&std::fs::canonicalize(&worker).unwrap().into_os_string()),
        );
    }

    #[test]
    fn startup_plugins_reject_invalid_tampered_non_executable_and_escaped_companions() {
        let fixture = Fixture::new();
        let outside = tempfile::tempdir().unwrap();
        let outside_worker = outside.path().join("outside_worker");
        let outside_sha = write_worker(&outside_worker, b"#!/bin/sh\nexit 0\n", 0o700);

        let worker = fixture.root.path().join("worker");
        let sha = write_worker(&worker, b"#!/bin/sh\nexit 0\n", 0o700);

        let non_exec = fixture.root.path().join("non_exec_worker");
        let non_exec_sha = write_worker(&non_exec, b"#!/bin/sh\nexit 0\n", 0o600);

        let empty = fixture.root.path().join("empty_worker");
        let empty_sha = write_worker(&empty, b"", 0o700);

        let leaf_link_outside = fixture.root.path().join("link_outside");
        std::os::unix::fs::symlink(&outside_worker, &leaf_link_outside).unwrap();

        let leaf_link_inside = fixture.root.path().join("link_inside");
        std::os::unix::fs::symlink(&worker, &leaf_link_inside).unwrap();

        let dir_link_outside = fixture.root.path().join("dir_outside");
        std::os::unix::fs::symlink(outside.path(), &dir_link_outside).unwrap();

        let real_sub = fixture.root.path().join("real_sub");
        let sub_worker = real_sub.join("worker");
        let sub_sha = write_worker(&sub_worker, b"#!/bin/sh\nexit 0\n", 0o700);
        let dir_link_inside = fixture.root.path().join("dir_inside");
        std::os::unix::fs::symlink(&real_sub, &dir_link_inside).unwrap();

        let dir_link_to_root = fixture.root.path().join("loop_to_root");
        std::os::unix::fs::symlink(fixture.root.path(), &dir_link_to_root).unwrap();

        let traversal = fixture
            .root
            .path()
            .join("real_sub")
            .join("..")
            .join("worker");

        let cases: &[(&str, Value, &str)] = &[
            (
                "unknown companion key",
                json!({"other": {"path": worker, "sha256": sha}}),
                "invalid startup plugin manifest",
            ),
            (
                "unknown remux_worker field",
                json!({"remux_worker": {"path": worker, "sha256": sha, "extra": 1}}),
                "invalid startup plugin manifest",
            ),
            (
                "missing sha256",
                json!({"remux_worker": {"path": worker}}),
                "invalid startup plugin manifest",
            ),
            (
                "uppercase sha256",
                json!({"remux_worker": {"path": worker, "sha256": sha.to_uppercase()}}),
                "invalid companion executable sha256",
            ),
            (
                "short sha256",
                json!({"remux_worker": {"path": worker, "sha256": "abcd"}}),
                "invalid companion executable sha256",
            ),
            (
                "relative path",
                json!({"remux_worker": {"path": "worker", "sha256": sha}}),
                "companion executable path escapes release directory",
            ),
            (
                "parent dir traversal",
                json!({"remux_worker": {"path": traversal, "sha256": sha}}),
                "companion executable path escapes release directory",
            ),
            (
                "outside release dir",
                json!({"remux_worker": {"path": outside_worker, "sha256": outside_sha}}),
                "companion executable path escapes release directory",
            ),
            (
                "leaf symlink outside",
                json!({"remux_worker": {"path": leaf_link_outside, "sha256": outside_sha}}),
                "companion executable path escapes release directory",
            ),
            (
                "leaf symlink inside",
                json!({"remux_worker": {"path": leaf_link_inside, "sha256": sha}}),
                "companion executable path escapes release directory",
            ),
            (
                "dir symlink outside",
                json!({"remux_worker": {"path": dir_link_outside.join("outside_worker"), "sha256": outside_sha}}),
                "companion executable path escapes release directory",
            ),
            (
                "dir symlink inside",
                json!({"remux_worker": {"path": dir_link_inside.join("worker"), "sha256": sub_sha}}),
                "companion executable path escapes release directory",
            ),
            (
                "dir symlink pointing back to release root",
                json!({"remux_worker": {"path": dir_link_to_root.join("worker"), "sha256": sha}}),
                "companion executable path escapes release directory",
            ),
            (
                "missing file",
                json!({"remux_worker": {"path": fixture.root.path().join("missing"), "sha256": sha}}),
                "companion executable missing or not a regular file",
            ),
            (
                "directory path",
                json!({"remux_worker": {"path": real_sub, "sha256": sha}}),
                "companion executable missing or not a regular file",
            ),
            (
                "empty file",
                json!({"remux_worker": {"path": empty, "sha256": empty_sha}}),
                "companion executable missing or not a regular file",
            ),
            (
                "non-executable file",
                json!({"remux_worker": {"path": non_exec, "sha256": non_exec_sha}}),
                "companion executable is not executable",
            ),
            (
                "digest mismatch",
                json!({"remux_worker": {"path": worker, "sha256": "0".repeat(64)}}),
                "companion executable digest mismatch",
            ),
        ];
        for (label, companions, expected) in cases {
            let mut entry = fixture.entry.clone();
            entry["companions"] = companions.clone();
            let err = fixture
                .read(&json!({"plugins": [entry]}), false)
                .err()
                .unwrap_or_else(|| panic!("{label}: expected failure"));
            assert!(
                matches!(err, Error::Invalid(msg) if msg == *expected),
                "{label}: got {err:?}, expected {expected}"
            );
        }

        // User env must never override or spoof WEFT_MEDIA_REMUX_WORKER.
        for companions in [
            None,
            Some(json!({"remux_worker": {"path": worker, "sha256": sha}})),
        ] {
            let mut entry = fixture.entry.clone();
            entry["env"] = json!({REMUX_WORKER_ENV: "/tmp/unmanaged"});
            if let Some(value) = companions {
                entry["companions"] = value;
            }
            let err = fixture
                .read(&json!({"plugins": [entry]}), false)
                .err()
                .unwrap();
            assert!(matches!(
                err,
                Error::Invalid("managed companion environment variable is reserved")
            ));
        }

        // Release B manifest pointing to Release A's provider + worker must be rejected,
        // while a legacy companion-free manifest pointing to an external provider stays valid.
        let release_a = tempfile::tempdir().unwrap();
        let a_provider = release_a.path().join("provider");
        std::fs::write(&a_provider, b"#!/bin/sh\nexit 0\n").unwrap();
        let a_worker = release_a.path().join("worker");
        let a_sha = write_worker(&a_worker, b"#!/bin/sh\necho a\n", 0o700);
        let legacy_entry = json!({
            "plugin_id": "trove.external",
            "artifact": "external:fixed",
            "executable": a_provider,
            "env": {},
        });
        assert!(
            fixture
                .read(&json!({"plugins": [legacy_entry.clone()]}), false)
                .is_ok()
        );
        let mut cross_release = legacy_entry;
        cross_release["companions"] = json!({"remux_worker": {"path": a_worker, "sha256": a_sha}});
        let err = fixture
            .read(&json!({"plugins": [cross_release]}), false)
            .err()
            .unwrap();
        assert!(matches!(
            err,
            Error::Invalid("plugin executable escapes release directory")
        ));

        // Provider executable traversing a symlink back to release root is also rejected with companions.
        let mut sym_exec = fixture.entry.clone();
        sym_exec["executable"] = json!(dir_link_to_root.join("provider"));
        sym_exec["companions"] = json!({"remux_worker": {"path": worker, "sha256": sha}});
        let err = fixture
            .read(&json!({"plugins": [sym_exec]}), false)
            .err()
            .unwrap();
        assert!(matches!(
            err,
            Error::Invalid("plugin executable escapes release directory")
        ));
    }
}
