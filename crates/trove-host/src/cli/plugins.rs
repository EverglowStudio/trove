//! Operator-owned startup configuration; registration and cleanup stay with Host.
use crate::{Error, Result};
use serde::{Deserialize, Deserializer, de};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::Read,
    path::{Path, PathBuf},
};
use weft_plugin_host::{Endpoint, Registration};

// These are the existing plugin SDK registry and browser declaration limits.
const MAX_PLUGINS: usize = 64;
const MAX_DECLARATION_BYTES: usize = 32 * 1024;
const MAX_ENVIRONMENT_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    plugins: Vec<Plugin>,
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
}

struct Prepared {
    registration: Registration,
    declaration: Option<Vec<u8>>,
}

pub struct Manifest(Vec<Prepared>);

impl Manifest {
    pub fn read(path: &Path, local_import: bool) -> Result<Self> {
        let bytes = read_file(path, trove_management::rpc::MAX_CONTROL_BYTES)?;
        Self::prepare(&bytes, MAX_PLUGINS - usize::from(local_import), false)
    }

    /// The NAS registers every configured provider on its single Management host.
    pub fn from_nas_bytes(bytes: &[u8]) -> Result<Self> {
        Self::prepare(bytes, MAX_PLUGINS, true)
    }

    fn prepare(bytes: &[u8], slots: usize, allow_local_import: bool) -> Result<Self> {
        let config: Config = serde_json::from_slice(bytes)
            .map_err(|_| Error::Invalid("invalid startup plugin manifest"))?;
        if config.plugins.len() > slots {
            return Err(Error::Invalid("startup plugin registry capacity exceeded"));
        }
        let mut ids = BTreeSet::new();
        let mut prepared = Vec::with_capacity(config.plugins.len());
        for plugin in config.plugins {
            if [&plugin.plugin_id, &plugin.artifact]
                .into_iter()
                .any(|value| {
                    value.is_empty() || value.len() > 256 || value.chars().any(char::is_control)
                })
            {
                return Err(Error::Invalid("invalid startup plugin identity"));
            }
            if !allow_local_import && plugin.plugin_id == weft_file_host::LOCAL_IMPORT_PLUGIN {
                return Err(Error::Invalid(
                    "local-import requires its dedicated daemon options",
                ));
            }
            if !ids.insert(plugin.plugin_id.clone()) {
                return Err(Error::Invalid("duplicate startup plugin"));
            }
            regular_file(&plugin.executable)?;
            if plugin.env.iter().any(|(key, value)| {
                key.is_empty() || key.contains(['=', '\0']) || value.contains('\0')
            }) || serde_json::to_vec(&plugin.env)
                .map_err(|_| Error::Invalid("invalid plugin environment"))?
                .len()
                > MAX_ENVIRONMENT_BYTES
            {
                return Err(Error::Invalid("invalid plugin environment"));
            }
            let declaration = plugin
                .browser_credentials
                .as_deref()
                .map(|path| read_file(path, MAX_DECLARATION_BYTES))
                .transpose()?;
            let mut registration =
                Registration::executable(plugin.plugin_id, plugin.artifact, plugin.executable);
            if let Endpoint::Executable(executable) = &mut registration.endpoint {
                executable.env = plugin
                    .env
                    .into_iter()
                    .map(|(key, value)| (key.into(), value.into()))
                    .collect();
            }
            prepared.push(Prepared {
                registration,
                declaration,
            });
        }
        Ok(Self(prepared))
    }

    pub async fn restore(self, management: &trove_management::Management) -> Result<()> {
        // Infer the original Declaration from register, without another DTO or
        // dependency. Strict Deserialize runs before any manifest provider starts;
        // Management still validates the declaration/provider/artifact binding.
        let prepared = self
            .0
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
            .collect::<Result<Vec<_>>>()?;
        for (registration, declaration) in prepared {
            management.register(registration, declaration).await?;
        }
        Ok(())
    }
}

fn regular_file(path: &Path) -> Result<()> {
    if !path.is_absolute() || !std::fs::metadata(path)?.is_file() {
        return Err(Error::Invalid("absolute regular startup file required"));
    }
    Ok(())
}

fn read_file(path: &Path, limit: usize) -> Result<Vec<u8>> {
    regular_file(path)?;
    let file = File::open(path)?;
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
}
