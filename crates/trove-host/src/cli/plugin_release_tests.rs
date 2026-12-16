use super::*;
use serde_json::{Value, json};
use std::os::unix::fs::symlink;
use trove_management::{Error as ManagementError, PluginCapacity, PluginVersion};

const RELEASE: &str = "v2.0_1-test";

fn chmod(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

fn asset(dir: &Path, name: &str, bytes: &[u8], mode: u32) -> PathBuf {
    let path = dir.join(format!("{name}-{:x}", Sha256::digest(bytes)));
    fs::write(&path, bytes).unwrap();
    chmod(&path, mode);
    path
}

struct Fixture {
    root: tempfile::TempDir,
    dir: PathBuf,
    executable: PathBuf,
    declaration: PathBuf,
    worker: PathBuf,
    manifest: Value,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("versions").join(RELEASE);
        fs::create_dir_all(&dir).unwrap();
        chmod(dir.parent().unwrap(), 0o700);
        let executable = asset(&dir, "executable", b"fixture plugin", 0o500);
        let worker = asset(&dir, "remux_worker", b"fixture worker", 0o500);
        let rules = json!({
            "version": 1, "provider": "trove.fixture",
            "collection": {
                "page_scopes": [{"origin": "https://fixture.example", "include_subdomains": false}],
                "collector": {"capability": "cookies_v1", "parameters": {"root": "fixture.example", "names": ["sid"]}},
                "fields": [{
                    "id": "cookie", "source": {"kind": "cookie_header"}, "required": true,
                    "validation": {"kind": "cookie", "required": ["sid"], "allowed": ["sid"], "token_values": false}
                }]
            },
            "context": {
                "initial": {}, "guards": [],
                "replace": [{"path": ["cookie"], "value": {"kind": "field", "id": "cookie"}, "if_absent": false}]
            }
        });
        let declaration = asset(
            &dir,
            "browser_credentials",
            &serde_json::to_vec(&rules).unwrap(),
            0o400,
        );
        let manifest = json!({"plugins":[{
            "plugin_id": "trove.fixture", "artifact": "build-2", "env": {},
            "executable": executable, "browser_credentials": declaration,
            "companions": {"remux_worker": {
                "path": worker, "sha256": format!("{:x}", Sha256::digest(b"fixture worker"))
            }}
        }]});
        Self {
            root,
            dir,
            executable,
            declaration,
            worker,
            manifest,
        }
    }

    fn seal(&self) -> PathBuf {
        let path = self.dir.join("plugins.json");
        fs::write(&path, serde_json::to_vec(&self.manifest).unwrap()).unwrap();
        chmod(&path, 0o400);
        chmod(&self.dir, 0o500);
        path
    }

    fn load(&self) -> trove_management::Result<PluginInput> {
        load(&self.root.path().join("plugins.json"), RELEASE)
    }

    fn status(&self, checks: &mut StatusChecks) -> PluginVersions {
        let row = |artifact: &str, release: &str, state: &str, blocker: &str| PluginVersion {
            plugin_id: "trove.fixture".into(),
            artifact: artifact.into(),
            release: release.into(),
            state: state.into(),
            current: state == "resident",
            healthy: state == "resident",
            active: 0,
            pending: u64::from(blocker == "recovery"),
            oldest_ms: None,
            replicas: 0,
            blockers: vec![blocker.into()],
        };
        let mut report = PluginVersions {
            versions: vec![
                row("build-2", RELEASE, "stored", "recovery"),
                row("base", "", "stored", "in_use"),
                row("active", "active", "resident", "current"),
                row("stopping", "stopping", "exiting", "exiting"),
            ],
            capacity: PluginCapacity {
                limit: 10,
                resident: 1,
                exiting: 1,
                stored_only: 2,
                processes_per_update: 1,
                ..Default::default()
            },
            retired: String::new(),
        };
        checks.inspect(&self.root.path().join("plugins.json"), &mut report);
        report
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        chmod(&self.dir, 0o700);
    }
}

#[test]
fn loads_one_sealed_plugin_and_binds_its_declaration_and_worker() {
    let fixture = Fixture::new();
    fixture.seal();
    let (registration, declaration) = fixture.load().unwrap();
    assert_eq!(registration.plugin_id, "trove.fixture");
    assert_eq!(registration.artifact, "build-2");
    assert_eq!(declaration.unwrap().provider, registration.plugin_id);
    let Endpoint::Executable(executable) = registration.endpoint else {
        panic!("expected executable")
    };
    assert_eq!(executable.path, fixture.executable);
    assert_eq!(
        executable.env.get(std::ffi::OsStr::new(REMUX_WORKER_ENV)),
        Some(&fixture.worker.canonicalize().unwrap().into_os_string())
    );
}

#[test]
fn accepts_a_standalone_executable_without_optional_assets() {
    let mut fixture = Fixture::new();
    fs::remove_file(&fixture.worker).unwrap();
    fs::remove_file(&fixture.declaration).unwrap();
    let plugin = fixture.manifest["plugins"][0].as_object_mut().unwrap();
    plugin.remove("companions");
    plugin.remove("browser_credentials");
    fixture.seal();
    let (registration, declaration) = fixture.load().unwrap();
    assert!(declaration.is_none());
    let Endpoint::Executable(executable) = registration.endpoint else {
        panic!("expected executable")
    };
    assert!(executable.env.is_empty());
}

#[test]
fn status_rechecks_stored_files_without_touching_selection_pins_or_retirement() {
    let fixture = Fixture::new();
    let manifest = fixture.seal();
    let mut checks = StatusChecks::default();
    let before = fixture.status(&mut checks);
    assert_eq!(before.capacity.stored_only, 2);
    assert_eq!(before.versions[0].state, "stored");
    let unchanged = serde_json::to_value(&before.versions[1..]).unwrap();
    for path in [
        &manifest,
        &fixture.executable,
        &fixture.declaration,
        &fixture.worker,
    ] {
        let backup = fixture.root.path().join("backup");
        chmod(&fixture.dir, 0o700);
        fs::rename(path, &backup).unwrap();
        chmod(&fixture.dir, 0o500);
        assert!(matches!(fixture.load(), Err(ManagementError::NotFound)));
        let missing = fixture.status(&mut checks);
        let row = &missing.versions[0];
        assert_eq!(row.state, "missing");
        assert!(!row.healthy);
        assert_eq!(row.blockers, ["recovery", "unavailable"]);
        assert_eq!(row.pending, 1);
        assert_eq!(row.artifact, "build-2");
        assert_eq!(missing.capacity.stored_only, 1);
        assert_eq!(missing.capacity.exiting, 1);
        assert!(missing.retired.is_empty());
        assert_eq!(
            serde_json::to_value(&missing.versions[1..]).unwrap(),
            unchanged
        );
        chmod(&fixture.dir, 0o700);
        fs::rename(&backup, path).unwrap();
        chmod(&fixture.dir, 0o500);
        assert!(fixture.load().is_ok());
        assert_eq!(fixture.status(&mut checks).capacity.stored_only, 2);
    }
}

#[test]
fn status_detects_replaced_binaries_and_invalid_manifests_after_a_warm_check() {
    let fixture = Fixture::new();
    let manifest = fixture.seal();
    let mut checks = StatusChecks::default();
    for path in [
        &fixture.executable,
        &fixture.worker,
        &fixture.declaration,
        &manifest,
    ] {
        let original_status = fixture.status(&mut checks);
        assert_eq!(original_status.versions[0].state, "stored");
        assert_eq!(
            serde_json::to_value(fixture.status(&mut checks)).unwrap(),
            serde_json::to_value(original_status).unwrap()
        );
        let backup = fixture.root.path().join("backup");
        let original = fs::metadata(path).unwrap();
        chmod(&fixture.dir, 0o700);
        fs::rename(path, &backup).unwrap();
        fs::write(path, vec![0; original.len() as usize]).unwrap();
        chmod(path, original.mode() & 0o7777);
        chmod(&fixture.dir, 0o500);
        let damaged = fixture.status(&mut checks);
        assert_eq!(damaged.versions[0].state, "failed");
        assert_eq!(damaged.versions[0].blockers, ["recovery", "unavailable"]);
        assert_eq!(damaged.capacity.stored_only, 1);
        assert!(matches!(fixture.load(), Err(ManagementError::Invalid(_))));
        chmod(&fixture.dir, 0o700);
        fs::rename(&backup, path).unwrap();
        chmod(&fixture.dir, 0o500);
        assert!(fixture.load().is_ok());
    }
}

#[test]
fn status_rejects_a_different_binding_and_an_untrusted_asset_path() {
    let mut checks = StatusChecks::default();
    let mut fixture = Fixture::new();
    fixture.manifest["plugins"][0]["artifact"] = json!("other");
    fixture.seal();
    assert!(fixture.load().is_ok());
    assert_eq!(fixture.status(&mut checks).versions[0].state, "failed");

    let mut fixture = Fixture::new();
    let outside = fixture
        .root
        .path()
        .join(fixture.executable.file_name().unwrap());
    fixture.manifest["plugins"][0]["executable"] = json!(outside);
    fixture.seal();
    assert_eq!(fixture.status(&mut checks).versions[0].state, "failed");
}

#[test]
fn missing_release_directories_and_declared_files_are_not_found() {
    let root = tempfile::tempdir().unwrap();
    let base = root.path().join("plugins.json");
    assert!(matches!(
        load(&base, RELEASE),
        Err(ManagementError::NotFound)
    ));
    let versions = root.path().join("versions");
    fs::create_dir(&versions).unwrap();
    chmod(&versions, 0o700);
    assert!(matches!(
        load(&base, RELEASE),
        Err(ManagementError::NotFound)
    ));

    let fixture = Fixture::new();
    let manifest = fixture.seal();
    let mut checks = StatusChecks::default();
    let moved = fixture.dir.with_file_name("moved");
    fs::rename(&fixture.dir, &moved).unwrap();
    let missing = fixture.status(&mut checks);
    fs::rename(&moved, &fixture.dir).unwrap();
    assert_eq!(missing.versions[0].state, "missing");
    chmod(&manifest, 0o600);
    fs::write(&manifest, b"malformed").unwrap();
    chmod(&manifest, 0o400);
    assert!(matches!(fixture.load(), Err(ManagementError::Invalid(_))));
}

#[test]
fn rejects_invalid_release_names_before_accessing_the_filesystem() {
    for name in [
        "",
        ".hidden",
        "-test",
        "_test",
        "../test",
        "a/b",
        "a b",
        "é",
        &"a".repeat(97),
    ] {
        assert!(matches!(
            read(Path::new("unused"), name, None, verify_binary),
            Err(Error::Invalid("invalid plugin release name"))
        ));
    }
}

#[test]
fn rejects_unsealed_or_non_private_files_and_symlinks() {
    let fixture = Fixture::new();
    let manifest = fixture.seal();
    for (path, mode) in [
        (&manifest, 0o400),
        (&fixture.dir, 0o500),
        (&fixture.executable, 0o500),
        (&fixture.declaration, 0o400),
        (&fixture.worker, 0o500),
    ] {
        for unsafe_mode in [mode | 0o200, mode | 0o040] {
            chmod(path, unsafe_mode);
            assert!(matches!(fixture.load(), Err(ManagementError::Invalid(_))));
        }
        chmod(path, mode);
    }
    assert!(fixture.load().is_ok());
    for path in [
        &manifest,
        &fixture.executable,
        &fixture.declaration,
        &fixture.worker,
    ] {
        let outside = fixture.root.path().join("outside");
        chmod(&fixture.dir, 0o700);
        fs::rename(path, &outside).unwrap();
        symlink(&outside, path).unwrap();
        chmod(&fixture.dir, 0o500);
        assert!(matches!(fixture.load(), Err(ManagementError::Invalid(_))));
        chmod(&fixture.dir, 0o700);
        fs::remove_file(path).unwrap();
        fs::rename(&outside, path).unwrap();
    }
    chmod(&fixture.dir, 0o500);
    let moved = fixture.dir.with_file_name("moved");
    fs::rename(&fixture.dir, &moved).unwrap();
    symlink(&moved, &fixture.dir).unwrap();
    assert!(matches!(fixture.load(), Err(ManagementError::Invalid(_))));
}

#[test]
fn rejects_tampering_with_every_hashed_asset() {
    let fixture = Fixture::new();
    fixture.seal();
    let mut checks = StatusChecks::default();
    for path in [&fixture.executable, &fixture.declaration, &fixture.worker] {
        assert_eq!(fixture.status(&mut checks).versions[0].state, "stored");
        let original = fs::read(path).unwrap();
        let mode = path.metadata().unwrap().mode() & 0o7777;
        let replace = |bytes: &[u8]| {
            chmod(path, 0o600);
            fs::write(path, bytes).unwrap();
            chmod(path, mode);
        };
        // Whitespace changes the digest while preserving a valid declaration.
        replace(&[original.as_slice(), b" "].concat());
        assert_eq!(fixture.status(&mut checks).versions[0].state, "failed");
        assert!(matches!(fixture.load(), Err(ManagementError::Invalid(_))));
        replace(&original);
        assert!(fixture.load().is_ok());
    }
}

fn sealed_executor() -> (tempfile::TempDir, String, PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let bytes = b"fixture executor";
    let version = format!("{:x}", Sha256::digest(bytes));
    let dir = root.path().join("executors").join(&version);
    fs::create_dir_all(&dir).unwrap();
    chmod(dir.parent().unwrap(), 0o700);
    let binary = dir.join("trove-nas");
    fs::write(&binary, bytes).unwrap();
    chmod(&binary, 0o500);
    chmod(&dir, 0o500);
    (root, version, binary)
}

#[test]
fn executor_requires_a_single_sealed_binary_matching_the_directory_digest() {
    let (root, version, binary) = sealed_executor();
    let dir = binary.parent().unwrap();
    let executors = dir.parent().unwrap();
    let manifest = root.path().join("plugins.json");
    let load = || load_executor(&manifest, &version);
    assert_eq!(load().unwrap(), binary);
    assert!(load_executor(Path::new("plugins.json"), &version).is_err());
    for (path, expected, invalid) in [
        (executors, 0o700, 0o500),
        (dir, 0o500, 0o700),
        (binary.as_path(), 0o500, 0o400),
    ] {
        for mode in [invalid, expected | 0o040] {
            chmod(path, mode);
            assert!(load().is_err());
        }
        chmod(path, expected);
    }
    assert_eq!(load().unwrap(), binary);

    chmod(dir, 0o700);
    let extra = dir.join("extra");
    fs::write(&extra, b"extra").unwrap();
    chmod(dir, 0o500);
    assert!(load().is_err());
    chmod(dir, 0o700);
    fs::remove_file(extra).unwrap();
    chmod(dir, 0o500);
    assert!(load().is_ok());
    chmod(&binary, 0o700);
    fs::write(&binary, b"tampered").unwrap();
    chmod(&binary, 0o500);
    assert!(load().is_err());
    chmod(dir, 0o700);
}

#[test]
fn executor_rejects_symlinks_even_when_the_target_is_a_valid_release() {
    let (root, version, binary) = sealed_executor();
    let dir = binary.parent().unwrap();
    let manifest = root.path().join("plugins.json");
    for path in [dir.parent().unwrap(), dir, binary.as_path()] {
        let parent = path.parent().unwrap();
        let moved = parent.join("moved");
        let mode = fs::metadata(parent).unwrap().mode() & 0o7777;
        chmod(parent, 0o700);
        fs::rename(path, &moved).unwrap();
        symlink(&moved, path).unwrap();
        chmod(parent, mode);
        assert!(load_executor(&manifest, &version).is_err());
        chmod(parent, 0o700);
        fs::remove_file(path).unwrap();
        fs::rename(&moved, path).unwrap();
        chmod(parent, mode);
        assert_eq!(load_executor(&manifest, &version).unwrap(), binary);
    }
    chmod(dir, 0o700);
}

#[test]
fn rejects_foreign_paths_multiple_plugins_and_mismatched_bindings() {
    fn reject(change: impl FnOnce(&mut Fixture)) {
        let mut fixture = Fixture::new();
        change(&mut fixture);
        fixture.seal();
        assert!(matches!(fixture.load(), Err(ManagementError::Invalid(_))));
    }

    reject(|f| {
        let outside = asset(f.root.path(), "executable", b"fixture plugin", 0o500);
        fs::remove_file(&f.executable).unwrap();
        f.manifest["plugins"][0]["executable"] = json!(outside);
    });
    reject(|f| {
        let alias = f
            .dir
            .join("..")
            .join(RELEASE)
            .join(f.declaration.file_name().unwrap());
        f.manifest["plugins"][0]["browser_credentials"] = json!(alias);
    });
    reject(|f| f.manifest["plugins"][0]["plugin_id"] = json!("trove.other"));
    reject(|f| {
        f.manifest["plugins"][0]["companions"]["remux_worker"]["sha256"] = json!("0".repeat(64))
    });
    reject(|f| f.manifest["plugins"][0]["env"][REMUX_WORKER_ENV] = json!("/outside"));
    reject(|f| f.manifest["plugins"] = json!([]));
    reject(|f| {
        let entry = &f.manifest["plugins"][0];
        f.manifest["plugins"] = json!([entry, entry]);
    });
    reject(|f| {
        asset(&f.dir, "executable", b"other", 0o500);
    });
}
