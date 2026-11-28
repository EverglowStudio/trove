#![cfg(unix)]
#![forbid(unsafe_code)]

#[path = "support/recovery_contracts.rs"]
mod recovery_contracts;

use sha2::{Digest, Sha256};
use std::{
    fs,
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    },
    path::PathBuf,
    process::Command,
    time::Duration,
};
use trove_host::{Config, TroveHost, product_runtime::FORMAT};
use weft_storage::sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Expr, Query},
};

struct Fixture {
    _temporary: tempfile::TempDir,
    instance: PathBuf,
    data: PathBuf,
    generation: String,
    generation_sha256: String,
    external_cas: Option<PathBuf>,
}
impl Fixture {
    fn new() -> Self {
        let temporary = tempfile::tempdir_in("/tmp").unwrap();
        let instance = temporary.path().canonicalize().unwrap();
        fs::set_permissions(&instance, fs::Permissions::from_mode(0o700)).unwrap();
        let generation = "c".repeat(32);
        let directory = instance.join("g").join(&generation);
        let data = directory.join("data");
        for path in [instance.join("g"), directory.clone(), data.clone()] {
            fs::create_dir(&path).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let binding = serde_json::to_vec(&serde_json::json!({
            "schema":"weft-product-generation-v1", "instance_id":"1234567890abcdef1234567890abcdef",
            "generation":generation, "format":FORMAT,
            "cas":{"kind":"internal","root":"library/cas"}, "source_gates":[],
        }))
        .unwrap();
        let generation_sha256 = format!("{:x}", Sha256::digest(&binding));
        fs::write(directory.join("generation.json"), binding).unwrap();
        fs::write(instance.join("writer.lock"), b"").unwrap();
        fs::write(
            instance.join("instance.json"),
            serde_json::to_vec(&serde_json::json!({
                "schema":"weft-product-instance-v2", "name":"dev", "role":"dev", "scope":"product",
                "instance_id":"1234567890abcdef1234567890abcdef", "target":format!("unix:{}", instance.join("s").display()),
            }))
            .unwrap(),
        )
        .unwrap();
        fs::write(
            instance.join("active.json"),
            serde_json::to_vec(&serde_json::json!({
                "schema":"weft-product-selection-v2", "artifact":"a".repeat(64), "format":FORMAT,
                "generation":generation, "generation_sha256":generation_sha256,
            }))
            .unwrap(),
        )
        .unwrap();
        Self {
            _temporary: temporary,
            instance,
            data,
            generation,
            generation_sha256,
            external_cas: None,
        }
    }
    fn external() -> Self {
        let mut fixture = Self::new();
        let legacy = fixture.instance.join("legacy");
        let cas = legacy.join("cas");
        fs::create_dir(&legacy).unwrap();
        fs::create_dir(&cas).unwrap();
        for name in ["objects", "manifests", "progress", "staging"] {
            fs::create_dir(cas.join(name)).unwrap();
        }
        let mut gates = Vec::new();
        for (role, name) in [
            ("file-store-migration", "migration.lock"),
            ("file-store-writers", "active-writers.lock"),
        ] {
            let path = legacy.join(name);
            fs::write(&path, format!("existing {role} gate")).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
            let metadata = fs::symlink_metadata(&path).unwrap();
            gates.push(serde_json::json!({"role":role,"path":path,"device":metadata.dev(),"inode":metadata.ino()}));
        }
        let bytes = serde_json::to_vec(&serde_json::json!({
            "schema":"weft-product-generation-v1", "instance_id":"1234567890abcdef1234567890abcdef",
            "generation":fixture.generation, "format":FORMAT,
            "cas":{"kind":"external","root":cas}, "source_gates":gates,
        }))
        .unwrap();
        fixture.generation_sha256 = format!("{:x}", Sha256::digest(&bytes));
        fs::write(
            fixture.data.parent().unwrap().join("generation.json"),
            bytes,
        )
        .unwrap();
        fs::write(
            fixture.instance.join("active.json"),
            serde_json::to_vec(&serde_json::json!({
                "schema":"weft-product-selection-v2", "artifact":"a".repeat(64), "format":FORMAT,
                "generation":fixture.generation, "generation_sha256":fixture.generation_sha256,
            }))
            .unwrap(),
        )
        .unwrap();
        fixture.external_cas = Some(cas);
        fixture
    }
    fn config(&self) -> Config {
        Config {
            files: weft_file_host::Config {
                data_root: self.data.join("library"),
                log_filter: "info".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 16 * 1024 * 1024,
                },
            },
            routes: None,
        }
    }
    async fn host(&self) -> std::sync::Arc<TroveHost> {
        match &self.external_cas {
            None => TroveHost::initialize(self.config()).await.unwrap(),
            Some(cas) => TroveHost::initialize_with_cas(self.config(), cas.clone())
                .await
                .unwrap(),
        }
    }
    fn source_guards(&self) -> Vec<fs::File> {
        self.external_cas.as_ref().map_or_else(Vec::new, |_| {
            ["migration.lock", "active-writers.lock"]
                .into_iter()
                .map(|name| {
                    let file = fs::OpenOptions::new()
                        .read(true)
                        .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
                        .open(self.instance.join("legacy").join(name))
                        .unwrap();
                    file.try_lock().unwrap();
                    file
                })
                .collect()
        })
    }
    async fn populated(&self) -> PathBuf {
        use weft_core::items::{ApplyItems, ItemContentKind, ItemFile, ItemMutation, ItemSpaceKey};
        let _sources = self.source_guards();
        let host = self.host().await;
        let input = self.instance.join("input");
        fs::write(&input, vec![77u8; 300_001]).unwrap();
        let manifest = host.files().files().import_file(&input).await.unwrap();
        let space = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "library".into(),
        };
        let result = host
            .files()
            .owner()
            .item_apply(ApplyItems {
                space: space.clone(),
                command_id: uuid::Uuid::now_v7().to_string(),
                expected_version: None,
                mutations: vec![ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "contract".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: manifest.hash.clone(),
                        size: manifest.size,
                        media_type: "application/octet-stream".into(),
                    }),
                }],
            })
            .await
            .unwrap();
        host.files()
            .owner()
            .item_mark_local_ready(space, result.created_items["file"].clone())
            .await
            .unwrap();
        let management = trove_management::ManagementStore::open(&host.files().platform())
            .await
            .unwrap();
        management
            .mutate(trove_management::api::Mutation {
                command_id: uuid::Uuid::now_v7().to_string(),
                record: Some(trove_management::api::Record {
                    value: Some(trove_management::api::record::Value::Source(
                        trove_management::api::Source {
                            id: uuid::Uuid::now_v7().to_string(),
                            workspace_id: "library".into(),
                            provider: "fixture".into(),
                            remote_id: "contract-source".into(),
                            entry_name: "contract.bin".into(),
                            execution_node_id: host.files().platform().identity().await.unwrap(),
                            label: "contract".into(),
                            enabled: true,
                            ..Default::default()
                        }
                        .into(),
                    )),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
        host.close().await.unwrap();
        host.close().await.unwrap();
        if let Some(cas) = &self.external_cas {
            assert!(!self.data.join("library/cas").exists());
            let reopened = TroveHost::open_with_cas(self.config(), cas.clone())
                .await
                .unwrap();
            let read = reopened
                .read_file(
                    "library".into(),
                    result.created_items["file"].clone(),
                    0,
                    256 * 1024,
                )
                .await
                .unwrap();
            assert_eq!(read.bytes, vec![77u8; 256 * 1024]);
            assert_eq!(read.hash, manifest.hash);
            reopened.close().await.unwrap();
        }
        self.external_cas
            .clone()
            .unwrap_or_else(|| self.data.join("library/cas"))
            .join("objects")
            .join(&manifest.hash[..2])
            .join(&manifest.hash[2..4])
            .join(&manifest.hash)
    }
    fn case(&self, name: &str) {
        let output = Command::new("python3")
            .args([
                "-B",
                "-c",
                PROTOCOL_CASE,
                env!("CARGO_BIN_EXE_trove-product-runtime"),
                name,
            ])
            .arg(&self.instance)
            .arg(FORMAT)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

fn generation_case(fixture: &Fixture, name: &str) {
    let output = Command::new("python3")
        .args([
            "-B",
            "-c",
            concat!(
                include_str!("../../../tools/uuid_v7.py"),
                "\n",
                include_str!("support/generation_process.py")
            ),
            env!("CARGO_BIN_EXE_trove-product-runtime"),
            name,
        ])
        .arg(&fixture.instance)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{name}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn actual_request_rejects_long_listener_paths_before_creating_instance_or_locks() {
    use trove_host::{
        Error,
        product_runtime::{Action, PROTOCOL, Request},
    };
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let parent = temporary.path().canonicalize().unwrap();
    let generation = "c".repeat(32);
    let bytes = |path: &std::path::Path| path.as_os_str().as_encoded_bytes().len();
    let facts = |path: &std::path::Path| {
        let metadata = fs::symlink_metadata(path).unwrap();
        (
            metadata.dev(),
            metadata.ino(),
            metadata.len(),
            metadata.mode(),
            metadata.mtime(),
            metadata.mtime_nsec(),
            metadata.ctime(),
            metadata.ctime_nsec(),
        )
    };
    let before = facts(&parent);
    // First only management exceeds the budget; then both library listeners;
    // finally control also exceeds it. UTF-8 catches character-count admission.
    for (length, component) in [(104usize, "x"), (106, "x"), (166, "x"), (104, "é")] {
        let tail = std::path::Path::new("g")
            .join(&generation)
            .join("data/library/management.sock");
        let padding = length
            .checked_sub(bytes(&parent.join(component).join(&tail)))
            .unwrap();
        let instance = parent.join(format!("{component}{}", "x".repeat(padding)));
        let data = instance.join("g").join(&generation).join("data");
        let management = data.join("library/management.sock");
        let platform = data.join("library/platform.sock");
        let control = instance.join("s");
        assert_eq!(bytes(&management), length);
        assert_eq!(bytes(&platform), length - 2);
        assert_eq!(bytes(&control), length - 62);
        if component == "é" {
            assert!(management.to_str().unwrap().chars().count() <= 103);
        }
        for action in [
            Action::Check,
            Action::Init,
            Action::Recover,
            Action::Run,
            Action::Health,
            Action::Drain,
        ] {
            let request = Request {
                protocol: PROTOCOL.into(),
                action,
                request_id: "1".repeat(32),
                instance_id: "2".repeat(32),
                session_id: if matches!(action, Action::Check | Action::Init | Action::Recover) {
                    "offline".into()
                } else {
                    "3".repeat(32)
                },
                artifact: "a".repeat(64),
                instance_root: instance.to_str().unwrap().into(),
                generation: generation.clone(),
                generation_sha256: "b".repeat(64),
                data_root: data.to_str().unwrap().into(),
                target: format!("unix:{}", control.display()),
                format: FORMAT.into(),
                // validate() checks shape only; it must not touch or take this FD.
                writer_lock_fd: matches!(
                    action,
                    Action::Check | Action::Init | Action::Run | Action::Recover
                )
                .then_some(3),
                source_lock_fds: Vec::new(),
            };
            assert!(matches!(
                request.validate(),
                Err(Error::Invalid("product socket path exceeds 103 bytes"))
            ));
            for absent in [
                &instance,
                &data,
                &data.join("library/library.sqlite"),
                &instance.join("writer.lock"),
                &data.join("library/host.lock"),
                &management,
                &platform,
                &control,
            ] {
                assert!(
                    matches!(fs::symlink_metadata(absent), Err(error) if error.kind() == std::io::ErrorKind::NotFound)
                );
            }
            assert_eq!(
                facts(&parent),
                before,
                "admission wrote to the parent directory"
            );
            assert_eq!(fs::read_dir(&parent).unwrap().count(), 0);
        }
    }
}

#[test]
fn strict_generation_tuple_candidate_init_and_no_v1_fallback() {
    generation_case(&Fixture::new(), "generation");
}

#[test]
fn existing_source_gate_guard_failures_leave_empty_generation_untouched() {
    generation_case(&Fixture::external(), "guards");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn external_cas_readonly_and_observer_death_retain_both_gates_until_close() {
    let fixture = Fixture::external();
    fixture.populated().await;
    generation_case(&fixture, "external");
}

#[test]
fn external_cas_start_failure_closes_before_releasing_source_descriptors() {
    generation_case(&Fixture::external(), "startup");
}

#[test]
fn empty_instance_is_checked_without_initialization_then_run_owns_and_drains() {
    Fixture::new().case("empty");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn current_real_library_check_preserves_database_wal_shm_and_referenced_cas() {
    let fixture = Fixture::new();
    fixture.populated().await;
    fixture.case("readonly");
    fixture.case("wal");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bad_current_format_references_and_cas_fail_without_repair() {
    let fixture = Fixture::new();
    let object = fixture.populated().await;
    let original = fs::read(&object).unwrap();
    fs::write(&object, vec![11u8; original.len()]).unwrap();
    fixture.case("invalid");
    fs::write(&object, original).unwrap();
    fixture.case("readonly");

    let root = fixture.data.join("library");
    let host = TroveHost::open(Config {
        files: weft_file_host::Config {
            data_root: root,
            log_filter: "info".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: Duration::from_secs(30),
                max_staging_bytes: 16 * 1024 * 1024,
            },
        },
        routes: None,
    })
    .await
    .unwrap();
    let update = Query::update()
        .table(Alias::new("trove_management_metadata"))
        .value(Alias::new("schema_version"), Expr::val(99))
        .to_owned();
    host.files()
        .platform()
        .connection()
        .execute(&update)
        .await
        .unwrap();
    host.close().await.unwrap();
    fixture.case("invalid");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn management_corrupt_receipt_and_record_index_are_rejected_read_only() {
    for (table, column, value) in [
        ("trove_management_record", "workspace", "wrong-workspace"),
        ("trove_management_receipt", "digest", "wrong-digest"),
    ] {
        let fixture = Fixture::new();
        fixture.populated().await;
        let path = fixture.data.join("library/library.sqlite");
        let url = url::Url::from_file_path(path).unwrap();
        let connection =
            weft_storage::sea_orm::Database::connect(format!("sqlite://{}?mode=rw", url.path()))
                .await
                .unwrap();
        let query = Query::update()
            .table(Alias::new(table))
            .value(Alias::new(column), Expr::val(value))
            .to_owned();
        connection.execute(&query).await.unwrap();
        connection.close().await.unwrap();
        fixture.case("invalid");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_run_and_drain_observers_do_not_own_cleanup_or_writer_lock() {
    use futures::FutureExt;
    use trove_host::product_runtime::{Action, PROTOCOL, Request, execute};
    let fixture = Fixture::new();
    fixture.populated().await;
    let writer = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(fixture.instance.join("writer.lock"))
        .unwrap();
    writer.try_lock().unwrap();
    let session = uuid::Uuid::now_v7().simple().to_string();
    fs::write(
        fixture.instance.join("session.json"),
        serde_json::to_vec(&serde_json::json!({
            "schema":"weft-product-session-v2", "id":session, "artifact":"a".repeat(64),
            "format":FORMAT, "generation":fixture.generation,
            "generation_sha256":fixture.generation_sha256, "state":"starting"
        }))
        .unwrap(),
    )
    .unwrap();
    let mut request = Request {
        protocol: PROTOCOL.into(),
        action: Action::Run,
        request_id: uuid::Uuid::now_v7().simple().to_string(),
        instance_id: "1234567890abcdef1234567890abcdef".into(),
        session_id: session,
        artifact: "a".repeat(64),
        instance_root: fixture.instance.to_str().unwrap().into(),
        generation: fixture.generation.clone(),
        generation_sha256: fixture.generation_sha256.clone(),
        data_root: fixture.data.to_str().unwrap().into(),
        target: format!("unix:{}", fixture.instance.join("s").display()),
        format: FORMAT.into(),
        writer_lock_fd: Some(writer.as_raw_fd()),
        source_lock_fds: Vec::new(),
    };
    let run = tokio::spawn(execute(request.clone(), Some(writer), Vec::new()));
    request.action = Action::Health;
    request.writer_lock_fd = None;
    tokio::time::timeout(Duration::from_secs(15), async {
        while execute(request.clone(), None, Vec::new()).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    run.abort();
    assert!(matches!(run.await, Err(error) if error.is_cancelled()));
    let probe = fs::File::open(fixture.instance.join("writer.lock")).unwrap();
    assert!(matches!(
        probe.try_lock(),
        Err(fs::TryLockError::WouldBlock)
    ));
    request.action = Action::Drain;
    let mut drain = Box::pin(execute(request, None, Vec::new()));
    // Poll exactly once to start the owned invocation, then abandon its observer.
    assert!(drain.as_mut().now_or_never().is_none());
    drop(drain);
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            match probe.try_lock() {
                Ok(()) => break,
                Err(fs::TryLockError::WouldBlock) => {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                Err(error) => panic!("writer lock: {error}"),
            }
        }
    })
    .await
    .unwrap();
    drop(probe);
    fixture.case("readonly");
}

#[test]
fn partial_library_and_request_identity_or_fd_mismatch_never_initialize() {
    let fixture = Fixture::new();
    fixture.case("identity");
    fs::create_dir(fixture.data.join("library")).unwrap();
    fixture.case("invalid");
}

#[test]
fn observer_process_death_retains_real_host_lock_until_typed_drain() {
    Fixture::new().case("observer");
}

#[test]
fn actual_listener_start_failure_closes_host_and_releases_writer_without_ack() {
    Fixture::new().case("startup_failure");
}

// The receipt must come from central before/after source capture and the actual
// build. Tests do not invent a successful product build or substitute a fixture.
#[test]
#[ignore = "requires two centrally built product bundles and their actual product runtime receipts"]
fn same_format_switch_uses_real_product_receipts() {
    let workspace = std::env::var_os("P22_WORKSPACE").expect("P22_WORKSPACE");
    let output = Command::new("python3")
        .args(["-B", "-c", SAME_FORMAT_SWITCH_CASE])
        .arg(workspace)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

const PROTOCOL_CASE: &str = concat!(
    include_str!("../../../tools/uuid_v7.py"),
    "\n",
    r#"
import fcntl, hashlib, json, os, pathlib, subprocess, sys, tempfile, time, uuid
binary, case, root, fmt = sys.argv[1:]
root = pathlib.Path(root)
# Keep native browser discovery inside the fixture, including observer children.
environment = {'PATH':os.defpath, 'LANG':'C.UTF-8',
               'TROVE_BROWSER_NATIVE_DIR':str(root/'browser-native')}
meta = json.loads((root/'instance.json').read_text())
selection = json.loads((root/'active.json').read_text())
data = root/'g'/selection['generation']/'data'
session = uuidv7().hex
artifact = 'a'*64

def request(action, **changes):
    value = {k:meta[k] for k in ('instance_id','target')}
    value.update({k:selection[k] for k in ('format','generation','generation_sha256')})
    value.update(protocol='weft-product-runtime-v2', action=action, request_id=uuidv7().hex,
                 instance_root=str(root), data_root=str(data), source_lock_fds=[],
                 session_id='offline' if action in ('check','init') else session, artifact=artifact, writer_lock_fd=None)
    value.update(changes)
    return value

def spawn(value, writer=None):
    with tempfile.TemporaryFile() as fd:
        value = dict(value, writer_lock_fd=writer.fileno() if writer else None)
        fd.write(json.dumps(value).encode()); fd.seek(0)
        return subprocess.Popen([binary, '--product-runtime-request-fd', str(fd.fileno())],
            pass_fds=(fd.fileno(),)+((writer.fileno(),) if writer else ()),
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            env=environment, start_new_session=True)

def invoke(value, writer=None, ok=True):
    process = spawn(value, writer)
    try:
        stdout, stderr = process.communicate(timeout=30)
        if not ok:
            assert process.returncode != 0 and not stdout, (stdout, stderr)
            return
        assert process.returncode == 0, stderr
        assert len(stdout) <= 65536
        reply = json.loads(stdout)
        assert all(reply.get(k) == v for k,v in value.items() if k not in ('writer_lock_fd','source_lock_fds')), reply
        assert reply['ok'] is True and reply['healthy'] is True
        if value['action'] in ('check','drain'):
            assert reply['closed'] is True and type(reply['pending']) is int and reply['pending'] == 0
        if value['action'] == 'check': assert reply['read_only'] is True
        if value['action'] == 'drain': assert reply['drained'] is True
        return reply
    finally:
        if process.poll() is None:
            process.kill(); process.wait()

def locked():
    writer = (root/'writer.lock').open('r+b')
    fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return writer

def busy():
    with (root/'writer.lock').open('r+b') as writer:
        try: fcntl.flock(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError: return True
        return False

def snapshot():
    result = {}
    for path in sorted(data.rglob('*')):
        name = str(path.relative_to(data))
        if path.is_file(): result[name] = hashlib.sha256(path.read_bytes()).hexdigest()
        elif path.is_dir(): result[name] = 'directory'
        else: result[name] = 'special'
    # Missing sidecars are facts too. In particular ro checks must not create SHM.
    for name in ('library.sqlite','library.sqlite-wal','library.sqlite-shm'):
        result.setdefault('library/'+name, 'absent')
    return result

def check(ok=True):
    before = snapshot()
    with locked() as writer: reply = invoke(request('check'), writer, ok=ok)
    assert snapshot() == before, 'read-only check changed DB/WAL/SHM/CAS/layout'
    if ok: assert reply['initialized'] == (data/'library').exists()

def start():
    (root/'session.json').write_text(json.dumps(dict(selection, schema='weft-product-session-v2', id=session, state='starting')))
    with locked() as writer: process = spawn(request('run'), writer)
    return process

def wait_health(process=None):
    end = time.monotonic()+15
    last_error = None
    while time.monotonic() < end:
        if process is not None and process.poll() is not None:
            stdout, stderr = process.communicate(timeout=30)
            raise AssertionError(f'real product run exited before health: status={process.returncode}, stdout={stdout!r}, stderr={stderr!r}')
        try: return invoke(request('health'))
        except AssertionError as error:
            last_error = error
            time.sleep(.03)
    raise AssertionError('real product health did not become available') from last_error

def wait_unlocked():
    end = time.monotonic()+15
    while busy() and time.monotonic() < end: time.sleep(.03)
    assert not busy(), 'owned close did not release writer'

if case == 'readonly': check()
elif case == 'invalid':
    check(False)
    (root/'session.json').write_text(json.dumps(dict(selection, schema='weft-product-session-v2', id=session, state='starting')))
    before = snapshot()
    with locked() as writer: invoke(request('run'), writer, ok=False)
    assert snapshot() == before
elif case == 'wal':
    for suffix in ('-wal','-journal'):
        path = data/'library'/('library.sqlite'+suffix)
        assert not path.exists() or path.stat().st_size == 0
        previous = path.read_bytes() if path.exists() else None
        path.write_bytes(b'uncheckpointed content is never ignored')
        check(False)
        if previous is None: path.unlink()
        else: path.write_bytes(previous)
    check()
elif case == 'identity':
    before = snapshot()
    with locked() as writer:
        for change in ({'format':'old-layout'}, {'instance_id':'f'*32}, {'target':'unix:/tmp/unrelated'}, {'protocol':'wrong'}):
            invoke(request('check', **change), writer, ok=False)
        invoke(request('check'), None, ok=False)
        with (root/'writer.lock').open('r+b') as other_description:
            invoke(request('check'), other_description, ok=False)
        assert busy(), 'rejecting another description released the original lock'
        with tempfile.TemporaryFile() as unrelated:
            fcntl.flock(unrelated, fcntl.LOCK_EX | fcntl.LOCK_NB)
            invoke(request('check'), unrelated, ok=False)
    with (root/'writer.lock').open('r+b') as unlocked:
        invoke(request('check'), unlocked, ok=False)
    assert snapshot() == before
elif case in ('empty','startup_failure'):
    check()
    assert list(data.iterdir()) == []
    if case == 'startup_failure': (root/'s').write_bytes(b'not a socket')
    process = start()
    try:
        if case == 'startup_failure':
            stdout, stderr = process.communicate(timeout=30)
            assert process.returncode != 0 and not stdout
            assert b'control target is not a socket' in stderr, stderr
            assert (root/'s').read_bytes() == b'not a socket'
        else:
            wait_health(process); assert busy()
            invoke(request('health', session_id='f'*32), ok=False)
            invoke(request('drain', artifact='b'*64), ok=False)
            invoke(request('drain', session_id='f'*32), ok=False)
            invoke(request('health')); assert busy()
            invoke(request('drain'))
            stdout, stderr = process.communicate(timeout=30)
            assert process.returncode == 0 and not stdout, stderr
            invoke(request('health'), ok=False)
        wait_unlocked(); check()
    finally:
        if process.poll() is None: process.terminate(); process.communicate(timeout=30)
elif case == 'observer':
    (root/'session.json').write_text(json.dumps(dict(selection, schema='weft-product-session-v2', id=session, state='starting')))
    observer_code = '''import fcntl,json,pathlib,subprocess,sys,tempfile
binary,root,raw=sys.argv[1:]; root=pathlib.Path(root); request=json.loads(raw)
with (root/'writer.lock').open('r+b') as writer, tempfile.TemporaryFile() as fd:
 fcntl.flock(writer,fcntl.LOCK_EX|fcntl.LOCK_NB)
 request['writer_lock_fd']=writer.fileno(); fd.write(json.dumps(request).encode()); fd.seek(0)
 process=subprocess.Popen([binary,'--product-runtime-request-fd',str(fd.fileno())],pass_fds=(fd.fileno(),writer.fileno()),stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
 print(process.pid,flush=True); process.wait()
'''
    observer = subprocess.Popen([sys.executable,'-B','-c',observer_code,binary,str(root),json.dumps(request('run'))], stdout=subprocess.PIPE, env=environment)
    assert observer.stdout.readline().strip().isdigit()
    try:
        wait_health(); assert busy()
        observer.kill(); observer.wait(timeout=10)
        assert busy(), 'observer death released the inherited host lock'
        invoke(request('health')); invoke(request('drain')); wait_unlocked(); check()
    finally:
        if observer.poll() is None: observer.terminate(); observer.wait(timeout=10)
        if busy(): invoke(request('drain'))
else: raise AssertionError(case)
"#
);

const SAME_FORMAT_SWITCH_CASE: &str = r#"
import hashlib,json,os,pathlib,subprocess,sys,tempfile,time
workspace = pathlib.Path(sys.argv[1]).resolve()
sys.path.insert(0, str(workspace/'tools'))
from product_runtime import Runtime

def artifact(runtime, prefix):
    bundle = pathlib.Path(os.environ[prefix+'_BUNDLE']).resolve()
    receipt = pathlib.Path(os.environ[prefix+'_RECEIPT']).resolve()
    digest = os.environ[prefix+'_SHA256']
    assert hashlib.sha256(receipt.read_bytes()).hexdigest() == digest
    assert json.loads(receipt.read_bytes())['scope'] == 'product'
    return runtime.pin(bundle, receipt, digest)['artifact']

with tempfile.TemporaryDirectory(prefix='p22-',dir='/tmp') as temporary:
    root = pathlib.Path(temporary)/'r'
    runtime = Runtime(root,timeout=30)
    previous = artifact(runtime,'P22_PREVIOUS')
    candidate = artifact(runtime,'P22_CANDIDATE')
    assert previous != candidate
    metadata = runtime.init_generation('dev','dev',previous)
    library = pathlib.Path(metadata['data_root'])/'library'
    for label, socket_path in (
        ('control', runtime.instance_path('dev')/'s'),
        ('management', library/'management.sock'),
        ('platform', library/'platform.sock'),
    ):
        assert len(os.fsencode(socket_path)) <= 103, f'{label} socket path exceeds 103 bytes'
    observer = subprocess.Popen([sys.executable,'-B',str(workspace/'tools/product_runtime.py'),'--root',str(root),'--timeout','30','run','--instance','dev'],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    try:
        end=time.monotonic()+30
        while time.monotonic()<end:
            try: runtime.health('dev'); break
            except Exception: time.sleep(.05)
        else: raise AssertionError('product runtime real product startup failed')
        observer.kill(); observer.communicate(timeout=10)
        runtime.health('dev')
        runtime.stop('dev')
        instance=runtime.instance_path('dev')
        selected=json.loads((instance/'active.json').read_bytes())
        data=instance/'g'/selected['generation']/'data'
        def hashes(): return {str(p.relative_to(data)):hashlib.sha256(p.read_bytes()).hexdigest() for p in data.rglob('*') if p.is_file()}
        before=hashes()
        assert runtime.switch('dev',candidate)['state']=='selected'
        assert hashes()==before
        assert runtime.status('dev')['artifact']==candidate
        after_selection=json.loads((instance/'active.json').read_bytes())
        assert after_selection==dict(selected,artifact=candidate)
        assert runtime.stop('dev')['state']=='stopped'
        assert hashes()==before
    finally:
        if observer.poll() is None: observer.terminate(); observer.communicate(timeout=30)
        runtime.stop('dev')
"#;

#[test]
fn product_runtime_format_requires_uuid7_management_schema() {
    assert_eq!(FORMAT, "trove-p22-v2-management8-uuid7");
}
