//! Real PostgreSQL owner and Connect requests; providers run in separate SDK processes.
use super::{NasHost, support};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    process::Command,
};
use trove_management::{
    api::{self, record},
    rpc,
};
use weft_plugin_sdk::*;

struct Fixture {
    id: String,
    artifact: String,
    root: std::path::PathBuf,
}

fn target(name: &str) -> Target {
    let directory = name.starts_with("long");
    Target {
        id: name.into(),
        display_name: name.into(),
        directory,
        version: "stable".into(),
        size: (!directory).then_some(2),
        ..Default::default()
    }
}

impl Plugin for Fixture {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: self.id.clone(),
            artifact: self.artifact.clone(),
            capabilities: if self.artifact == "broken" {
                vec!["discover".into()]
            } else {
                vec!["discover".into(), "read".into()]
            },
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        let entry = target(&request.target);
        let frame = move |sequence, targets, cursor: Vec<u8>| DiscoveryFrame {
            invocation: Some(call.invocation.clone()).into(),
            sequence,
            entry: Some(entry.clone()).into(),
            r#final: cursor.is_empty(),
            cursor,
            targets,
            ..Default::default()
        };
        if request.describe_only {
            if request.target.starts_with("long") {
                fs::File::create_new(self.root.join(format!("{}.resolved", request.target)))
                    .expect("no root rescan");
            }
            return Ok(Box::pin(futures::stream::iter([Ok(frame(
                1,
                vec![],
                vec![],
            ))])));
        }
        let root = self.root.clone();
        let artifact = self.artifact.clone();
        Ok(Box::pin(async_stream::try_stream! {
            let mut sequence = 1;
            if request.cursor.is_empty() {
                fs::File::create_new(root.join(format!("{}.first",request.target))).expect("no first-page rescan");
                yield frame(sequence,vec![target(&format!("{}-a", &request.target[4..]))],b"more".to_vec());
                sequence+=1;
                let mut gate=UnixStream::connect(root.join("gate")).await.unwrap();
                gate.write_all(artifact.as_bytes()).await.unwrap();
                tokio::select!{
                    _=call.cancelled.cancelled()=>return,
                    value=gate.read_u8()=>match value.unwrap() { b'x'=>std::process::exit(42),b'r'=>(),_=>panic!("invalid release signal") },
                }
            } else {
                assert_eq!(request.cursor,b"more");
            }
            yield frame(sequence,vec![target(&format!("{}-b", &request.target[4..]))],vec![]);
        }))
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        assert_eq!(request.offset, 0);
        let name = &request.target.id;
        let receipt = self.root.join(format!("{name}.read"));
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(receipt)
            .expect("no repeated read");
        std::io::Write::write_all(&mut file, self.artifact.as_bytes()).unwrap();
        let data = self.artifact.as_bytes().to_vec();
        Ok(Box::pin(futures::stream::iter([
            Ok(ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: 1,
                data,
                ..Default::default()
            }),
            Ok(ReadFrame {
                invocation: Some(call.invocation).into(),
                sequence: 2,
                offset: 2,
                complete: true,
                ..Default::default()
            }),
        ])))
    }
}

#[tokio::test]
#[ignore = "SDK subprocess launched by the rollout contract"]
async fn provider() {
    let fixture = Fixture {
        id: std::env::var("FIXTURE_ID").unwrap(),
        artifact: std::env::var("FIXTURE_ARTIFACT").unwrap(),
        root: std::env::var_os("FIXTURE_ROOT").unwrap().into(),
    };
    let listener = UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap()).unwrap();
    Server::new(fixture)
        .unwrap()
        .serve(listener, CancellationToken::new())
        .await
        .unwrap();
}

fn seal(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

fn fixture(root: &Path, dir: &Path, id: &str, version: &str) -> Value {
    let script = format!(
        "#!/bin/sh\n# {id} {version}\nexec '{}' --exact rollout::provider --ignored --nocapture\n",
        std::env::current_exe()
            .unwrap()
            .to_str()
            .unwrap()
            .replace('\'', "'\\''")
    );
    let path = dir.join(format!(
        "executable-{:x}",
        Sha256::digest(script.as_bytes())
    ));
    support::write(&path, script.as_bytes());
    seal(&path, 0o500);
    json!({"plugin_id":id,"artifact":version,"executable":path,
        "env":{"FIXTURE_ID":id,"FIXTURE_ARTIFACT":version,"FIXTURE_ROOT":root}})
}

fn stage(root: &Path, release: &str, version: &str) {
    let dir = root.join("plugins/versions").join(release);
    fs::create_dir(&dir).unwrap();
    let plugin = fixture(root, &dir, "alpha", version);
    let manifest = dir.join("plugins.json");
    support::write(
        &manifest,
        json!({"plugins":[plugin]}).to_string().as_bytes(),
    );
    seal(&manifest, 0o400);
    seal(&dir, 0o500);
}

fn stage_executor(dir: &Path, valid: bool) -> String {
    let root = dir.join("executors");
    fs::create_dir_all(&root).unwrap();
    seal(&root, 0o700);
    let mut hash = Sha256::new();
    let source = env!("CARGO_BIN_EXE_trove-nas");
    if valid {
        std::io::copy(&mut fs::File::open(source).unwrap(), &mut hash).unwrap();
    }
    let version = if valid {
        format!("{:x}", hash.finalize())
    } else {
        "0".repeat(64)
    };
    let dest = root.join(&version);
    fs::create_dir(&dest).unwrap();
    let path = dest.join("trove-nas");
    if valid {
        fs::copy(source, &path).unwrap();
    } else {
        fs::write(&path, b"tampered").unwrap();
    }
    seal(&path, 0o500);
    seal(&dest, 0o500);
    version
}

fn worker<'a>(report: &'a Value, version: &str) -> &'a Value {
    report["versions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["version"] == version)
        .unwrap()
}

async fn cli(config: &Path, args: &[&str], success: bool) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_trove-nas"))
        .arg("--config")
        .arg(config)
        .arg("rollout")
        .args(args)
        .kill_on_drop(true)
        .output()
        .await
        .unwrap();
    assert_eq!(
        output.status.success(),
        success,
        "{args:?} {}",
        String::from_utf8_lossy(&output.stderr)
    );
    if success {
        serde_json::from_slice(&output.stdout).unwrap()
    } else {
        Value::Null
    }
}

async fn submit(
    client: &rpc::UnixClient,
    node: &str,
    provider: &str,
    name: &str,
    start: bool,
) -> api::Submit {
    let source_id = support::id();
    client
        .mutate(api::Mutation {
            command_id: support::id(),
            record: Some(api::Record {
                value: Some(record::Value::Source(
                    api::Source {
                        id: source_id.clone(),
                        workspace_id: support::space().workspace_id,
                        provider: provider.into(),
                        execution_node_id: node.into(),
                        remote_id: name.into(),
                        entry_name: name.into(),
                        label: "fixture".into(),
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
    let job = api::Submit {
        command_id: support::id(),
        source_id,
        max_file_bytes: 1024,
        start: Some(start),
        ..Default::default()
    };
    client.submit_job(job.clone()).await.unwrap();
    job
}

fn key(job: &api::Submit) -> api::JobKey {
    api::JobKey {
        command_id: job.command_id.clone(),
        ..Default::default()
    }
}

async fn completed(client: &rpc::UnixClient, job: &api::Submit, files: u64, attempt: u64) {
    let result = client.wait_job(key(job)).await.unwrap().into_owned();
    assert_eq!(result.state, "completed", "{result:?}");
    assert_eq!(result.attempt, Some(attempt));
    assert_eq!(result.published_files, files);
    let mappings = client
        .list_mappings(api::MappingPage {
            command_id: job.command_id.clone(),
            limit: 16,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let ids = mappings
        .mappings
        .iter()
        .filter(|m| !m.directory)
        .map(|m| &m.item_id)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(ids.len() as u64, files);
}

async fn gate(listener: &UnixListener, expected: &str) -> UnixStream {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut bytes = [0; 2];
    stream.read_exact(&mut bytes).await.unwrap();
    assert_eq!(bytes, expected.as_bytes());
    stream
}

fn version<'a>(report: &'a Value, id: &str, artifact: &str) -> &'a Value {
    report["versions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["plugin_id"] == id && v["artifact"] == artifact)
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "run only with tools/nas/rollout_check.py --ephemeral"]
async fn continuous_deployment() {
    tokio::time::timeout(Duration::from_secs(190), exercise())
        .await
        .expect("NAS rollout timed out");
}

async fn exercise() {
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let root = temporary.path();
    let mut input = support::input(root);
    let url = fs::read_to_string(&input.config.database_url_file).unwrap();
    assert!(url.starts_with("postgres://postgres@127.0.0.1:") && url.contains("/quality_"));
    let events = UnixListener::bind(root.join("gate")).unwrap();
    let dir = root.join("plugins");
    fs::create_dir_all(dir.join("versions")).unwrap();
    seal(&dir, 0o700);
    seal(&dir.join("versions"), 0o700);
    let path = dir.join("plugins.json");
    let base = json!({"plugins":[fixture(root,&dir,"alpha","a1"),fixture(root,&dir,"beta","b1")]});
    support::write(&path, base.to_string().as_bytes());
    input.config.plugins_file = Some(path);
    NasHost::initialize(input.config.clone())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let nas = NasHost::open(input.config.clone()).await.unwrap();
    let node = nas.owner().identity().to_owned();
    let socket = nas.endpoints().unwrap().management_socket;
    let client = rpc::connect(&socket).await.unwrap();
    let start = Instant::now();
    let long = submit(&client, &node, "alpha", "long-first", true).await;
    let mut old = gate(&events, "a1").await;
    let pending = submit(&client, &node, "alpha", "pending", false).await;
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let monitor = rpc::connect(&socket).await.unwrap();
    let probes = tokio::spawn(async move {
        let mut total = 0;
        let mut interval = tokio::time::interval(Duration::from_millis(15));
        while !stopped.is_cancelled() {
            interval.tick().await;
            monitor.list_plugins(api::Empty::default()).await.unwrap();
            total += 1;
        }
        total
    });
    let drain = cli(&input.path, &["drain-begin", "10000"], true).await;
    let token = drain["token"].as_str().unwrap();
    assert_eq!(drain["ready"], false);
    assert!(drain["active"].as_u64().unwrap() >= 1);
    let mut blocked = pending.clone();
    blocked.command_id = support::id();
    assert!(client.submit_job(blocked).await.is_err());
    cli(&input.path, &["drain-seal", token], false).await;
    cli(&input.path, &["drain-resume", token], true).await;
    cli(&input.path, &["drain-seal", token], false).await;
    println!(
        "drain_aborted_ms={} active={} queued={}",
        start.elapsed().as_millis(),
        drain["active"],
        drain["queued"]
    );
    stage(root, "reject", "broken");
    cli(&input.path, &["plugin-activate", "reject"], false).await;
    let report = cli(&input.path, &["plugin-status"], true).await;
    assert_eq!(version(&report, "alpha", "a1")["current"], true);
    stage(root, "second", "a2");
    let report = cli(&input.path, &["plugin-activate", "second"], true).await;
    let previous = version(&report, "alpha", "a1");
    assert_eq!(previous["active"], 1);
    assert_eq!(previous["pending"], 1);
    assert!(previous["oldest_ms"].is_i64());
    assert_eq!(version(&report, "alpha", "a2")["current"], true);
    println!(
        "plugin_switch_ms={} versions={report}",
        start.elapsed().as_millis()
    );
    cli(&input.path, &["plugin-retire", "alpha", "a1"], false).await;
    client.submit_job(pending.clone()).await.unwrap();
    let invalid = stage_executor(&dir, false);
    cli(&input.path, &["executor-activate", &invalid], false).await;
    // Failed candidates are collectible even if activation never wrote the index.
    let receipt = cli(&input.path, &["executor-retire", &invalid], true).await;
    assert_eq!(receipt["retired"], invalid);
    let valid = stage_executor(&dir, true);
    let report = cli(&input.path, &["executor-activate", &valid], true).await;
    assert_eq!(worker(&report, &valid)["current"], true);
    assert_eq!(worker(&report, "builtin")["active"], 1);
    assert_eq!(worker(&report, "builtin")["pending"], 1);
    println!(
        "executor_switch_ms={} versions={report}",
        start.elapsed().as_millis()
    );
    let fresh = submit(&client, &node, "alpha", "fresh", true).await;
    let other = submit(&client, &node, "beta", "other", true).await;
    completed(&client, &fresh, 1, 1).await;
    completed(&client, &other, 1, 1).await;
    assert_eq!(fs::read(root.join("fresh.read")).unwrap(), b"a2");
    assert_eq!(fs::read(root.join("other.read")).unwrap(), b"b1");
    let cancel = submit(&client, &node, "alpha", "long-cancel", true).await;
    let cancelled = gate(&events, "a2").await;
    let report = cli(&input.path, &["executor-status"], true).await;
    assert_eq!(worker(&report, &valid)["active"], 1);
    let (report, withdrawn) = tokio::join!(
        cli(&input.path, &["plugin-select", "alpha", "a1"], true),
        client.cancel_job(key(&cancel))
    );
    assert_eq!(withdrawn.unwrap().into_owned().state, "cancelled");
    drop(cancelled);
    assert_eq!(version(&report, "alpha", "a1")["current"], true);
    let rolled = submit(&client, &node, "alpha", "rolled", true).await;
    completed(&client, &rolled, 1, 1).await;
    assert_eq!(fs::read(root.join("rolled.read")).unwrap(), b"a1");
    cli(&input.path, &["plugin-select", "alpha", "a2"], true).await;
    let waiting = submit(&client, &node, "alpha", "worker-pending", false).await;
    let second = submit(&client, &node, "alpha", "long-second", true).await;
    let mut executing = gate(&events, "a2").await;
    let report = cli(&input.path, &["executor-select", "builtin"], true).await;
    assert_eq!(worker(&report, &valid)["current"], false);
    assert_eq!(worker(&report, &valid)["pending"], 1);
    assert_eq!(worker(&report, &valid)["active"], 1);
    cli(&input.path, &["executor-retire", &valid], false).await;
    let rollback = submit(&client, &node, "alpha", "executor-rollback", true).await;
    completed(&client, &rollback, 1, 1).await;
    executing.write_u8(b'r').await.unwrap();
    completed(&client, &second, 2, 1).await;
    old.write_u8(b'r').await.unwrap();
    completed(&client, &long, 2, 1).await;
    for file in ["-first-a.read", "-first-b.read"] {
        assert_eq!(fs::read(root.join(file)).unwrap(), b"a1");
    }
    // Repeating an upload after a lost reply may reselect the identical digest.
    cli(&input.path, &["executor-activate", &valid], true).await;
    let fault = submit(&client, &node, "alpha", "long-fault", true).await;
    let mut crashing = gate(&events, "a2").await;
    let report = cli(&input.path, &["executor-status"], true).await;
    assert_eq!(worker(&report, &valid)["active"], 1);
    cli(&input.path, &["plugin-select", "alpha", "a1"], true).await;
    loop {
        let current = client.get_job(key(&fault)).await.unwrap().into_owned();
        if current.published_files == 1 {
            break;
        }
        assert_eq!(current.state, "running");
        tokio::task::yield_now().await;
    }
    crashing.write_u8(b'x').await.unwrap();
    let resumed = nas.management().wait(&fault.command_id).await.unwrap();
    assert_eq!(resumed.attempt, Some(2));
    completed(&client, &fault, 2, 2).await;
    for file in ["-fault-a.read", "-fault-b.read"] {
        assert_eq!(fs::read(root.join(file)).unwrap(), b"a2");
    }
    println!(
        "crash_recovered_ms={} attempt=2",
        start.elapsed().as_millis()
    );
    cli(&input.path, &["plugin-select", "alpha", "a2"], true).await;
    stop.cancel();
    println!(
        "long_complete_ms={} management_success={} failures=0",
        start.elapsed().as_millis(),
        probes.await.unwrap()
    );
    drop(client);
    nas.close().await.unwrap();
    drop(nas);
    // Quarantine a missing current executable without losing the pinned job
    // or the management endpoint needed to select the healthy built-in path.
    let file = dir.join("executors").join(&valid).join("trove-nas");
    let offline = file.with_file_name("offline");
    seal(file.parent().unwrap(), 0o700);
    fs::rename(&file, &offline).unwrap();
    seal(file.parent().unwrap(), 0o500);
    let nas = NasHost::open(input.config.clone()).await.unwrap();
    let client = rpc::connect(&socket).await.unwrap();
    let report = cli(&input.path, &["executor-status"], true).await;
    assert_eq!(worker(&report, &valid)["current"], true);
    assert_eq!(worker(&report, &valid)["healthy"], false);
    assert_eq!(worker(&report, &valid)["pending"], 1);
    let mut blocked = waiting.clone();
    blocked.command_id = support::id();
    assert!(client.submit_job(blocked).await.is_err());
    client.submit_job(waiting.clone()).await.unwrap();
    cli(&input.path, &["executor-select", "builtin"], true).await;
    cli(&input.path, &["executor-retire", &valid], false).await;
    let repaired = submit(&client, &node, "beta", "repaired", true).await;
    completed(&client, &repaired, 1, 1).await;
    drop(client);
    nas.close().await.unwrap();
    drop(nas);
    seal(file.parent().unwrap(), 0o700);
    fs::rename(&offline, &file).unwrap();
    seal(file.parent().unwrap(), 0o500);
    println!(
        "degraded_rollback_ms={} pending_preserved=1",
        start.elapsed().as_millis()
    );
    let nas = NasHost::open(input.config.clone()).await.unwrap();
    let client = rpc::connect(&socket).await.unwrap();
    let report = cli(&input.path, &["plugin-status"], true).await;
    assert_eq!(version(&report, "alpha", "a1")["pending"], 1);
    assert_eq!(version(&report, "alpha", "a2")["current"], true);
    client
        .start_job(api::Start {
            command_id: pending.command_id.clone(),
            anonymous: true,
            route: Some(api::RouteChoice {
                selection: Some(api::route_choice::Selection::Direct(true)),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    completed(&client, &pending, 1, 1).await;
    assert_eq!(fs::read(root.join("pending.read")).unwrap(), b"a1");
    let report = cli(&input.path, &["executor-status"], true).await;
    assert_eq!(worker(&report, &valid)["pending"], 1);
    assert_eq!(worker(&report, "builtin")["current"], true);
    client
        .start_job(api::Start {
            command_id: waiting.command_id.clone(),
            anonymous: true,
            route: Some(api::RouteChoice {
                selection: Some(api::route_choice::Selection::Direct(true)),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    completed(&client, &waiting, 1, 1).await;
    // Publication is durable before the final SDK cleanup is observed. Wait
    // for a positive release signal rather than racing that last borrower.
    loop {
        let report = cli(&input.path, &["executor-status"], true).await;
        let state = worker(&report, &valid);
        assert_eq!(state["active"], 0);
        assert_eq!(state["pending"], 0);
        if state["blockers"].as_array().unwrap().is_empty() {
            break;
        }
        assert_eq!(state["blockers"], json!(["in_use"]));
        tokio::task::yield_now().await;
    }
    let report = cli(&input.path, &["executor-retire", &valid], true).await;
    assert_eq!(report["retired"], valid);
    let report = cli(&input.path, &["plugin-retire", "alpha", "a1"], true).await;
    assert!(
        report["versions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|p| p["artifact"] != "a1")
    );
    stage(root, "third", "a3");
    cli(&input.path, &["plugin-activate", "third"], true).await;
    cli(&input.path, &["plugin-select", "alpha", "a2"], true).await;
    drop(client);
    nas.close().await.unwrap();
    drop(nas);
    let bad = dir.join("versions/third/plugins.json");
    seal(&bad, 0o600);
    fs::write(&bad, b"invalid").unwrap();
    seal(&bad, 0o400);
    let nas = NasHost::open(input.config).await.unwrap();
    let report = cli(&input.path, &["plugin-status"], true).await;
    assert_eq!(version(&report, "alpha", "a3")["healthy"], false);
    assert_eq!(version(&report, "alpha", "a2")["current"], true);
    for _ in 0..2 {
        let report = cli(&input.path, &["plugin-retire", "alpha", "a3"], true).await;
        assert_eq!(report["retired"], "third");
    }
    // Replaying retirement after a restart returns the same content address.
    let receipt = cli(&input.path, &["executor-retire", &valid], true).await;
    assert_eq!(receipt["retired"], valid);
    let drain = cli(&input.path, &["drain-begin", "10000"], true).await;
    assert_eq!(drain["ready"], true, "{drain}");
    cli(
        &input.path,
        &["drain-seal", drain["token"].as_str().unwrap()],
        true,
    )
    .await;
    nas.wait_stopped().await.unwrap();
    println!(
        "sealed_idle_ms={} restart_and_reclamation=passed",
        start.elapsed().as_millis()
    );
    for version in [valid, invalid] {
        seal(&dir.join("executors").join(version), 0o700);
    }
    for release in ["second", "reject", "third"] {
        seal(&dir.join("versions").join(release), 0o700);
    }
    nas.close().await.unwrap();
}
