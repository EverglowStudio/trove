//! Isolated, frame-gated Management jobs for the Catalyst Jobs display contract.
//! Set TROVE_JOB_FIXTURE_ROOT to the workspace .artifacts directory and
//! WEFT_PROTOCOL_FIXTURE_BIN to the workspace's built weft-plugin-fixture.
//! Without arguments the real Rust UI consumes Management via Connect. With
//! --serve the Catalyst contract takes its place and acknowledges visible rows.
//! --cancel-after-samples explicitly tests cancellation of both live jobs
//! after E07. It cannot establish successful batch completion.
mod display;
mod native;
use display::*;
use std::{path::Path, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixListener,
    time::timeout,
};
use trove_host::TroveHost;
use trove_management::{
    Execution,
    api::{
        ListJobTargetsRequest, Mutation, Record, RouteChoice, RouteEnable, Source, Start, Submit,
        record, route_choice,
    },
};
use weft_plugin_host::{Endpoint, Executable, Registration};

const WORKSPACE: &str = "job-display";
const WAIT: Duration = Duration::from_secs(120);
const CHUNK: u64 = 4096;
const FRAMES: u64 = 24;
const ITEMS: u64 = 256;

async fn setup(root: &Path) -> Arc<TroveHost> {
    let host = TroveHost::initialize(trove_host::Config {
        files: weft_file_host::Config {
            data_root: root.join("node"),
            log_filter: "warn".into(),
            ingest: weft_ingest::Config {
                provider_capacity: weft_ingest::ProviderCapacity::new(2, 1).unwrap(),
                lease_ms: 30_000,
                call_timeout: WAIT,
                max_staging_bytes: 4 * ITEMS * FRAMES * CHUNK,
            },
        },
        routes: None,
    })
    .await
    .unwrap();
    let management = host.management();
    management
        .enable_route(RouteEnable {
            node_id: "direct".into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    host
}

async fn start(host: &TroveHost, slot: u8, root: &Path) -> Job {
    let management = host.management();
    let provider = format!("fixture-{slot}");
    let gate = root.join(format!("gate-{slot}"));
    let listener = UnixListener::bind(&gate).unwrap();
    let mut exe = Executable::new(
        std::env::var_os("WEFT_PROTOCOL_FIXTURE_BIN").expect("WEFT_PROTOCOL_FIXTURE_BIN"),
    );
    exe.env.insert(
        "WEFT_FIXTURE_FRAME_GATE".into(),
        gate.as_os_str().to_owned(),
    );
    for (key, value) in [
        ("WEFT_FIXTURE_RECORDS", ITEMS),
        ("WEFT_FIXTURE_CHUNK_BYTES", CHUNK),
        ("WEFT_FIXTURE_FILE_BYTES", FRAMES * CHUNK),
    ] {
        exe.env.insert(key.into(), value.to_string().into());
    }
    exe.env
        .insert("WEFT_FIXTURE_ID".into(), provider.clone().into());
    management
        .register(
            Registration {
                plugin_id: provider.clone(),
                artifact: "fixture-v1".into(),
                endpoint: Endpoint::Executable(exe),
                startup_timeout: WAIT,
                shutdown_timeout: WAIT,
            },
            None,
        )
        .await
        .unwrap();
    let id = || uuid::Uuid::now_v7().to_string();
    let source_id = id();
    let source = Source {
        id: source_id.clone(),
        workspace_id: WORKSPACE.into(),
        provider,
        execution_node_id: host.files().platform().identity().await.unwrap(),
        remote_id: "root".into(),
        label: format!("Synthetic {slot}"),
        entry_name: format!("Synthetic-{slot}"),
        enabled: true,
        ..Default::default()
    };
    management
        .store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Source(source.into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let command_id = id();
    management
        .submit(Submit {
            start: Some(false),
            command_id: command_id.clone(),
            source_id,
            artifact: "fixture-v1".into(),
            max_file_bytes: CHUNK * FRAMES,
            ..Default::default()
        })
        .await
        .unwrap();
    let run = management
        .start(Start {
            command_id: command_id.clone(),
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut gate = tokio::select! {
        accepted=listener.accept()=>accepted.unwrap().0,
        result=run.wait()=>panic!("job terminated before first transfer: {result:?}"),
    };
    assert_eq!(gate.read_u64().await.unwrap(), CHUNK);
    Job {
        id: command_id,
        run,
        listener,
        gate,
        frame: 0,
    }
}

fn main() {
    use std::os::unix::{fs::PermissionsExt, process::CommandExt};
    let parent =
        std::fs::canonicalize(std::env::var_os("TROVE_JOB_FIXTURE_ROOT").unwrap()).unwrap();
    assert!(
        parent.ends_with(".artifacts")
            && std::env::current_dir()
                .unwrap()
                .starts_with(parent.parent().unwrap())
    );
    let plugin =
        std::fs::canonicalize(std::env::var_os("WEFT_PROTOCOL_FIXTURE_BIN").unwrap()).unwrap();
    assert!(
        plugin.starts_with(parent.parent().unwrap()) && plugin.ends_with("weft-plugin-fixture")
    );
    // Re-exec before Tokio starts. The plugin host also creates a private
    // socket via tempfile; keep it here and drop all inherited app settings.
    if std::env::temp_dir() != parent
        || std::env::var_os("HOME").as_deref() != Some(parent.as_os_str())
    {
        panic!(
            "{}",
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(std::env::args_os().skip(1))
                .env_clear()
                .env("WEFT_PROTOCOL_FIXTURE_BIN", plugin)
                .env("TROVE_JOB_FIXTURE_ROOT", &parent)
                .env("HOME", &parent)
                .env("TMPDIR", &parent)
                .exec()
        );
    }
    let root = tempfile::Builder::new()
        .prefix("e07-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in(parent)
        .unwrap();
    run(root.path());
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn run(root: &Path) {
    let host = setup(root).await;
    let socket = root.join("management.sock");
    let serve = || {
        let listener = UnixListener::bind(&socket).unwrap();
        let stop = Default::default();
        let task = tokio::spawn(trove_management::rpc::serve_local(
            host.management(),
            listener,
            Clone::clone(&stop),
        ));
        (stop, task)
    };
    let (stop, server) = serve();
    let control = UnixListener::bind(root.join("control.sock")).unwrap();
    let native = if std::env::args().any(|arg| arg == "--serve") {
        println!("TROVE_JOB_DISPLAY_ROOT={}", root.display());
        None
    } else {
        let path = root.to_owned();
        Some(tokio::spawn(async move { native::consume(&path).await }))
    };
    let mut client = Client(
        timeout(Duration::from_secs(300), control.accept())
            .await
            .unwrap()
            .unwrap()
            .0,
    );
    let (mut a, mut b) = timeout(WAIT, async {
        tokio::join!(start(&host, 0, root), start(&host, 1, root))
    })
    .await
    .unwrap();
    client
        .send(Event::Ready {
            ids: [a.id.clone(), b.id.clone()],
            node_id: host.files().platform().identity().await.unwrap(),
        })
        .await;
    for _ in 0..10 {
        a.sample(&mut client, false).await;
        b.sample(&mut client, false).await;
    }
    // A real, running ETA is a precondition for testing countdown suppression.
    client.send(Event::Countdown).await;
    let at_ms = now_ms();
    stop.cancel();
    server.await.unwrap().unwrap();
    client.send(Event::Cut { at_ms }).await;
    std::fs::remove_file(&socket).unwrap();
    let (stop, server) = serve();
    client.send(Event::Restore).await;
    for job in [&mut a, &mut b] {
        job.sample(&mut client, false).await;
        job.expand(&mut client, true).await;
        for _ in 0..10 {
            job.sample(&mut client, true).await;
        }
        job.expand(&mut client, false).await;
    }
    // After the last visible measurement, leave Jobs. Reopen after both
    // executions settle to check durable totals independently of the watches.
    client.send(Event::Leave).await;
    let cancel = std::env::args().any(|arg| arg == "--cancel-after-samples");
    timeout(Duration::from_secs(480), async {
        if cancel {
            for job in [&a, &b] {
                job.verify_targets(&host, false).await;
                let result = timeout(Duration::from_secs(30), host.management().cancel(&job.id))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(result.state, "cancelled");
                assert_eq!(job.run.wait().await.unwrap().state, "cancelled");
                println!("E07 id={} cancelled=true", job.id);
            }
        } else {
            for item in 0..ITEMS {
                a.publish(item).await;
                b.publish(item).await;
            }
            tokio::join!(a.verify_targets(&host, true), b.verify_targets(&host, true));
        }
    })
    .await
    .expect("settle both jobs");
    client
        .send(Event::Done {
            files: ITEMS,
            bytes: (!cancel).then_some(ITEMS * FRAMES * CHUNK),
            cancelled: cancel,
        })
        .await;
    stop.cancel();
    server.await.unwrap().unwrap();
    if let Some(task) = native {
        task.await.unwrap();
    }
    host.close().await.unwrap();
}
