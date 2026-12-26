//! One pending import across two real slots. Hold the feed response before
//! enclosure discovery so each live consumer is observable on loopback.
use crate::nas_rolling_upgrade::{
    IsolatedEnv, ManagedChild, TOKEN, WAIT, WORKSPACE_ID, write_private,
};
use connectrpc::client::{ClientConfig, Http2Connection};
use serde_json::{Value, json};
use std::{fs, path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    process::Command,
    time::timeout,
};
use trove_host::nas_rollout::Command as Rollout;
use trove_management::{api, rpc};
use weft_core::ErrorCode;

const ADMIN: &str = "rolling-media-management-test-0123456789abcdef";

fn tool(name: &str) -> PathBuf {
    let path = PathBuf::from(std::env::var_os(name).unwrap_or_else(|| panic!("missing {name}")));
    assert!(path.is_absolute() && path.is_file(), "invalid {name}");
    path
}

// The shared spawn helper does not pass the operator-only video tools input.
async fn spawn(env: &IsolatedEnv, slot: &str, standby: bool) -> ManagedChild {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_trove-nas"));
    cmd.env_remove("TROVE_NAS_BUILD_DIGEST")
        .env_remove("TROVE_NAS_WORKER_SUPERVISOR_SOCKET")
        .env_remove("TROVE_NAS_HEALTH_LISTEN")
        .arg("--config")
        .arg(&env.config_path)
        .args(["run", "--slot", slot, "--slots-dir"])
        .arg(&env.slots_dir)
        .arg("--video-tools-config")
        .arg(env.root.join("video.json"))
        .args([
            "--volume-reserve-bytes",
            "1048576",
            "--drain-grace-secs",
            "5",
        ]);
    if standby {
        cmd.arg("--standby");
    }
    let mut child = ManagedChild::spawn(format!("media-{slot}"), cmd);
    child.read_json_line(WAIT).await;
    child
}

// Address each authenticated LAN router directly, even after demotion.
fn client(env: &IsolatedEnv, slot: &str) -> rpc::UnixClient {
    let socket = env.slots_dir.join(slot).join("backend-http.sock");
    let uri: http::Uri = "http://trove.management".parse().unwrap();
    let transport = Http2Connection::lazy_unix(&socket, uri.clone()).shared(16);
    api::ManagementServiceClient::new(
        transport,
        ClientConfig::new(uri)
            .with_default_timeout(WAIT)
            .with_default_header(
                http::header::AUTHORIZATION,
                http::HeaderValue::from_str(&format!("Bearer {TOKEN}")).unwrap(),
            )
            .with_default_header(
                crate::transport::MANAGEMENT_HEADER,
                http::HeaderValue::from_static(ADMIN),
            ),
    )
}

async fn feed_request(server: &TcpListener) -> TcpStream {
    timeout(WAIT, async {
        let (mut stream, _) = server.accept().await.unwrap();
        let mut headers = Vec::new();
        while !headers.ends_with(b"\r\n\r\n") {
            assert!(headers.len() < 16384);
            headers.push(stream.read_u8().await.unwrap());
        }
        assert!(headers.starts_with(b"GET /feed "));
        stream
    })
    .await
    .expect("expected one local RSS request")
}

async fn discover(env: &IsolatedEnv, server: &TcpListener) -> String {
    let local = rpc::connect(env.data_root.join("management.sock"))
        .await
        .unwrap();
    let input = |value: Value| api::MediaFeedAdminInput {
        private_json: serde_json::to_vec(&value).unwrap(),
        ..Default::default()
    };
    let addr = server.local_addr().unwrap();
    let subscription = local
        .media_feed_admin(input(json!({
            "action":"approve", "workspace_id":WORKSPACE_ID,
            "title":"Manual", "url":format!("http://{addr}/feed")
        })))
        .await
        .unwrap()
        .into_owned()
        .subscription;
    let refresh = local.media_feed_admin(input(json!({
        "action":"refresh", "workspace_id":WORKSPACE_ID, "subscription":subscription
    })));
    let respond = async {
        let mut stream = feed_request(server).await;
        let body = format!(
            r#"<rss><channel><item><guid>a</guid><title>Manual S01E01 [1080p]</title><enclosure type="video/mp4" length="65536" url="http://{addr}/episode"/></item></channel></rss>"#
        );
        stream
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    };
    let (reply, ()) = tokio::join!(refresh, respond);
    reply.unwrap();
    subscription
}

async fn only_import(client: &rpc::UnixClient) -> api::MediaImport {
    let mut page = client
        .list_media_imports(api::ListMediaImportsRequest {
            workspace_id: WORKSPACE_ID.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(page.candidates.len(), 1);
    page.candidates.pop().unwrap()
}

async fn no_other_request(server: &TcpListener) {
    assert!(
        timeout(Duration::from_millis(500), server.accept())
            .await
            .is_err(),
        "another consumer started a request"
    );
}

pub async fn run() {
    let video = json!({
        "worker_executable": tool("WEFT_M12_DERIVE_EXECUTABLE"),
        "ffmpeg": tool("WEFT_M10_FFMPEG"),
        "ffprobe": tool("WEFT_M10_FFPROBE")
    });
    let env = IsolatedEnv::create(None, 32 * 1024 * 1024).await;
    write_private(
        &env.root.join("video.json"),
        &serde_json::to_vec(&video).unwrap(),
        0o600,
    );
    let token = env.root.join("management-token");
    write_private(&token, ADMIN.as_bytes(), 0o400);
    let mut config: Value = serde_json::from_slice(&fs::read(&env.config_path).unwrap()).unwrap();
    config["management_token_file"] = json!(token);
    write_private(
        &env.config_path,
        &serde_json::to_vec(&config).unwrap(),
        0o600,
    );

    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blue = spawn(&env, "blue", false).await;
    let initial = env.host_status("blue").await;
    assert_eq!(initial.pid, blue.pid());
    assert_eq!(initial.role, "active");
    assert!(initial.holds_root_lock);
    let old = client(&env, "blue");
    let subscription = discover(&env, &server).await;
    let candidate = only_import(&old).await;
    assert_eq!(candidate.subscription, subscription);
    assert_eq!(candidate.state, "available");
    let request = api::RequestMediaImportRequest {
        workspace_id: WORKSPACE_ID.into(),
        subscription,
        ticket: candidate.ticket,
        ..Default::default()
    };
    let first = old
        .request_media_import(request.clone())
        .await
        .unwrap()
        .into_owned();
    assert_eq!(first.state, "pending");
    assert_eq!(first.ticket, request.ticket);
    let mut in_flight = feed_request(&server).await;

    // Standby starts with work already visible in PG, while blue owns the GET.
    let green = spawn(&env, "green", true).await;
    assert_ne!(blue.pid(), green.pid());
    let standby = env.host_status("green").await;
    assert_eq!(standby.pid, green.pid());
    assert_eq!(standby.role, "standby");
    assert!(standby.standby_ready && !standby.holds_root_lock);
    let next = client(&env, "green");
    assert_eq!(
        next.request_media_import(request.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    no_other_request(&server).await;

    env.host_rpc("blue", Rollout::HostHandoffPrepare { timeout_ms: 30_000 })
        .await
        .unwrap();
    let demoted = env.host_status("blue").await;
    assert_eq!(demoted.role, "demoted");
    assert!(!demoted.holds_root_lock);
    assert_eq!(
        timeout(WAIT, in_flight.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    no_other_request(&server).await;

    env.host_rpc(
        "green",
        Rollout::HostPromote {
            expected_prev_epoch: initial.writer_epoch,
            previous_holder_id: initial.instance_id,
        },
    )
    .await
    .unwrap();
    let promoted = env.host_status("green").await;
    assert_eq!(promoted.role, "active");
    assert!(promoted.holds_root_lock);
    assert_eq!(promoted.writer_epoch, initial.writer_epoch + 1);
    assert_eq!(promoted.instance_id, standby.instance_id);

    // Recovery must start before any client retry. Keep this GET outstanding
    // through the retry and shutdown to count duplicate starts in the backlog.
    let mut resumed = feed_request(&server).await;
    assert_eq!(
        old.request_media_import(request.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(only_import(&next).await, first);
    assert_eq!(
        next.request_media_import(request)
            .await
            .unwrap()
            .into_owned(),
        first
    );
    assert_eq!(only_import(&next).await, first);
    no_other_request(&server).await;
    drop((old, next));
    blue.stop_graceful(WAIT).await;
    green.stop_graceful(WAIT).await;
    assert_eq!(
        timeout(WAIT, resumed.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    no_other_request(&server).await;
    println!(
        "MEDIA_IMPORT_HANDOFF_VERIFIED={}",
        json!({"previous_epoch": initial.writer_epoch, "writer_epoch": promoted.writer_epoch})
    );
}
