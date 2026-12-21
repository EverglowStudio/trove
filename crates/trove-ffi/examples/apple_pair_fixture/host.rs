#[path = "seed.rs"]
mod seed;
#[path = "verify.rs"]
mod verify;
use serde_json::json;
use std::{
    env, fs,
    io::{Read, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
};
use trove_host::{
    Config, TroveHost, image_preview::TrustedImageTools, remote_remux::TrustedVideoTools,
};
use trove_management::{api::ManagementServiceExt, rpc::Rpc};
use weft_core::{
    CancellationToken,
    lan::{LanConfig, serve_lan_service},
    proto::weft::items::v1::{ItemSpaceKey, PairRequest},
    rpc,
};

const WORKSPACE: &str = "apple-m13";
const PAIR: &str = "loopback";
const ORIGIN: &str = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn config(data_root: PathBuf) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root,
            log_filter: "error".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(240),
                max_staging_bytes: 256 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

fn token() -> Result<String> {
    let mut bytes = [0; 32];
    fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

fn management(host: &TroveHost, secret: &str) -> Arc<Rpc> {
    use sha2::{Digest, Sha256};
    let expected = Sha256::digest(secret.as_bytes());
    let authorize = Arc::new(move |ctx: &connectrpc::RequestContext| {
        let headers = ctx.headers();
        let mut values = headers.get_all("x-trove-management").iter();
        if headers.contains_key("x-weft-pair")
            || headers.contains_key("x-weft-remote")
            || !values
                .next()
                .is_some_and(|v| Sha256::digest(v.as_bytes()) == expected)
            || values.next().is_some()
        {
            return Err(connectrpc::ConnectError::permission_denied(
                "management authorization required",
            ));
        }
        Ok(())
    });
    Arc::new(Rpc::new(host.management(), authorize).with_workspace_scope(WORKSPACE))
}

async fn register_browser(host: &TroveHost) -> Result<()> {
    use sha2::{Digest, Sha256};
    let binary =
        PathBuf::from(env::var_os("TROVE_BROWSER_BIN").ok_or("TROVE_BROWSER_BIN required")?);
    let mut digest = Sha256::new();
    std::io::copy(&mut fs::File::open(&binary)?, &mut digest)?;
    if format!("{:x}", digest.finalize()) != env::var("TROVE_BROWSER_SHA256")? {
        return Err("browser provider digest mismatch".into());
    }
    let management = host.management();
    management
        .register(
            weft_plugin_host::Registration::executable(
                "trove.browser",
                env::var("TROVE_BROWSER_ARTIFACT")?,
                binary,
            ),
            None,
        )
        .await?;
    management
        .enable_route(trove_management::api::RouteEnable {
            node_id: "direct".into(),
            enabled: true,
            ..Default::default()
        })
        .await?;
    Ok(())
}

async fn provision(root: &Path, request: PairRequest) -> Result<()> {
    let local = TroveHost::initialize(config(root.into())).await?;
    let saved = local.files().owner().item_pair(request).await;
    local.close().await?;
    saved.map_err(|_| "saving pairing failed")?;
    Ok(())
}

async fn serve(
    host: &TroveHost,
    root: &Path,
    worker: PathBuf,
    bin: PathBuf,
    check: bool,
    capture: bool,
) -> Result<()> {
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let ffmpeg = bin.join("ffmpeg");
    let items = seed::seed(host, root, &ffmpeg).await?;
    host.enable_image_preview(TrustedImageTools {
        worker_executable: worker.clone(),
        vips: bin.join("vips"),
        vipsheader: bin.join("vipsheader"),
    })
    .await?;
    host.enable_remote_remux(TrustedVideoTools {
        worker_executable: worker,
        ffmpeg,
        ffprobe: bin.join("ffprobe"),
        video_hwaccel: weft_media_derive::VideoHwAccel::None,
    })
    .await?;
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()])?;
    let pem = cert.cert.pem();
    let bearer = token()?;
    let secret = token()?;
    let lan = LanConfig::from_pem(
        pem.as_bytes(),
        cert.signing_key.serialize_pem().as_bytes(),
        &bearer,
    )?;
    let lan = host.files().with_lan_files(lan, "trove", WORKSPACE)?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = root.join("c");
    provision(
        &client,
        PairRequest {
            scope: Some(ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: WORKSPACE.into(),
                ..Default::default()
            })
            .into(),
            pairing_id: PAIR.into(),
            base_url: format!("https://{}", listener.local_addr()?),
            trusted_cert_pem: pem,
            bearer_token: bearer,
            enabled: true,
            ..Default::default()
        },
    )
    .await?;

    let router = rpc::router(rpc::Handler::for_workspace(
        host.files().owner(),
        false,
        "trove",
        WORKSPACE,
    ));
    let router = host.register_image_preview(router)?;
    let router = host.register_remote_remux(router)?;
    let router = if capture {
        register_browser(host).await?;
        let peer = weft_core::peer::PeerService::new(
            host.files().owner(),
            weft_core::peer::PeerScope {
                app_id: "trove".into(),
                workspace_id: WORKSPACE.into(),
            },
        )?;
        management(host, &secret).register(peer.register(router))
    } else {
        router
    };
    let stop = CancellationToken::new();
    let mut server = tokio::spawn(serve_lan_service(
        listener,
        rpc::configured_service(router),
        stop.clone(),
        lan,
    ));
    let run = async {
        verify::inputs(&client, &items, &secret, root, capture).await?;
        let image = root.join("image.json");
        let inputs = json!({
            "TROVE_M13_ROI_PAIR_MANIFEST":image,
            "TROVE_M13_THUMBNAIL_PAIR_MANIFEST":root.join("thumbnail.json"),
            "TROVE_M13_REMUX_PAIR_MANIFEST":root.join("remux.json"),
            "TROVE_CAPTURE_TEST_ROOT":client,
            "TROVE_CAPTURE_TEST_WORKSPACE":WORKSPACE,
            "TROVE_CAPTURE_TEST_PAIRING":PAIR,
            "TROVE_CAPTURE_TEST_EXTENSION_ORIGIN":ORIGIN,
            "TROVE_CAPTURE_TEST_MANAGEMENT_TOKEN":secret
        });
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(root.join("inputs.tmp"))?;
        file.write_all(&serde_json::to_vec(&inputs)?)?;
        fs::rename(root.join("inputs.tmp"), root.join("environment.json"))?;
        if !check {
            println!("ready {}", root.display());
            let stop_file = root.join("stop");
            while !stop_file.try_exists()? {
                tokio::select! {
                    _ = term.recv() => break,
                    _ = interrupt.recv() => break,
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                }
            }
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let result = tokio::select! {
        result = run => result,
        status = &mut server => {
            status??;
            return Err("unexpected listener exit".into());
        }
    };
    stop.cancel();
    server.await??;
    result
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
pub async fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let capture = args.len() == 4 && args[3] == "--capture";
    if (args.len() != 3 && !capture) || (args[0] != "check" && args[0] != "serve") {
        return Err(
            "usage: apple_pair_fixture check|serve WORKER TOOL_DIRECTORY [--capture]".into(),
        );
    }
    let parent =
        PathBuf::from(env::var_os("TMPDIR").ok_or("private TMPDIR required")?).canonicalize()?;
    if parent.metadata()?.permissions().mode() & 0o077 != 0 {
        return Err("TMPDIR must be private".into());
    }
    let root = tempfile::Builder::new()
        .prefix("p")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(parent)?;
    let host = TroveHost::initialize(config(root.path().join("r"))).await?;
    let result = serve(
        &host,
        root.path(),
        args[1].clone().into(),
        args[2].clone().into(),
        args[0] == "check",
        capture,
    )
    .await;
    host.close().await?;
    drop(host);
    root.close()?;
    result?;
    println!("host closed and temporary roots removed");
    Ok(())
}
