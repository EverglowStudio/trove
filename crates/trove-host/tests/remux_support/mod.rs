use sha2::{Digest, Sha256};
use std::{
    io::Read,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use trove_core::library::{ItemContentKind, ItemFile, ItemMutation, Library, remux::*};
use trove_host::{
    Config, TroveHost,
    remote_remux::{RemoteRemux, TrustedVideoTools},
};
use weft_core::{CancellationToken, client::Client};

pub const TOKEN: &str = "remote-remux-contract-token-000000000000000001";
pub const WAIT: Duration = Duration::from_secs(240);

pub fn cas_paths(root: &Path) -> std::collections::BTreeSet<PathBuf> {
    fn visit(root: &Path, paths: &mut std::collections::BTreeSet<PathBuf>) {
        for entry in std::fs::read_dir(root).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                visit(&entry.path(), paths);
            } else {
                paths.insert(entry.path());
            }
        }
    }
    let mut paths = std::collections::BTreeSet::new();
    visit(root, &mut paths);
    paths
}

pub fn path(name: &str) -> PathBuf {
    std::env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("central contract requires {name}; no install or fallback"))
}

fn digest(path: &Path) -> String {
    let mut file = std::fs::File::open(path).unwrap();
    let mut hash = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer).unwrap();
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    format!("{:x}", hash.finalize())
}

fn sample() -> PathBuf {
    // Existing fixed media corpus corpus, unchanged; this contract never generates media.
    let root = path("WEFT_M10_CORPUS");
    let manifest = root.join("manifest.json");
    assert_eq!(
        digest(&manifest),
        "13c00a851e0c8b1dbf2787051d0a31098a74d28cd797d5f571c45897e2ac11f7"
    );
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(manifest).unwrap()).unwrap();
    let row = manifest["samples"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["identity"] == "video-1080p")
        .unwrap();
    let file = root.join(row["path"].as_str().unwrap());
    assert_eq!(digest(&file), row["sha256"].as_str().unwrap());
    assert_eq!(
        file.metadata().unwrap().len(),
        row["bytes"].as_u64().unwrap()
    );
    file
}

fn quote(path: &Path) -> String {
    format!("'{}'", path.to_str().unwrap().replace('\'', "'\\''"))
}

pub struct Harness {
    pub root: tempfile::TempDir,
    pub host: Arc<TroveHost>,
    pub service: Arc<RemoteRemux>,
    pub source: VideoSourceRequest,
    pub control: PathBuf,
    pub worker: PathBuf,
    pub ffprobe: PathBuf,
}

impl Harness {
    pub async fn open() -> Self {
        Self::open_with_media(sample()).await
    }

    pub async fn open_with_media(media: PathBuf) -> Self {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let control = root.path().join("control");
        std::fs::create_dir(&control).unwrap();
        let worker = control.join("worker");
        let ffprobe = control.join("ffprobe");
        // Test-owned gates exec the real programs. They never invent handshake,
        // media facts or Ready, and add no production fault switches.
        std::fs::write(
            &worker,
            format!(
                r#"#!/bin/sh
exec {python} -c '
import json,os,pathlib,sys
root=pathlib.Path(sys.argv[1]); real=sys.argv[2]
temporary=root/"worker.tmp"
temporary.write_text(json.dumps({{"pid":os.getpid(),"socket":os.environ["WEFT_PLUGIN_SOCKET"]}}))
temporary.replace(root/"worker.json")
os.execv(real,[real])
' {root} {real}
"#,
                python = quote(&path("WEFT_M10_PYTHON")),
                root = quote(&control),
                real = quote(&path("WEFT_M12_DERIVE_EXECUTABLE"))
            ),
        )
        .unwrap();
        std::fs::write(
            &ffprobe,
            format!(
                r#"#!/bin/sh
exec {python} -c '
import json,os,pathlib,sys,time
root=pathlib.Path(sys.argv[1]); real=sys.argv[2]; args=sys.argv[3:]
if args == ["-version"] and (root/"alternate-build").exists():
    import subprocess
    subprocess.run([real]+args,check=True)
    print("alternate linked build configuration")
    sys.exit(0)
if "-show_streams" in args:
    temporary=root/"probe.tmp"
    temporary.write_text(json.dumps({{"pid":os.getpid(),"args":args}}))
    temporary.replace(root/"probe.json")
    while (root/"probe-gate").exists(): time.sleep(0.02)
os.execv(real,[real]+args)
' {root} {real} "$@"
"#,
                python = quote(&path("WEFT_M10_PYTHON")),
                root = quote(&control),
                real = quote(&path("WEFT_M10_FFPROBE"))
            ),
        )
        .unwrap();
        for path in [&worker, &ffprobe] {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let cas = root.path().join("external-cas");
        drop(weft_core::files::FileStore::open(&cas).unwrap());
        let host = TroveHost::initialize_with_cas(
            Config {
                files: weft_file_host::Config {
                    data_root: root.path().join("host"),
                    log_filter: "warn".into(),
                    ingest: weft_ingest::Config {
                        provider_capacity: Default::default(),
                        lease_ms: 3000,
                        call_timeout: WAIT,
                        max_staging_bytes: 256 * 1024 * 1024,
                    },
                },
                routes: None,
            },
            cas.clone(),
        )
        .await
        .unwrap();
        assert_eq!(host.files().cas_root(), cas);
        assert!(!root.path().join("host/cas").exists());
        let owner = host.files().owner();
        let ingest = host.files().ingest();
        let client = Client::direct(owner.clone());
        let library = Library::new(client.clone(), "m13-remux-host");
        let manifest = host.files().files().import_file(media).await.unwrap();
        let expected = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "video/mp4".into(),
        };
        let created = library
            .apply(
                "remux-source".into(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "original".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "Original video".into(),
                    properties: Default::default(),
                    file: Some(expected.clone()),
                }],
            )
            .await
            .unwrap();
        let item = created.created_items["original"].clone();
        owner
            .item_mark_local_ready(library.space(), item.clone())
            .await
            .unwrap();
        let source = VideoSourceRequest {
            workspace_id: "m13-remux-host".into(),
            source_item_id: item,
            expected,
        };
        let service = host
            .enable_remote_remux(TrustedVideoTools {
                worker_executable: worker.clone(),
                ffmpeg: path("WEFT_M10_FFMPEG"),
                ffprobe: ffprobe.clone(),
                video_hwaccel: weft_media_derive::VideoHwAccel::None,
            })
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&owner, &host.files().owner()));
        assert!(Arc::ptr_eq(&ingest, &host.files().ingest()));
        assert!(client.close().await);
        Self {
            root,
            host,
            service,
            source,
            control,
            worker,
            ffprobe,
        }
    }

    pub fn gate(&self) {
        let marker = self.control.join("probe.json");
        if marker.exists() {
            std::fs::remove_file(marker).unwrap();
        }
        std::fs::write(self.control.join("probe-gate"), b"gate").unwrap();
    }

    pub fn release(&self) {
        std::fs::remove_file(self.control.join("probe-gate")).unwrap();
    }

    pub async fn entered(&self) {
        tokio::time::timeout(WAIT, async {
            while !self.control.join("probe.json").exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    }

    pub fn reaped(&self) {
        for name in ["worker.json", "probe.json"] {
            let value: serde_json::Value =
                serde_json::from_slice(&std::fs::read(self.control.join(name)).unwrap()).unwrap();
            assert!(
                !std::process::Command::new("kill")
                    .args(["-0", &value["pid"].as_u64().unwrap().to_string()])
                    .output()
                    .unwrap()
                    .status
                    .success(),
                "actual child still exists: {name}"
            );
            if name == "worker.json" {
                assert!(
                    !Path::new(value["socket"].as_str().unwrap())
                        .parent()
                        .unwrap()
                        .exists()
                );
            }
        }
    }

    pub async fn wait_reaped(&self) {
        // Well below the 240s operation deadline: a gated probe cannot finish
        // naturally, so this observes the actual disconnect cancellation path.
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let alive = ["worker.json", "probe.json"].into_iter().any(|name| {
                    let value: serde_json::Value =
                        serde_json::from_slice(&std::fs::read(self.control.join(name)).unwrap())
                            .unwrap();
                    std::process::Command::new("kill")
                        .args(["-0", &value["pid"].as_u64().unwrap().to_string()])
                        .output()
                        .unwrap()
                        .status
                        .success()
                });
                if !alive {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        self.reaped();
    }

    pub async fn probe(&self) -> VideoProbeReceipt {
        let run = self.service.probe(self.source.clone()).await.unwrap();
        let result = tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.wait().await.unwrap(), result);
        let RemoteRemuxResult::Probed(probe) = result else {
            panic!("real probe required")
        };
        self.reaped();
        probe
    }
}

pub async fn finish(mut stream: RemoteRemuxEvents) -> RemoteRemuxFinished {
    let Some(Ok(RemoteRemuxEvent::Accepted(operation))) = stream.next().await else {
        panic!("Accepted required")
    };
    let Some(Ok(RemoteRemuxEvent::Finished(finished))) = stream.next().await else {
        panic!("Finished required")
    };
    assert_eq!(finished.operation, operation);
    assert!(stream.next().await.is_none());
    *finished
}

use futures::StreamExt;

pub struct Server {
    pub url: String,
    pub cert: String,
    pub stop: CancellationToken,
    pub task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Server {
    pub async fn open(host: &TroveHost) -> Self {
        let router = weft_core::rpc::router(weft_core::rpc::Handler::for_workspace(
            host.files().owner(),
            false,
            "trove",
            "m13-remux-host",
        ));
        Self::listen(host.register_remote_remux(router).unwrap()).await
    }

    pub async fn listen(router: connectrpc::Router) -> Self {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let cert = cert.pem();
        let config = weft_core::lan::LanConfig::from_pem(
            cert.as_bytes(),
            signing_key.serialize_pem().as_bytes(),
            TOKEN,
        )
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let task = tokio::spawn(weft_core::lan::serve_lan_service(
            listener,
            weft_core::rpc::configured_service(router),
            stop.clone(),
            config,
        ));
        Self {
            url,
            cert,
            stop,
            task,
        }
    }

    pub fn client(&self, token: &str) -> Client {
        Client::peer(&self.url, &self.cert, token).unwrap()
    }

    pub async fn close(self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
