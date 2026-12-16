use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    task::JoinSet,
};
use trove_management::{Error, Management, ManagementStore, PluginInput, PluginVersions};
use weft_core::{files::FileStore, managed_files::ManagedFiles};
use weft_host_logging::Logging;
use weft_ingest::{Config, IngestRuntime};
use weft_plugin_host::{Attempt, Endpoint, Executable, Host, PluginHandle, Registration};
use weft_plugin_sdk::{
    Call, CancellationToken, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream,
    Manifest, PROTOCOL_VERSION, Plugin, PluginStream, ReadRequest, Server, Target,
};
use weft_storage::Store;

pub const ID: &str = "rolling";
const WAIT: Duration = Duration::from_secs(15);

#[derive(Clone)]
struct Provider {
    id: String,
    artifact: String,
    root: PathBuf,
}

impl Plugin for Provider {
    fn manifest(&self) -> Manifest {
        Manifest {
            plugin_id: self.id.clone(),
            artifact: self.artifact.clone(),
            protocol_version: PROTOCOL_VERSION,
            // Newer artifacts add a capability. Selecting v0 must work both
            // before and after it is unloaded.
            capabilities: if self.artifact == "v0" {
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
        assert!(request.describe_only);
        if request.target == "held" {
            wait_for_release(&self.root.join("held")).await;
        }
        Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            sequence: 1,
            r#final: true,
            entry: Some(Target {
                id: request.target,
                display_name: self.id.clone(),
                version: self.artifact.clone(),
                directory: true,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })])))
    }

    async fn read(&self, _: Call, _: ReadRequest) -> Result<PluginStream, ConnectError> {
        panic!("the residency contract only describes targets")
    }
}

pub async fn describe(handle: &PluginHandle, target: &str) -> String {
    let attempt = Attempt::new(uuid::Uuid::now_v7().to_string(), 1).unwrap();
    handle
        .describe(
            &attempt,
            DiscoverRequest {
                target: target.into(),
                ..Default::default()
            },
            WAIT,
        )
        .await
        .unwrap()
        .version
}

async fn wait_for_release(path: &Path) {
    let mut stream = UnixStream::connect(path).await.unwrap();
    assert_eq!(stream.read_u8().await.unwrap(), b'r');
}

pub async fn entered(listener: &UnixListener) -> UnixStream {
    tokio::time::timeout(WAIT, listener.accept())
        .await
        .expect("SDK gate")
        .unwrap()
        .0
}

pub async fn release(mut stream: UnixStream) {
    stream.write_all(b"r").await.unwrap();
}

#[tokio::test]
#[ignore = "SDK subprocess launched by the residency contract"]
async fn standalone() {
    use io::Write;
    let root = PathBuf::from(std::env::var_os("RESIDENCY_ROOT").unwrap());
    fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(root.join("starts"))
        .unwrap()
        .write_all(b"+")
        .unwrap();
    if root.join("starting").exists() {
        wait_for_release(&root.join("starting")).await;
    }
    let listener = UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap()).unwrap();
    Server::new(Provider {
        id: ID.into(),
        artifact: fs::read_to_string(root.join("retained/build-1/identity")).unwrap(),
        root: root.clone(),
    })
    .unwrap()
    .serve(listener, CancellationToken::new())
    .await
    .unwrap();
    if root.join("exiting").exists() {
        wait_for_release(&root.join("exiting")).await;
    }
}

struct Providers {
    root: PathBuf,
    stop: CancellationToken,
    servers: Mutex<JoinSet<io::Result<()>>>,
}

impl Providers {
    fn input(&self, id: &str, artifact: &str, standalone: bool) -> PluginInput {
        let endpoint = if standalone {
            let mut exe = Executable::new(std::env::current_exe().unwrap());
            exe.args = ["--exact", "fixture::standalone", "--ignored", "--nocapture"]
                .map(Into::into)
                .into();
            exe.env
                .insert("RESIDENCY_ROOT".into(), self.root.as_os_str().into());
            Endpoint::Executable(exe)
        } else {
            // Share the test runtime across all the other SDKs. A base deployment
            // keeps its original address even when the host closes its session.
            let path = self.root.join(uuid::Uuid::now_v7().simple().to_string());
            let socket = std::os::unix::net::UnixListener::bind(&path).unwrap();
            socket.set_nonblocking(true).unwrap();
            let provider = Provider {
                id: id.into(),
                artifact: artifact.into(),
                root: self.root.clone(),
            };
            let reusable = id == ID && artifact == "v0";
            let stop = self.stop.clone();
            self.servers.lock().unwrap().spawn(async move {
                loop {
                    let listener = UnixListener::from_std(socket.try_clone()?)?;
                    Server::new(provider.clone())
                        .unwrap()
                        .serve(listener, stop.child_token())
                        .await?;
                    if !reusable || stop.is_cancelled() {
                        return Ok(());
                    }
                }
            });
            Endpoint::DevelopmentSocket(path)
        };
        (
            Registration {
                plugin_id: id.into(),
                artifact: artifact.into(),
                endpoint,
                startup_timeout: WAIT,
                shutdown_timeout: WAIT,
            },
            None,
        )
    }

    fn load(&self, release: &str) -> trove_management::Result<PluginInput> {
        let path = self.root.join("retained").join(release).join("identity");
        let artifact = fs::read_to_string(path).map_err(|error| match error.kind() {
            io::ErrorKind::NotFound => Error::NotFound,
            _ => error.into(),
        })?;
        Ok(self.input(ID, &artifact, release == "build-1"))
    }
}

pub struct Rig {
    pub management: Arc<Management>,
    providers: Arc<Providers>,
    platform: Arc<Store>,
    files: Arc<ManagedFiles>,
    host: Arc<Host>,
    logging: Arc<Logging>,
}

impl Rig {
    pub async fn open(root: &Path, count: usize) -> Self {
        let url = format!("sqlite:{}", root.join("management.db").display());
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let store = ManagementStore::open(&platform).await.unwrap();
        let files = Arc::new(ManagedFiles::new(
            FileStore::open(root.join("cas")).unwrap(),
        ));
        let host = Arc::new(Host::new());
        let ingest = IngestRuntime::open(
            platform.clone(),
            files.clone(),
            root.join("staging"),
            Config {
                provider_capacity: host.capacity(),
                lease_ms: 3_000,
                call_timeout: WAIT,
                max_staging_bytes: 1024 * 1024,
            },
        )
        .await
        .unwrap();
        let logging = Arc::new(Logging::open(root.join("logs"), "info").unwrap());
        let management = Management::new(
            store,
            platform.clone(),
            Arc::new(ingest),
            host.clone(),
            None,
            logging.clone(),
        );
        let providers = Arc::new(Providers {
            root: root.to_owned(),
            stop: CancellationToken::new(),
            servers: Mutex::new(JoinSet::new()),
        });
        let mut base = vec![providers.input(ID, "v0", false)];
        base.extend((1..count).map(|n| providers.input(&format!("peer-{n}"), "v0", false)));
        let loader = providers.clone();
        management
            .restore_plugin_versions(root.join("index.json"), base, move |release| {
                loader.load(release)
            })
            .await
            .unwrap();
        Self {
            management,
            providers,
            platform,
            files,
            host,
            logging,
        }
    }

    pub async fn activate(&self, n: usize) -> trove_management::Result<PluginVersions> {
        let build = format!("build-{n}");
        let dir = self.providers.root.join("retained").join(&build);
        if !dir.exists() {
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("identity"), format!("v{n}")).unwrap();
        }
        let input = self.providers.load(&build)?;
        self.management.activate_plugin_version(build, input).await
    }

    pub async fn current(&self) -> PluginHandle {
        self.management.ensure_healthy_plugin(ID).await.unwrap()
    }

    pub async fn close(self) {
        self.management.close().await.unwrap();
        drop(self.management);
        self.host.close().await.unwrap();
        self.providers.stop.cancel();
        let mut tasks = std::mem::take(&mut *self.providers.servers.lock().unwrap());
        while let Some(result) = tasks.join_next().await {
            result.unwrap().unwrap();
        }
        self.files.close().await.unwrap();
        self.logging.close().await.unwrap();
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}
