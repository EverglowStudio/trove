use std::{
    collections::HashMap,
    io::{self, Read},
    os::unix::net::UnixStream as StdUnixStream,
    path::PathBuf,
    process::{ExitStatus, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    process::{Child, ChildStdin, Command},
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use trove_integration_protocol as p;
use trove_integration_sdk::{Client, Integration};
use weft_plugin_host::{Attempt, Endpoint, Host, Registration};
use weft_plugin_sdk::*;

pub const DEADLINE: Duration = Duration::from_secs(5);
pub const PENDING: Duration = Duration::from_millis(40);

// On macOS, socket creation and setting FD_CLOEXEC take separate syscalls.
// Serialize socket setup with spawning so fixture sockets cannot survive exec.
static PROCESS_FD_LOCK: Mutex<()> = Mutex::new(());

type Key = (String, String, u64, u64);
pub fn key(i: &Invocation) -> Key {
    (
        i.instance_id.clone(),
        i.request_id.clone(),
        i.attempt,
        i.lease_id,
    )
}
pub fn format() -> p::Format {
    p::Format {
        name: "contract-state".into(),
        version: 1,
    }
}
pub fn descriptor() -> p::Descriptor {
    p::Descriptor {
        version: p::VERSION,
        provider: p::ProviderIdentity {
            provider_id: "integration-contract".into(),
            artifact: "test-1".into(),
        },
        identity_format: format(),
        account_format: format(),
        capabilities: vec![
            p::CapabilitySpec::Session {
                version: p::VERSION,
                refresh: false,
                formats: vec![format()],
            },
            p::CapabilitySpec::ExternalOperation {
                version: p::VERSION,
                formats: vec![format()],
                reference_formats: vec![format()],
            },
            p::CapabilitySpec::MetadataLookup {
                version: p::VERSION,
                formats: vec![format()],
                key_kinds: vec![
                    p::MetadataLookupKeyKind::CanonicalExternalId,
                    p::MetadataLookupKeyKind::Url,
                    p::MetadataLookupKeyKind::ContentHash,
                    p::MetadataLookupKeyKind::ReleaseCode,
                    p::MetadataLookupKeyKind::TitleHints,
                ],
                max_batch_size: 20,
                url_patterns: vec!["https://catalog.example.test/works/*".into()],
                auth_mode: p::MetadataLookupAuthMode::OptionalAccount,
                rule_version: "v1".into(),
            },
        ],
    }
}
pub fn execution(capability: p::Capability) -> p::Execution {
    let b = p::FrozenBinding {
        workspace_id: "workspace".into(),
        node_id: "owner-0001".into(),
        provider: descriptor().provider,
        source: p::RecordRef {
            id: uuid::Uuid::from_u128(1),
            revision: 1,
        },
        account: p::RecordRef {
            id: uuid::Uuid::from_u128(2),
            revision: 1,
        },
        remote_account: Some(p::RemoteAccount {
            reference: p::TypedRef {
                format: format(),
                key: "verified-account".into(),
            },
            revision: 1,
        }),
        credential_revision: 1,
        subscription: None,
        association: None,
        selection_digest: p::digest_bytes(b"selected"),
        identity_format: format(),
        capability,
        capability_version: 1,
        state_format: format(),
    };
    let scope = p::binding_digest(&b).unwrap();
    p::Execution {
        binding: b,
        source: p::StatePart::new(format(), scope, b"source".to_vec()).unwrap(),
        selection: p::StatePart::new(format(), scope, b"selected".to_vec()).unwrap(),
    }
}
pub fn session() -> p::SessionRequest {
    p::SessionRequest {
        execution: execution(p::Capability::Session),
        mode: p::SessionMode::Inspect,
    }
}
pub fn dispatch_request() -> p::DispatchRequest {
    let execution = execution(p::Capability::ExternalOperation);
    let scope = p::binding_digest(&execution.binding).unwrap();
    let material = p::Material::new(format(), scope, b"exact-external-request".to_vec()).unwrap();
    let quote = p::QuoteProposal {
        binding_digest: scope,
        operation: p::OperationRef {
            id: uuid::Uuid::from_u128(3),
            key: p::TypedRef {
                format: format(),
                key: "operation-1".into(),
            },
        },
        operation_revision: 2,
        quote_id: uuid::Uuid::from_u128(4),
        selection_digest: p::digest_bytes(b"selected-material"),
        request_digest: p::digest(&material).unwrap(),
        request: material.clone(),
        confirmation: material,
        previous_confirmation: None,
    };
    let consent = p::Consent {
        confirmation_id: uuid::Uuid::from_u128(5),
        operation_revision: 2,
        quote_digest: p::digest(&quote).unwrap(),
        request_digest: quote.request_digest,
        confirmation_digest: p::digest(&quote.confirmation).unwrap(),
        previous_confirmation: None,
    };
    let dispatch = p::DispatchCorrelation {
        binding_digest: scope,
        operation: quote.operation.clone(),
        expected_revision: 3,
        fence_revision: 4,
        fence_id: uuid::Uuid::from_u128(6),
        quote_id: quote.quote_id,
        quote_digest: consent.quote_digest,
        request_digest: quote.request_digest,
        consent_digest: p::digest(&consent).unwrap(),
        previous_confirmation: None,
    };
    p::DispatchRequest {
        execution,
        quote,
        consent,
        dispatch,
    }
}

#[derive(Clone, Copy)]
pub enum Behavior {
    Success,
    BusinessError,
    Pending,
}
struct Job {
    child: Child,
    stdin: ChildStdin,
    stdout: JoinHandle<io::Result<Vec<u8>>>,
    stderr: JoinHandle<io::Result<Vec<u8>>>,
    provider_gone: StdUnixStream,
    release: UnixStream,
    scratch: PathBuf,
}
#[derive(Debug)]
pub struct Started {
    pub invocation: Invocation,
    pub scratch: PathBuf,
    pub release: UnixStream,
    pub stdout: oneshot::Receiver<Vec<u8>>,
    pub stderr: oneshot::Receiver<Vec<u8>>,
}
#[derive(Debug)]
pub struct Reaped {
    pub invocation: Invocation,
    pub status: ExitStatus,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}
struct Resources {
    root: PathBuf,
    behavior: Behavior,
    jobs: Mutex<HashMap<Key, Job>>,
    hooks: Mutex<Vec<Invocation>>,
    started: mpsc::Sender<Started>,
    finishing: mpsc::Sender<Invocation>,
    reaped: mpsc::Sender<Reaped>,
}
#[derive(Clone)]
pub struct Provider(Arc<Resources>);
impl Provider {
    pub fn hooks(&self) -> Vec<Invocation> {
        self.0.hooks.lock().unwrap().clone()
    }
    fn start(&self, call: &Call) -> StdUnixStream {
        let scratch = self
            .0
            .root
            .join(format!("call-{}", call.invocation.lease_id));
        std::fs::create_dir(&scratch).unwrap();
        std::fs::write(scratch.join("partial"), b"private scratch").unwrap();
        let fd_lock = PROCESS_FD_LOCK.lock().unwrap();
        let (guard, provider_gone) = StdUnixStream::pair().unwrap();
        provider_gone.set_nonblocking(true).unwrap();
        let (release, observer) = UnixStream::pair().unwrap();
        let mut child = Command::new("/bin/sh")
            .args([
                "-c",
                "printf 'output\\n'; printf 'error\\n' >&2; exec /bin/cat",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        drop(fd_lock);
        let stdin = child.stdin.take().unwrap();
        let mut stdout = child.stdout.take().unwrap();
        let mut stderr = child.stderr.take().unwrap();
        let (out_tx, out_rx) = oneshot::channel();
        let (err_tx, err_rx) = oneshot::channel();
        let stdout = tokio::spawn(async move {
            let mut bytes = vec![0; 7];
            stdout.read_exact(&mut bytes).await?;
            let _ = out_tx.send(bytes.clone());
            stdout.read_to_end(&mut bytes).await?;
            Ok(bytes)
        });
        let stderr = tokio::spawn(async move {
            let mut bytes = vec![0; 6];
            stderr.read_exact(&mut bytes).await?;
            let _ = err_tx.send(bytes.clone());
            stderr.read_to_end(&mut bytes).await?;
            Ok(bytes)
        });
        assert!(
            self.0
                .jobs
                .lock()
                .unwrap()
                .insert(
                    key(&call.invocation),
                    Job {
                        child,
                        stdin,
                        stdout,
                        stderr,
                        provider_gone,
                        release,
                        scratch: scratch.clone()
                    }
                )
                .is_none()
        );
        self.0
            .started
            .try_send(Started {
                invocation: call.invocation.clone(),
                scratch,
                release: observer,
                stdout: out_rx,
                stderr: err_rx,
            })
            .unwrap();
        guard
    }
}
impl Integration for Provider {
    fn descriptor(&self) -> p::Descriptor {
        descriptor()
    }
    async fn session(
        &self,
        call: Call,
        request: p::SessionRequest,
        _context: Vec<u8>,
    ) -> Result<p::SessionResponse, ConnectError> {
        let _body_lifetime = self.start(&call);
        match self.0.behavior {
            Behavior::Pending => std::future::pending::<()>().await,
            Behavior::BusinessError => {
                return Err(ConnectError::permission_denied(
                    "business authorization denied",
                ));
            }
            Behavior::Success => (),
        }
        Ok(p::SessionResponse {
            binding_digest: p::binding_digest(&request.execution.binding).unwrap(),
            mode: request.mode,
            observation: p::SessionObservation::Authenticated {
                remote_account: request.execution.binding.remote_account.unwrap().reference,
                facts: request.execution.source,
                renewal: None,
            },
        })
    }
    async fn dispatch(
        &self,
        call: Call,
        _request: p::DispatchRequest,
        _context: Vec<u8>,
    ) -> Result<p::DispatchResponse, ConnectError> {
        let _body_lifetime = self.start(&call);
        Err(ConnectError::unavailable("external reply unavailable"))
    }
    async fn lookup_metadata(
        &self,
        _call: Call,
        request: p::MetadataLookupRequest,
        context: Vec<u8>,
    ) -> Result<p::MetadataLookupResponse, ConnectError> {
        let auth_tag = match &request.binding {
            p::ExecutionBinding::Anonymous(_) => {
                // Verify strict route-only context contains no credentials.
                let route = trove_integration_sdk::decode_anonymous_route_context(&context)
                    .map_err(|_| ConnectError::failed_precondition("invalid anonymous route"))?;
                format!("anon:{}", route.node_id)
            }
            p::ExecutionBinding::Account(b) => {
                let route = trove_integration_sdk::extract_route_lease(&context)
                    .map_err(|_| ConnectError::failed_precondition("invalid account route"))?;
                format!("acct:{}:{}", b.account.id, route.node_id)
            }
        };
        if let [query] = request.queries.as_slice()
            && let p::MetadataLookupKey::ReleaseCode { code, .. } = &query.key
            && code == "SAMPLE"
        {
            let entry = p::MetadataLookupEntry {
                query_id: query.query_id.clone(),
                status: p::MetadataLookupStatus::Verified,
                candidates: crate::native_lookup::scrape(query, code, &auth_tag)?,
                retry_after_ms: None,
                auth_required: false,
                diagnostic: None,
                rule_version: "v1".into(),
            };
            return trove_integration_sdk::pack_lookup_response(
                vec![entry],
                request.max_response_bytes,
            )
            .map_err(|_| ConnectError::resource_exhausted("metadata response packing failed"));
        }
        let entries: Vec<p::MetadataLookupEntry> = request
            .queries
            .iter()
            .map(|query| {
                let body_text = match &query.key {
                    p::MetadataLookupKey::ReleaseCode { code, .. } if code == "LARGE" => {
                        Some("x".repeat(7_000))
                    }
                    p::MetadataLookupKey::ReleaseCode { code, .. } if code == "HUGE" => {
                        Some("世".repeat(10_000))
                    }
                    _ => Some(format!("body for {} ({auth_tag})", query.query_id)),
                };
                p::MetadataLookupEntry {
                    query_id: query.query_id.clone(),
                    status: p::MetadataLookupStatus::Verified,
                    candidates: vec![p::MetadataCandidate {
                        canonical_external_id: format!("work:{}", query.query_id),
                        entity_kind: p::MetadataEntityKind::Work,
                        confidence_bps: 9500,
                        matched_key: query.key.kind(),
                        source_tier: p::MetadataSourceTier::Official,
                        provenance: p::MetadataProvenance {
                            provider_id: descriptor().provider.provider_id,
                            endpoint_kind: auth_tag.clone(),
                            fetched_at_ms: 1_765_000_000_000,
                            canonical_url: None,
                            raw_ref: None,
                        },
                        metadata: p::NormalizedMetadataPatch {
                            title: Some(format!("Title {}", query.query_id)),
                            body_text,
                            body_format: Some("plain".into()),
                            ..Default::default()
                        },
                        field_confidence_bps: Default::default(),
                    }],
                    retry_after_ms: None,
                    auth_required: false,
                    diagnostic: None,
                    rule_version: "v1".into(),
                }
            })
            .collect();
        trove_integration_sdk::pack_lookup_response(entries, request.max_response_bytes)
            .map_err(|_| ConnectError::resource_exhausted("metadata response packing failed"))
    }
}
impl Plugin for Provider {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: descriptor().provider.provider_id,
            artifact: descriptor().provider.artifact,
            capabilities: vec!["discover".into(), "action".into()],
            ..Default::default()
        }
    }
    async fn discover_stream(
        &self,
        call: Call,
        _request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            sequence: 1,
            r#final: true,
            entry: Some(Target {
                id: "file".into(),
                version: "v1".into(),
                size: Some(0),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })])))
    }
    async fn read(&self, _call: Call, _request: ReadRequest) -> Result<PluginStream, ConnectError> {
        Err(ConnectError::unimplemented("read"))
    }
    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> Result<ActionResponse, ConnectError> {
        trove_integration_sdk::dispatch(self, call, request).await
    }
    async fn finish_call(&self, call: Call) -> Result<(), ConnectError> {
        self.0.hooks.lock().unwrap().push(call.invocation.clone());
        let job = self.0.jobs.lock().unwrap().remove(&key(&call.invocation));
        let Some(mut job) = job else {
            return Ok(());
        };
        assert!(call.cancelled.is_cancelled());
        let peer_read = {
            // A child being spawned can briefly hold even a close-on-exec
            // descriptor. Observe the provider's lifetime after spawn returns.
            let _guard = PROCESS_FD_LOCK.lock().unwrap();
            job.provider_gone.read(&mut [0])
        };
        assert_eq!(
            peer_read.unwrap(),
            0,
            "real provider descriptor must be dropped before hook"
        );
        self.0.finishing.try_send(call.invocation.clone()).unwrap();
        job.release.read_exact(&mut [0]).await.unwrap();
        let killed = job.child.start_kill();
        let waited = job.child.wait().await;
        drop(job.stdin);
        let stdout = job.stdout.await.unwrap();
        let stderr = job.stderr.await.unwrap();
        let unlink = std::fs::remove_file(job.scratch.join("partial"));
        std::fs::remove_dir_all(&job.scratch).unwrap();
        killed.map_err(|e| ConnectError::internal("kill").with_source(e))?;
        let status = waited.map_err(|e| ConnectError::internal("wait").with_source(e))?;
        let stdout = stdout.map_err(|e| ConnectError::internal("stdout join").with_source(e))?;
        let stderr = stderr.map_err(|e| ConnectError::internal("stderr join").with_source(e))?;
        self.0
            .reaped
            .try_send(Reaped {
                invocation: call.invocation,
                status,
                stdout,
                stderr,
            })
            .unwrap();
        unlink.map_err(|e| ConnectError::internal("scratch unlink").with_source(e))
    }
}

pub struct Harness {
    _directory: tempfile::TempDir,
    pub client: Client,
    pub raw: Arc<UnixClient>,
    pub provider: Provider,
    pub started: mpsc::Receiver<Started>,
    pub finishing: mpsc::Receiver<Invocation>,
    pub reaped: mpsc::Receiver<Reaped>,
    pub stop: CancellationToken,
    host: Host,
    server: JoinHandle<io::Result<()>>,
}
impl Harness {
    pub async fn new(behavior: Behavior) -> Self {
        let directory = tempfile::Builder::new()
            .prefix("trove-integration-")
            .tempdir_in("/tmp")
            .unwrap();
        let socket = directory.path().join("plugin.sock");
        let slots = process_slots().expect("valid fixture process capacity");
        let (started_tx, started) = mpsc::channel(slots);
        let (finishing_tx, finishing) = mpsc::channel(slots);
        let (reaped_tx, reaped) = mpsc::channel(slots);
        let provider = Provider(Arc::new(Resources {
            root: directory.path().into(),
            behavior,
            jobs: Mutex::new(HashMap::new()),
            hooks: Mutex::new(vec![]),
            started: started_tx,
            finishing: finishing_tx,
            reaped: reaped_tx,
        }));
        let listener = {
            let _fd_lock = PROCESS_FD_LOCK.lock().unwrap();
            UnixListener::bind(&socket).unwrap()
        };
        let stop = CancellationToken::new();
        let server = tokio::spawn(
            Server::new(provider.clone())
                .unwrap()
                .serve(listener, stop.clone()),
        );
        let host = Host::new();
        let handle = host
            .register(Registration {
                plugin_id: descriptor().provider.provider_id,
                artifact: descriptor().provider.artifact,
                endpoint: Endpoint::DevelopmentSocket(socket.clone()),
                startup_timeout: DEADLINE,
                shutdown_timeout: Duration::from_secs(2),
            })
            .await
            .unwrap();
        let client = Client::attach(handle, &Attempt::new("describe", 1).unwrap(), DEADLINE)
            .await
            .unwrap();
        let raw = Arc::new(connect(&socket).await.unwrap());
        Self {
            _directory: directory,
            client,
            raw,
            provider,
            started,
            finishing,
            reaped,
            stop,
            host,
            server,
        }
    }
    pub async fn started(&mut self) -> Started {
        let mut value = tokio::time::timeout(DEADLINE, self.started.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            tokio::time::timeout(DEADLINE, &mut value.stdout)
                .await
                .unwrap()
                .unwrap(),
            b"output\n"
        );
        assert_eq!(
            tokio::time::timeout(DEADLINE, &mut value.stderr)
                .await
                .unwrap()
                .unwrap(),
            b"error\n"
        );
        value
    }
    pub async fn reaped(&mut self, started: &Started) {
        let value = tokio::time::timeout(DEADLINE, self.reaped.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(key(&value.invocation), key(&started.invocation));
        assert!(!value.status.success());
        assert_eq!(value.stdout, b"output\n");
        assert_eq!(value.stderr, b"error\n");
        assert!(!started.scratch.exists());
    }
    pub async fn close(self, cleanup_error: bool) {
        let host = self.host.close().await;
        self.stop.cancel();
        let server = tokio::time::timeout(DEADLINE, self.server)
            .await
            .unwrap()
            .unwrap();
        if cleanup_error {
            assert!(server.is_err());
        } else {
            host.unwrap();
            server.unwrap();
        }
    }
}
pub async fn release(started: &mut Started) {
    started.release.write_all(&[1]).await.unwrap();
}
pub async fn pending<T>(call: &mut JoinHandle<T>) {
    assert!(tokio::time::timeout(PENDING, call).await.is_err());
}
