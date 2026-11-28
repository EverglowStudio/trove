use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;
use trove_integration_protocol as p;
use trove_integration_sdk::Integration;
use trove_management::{Management, ManagementStore, api, scan};
use uuid::Uuid;
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{Config, IngestRuntime};
use weft_plugin_host::{Endpoint, Executable, Host, Registration};
use weft_plugin_sdk::*;
use weft_route::RouteRuntime;
use weft_storage::Store;

pub const CONTENT: &[u8] = b"actual recursive scan publication bytes";
pub fn format() -> p::Format {
    p::Format {
        name: "contract.scan".into(),
        version: 1,
    }
}
pub fn descriptor() -> p::Descriptor {
    p::Descriptor {
        version: p::VERSION,
        provider: p::ProviderIdentity {
            provider_id: "scan-contract".into(),
            artifact: "v1".into(),
        },
        identity_format: format(),
        account_format: format(),
        capabilities: vec![p::CapabilitySpec::Scan {
            version: 1,
            mode: p::ScanMode::Incremental,
            formats: vec![format()],
        }],
    }
}
pub fn target(id: &str) -> Target {
    Target {
        id: id.into(),
        display_name: id.into(),
        version: if id == "root" {
            String::new()
        } else {
            "file-v1".into()
        },
        directory: id == "root",
        size: (id != "root").then_some(CONTENT.len() as u64),
        ..Default::default()
    }
}
#[derive(Default)]
pub struct Provider {
    failing: Mutex<std::collections::BTreeSet<String>>,
}
impl Integration for Provider {
    fn descriptor(&self) -> p::Descriptor {
        descriptor()
    }
    async fn scan_step(
        &self,
        call: Call,
        input: p::ScanStepRequest,
        context: Vec<u8>,
    ) -> Result<p::ScanStepResponse, ConnectError> {
        let context: serde_json::Value = serde_json::from_slice(&context).unwrap();
        let route: weft_route::RouteLease =
            serde_json::from_value(context["route"].clone()).unwrap();
        route.validate().unwrap();
        assert_eq!(route.plugin_id, "scan-contract");
        assert_eq!(route.request_id, call.invocation.request_id);
        assert_eq!(route.attempt, call.invocation.attempt);
        assert_eq!(route.endpoint, weft_route::RouteEndpoint::Direct);
        if context["mode"] == "owned_error" {
            self.failing
                .lock()
                .unwrap()
                .insert(call.invocation.request_id.clone());
            return Err(ConnectError::unauthenticated("contract primary"));
        }
        let mut out = p::ScanStepResponse {
            run_id: input.run.run_id,
            binding_digest: input.run.binding_digest,
            step: input.step,
            previous_digest: input.previous_digest,
            page_part: None,
            seal_page: None,
            records: vec![],
            decisions: vec![],
            candidate_entries: vec![],
            candidate_headers: vec![],
            continuation: None,
            next: p::ScanNext::Continue,
        };
        let page = p::PageKey {
            lane: "forward".into(),
            number: 0,
        };
        if input.step == 0 {
            let row = p::RecordRow {
                ordinal: 0,
                page: page.clone(),
                position: 0,
                source_key: "root".into(),
                source_version: "summary-v1".into(),
                metadata: p::StatePart::new(
                    format(),
                    p::run_scope(&input.run).unwrap(),
                    b"observed".to_vec(),
                )
                .unwrap(),
            };
            let mut fold = p::PageDigest::new(page.clone(), 0).unwrap();
            fold.push_record(&row).unwrap();
            out.seal_page = Some(fold.seal().unwrap());
            out.records = vec![row];
            out.candidate_headers = vec![p::CandidateHeader {
                head: 0,
                value: p::StatePart::new(
                    format(),
                    p::head_scope(&input.run.heads[0]).unwrap(),
                    b"complete-window".to_vec(),
                )
                .unwrap(),
            }];
            out.next = p::ScanNext::ReadEvidence {
                request: p::EvidenceRequest {
                    run_id: input.run.run_id,
                    binding_digest: input.run.binding_digest,
                    pending_step: input.step,
                    read: p::EvidenceRead::RunRecord {
                        read: p::RecordRead::OnPage {
                            page,
                            after: None,
                            limit: 128,
                        },
                    },
                },
            };
        } else {
            let p::EvidenceResult::Page {
                rows,
                end: p::PageEnd::End,
            } = input.evidence.unwrap().result
            else {
                panic!("stored page required")
            };
            let p::EvidenceRow::Record { row, .. } = &rows[0] else {
                unreachable!()
            };
            let decision = p::Decision {
                record: row.ordinal,
                outcome: p::PreparedOutcome::Publish {
                    target: target("root"),
                },
            };
            let mut fold = p::PreparedDigest::new().unwrap();
            fold.push(row, &decision).unwrap();
            out.decisions = vec![decision];
            let header = p::StatePart::new(
                format(),
                p::head_scope(&input.run.heads[0]).unwrap(),
                b"complete-window".to_vec(),
            )
            .unwrap();
            out.next = p::ScanNext::Prepared {
                seal: p::PreparedSeal {
                    page_count: 1,
                    record_count: 1,
                    records_and_decisions_digest: fold.finish().unwrap(),
                    candidates: vec![p::CandidateDigest::new(0).unwrap().seal(header).unwrap()],
                },
            };
        }
        Ok(out)
    }
}
impl Plugin for Provider {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "scan-contract".into(),
            artifact: "v1".into(),
            capabilities: vec!["action".into(), "discover".into(), "read".into()],
            ..Default::default()
        }
    }
    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> Result<ActionResponse, ConnectError> {
        trove_integration_sdk::dispatch(self, call, request).await
    }
    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        let targets = if !request.describe_only && request.target == "root" {
            vec![target("file-a"), target("file-b")]
        } else {
            Vec::new()
        };
        Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            sequence: 1,
            r#final: true,
            entry: Some(target(&request.target)).into(),
            targets,
            ..Default::default()
        })])))
    }
    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        let context: serde_json::Value = serde_json::from_slice(&request.context).unwrap();
        if request.target.id == "file-a" && context["mode"] == "blocked_read" {
            let mut event =
                tokio::net::UnixStream::connect(std::env::var_os("TROVE_SCAN_EVENTS").unwrap())
                    .await
                    .unwrap();
            event.write_all(b"r").await.unwrap();
            let mut byte = [0];
            tokio::select! { _=call.cancelled.cancelled()=>return Err(ConnectError::canceled("owned read cancelled")),result=event.read_exact(&mut byte)=>{result.unwrap();} }
        }
        Ok(Box::pin(
            async_stream::try_stream! { yield ReadFrame { invocation:Some(call.invocation.clone()).into(),sequence:1,offset:0,data:CONTENT.to_vec(),..Default::default() };yield ReadFrame { invocation:Some(call.invocation).into(),sequence:2,offset:CONTENT.len() as u64,complete:true,..Default::default() }; },
        ))
    }
    async fn finish_call(&self, call: Call) -> Result<(), ConnectError> {
        let failing = self
            .failing
            .lock()
            .unwrap()
            .remove(&call.invocation.request_id);
        if failing {
            let mut event =
                tokio::net::UnixStream::connect(std::env::var_os("TROVE_SCAN_EVENTS").unwrap())
                    .await
                    .unwrap();
            event.write_all(b"f").await.unwrap();
            let mut release = [0];
            event.read_exact(&mut release).await.unwrap();
            return Err(ConnectError::internal("contract cleanup"));
        }
        Ok(())
    }
}
pub struct Harness {
    _root: tempfile::TempDir,
    pub platform: Arc<Store>,
    pub files: Arc<ManagedFiles>,
    pub host: Arc<Host>,
    pub route_owner: Arc<Owner>,
    pub routes: Arc<RouteRuntime>,
    pub logging: Arc<Logging>,
    pub ingest: Arc<IngestRuntime>,
    pub management: Arc<Management>,
    pub socket: PathBuf,
    pub transport_stop: CancellationToken,
    pub server: tokio::task::JoinHandle<std::io::Result<()>>,
    pub events: tokio::net::UnixListener,
}
impl Harness {
    pub async fn finish(self) -> Option<String> {
        self.finish_with_host_cleanup(false).await
    }
    pub async fn finish_with_host_cleanup(self, expected: bool) -> Option<String> {
        self.transport_stop.cancel();
        self.server.await.unwrap().unwrap();
        let error = self.management.close().await.err().map(|e| e.id);
        let host = self.host.close().await;
        if expected {
            let Err(weft_plugin_host::Error::CallCleanup { cause, cleanup }) = host else {
                panic!("Host close must retain the original dual failure");
            };
            assert!(matches!(cause.as_ref(), weft_plugin_host::Error::Rpc(error)
                if error.code == connectrpc::ErrorCode::Unauthenticated));
            assert!(
                matches!(cleanup.as_ref(), weft_plugin_host::Error::Rpc(error)
                if error.code == connectrpc::ErrorCode::Internal)
            );
        } else {
            host.unwrap();
        }
        self.routes.close().await.unwrap();
        self.route_owner.close().await.unwrap();
        self.files.close().await.unwrap();
        self.logging.close().await.unwrap();
        drop(self.management);
        drop(self.ingest);
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
        error
    }
    pub async fn open() -> Self {
        Self::database(None).await
    }
    pub async fn database(database: Option<String>) -> Self {
        Self::with_completion(database, None).await
    }
    pub async fn with_completion(
        database: Option<String>,
        completion: Option<weft_ingest::CompletionObserver>,
    ) -> Self {
        Self::with_capacity(
            database,
            completion,
            weft_ingest::ProviderCapacity::default(),
        )
        .await
    }
    pub async fn with_capacity(
        database: Option<String>,
        completion: Option<weft_ingest::CompletionObserver>,
        capacity: weft_ingest::ProviderCapacity,
    ) -> Self {
        Self::with_hooks(database, completion, capacity, None).await
    }
    pub async fn with_hooks(
        database: Option<String>,
        completion: Option<weft_ingest::CompletionObserver>,
        capacity: weft_ingest::ProviderCapacity,
        download: Option<weft_ingest::DownloadAdmission>,
    ) -> Self {
        // Keep UDS paths below macOS sockaddr_un's limit.
        let root = tempfile::Builder::new()
            .prefix("p17-")
            .tempdir_in("/tmp")
            .unwrap();
        let url =
            database.unwrap_or_else(|| format!("sqlite:{}", root.path().join("data.db").display()));
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let store = ManagementStore::open(&platform).await.unwrap();
        let route_owner = Owner::open(&url).await.unwrap();
        let routes = weft_route::attach_routes(&route_owner, None, capacity)
            .await
            .unwrap();
        let files = Arc::new(ManagedFiles::new(
            FileStore::open(root.path().join("cas")).unwrap(),
        ));
        let config = Config {
            provider_capacity: capacity,
            lease_ms: 3000,
            call_timeout: Duration::from_secs(15),
            max_staging_bytes: 4 * 1024 * 1024,
        };
        let ingest = Arc::new(
            IngestRuntime::open_with_hooks(
                platform.clone(),
                files.clone(),
                root.path().join("staging"),
                config,
                completion,
                download,
            )
            .await
            .unwrap(),
        );
        let host = Arc::new(Host::with_capacity(capacity));
        let logging = Arc::new(Logging::open(root.path().join("logs"), "info").unwrap());
        let events_path = root.path().join("events.sock");
        let events = tokio::net::UnixListener::bind(&events_path).unwrap();
        let mut executable = Executable::new(std::env::current_exe().unwrap());
        executable.args = vec![
            "--exact".into(),
            "scan_fixture_plugin".into(),
            "--ignored".into(),
            "--nocapture".into(),
        ];
        executable
            .env
            .insert("TROVE_SCAN_EVENTS".into(), events_path.into_os_string());
        let plugin = host
            .register(Registration {
                plugin_id: "scan-contract".into(),
                artifact: "v1".into(),
                endpoint: Endpoint::Executable(executable),
                startup_timeout: Duration::from_secs(15),
                shutdown_timeout: Duration::from_secs(3),
            })
            .await
            .unwrap();
        let management = Management::new(
            store,
            platform.clone(),
            ingest.clone(),
            host.clone(),
            Some(routes.clone()),
            logging.clone(),
        );
        management.attach_plugin(plugin, None).await.unwrap();
        let socket = root.path().join("management.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let transport_stop = CancellationToken::new();
        let server = tokio::spawn(trove_management::rpc::serve_local(
            management.clone(),
            listener,
            transport_stop.clone(),
        ));
        Self {
            _root: root,
            platform,
            files,
            host,
            route_owner,
            routes,
            logging,
            ingest,
            management,
            socket,
            transport_stop,
            server,
            events,
        }
    }
}

impl Harness {
    pub async fn request(&self) -> scan::PrepareScan {
        let account = Uuid::now_v7();
        let source = Uuid::now_v7();
        let node = self.platform.identity().await.unwrap();
        for value in [
            api::record::Value::Account(
                api::Account {
                    id: account.to_string(),
                    provider: "scan-contract".into(),
                    remote_id: account.to_string(),
                    label: "account".into(),
                    enabled: true,
                    ..Default::default()
                }
                .into(),
            ),
            api::record::Value::Source(
                api::Source {
                    id: source.to_string(),
                    workspace_id: "scan-contract".into(),
                    provider: "scan-contract".into(),
                    remote_id: "root".into(),
                    label: "source".into(),
                    entry_name: "root".into(),
                    enabled: true,
                    execution_node_id: node.clone(),
                    ..Default::default()
                }
                .into(),
            ),
        ] {
            self.management
                .store
                .mutate(api::Mutation {
                    command_id: Uuid::now_v7().to_string(),
                    record: Some(api::Record {
                        value: Some(value),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        self.management
            .store
            .put_credential(
                &account.to_string(),
                0,
                b"{}".to_vec(),
                &::uuid::Uuid::now_v7().to_string(),
            )
            .await
            .unwrap();
        let binding = p::FrozenBinding {
            workspace_id: "scan-contract".into(),
            node_id: node,
            provider: descriptor().provider,
            source: p::RecordRef {
                id: source,
                revision: 1,
            },
            account: p::RecordRef {
                id: account,
                revision: 1,
            },
            remote_account: None,
            credential_revision: 1,
            subscription: None,
            association: None,
            selection_digest: p::digest_bytes(b"all"),
            identity_format: format(),
            capability: p::Capability::Scan,
            capability_version: 1,
            state_format: format(),
        };
        let scope = p::binding_digest(&binding).unwrap();
        scan::PrepareScan {
            command_id: Uuid::now_v7(),
            scope_id: Uuid::now_v7(),
            execution: p::Execution {
                binding,
                source: p::StatePart::new(format(), scope, b"root".to_vec()).unwrap(),
                selection: p::StatePart::new(format(), scope, b"all".to_vec()).unwrap(),
            },
            heads: vec![p::HeadPin {
                slot: 0,
                scope_id: Uuid::now_v7(),
                old_revision: 0,
            }],
            max_file_bytes: 1024 * 1024,
            run_input: None,
        }
    }
    pub async fn event(&self, expected: u8) -> tokio::net::UnixStream {
        tokio::time::timeout(Duration::from_secs(15), async {
            let (mut socket, _) = self.events.accept().await.unwrap();
            let mut byte = [0];
            socket.read_exact(&mut byte).await.unwrap();
            assert_eq!(byte[0], expected);
            socket
        })
        .await
        .unwrap()
    }
}
pub fn options(mode: &str) -> scan::ScanCall {
    scan::ScanCall {
        route: api::RouteChoice {
            selection: Some(api::route_choice::Selection::Direct(true)),
            ..Default::default()
        },
        context_json: serde_json::to_vec(&serde_json::json!({"mode":mode})).unwrap(),
    }
}
pub fn wire_request(request: scan::PrepareScan, mode: &str) -> api::ScanPrepare {
    let call = options(mode);
    api::ScanPrepare {
        command_id: request.command_id.to_string(),
        scope_id: request.scope_id.to_string(),
        execution: Some(request.execution.into()).into(),
        heads: request
            .heads
            .into_iter()
            .map(|h| api::ScanHeadPin {
                slot: u32::from(h.slot),
                scope_id: h.scope_id.to_string(),
                old_revision: h.old_revision,
                ..Default::default()
            })
            .collect(),
        max_file_bytes: request.max_file_bytes,
        run_input: request.run_input.map(Into::into).into(),
        call: Some(api::ScanCallOptions {
            route: Some(call.route).into(),
            context_json: call.context_json,
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}
