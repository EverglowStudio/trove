use super::*;
use std::net::Shutdown;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weft_plugin_sdk::{
    DiscoveryFrame, ErrorCode, Progress, ProgressPhase, ProgressStageState, ProgressTotalKind,
    ProgressUnit, ReadFrame,
};

const ACCOUNT: &str = "ba680d2a-4141-4aec-baac-000000000001";
const WAIT: Duration = Duration::from_secs(15);

fn manifest() -> Manifest {
    Manifest {
        protocol_version: PROTOCOL_VERSION,
        plugin_id: "fixture".into(),
        artifact: "v7".into(),
        capabilities: vec!["discover".into(), "read".into(), "action".into()],
        metadata: br#"{"subscriptions":{}}"#.to_vec(),
        incremental_discovery: true,
        max_concurrent_jobs: Some(2),
        ..Default::default()
    }
}

fn attempt() -> Attempt {
    let attempt = Attempt::new("job", 7).unwrap();
    attempt.bind_account_ref(Some(ACCOUNT)).unwrap();
    attempt
}

fn target(name: &str) -> Target {
    Target {
        id: name.into(),
        version: "pinned".into(),
        directory: name == "root",
        metadata: vec![0xff, 0, 42],
        size: (name != "root").then_some(6),
        ..Default::default()
    }
}

fn read(name: &str) -> ReadRequest {
    ReadRequest {
        target: Some(target(name)).into(),
        offset: 2,
        length: Some(2),
        context: b"opaque".to_vec(),
        ..Default::default()
    }
}

fn check(call: &Call) {
    assert_eq!(call.invocation.request_id, "job");
    assert_eq!(call.invocation.attempt, 7);
    assert_eq!(call.account_ref(), Some(ACCOUNT));
}

fn observation() -> trove_management::DiscoveryStats {
    let mut stats = trove_management::DiscoveryStats {
        revision: 17,
        sources: Default::default(),
    };
    stats.sources[0].requests = 10;
    stats.sources[1].requests = 7;
    stats.sources[1].confirmed_empty = 3;
    stats
}

struct Fixture {
    events: PathBuf,
    held: Mutex<Option<u64>>,
    retained: Mutex<Option<Target>>,
}

impl Fixture {
    fn consume(&self, target: &Target) -> Result<(), ConnectError> {
        let mut retained = self.retained.lock().unwrap();
        if retained.as_ref() != Some(target) {
            return Err(ConnectError::failed_precondition("wrong retained file"));
        }
        *retained = None;
        Ok(())
    }

    async fn event(&self, id: u8) -> UnixStream {
        let mut peer = UnixStream::connect(&self.events).await.unwrap();
        peer.write_u8(id).await.unwrap();
        peer
    }
}

impl Plugin for Fixture {
    fn manifest(&self) -> Manifest {
        let mut declaration = manifest();
        if env::var_os("FIXTURE_DISCOVERY_STATS").is_some() {
            declaration.metadata = br#"{"discovery_stats":true}"#.to_vec();
        }
        declaration
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        check(&call);
        assert_eq!(call.invocation.discovery_listing, !request.describe_only);
        if request.target == "retained" {
            assert!(request.describe_only);
            assert_eq!(request.context, b"opaque");
            let entry = Target {
                release_lease_id: call.invocation.lease_id,
                public_metadata: b"projected".to_vec(),
                ..target("retained")
            };
            *self.retained.lock().unwrap() = Some(entry.clone());
            self.event(b'T')
                .await
                .write_u64(entry.release_lease_id)
                .await
                .unwrap();
            return Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                entry: Some(entry).into(),
                r#final: true,
                ..Default::default()
            })])));
        }
        assert_eq!(request.target, "root");
        assert_eq!(request.page_size, 1);
        let frame = move |sequence, targets, cursor: Vec<u8>| DiscoveryFrame {
            invocation: Some(call.invocation.clone()).into(),
            sequence,
            entry: Some(target("root")).into(),
            targets,
            r#final: cursor.is_empty(),
            cursor,
            ..Default::default()
        };
        if request.describe_only {
            return Ok(Box::pin(futures::stream::once(async move {
                Ok(frame(1, vec![], vec![]))
            })));
        }
        assert!(request.incremental.is_set());
        let mut gate = self.event(b'L').await;
        Ok(Box::pin(async_stream::stream! {
            yield Ok(frame(1, vec![target("held")], vec![9]));
            gate.write_u8(b'N').await.unwrap();
            let mut last = frame(2, vec![target("file")], vec![]);
            last.candidate_checkpoint = vec![11];
            yield Ok(last);
        }))
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        check(&call);
        assert_eq!(request.context, b"opaque");
        assert_eq!((request.offset, request.length), (2, Some(2)));
        match request.target.id.as_str() {
            "crash" => std::process::exit(42),
            "denied" => return Err(weft_plugin_sdk::target_permission_denied("denied")),
            "held" => {
                *self.held.lock().unwrap() = Some(call.invocation.lease_id);
                let _gate = self.event(b'H').await;
                return std::future::pending().await;
            }
            "retained" => self.consume(&request.target)?,
            "file" => assert_eq!(request.target.as_option(), Some(&target("file"))),
            _ => panic!("unexpected target"),
        }
        let mut gate = self.event(b'R').await;
        call.progress.begin(
            ProgressPhase::Resolve,
            ProgressUnit::None,
            None,
            ProgressTotalKind::Unknown,
        )?;
        let frame = move |sequence, offset| ReadFrame {
            invocation: Some(call.invocation.clone()).into(),
            sequence,
            offset,
            ..Default::default()
        };
        Ok(Box::pin(async_stream::stream! {
            gate.read_u8().await.unwrap();
            yield Ok(ReadFrame {
                progress: Some(Progress {
                    stage_instance: 2,
                    phase: ProgressPhase::Transfer.into(),
                    unit: ProgressUnit::Bytes.into(),
                    completed: 1,
                    total: Some(2),
                    total_kind: ProgressTotalKind::Exact.into(),
                    stage_state: ProgressStageState::Running.into(),
                    ..Default::default()
                }).into(),
                ..frame(1, 2)
            });
            gate.read_u8().await.unwrap();
            yield Ok(ReadFrame { data: b"cd".to_vec(), ..frame(2, 2) });
            yield Ok(ReadFrame { complete: true, ..frame(3, 4) });
        }))
    }

    async fn release(&self, call: Call, request: ReleaseRequest) -> Result<(), ConnectError> {
        check(&call);
        assert_eq!(request.invocation.as_option(), Some(&call.invocation));
        assert_eq!(request.context, b"opaque");
        assert_ne!(request.target.release_lease_id, call.invocation.lease_id);
        self.consume(&request.target)?;
        *self.held.lock().unwrap() = Some(call.invocation.lease_id);
        self.event(b'U').await.read_u8().await.unwrap();
        Ok(())
    }

    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> Result<ActionResponse, ConnectError> {
        assert_eq!(request.action, "trove.discovery_stats.v1");
        assert_eq!(request.invocation.as_option(), Some(&call.invocation));
        assert_eq!(call.account_ref(), None);
        assert_eq!(call.invocation.attempt, 7);
        assert!(request.payload.is_empty() && request.context.is_empty());
        let payload = match call.invocation.request_id.as_str() {
            "stats-ok" => serde_json::to_vec(&observation()).unwrap(),
            "stats-invalid" => br#"{"secret":"private detail"}"#.to_vec(),
            "stats-oversized" => vec![b' '; 4097],
            "stats-error" => return Err(ConnectError::permission_denied("private detail")),
            "stats-held" => {
                *self.held.lock().unwrap() = Some(call.invocation.lease_id);
                let _gate = self.event(b'A').await;
                return std::future::pending().await;
            }
            _ => panic!("unexpected forwarding"),
        };
        Ok(ActionResponse {
            invocation: Some(call.invocation).into(),
            payload,
            ..Default::default()
        })
    }

    async fn finish_call(&self, call: Call) -> Result<(), ConnectError> {
        let held = *self.held.lock().unwrap();
        if held == Some(call.invocation.lease_id) {
            self.event(b'F').await.read_u8().await.unwrap();
        }
        Ok(())
    }
}

#[tokio::test]
#[ignore = "real SDK provider launched by the executor tests"]
async fn provider() {
    assert_eq!(env::var("PATH").unwrap(), "/fixture-only");
    assert!(env::var_os("WEFT_PLUGIN_OWNER_ONLY").is_none());
    let fixture = Fixture {
        events: env::var_os("FIXTURE_EVENTS").unwrap().into(),
        held: Mutex::default(),
        retained: Mutex::default(),
    };
    let mut lifetime = fixture.event(b'P').await;
    let listener = UnixListener::bind(env::var_os("WEFT_PLUGIN_SOCKET").unwrap()).unwrap();
    Server::new(fixture)
        .unwrap()
        .serve(listener, CancellationToken::new())
        .await
        .unwrap();
    lifetime.write_u8(b'D').await.unwrap();
}

fn test_args(name: &str) -> Vec<OsString> {
    let module = module_path!().split_once("::").unwrap().1;
    vec![
        "--exact".into(),
        format!("{module}::{name}").into(),
        "--ignored".into(),
        "--nocapture".into(),
    ]
}

fn provider_args() -> impl Iterator<Item = OsString> {
    [
        "executor".into(),
        "fixture".into(),
        "v7".into(),
        env::current_exe().unwrap().into_os_string(),
    ]
    .into_iter()
    .chain(test_args("provider"))
}

#[tokio::test]
#[ignore = "real executor launched by Host using the test binary"]
async fn worker() {
    run_with_args(provider_args()).await.unwrap();
}

struct Rig {
    events: UnixListener,
    directory: tempfile::TempDir,
}

impl Rig {
    fn new() -> Self {
        let directory = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        let events = UnixListener::bind(directory.path().join("events")).unwrap();
        Self { events, directory }
    }

    fn environment(&self) -> [(OsString, OsString); 5] {
        [
            ("PATH".into(), "/fixture-only".into()),
            (
                "FIXTURE_EVENTS".into(),
                self.directory.path().join("events").into_os_string(),
            ),
            ("WEFT_PLUGIN_OWNER_ONLY".into(), "reserved".into()),
            ("WEFT_PLUGIN_SLOTS".into(), "invalid".into()),
            ("WEFT_PLUGIN_SOCKET".into(), "outer".into()),
        ]
    }

    fn executor(&self) -> Registration {
        let mut input = Registration::executable("fixture", "v7", env::current_exe().unwrap());
        input.startup_timeout = WAIT;
        input.shutdown_timeout += Duration::from_secs(2);
        if let Endpoint::Executable(exe) = &mut input.endpoint {
            exe.args = test_args("worker");
            exe.env = self.environment().into_iter().collect();
        }
        input
    }

    async fn retained(&self, plugin: &PluginHandle, attempt: &Attempt) -> Target {
        let (sink, progress) = ProgressSink::channel();
        let file = plugin
            .describe(
                &attempt.with_progress(sink),
                DiscoverRequest {
                    target: "retained".into(),
                    context: b"opaque".to_vec(),
                    ..Default::default()
                },
                WAIT,
            )
            .await
            .unwrap();
        let inner = self.event(b'T').await.read_u64().await.unwrap();
        assert_ne!(file.release_lease_id, inner);
        assert_eq!(
            file.release_lease_id,
            progress.latest().invocation.unwrap().lease_id
        );
        assert_eq!(file.public_metadata, b"projected");
        assert_eq!(file.metadata.len(), 3 + 8 + blake3::OUT_LEN);
        assert_eq!(file.metadata[3..11], inner.to_be_bytes());
        file
    }

    async fn event(&self, expected: u8) -> UnixStream {
        let (mut stream, _) = self.events.accept().await.unwrap();
        assert_eq!(stream.read_u8().await.unwrap(), expected);
        stream
    }
}

fn stats_request() -> ActionRequest {
    ActionRequest {
        action: "trove.discovery_stats.v1".into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn discovery_stats_restricts_inputs_redacts_failures_and_drains_cancellation() {
    timeout(WAIT, async {
        let rig = Rig::new();
        let owner = Host::new();
        let mut registration = rig.executor();
        if let Endpoint::Executable(exe) = &mut registration.endpoint {
            exe.env.extend([(
                OsString::from("FIXTURE_DISCOVERY_STATS"),
                OsString::from("1"),
            )]);
        }
        let plugin = owner.register(registration).await.unwrap();
        let mut lifetime = rig.event(b'P').await;
        let anonymous = Attempt::new("stats-denied", 7).unwrap();
        let account = attempt();
        let mut other = stats_request();
        other.action.push_str(".other");
        let mut with_payload = stats_request();
        with_payload.payload.push(1);
        let mut with_context = stats_request();
        with_context.context.push(1);
        for (scope, request) in [
            (&anonymous, other),
            (&anonymous, with_payload),
            (&anonymous, with_context),
            (&account, stats_request()),
        ] {
            assert!(matches!(plugin.action(scope, request, WAIT).await,
                Err(Error::Rpc(e)) if e.code == ErrorCode::Unimplemented));
        }
        for (id, code) in [
            ("stats-invalid", ErrorCode::DataLoss),
            ("stats-oversized", ErrorCode::DataLoss),
            ("stats-error", ErrorCode::PermissionDenied),
        ] {
            let attempt = Attempt::new(id, 7).unwrap();
            let error = plugin
                .action(&attempt, stats_request(), WAIT)
                .await
                .unwrap_err();
            assert!(matches!(&error, Error::Rpc(e) if e.code == code));
            assert!(!format!("{error:?}").contains("private detail"));
        }

        let accepted = Attempt::new("stats-ok", 7).unwrap();
        let answer = plugin
            .action(&accepted, stats_request(), WAIT)
            .await
            .unwrap();
        assert_eq!(
            trove_management::DiscoveryStats::parse(&answer.payload),
            Some(observation())
        );
        let echo = answer.invocation.as_option().unwrap();
        assert_eq!(echo.request_id, "stats-ok");
        assert_eq!(echo.instance_id, plugin.manifest().instance_id);
        assert!(echo.account_ref.is_none());

        let attempt = Attempt::new("stats-held", 7).unwrap();
        let result = plugin.action(&attempt, stats_request(), WAIT);
        tokio::pin!(result);
        let _held = tokio::select! {
            result = &mut result => panic!("unexpected early return: {result:?}"),
            held = rig.event(b'A') => held,
        };
        attempt.cancel();
        tokio::select! {
            result = &mut result => panic!("cancel returned before cleanup: {result:?}"),
            mut finish = rig.event(b'F') => finish.write_u8(1).await.unwrap(),
        }
        assert!(matches!(result.await, Err(Error::Cancelled)));
        owner.close().await.unwrap();
        assert_eq!(lifetime.read_u8().await.unwrap(), b'D');
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn forwards_read_only_calls_and_drains_only_the_cancelled_sibling() {
    timeout(WAIT, round_trip()).await.unwrap();
}

async fn round_trip() {
    let rig = Rig::new();
    let owner = Host::new();
    let plugin = owner.register(rig.executor()).await.unwrap();
    let mut lifetime = rig.event(b'P').await;
    let mut expected = manifest();
    expected
        .instance_id
        .clone_from(&plugin.manifest().instance_id);
    assert_eq!(plugin.manifest(), &expected);
    let anonymous = Attempt::new("stats-disabled", 7).unwrap();
    assert!(
        matches!(plugin.action(&anonymous, stats_request(), WAIT).await,
        Err(Error::Rpc(e)) if e.code == ErrorCode::Unimplemented)
    );
    let attempt = attempt();
    let denied = plugin
        .action(
            &attempt,
            ActionRequest {
                action: "extension".into(),
                ..Default::default()
            },
            WAIT,
        )
        .await;
    assert!(matches!(denied, Err(Error::Rpc(e)) if e.code == ErrorCode::Unimplemented));
    let mut denied = plugin.read(&attempt, read("denied"), WAIT).unwrap();
    assert!(
        matches!(denied.message().await, Err(Error::Rpc(e)) if weft_plugin_sdk::is_target_permission_denied(&e))
    );
    let mut request = DiscoverRequest {
        target: "root".into(),
        page_size: 1,
        ..Default::default()
    };
    assert_eq!(
        plugin
            .describe(&attempt, request.clone(), WAIT)
            .await
            .unwrap(),
        target("root")
    );
    request.incremental = Some(Default::default()).into();
    let mut listing = plugin.discover_stream(&attempt, request, WAIT).unwrap();
    let mut pages = rig.event(b'L').await;
    assert_eq!(listing.message().await.unwrap().unwrap().cursor, [9]);
    let mut held = plugin
        .read(&attempt.child(&"a".repeat(64)).unwrap(), read("held"), WAIT)
        .unwrap();
    let _held = rig.event(b'H').await;
    let (sink, mut progress) = ProgressSink::channel();
    let sibling = attempt.child(&"b".repeat(64)).unwrap().with_progress(sink);
    let mut file = plugin.read(&sibling, read("file"), WAIT).unwrap();
    let mut bytes = rig.event(b'R').await;
    let cancel = held.cancel_and_wait();
    tokio::pin!(cancel);
    let mut finish = tokio::select! {
        result = &mut cancel => panic!("cancel returned before provider cleanup: {result:?}"),
        finish = async {
            let finish = rig.event(b'F').await;
            for stage in 1..=2 {
                loop {
                    let update = progress.changed().await.unwrap();
                    if let Some(value) = update.progress {
                        assert_eq!(value.stage_instance, stage);
                        break;
                    }
                }
                bytes.write_u8(b'R').await.unwrap();
            }
            let data = file.message().await.unwrap().unwrap();
            assert_eq!(data.data, b"cd");
            assert_eq!((data.sequence, data.offset), (1, 2));
            let complete = file.message().await.unwrap().unwrap();
            assert!(complete.complete);
            assert_eq!((complete.sequence, complete.offset), (2, 4));
            assert!(file.message().await.unwrap().is_none());
            finish
        } => finish,
    };
    finish.write_u8(b'F').await.unwrap();
    cancel.await.unwrap();
    // No second batch can be produced before the owner's next poll/ACK.
    assert_eq!(
        pages.try_read(&mut [0]).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    let last = listing.message().await.unwrap().unwrap();
    assert_eq!(pages.read_u8().await.unwrap(), b'N');
    assert_eq!(last.candidate_checkpoint, [11]);
    assert_eq!(last.targets, [target("file")]);
    assert!(listing.message().await.unwrap().is_none());
    assert!(!plugin.close().await.unwrap().forced);
    owner.close().await.unwrap();
    assert_eq!(lifetime.read_u8().await.unwrap(), b'D');
}

fn release(file: Target) -> ReleaseRequest {
    ReleaseRequest {
        target: Some(file).into(),
        context: b"opaque".to_vec(),
        ..Default::default()
    }
}

#[tokio::test]
async fn translates_distinct_describe_leases_and_drains_release_on_cancel() {
    timeout(WAIT, async {
        let rig = Rig::new();
        let owner = Host::new();
        let plugin = owner.register(rig.executor()).await.unwrap();
        let mut lifetime = rig.event(b'P').await;
        let attempt = attempt();
        // Action is refused by the Gateway after Open, advancing only the outer SDK.
        let action = ActionRequest {
            action: "extension".into(),
            ..Default::default()
        };
        assert!(matches!(plugin.action(&attempt, action, WAIT).await,
            Err(Error::Rpc(e)) if e.code == ErrorCode::Unimplemented));

        let file = rig.retained(&plugin, &attempt).await;
        let mut corrupt = file.clone();
        corrupt.metadata[0] ^= 1;
        let mut invalid = read("retained");
        invalid.target = Some(corrupt).into();
        let mut rejected = plugin.read(&attempt, invalid, WAIT).unwrap();
        assert!(matches!(rejected.message().await,
            Err(Error::Rpc(e)) if e.code == ErrorCode::InvalidArgument));

        let mut request = read("retained");
        request.target = Some(file).into();
        let mut stream = plugin.read(&attempt, request, WAIT).unwrap();
        rig.event(b'R').await.write_all(b"RR").await.unwrap();
        assert_eq!(stream.message().await.unwrap().unwrap().data, b"cd");
        assert!(stream.message().await.unwrap().unwrap().complete);
        assert!(stream.message().await.unwrap().is_none());

        let mut old = rig.retained(&plugin, &attempt).await;
        let file = rig.retained(&plugin, &attempt).await;
        // A late Release must reach the provider under its original Describe
        // lease. It must never be rebound to the most recent matching file.
        assert!(
            matches!(plugin.release_when_ready(&attempt, release(old.clone()), WAIT).await,
            Err(Error::Rpc(e)) if e.code == ErrorCode::FailedPrecondition)
        );
        old.release_lease_id = file.release_lease_id;
        let mut truncated = file.clone();
        truncated.metadata.truncate(3);
        let other = Attempt::new("job", 7).unwrap();
        other
            .bind_account_ref(Some("ba680d2a-4141-4aec-baac-000000000002"))
            .unwrap();
        for (scope, invalid) in [
            (&attempt, old),
            (&attempt, truncated),
            (&other, file.clone()),
        ] {
            assert!(
                matches!(plugin.release_when_ready(scope, release(invalid), WAIT).await,
                Err(Error::Rpc(e)) if e.code == ErrorCode::InvalidArgument)
            );
        }

        let result = plugin.release_when_ready(&attempt, release(file), WAIT);
        tokio::pin!(result);
        tokio::select! {
            result = &mut result => panic!("release returned before cleanup: {result:?}"),
            mut finish = async {
                rig.event(b'U').await.write_u8(1).await.unwrap();
                rig.event(b'F').await
            } => finish.write_u8(1).await.unwrap(),
        }
        result.await.unwrap();

        let file = rig.retained(&plugin, &attempt).await;
        let result = plugin.release_when_ready(&attempt, release(file), WAIT);
        tokio::pin!(result);
        let _held = tokio::select! {
            result = &mut result => panic!("unexpected early release: {result:?}"),
            held = rig.event(b'U') => held,
        };
        attempt.cancel();
        tokio::select! {
            result = &mut result => panic!("cancel returned before cleanup: {result:?}"),
            mut finish = rig.event(b'F') => finish.write_u8(1).await.unwrap(),
        }
        assert!(matches!(result.await, Err(Error::Cancelled)));
        owner.close().await.unwrap();
        assert_eq!(lifetime.read_u8().await.unwrap(), b'D');
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn provider_crash_ends_the_gateway_without_replaying_the_read() {
    timeout(WAIT, async {
        let rig = Rig::new();
        let owner = Host::new();
        let plugin = owner.register(rig.executor()).await.unwrap();
        let mut lifetime = rig.event(b'P').await;
        let mut file = plugin.read(&attempt(), read("crash"), WAIT).unwrap();
        let lost = file.message().await.unwrap_err();
        assert!(lost.is_disconnected(), "{lost:?}");
        let _ = file.cancel_and_wait().await;
        // The resumable ingest owner confirms a process exit within this window.
        assert!(matches!(
            timeout(Duration::from_millis(500), plugin.wait_exit()).await,
            Ok(Err(Error::Crashed(_)))
        ));
        assert_eq!(lifetime.read(&mut [0]).await.unwrap(), 0);
        assert!(matches!(owner.close().await, Err(Error::Crashed(_))));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn owner_disconnect_joins_the_active_provider_before_exit() {
    timeout(WAIT, async {
        let rig = Rig::new();
        let socket = rig.directory.path().join("owner");
        let listener = UnixListener::bind(&socket).unwrap();
        let provider = registration(provider_args(), rig.environment()).unwrap();
        let (send, receive) = tokio::sync::oneshot::channel();
        let worker = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let stream = stream.into_std().unwrap();
            send.send(stream.try_clone().unwrap()).unwrap();
            let mut signals = weft_host::Signals::install().unwrap();
            let host = Host::new();
            let stream = UnixStream::from_std(stream).unwrap();
            let _ = session(&host, provider, stream, &mut signals).await;
            host.close().await.unwrap();
        });
        let owner = Host::new();
        let mut input = rig.executor();
        input.endpoint = Endpoint::DevelopmentSocket(socket);
        let plugin = owner.register(input).await.unwrap();
        let mut lifetime = rig.event(b'P').await;
        let mut file = plugin.read(&attempt(), read("held"), WAIT).unwrap();
        let _held = rig.event(b'H').await;
        receive.await.unwrap().shutdown(Shutdown::Both).unwrap();
        let mut finish = rig.event(b'F').await;
        assert!(!worker.is_finished());
        finish.write_u8(b'F').await.unwrap();
        worker.await.unwrap();
        assert_eq!(lifetime.read_u8().await.unwrap(), b'D');
        assert!(file.message().await.is_err());
        let _ = owner.close().await;
    })
    .await
    .unwrap();
}

#[test]
fn rejects_relative_programs_and_does_not_invent_a_search_path() {
    let args = |path: &str| {
        ["executor", "plugin", "version", path]
            .map(OsString::from)
            .into_iter()
    };
    assert!(registration(args("provider"), []).is_err());
    let Endpoint::Executable(exe) = registration(args("/provider"), []).unwrap().endpoint else {
        panic!("expected executable");
    };
    assert!(exe.env.is_empty());
    assert!(exe.inherited_fd.is_none());
}
