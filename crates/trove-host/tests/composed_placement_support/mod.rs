mod checks;
mod lifecycle;
mod network;

use crate::{media, placement_support as b};
use futures::FutureExt;
use lifecycle::{Check, CleanupErrors, bounded, execution, refusal};
use network::{Meter, Server};
use std::{panic::AssertUnwindSafe, path::PathBuf, sync::Arc};
use trove_host::{
    TroveHost,
    execution_placement::{ExecutionPlacement, replication::RetentionTarget},
};
use trove_management::placement::{
    FixedArtifact, PlacementKey, PlacementSnapshot, Processing, PublishedFile, ReleaseState,
    release::Refusal, retention::*,
};
use weft_core::client::Client;
use weft_plugin_host::{Endpoint, Executable, Registration};

type BoxError = Box<dyn std::error::Error + Send + Sync>;
type TestResult<T> = Result<T, BoxError>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Case {
    Local,
    LocalAndTarget,
    TwoTargets,
}
impl Case {
    fn roles(self) -> &'static [&'static str] {
        match self {
            Self::Local => &["E"],
            Self::LocalAndTarget => &["E", "T1"],
            Self::TwoTargets => &["E", "T1", "T2"],
        }
    }
    fn saves(self) -> &'static [usize] {
        match self {
            Self::Local => &[0],
            Self::LocalAndTarget => &[0, 1],
            Self::TwoTargets => &[1, 2],
        }
    }
}

struct Node {
    role: &'static str,
    path: PathBuf,
    id: String,
    host: Arc<TroveHost>,
    closed: bool,
    expected_close: Option<(Refusal, String)>,
}
struct Fixture {
    // Root ownership is recorded before any Host starts. Once SDK attachment
    // succeeds it moves into the existing Harness without changing its layout.
    root: Option<tempfile::TempDir>,
    h: Option<b::Harness>,
    nodes: Vec<Node>,
    remux: Option<Arc<trove_host::remote_remux::RemoteRemux>>,
    servers: Vec<Server>,
    clients: Vec<Client>,
    routes: Vec<Arc<Meter>>,
}

pub async fn run(case: Case) {
    let mut fixture = Fixture {
        root: None,
        h: None,
        nodes: Vec::new(),
        remux: None,
        servers: Vec::new(),
        clients: Vec::new(),
        routes: Vec::new(),
    };
    // Catch only to finish owned cleanup. A business panic is always resumed;
    // business errors and all cleanup errors remain in the final failing result.
    let primary = AssertUnwindSafe(fixture.exercise(case))
        .catch_unwind()
        .await;
    let cleanup = fixture.close_all().await;
    match primary {
        Err(panic) => {
            if !cleanup.is_empty() {
                eprintln!("composed cleanup={cleanup:?}");
            }
            std::panic::resume_unwind(panic);
        }
        Ok(Err(error)) => panic!("composed primary={error:?}; cleanup={cleanup:?}"),
        Ok(Ok(())) => assert!(cleanup.is_empty(), "composed cleanup={cleanup:?}"),
    }
}

impl Fixture {
    async fn initialize(&mut self, case: Case, content: &[u8]) -> TestResult<()> {
        self.root = Some(
            tempfile::Builder::new()
                .prefix("p25-composed-")
                .tempdir_in("/tmp")?,
        );
        let root = self.root.as_ref().unwrap().path().to_owned();
        let input = root.join("input");
        let events = root.join("events");
        std::fs::write(&input, content)?;
        std::fs::write(&events, b"")?;
        for role in case.roles() {
            let path = root.join(role);
            let host = TroveHost::initialize(b::config(&path)).await?;
            let id = host.files().owner().identity().to_owned();
            self.nodes.push(Node {
                role,
                path,
                id,
                host,
                closed: false,
                expected_close: None,
            });
        }
        for (i, node) in self.nodes.iter().enumerate() {
            for previous in &self.nodes[..i] {
                assert_ne!(node.id, previous.id);
                assert_ne!(
                    node.host.files().cas_root(),
                    previous.host.files().cas_root()
                );
            }
        }
        // Reuse the actual SDK helper protocol, not a new Provider or invocation.
        let host = self.nodes[0].host.clone();
        let mut executable = Executable::new(std::env::current_exe()?);
        executable.args = vec![
            "--exact".into(),
            "placement_fixture".into(),
            "--ignored".into(),
            "--nocapture".into(),
        ];
        executable
            .env
            .insert("P25_FIXTURE_INPUT".into(), input.into_os_string());
        executable
            .env
            .insert("P25_FIXTURE_EVENTS".into(), events.clone().into_os_string());
        let plugin = host
            .files()
            .plugins()
            .register(Registration {
                plugin_id: "p25-fixture".into(),
                artifact: "v1".into(),
                endpoint: Endpoint::Executable(executable),
                startup_timeout: b::WAIT,
                shutdown_timeout: std::time::Duration::from_secs(5),
            })
            .await?;
        host.management()
            .attach_plugin(plugin.clone(), None)
            .await?;
        self.h = Some(b::Harness {
            root: self.root.take().unwrap(),
            host: host.clone(),
            plugin,
            events,
        });
        // The getter captures the current capability; enable it first.
        self.remux = Some(media::tools(&host).await);
        Ok(())
    }

    fn control(&self) -> TestResult<ExecutionPlacement> {
        Ok(self.nodes[0]
            .host
            .execution_placement()?
            .with_retention_targets(
                self.routes
                    .iter()
                    .map(|route| route.clone() as Arc<dyn RetentionTarget>)
                    .collect(),
            )?)
    }

    async fn exercise(&mut self, case: Case) -> TestResult<()> {
        // Exact existing manifest and video-1080p SHA are checked by this helper.
        let content = media::sample();
        self.initialize(case, &content).await?;
        let e = self.nodes[0].host.clone();
        let mut intent = self
            .h
            .as_ref()
            .unwrap()
            .intent(
                "file",
                Processing::Mp4StreamCopy {
                    streams: vec![0, 1],
                },
            )
            .await;
        intent.save_node_ids = case
            .saves()
            .iter()
            .map(|i| self.nodes[*i].id.clone())
            .collect();
        intent.save_node_ids.sort();
        let plain = e.execution_placement()?;
        plain.submit(intent.clone()).await?;
        execution(&plain, &intent.key, false, "processing").await??;
        let fixed = plain.snapshot(&intent.key).await?;
        assert_eq!(fixed.intent, intent);
        assert_eq!(fixed.release, ReleaseState::Pending);
        assert!(fixed.saves.iter().all(|s| s.state == SaveState::Pending));
        let artifact = fixed.artifact().unwrap().clone();
        artifact.validate()?;
        assert_ne!(artifact.original.item_id, artifact.output.item_id);
        assert_ne!(
            artifact.original.publication.key,
            artifact.output.publication.key
        );
        assert_eq!(
            artifact.original.file.hash,
            blake3::hash(&content).to_hex().to_string()
        );
        assert_eq!(artifact.original.file.size, content.len() as u64);
        let ready = artifact.remux.as_ref().unwrap();
        assert_eq!(ready.output_item_id, artifact.output.item_id);
        assert_eq!(ready.published_file, artifact.output.file);
        assert_eq!(
            ready.publication_command_id,
            artifact.output.publication.key.command_id
        );
        assert_eq!(ready.streams, vec![0, 1]);
        assert!(
            !ready.reused,
            "fresh fixture must execute the actual remux worker"
        );
        assert_eq!(
            artifact.output.publication.key.namespace,
            weft_media_derive::PLUGIN_ID
        );
        checks::local(&e, &artifact.original).await?;
        checks::local(&e, &artifact.output).await?;
        let publications = checks::publications(&e, &artifact).await?;
        let counts = self.provider_counts();
        assert_eq!(counts[1], 1);
        // Closing the real original media derivation service proves that fixed continuations
        // do not need a new probe/remux. The Host retains its same closed handle.
        bounded("remux_close", async {
            self.remux
                .as_ref()
                .unwrap()
                .close()
                .await
                .map_err(trove_host::remote_remux::host_error)
        })
        .await?;
        self.connect(&fixed).await?;
        let control = self.control()?;
        execution(&control, &intent.key, false, "save_continuation").await??;
        let retained = control.snapshot(&intent.key).await?;
        assert_eq!(retained.artifact(), Some(&artifact));
        assert_eq!(retained.intent, intent);
        assert_eq!(retained.release, ReleaseState::Pending);
        let before = self.retentions(&retained).await?;
        self.route_counts(1);
        assert_eq!(self.provider_counts(), counts);
        assert_eq!(checks::publications(&e, &artifact).await?, publications);
        // Ordinary same-key retry must neither Ensure a retained target again nor
        // start a provider/probe/worker. All evidence stays exactly unchanged.
        execution(&control, &intent.key, false, "ordinary_retry").await??;
        assert_eq!(control.snapshot(&intent.key).await?, retained);
        assert_eq!(self.retentions(&retained).await?, before);
        self.route_counts(1);
        assert_eq!(self.provider_counts(), counts);
        assert_eq!(checks::publications(&e, &artifact).await?, publications);

        let final_snapshot = match case {
            Case::Local => retained,
            Case::LocalAndTarget => {
                let result =
                    execution(&control, &intent.key, true, "release_local_refusal").await?;
                let error = result.expect_err("E in the frozen save set must refuse release");
                self.nodes[0].expected_close = Some((Refusal::LocalRetention, error.id.clone()));
                assert!(refusal(&error.cause, Refusal::LocalRetention));
                self.route_counts(1);
                assert_eq!(control.snapshot(&intent.key).await?, retained);
                checks::local(&e, &artifact.original).await?;
                checks::local(&e, &artifact.output).await?;
                retained
            }
            Case::TwoTargets => {
                let result = execution(&control, &intent.key, true, "release").await?;
                if artifact.original.file.hash == artifact.output.file.hash {
                    let error =
                        result.expect_err("same-hash original remains a separate obligation");
                    self.nodes[0].expected_close =
                        Some((Refusal::SharedReference, error.id.clone()));
                    assert!(refusal(&error.cause, Refusal::SharedReference));
                    self.route_counts(1);
                    assert_eq!(control.snapshot(&intent.key).await?, retained);
                    assert_eq!(self.retentions(&retained).await?, before);
                    checks::local(&e, &artifact.original).await?;
                    checks::local(&e, &artifact.output).await?;
                    return Err(Box::new(Check(
                        "input blocker: original/output share a hash; SharedReference preserved; release not demonstrated",
                    )));
                }
                result?;
                let released = control.snapshot(&intent.key).await?;
                assert_eq!(released.artifact(), Some(&artifact));
                assert_eq!(released.intent, intent);
                let ReleaseState::Released(record) = &released.release else {
                    return Err(Box::new(Check("release must durably settle Released")));
                };
                assert!(record.first_error.is_none());
                assert!(record.last_refusal.is_none());
                let after = self.retentions(&released).await?;
                assert_eq!(record.receipts.len(), 2);
                assert_eq!(after.len(), before.len());
                for (old, new) in before.iter().zip(&after) {
                    assert_eq!(old.request, new.request);
                    assert!(new.revision > old.revision);
                    assert!(
                        new.current_receipt()?.retained_revision
                            > old.current_receipt()?.retained_revision
                    );
                }
                assert_eq!(
                    record.receipts,
                    after
                        .iter()
                        .map(|r| r.current_receipt().unwrap().clone())
                        .collect::<Vec<_>>()
                );
                self.route_counts(2);
                checks::local(&e, &artifact.original).await?;
                checks::missing(&e, &artifact.output).await?;
                for i in 1..self.nodes.len() {
                    self.remote_read(i, &artifact.output).await?;
                    checks::missing(&e, &artifact.output).await?;
                }
                released
            }
        };
        assert_eq!(self.provider_counts(), counts);
        assert_eq!(checks::publications(&e, &artifact).await?, publications);
        let durable = self.retentions(&final_snapshot).await?;
        let events = std::fs::read(&self.h.as_ref().unwrap().events)?;
        drop(control);
        drop(plain);
        drop(e);
        let cleanup = self.close_all().await;
        if !cleanup.is_empty() {
            return Err(Box::new(CleanupErrors(cleanup)));
        }

        // Same libraries, new real Owners. No provider/tool registration and no
        // run after Released. Endpoint replacement uses original persistent Pair.
        for node in &mut self.nodes {
            let host = TroveHost::open(b::config(&node.path)).await?;
            node.host = host;
            node.closed = false;
            node.expected_close = None;
            assert_eq!(node.host.files().owner().identity(), node.id);
        }
        self.h.as_mut().unwrap().host = self.nodes[0].host.clone();
        let e = self.nodes[0].host.clone();
        let reopened = e.execution_placement()?.snapshot(&intent.key).await?;
        assert_eq!(reopened, final_snapshot);
        assert_eq!(self.retentions(&reopened).await?, durable);
        assert_eq!(checks::publications(&e, &artifact).await?, publications);
        checks::local(&e, &artifact.original).await?;
        if case == Case::TwoTargets {
            checks::missing(&e, &artifact.output).await?;
        } else {
            checks::local(&e, &artifact.output).await?;
        }
        self.connect(&reopened).await?;
        for i in 1..self.nodes.len() {
            self.remote_read(i, &artifact.output).await?;
            if case == Case::TwoTargets {
                checks::missing(&e, &artifact.output).await?;
            }
        }
        self.route_counts(0);
        assert_eq!(self.retentions(&reopened).await?, durable);
        assert_eq!(std::fs::read(&self.h.as_ref().unwrap().events)?, events);
        eprintln!(
            "composed case={case:?} provider_resolve={} provider_read={} provider_finish={} same_library_reopen=true",
            counts[0], counts[1], counts[2]
        );
        Ok(())
    }
}
