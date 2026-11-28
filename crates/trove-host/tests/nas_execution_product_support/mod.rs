mod checks;
mod inputs;
// Reuse the original typed cleanup, catch and owned join implementation.
#[path = "../composed_placement_support/lifecycle.rs"]
#[allow(dead_code)]
mod lifecycle;
mod network;

use crate::placement_support as b;
use futures::FutureExt;
use inputs::{Bootstrap, Exchange, NasClose, NasInput, require};
use lifecycle::{Check, CleanupErrors, bounded, drain};
use network::{Connected, Server};
use std::{panic::AssertUnwindSafe, path::PathBuf, sync::Arc};
use trove_host::{
    TroveHost,
    execution_placement::{
        ExecutionPlacement,
        control::{self, ExecutionIdentity, Finished, PlacementClient, RunOptions},
        replication::RetentionTarget,
    },
};
use trove_management::placement::{
    PlacementIntent, PlacementKey, Processing, PublishedFile, ReleaseState, release::Refusal,
    retention::*,
};
use weft_core::client::Client;

pub use inputs::FileRef;
type BoxError = Box<dyn std::error::Error + Send + Sync>;
type TestResult<T> = Result<T, BoxError>;

struct Node {
    path: PathBuf,
    id: String,
    host: Arc<TroveHost>,
    closed: bool,
    expected_close: Option<(Refusal, String)>,
}
#[derive(Clone)]
struct Active {
    cycle: u8,
    e_ready: FileRef,
    target: Option<NasInput>,
}
struct Reopen {
    intent: PlacementIntent,
    completed: control::Snapshot,
    local_retention: RetentionRecord,
    reads: checks::Reads,
    epoch: String,
    events: Vec<u8>,
    first_input: NasInput,
    first_peer: network::PeerFact,
    first_local_peer: network::PeerFact,
}
struct Fixture {
    root: Option<tempfile::TempDir>,
    nodes: Vec<Node>,
    // These fields are consumed by the unchanged composed cleanup. L owns no
    // remux worker or placement routes; execution belongs solely to NasHost.
    remux: Option<Arc<trove_host::remote_remux::RemoteRemux>>,
    routes: Vec<Arc<dyn RetentionTarget>>,
    servers: Vec<Server>,
    clients: Vec<Client>,
    bootstrap: Bootstrap,
    bootstrap_ref: FileRef,
    exchange: Exchange,
    nas_node: String,
    active: Option<Active>,
    last_close: Option<FileRef>,
    event_refs: Vec<FileRef>,
    events: Option<Vec<u8>>,
}

pub fn bootstrap_ref() -> FileRef {
    inputs::bootstrap_ref().expect("explicit bounded private bootstrap ref")
}

pub async fn run(bootstrap_ref: FileRef) {
    let (bootstrap, init) = inputs::bootstrap(&bootstrap_ref).expect("fixed bootstrap input");
    let exchange =
        Exchange::new(&bootstrap.exchange_dir).expect("new exclusive exchange directory");
    let mut fixture = Fixture {
        root: None,
        nodes: Vec::new(),
        remux: None,
        routes: Vec::new(),
        servers: Vec::new(),
        clients: Vec::new(),
        bootstrap,
        bootstrap_ref,
        exchange,
        nas_node: init.node_id,
        active: None,
        last_close: None,
        event_refs: Vec::new(),
        events: None,
    };
    let primary = AssertUnwindSafe(async {
        let saved = fixture.exercise().await?;
        fixture.reopen(saved).await
    })
    .catch_unwind()
    .await;
    // Keep L's Host, Pair, receiver and listener through the original NAS
    // Management -> PG close, including after an assertion panic or failure.
    let nas_close = fixture.stop_nas().await;
    let cleanup = fixture.close_all().await;
    let pass = matches!(&primary, Ok(Ok(()))) && nas_close.is_ok() && cleanup.is_empty();
    let report = fixture.exchange.save(
        "result.json",
        &serde_json::json!({
            "schema": "p25-nas-execution-result-v1", "pass": pass,
            "business_ok": matches!(&primary, Ok(Ok(()))), "nas_close_ok": nas_close.is_ok(),
            "local_cleanup_errors": cleanup.len(), "bootstrap_ref": fixture.bootstrap_ref,
            "last_nas_close_ref": fixture.last_close, "fixture_event_refs": fixture.event_refs,
            "execution_role": "physical_nas", "save_roles": ["physical_nas", "local"],
            "source_release_enabled": false,
        }),
    );
    match primary {
        Err(panic) => {
            eprintln!(
                "nas_execution original_panic=true nas_close={nas_close:?} cleanup={cleanup:?} report_written={}",
                report.is_ok()
            );
            std::panic::resume_unwind(panic);
        }
        Ok(Err(error)) => panic!(
            "nas_execution primary={error:?}; nas_close={nas_close:?}; cleanup={cleanup:?}; report_written={}",
            report.is_ok()
        ),
        Ok(Ok(())) => {
            assert!(
                nas_close.is_ok() && cleanup.is_empty(),
                "nas_execution nas_close={nas_close:?}; cleanup={cleanup:?}"
            );
            assert!(report.is_ok(), "nas_execution final report write failed");
        }
    }
}

impl Fixture {
    async fn initialize(&mut self) -> TestResult<()> {
        self.root = Some(
            tempfile::Builder::new()
                .prefix("p25-nas-execution-")
                .tempdir_in("/tmp")?,
        );
        let path = self.root.as_ref().unwrap().path().join("L");
        let host = TroveHost::initialize(b::config(&path)).await?;
        self.nodes.push(Node {
            path,
            id: host.files().owner().identity().to_owned(),
            host,
            closed: false,
            expected_close: None,
        });
        Ok(())
    }

    async fn ready(&mut self, cycle: u8) -> TestResult<Connected> {
        require(
            self.active.is_none() && self.servers.is_empty(),
            "previous lifecycle must be closed",
        )?;
        let server = Server::start(&self.nodes[0].host, &self.bootstrap, &self.nas_node).await?;
        self.servers.push(server);
        let server = &self.servers[0];
        // The filename is coordinator compatibility only: this process is L,
        // never E. Its receiver grants the real N identity obtained at off-init.
        let e_ready = self.exchange.save(&format!("e-ready-{cycle}.json"), &serde_json::json!({
            "schema": "p25-nas-execution-local-ready-v1", "cycle": cycle,
            "role": "retention_target", "execution_node_id": self.nas_node,
            "bootstrap_ref": self.bootstrap_ref, "previous_nas_close_ref": self.last_close,
            "peer": server.peer, "listen": server.listen, "base_url": server.url,
            "data_root": self.nodes[0].path, "trusted_cert_ref": self.bootstrap.local_certificate_ref,
            "token_ref": self.bootstrap.local_token_ref, "reverse_pairing_id": network::SOURCE_PAIR,
            "target_pairing_id": network::TARGET_PAIR,
        }))?;
        self.active = Some(Active {
            cycle,
            e_ready: e_ready.clone(),
            target: None,
        });
        let (input_ref, input) = self.exchange.target(cycle).await?;
        self.active.as_mut().unwrap().target = Some(input.clone());
        require(
            input.schema == "p25-nas-execution-ready-v1"
                && input.role == "execution_and_save"
                && input.cycle == cycle
                && input.e_ready_ref == e_ready,
            "NAS input belongs to another local readiness",
        )?;
        require(
            input.platform == "linux" && !input.source_release_enabled,
            "original physical NAS with source release off required",
        )?;
        require(
            input.nas_init_ref == self.bootstrap.nas_init_ref
                && input.nas_store_ref == self.bootstrap.nas_store_ref
                && input.nas_init_config_ref == self.bootstrap.nas_init_config_ref,
            "NAS Run must use the original initialized store",
        )?;
        input.nas_owner_config_ref.shape()?;
        input.nas_config_transition_ref.shape()?;
        input.nas_deployment_ref.shape()?;
        require(
            input.nas_owner_config_ref.sha256 != input.nas_init_config_ref.sha256,
            "explicit off-init to execution config transition required",
        )?;
        let connected = self.connect_nas(input).await?;
        self.exchange.save(
            &format!("paired-{cycle}.json"),
            &serde_json::json!({
                "schema": "p25-nas-execution-paired-v1", "cycle": cycle,
                "input_ref": input_ref, "e_ready_ref": e_ready, "nas_peer": connected.peer,
                "local_role": "retention_target", "pair_direction": "local_to_nas",
            }),
        )?;
        Ok(connected)
    }

    async fn stop_nas(&mut self) -> TestResult<()> {
        let Some(active) = self.active.clone() else {
            return Ok(());
        };
        let notice = self.exchange.save(
            &format!("close-required-{}.json", active.cycle),
            &serde_json::json!({
                "schema": "p25-nas-execution-close-required-v1", "cycle": active.cycle,
                "e_ready_ref": active.e_ready, "original_owner_only": true,
            }),
        );
        let result =
            self.exchange
                .closed(active.cycle)
                .await
                .and_then(|(reference, close, late)| {
                    let (normal, events) = close_disposition(&active, close)?;
                    Ok((reference, normal, events, late))
                });
        let (reference, normal, events, late) = match result {
            Ok(result) => result,
            Err(error) => {
                eprintln!("nas_execution phase=nas_close invalid_proof=true pending=true");
                // Preserve the failure and every live L resource until the sole
                // Owner can establish an actual disposition; never guess close.
                std::future::pending::<()>().await;
                return Err(error);
            }
        };
        self.last_close = Some(reference);
        self.active = None;
        // Event failures cannot invalidate an already verified close gate, but
        // they do fail the contract. No NAS file is read directly by the caller.
        self.events = None;
        if let Some(reference) = events {
            self.events = Some(reference.read(inputs::JSON_LIMIT)?);
            self.event_refs.push(reference);
        }
        require(
            normal && !late && notice.is_ok() && self.events.is_some(),
            "NAS normal close/event receipt failed or original WAIT exceeded",
        )
    }

    fn intent(&self, nas: &Connected) -> TestResult<PlacementIntent> {
        Ok(PlacementIntent {
            key: PlacementKey {
                execution_node_id: self.nas_node.clone(),
                job: weft_ingest::jobs::JobKey {
                    namespace: "trove".into(),
                    command_id: self.bootstrap.command_id.clone(),
                },
            },
            source_id: nas.input.preflight.source.id.clone(),
            expected_source_revision: nas.input.preflight.source_revision,
            association_id: None,
            artifact: "v1".into(),
            max_file_bytes: 512 * 1024 * 1024,
            expected_root: weft_ingest::jobs::SourceTarget {
                public_metadata: Vec::new(),
                id: "file".into(),
                name: "fixture.bin".into(),
                version: "v1".into(),
                size: Some(self.bootstrap.media.bytes),
                directory: false,
            },
            save_node_ids: vec![self.nas_node.clone(), self.nodes[0].id.clone()],
            processing: Processing::Mp4StreamCopy {
                streams: vec![0, 1],
            },
        }
        .canonical()?)
    }

    async fn run_command(
        &self,
        nas: &Connected,
        key: &PlacementKey,
        cycle: u8,
    ) -> TestResult<trove_management::api::Job> {
        let finished = remote_run(&nas.control, key).await?;
        let wire: control::api::Finished = finished.clone().try_into()?;
        // Save the actual typed completion before propagating its first cause.
        let receipt = self.exchange.save(&format!("run-{cycle}.json"), &wire);
        match finished.into_result() {
            Err(error) => Err(Box::new(RunFailure {
                primary: error,
                receipt: receipt.err(),
            })),
            Ok(job) => {
                receipt?;
                Ok(job)
            }
        }
    }

    fn checkpoint(
        &self,
        cycle: u8,
        nas: &Connected,
        snapshot: &control::Snapshot,
        retention: &RetentionRecord,
        reads: &checks::Reads,
    ) -> TestResult<()> {
        let wire: control::api::Snapshot = snapshot.clone().try_into()?;
        let get_ref = self.exchange.save(&format!("get-{cycle}.json"), &wire)?;
        let artifact = snapshot
            .placement
            .artifact()
            .ok_or(Check("fixed artifact missing"))?;
        let original_ref = self.exchange.save(
            &format!("original-{cycle}.json"),
            &serde_json::json!({
                "schema": "p25-nas-execution-original-v1", "cycle": cycle,
                "node_id": self.nas_node, "publication": artifact.original,
                "full_read": reads.original_nas, "release_enabled": false,
            }),
        )?;
        let output_ref = self.exchange.save(
            &format!("output-{cycle}.json"),
            &serde_json::json!({
                "schema": "p25-nas-execution-output-v1", "cycle": cycle,
                "publication": artifact.output, "saves": snapshot.placement.saves,
                "local_retention": retention, "nas_full_read": reads.output_nas,
                "local_full_read": reads.output_local,
            }),
        )?;
        self.exchange.save(
            &format!("checkpoint-{cycle}.json"),
            &serde_json::json!({
                "schema": "p25-nas-execution-checkpoint-v1", "cycle": cycle,
                "get_ref": get_ref, "original_ref": original_ref, "output_ref": output_ref,
                "nas_peer": nas.peer, "local_peer": self.servers[0].peer,
                "same_library_reopen": cycle == 2, "source_release_enabled": false,
            }),
        )?;
        Ok(())
    }

    async fn exercise(&mut self) -> TestResult<Reopen> {
        self.initialize().await?;
        let nas = self.ready(1).await?;
        let intent = self.intent(&nas)?;
        let submitted = bounded("nas_submit", nas.control.submit(intent.clone())).await?;
        require(
            submitted.intent == intent
                && submitted.artifact().is_none()
                && submitted.release == ReleaseState::Pending,
            "fresh NAS command required",
        )?;
        self.exchange.save("submit-1.json", &submitted)?;
        // One ordinary Run only. No fabricated metadata, pre-sync wait or retry
        // masks the original receiver's first required_applied rejection.
        let job = self.run_command(&nas, &intent.key, 1).await?;
        let completed = bounded("nas_get", nas.control.get(&intent.key)).await?;
        require(
            completed.job == job && completed.execution_failure.is_none(),
            "actual NAS completion/Get mismatch",
        )?;
        let (local_retention, epoch, reads) = checks::verify(self, &nas, &completed).await?;
        self.checkpoint(1, &nas, &completed, &local_retention, &reads)?;
        let first_input = nas.input.clone();
        let first_peer = nas.peer.clone();
        let first_local_peer = self.servers[0].peer.clone();
        drop(nas);
        self.stop_nas().await?;
        let events = self
            .events
            .take()
            .ok_or(Check("NAS event readback required"))?;
        checks::events(&events)?;
        let cleanup = self.close_all().await;
        if !cleanup.is_empty() {
            return Err(Box::new(CleanupErrors(cleanup)));
        }
        Ok(Reopen {
            intent,
            completed,
            local_retention,
            reads,
            epoch,
            events,
            first_input,
            first_peer,
            first_local_peer,
        })
    }

    async fn reopen(&mut self, saved: Reopen) -> TestResult<()> {
        let node = &mut self.nodes[0];
        node.host = TroveHost::open(b::config(&node.path)).await?;
        node.closed = false;
        require(
            node.host.files().owner().identity() == node.id,
            "same local store/Owner required",
        )?;
        let nas = self.ready(2).await?;
        let first = &saved.first_input;
        let input = &nas.input;
        require(
            input.nas_init_ref == first.nas_init_ref
                && input.nas_store_ref == first.nas_store_ref
                && input.nas_deployment_ref == first.nas_deployment_ref
                && input.preflight.source == first.preflight.source
                && input.preflight.source_revision == first.preflight.source_revision
                && input.preflight.plugin_registration_ref
                    == first.preflight.plugin_registration_ref
                && input.preflight.source_mutation_ref == first.preflight.source_mutation_ref,
            "same NAS store/deployment and original Source/registration required",
        )?;
        require(
            nas.peer.node_id == saved.first_peer.node_id
                && nas.peer.service_generation != saved.first_peer.service_generation
                && self.servers[0].peer.node_id == saved.first_local_peer.node_id
                && self.servers[0].peer.service_generation
                    != saved.first_local_peer.service_generation,
            "both original owners must reopen with new service generations",
        )?;
        require(self.intent(&nas)? == saved.intent, "reopen intent changed")?;
        let before = bounded("reopen_get", nas.control.get(&saved.intent.key)).await?;
        require(
            before == saved.completed,
            "reopened durable command changed",
        )?;
        let submitted = bounded("reopen_submit", nas.control.submit(saved.intent.clone())).await?;
        require(
            submitted == saved.completed.placement,
            "completed Submit replay changed placement",
        )?;
        self.exchange.save("submit-2.json", &submitted)?;
        let job = self.run_command(&nas, &saved.intent.key, 2).await?;
        let after = bounded("replay_get", nas.control.get(&saved.intent.key)).await?;
        require(
            after == saved.completed && job == saved.completed.job,
            "completed Run/Get replay changed original command",
        )?;
        let (retention, epoch, reads) = checks::verify(self, &nas, &after).await?;
        require(
            retention == saved.local_retention && epoch == saved.epoch && reads == saved.reads,
            "reopen retention, epoch or full bytes changed",
        )?;
        self.checkpoint(2, &nas, &after, &retention, &reads)?;
        drop(nas);
        self.stop_nas().await?;
        let events = self
            .events
            .as_ref()
            .ok_or(Check("reopened NAS event readback required"))?;
        checks::events(events)?;
        require(
            events == &saved.events,
            "completed replay invoked the NAS fixture again",
        )
    }
}

#[derive(Debug, thiserror::Error)]
#[error("original remote completion: {primary}; receipt_write={receipt:?}")]
struct RunFailure {
    #[source]
    primary: trove_management::Error,
    receipt: Option<BoxError>,
}
#[derive(Debug, thiserror::Error)]
#[error(
    "remote Run observation failed or exceeded original WAIT; original={original:?}; cancelled={cancelled:?}"
)]
struct RunObservation {
    original: Box<trove_management::Result<Finished>>,
    cancelled: Box<trove_management::Result<Finished>>,
}
async fn remote_run(control: &PlacementClient, key: &PlacementKey) -> TestResult<Finished> {
    let future = control.run(
        key,
        RunOptions {
            identity: ExecutionIdentity::Anonymous,
            route: trove_management::api::RouteChoice {
                selection: Some(trove_management::api::route_choice::Selection::Direct(true)),
                ..Default::default()
            },
        },
    );
    tokio::pin!(future);
    match tokio::time::timeout(b::WAIT, &mut future).await {
        Ok(Ok(finished)) => Ok(finished),
        Ok(Err(error)) => {
            let (cancelled, _) = drain("run_transport_cancel", control.cancel_and_wait(key)).await;
            Err(Box::new(RunObservation {
                original: Box::new(Err(error)),
                cancelled: Box::new(cancelled),
            }))
        }
        Err(_) => {
            // Observation timeout does not cancel an admitted execution. Keep
            // the same Run future and explicitly cancel/join its original key.
            let (original, cancelled) = tokio::join!(&mut future, control.cancel_and_wait(key));
            Err(Box::new(RunObservation {
                original: Box::new(original),
                cancelled: Box::new(cancelled),
            }))
        }
    }
}

fn close_disposition(active: &Active, close: NasClose) -> TestResult<(bool, Option<FileRef>)> {
    match close {
        NasClose::NotStarted {
            schema,
            cycle,
            e_ready_ref,
            owner_record_ref,
        } => {
            owner_record_ref.shape()?;
            require(
                schema == "p25-nas-execution-close-v1"
                    && cycle == active.cycle
                    && e_ready_ref == active.e_ready
                    && active.target.is_none(),
                "not-started cannot close an observed NAS run",
            )?;
            Ok((false, None))
        }
        NasClose::Closed {
            schema,
            cycle,
            e_ready_ref,
            nas_run_ref,
            nas_owner_config_ref,
            owner_record_ref,
            normal_close,
            waited,
            resources_closed,
            resources_drained,
            exit_code,
            exited_pid,
            forced,
            fixture_events_ref,
        } => {
            nas_owner_config_ref.shape()?;
            owner_record_ref.shape()?;
            if let Some(reference) = &nas_run_ref {
                reference.shape()?;
            }
            require(
                schema == "p25-nas-execution-close-v1"
                    && cycle == active.cycle
                    && e_ready_ref == active.e_ready,
                "close evidence belongs to another local lifetime",
            )?;
            if let Some(input) = &active.target {
                require(
                    nas_run_ref.as_ref() == Some(&input.nas_run_ref)
                        && nas_owner_config_ref == input.nas_owner_config_ref,
                    "close evidence belongs to another NAS run",
                )?;
            }
            require(
                waited && resources_closed && resources_drained && exited_pid == 0 && !forced,
                "original NAS wait/drain/PG close is still unknown",
            )?;
            Ok((normal_close && exit_code == 0, fixture_events_ref))
        }
    }
}
