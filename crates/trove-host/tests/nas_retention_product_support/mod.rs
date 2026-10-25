mod checks;
mod inputs;
// Reuse the accepted implementation, including every original wait/cancel/join
// and cleanup error path. The source-only package does not copy or edit it.
#[path = "../composed_placement_support/lifecycle.rs"]
mod lifecycle;
mod network;

use crate::{media, placement_support as b};
use futures::FutureExt;
use inputs::{Bootstrap, Exchange, NasClose, TargetInput, require};
use lifecycle::{Check, CleanupErrors, bounded, execution, refusal};
use network::{Meter, Server};
use std::{panic::AssertUnwindSafe, path::PathBuf, sync::Arc};
use trove_host::{
    TroveHost,
    execution_placement::{ExecutionPlacement, replication::RetentionTarget},
};
use trove_management::placement::{
    FixedArtifact, PlacementIntent, PlacementKey, PlacementSnapshot, Processing, PublishedFile,
    ReleaseState, release::Refusal, retention::*,
};
use weft_core::client::Client;
use weft_plugin_host::{Endpoint, Executable, Registration};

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
    target: Option<TargetInput>,
}
struct Reopen {
    intent: PlacementIntent,
    artifact: FixedArtifact,
    publications: [weft_ingest::JobRecord; 2],
    released: PlacementSnapshot,
    after: RetentionRecord,
    epoch: String,
    events: Vec<u8>,
    first_input: TargetInput,
    first_peer: network::PeerFact,
    first_e_peer: network::PeerFact,
}
struct Fixture {
    root: Option<tempfile::TempDir>,
    h: Option<b::Harness>,
    nodes: Vec<Node>,
    remux: Option<Arc<trove_host::remote_remux::RemoteRemux>>,
    servers: Vec<Server>,
    clients: Vec<Client>,
    routes: Vec<Arc<Meter>>,
    bootstrap: Bootstrap,
    bootstrap_ref: FileRef,
    exchange: Exchange,
    active: Option<Active>,
    last_close: Option<FileRef>,
}

pub fn bootstrap_ref() -> FileRef {
    inputs::bootstrap_ref().expect("explicit bounded private bootstrap ref")
}

pub async fn run(bootstrap_ref: FileRef) {
    let bootstrap = inputs::bootstrap(&bootstrap_ref).expect("fixed bootstrap input");
    let exchange =
        Exchange::new(&bootstrap.exchange_dir).expect("new exclusive exchange directory");
    let mut fixture = Fixture {
        root: None,
        h: None,
        nodes: Vec::new(),
        remux: None,
        servers: Vec::new(),
        clients: Vec::new(),
        routes: Vec::new(),
        bootstrap,
        bootstrap_ref,
        exchange,
        active: None,
        last_close: None,
    };
    let primary = AssertUnwindSafe(async {
        let saved = fixture.exercise().await?;
        fixture.reopen(saved).await
    })
    .catch_unwind()
    .await;
    // A remote Client close is never used as a remote Management/PG join ACK.
    // This barrier also runs after the first business error or assertion panic.
    let nas_close = fixture.stop_nas().await;
    let cleanup = fixture.close_all().await;
    let pass = matches!(&primary, Ok(Ok(()))) && nas_close.is_ok() && cleanup.is_empty();
    let report = fixture.exchange.save(
        "result.json",
        &serde_json::json!({
            "schema": "p25-nas-product-result-v1", "pass": pass,
            "business_ok": matches!(&primary, Ok(Ok(()))), "nas_close_ok": nas_close.is_ok(),
            "e_cleanup_errors": cleanup.len(), "bootstrap_ref": fixture.bootstrap_ref,
            "last_nas_close_ref": fixture.last_close,
        }),
    );
    match primary {
        Err(panic) => {
            eprintln!(
                "nas_product original_panic=true nas_close={nas_close:?} cleanup={cleanup:?} report_written={}",
                report.is_ok()
            );
            std::panic::resume_unwind(panic);
        }
        Ok(Err(error)) => panic!(
            "nas_product primary={error:?}; nas_close={nas_close:?}; cleanup={cleanup:?}; report_written={}",
            report.is_ok()
        ),
        Ok(Ok(())) => {
            assert!(
                nas_close.is_ok() && cleanup.is_empty(),
                "nas_product nas_close={nas_close:?}; cleanup={cleanup:?}"
            );
            assert!(report.is_ok(), "nas_product final report write failed");
        }
    }
}

impl Fixture {
    async fn initialize(&mut self, content: &[u8]) -> TestResult<()> {
        self.root = Some(
            tempfile::Builder::new()
                .prefix("p25-nas-product-")
                .tempdir_in("/tmp")?,
        );
        let root = self.root.as_ref().unwrap().path().to_owned();
        let input = root.join("input");
        let events = root.join("events");
        std::fs::write(&input, content)?;
        std::fs::write(&events, b"")?;
        let path = root.join("E");
        let host = TroveHost::initialize(b::config(&path)).await?;
        self.nodes.push(Node {
            path,
            id: host.files().owner().identity().to_owned(),
            host: host.clone(),
            closed: false,
            expected_close: None,
        });
        // The original SDK child, weft-ingest registration, budgets and Host ownership.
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

    async fn ready(&mut self, cycle: u8) -> TestResult<network::Connected> {
        require(
            self.active.is_none() && self.servers.is_empty(),
            "previous lifecycle must be closed",
        )?;
        let server = Server::start(&self.nodes[0].host, &self.bootstrap).await?;
        self.servers.push(server);
        let server = &self.servers[0];
        let e_ready = self.exchange.save(&format!("e-ready-{cycle}.json"), &serde_json::json!({
            "schema": "p25-nas-product-e-ready-v1", "cycle": cycle,
            "bootstrap_ref": self.bootstrap_ref, "previous_nas_close_ref": self.last_close,
            "peer": server.peer, "listen": server.listen, "base_url": server.url,
            "data_root": self.nodes[0].path, "trusted_cert_ref": self.bootstrap.e_certificate_ref,
            "token_ref": self.bootstrap.e_token_ref, "reverse_pairing_id": network::REVERSE,
            "target_pairing_id": network::PAIR,
        }))?;
        // Nothing fallible/awaiting between publication and retaining this gate.
        self.active = Some(Active {
            cycle,
            e_ready: e_ready.clone(),
            target: None,
        });
        let (input_ref, input) = self.exchange.target(cycle).await?;
        // A delivered Run binding remains owned even if a later check fails.
        self.active.as_mut().unwrap().target = Some(input.clone());
        require(
            input.schema == "p25-nas-product-target-v1"
                && input.cycle == cycle
                && input.e_ready_ref == e_ready,
            "target input is bound to another readiness",
        )?;
        require(
            input.platform == "linux" && !input.source_release_enabled,
            "NAS must be a Linux target only",
        )?;
        require(
            input.nas_init_ref == self.bootstrap.nas_init_ref
                && input.nas_store_ref == self.bootstrap.nas_store_ref,
            "NAS Run must use the original initialized store",
        )?;
        input.nas_owner_config_ref.shape()?;
        input.nas_config_transition_ref.shape()?;
        require(
            input.nas_init_config_ref == self.bootstrap.nas_init_config_ref
                && input.nas_owner_config_ref.sha256 != input.nas_init_config_ref.sha256,
            "explicit fixed InitConfig to RunConfig transition required",
        )?;
        input.nas_deployment_ref.shape()?;
        let target = self.connect_target(input).await?;
        self.exchange.save(
            &format!("paired-{cycle}.json"),
            &serde_json::json!({
                "schema": "p25-nas-product-paired-v1", "cycle": cycle,
                "input_ref": input_ref, "e_ready_ref": e_ready, "nas_peer": target.peer,
            }),
        )?;
        Ok(target)
    }

    async fn stop_nas(&mut self) -> TestResult<()> {
        let Some(active) = self.active.clone() else {
            return Ok(());
        };
        let notice = self.exchange.save(
            &format!("close-required-{}.json", active.cycle),
            &serde_json::json!({
                "schema": "p25-nas-product-close-required-v1", "cycle": active.cycle,
                "e_ready_ref": active.e_ready, "original_owner_only": true,
            }),
        );
        let result =
            self.exchange
                .closed(active.cycle)
                .await
                .and_then(|(reference, close, late)| {
                    let normal = close_disposition(&active, close)?;
                    Ok((reference, normal, late))
                });
        let (reference, normal, late) = match result {
            Ok(result) => result,
            Err(error) => {
                // Unsafe/unknown remote disposition: preserve the first failure
                // and every live E resource. No refresh, kill or pretend close.
                eprintln!("nas_product phase=nas_close invalid_proof=true pending=true");
                std::future::pending::<()>().await;
                return Err(error);
            }
        };
        self.last_close = Some(reference);
        self.active = None;
        require(
            normal && !late && notice.is_ok(),
            "NAS normal close failed, exceeded WAIT, or close notice failed",
        )
    }

    async fn exercise(&mut self) -> TestResult<Reopen> {
        let content = media::sample();
        self.initialize(&content).await?;
        let target = self.ready(1).await?;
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
        intent.save_node_ids = vec![target.peer.node_id.clone()];
        assert_ne!(intent.key.execution_node_id, target.peer.node_id);
        let plain = e.execution_placement()?;
        plain.submit(intent.clone()).await?;
        execution(&plain, &intent.key, false, "processing").await??;
        let fixed = plain.snapshot(&intent.key).await?;
        assert_eq!(fixed.intent, intent);
        assert_eq!(fixed.release, ReleaseState::Pending);
        assert_eq!(fixed.saves.len(), 1);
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
        bounded("remux_close", async {
            self.remux
                .as_ref()
                .unwrap()
                .close()
                .await
                .map_err(trove_host::remote_remux::host_error)
        })
        .await?;
        target.wait_metadata(&artifact).await?;
        let epoch = e
            .files()
            .owner()
            .item_state(artifact.output.space().clone())
            .await?
            .epoch;
        let control = self.control()?;
        execution(&control, &intent.key, false, "save_continuation").await??;
        let retained = control.snapshot(&intent.key).await?;
        assert_eq!(retained.artifact(), Some(&artifact));
        assert_eq!(retained.intent, intent);
        assert_eq!(retained.release, ReleaseState::Pending);
        let before = target.retention(&retained, &epoch).await?;
        self.route_counts(1);
        assert_eq!(self.provider_counts(), counts);
        assert_eq!(checks::publications(&e, &artifact).await?, publications);
        // Existing successful same-key idempotency assertion, never fail retry.
        execution(&control, &intent.key, false, "ordinary_retry").await??;
        assert_eq!(control.snapshot(&intent.key).await?, retained);
        assert_eq!(target.retention(&retained, &epoch).await?, before);
        self.route_counts(1);
        assert_eq!(self.provider_counts(), counts);
        assert_eq!(checks::publications(&e, &artifact).await?, publications);

        let result = execution(&control, &intent.key, true, "release").await?;
        if artifact.original.file.hash == artifact.output.file.hash {
            let error = result.expect_err("same-hash original remains a separate obligation");
            self.nodes[0].expected_close = Some((Refusal::SharedReference, error.id.clone()));
            assert!(refusal(&error.cause, Refusal::SharedReference));
            self.route_counts(1);
            assert_eq!(control.snapshot(&intent.key).await?, retained);
            assert_eq!(target.retention(&retained, &epoch).await?, before);
            checks::local(&e, &artifact.original).await?;
            checks::local(&e, &artifact.output).await?;
            return Err(Box::new(Check(
                "input blocker: SharedReference preserved; actual E release not demonstrated",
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
        let after = target.retention(&released, &epoch).await?;
        assert_eq!(record.receipts.len(), 1);
        assert_eq!(before.request, after.request);
        assert!(after.revision > before.revision);
        assert!(
            after.current_receipt()?.retained_revision
                > before.current_receipt()?.retained_revision
        );
        assert_eq!(record.receipts, vec![after.current_receipt()?.clone()]);
        self.route_counts(2);
        checks::local(&e, &artifact.original).await?;
        checks::missing(&e, &artifact.output).await?;
        target.full_read(&artifact.output).await?;
        checks::missing(&e, &artifact.output).await?;
        assert_eq!(self.provider_counts(), counts);
        assert_eq!(checks::publications(&e, &artifact).await?, publications);
        assert_eq!(target.retention(&released, &epoch).await?, after);
        let events = std::fs::read(&self.h.as_ref().unwrap().events)?;
        self.exchange.save("checkpoint-1.json", &serde_json::json!({
            "schema": "p25-nas-product-checkpoint-v1", "cycle": 1, "released": released,
            "retention": after, "nas_peer": target.peer, "full_read": true, "e_output_missing": true,
        }))?;
        let first_input = target.input.clone();
        let first_peer = target.peer.clone();
        let first_e_peer = self.servers[0].peer.clone();
        drop(target);
        drop(control);
        drop(plain);
        drop(e);
        self.stop_nas().await?;
        let cleanup = self.close_all().await;
        if !cleanup.is_empty() {
            return Err(Box::new(CleanupErrors(cleanup)));
        }
        Ok(Reopen {
            intent,
            artifact,
            publications,
            released,
            after,
            epoch,
            events,
            first_input,
            first_peer,
            first_e_peer,
        })
    }

    async fn reopen(&mut self, saved: Reopen) -> TestResult<()> {
        let Reopen {
            intent,
            artifact,
            publications,
            released,
            after,
            epoch,
            events,
            first_input,
            first_peer,
            first_e_peer,
        } = saved;
        let node = &mut self.nodes[0];
        let host = TroveHost::open(b::config(&node.path)).await?;
        node.host = host;
        node.closed = false;
        node.expected_close = None;
        assert_eq!(node.host.files().owner().identity(), node.id);
        self.h.as_mut().unwrap().host = node.host.clone();
        let e = node.host.clone();
        let reopened = e.execution_placement()?.snapshot(&intent.key).await?;
        assert_eq!(reopened, released);
        assert_eq!(
            e.files()
                .owner()
                .item_state(artifact.output.space().clone())
                .await?
                .epoch,
            epoch
        );
        assert_eq!(checks::publications(&e, &artifact).await?, publications);
        checks::local(&e, &artifact.original).await?;
        checks::missing(&e, &artifact.output).await?;
        let target = self.ready(2).await?;
        require(
            target.input.nas_init_ref == first_input.nas_init_ref
                && target.input.nas_owner_config_ref == first_input.nas_owner_config_ref
                && target.input.nas_config_transition_ref == first_input.nas_config_transition_ref
                && target.input.nas_deployment_ref == first_input.nas_deployment_ref,
            "reopen must bind the original Init, config and deployment refs",
        )?;
        assert_eq!(target.peer.node_id, first_peer.node_id);
        assert_ne!(
            target.peer.service_generation,
            first_peer.service_generation
        );
        assert_eq!(self.servers[0].peer.node_id, first_e_peer.node_id);
        assert_ne!(
            self.servers[0].peer.service_generation,
            first_e_peer.service_generation
        );
        // No init, provider registration, worker, Ensure or release after reopen.
        assert_eq!(target.retention(&reopened, &epoch).await?, after);
        target.full_read(&artifact.output).await?;
        checks::missing(&e, &artifact.output).await?;
        self.route_counts(0);
        assert_eq!(target.retention(&reopened, &epoch).await?, after);
        assert_eq!(checks::publications(&e, &artifact).await?, publications);
        assert_eq!(std::fs::read(&self.h.as_ref().unwrap().events)?, events);
        self.exchange.save(
            "checkpoint-2.json",
            &serde_json::json!({
                "schema": "p25-nas-product-checkpoint-v1", "cycle": 2,
                "released": reopened, "retention": after, "nas_peer": target.peer,
                "same_library_reopen": true, "full_read": true, "e_output_missing": true,
            }),
        )?;
        Ok(())
    }
}

// This is a normalized receipt from the existing main owner, not evidence
// produced by Client.close or inferred from connection loss by this caller.
fn close_disposition(active: &Active, close: NasClose) -> TestResult<bool> {
    match close {
        NasClose::NotStarted {
            schema,
            cycle,
            e_ready_ref,
            owner_record_ref,
        } => {
            owner_record_ref.shape()?;
            require(
                schema == "p25-nas-product-close-v1"
                    && cycle == active.cycle
                    && e_ready_ref == active.e_ready
                    && active.target.is_none(),
                "not-started cannot close an observed NAS run",
            )?;
            Ok(false)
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
        } => {
            nas_owner_config_ref.shape()?;
            owner_record_ref.shape()?;
            if let Some(reference) = &nas_run_ref {
                reference.shape()?;
            }
            require(
                schema == "p25-nas-product-close-v1"
                    && cycle == active.cycle
                    && e_ready_ref == active.e_ready,
                "close evidence belongs to another E lifetime",
            )?;
            if let Some(target) = &active.target {
                require(
                    nas_run_ref.as_ref() == Some(&target.nas_run_ref)
                        && nas_owner_config_ref == target.nas_owner_config_ref,
                    "close evidence belongs to another NAS run",
                )?;
            }
            require(
                waited && resources_closed && resources_drained && exited_pid == 0 && !forced,
                "original NAS wait/drain/close is still unknown",
            )?;
            // A drained failing close releases the gate but permanently fails.
            Ok(normal_close && exit_code == 0)
        }
    }
}
