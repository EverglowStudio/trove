//! A role-owned same-CAS listener and coordinator, drained before native close.
use super::{
    Completion, completion,
    config::MacConfig,
    coordinator::{self, Coordinator},
    mismatch,
    observation::{self, Observation},
    types::PeerInstance,
};
use crate::host_support::{Error, Result};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::instrument::WithSubscriber;
use trove_host::TroveHost;
use weft_core::{
    items::ItemSpaceKey,
    peer::{PeerScope, PeerService},
};

#[derive(Default)]
struct Admission {
    closing: bool,
    coordinator: Option<Arc<Coordinator>>,
}

struct Services {
    // Retain the original host through listener/coordinator drain on observer drop.
    host: Arc<TroveHost>,
    config: MacConfig,
    identity: PeerInstance,
    space: ItemSpaceKey,
    mount_id: String,
    pairing_id: String,
    admission: Mutex<Admission>,
    changed: Notify,
    server_stop: weft_core::CancellationToken,
    server_done: Completion,
    observations: Arc<Observation>,
}

pub struct MacRole {
    pub listen: SocketAddr,
    services: Arc<Services>,
    stop: CancellationToken,
    done: Completion,
}

impl MacRole {
    pub async fn listen(
        host: Arc<TroveHost>,
        config: MacConfig,
        space: ItemSpaceKey,
        mount_id: String,
        pairing_id: String,
    ) -> Result<Arc<Self>> {
        tokio::spawn(async move {
            config.validate()?;
            if host.files().owner().identity() != config.expected_mac_node_id
                || space.app_id != "trove" || !super::types::component(&space.workspace_id)
                || !super::types::uuid(&mount_id) || !super::types::component(&pairing_id)
            { return Err(mismatch()); }
            let input = config.clone();
            let lan = tokio::task::spawn_blocking(move || input.lan()).await??;
            let lan = host.files().with_lan_files(lan)?;
            let peer = PeerService::new(host.files().owner(), PeerScope {
                app_id: space.app_id.clone(), workspace_id: space.workspace_id.clone(),
            }).map_err(|_| mismatch())?;
            let identity = peer.identity();
            let identity = PeerInstance { node_id: identity.node_id, service_generation: identity.service_generation };
            let observations = Observation::new(host.files(), identity.clone(), space.clone(), mount_id.clone());
            let router = peer.register(weft_core::rpc::router(
                weft_core::rpc::Handler::for_workspace(
                    host.files().owner(),
                    false,
                    space.app_id.clone(),
                    space.workspace_id.clone(),
                ),
            ));
            let router = observation::register(observations.clone(), router);
            let listener = tokio::net::TcpListener::bind(config.listen).await
                .map_err(|e| Error::io("bind Mac file listener", e))?;
            let listen = listener.local_addr().map_err(|e| Error::io("Mac file listener address", e))?;
            let server_stop = weft_core::CancellationToken::new();
            let stopped = server_stop.clone();
            let dispatch = host.files().logging().dispatch();
            let server = tokio::spawn(async move {
                weft_core::lan::serve_lan_service(
                    listener, weft_core::rpc::configured_service(router), stopped, lan,
                ).await.map_err(|e| Error::io("Mac TLS file server", e))
            }.with_subscriber(dispatch));
            // No await between spawning the listener and owning its shared join.
            let services = Arc::new(Services {
                host, config, identity, space, mount_id, pairing_id,
                admission: Mutex::new(Admission::default()), changed: Notify::new(),
                server_stop, server_done: completion(server),
                observations,
            });
            let stop = CancellationToken::new();
            let owned = services.clone();
            let cancelled = stop.clone();
            let task = tokio::spawn(async move {
                let result = loop {
                    let notified = owned.changed.notified();
                    let coordinator = owned.admission.lock().expect("Mac role admission").coordinator.clone();
                    tokio::select! { biased;
                        _ = cancelled.cancelled() => break Ok(()),
                        result = owned.server_done.clone() => break result.and(Err(Error::Invalid("Mac file server stopped unexpectedly"))),
                        result = async {
                            match coordinator {
                                Some(coordinator) => coordinator.wait_stopped().await,
                                None => futures::future::pending().await,
                            }
                        } => break result.and(Err(Error::Invalid("writeback coordinator stopped unexpectedly"))),
                        _ = notified => {},
                    }
                };
                owned.observations.begin_close();
                let coordinator = {
                    let mut admission = owned.admission.lock().expect("Mac role shutdown");
                    admission.closing = true;
                    admission.coordinator.clone()
                };
                let drained = match coordinator { Some(coordinator) => coordinator.close().await, None => Ok(()) };
                owned.server_stop.cancel();
                let server = owned.server_done.clone().await;
                let reads = owned.observations.drain().await;
                Error::combine(result, Error::combine(drained, Error::combine(server, reads)))
            });
            Ok(Arc::new(Self { listen, services, stop, done: completion(task) }))
        }).await?
    }

    /// Call only after the original FileHost mount has opened and recovered writeback.
    pub fn start_coordinator(&self) -> Result<tokio::sync::watch::Receiver<coordinator::Status>> {
        let mut admission = self.services.admission.lock().expect("Mac role admission");
        if admission.closing || self.stop.is_cancelled() {
            return Err(super::cancelled());
        }
        if admission.coordinator.is_some() {
            return Err(mismatch());
        }
        let coordinator = Coordinator::start(
            &self.services.host,
            coordinator::Config {
                source: self.services.identity.clone(),
                target_node_id: self.services.config.expected_nas_node_id.clone(),
                pairing_id: self.services.pairing_id.clone(),
                mount_id: self.services.mount_id.clone(),
                space: self.services.space.clone(),
            },
            self.services.observations.clone(),
        )?;
        let status = coordinator.status();
        admission.coordinator = Some(coordinator);
        self.services.changed.notify_one();
        Ok(status)
    }

    pub async fn close(&self) -> Result<()> {
        self.services.observations.begin_close();
        self.stop.cancel();
        self.done.clone().await
    }
    pub fn identity(&self) -> PeerInstance {
        self.services.identity.clone()
    }
    pub fn observations(&self) -> Arc<Observation> {
        self.services.observations.clone()
    }
    pub async fn wait_stopped(&self) -> Result<()> {
        self.done.clone().await
    }
}

impl Drop for MacRole {
    fn drop(&mut self) {
        self.services.observations.begin_close();
        self.stop.cancel();
    }
}
