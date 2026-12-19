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
    ConnectError,
    file_http::TicketAuthorizer,
    files::FileScopeAuthorizer,
    items::{FileHashAuthorization, ItemSpaceKey},
    peer::{PeerScope, PeerService},
};
use weft_writeback::Phase;

fn is_hex_64(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum WritebackTicketScope {
    Workspace {
        app_id: String,
        workspace_id: String,
        space_epoch: String,
        lineage: Vec<(String, u64)>,
    },
    MountReceipt {
        app_id: String,
        workspace_id: String,
        mount_id: String,
        session_id: String,
    },
    CaptureReceipt {
        app_id: String,
        workspace_id: String,
        command_id: String,
    },
}

async fn find_pending_mount_writeback_session(
    host: &Arc<TroveHost>,
    space: &ItemSpaceKey,
    mount_id: &str,
    hash: &str,
    expected_session: Option<&str>,
) -> std::result::Result<Option<String>, ConnectError> {
    let owner_id = host.files().owner().identity().to_owned();
    let mut after = String::new();
    loop {
        let page = match host.files().writeback_page(after.clone(), 128).await {
            Ok(page) => page,
            Err(weft_file_host::Error::Conflict) => return Ok(None),
            Err(weft_file_host::Error::Closed) => {
                return Err(ConnectError::unavailable("writeback host is closed"));
            }
            Err(_) => {
                return Err(ConnectError::internal(
                    "failed to inspect writeback receipts",
                ));
            }
        };
        if page.mount_id != mount_id || page.space != *space || page.source_node_id != owner_id {
            return Ok(None);
        }
        for snapshot in &page.entries {
            if snapshot.request.space != *space || snapshot.phase != Phase::Published {
                continue;
            }
            if let Some(session_id) = expected_session
                && snapshot.request.session_id != session_id
            {
                continue;
            }
            let Some(pending) = snapshot.pending.as_ref() else {
                continue;
            };
            if pending.remote_acknowledged {
                continue;
            }
            if let Ok(Some(receipt)) = snapshot.published_receipt()
                && receipt.file.hash == hash
            {
                return Ok(Some(snapshot.request.session_id.clone()));
            }
        }
        if page.exhausted || page.through.is_empty() || page.through <= after {
            return Ok(None);
        }
        after = page.through;
    }
}

async fn find_pending_capture_writeback_command(
    host: &Arc<TroveHost>,
    space: &ItemSpaceKey,
    hash: &str,
    expected_command: Option<&str>,
) -> std::result::Result<Option<String>, ConnectError> {
    let store = host.management().store.clone();
    let mut after = String::new();
    loop {
        let page = store
            .pending_capture_writebacks(space, &after, 128)
            .await
            .map_err(|_| ConnectError::internal("failed to inspect capture writebacks"))?;
        for (command_id, receipt) in page.entries {
            if let Some(expected) = expected_command
                && command_id != expected
            {
                continue;
            }
            if receipt.file.hash == hash {
                return Ok(Some(command_id));
            }
        }
        let Some(next) = page.next else {
            return Ok(None);
        };
        if next <= after {
            return Ok(None);
        }
        after = next;
    }
}

/// Strictly scope the Mac writeback LAN listener to `space` and `mount_id`:
/// allow ONLY blobs bound to (1) a live Ready File Item or live derived-media
/// lineage in `space`, (2) an unacknowledged published mount writeback receipt
/// for `(space, mount_id)`, or (3) an unacknowledged published browser-capture
/// writeback receipt in `space`.
fn writeback_file_authorizers(
    host: Arc<TroveHost>,
    space: ItemSpaceKey,
    mount_id: String,
) -> (FileScopeAuthorizer, TicketAuthorizer) {
    let rpc_host = host.clone();
    let rpc_space = space.clone();
    let rpc_mount_id = mount_id.clone();
    let authorize: FileScopeAuthorizer = Arc::new(move |_ctx, hash| {
        let host = rpc_host.clone();
        let space = rpc_space.clone();
        let mount_id = rpc_mount_id.clone();
        let hash = hash.to_owned();
        Box::pin(async move {
            if !is_hex_64(&hash) {
                return Err(ConnectError::invalid_argument(
                    "hash must be 64 lowercase hexadecimal characters",
                ));
            }
            let owner = host.files().owner();
            let scope = if let Some(auth) = owner
                .authorize_ready_file_hash(space.clone(), hash.clone())
                .await?
            {
                WritebackTicketScope::Workspace {
                    app_id: space.app_id,
                    workspace_id: space.workspace_id,
                    space_epoch: auth.space_epoch,
                    lineage: auth.lineage,
                }
            } else if let Some(session_id) =
                find_pending_mount_writeback_session(&host, &space, &mount_id, &hash, None).await?
            {
                WritebackTicketScope::MountReceipt {
                    app_id: space.app_id,
                    workspace_id: space.workspace_id,
                    mount_id,
                    session_id,
                }
            } else if let Some(command_id) =
                find_pending_capture_writeback_command(&host, &space, &hash, None).await?
            {
                WritebackTicketScope::CaptureReceipt {
                    app_id: space.app_id,
                    workspace_id: space.workspace_id,
                    command_id,
                }
            } else {
                return Err(ConnectError::permission_denied(
                    "blob is not authorized for this writeback workspace",
                ));
            };
            let encoded = serde_json::to_string(&scope)
                .map_err(|_| ConnectError::internal("failed to encode writeback ticket scope"))?;
            Ok(Some(encoded))
        })
    });

    let ticket_authorizer: TicketAuthorizer = Arc::new(move |hash, bound_scope| {
        let host = host.clone();
        let space = space.clone();
        let mount_id = mount_id.clone();
        let parsed =
            bound_scope.and_then(|raw| serde_json::from_str::<WritebackTicketScope>(raw).ok());
        let hash = hash.to_owned();
        Box::pin(async move {
            let Some(bound) = parsed else {
                return false;
            };
            if !is_hex_64(&hash) {
                return false;
            }
            match bound {
                WritebackTicketScope::Workspace {
                    app_id,
                    workspace_id,
                    space_epoch,
                    lineage,
                } => {
                    if app_id != space.app_id || workspace_id != space.workspace_id {
                        return false;
                    }
                    let expected = FileHashAuthorization {
                        space_epoch,
                        lineage,
                    };
                    host.files()
                        .owner()
                        .verify_file_hash_authorization(space, hash, expected)
                        .await
                        .unwrap_or(false)
                }
                WritebackTicketScope::MountReceipt {
                    app_id,
                    workspace_id,
                    mount_id: bound_mount,
                    session_id,
                } => {
                    if app_id != space.app_id
                        || workspace_id != space.workspace_id
                        || bound_mount != mount_id
                    {
                        return false;
                    }
                    find_pending_mount_writeback_session(
                        &host,
                        &space,
                        &mount_id,
                        &hash,
                        Some(&session_id),
                    )
                    .await
                    .ok()
                    .flatten()
                    .is_some()
                }
                WritebackTicketScope::CaptureReceipt {
                    app_id,
                    workspace_id,
                    command_id,
                } => {
                    if app_id != space.app_id || workspace_id != space.workspace_id {
                        return false;
                    }
                    find_pending_capture_writeback_command(&host, &space, &hash, Some(&command_id))
                        .await
                        .ok()
                        .flatten()
                        .is_some()
                }
            }
        })
    });

    (authorize, ticket_authorizer)
}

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
            let (authorize, ticket_authorizer) =
                writeback_file_authorizers(host.clone(), space.clone(), mount_id.clone());
            let lan = host
                .files()
                .with_lan_files_authorized(lan, authorize, ticket_authorizer)?;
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
