use std::path::Path;

use tokio::{
    net::unix::{OwnedReadHalf, OwnedWriteHalf},
    sync::{mpsc, oneshot},
};
use uuid::Uuid;

use super::*;
use crate::native::{
    BridgeAction, BridgeAttachFrame, BridgeErrorCode, BridgeNodeKind, BridgePreferencesStore,
    BridgeRequestFrame, BridgeResponseFrame, BridgeResponseKind, BridgeResult, BridgeStateFrame,
    BridgeStateSnapshot, SubscriptionBlockReason,
    bridge::{
        BRIDGE_STATE_FRESHNESS_MS, BridgeStateAck, evaluate_subscription_eligibility,
        load_configured_nodes, reveal_in_finder,
    },
};

pub(super) async fn state_connection(
    mut reader: OwnedReadHalf,
    mut writer: OwnedWriteHalf,
    browser_id: &str,
    commands: mpsc::Sender<Command>,
    first: BridgeStateFrame,
) -> Result<(), Error> {
    let owner = Uuid::now_v7();
    let result = async {
        let mut next = Some(first);
        loop {
            let Some(frame) = next.take() else {
                return Ok(());
            };
            frame.validate(browser_id, wire::now()?)?;
            let mut ack = BridgeStateAck {
                host_instance_id: frame.host_instance_id.clone(),
                sequence: frame.sequence,
                error: None,
            };
            let (reply, received) = oneshot::channel();
            commands
                .send(Command::BridgeState {
                    owner,
                    frame,
                    reply,
                })
                .await
                .map_err(|_| Error::Disconnected)?;
            ack.error = received.await.map_err(|_| Error::Disconnected)?.err();
            framing::write(&mut writer, &ack, MAX_CONTROL_BYTES).await?;
            if let Some(error) = ack.error {
                return Err(error);
            }
            next = match tokio::time::timeout(
                Duration::from_millis(BRIDGE_STATE_FRESHNESS_MS),
                framing::read::<_, NativeMessage>(&mut reader, MAX_CONTROL_BYTES),
            )
            .await
            .map_err(|_| Error::Expired)??
            {
                Some(NativeMessage::BridgeState(frame)) => Some(frame),
                None => None,
                Some(_) => return Err(Error::Protocol),
            };
        }
    }
    .await;
    let cleanup = commands
        .send(Command::BridgeStateEnded { owner })
        .await
        .map_err(|_| Error::Disconnected);
    result.and(cleanup)
}

pub(super) async fn controller_connection(
    mut reader: OwnedReadHalf,
    mut writer: OwnedWriteHalf,
    commands: mpsc::Sender<Command>,
    attach: BridgeAttachFrame,
) -> Result<(), Error> {
    if attach.version != 1 {
        return Err(Error::Protocol);
    }
    wire::uuid(&attach.controller_id)?;
    let owner = Uuid::now_v7();
    let (forward_tx, mut forward_rx) = mpsc::channel::<BridgeRequestFrame>(16);
    commands
        .send(Command::BridgeControllerAttached {
            owner,
            forward: forward_tx,
        })
        .await
        .map_err(|_| Error::Disconnected)?;

    let result = async {
        loop {
            tokio::select! {
                biased;
                request = forward_rx.recv() => {
                    let Some(request) = request else { return Ok(()); };
                    framing::write(&mut writer, &request, MAX_FRAME_BYTES).await?;
                }
                response = framing::read::<_, BridgeResponseFrame>(&mut reader, MAX_FRAME_BYTES) => {
                    let Some(response) = response? else { return Ok(()); };
                    commands
                        .send(Command::BridgeResponse { owner, response })
                        .await
                        .map_err(|_| Error::Disconnected)?;
                }
            }
        }
    }
    .await;
    let cleanup = commands
        .send(Command::BridgeControllerDetached { owner })
        .await
        .map_err(|_| Error::Disconnected);
    result.and(cleanup)
}

pub(super) struct BridgeHub {
    browser_id: String,
    prefs_store: BridgePreferencesStore,
    configured_nodes: Vec<crate::native::BridgeNode>,
    active_state: Option<(Uuid, BridgeStateFrame)>,
    controller: Option<(Uuid, mpsc::Sender<BridgeRequestFrame>)>,
    inflight_requests: HashMap<String, Uuid>,
}

impl BridgeHub {
    pub fn new(browser_id: String, directory: &Path) -> Self {
        Self {
            browser_id,
            prefs_store: BridgePreferencesStore::in_directory(directory),
            configured_nodes: load_configured_nodes(directory),
            active_state: None,
            controller: None,
            inflight_requests: HashMap::new(),
        }
    }

    pub fn current_snapshot(&self) -> BridgeStateSnapshot {
        let mut snapshot = if let Some((_, frame)) = &self.active_state {
            frame.state.clone()
        } else {
            BridgeStateSnapshot {
                host_connected: self.controller.is_some(),
                nodes: self.configured_nodes.clone(),
                preferences: self.prefs_store.load(),
                jobs: Vec::new(),
            }
        };
        let saved = self.prefs_store.load();
        if saved.capture_target_node_id.is_some() {
            snapshot.preferences.capture_target_node_id = saved.capture_target_node_id;
        }
        if saved.subscription_target_node_id.is_some() {
            snapshot.preferences.subscription_target_node_id = saved.subscription_target_node_id;
        }
        snapshot
    }

    pub fn accept_state(
        &mut self,
        owner: Uuid,
        mut frame: BridgeStateFrame,
        reply: oneshot::Sender<Result<(), Error>>,
        outgoing: &mpsc::Sender<Outgoing>,
    ) -> Result<(), Error> {
        let checked = frame
            .validate(&self.browser_id, wire::now()?)
            .and_then(|()| {
                if let Some((current, previous)) = &self.active_state {
                    if *current != owner {
                        return Err(Error::Busy);
                    }
                    if previous.host_instance_id != frame.host_instance_id
                        || frame.sequence <= previous.sequence
                    {
                        return Err(Error::Protocol);
                    }
                } else if frame.sequence != 1 {
                    return Err(Error::Protocol);
                }
                Ok(())
            });
        if let Err(error) = checked {
            let _ = reply.send(Err(error));
            return Ok(());
        }
        let saved = self.prefs_store.load();
        if saved.capture_target_node_id.is_some() {
            frame.state.preferences.capture_target_node_id = saved.capture_target_node_id;
        }
        if saved.subscription_target_node_id.is_some() {
            frame.state.preferences.subscription_target_node_id = saved.subscription_target_node_id;
        }
        self.active_state = Some((owner, frame.clone()));
        outgoing
            .try_send(Outgoing {
                message: NativeMessage::BridgeState(frame),
                delivered: Some(reply),
                limit: MAX_CONTROL_BYTES,
            })
            .map_err(|_| Error::Disconnected)
    }

    pub fn state_ended(
        &mut self,
        owner: Uuid,
        outgoing: &mpsc::Sender<Outgoing>,
    ) -> Result<(), Error> {
        if !self
            .active_state
            .as_ref()
            .is_some_and(|(current, _)| *current == owner)
        {
            return Ok(());
        }
        let (_, previous) = self.active_state.take().ok_or(Error::Protocol)?;
        let snapshot = BridgeStateSnapshot {
            host_connected: false,
            nodes: self.configured_nodes.clone(),
            preferences: self.prefs_store.load(),
            jobs: Vec::new(),
        };
        let frame = snapshot.frame(
            &self.browser_id,
            &previous.host_instance_id,
            previous.sequence.checked_add(1).ok_or(Error::Protocol)?,
            wire::now()?,
        )?;
        outgoing
            .try_send(Outgoing {
                message: NativeMessage::BridgeState(frame),
                delivered: None,
                limit: MAX_CONTROL_BYTES,
            })
            .map_err(|_| Error::Disconnected)
    }

    pub fn attach_controller(&mut self, owner: Uuid, forward: mpsc::Sender<BridgeRequestFrame>) {
        self.controller = Some((owner, forward));
    }

    pub fn detach_controller(
        &mut self,
        owner: Uuid,
        outgoing: &mpsc::Sender<Outgoing>,
    ) -> Result<(), Error> {
        if self
            .controller
            .as_ref()
            .is_some_and(|(current, _)| *current == owner)
        {
            self.controller = None;
            let orphaned: Vec<String> = self
                .inflight_requests
                .iter()
                .filter_map(|(req_id, req_owner)| (*req_owner == owner).then_some(req_id.clone()))
                .collect();
            for req_id in orphaned {
                self.inflight_requests.remove(&req_id);
                let _ = outgoing.try_send(Outgoing {
                    message: NativeMessage::BridgeResponse(BridgeResponseFrame::error(
                        &req_id,
                        BridgeErrorCode::HostUnavailable,
                        None,
                    )),
                    delivered: None,
                    limit: MAX_FRAME_BYTES,
                });
            }
        }
        Ok(())
    }

    pub fn forward_controller_response(
        &mut self,
        owner: Uuid,
        response: BridgeResponseFrame,
        outgoing: &mpsc::Sender<Outgoing>,
    ) -> Result<(), Error> {
        if self.inflight_requests.get(&response.request_id) != Some(&owner) {
            return Ok(());
        }
        self.inflight_requests.remove(&response.request_id);
        outgoing
            .try_send(Outgoing {
                message: NativeMessage::BridgeResponse(response),
                delivered: None,
                limit: MAX_FRAME_BYTES,
            })
            .map_err(|_| Error::Disconnected)
    }

    pub fn handle_browser_request(
        &mut self,
        request: BridgeRequestFrame,
        outgoing: &mpsc::Sender<Outgoing>,
    ) -> Result<(), Error> {
        let now = wire::now()?;
        if request.validate(now).is_err() {
            if wire::uuid(&request.request_id).is_ok() {
                self.send_response(
                    outgoing,
                    BridgeResponseFrame::error(
                        &request.request_id,
                        BridgeErrorCode::InvalidRequest,
                        None,
                    ),
                )?;
                return Ok(());
            }
            return Err(Error::Protocol);
        }

        let snapshot = self.current_snapshot();
        match &request.action {
            BridgeAction::GetBridgeState => {
                self.send_response(
                    outgoing,
                    BridgeResponseFrame {
                        version: 1,
                        kind: BridgeResponseKind::BridgeResponse,
                        request_id: request.request_id,
                        result: BridgeResult::BridgeState { state: snapshot },
                    },
                )?;
                Ok(())
            }
            BridgeAction::SetTargetPreferences {
                capture_target_node_id,
                subscription_target_node_id,
            } => {
                if let Some(sub_id) = subscription_target_node_id
                    && snapshot
                        .nodes
                        .iter()
                        .find(|n| &n.node_id == sub_id)
                        .is_some_and(|n| n.kind == BridgeNodeKind::Local)
                {
                    self.send_response(
                        outgoing,
                        BridgeResponseFrame::error(
                            &request.request_id,
                            BridgeErrorCode::LocalOnly,
                            Some(SubscriptionBlockReason::LocalOnly),
                        ),
                    )?;
                    return Ok(());
                }
                let mut prefs = self.prefs_store.load();
                if let Some(id) = capture_target_node_id {
                    prefs.capture_target_node_id = Some(id.clone());
                }
                if let Some(id) = subscription_target_node_id {
                    prefs.subscription_target_node_id = Some(id.clone());
                }
                if self.prefs_store.save(&prefs).is_err() {
                    self.send_response(
                        outgoing,
                        BridgeResponseFrame::error(
                            &request.request_id,
                            BridgeErrorCode::Failed,
                            None,
                        ),
                    )?;
                    return Ok(());
                }
                if let Some((_, active)) = &mut self.active_state {
                    active.state.preferences = prefs.clone();
                }
                self.send_response(
                    outgoing,
                    BridgeResponseFrame {
                        version: 1,
                        kind: BridgeResponseKind::BridgeResponse,
                        request_id: request.request_id,
                        result: BridgeResult::Preferences { preferences: prefs },
                    },
                )?;
                Ok(())
            }
            BridgeAction::LocateLocalItem { path } => {
                let response = match reveal_in_finder(path) {
                    Ok(()) => BridgeResponseFrame {
                        version: 1,
                        kind: BridgeResponseKind::BridgeResponse,
                        request_id: request.request_id,
                        result: BridgeResult::Located { path: path.clone() },
                    },
                    Err(code) => BridgeResponseFrame::error(&request.request_id, code, None),
                };
                self.send_response(outgoing, response)?;
                Ok(())
            }
            BridgeAction::QuerySubscription {
                target_node_id,
                provider,
                ..
            } => {
                let preferred = target_node_id
                    .as_deref()
                    .or(snapshot.preferences.subscription_target_node_id.as_deref());
                let eligibility =
                    evaluate_subscription_eligibility(&snapshot.nodes, preferred, provider, None);
                let target_online = eligibility.target_node_id.as_deref().is_some_and(|id| {
                    snapshot
                        .nodes
                        .iter()
                        .any(|n| n.node_id == id && n.kind == BridgeNodeKind::Remote && n.online)
                });
                if target_online && self.controller.is_some() {
                    return self.forward_to_controller(request, outgoing);
                }
                self.send_response(
                    outgoing,
                    BridgeResponseFrame {
                        version: 1,
                        kind: BridgeResponseKind::BridgeResponse,
                        request_id: request.request_id,
                        result: BridgeResult::SubscriptionStatus {
                            eligibility,
                            subscription: None,
                        },
                    },
                )?;
                Ok(())
            }
            BridgeAction::CreateSubscription {
                target_node_id,
                provider,
                account_id,
                ..
            } => {
                let eligibility = evaluate_subscription_eligibility(
                    &snapshot.nodes,
                    Some(target_node_id.as_str()),
                    provider,
                    account_id.as_deref(),
                );
                if !eligibility.eligible {
                    let reason = eligibility
                        .block_reason
                        .unwrap_or(SubscriptionBlockReason::NoRemoteNode);
                    self.send_response(
                        outgoing,
                        BridgeResponseFrame::error(
                            &request.request_id,
                            BridgeErrorCode::from_block_reason(reason),
                            Some(reason),
                        ),
                    )?;
                    return Ok(());
                }
                self.forward_to_controller(request, outgoing)
            }
            BridgeAction::SubmitCapture { target_node_id, .. } => {
                if let Some(node) = snapshot.nodes.iter().find(|n| &n.node_id == target_node_id)
                    && !node.online
                {
                    self.send_response(
                        outgoing,
                        BridgeResponseFrame::error(
                            &request.request_id,
                            BridgeErrorCode::NodeOffline,
                            None,
                        ),
                    )?;
                    return Ok(());
                }
                self.forward_to_controller(request, outgoing)
            }
            BridgeAction::CheckCatalogDedup { .. }
            | BridgeAction::JobAction { .. }
            | BridgeAction::UpdateSubscription { .. } => {
                self.forward_to_controller(request, outgoing)
            }
        }
    }

    fn forward_to_controller(
        &mut self,
        request: BridgeRequestFrame,
        outgoing: &mpsc::Sender<Outgoing>,
    ) -> Result<(), Error> {
        let Some((owner, forward)) = &self.controller else {
            return self.send_response(
                outgoing,
                BridgeResponseFrame::error(
                    &request.request_id,
                    BridgeErrorCode::HostUnavailable,
                    None,
                ),
            );
        };
        let req_id = request.request_id.clone();
        if forward.try_send(request).is_err() {
            return self.send_response(
                outgoing,
                BridgeResponseFrame::error(&req_id, BridgeErrorCode::HostUnavailable, None),
            );
        }
        self.inflight_requests.insert(req_id, *owner);
        Ok(())
    }

    fn send_response(
        &self,
        outgoing: &mpsc::Sender<Outgoing>,
        response: BridgeResponseFrame,
    ) -> Result<(), Error> {
        outgoing
            .try_send(Outgoing {
                message: NativeMessage::BridgeResponse(response),
                delivered: None,
                limit: MAX_FRAME_BYTES,
            })
            .map_err(|_| Error::Disconnected)
    }
}
