use std::path::Path;

use tokio::{
    net::unix::{OwnedReadHalf, OwnedWriteHalf},
    sync::{mpsc, oneshot},
};
use uuid::Uuid;

use super::*;
use crate::native::{
    BridgeAction, BridgeAttachFrame, BridgeErrorCode, BridgeJobState, BridgeNodeKind,
    BridgePreferencesStore, BridgeRequestFrame, BridgeResponseFrame, BridgeResponseKind,
    BridgeResult, BridgeStateFrame, BridgeStateSnapshot, SubscriptionBlockReason,
    bridge::{
        BRIDGE_STATE_FRESHNESS_MS, BridgeAttachAck, BridgeStateAck, capture,
        evaluate_subscription_eligibility, load_configured_nodes, reveal_in_finder,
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
    if let Some(instance) = &attach.host_instance_id {
        wire::uuid(instance)?;
    }
    let owner = Uuid::now_v7();
    let (forward_tx, mut forward_rx) = mpsc::channel::<BridgeRequestFrame>(16);
    let (reply_tx, reply_rx) = oneshot::channel();
    commands
        .send(Command::BridgeControllerAttached {
            owner,
            host_instance_id: attach.host_instance_id.clone(),
            forward: forward_tx,
            reply: reply_tx,
        })
        .await
        .map_err(|_| Error::Disconnected)?;
    let attach_err = reply_rx.await.map_err(|_| Error::Disconnected)?.err();
    let ack = BridgeAttachAck {
        controller_id: attach.controller_id,
        error: attach_err,
    };
    framing::write(&mut writer, &ack, MAX_CONTROL_BYTES).await?;
    if let Some(error) = attach_err {
        return Err(error);
    }

    // Use a dedicated reader task so framing::read is never cancelled mid-frame across select!.
    let reader_commands = commands.clone();
    let mut reader_task = tokio::spawn(async move {
        loop {
            match framing::read::<_, BridgeResponseFrame>(&mut reader, MAX_FRAME_BYTES).await {
                Ok(Some(response)) => {
                    if reader_commands
                        .send(Command::BridgeResponse {
                            owner,
                            response: Box::new(response),
                        })
                        .await
                        .is_err()
                    {
                        return Err(Error::Disconnected);
                    }
                }
                Ok(None) => return Ok(()),
                Err(error) => return Err(error),
            }
        }
    });
    let writer_loop = async {
        while let Some(request) = forward_rx.recv().await {
            framing::write(&mut writer, &request, MAX_FRAME_BYTES).await?;
        }
        Ok::<(), Error>(())
    };
    tokio::pin!(writer_loop);
    let result = tokio::select! {
        r = &mut reader_task => r.map_err(|_| Error::Protocol)?,
        w = &mut writer_loop => {
            reader_task.abort();
            w
        }
    };
    let cleanup = commands
        .send(Command::BridgeControllerDetached { owner })
        .await
        .map_err(|_| Error::Disconnected);
    result.and(cleanup)
}

mod imports;
pub(super) struct BridgeHub {
    pub(super) reads: JoinSet<imports::Completed>,
    binding: Option<imports::Binding>,
    reading: std::collections::HashSet<String>,
    browser_id: String,
    prefs_store: BridgePreferencesStore,
    configured_nodes: Vec<crate::native::BridgeNode>,
    active_state: Option<(Uuid, BridgeStateFrame)>,
    controller: Option<(Uuid, Option<String>, mpsc::Sender<BridgeRequestFrame>)>,
    inflight_requests: HashMap<String, (Uuid, BridgeErrorCode)>,
    inflight_target_cursors: HashMap<String, String>,
    capture_metrics: rust_state::Metrics<capture::Metric>,
}

impl BridgeHub {
    pub fn new(browser_id: String, directory: &Path) -> Self {
        Self {
            browser_id,
            binding: None,
            reading: Default::default(),
            reads: JoinSet::new(),
            prefs_store: BridgePreferencesStore::in_directory(directory),
            configured_nodes: load_configured_nodes(directory),
            active_state: None,
            controller: None,
            inflight_requests: HashMap::new(),
            inflight_target_cursors: HashMap::new(),
            capture_metrics: rust_state::Metrics::default(),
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
                if let Some((_, Some(ctrl_instance), _)) = &self.controller
                    && ctrl_instance != &frame.host_instance_id
                {
                    return Err(Error::Busy);
                }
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

    pub fn attach_controller(
        &mut self,
        owner: Uuid,
        host_instance_id: Option<String>,
        forward: mpsc::Sender<BridgeRequestFrame>,
        reply: oneshot::Sender<Result<(), Error>>,
    ) {
        if self.controller.is_some() {
            let _ = reply.send(Err(Error::Busy));
            return;
        }
        if let Some(instance) = &host_instance_id
            && let Some((_, active)) = &self.active_state
            && &active.host_instance_id != instance
        {
            let _ = reply.send(Err(Error::Busy));
            return;
        }
        self.controller = Some((owner, host_instance_id, forward));
        let _ = reply.send(Ok(()));
    }

    pub fn detach_controller(
        &mut self,
        owner: Uuid,
        outgoing: &mpsc::Sender<Outgoing>,
    ) -> Result<(), Error> {
        if self
            .controller
            .as_ref()
            .is_some_and(|(current, _, _)| *current == owner)
        {
            self.controller = None;
            let orphaned: Vec<String> = self
                .inflight_requests
                .iter()
                .filter_map(|(req_id, (req_owner, _))| {
                    (*req_owner == owner).then_some(req_id.clone())
                })
                .collect();
            for req_id in orphaned {
                let Some((_, code)) = self.inflight_requests.remove(&req_id) else {
                    continue;
                };
                self.inflight_target_cursors.remove(&req_id);
                let _ = outgoing.try_send(Outgoing {
                    message: NativeMessage::BridgeResponse(Box::new(BridgeResponseFrame::error(
                        &req_id, code, None,
                    ))),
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
        if self
            .inflight_requests
            .get(&response.request_id)
            .map(|entry| entry.0)
            != Some(owner)
        {
            return Ok(());
        }
        self.inflight_requests.remove(&response.request_id);
        let after_cursor = self.inflight_target_cursors.remove(&response.request_id);
        let (response, limit) = match &response.result {
            BridgeResult::JobTargetsPage { targets, .. } => {
                let advances_cursor = after_cursor.as_deref().is_none_or(|cursor| {
                    targets
                        .first()
                        .is_none_or(|first| first.target_key.as_str() > cursor)
                });
                if response.validate().is_ok() && advances_cursor {
                    (response, MAX_CONTROL_BYTES)
                } else {
                    (
                        BridgeResponseFrame::error(
                            &response.request_id,
                            BridgeErrorCode::Failed,
                            None,
                        ),
                        MAX_CONTROL_BYTES,
                    )
                }
            }
            _ => (response, MAX_FRAME_BYTES),
        };
        outgoing
            .try_send(Outgoing {
                message: NativeMessage::BridgeResponse(Box::new(response)),
                delivered: None,
                limit,
            })
            .map_err(|_| Error::Disconnected)
    }

    pub fn handle_browser_request(
        &mut self,
        request: BridgeRequestFrame,
        outgoing: &mpsc::Sender<Outgoing>,
    ) -> Result<(), Error> {
        // A duplicated frame shares the outstanding reply. Replacing its
        // owner would send two writes and let the later one settle the first.
        if self.inflight_requests.contains_key(&request.request_id)
            || self.reading.contains(&request.request_id)
        {
            return Ok(());
        }
        let now = wire::now()?;
        if request.validate(now).is_err() {
            if wire::uuid(&request.request_id).is_ok() {
                self.send_response(
                    outgoing,
                    BridgeResponseFrame::error(
                        &request.request_id,
                        if matches!(&request.action, BridgeAction::SubmitCapture { capture, .. } if capture.expires_at_ms <= now) {
                            BridgeErrorCode::Expired
                        } else {
                            BridgeErrorCode::InvalidRequest
                        },
                        None,
                    ),
                )?;
                return Ok(());
            }
            return Err(Error::Protocol);
        }

        match &request.action {
            BridgeAction::CheckImports {
                target_node_id,
                provider,
                probes,
            } => self.read_imports(
                &request.request_id,
                target_node_id,
                provider,
                probes,
                outgoing,
            ),
            // Consent and destructive reads belong to this extension port only.
            // Never forward them to a controller or publish them in bridge state.
            BridgeAction::SetCaptureMetrics { enabled } => {
                self.capture_metrics.set_enabled(*enabled);
                self.send_response(
                    outgoing,
                    BridgeResponseFrame {
                        version: 1,
                        kind: BridgeResponseKind::BridgeResponse,
                        request_id: request.request_id,
                        result: BridgeResult::CaptureMetricsConsent { enabled: *enabled },
                    },
                )
            }
            BridgeAction::DrainCaptureMetrics {} => {
                let batch = self.capture_metrics.drain();
                self.send_response(
                    outgoing,
                    BridgeResponseFrame {
                        version: 1,
                        kind: BridgeResponseKind::BridgeResponse,
                        request_id: request.request_id,
                        result: BridgeResult::CaptureMetrics {
                            events: batch.events,
                            dropped: batch.dropped,
                        },
                    },
                )
            }
            BridgeAction::CompareReceipts { previous, incoming } => self.send_response(
                outgoing,
                BridgeResponseFrame {
                    version: 1,
                    kind: BridgeResponseKind::BridgeResponse,
                    request_id: request.request_id,
                    result: BridgeResult::ReceiptProgress {
                        progress: previous.compare(incoming),
                    },
                },
            ),
            BridgeAction::CaptureStep { input } => {
                let decision = input
                    .as_deref()
                    .ok_or(BridgeErrorCode::InvalidRequest)
                    .and_then(|update| {
                        capture::advance(update.clone(), now, &mut self.capture_metrics)
                    });
                self.send_response(
                    outgoing,
                    match decision {
                        Ok(decision) => BridgeResponseFrame {
                            version: 1,
                            kind: BridgeResponseKind::BridgeResponse,
                            request_id: request.request_id,
                            result: BridgeResult::CaptureDecision {
                                decision: Box::new(decision),
                            },
                        },
                        Err(code) => BridgeResponseFrame::error(&request.request_id, code, None),
                    },
                )
            }
            BridgeAction::GetBridgeState => {
                self.send_response(
                    outgoing,
                    BridgeResponseFrame {
                        version: 1,
                        kind: BridgeResponseKind::BridgeResponse,
                        request_id: request.request_id,
                        result: BridgeResult::BridgeState {
                            state: self.current_snapshot(),
                        },
                    },
                )?;
                Ok(())
            }
            BridgeAction::SetTargetPreferences {
                capture_target_node_id,
                subscription_target_node_id,
            } => {
                let snapshot = self.current_snapshot();
                if let Some(cap_id) = capture_target_node_id
                    && !snapshot.nodes.iter().any(|n| &n.node_id == cap_id)
                {
                    self.send_response(
                        outgoing,
                        BridgeResponseFrame::error(
                            &request.request_id,
                            BridgeErrorCode::NotFound,
                            Some(SubscriptionBlockReason::UnknownNode),
                        ),
                    )?;
                    return Ok(());
                }
                if let Some(sub_id) = subscription_target_node_id {
                    match snapshot.nodes.iter().find(|n| &n.node_id == sub_id) {
                        None => {
                            self.send_response(
                                outgoing,
                                BridgeResponseFrame::error(
                                    &request.request_id,
                                    BridgeErrorCode::NotFound,
                                    Some(SubscriptionBlockReason::UnknownNode),
                                ),
                            )?;
                            return Ok(());
                        }
                        Some(node) if node.kind == BridgeNodeKind::Local => {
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
                        Some(_) => {}
                    }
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
                let snapshot = self.current_snapshot();
                // Authorize strictly against a verified completed local job record in live state.
                let authorized_path = snapshot
                    .jobs
                    .iter()
                    .find(|job| {
                        job.state == BridgeJobState::Completed
                            && job.local_date_type_path.as_deref() == Some(path.as_str())
                            && snapshot.nodes.iter().any(|n| {
                                n.node_id == job.node_id && n.kind == BridgeNodeKind::Local
                            })
                    })
                    .and_then(|job| job.local_date_type_path.clone());
                let Some(verified_path) = authorized_path else {
                    self.send_response(
                        outgoing,
                        BridgeResponseFrame::error(
                            &request.request_id,
                            BridgeErrorCode::NotFound,
                            None,
                        ),
                    )?;
                    return Ok(());
                };
                let response = match reveal_in_finder(&verified_path) {
                    Ok(()) => BridgeResponseFrame {
                        version: 1,
                        kind: BridgeResponseKind::BridgeResponse,
                        request_id: request.request_id,
                        result: BridgeResult::Located {
                            path: verified_path,
                        },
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
                let snapshot = self.current_snapshot();
                // Explicit target must match a known node; remembered preference falls back only if absent.
                let preferred = match target_node_id.as_deref() {
                    Some(explicit) => Some(explicit),
                    None => snapshot
                        .preferences
                        .subscription_target_node_id
                        .as_deref()
                        .filter(|saved| snapshot.nodes.iter().any(|n| n.node_id == *saved)),
                };
                let eligibility =
                    evaluate_subscription_eligibility(&snapshot.nodes, preferred, provider, None);
                if target_node_id.is_some()
                    && eligibility.block_reason == Some(SubscriptionBlockReason::UnknownNode)
                {
                    self.send_response(
                        outgoing,
                        BridgeResponseFrame::error(
                            &request.request_id,
                            BridgeErrorCode::NotFound,
                            Some(SubscriptionBlockReason::UnknownNode),
                        ),
                    )?;
                    return Ok(());
                }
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
                let snapshot = self.current_snapshot();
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
            BridgeAction::UpdateSubscription {
                target_node_id,
                provider,
                ..
            } => {
                let snapshot = self.current_snapshot();
                let block_reason = if let Some(provider_id) = provider {
                    let elig = evaluate_subscription_eligibility(
                        &snapshot.nodes,
                        Some(target_node_id.as_str()),
                        provider_id,
                        None,
                    );
                    // Existing subscription already owns its bound account, so multiple ready
                    // accounts are allowed on update; all other capability denials fail closed.
                    match elig.block_reason {
                        None | Some(SubscriptionBlockReason::AmbiguousAccount) => None,
                        other => other,
                    }
                } else {
                    match snapshot.nodes.iter().find(|n| &n.node_id == target_node_id) {
                        None => Some(SubscriptionBlockReason::UnknownNode),
                        Some(n) if n.kind == BridgeNodeKind::Local => {
                            Some(SubscriptionBlockReason::LocalOnly)
                        }
                        Some(n) if !n.online => Some(SubscriptionBlockReason::Offline),
                        Some(n) if !n.has_scheduler => {
                            Some(SubscriptionBlockReason::MissingScheduler)
                        }
                        Some(n) if n.route_modes.is_empty() => {
                            Some(SubscriptionBlockReason::MissingRoute)
                        }
                        Some(n)
                            if !n.plugins.iter().any(|p| {
                                p.supports_subscription
                                    && p.route_ready != Some(false)
                                    && p.can_schedule != Some(false)
                            }) =>
                        {
                            Some(SubscriptionBlockReason::MissingPlugin)
                        }
                        Some(_) => None,
                    }
                };
                if let Some(reason) = block_reason {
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
            BridgeAction::SubmitCapture { target_node_id, .. }
            | BridgeAction::CheckCatalogDedup { target_node_id, .. }
            | BridgeAction::ExternalOperation { target_node_id, .. }
            | BridgeAction::GetJob {
                node_id: target_node_id,
                ..
            }
            | BridgeAction::LoadJobTargets {
                node_id: target_node_id,
                ..
            }
            | BridgeAction::JobAction {
                node_id: target_node_id,
                ..
            } => {
                let snapshot = self.current_snapshot();
                match snapshot.nodes.iter().find(|n| &n.node_id == target_node_id) {
                    None => {
                        self.send_response(
                            outgoing,
                            BridgeResponseFrame::error(
                                &request.request_id,
                                BridgeErrorCode::NotFound,
                                Some(SubscriptionBlockReason::UnknownNode),
                            ),
                        )?;
                        return Ok(());
                    }
                    Some(node) if !node.online => {
                        self.send_response(
                            outgoing,
                            BridgeResponseFrame::error(
                                &request.request_id,
                                BridgeErrorCode::NodeOffline,
                                Some(SubscriptionBlockReason::Offline),
                            ),
                        )?;
                        return Ok(());
                    }
                    Some(_) => {}
                }
                self.forward_to_controller(request, outgoing)
            }
        }
    }

    fn forward_to_controller(
        &mut self,
        request: BridgeRequestFrame,
        outgoing: &mpsc::Sender<Outgoing>,
    ) -> Result<(), Error> {
        let Some((owner, _, forward)) = &self.controller else {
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
        let target_cursor = match &request.action {
            BridgeAction::LoadJobTargets { cursor, .. } => cursor.clone(),
            _ => None,
        };
        let disconnected = if matches!(&request.action, BridgeAction::SubmitCapture { .. }) {
            BridgeErrorCode::Unconfirmed
        } else {
            BridgeErrorCode::HostUnavailable
        };
        if forward.try_send(request).is_err() {
            return self.send_response(
                outgoing,
                BridgeResponseFrame::error(&req_id, BridgeErrorCode::HostUnavailable, None),
            );
        }
        if let Some(cursor) = target_cursor {
            self.inflight_target_cursors.insert(req_id.clone(), cursor);
        }
        self.inflight_requests
            .insert(req_id, (*owner, disconnected));
        Ok(())
    }

    fn send_response(
        &self,
        outgoing: &mpsc::Sender<Outgoing>,
        response: BridgeResponseFrame,
    ) -> Result<(), Error> {
        outgoing
            .try_send(Outgoing {
                message: NativeMessage::BridgeResponse(Box::new(response)),
                delivered: None,
                limit: MAX_FRAME_BYTES,
            })
            .map_err(|_| Error::Disconnected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::native::BridgeRequestKind;

    #[test]
    fn duplicate_frame_cannot_replace_the_owner_or_resurrect_a_drained_request() {
        let directory = std::env::temp_dir().join(Uuid::now_v7().to_string());
        let mut hub = BridgeHub::new(Uuid::now_v7().to_string(), &directory);
        let (outgoing, mut replies) = mpsc::channel(4);
        let (controller, mut requests) = mpsc::channel(4);
        let owner = Uuid::now_v7();
        let (reply, mut attached) = oneshot::channel();
        hub.attach_controller(owner, None, controller, reply);
        attached.try_recv().unwrap().unwrap();
        let request = BridgeRequestFrame {
            version: 1,
            kind: BridgeRequestKind::BridgeRequest,
            request_id: Uuid::now_v7().to_string(),
            action: BridgeAction::GetJob {
                node_id: "node".into(),
                command_id: Uuid::now_v7().to_string(),
            },
        };
        let id = request.request_id.clone();
        hub.forward_to_controller(request.clone(), &outgoing)
            .unwrap();
        hub.handle_browser_request(request, &outgoing).unwrap();
        assert_eq!(requests.try_recv().unwrap().request_id, id);
        assert!(requests.try_recv().is_err());
        let late = BridgeResponseFrame::error(&id, BridgeErrorCode::NotFound, None);
        hub.forward_controller_response(Uuid::now_v7(), late.clone(), &outgoing)
            .unwrap();
        assert!(replies.try_recv().is_err());
        hub.detach_controller(owner, &outgoing).unwrap();
        let NativeMessage::BridgeResponse(response) = replies.try_recv().unwrap().message else {
            panic!("expected a final bridge response");
        };
        assert_eq!(response.request_id, id);
        assert!(matches!(
            response.result,
            BridgeResult::Error {
                code: BridgeErrorCode::HostUnavailable,
                ..
            }
        ));
        assert!(hub.inflight_requests.is_empty());
        hub.forward_controller_response(owner, late, &outgoing)
            .unwrap();
        assert!(replies.try_recv().is_err());
    }
}
