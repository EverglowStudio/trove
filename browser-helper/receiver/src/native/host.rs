use std::{collections::HashMap, time::Duration};

use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::UnixStream,
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    Config, CredentialWatchSnapshot, Error, MAX_CLIENTS, MAX_CONTROL_BYTES, MAX_FRAME_BYTES,
    MAX_REQUESTS, framing, local,
    wire::{
        self, BrowserFrame, Connected, ConnectedKind, Hello, NativeMessage, Outcome, Reply,
        Request, WatchFrame, WatchKind,
    },
};

mod bridge;
mod status;

struct Outgoing {
    message: NativeMessage,
    delivered: Option<oneshot::Sender<Result<(), Error>>>,
    limit: usize,
}

impl From<Request> for Outgoing {
    fn from(request: Request) -> Self {
        Self {
            message: NativeMessage::Request(request),
            delivered: None,
            limit: MAX_CONTROL_BYTES,
        }
    }
}

const WINDOW: Duration = Duration::from_millis(trove_browser_contract::MAX_LIFETIME_MS);

enum Command {
    Status {
        owner: Uuid,
        frame: super::CredentialStatusFrame,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    StatusEnded {
        owner: Uuid,
    },
    BridgeState {
        owner: Uuid,
        frame: super::BridgeStateFrame,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    BridgeStateEnded {
        owner: Uuid,
    },
    BridgeControllerAttached {
        owner: Uuid,
        host_instance_id: Option<String>,
        forward: mpsc::Sender<super::BridgeRequestFrame>,
        reply: oneshot::Sender<Result<(), Error>>,
    },
    BridgeControllerDetached {
        owner: Uuid,
    },
    BridgeResponse {
        owner: Uuid,
        response: Box<super::BridgeResponseFrame>,
    },
    Start {
        owner: Uuid,
        request: Request,
        reply: oneshot::Sender<Reply>,
        observation: Option<WatchDelivery>,
    },
    Cancel {
        owner: Uuid,
        request_id: String,
    },
}

struct Pending {
    owner: Uuid,
    request: Request,
    reply: oneshot::Sender<Reply>,
    failure: Option<Error>,
    observation: Option<WatchDelivery>,
}

struct WatchDelivery {
    updates: watch::Sender<Option<CredentialWatchSnapshot>>,
    terminal: oneshot::Sender<Reply>,
}

struct Watching {
    owner: Uuid,
    request: Request,
    delivery: WatchDelivery,
    cancelled: bool,
}

impl Pending {
    fn cancel(&mut self, writer: &mpsc::Sender<Outgoing>, code: Error) -> Result<(), Error> {
        if self.failure.is_none() {
            writer
                .try_send(self.request.cancel().into())
                .map_err(|_| Error::Disconnected)?;
            self.failure = Some(code);
        }
        Ok(())
    }
}

async fn connection(
    stream: UnixStream,
    connected: Connected,
    commands: mpsc::Sender<Command>,
) -> Result<(), Error> {
    local::peer(&stream)?;
    let (mut reader, mut writer) = stream.into_split();
    tokio::time::timeout(
        WINDOW,
        framing::write(&mut writer, &connected, MAX_FRAME_BYTES),
    )
    .await
    .map_err(|_| Error::Expired)??;
    let message: NativeMessage =
        tokio::time::timeout(WINDOW, framing::read(&mut reader, MAX_CONTROL_BYTES))
            .await
            .map_err(|_| Error::Expired)??
            .ok_or(Error::Disconnected)?;
    let request = match message {
        NativeMessage::Request(request) => request,
        NativeMessage::Status(frame) => {
            return status::connection(reader, writer, &connected.browser_id, commands, frame)
                .await;
        }
        NativeMessage::BridgeState(frame) => {
            return bridge::state_connection(
                reader,
                writer,
                &connected.browser_id,
                commands,
                frame,
            )
            .await;
        }
        NativeMessage::BridgeAttach(attach) => {
            return bridge::controller_connection(reader, writer, commands, attach).await;
        }
        NativeMessage::BridgeResponse(_) => return Err(Error::Protocol),
    };
    if matches!(request, Request::Cancel { .. }) {
        return Err(Error::Protocol);
    }
    if let Err(code) = request.validate(wire::now()?) {
        // Invalid IDs are never echoed into diagnostics or protocol replies.
        wire::uuid(request.id())?;
        return framing::write(
            &mut writer,
            &Reply::error(request.id(), code),
            MAX_FRAME_BYTES,
        )
        .await;
    }
    let owner = Uuid::now_v7();
    let request_id = request.id().to_owned();
    let reply_limit = request.reply_limit();
    let watching = matches!(request, Request::WatchCredentials { .. });
    let (updates_tx, mut updates) = watch::channel(None);
    let (watch_terminal_tx, watch_terminal) = oneshot::channel();
    let (reply, terminal) = oneshot::channel();
    commands
        .send(Command::Start {
            owner,
            request,
            reply,
            observation: watching.then_some(WatchDelivery {
                updates: updates_tx,
                terminal: watch_terminal_tx,
            }),
        })
        .await
        .map_err(|_| Error::Disconnected)?;
    tokio::pin!(terminal);
    // Pin one complete read: select cancellation must not lose a partial frame.
    let incoming = framing::read::<_, Request>(&mut reader, MAX_CONTROL_BYTES);
    tokio::pin!(incoming);
    let mut initial_cancel = None;
    let result = tokio::select! {
        result = &mut terminal => result.map_err(|_| Error::Disconnected)?,
        message = &mut incoming => {
            let valid = matches!(&message, Ok(Some(Request::Cancel { version: 1, request_id: id })) if id == &request_id);
            initial_cancel = Some(valid);
            commands.send(Command::Cancel { owner, request_id: request_id.clone() }).await
                .map_err(|_| Error::Disconnected)?;
            // EOF, malformed input and observer drop still wait for the owner.
            terminal.await.map_err(|_| Error::Disconnected)?
        }
    };
    let subscribed = matches!(result.result, Outcome::Watching);
    if let Some(valid) = initial_cancel {
        let terminal = if subscribed {
            watch_terminal.await.map_err(|_| Error::Disconnected)?
        } else {
            result
        };
        return if valid {
            framing::write(&mut writer, &terminal, reply_limit).await
        } else {
            Err(Error::Disconnected)
        };
    }
    let delivered = tokio::time::timeout(WINDOW, framing::write(&mut writer, &result, reply_limit))
        .await
        .map_err(|_| Error::Expired)
        .and_then(|result| result);
    if !subscribed {
        return delivered;
    }
    tokio::pin!(watch_terminal);
    // Keep the same pinned input read across setup and observation: an arriving
    // partial cancel frame must not be discarded when setup finishes.
    let ended: Result<bool, Error> = if let Err(error) = delivered {
        Err(error)
    } else {
        loop {
            tokio::select! {
                biased;
                terminal = &mut watch_terminal => {
                    let terminal = terminal.map_err(|_| Error::Disconnected)?;
                    return framing::write(&mut writer, &terminal, MAX_FRAME_BYTES).await;
                }
                message = &mut incoming => {
                    break Ok(matches!(&message, Ok(Some(Request::Cancel { version: 1, request_id: id })) if id == &request_id));
                }
                changed = updates.changed() => {
                    if changed.is_err() { break Err(Error::Disconnected); }
                    let snapshot = updates.borrow_and_update().clone();
                    if let Some(snapshot) = snapshot {
                        let frame = WatchFrame { version: 1, kind: WatchKind::CredentialWatch, snapshot };
                        match tokio::time::timeout(WINDOW, framing::write(&mut writer, &frame, MAX_CONTROL_BYTES)).await {
                            Ok(Ok(())) => {},
                            Ok(Err(error)) => break Err(error),
                            Err(_) => break Err(Error::Expired),
                        }
                    }
                }
            }
        }
    };
    commands
        .send(Command::Cancel { owner, request_id })
        .await
        .map_err(|_| Error::Disconnected)?;
    // Client EOF and slow-client failure still remove Chrome listeners before
    // this observer exits. A local socket is not an independent work owner.
    let terminal = watch_terminal.await.map_err(|_| Error::Disconnected)?;
    if ended? {
        framing::write(&mut writer, &terminal, MAX_FRAME_BYTES).await
    } else {
        Err(Error::Disconnected)
    }
}

/// Own the Chrome pipes and this profile's listener until browser EOF. Every
/// spawned local task is cancelled and joined before return. I/O can be real
/// pipes (the binary uses Pipe) or an owned stream in a direct contract.
pub async fn run_host<R, W>(config: Config, mut reader: R, mut writer: W) -> Result<(), Error>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    config.validate()?;
    let hello: Hello = tokio::time::timeout(WINDOW, framing::read(&mut reader, MAX_FRAME_BYTES))
        .await
        .map_err(|_| Error::Expired)??
        .ok_or(Error::Disconnected)?;
    if hello.version != 1 {
        return Err(Error::Protocol);
    }
    wire::uuid(&hello.browser_id).map_err(|_| Error::Protocol)?;
    let mut endpoint = local::Endpoint::bind(&config, &hello.browser_id)?;
    let stop = CancellationToken::new();
    let (incoming_tx, mut incoming) = mpsc::channel(8);
    let (outgoing, mut outgoing_rx) = mpsc::channel::<Outgoing>(16);
    let mut publication = status::Publication::new(hello.browser_id.clone());
    let mut bridge_hub = bridge::BridgeHub::new(hello.browser_id.clone(), &config.directory);
    bridge_hub.bind_catalog(&config);
    // A newly connected extension must never retain a previous host's cards.
    outgoing
        .try_send(publication.initial()?)
        .map_err(|_| Error::Disconnected)?;
    let mut io_tasks = JoinSet::new();
    let read_stop = stop.clone();
    io_tasks.spawn(async move {
        loop {
            let result = tokio::select! {
                biased;
                _ = read_stop.cancelled() => return Ok::<_, Error>(()),
                result = framing::read_with_size::<_, BrowserFrame>(&mut reader, MAX_FRAME_BYTES) => result,
            };
            let done = !matches!(result, Ok(Some(_)));
            tokio::select! {
                biased;
                _ = read_stop.cancelled() => return Ok(()),
                result = incoming_tx.send(result) => result.map_err(|_| Error::Disconnected)?,
            }
            if done {
                return Ok(());
            }
        }
    });
    let write_stop = stop.clone();
    io_tasks.spawn(async move {
        loop {
            let request = tokio::select! {
                biased;
                _ = write_stop.cancelled() => return Ok::<_, Error>(()),
                request = outgoing_rx.recv() => match request { Some(r) => r, None => return Ok(()) },
            };
            tokio::select! {
                biased;
                _ = write_stop.cancelled() => return Ok(()),
                result = framing::write(&mut writer, &request.message, request.limit) => {
                    if let Some(delivered) = request.delivered { let _ = delivered.send(result); }
                    result?;
                },
            }
        }
    });
    let (commands_tx, mut commands) = mpsc::channel::<Command>(MAX_CLIENTS);
    let mut clients = JoinSet::new();
    let mut pending: Option<Pending> = None;
    let mut watching: Option<Watching> = None;
    let mut recent = HashMap::<String, u64>::new();
    let result = async {
        loop {
            let expiry = pending.as_ref().filter(|p| p.failure.is_none())
                .and_then(|p| p.request.expiry());
            let delay = match expiry {
                Some(expiry) => Duration::from_millis(expiry.saturating_sub(wire::now()?)),
                None => WINDOW,
            };
            tokio::select! {
                biased;
                message = incoming.recv() => {
                    let Some(message) = message else { return Err(Error::Disconnected) };
                    let Some((frame, frame_bytes)) = message? else {
                        return if pending.is_some() || watching.is_some() { Err(Error::Disconnected) } else { Ok(()) };
                    };
                    let reply = match frame {
                        BrowserFrame::Watch(frame) => {
                            if watching.is_none()
                                && let Some(active) = &pending
                                && active.failure.is_some()
                                && let Request::WatchCredentials { bindings, .. } = &active.request
                            {
                                if frame.version != 1 { return Err(Error::Protocol); }
                                frame.snapshot.validate(active.request.id(), bindings, None)?;
                                continue;
                            }
                            let observer = watching.as_mut().ok_or(Error::Protocol)?;
                            let Request::WatchCredentials { bindings, .. } = &observer.request else { return Err(Error::Protocol) };
                            if frame.version != 1 { return Err(Error::Protocol); }
                            frame.snapshot.validate(observer.request.id(), bindings, observer.delivery.updates.borrow().as_ref())?;
                            observer.delivery.updates.send_replace(Some(frame.snapshot));
                            continue;
                        }
                        BrowserFrame::Result(reply) => reply,
                        BrowserFrame::BridgeRequest(request) => {
                            bridge_hub.handle_browser_request(*request, &outgoing)?;
                            continue;
                        }
                    };
                    if watching.as_ref().is_some_and(|observer| observer.request.id() == reply.request_id) {
                        let observer = watching.take().ok_or(Error::Protocol)?;
                        if reply.version != 1 || !matches!(reply.result, Outcome::Error { .. }) {
                            return Err(Error::Protocol);
                        }
                        let _ = observer.delivery.terminal.send(reply);
                        continue;
                    }
                    let Some(active) = pending.as_mut() else { return Err(Error::Protocol) };
                    if reply.version != 1 || reply.request_id != active.request.id() {
                        active.cancel(&outgoing, Error::Protocol)?;
                        continue;
                    }
                    let validation = if frame_bytes > active.request.reply_limit() {
                        Err(Error::Protocol)
                    } else {
                        reply.validate(&active.request, wire::now()?)
                    };
                    if matches!(reply.result, Outcome::Watching) {
                        if !matches!(active.request, Request::WatchCredentials { .. }) { return Err(Error::Protocol); }
                        let failure = active.failure.or(validation.err());
                        if let Some(code) = failure {
                            outgoing.try_send(active.request.cancel().into()).map_err(|_| Error::Disconnected)?;
                            active.failure = Some(code);
                            continue;
                        }
                    }
                    let mut active = pending.take().ok_or(Error::Protocol)?;
                    if matches!(reply.result, Outcome::Watching) && validation.is_ok() {
                        let delivery = active.observation.take().ok_or(Error::Protocol)?;
                        watching = Some(Watching { owner: active.owner, request: active.request.clone(), delivery,
                            cancelled: false });
                    }
                    let response = match active.failure.or(validation.err()) {
                        Some(code) => Reply::error(active.request.id(), code),
                        None => reply,
                    };
                    let _ = active.reply.send(response);
                }
                Some(done) = bridge_hub.reads.join_next(), if !bridge_hub.reads.is_empty() => {
                    bridge_hub.finish_read(done.map_err(|_| Error::Protocol)?, &outgoing)?;
                }
                joined = io_tasks.join_next(), if !io_tasks.is_empty() => {
                    joined.ok_or(Error::Disconnected)?.map_err(|_| Error::Protocol)??;
                }
                joined = clients.join_next(), if !clients.is_empty() => {
                    // A failed observer cannot release a pending Chrome operation.
                    joined.ok_or(Error::Protocol)?.map_err(|_| Error::Protocol)?;
                }
                _ = tokio::time::sleep(delay), if expiry.is_some() => {
                    if let Some(active) = &mut pending { active.cancel(&outgoing, Error::Expired)?; }
                }
                command = commands.recv() => {
                    match command.ok_or(Error::Disconnected)? {
                        Command::Status { owner, frame, reply } => {
                            publication.accept(owner, frame, reply, &outgoing)?;
                        },
                        Command::StatusEnded { owner } => publication.ended(owner, &outgoing)?,
                        Command::BridgeState { owner, frame, reply } => {
                            bridge_hub.accept_state(owner, frame, reply, &outgoing)?;
                        },
                        Command::BridgeStateEnded { owner } => bridge_hub.state_ended(owner, &outgoing)?,
                        Command::BridgeControllerAttached {
                            owner,
                            host_instance_id,
                            forward,
                            reply,
                        } => {
                            bridge_hub.attach_controller(owner, host_instance_id, forward, reply);
                        },
                        Command::BridgeControllerDetached { owner } => {
                            bridge_hub.detach_controller(owner, &outgoing)?;
                        },
                        Command::BridgeResponse { owner, response } => {
                            bridge_hub.forward_controller_response(owner, *response, &outgoing)?;
                        },
                        Command::Start { owner, request, reply, observation } => {
                            let time = wire::now()?;
                            recent.retain(|_, expiry| *expiry > time);
                            let code = request.validate(time).err().or_else(|| {
                                if recent.contains_key(request.id())
                                    || watching.as_ref().is_some_and(|observer| observer.request.id() == request.id()) { Some(Error::Protocol) }
                                else if pending.is_some() || recent.len() >= MAX_REQUESTS
                                    || matches!(request, Request::WatchCredentials { .. }) && watching.is_some() { Some(Error::Busy) }
                                else { None }
                            });
                            if let Some(code) = code {
                                let _ = reply.send(Reply::error(request.id(), code));
                                continue;
                            }
                            recent.insert(request.id().to_owned(), request.expiry().ok_or(Error::Protocol)?);
                            outgoing.try_send(request.clone().into()).map_err(|_| Error::Disconnected)?;
                            pending = Some(Pending { owner, request, reply, failure: None, observation });
                        }
                        Command::Cancel { owner, request_id } => {
                            if let Some(active) = &mut pending
                                && active.owner == owner && active.request.id() == request_id
                            { active.cancel(&outgoing, Error::Cancelled)?; }
                            if let Some(observer) = &mut watching
                                && observer.owner == owner && observer.request.id() == request_id && !observer.cancelled
                            {
                                outgoing.try_send(observer.request.cancel().into()).map_err(|_| Error::Disconnected)?;
                                observer.cancelled = true;
                            }
                        }
                    }
                }
                accepted = endpoint.listener.as_ref().ok_or(Error::Disconnected)?.accept() => {
                    let (stream, _) = accepted.map_err(|_| Error::Disconnected)?;
                    if clients.len() >= MAX_CLIENTS { drop(stream); continue; }
                    let connected = Connected { version: 1, kind: ConnectedKind::Connected,
                        browser_id: hello.browser_id.clone(), extension_origin: config.extension_origin.clone() };
                    let commands = commands_tx.clone();
                    let client_stop = stop.clone();
                    clients.spawn(async move {
                        tokio::select! {
                            biased;
                            _ = client_stop.cancelled() => {},
                            _ = connection(stream, connected, commands) => {},
                        }
                    });
                }
            }
        }
    }.await;
    // Browser EOF/error closes admission before stopping and joining local work.
    let closed = endpoint.close();
    stop.cancel();
    if let Some(active) = pending.take() {
        let _ = active
            .reply
            .send(Reply::error(active.request.id(), Error::Disconnected));
    }
    if let Some(observer) = watching.take() {
        let _ = observer
            .delivery
            .terminal
            .send(Reply::error(observer.request.id(), Error::Disconnected));
    }
    bridge_hub.reads.shutdown().await;
    drop(commands);
    drop(outgoing);
    let mut joined = Ok(());
    while let Some(task) = clients.join_next().await {
        if task.is_err() {
            joined = Err(Error::Protocol);
        }
    }
    while let Some(task) = io_tasks.join_next().await {
        if !matches!(task, Ok(Ok(()))) {
            joined = Err(Error::Disconnected);
        }
    }
    result.and(closed).and(joined)
}
