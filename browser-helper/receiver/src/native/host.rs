use std::{collections::HashMap, time::Duration};

use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::UnixStream,
    sync::{mpsc, oneshot},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    Config, Error, MAX_CLIENTS, MAX_CONTROL_BYTES, MAX_FRAME_BYTES, MAX_REQUESTS, framing, local,
    wire::{self, Connected, ConnectedKind, Hello, Reply, Request},
};

const WINDOW: Duration = Duration::from_millis(trove_browser_contract::MAX_LIFETIME_MS);

enum Command {
    Start {
        owner: Uuid,
        request: Request,
        reply: oneshot::Sender<Reply>,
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
}

impl Pending {
    fn cancel(&mut self, writer: &mpsc::Sender<Request>, code: Error) -> Result<(), Error> {
        if self.failure.is_none() {
            writer
                .try_send(self.request.cancel())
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
    let request: Request =
        tokio::time::timeout(WINDOW, framing::read(&mut reader, MAX_CONTROL_BYTES))
            .await
            .map_err(|_| Error::Expired)??
            .ok_or(Error::Disconnected)?;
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
    let owner = Uuid::new_v4();
    let request_id = request.id().to_owned();
    let (reply, terminal) = oneshot::channel();
    commands
        .send(Command::Start {
            owner,
            request,
            reply,
        })
        .await
        .map_err(|_| Error::Disconnected)?;
    tokio::pin!(terminal);
    // Pin one complete read: select cancellation must not lose a partial frame.
    let incoming = framing::read::<_, Request>(&mut reader, MAX_CONTROL_BYTES);
    tokio::pin!(incoming);
    let result = tokio::select! {
        result = &mut terminal => result.map_err(|_| Error::Disconnected)?,
        message = &mut incoming => {
            let valid = matches!(&message, Ok(Some(Request::Cancel { version: 1, request_id: id })) if id == &request_id);
            commands.send(Command::Cancel { owner, request_id: request_id.clone() }).await
                .map_err(|_| Error::Disconnected)?;
            // EOF, malformed input and observer drop still wait for the owner.
            let result = terminal.await.map_err(|_| Error::Disconnected)?;
            if !valid {
                return Err(Error::Disconnected);
            }
            result
        }
    };
    tokio::time::timeout(
        WINDOW,
        framing::write(&mut writer, &result, MAX_FRAME_BYTES),
    )
    .await
    .map_err(|_| Error::Expired)?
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
    let (outgoing, mut outgoing_rx) = mpsc::channel::<Request>(8);
    let mut io_tasks = JoinSet::new();
    let read_stop = stop.clone();
    io_tasks.spawn(async move {
        loop {
            let result = tokio::select! {
                biased;
                _ = read_stop.cancelled() => return Ok::<_, Error>(()),
                result = framing::read::<_, Reply>(&mut reader, MAX_FRAME_BYTES) => result,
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
                result = framing::write(&mut writer, &request, MAX_CONTROL_BYTES) => result?,
            }
        }
    });
    let (commands_tx, mut commands) = mpsc::channel::<Command>(MAX_CLIENTS);
    let mut clients = JoinSet::new();
    let mut pending: Option<Pending> = None;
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
                    let Some(reply) = message? else {
                        return if pending.is_some() { Err(Error::Disconnected) } else { Ok(()) };
                    };
                    let Some(active) = pending.as_mut() else { return Err(Error::Protocol) };
                    if reply.version != 1 || reply.request_id != active.request.id() {
                        active.cancel(&outgoing, Error::Protocol)?;
                        continue;
                    }
                    let active = pending.take().ok_or(Error::Protocol)?;
                    let validation = reply.validate(&active.request, wire::now()?);
                    let response = match active.failure.or(validation.err()) {
                        Some(code) => Reply::error(active.request.id(), code),
                        None => reply,
                    };
                    let _ = active.reply.send(response);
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
                        Command::Start { owner, request, reply } => {
                            let time = wire::now()?;
                            recent.retain(|_, expiry| *expiry > time);
                            let code = request.validate(time).err().or_else(|| {
                                if recent.contains_key(request.id()) { Some(Error::Protocol) }
                                else if pending.is_some() || recent.len() >= MAX_REQUESTS { Some(Error::Busy) }
                                else { None }
                            });
                            if let Some(code) = code {
                                let _ = reply.send(Reply::error(request.id(), code));
                                continue;
                            }
                            recent.insert(request.id().to_owned(), request.expiry().ok_or(Error::Protocol)?);
                            outgoing.try_send(request.clone()).map_err(|_| Error::Disconnected)?;
                            pending = Some(Pending { owner, request, reply, failure: None });
                        }
                        Command::Cancel { owner, request_id } => {
                            if let Some(active) = &mut pending
                                && active.owner == owner && active.request.id() == request_id
                            { active.cancel(&outgoing, Error::Cancelled)?; }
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
