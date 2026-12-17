//! A single owner connection, one verified provider process and no product state.
use crate::config::PROVIDER_CALL_TIMEOUT as CALL_TIMEOUT;
use buffa::Message;
use futures::{FutureExt, future::BoxFuture};
use std::{
    collections::HashMap,
    env,
    ffi::{OsStr, OsString},
    io,
    os::unix::{ffi::OsStrExt, fs::PermissionsExt},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::copy,
    net::{UnixListener, UnixStream},
    time::timeout,
};
use trove_core::library::views::ProviderManifestMetadata;
use weft_plugin_host::{
    Attempt, CONTROL_TIMEOUT, Endpoint, Error, Executable, FrameStream, Host, PluginHandle,
    ProgressReceiver, ProgressSink, Registration,
};
use weft_plugin_sdk::{
    ActionRequest, ActionResponse, CacheStats, Call, CancellationToken, ConnectError,
    DiscoverRequest, DiscoveryStream, Invocation, Manifest, PROTOCOL_VERSION, Plugin, PluginStream,
    ProviderCapacity, ReadRequest, ReleaseRequest, Server, Target, process_slots,
};

#[cfg(test)]
mod tests;

const DISCOVERY_STATS_ACTION: &str = "trove.discovery_stats.v1";
const MAX_DISCOVERY_STATS_BYTES: usize = 4096;

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    run_with_args(env::args_os().skip(1)).await
}

async fn run_with_args(
    args: impl Iterator<Item = OsString>,
) -> Result<(), Box<dyn std::error::Error>> {
    let socket = env::var_os("WEFT_PLUGIN_SOCKET")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .ok_or("missing executor socket")?;
    if env::var("WEFT_PLUGIN_PROTOCOL_VERSION")
        .ok()
        .and_then(|s| s.parse::<u32>().ok())
        != Some(PROTOCOL_VERSION)
        || env::var_os(Executable::INHERITED_FD_ENV).is_some()
    {
        return Err("invalid executor environment".into());
    }
    let registration = registration(args, env::vars_os())?;
    serve(socket, registration).await?;
    Ok(())
}

fn registration(
    mut args: impl Iterator<Item = OsString>,
    environment: impl IntoIterator<Item = (OsString, OsString)>,
) -> Result<Registration, &'static str> {
    if args.next().as_deref() != Some(OsStr::new("executor")) {
        return Err("invalid executor role");
    }
    let mut identity = || {
        args.next()
            .and_then(|value| value.into_string().ok())
            .filter(|value| !value.is_empty())
            .ok_or("missing provider identity")
    };
    let id = identity()?;
    let artifact = identity()?;
    let path = args
        .next()
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .ok_or("expected an absolute provider executable")?;
    let mut registration = Registration::executable(id, artifact, path);
    if let Endpoint::Executable(exe) = &mut registration.endpoint {
        exe.args = args.collect();
        // The owner used Host's env_clear and supplied only this provider's
        // explicit environment. Each hop owns its own socket, slots and protocol.
        exe.env = environment
            .into_iter()
            .filter(|(key, _)| !key.as_bytes().starts_with(b"WEFT_PLUGIN_"))
            .collect();
    }
    Ok(registration)
}

async fn serve(socket: PathBuf, registration: Registration) -> io::Result<()> {
    let mut signals = weft_host::Signals::install()?;
    let slots = process_slots().map_err(io::Error::other)?;
    let capacity = ProviderCapacity::new(slots, slots).map_err(io::Error::other)?;
    weft_host::private_directory(
        socket
            .parent()
            .ok_or_else(|| io::Error::other("invalid socket"))?,
    )?;
    let (bound, listener) = weft_host::BoundSocket::bind(&socket)?;
    let (owner, _) = tokio::select! {
        _ = signals.wait() => return Ok(()),
        result = timeout(CONTROL_TIMEOUT, listener.accept()) => result??,
    };
    drop(listener);
    drop(bound);

    let host = Host::with_capacity(capacity);
    let result = session(&host, registration, owner, &mut signals).await;
    // This also joins a startup cancelled before its handshake completed.
    let close = host.close().await;
    result?;
    close.map_err(|_| io::Error::other("executor provider shutdown failed"))
}

async fn session(
    host: &Host,
    registration: Registration,
    owner: UnixStream,
    signals: &mut weft_host::Signals,
) -> io::Result<()> {
    // Server::serve normally accepts another connection after EOF. Give it
    // one private connection so losing this owner also retires idle providers.
    let directory = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()?;
    let path = directory.path().join("sdk.sock");
    let listener = UnixListener::bind(&path)?;
    let local = UnixStream::connect(&path).await?;
    directory.close()?;
    let mut transport = Box::pin(relay_connection(owner, local));
    let provider = tokio::select! {
        biased;
        _ = signals.wait() => return Ok(()),
        result = &mut transport => return result,
        result = host.register(registration) =>
            result.map_err(|_| io::Error::other("executor provider handshake failed"))?,
    };
    let stop = CancellationToken::new();
    let gateway = Gateway {
        disconnected: stop.clone(),
        provider: provider.clone(),
        lease_key: blake3::hash(trove_core::capability_token()?.as_bytes()),
        calls: Mutex::default(),
    };
    let server = Server::new(gateway).map_err(io::Error::other)?;
    let service = server.serve(listener, stop.clone());
    tokio::pin!(service);
    let result = tokio::select! {
        result = &mut service => {
            result?;
            // Flush the SDK Shutdown reply before closing the owner's stream.
            return timeout(CONTROL_TIMEOUT, transport).await?;
        }
        _ = provider.wait_exit() => Err(io::Error::other("executor provider exited")),
        _ = signals.wait() => Ok(()),
        result = &mut transport => result,
    };
    // On provider exit there is no peer left to drain. Close both halves
    // immediately so neither SDK grace nor a stalled reader delays reaping.
    drop(transport);
    stop.cancel();
    service.await?;
    result
}

async fn relay_connection(mut owner: UnixStream, mut local: UnixStream) -> io::Result<()> {
    let (mut owner_in, mut owner_out) = owner.split();
    let (mut local_in, mut local_out) = local.split();
    // Stop on either EOF, even if the other side is waiting for an active call.
    tokio::select! {
        result = copy(&mut owner_in, &mut local_out) => result,
        result = copy(&mut local_in, &mut owner_out) => result,
    }
    .map(|_| ())
}

type Drain = BoxFuture<'static, Result<(), ConnectError>>;

struct Gateway {
    disconnected: CancellationToken,
    provider: PluginHandle,
    lease_key: blake3::Hash,
    // Exactly one SDK Server owns this map. Its lease IDs are unique across
    // all requests, attempts and both admission lanes for its entire lifetime.
    calls: Mutex<HashMap<u64, Drain>>,
}

// Only opted-in Describe files carry this fixed trailer. Ingest keeps the
// opaque Target until Read or Release and projects public_metadata separately.
// Authenticate the original outer scope and the entire target (including the
// inner lease) so another attempt, account or Describe cannot reuse the tag.
fn lease_tag(key: &blake3::Hash, invocation: &Invocation, target: &Target) -> blake3::Hash {
    let mut describe = invocation.clone();
    describe.lease_id = target.release_lease_id;
    let mut tag = blake3::Hasher::new_keyed(key.as_bytes());
    tag.update(blake3::hash(&describe.encode_to_vec()).as_bytes());
    tag.update(&target.encode_to_vec());
    tag.finalize()
}

fn restore_target(
    key: &blake3::Hash,
    invocation: &Invocation,
    target: Option<&mut Target>,
) -> Result<(), ConnectError> {
    let invalid = || ConnectError::invalid_argument("invalid executor Describe lease");
    let target = target.ok_or_else(invalid)?;
    if target.release_lease_id == 0 {
        return Ok(());
    }
    let (body, tag) = target
        .metadata
        .split_last_chunk::<{ blake3::OUT_LEN }>()
        .ok_or_else(invalid)?;
    let tag = *tag;
    let (original, lease) = body.split_last_chunk::<8>().ok_or_else(invalid)?;
    let len = original.len();
    let lease = u64::from_be_bytes(*lease);
    target.metadata.truncate(len + 8);
    if target.directory || lease == 0 || lease_tag(key, invocation, target) != tag {
        return Err(invalid());
    }
    target.metadata.truncate(len);
    target.release_lease_id = lease;
    Ok(())
}

fn drain_result(result: Result<(), Error>) -> Result<(), ConnectError> {
    match result {
        Err(error) if error.is_protocol() => {
            Err(ConnectError::data_loss("provider protocol failed"))
        }
        Err(error) if error.has_cleanup() || matches!(error, Error::WorkerStopped) => {
            Err(ConnectError::internal("provider call did not drain"))
        }
        // Ordinary business errors were delivered on the call.
        _ => Ok(()),
    }
}

fn inner_attempt(call: &Call) -> Result<Attempt, ConnectError> {
    let outer = &call.invocation;
    let attempt = Attempt::new(&outer.request_id, outer.attempt).map_err(call_error)?;
    attempt
        .bind_account_ref(call.account_ref())
        .map_err(call_error)?;
    // The operation header is private to SDK Open. Give each admitted
    // sibling its own inner operation, including lease-zero cancellation.
    attempt
        .child(&format!("{:064x}", outer.lease_id))
        .map_err(call_error)
}

fn discovery_stats_payload(payload: &[u8]) -> Option<Vec<u8>> {
    if payload.len() > MAX_DISCOVERY_STATS_BYTES {
        return None;
    }
    let stats = trove_management::DiscoveryStats::parse(payload)?;
    let normalized = serde_json::to_vec(&stats).ok()?;
    (normalized.len() <= MAX_DISCOVERY_STATS_BYTES).then_some(normalized)
}

impl Gateway {
    async fn unary<T, F>(
        &self,
        call: &Call,
        open: impl FnOnce(PluginHandle, Attempt) -> F,
    ) -> Result<T, ConnectError>
    where
        T: Clone + Send + Sync + 'static,
        F: Future<Output = Result<T, Error>> + Send + 'static,
    {
        let attempt = inner_attempt(call)?;
        let cancel = attempt.clone();
        // The SDK can drop this unary future on cancellation. Keep the same
        // in-flight operation alive for finish_call to cancel and join.
        let operation = open(self.provider.clone(), attempt).shared();
        let drain = operation.clone();
        self.calls.lock().expect("executor leases").insert(
            call.invocation.lease_id,
            Box::pin(async move {
                cancel.cancel();
                drain_result(drain.await.map(|_| ()))
            }),
        );
        operation.await.map_err(call_error)
    }

    fn forward<F: Send + 'static>(
        &self,
        call: Call,
        open: impl FnOnce(&Attempt) -> Result<FrameStream<F>, Error>,
        mut rebind: impl FnMut(&mut F, &Invocation) -> bool + Send + 'static,
    ) -> Result<connectrpc::ServiceStream<F>, ConnectError> {
        let (sink, mut progress) = ProgressSink::channel();
        let attempt = inner_attempt(&call)?.with_progress(sink);
        let stream = Arc::new(tokio::sync::Mutex::new(open(&attempt).map_err(call_error)?));
        let drain = stream.clone();
        self.calls.lock().expect("executor leases").insert(
            call.invocation.lease_id,
            Box::pin(async move {
                // The SDK drops the producer before calling finish_call, even for
                // an unpolled stream. Join only this worker and its remote cleanup.
                drain_result(drain.lock().await.cancel_and_wait().await)
            }),
        );
        let disconnected = self.disconnected.clone();
        Ok(Box::pin(async_stream::try_stream! {
            let mut stream = stream.lock().await;
            while let Some(mut frame) = next(&mut stream, &mut progress, &call, &disconnected).await? {
                if rebind(&mut frame, &call.invocation) {
                    yield frame;
                }
            }
        }))
    }
}

async fn next<F>(
    stream: &mut FrameStream<F>,
    progress: &mut ProgressReceiver,
    call: &Call,
    disconnected: &CancellationToken,
) -> Result<Option<F>, ConnectError> {
    // Keep the same receive/ACK and deadline across coalesced observations.
    let message = stream.message();
    tokio::pin!(message);
    loop {
        tokio::select! {
            biased;
            _ = call.cancelled.cancelled() => return Err(ConnectError::canceled("executor call cancelled")),
            Some(update) = progress.changed() => {
                if let Some(value) = update.progress {
                    call.progress.report(value)?;
                }
            }
            result = &mut message => {
                if result.as_ref().is_err_and(Error::is_disconnected) {
                    // Let the supervisor close the outer connection on confirmed
                    // exit. An ordinary RPC reply here would erase local evidence
                    // of transport loss and make the owner's checkpoint terminal.
                    tokio::select! {
                        _ = call.cancelled.cancelled() => (),
                        _ = timeout(Duration::from_millis(500), disconnected.cancelled()) => (),
                    }
                }
                return result.map_err(call_error);
            },
        }
    }
}

fn call_error(error: Error) -> ConnectError {
    match error {
        Error::Rpc(remote) | Error::RemoteTimeout(remote) => (*remote).clone(),
        Error::Cancelled => ConnectError::canceled("provider call cancelled"),
        Error::StaleAttempt => ConnectError::aborted("provider attempt retired"),
        Error::Timeout => ConnectError::deadline_exceeded("provider call deadline exceeded"),
        Error::Capacity => ConnectError::resource_exhausted("provider capacity exhausted"),
        Error::Invalid(_) => ConnectError::invalid_argument("invalid provider request"),
        _ => ConnectError::internal("provider execution failed"),
    }
}

impl Plugin for Gateway {
    fn manifest(&self) -> Manifest {
        // Preserve the full verified declaration for the owner's comparison.
        // Server assigns its own instance ID.
        self.provider.manifest().clone()
    }

    fn cache_stats(&self) -> Option<CacheStats> {
        self.provider.cache_stats().map(|stats| CacheStats {
            cache_hits: stats.cache_hits,
            cache_misses: stats.cache_misses,
            cache_evictions: stats.cache_evictions,
            cold_rebuilds: stats.cold_rebuilds,
            cache_entries: stats.cache_entries,
            cache_bytes: stats.cache_bytes,
            ..Default::default()
        })
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        let key = self.lease_key;
        self.forward(
            call,
            |attempt| {
                self.provider
                    .discover_stream(attempt, request, CALL_TIMEOUT)
            },
            move |frame, invocation| {
                // The inner Host has already validated the marker against its
                // own Describe invocation and rejected it on listings/directories.
                if let Some(entry) = frame.entry.as_option_mut()
                    && entry.release_lease_id != 0
                {
                    entry
                        .metadata
                        .extend_from_slice(&entry.release_lease_id.to_be_bytes());
                    entry.release_lease_id = invocation.lease_id;
                    let tag = lease_tag(&key, invocation, entry);
                    entry.metadata.extend_from_slice(tag.as_bytes());
                }
                frame.invocation = Some(invocation.clone()).into();
                true
            },
        )
    }

    async fn release(&self, call: Call, mut request: ReleaseRequest) -> Result<(), ConnectError> {
        restore_target(
            &self.lease_key,
            &call.invocation,
            request.target.as_option_mut(),
        )?;
        self.unary(&call, |provider, attempt| async move {
            provider
                .release_when_ready(&attempt, request, CALL_TIMEOUT)
                .await
        })
        .await
    }

    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> Result<ActionResponse, ConnectError> {
        let manifest = self.provider.manifest();
        if request.action != DISCOVERY_STATS_ACTION
            || !request.payload.is_empty()
            || !request.context.is_empty()
            || call.account_ref().is_some()
            || call.invocation.lease_id == 0
            || call.invocation.instance_id.is_empty()
            || request.invocation.as_option() != Some(&call.invocation)
            || !manifest.capabilities.iter().any(|c| c == "action")
            || !ProviderManifestMetadata::parse(&manifest.metadata)
                .is_ok_and(|metadata| metadata.discovery_stats)
        {
            return Err(ConnectError::unimplemented("action not supported"));
        }

        // Rebuild both envelopes. Only the fixed operation and typed counters
        // cross this boundary, never arbitrary fields or provider error details.
        let payload = self
            .unary(&call, |provider, attempt| async move {
                provider
                    .action(
                        &attempt,
                        ActionRequest {
                            action: DISCOVERY_STATS_ACTION.into(),
                            ..Default::default()
                        },
                        CALL_TIMEOUT,
                    )
                    .await
                    .map(|response| discovery_stats_payload(&response.payload))
            })
            .await
            .map_err(|error| ConnectError::new(error.code, "provider discovery stats failed"))?
            .ok_or_else(|| ConnectError::data_loss("invalid provider discovery stats"))?;
        Ok(ActionResponse {
            invocation: Some(call.invocation).into(),
            payload,
            ..Default::default()
        })
    }

    async fn read(
        &self,
        call: Call,
        mut request: ReadRequest,
    ) -> Result<PluginStream, ConnectError> {
        restore_target(
            &self.lease_key,
            &call.invocation,
            request.target.as_option_mut(),
        )?;
        let mut sequence = 0;
        self.forward(
            call,
            |attempt| self.provider.read(attempt, request, CALL_TIMEOUT),
            move |frame, invocation| {
                // Host merges Observe and in-band progress. Use one reporter
                // per stage and keep byte/completion credits contiguous.
                if frame.progress.is_set() {
                    return false;
                }
                sequence += 1;
                frame.sequence = sequence;
                frame.invocation = Some(invocation.clone()).into();
                true
            },
        )
    }

    async fn finish_call(&self, call: Call) -> Result<(), ConnectError> {
        let drain = self
            .calls
            .lock()
            .expect("executor leases")
            .remove(&call.invocation.lease_id);
        match drain {
            Some(drain) => drain.await,
            None => Ok(()),
        }
    }
}
