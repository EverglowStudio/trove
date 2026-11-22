//! One explicit browser sign-in update, borrowing the existing Management client.
//! Dropping observers never cancels a claimed write or replaces its revision.

use crate::{api, rpc::UnixClient};

mod automatic;
pub(crate) mod dto;
mod native;
pub use automatic::{
    AutomaticBindingStatus, AutomaticCollection, AutomaticError, AutomaticFailure,
    AutomaticSession, AutomaticSnapshot, SiteAuthentication,
};
use connectrpc::{ConnectError, ErrorCode as Code, client::CallOptions};
use futures::{FutureExt, future::BoxFuture};
pub use native::{NativeConfig, refresh_native};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{oneshot, watch},
};
use tokio_util::sync::CancellationToken;
use trove_browser_contract::{
    CredentialRefresh, CredentialRefreshCode as ReceiptCode, CredentialRefreshOutcome as Outcome,
    CredentialRefreshReceipt, CredentialTarget, unix_ms,
};
use trove_browser_helper::Receiver;

const SESSION_MS: u64 = 60 * 60 * 1000;
const RPC_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct Config {
    pub account_id: String,
    pub extension_origin: String,
    /// Production uses 127.0.0.1:19281; zero permits an isolated local test.
    pub listen: SocketAddr,
}

/// Short-lived authorization. Only show it in the explicit connection UI.
#[derive(Clone)]
pub struct Connection {
    pub endpoint: String,
    pub capture_token: String,
    pub expires_at_ms: u64,
    pub target: CredentialTarget,
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid browser credential session: {0}")]
    Invalid(&'static str),
    #[error("browser credential management request failed")]
    Rpc(#[source] Arc<ConnectError>),
    #[error("browser credential receiver failed")]
    Receiver(#[source] Arc<trove_browser_helper::Error>),
    #[error("browser credential native handoff failed")]
    Native(trove_browser_helper::native::Error),
    #[error("browser credential transport failed")]
    Io(#[source] Arc<std::io::Error>),
    #[error("browser credential owner failed")]
    Task(#[source] Arc<tokio::task::JoinError>),
    #[error("browser credential operation and cleanup failed")]
    Cleanup {
        cause: Arc<Error>,
        cleanup: Arc<Error>,
    },
}

type Result<T> = std::result::Result<T, Error>;
type Completion = futures::future::Shared<BoxFuture<'static, Result<()>>>;

impl Error {
    pub fn code(&self) -> ReceiptCode {
        match self {
            Self::Rpc(error) => receipt_code(error.code),
            Self::Invalid(_) => ReceiptCode::InvalidArgument,
            Self::Native(error) => match error {
                trove_browser_helper::native::Error::PermissionRequired => {
                    ReceiptCode::PermissionDenied
                }
                trove_browser_helper::native::Error::Cancelled => ReceiptCode::Canceled,
                trove_browser_helper::native::Error::Expired => ReceiptCode::DeadlineExceeded,
                trove_browser_helper::native::Error::ResourceExhausted => {
                    ReceiptCode::ResourceExhausted
                }
                trove_browser_helper::native::Error::InvalidRequest => ReceiptCode::InvalidArgument,
                trove_browser_helper::native::Error::Protocol => ReceiptCode::DataLoss,
                _ => ReceiptCode::Unavailable,
            },
            Self::Cleanup { cause, .. } => cause.code(),
            Self::Receiver(_) | Self::Io(_) | Self::Task(_) => ReceiptCode::Internal,
        }
    }

    fn combine(result: Result<()>, cleanup: Result<()>) -> Result<()> {
        match (result, cleanup) {
            (Ok(()), result) | (result, Ok(())) => result,
            (Err(cause), Err(cleanup)) => Err(Self::Cleanup {
                cause: Arc::new(cause),
                cleanup: Arc::new(cleanup),
            }),
        }
    }
}

#[derive(Clone, Default)]
pub struct Snapshot {
    pub accepting: bool,
    pub closed: bool,
    pub receipt: Option<CredentialRefreshReceipt>,
    pub failure: Option<Error>,
}

#[derive(Default)]
struct Admission {
    closed: bool,
    receiver: Option<Arc<Receiver>>,
    failure: Option<Error>,
}

/// A single owned update and its loopback receipt. Close before its borrowed RPC client.
pub struct Session {
    admission: Arc<Mutex<Admission>>,
    stop: CancellationToken,
    state: watch::Sender<Snapshot>,
    connection: futures::future::Shared<BoxFuture<'static, Result<Connection>>>,
    done: Completion,
}

impl Session {
    pub fn start(client: UnixClient, config: Config) -> Arc<Self> {
        let admission = Arc::new(Mutex::new(Admission::default()));
        let stop = CancellationToken::new();
        let (state, _) = watch::channel(Snapshot::default());
        let (connected, connection) = oneshot::channel();
        let worker = Worker {
            client,
            config,
            admission: admission.clone(),
            stop: stop.clone(),
            state: state.clone(),
        };
        let task = tokio::spawn(async move {
            let result = worker.run(connected).await;
            let seal = worker
                .admission
                .lock()
                .expect("credential admission")
                .failure
                .clone();
            let result = Error::combine(result, seal.map_or(Ok(()), Err));
            worker.state.send_modify(|state| {
                state.accepting = false;
                state.closed = true;
                state.failure = result.clone().err();
            });
            result
        });
        Arc::new(Self {
            admission,
            stop,
            state,
            connection: async move {
                connection
                    .await
                    .map_err(|_| Error::Invalid("startup did not complete"))?
            }
            .boxed()
            .shared(),
            done: async move { task.await.map_err(|error| Error::Task(Arc::new(error)))? }
                .boxed()
                .shared(),
        })
    }

    pub async fn connection(&self) -> Result<Connection> {
        let connection = self.connection.clone().await?;
        if self.stop.is_cancelled() || now()? >= connection.expires_at_ms {
            return Err(Error::Invalid("session closed"));
        }
        Ok(connection)
    }

    pub fn snapshot(&self) -> Snapshot {
        self.state.borrow().clone()
    }
    pub fn states(&self) -> watch::Receiver<Snapshot> {
        self.state.subscribe()
    }

    /// Serialize sealing with claim. A write that already claimed remains owned.
    pub fn begin_close(&self) {
        let mut admission = self.admission.lock().expect("credential admission");
        admission.closed = true;
        if let Some(receiver) = &admission.receiver
            && let Err(error) = receiver.seal()
        {
            admission
                .failure
                .get_or_insert_with(|| receiver_error(error));
        }
        self.stop.cancel();
    }

    pub async fn close(&self) -> Result<()> {
        self.begin_close();
        self.done.clone().await
    }

    pub async fn wait_stopped(&self) -> Result<()> {
        self.done.clone().await
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.begin_close();
    }
}

struct Worker {
    client: UnixClient,
    config: Config,
    admission: Arc<Mutex<Admission>>,
    stop: CancellationToken,
    state: watch::Sender<Snapshot>,
}

impl Worker {
    async fn prepare(&self) -> Result<(TcpListener, Arc<Receiver>, Connection)> {
        if !self.config.listen.ip().is_loopback() {
            return Err(Error::Invalid("loopback required"));
        }
        let target = prepare_target(&self.client, &self.config.account_id, SESSION_MS).await?;
        let expires_at_ms = target.expires_at_ms;
        let capture_token = trove_core::capability_token().map_err(io_error)?;
        let receiver = Receiver::new_credentials(
            trove_browser_helper::Config {
                capture_token: capture_token.clone(),
                consumer_token: trove_core::capability_token().map_err(io_error)?,
                extension_origin: self.config.extension_origin.clone(),
                authorized_until_ms: expires_at_ms,
            },
            target.clone(),
        )
        .map_err(receiver_error)?;
        let listener = TcpListener::bind(self.config.listen)
            .await
            .map_err(io_error)?;
        let endpoint = format!("http://{}", listener.local_addr().map_err(io_error)?);
        let connection = Connection {
            endpoint,
            capture_token,
            expires_at_ms,
            target,
        };
        Ok((listener, receiver, connection))
    }

    async fn run(&self, connected: oneshot::Sender<Result<Connection>>) -> Result<()> {
        let (listener, receiver, connection) = match self.prepare().await {
            Ok(value) => value,
            Err(error) => {
                let _ = connected.send(Err(error.clone()));
                return Err(error);
            }
        };
        let remaining = target_remaining(&connection.target)?;
        {
            let mut admission = self.admission.lock().expect("credential admission");
            if admission.closed {
                let error = Error::Invalid("session closed before listening");
                let _ = connected.send(Err(error.clone()));
                return Err(error);
            }
            admission.receiver = Some(receiver.clone());
        }
        let target = connection.target.clone();
        let transport_stop = CancellationToken::new();
        let mut server = tokio::spawn(trove_browser_helper::serve(
            listener,
            receiver.clone(),
            transport_stop.clone(),
        ));
        self.state.send_modify(|state| state.accepting = true);
        let _ = connected.send(Ok(connection));
        let expiry = tokio::time::sleep(remaining);
        tokio::pin!(expiry);
        let mut failure = Ok(());
        let mut server_done = false;
        let mut claimed_once = false;
        loop {
            let pending = tokio::select! { biased;
                _ = self.stop.cancelled() => break,
                _ = &mut expiry => break,
                joined = &mut server => {
                    server_done = true;
                    failure = Error::combine(failure, joined_server(joined).and_then(|()| {
                        Err(Error::Invalid("receiver ended before close"))
                    }));
                    break;
                },
                value = receiver.next_credentials(&self.stop), if !claimed_once => value,
            };
            let receipt = match pending {
                Ok(Some(value)) => value,
                Ok(None) => break,
                Err(error) => {
                    failure = Error::combine(failure, Err(receiver_error(error)));
                    break;
                }
            };
            self.state
                .send_modify(|state| state.receipt = Some(receipt.clone()));
            let claimed = {
                let admission = self.admission.lock().expect("credential admission");
                if admission.closed {
                    break;
                }
                now().and_then(|now| {
                    receiver
                        .claim_credentials(&receipt.request_id, now)
                        .map_err(receiver_error)
                })
            };
            let request = match claimed {
                Ok(value) => value,
                Err(error) => {
                    failure = Error::combine(failure, Err(error));
                    break;
                }
            };
            self.state.send_modify(|state| {
                state.accepting = false;
                if let Some(receipt) = &mut state.receipt {
                    receipt.outcome = Outcome::Writing;
                }
            });
            claimed_once = true;
            // No select on close/observer here: this one RPC is owned to its deadline.
            let result = self.write(&target, request).await;
            let outcome = match &result {
                Ok(revision) => Outcome::Updated {
                    credential_revision: revision.to_string(),
                },
                Err(error) => outcome(error),
            };
            let finished = receiver.finish_credentials(&receipt.request_id, outcome);
            failure = Error::combine(failure, result.map(|_| ()));
            match finished {
                Ok(receipt) => self.state.send_modify(|state| {
                    state.receipt = Some(receipt);
                    state.failure = failure.clone().err();
                }),
                Err(error) => {
                    failure = Error::combine(failure, Err(receiver_error(error)));
                    break;
                }
            }
        }
        // Keep the receipt alive until close; stop transport only after the write settled.
        self.state.send_modify(|state| state.accepting = false);
        failure = Error::combine(failure, receiver.seal().map_err(receiver_error));
        failure = Error::combine(
            failure,
            receiver
                .cancel_pending_credentials()
                .map_err(receiver_error),
        );
        let last_receipt = self.state.borrow().receipt.clone();
        if let Some(receipt) = last_receipt
            && let Ok(actual) = receiver
                .credential_receipt(&receipt.request_id, now().unwrap_or(target.expires_at_ms))
        {
            self.state.send_modify(|state| state.receipt = Some(actual));
        }
        transport_stop.cancel();
        if !server_done {
            failure = Error::combine(failure, joined_server(server.await));
        }
        Error::combine(failure, receiver.clear().map_err(receiver_error))
    }

    async fn write(&self, target: &CredentialTarget, request: CredentialRefresh) -> Result<u64> {
        write_refresh(&self.client, target, request).await
    }
}

async fn prepare_target(
    client: &UnixClient,
    account_id: &str,
    lifetime_ms: u64,
) -> Result<CredentialTarget> {
    let binding = client
        .prepare_browser_credential_with_options(
            api::AccountKey {
                account_id: account_id.to_owned(),
                ..Default::default()
            },
            CallOptions::default().with_timeout(RPC_TIMEOUT),
        )
        .await
        .map_err(|error| Error::Rpc(Arc::new(error)))?
        .into_owned();
    target_from_binding(binding, account_id, lifetime_ms)
}

fn target_from_binding(
    binding: api::BrowserCredentialBinding,
    account_id: &str,
    lifetime_ms: u64,
) -> Result<CredentialTarget> {
    let account = binding
        .account
        .into_option()
        .ok_or(Error::Invalid("missing account"))?;
    let credential = binding
        .credential
        .into_option()
        .ok_or(Error::Invalid("missing credential status"))?;
    if account.id != account_id || !account.enabled {
        return Err(Error::Invalid("account binding differs"));
    }
    let rule_ref = dto::rule_contract(
        binding
            .rule
            .into_option()
            .ok_or(Error::Invalid("missing browser rule"))?,
    );
    if binding.collection_json.len() > trove_browser_contract::rules::MAX_COLLECTION_BYTES {
        return Err(Error::Invalid("browser collection exceeds budget"));
    }
    let collection = serde_json::from_slice(&binding.collection_json)
        .map_err(|_| Error::Invalid("invalid browser collection"))?;
    let expires_at_ms = now()?
        .checked_add(lifetime_ms)
        .ok_or(Error::Invalid("clock overflow"))?;
    let target = CredentialTarget {
        version: 1,
        session_id: uuid::Uuid::now_v7().to_string(),
        provider: account.provider,
        account_id: account.id,
        account_label: account.label,
        remote_id: account.remote_id,
        node_id: binding.node_id,
        account_revision: binding.account_revision.to_string(),
        credential_revision: credential.revision.to_string(),
        expires_at_ms,
        rule_ref,
        collection,
    };
    target
        .validate(now()?)
        .map_err(|_| Error::Invalid("invalid credential target"))?;
    Ok(target)
}

async fn write_refresh(
    client: &UnixClient,
    target: &CredentialTarget,
    request: CredentialRefresh,
) -> Result<u64> {
    let request = refresh_request(target, request)?;
    let status = client
        .refresh_browser_credential_with_options(
            request,
            CallOptions::default().with_timeout(RPC_TIMEOUT),
        )
        .await
        .map_err(|error| Error::Rpc(Arc::new(error)))?
        .into_owned();
    confirmed_revision(target, status)
}

fn refresh_request(
    target: &CredentialTarget,
    request: CredentialRefresh,
) -> Result<api::RefreshBrowserCredentialRequest> {
    request
        .validate_for(target, now()?)
        .map_err(|_| Error::Invalid("invalid or expired browser session binding"))?;
    let expected = target
        .credential_revision
        .parse::<u64>()
        .map_err(|_| Error::Invalid("credential revision"))?;
    let account_revision = target
        .account_revision
        .parse::<u64>()
        .map_err(|_| Error::Invalid("account revision"))?;
    let refresh_json = request
        .encode(now()?)
        .map_err(|_| Error::Invalid("invalid browser refresh envelope"))?;
    Ok(api::RefreshBrowserCredentialRequest {
        account_id: target.account_id.clone(),
        expected_node_id: target.node_id.clone(),
        expected_account_revision: account_revision,
        expected_credential_revision: expected,
        refresh_json,
        ..Default::default()
    })
}

fn confirmed_revision(target: &CredentialTarget, status: api::CredentialStatus) -> Result<u64> {
    let expected = target
        .credential_revision
        .parse::<u64>()
        .map_err(|_| Error::Invalid("credential revision"))?;
    if !status.present
        || (status.revision != expected && expected.checked_add(1) != Some(status.revision))
    {
        return Err(Error::Rpc(Arc::new(ConnectError::data_loss(
            "credential update receipt differs",
        ))));
    }
    Ok(status.revision)
}
fn outcome(error: &Error) -> Outcome {
    let code = error.code();
    match error {
        Error::Rpc(value)
            if matches!(
                value.code,
                Code::InvalidArgument
                    | Code::NotFound
                    | Code::PermissionDenied
                    | Code::ResourceExhausted
                    | Code::FailedPrecondition
                    | Code::Aborted
                    | Code::Unauthenticated
                    | Code::AlreadyExists
            ) =>
        {
            Outcome::Rejected { code }
        }
        _ => Outcome::Unconfirmed { code },
    }
}

fn receipt_code(code: Code) -> ReceiptCode {
    match code {
        Code::InvalidArgument => ReceiptCode::InvalidArgument,
        Code::NotFound => ReceiptCode::NotFound,
        Code::PermissionDenied => ReceiptCode::PermissionDenied,
        Code::ResourceExhausted => ReceiptCode::ResourceExhausted,
        Code::FailedPrecondition => ReceiptCode::FailedPrecondition,
        Code::Aborted | Code::AlreadyExists => ReceiptCode::Conflict,
        Code::Canceled => ReceiptCode::Canceled,
        Code::DeadlineExceeded => ReceiptCode::DeadlineExceeded,
        Code::Unavailable => ReceiptCode::Unavailable,
        Code::Unauthenticated => ReceiptCode::Unauthenticated,
        Code::DataLoss => ReceiptCode::DataLoss,
        Code::Internal => ReceiptCode::Internal,
        _ => ReceiptCode::Unknown,
    }
}

fn now() -> Result<u64> {
    unix_ms().map_err(|_| Error::Invalid("clock unavailable"))
}
fn target_remaining(target: &CredentialTarget) -> Result<Duration> {
    Ok(Duration::from_millis(
        target.expires_at_ms.saturating_sub(now()?),
    ))
}
fn receiver_error(error: trove_browser_helper::Error) -> Error {
    Error::Receiver(Arc::new(error))
}
fn io_error(error: std::io::Error) -> Error {
    Error::Io(Arc::new(error))
}
fn joined_server(
    value: std::result::Result<std::io::Result<()>, tokio::task::JoinError>,
) -> Result<()> {
    value
        .map_err(|error| Error::Task(Arc::new(error)))?
        .map_err(io_error)
}
