//! The product converter's process boundary around the existing Trove lifetime owner.
//! JSON ends at this boundary; host control uses typed Rust Connect calls.

mod control;
mod generation;
mod offline;
mod recovery;
mod source_locks;

pub use source_locks::inherit as inherit_source_locks;

use crate::{Config, Error, Result, TroveHost};
use serde::{Deserialize, Serialize};
use std::{fs::File, path::Path, sync::Arc, time::Duration};

pub const PROTOCOL: &str = "weft-product-runtime-v2";
/// This adapter's layout plus the exact existing platform/product/CAS formats.
pub const FORMAT: &str = "trove-p22-v2-root5-items6-body2-jobs2-management3-cas02";
pub const JSON_LIMIT: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Action {
    Check,
    Init,
    Recover,
    Run,
    Health,
    Drain,
}
impl Action {
    fn name(self) -> &'static str {
        match self {
            Self::Check => "check",
            Self::Init => "init",
            Self::Recover => "recover",
            Self::Run => "run",
            Self::Health => "health",
            Self::Drain => "drain",
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceLockFd {
    pub role: String,
    pub fd: i32,
}

fn required_option<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<i32>, D::Error> {
    Option::<i32>::deserialize(deserializer)
}

/// Strict product converter input. Paths and credentials are deliberately not Debug output.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub protocol: String,
    pub action: Action,
    pub request_id: String,
    pub instance_id: String,
    pub session_id: String,
    pub artifact: String,
    pub instance_root: String,
    pub generation: String,
    pub generation_sha256: String,
    pub data_root: String,
    pub target: String,
    pub format: String,
    #[serde(deserialize_with = "required_option")]
    pub writer_lock_fd: Option<i32>,
    pub source_lock_fds: Vec<SourceLockFd>,
}
impl Request {
    pub fn validate(&self) -> Result<()> {
        self.binding().map(|_| ())
    }

    fn validate_descriptors(&self) -> Result<()> {
        let needs_lock = matches!(
            self.action,
            Action::Check | Action::Run | Action::Init | Action::Recover
        );
        if needs_lock != self.writer_lock_fd.is_some()
            || self.writer_lock_fd.is_some_and(|fd| fd < 3)
            || !matches!(self.source_lock_fds.len(), 0 | 2)
            || (!needs_lock && !self.source_lock_fds.is_empty())
        {
            return Err(Error::Invalid("invalid inherited lock descriptors"));
        }
        for (index, source) in self.source_lock_fds.iter().enumerate() {
            if source.fd < 3
                || Some(source.fd) == self.writer_lock_fd
                || source.role != ["file-store-migration", "file-store-writers"][index]
                || self.source_lock_fds[..index]
                    .iter()
                    .any(|other| other.fd == source.fd)
            {
                return Err(Error::Invalid(
                    "source descriptors must be ordered and distinct",
                ));
            }
        }
        Ok(())
    }

    fn binding(&self) -> Result<generation::Binding> {
        if self.protocol != PROTOCOL || self.format != FORMAT {
            return Err(Error::Invalid(
                "unsupported product runtime protocol or format",
            ));
        }
        let offline = matches!(self.action, Action::Check | Action::Init | Action::Recover);
        if !hex(&self.request_id, 32)
            || !hex(&self.instance_id, 32)
            || !hex(&self.artifact, 64)
            || !hex(&self.generation, 32)
            || !hex(&self.generation_sha256, 64)
            || (offline && self.session_id != "offline")
            || (!offline && !hex(&self.session_id, 32))
        {
            return Err(Error::Invalid("invalid product runtime identity"));
        }
        self.validate_descriptors()?;
        let instance = Path::new(&self.instance_root);
        let root = Path::new(&self.data_root);
        if root.as_os_str()
            != instance
                .join("g")
                .join(&self.generation)
                .join("data")
                .as_os_str()
        {
            return Err(Error::Invalid("explicit generation data root required"));
        }
        let socket = instance.join("s");
        if self.target != format!("unix:{}", socket.display()) {
            return Err(Error::Invalid("target does not belong to the instance"));
        }
        // Admit every real listener path before any instance I/O or host open.
        // Keep the same conservative native Unix byte budget for all three.
        if [
            socket,
            root.join("library/management.sock"),
            root.join("library/platform.sock"),
        ]
        .iter()
        .any(|path| path.as_os_str().as_encoded_bytes().len() > 103)
        {
            return Err(Error::Invalid("product socket path exceeds 103 bytes"));
        }
        for directory in [instance, root] {
            generation::canonical(directory)?;
            offline::private_directory(directory)?;
        }
        generation::load(self)
    }

    fn socket(&self) -> &Path {
        Path::new(self.target.strip_prefix("unix:").expect("validated target"))
    }

    fn identity(&self) -> [(&'static str, &str); 12] {
        [
            ("protocol", &self.protocol),
            ("action", self.action.name()),
            ("request-id", &self.request_id),
            ("instance-id", &self.instance_id),
            ("session-id", &self.session_id),
            ("artifact", &self.artifact),
            ("instance-root", &self.instance_root),
            ("generation", &self.generation),
            ("generation-sha256", &self.generation_sha256),
            ("data-root", &self.data_root),
            ("target", &self.target),
            ("format", &self.format),
        ]
    }
}

fn hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Only actual completed operations can construct a successful boundary reply.
#[derive(Serialize)]
pub struct Response {
    #[serde(skip)]
    _writer: Option<File>,
    #[serde(skip)]
    _sources: Vec<File>,
    #[serde(skip)]
    _host: Option<File>,
    #[serde(flatten)]
    identity: serde_json::Map<String, serde_json::Value>,
    ok: bool,
    healthy: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    read_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    drained: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    closed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pending: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    initialized: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    empty: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recovered: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    checked: Option<bool>,
}
impl Response {
    fn success(request: &Request) -> Self {
        let identity = request
            .identity()
            .into_iter()
            .map(|(key, value)| {
                (
                    key.replace('-', "_"),
                    serde_json::Value::String(value.to_owned()),
                )
            })
            .collect();
        let closed = matches!(
            request.action,
            Action::Check | Action::Init | Action::Recover | Action::Drain
        );
        Self {
            _writer: None,
            _sources: Vec::new(),
            _host: None,
            identity,
            ok: true,
            healthy: true,
            read_only: match request.action {
                Action::Check => Some(true),
                Action::Recover => Some(false),
                _ => None,
            },
            drained: (request.action == Action::Drain).then_some(true),
            closed: closed.then_some(true),
            pending: closed.then_some(0),
            initialized: None,
            empty: None,
            recovered: (request.action == Action::Recover).then_some(true),
            checked: (request.action == Action::Recover).then_some(true),
        }
    }
}

/// The caller transfers every inherited lock to this owned operation. Source
/// Files must come from pre-runtime intake; no async path takes a raw FD.
/// Dropping this observer cannot release locks or interrupt the actual close.
pub async fn execute(
    request: Request,
    writer: Option<File>,
    sources: Vec<File>,
) -> Result<Option<Response>> {
    tokio::spawn(async move {
        let binding = request.binding()?;
        let owns_locks = matches!(
            request.action,
            Action::Check | Action::Run | Action::Init | Action::Recover
        );
        if owns_locks != writer.is_some() || sources.len() != request.source_lock_fds.len() {
            return Err(Error::Invalid("lock descriptor ownership required"));
        }
        if let Some(writer) = &writer {
            offline::writer_lock(&request, writer)?;
            source_locks::validate(&binding, &sources)?;
        }
        match request.action {
            Action::Recover => {
                let host_lock = recovery::recover(&request, &binding).await?;
                let mut response = Response::success(&request);
                response._writer = writer;
                response._sources = sources;
                response._host = Some(host_lock);
                Ok(Some(response))
            }
            Action::Check | Action::Init => {
                let mut empty = offline::check(&request, &binding).await?;
                if request.action == Action::Init {
                    if !empty {
                        return Err(Error::Invalid("init requires a wholly empty generation"));
                    }
                    let host = open_host(&request, &binding, true).await?;
                    host.close().await?;
                    empty = offline::check(&request, &binding).await?;
                    if empty {
                        return Err(Error::Invalid("initialized generation was not persisted"));
                    }
                }
                let mut response = Response::success(&request);
                // Keep the inherited OFDs through serialization and stdout flush.
                response._writer = writer;
                response._sources = sources;
                response.initialized = Some(!empty);
                response.empty = Some(empty);
                Ok(Some(response))
            }
            Action::Run => {
                let result = run_owned(request, binding).await;
                // The actual host close has finished, including failures. No
                // externally cancelled observer owns either the host or its gates.
                drop(sources);
                drop(writer);
                result?;
                Ok(None)
            }
            Action::Health | Action::Drain => {
                control::call(&request).await?;
                Ok(Some(Response::success(&request)))
            }
        }
    })
    .await?
}

async fn open_host(
    request: &Request,
    binding: &generation::Binding,
    empty: bool,
) -> Result<Arc<TroveHost>> {
    let config = Config {
        files: weft_file_host::Config {
            data_root: Path::new(&request.data_root).join("library"),
            ingest: weft_ingest::Config {
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(3600),
                max_staging_bytes: 64 * 1024 * 1024 * 1024,
            },
            log_filter: "info".into(),
        },
        routes: None,
    };
    match (empty, binding.external_cas(request)) {
        (true, None) => TroveHost::initialize(config).await,
        (false, None) => TroveHost::open(config).await,
        (true, Some(cas)) => TroveHost::initialize_with_cas(config, cas).await,
        (false, Some(cas)) => TroveHost::open_with_cas(config, cas).await,
    }
}

async fn run_owned(request: Request, binding: generation::Binding) -> Result<()> {
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let empty = offline::check(&request, &binding).await?;
    // Only an explicit matching starting session can initialize an empty run.
    let host = open_host(&request, &binding, empty).await?;
    let result = run_host(host.clone(), request, &mut interrupt, &mut terminate).await;
    Error::combine(result, host.close().await)
}

async fn run_host(
    host: Arc<TroveHost>,
    request: Request,
    interrupt: &mut tokio::signal::unix::Signal,
    terminate: &mut tokio::signal::unix::Signal,
) -> Result<()> {
    host.listen()?;
    let control = control::Control::start(host.clone(), request).await?;
    tokio::select! {
        biased;
        result = host.wait_stopped() => {
            control.close(result.and(Err(Error::Invalid("product listeners stopped")))).await;
        }
        _ = interrupt.recv() => { control.close(Ok(())).await; }
        _ = terminate.recv() => { control.close(Ok(())).await; }
        _ = control.stopped() => {}
    }
    control.finish().await
}
