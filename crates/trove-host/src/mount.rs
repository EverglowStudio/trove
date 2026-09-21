//! macOS FSKit composition owned by the same Trove host, Owner and CAS.
//! Only a successful OS mount, a matching mount table entry and the shared
//! host's strict Attach can produce `Mounted`.

mod command;
mod filesystem;
#[cfg(test)]
mod tests;
mod transport;

use crate::{Completion, Error, Result, TroveHost};
use futures::{FutureExt, future::Shared};
use std::{path::PathBuf, sync::Arc};
use tokio::sync::{oneshot, watch};
use tokio_util::sync::CancellationToken;
pub use weft_file_cache::CacheLimits;
use weft_file_host::{FileHost, mount::MountHost};
pub use weft_writeback::Limits as WritebackLimits;

/// The root Item and mount directory must already exist. No namespace override
/// or automatic library/schema creation is accepted by the product mount API.
#[derive(Clone)]
pub struct Config {
    pub workspace_id: String,
    pub root_item_id: String,
    pub mount_id: String,
    pub path: PathBuf,
    pub volume_name: String,
    pub uid: u32,
    pub gid: u32,
    pub max_realized_entries: u64,
    pub cache: CacheLimits,
    pub writeback: WritebackLimits,
    /// An explicitly authenticated existing connection for non-local versions.
    pub remote: Option<weft_core::client::Client>,
}

impl Config {
    fn validate(&self) -> Result<()> {
        for id in [&self.mount_id, &self.root_item_id] {
            if !uuid::Uuid::parse_str(id).is_ok_and(|parsed| parsed.to_string() == *id) {
                return Err(Error::Invalid(
                    "canonical mount and root Item UUIDs required",
                ));
            }
        }
        if self.workspace_id.is_empty()
            || self.workspace_id.len() > 128
            || self.workspace_id.contains('\0')
            || self.volume_name.is_empty()
            || self.volume_name.len() > 255
            || self.volume_name.contains('\0')
            || self.max_realized_entries == 0
        {
            return Err(Error::Invalid("mount configuration"));
        }
        // The OS mount table is line-oriented. Spaces remain supported.
        if !self.path.is_absolute()
            || self
                .path
                .to_str()
                .is_none_or(|p| p.contains(['\0', '\n', '\r']))
        {
            return Err(Error::Invalid("absolute UTF-8 mount directory required"));
        }
        Ok(())
    }

    fn options(&self) -> weft_file_host::mount::MountOptions {
        weft_file_host::mount::MountOptions {
            catalog: weft_mount_catalog::MountConfig {
                mount_id: self.mount_id.clone(),
                space: weft_storage::items::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: self.workspace_id.clone(),
                },
                root_item_id: self.root_item_id.clone(),
                max_realized_entries: self.max_realized_entries,
            },
            cache: self.cache,
            writeback: self.writeback.clone(),
            uid: self.uid,
            gid: self.gid,
            volume_name: self.volume_name.clone(),
            remote: self.remote.clone(),
        }
    }
}

/// Contains no endpoint, token or private resource URL. The public session is
/// exactly the one negotiated by the real extension's Bootstrap request.
#[derive(Clone, Debug)]
pub struct Mounted {
    pub path: PathBuf,
    pub info: weft_mount_bridge::MountInfo,
}

type Opening = Shared<futures::future::BoxFuture<'static, Result<Mounted>>>;

/// The admission slot owns the completion, not an individual API observer.
#[derive(Clone)]
pub(crate) struct Lifetime {
    opening: Opening,
    done: Completion,
    stop: CancellationToken,
    failure: watch::Receiver<Option<Error>>,
}

impl Lifetime {
    fn start(files: Arc<FileHost>, config: Config, initialize: bool) -> Self {
        let stop = CancellationToken::new();
        let (ready, opening) = oneshot::channel();
        let (failure, failed) = watch::channel(None);
        let cancelled = stop.clone();
        let task =
            tokio::spawn(
                async move { run(files, config, initialize, cancelled, ready, failure).await },
            );
        Self {
            opening: async move {
                opening
                    .await
                    .map_err(|_| Error::Invalid("mount startup worker stopped"))?
            }
            .boxed()
            .shared(),
            done: async move { task.await? }.boxed().shared(),
            stop,
            failure: failed,
        }
    }

    pub(crate) fn request_close(&self) {
        self.stop.cancel();
    }

    pub(crate) async fn close(&self) -> Result<()> {
        self.request_close();
        self.done.clone().await
    }

    pub(crate) async fn wait_stopped(&self) -> Result<()> {
        let mut failure = self.failure.clone();
        tokio::select! {
            result = self.done.clone() => result,
            result = async {
                loop {
                    if let Some(error) = failure.borrow_and_update().clone() {
                        return Err(error);
                    }
                    if failure.changed().await.is_err() {
                        return self.done.clone().await;
                    }
                }
            } => result,
        }
    }
}

impl TroveHost {
    /// Explicitly initialize a new mount domain inside this existing library,
    /// perform the real OS mount and attach that same extension session.
    pub async fn initialize_mount(&self, config: Config) -> Result<Mounted> {
        self.start_mount(config, true)?.await
    }

    /// Strictly reopen the existing catalog/writeback domain and mount it.
    pub async fn open_mount(&self, config: Config) -> Result<Mounted> {
        self.start_mount(config, false)?.await
    }

    fn start_mount(&self, config: Config, initialize: bool) -> Result<Opening> {
        config.validate()?;
        let mut admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() || admission.mount.is_some() {
            return Err(Error::Invalid("mount already started or host closing"));
        }
        let mount = Lifetime::start(self.files.clone(), config, initialize);
        let opening = mount.opening.clone();
        admission.mount = Some(mount);
        Ok(opening)
    }

    /// Observe mount/transport failure even when the optional UDSs are not used.
    pub async fn wait_mount_stopped(&self) -> Result<()> {
        let mount = self
            .admission
            .lock()
            .expect("Trove host admission")
            .mount
            .clone()
            .ok_or(Error::Invalid("mount has not started"))?;
        tokio::select! {
            result = mount.wait_stopped() => result,
            error = self.files.wait_failure() => Err(error.into()),
        }
    }
}

fn cancelled(stop: &CancellationToken) -> Result<()> {
    if stop.is_cancelled() {
        Err(Error::MountCancelled)
    } else {
        Ok(())
    }
}

async fn run(
    files: Arc<FileHost>,
    config: Config,
    initialize: bool,
    stop: CancellationToken,
    ready: oneshot::Sender<Result<Mounted>>,
    failure: watch::Sender<Option<Error>>,
) -> Result<()> {
    let mut host: Option<Arc<MountHost>> = None;
    let mut listener: Option<transport::Listener> = None;
    let mut attempted = false;
    let result = async {
        cancelled(&stop)?;
        let directory = filesystem::Directory::prepare(config.path.clone(), files.root().into()).await?;
        filesystem::require_unmounted(&config.path).await?;
        cancelled(&stop)?;
        let mounted = if initialize {
            files.initialize_mount(config.options()).await?
        } else {
            // Publisher::open can initialize an absent mount in an existing
            // catalog. Product reopen must first require this exact domain.
            let catalog = weft_mount_catalog::CatalogStore::open(&files.platform())
                .await.map_err(weft_file_host::Error::from)?;
            catalog.get(&config.mount_id, weft_mount_catalog::OccurrenceId::ROOT)
                .await.map_err(weft_file_host::Error::from)?;
            files.open_mount(config.options()).await?
        };
        host = Some(mounted.clone());
        cancelled(&stop)?;
        listener = Some(transport::Listener::start(mounted.clone(), &config.mount_id).await?);
        let connection = listener.as_ref().expect("started listener");
        directory.recheck().await?;
        filesystem::require_unmounted(&config.path).await?;
        cancelled(&stop)?;
        attempted = true;
        let mounting = filesystem::mount(&config.path, &connection.resource, stop.clone());
        tokio::pin!(mounting);
        tokio::select! {
            result = &mut mounting => result?,
            result = connection.done.clone() => {
                stop.cancel();
                let failure = result.err().unwrap_or(Error::Invalid("mount listener stopped unexpectedly"));
                return Error::combine(Err(failure), mounting.await);
            },
            error = files.wait_failure() => {
                stop.cancel();
                return Error::combine(Err(error.into()), mounting.await);
            },
        }
        filesystem::require_owned(&config.path, &connection.resource).await?;
        cancelled(&stop)?;
        // The owner-only API recovers the exact Bootstrap PID/start/nonce. A
        // second synthetic bootstrap or process identity is never manufactured.
        let info = tokio::select! {
            result = mounted.attach_mounted(config.path.clone()) => result?,
            _ = stop.cancelled() => return Err(Error::MountCancelled),
            result = connection.done.clone() => return Err(result.err().unwrap_or(Error::Invalid("mount listener stopped unexpectedly"))),
            error = files.wait_failure() => return Err(error.into()),
        };
        cancelled(&stop)?;
        Ok(Mounted { path: config.path.clone(), info })
    }.await;
    let _ = ready.send(result.clone());
    let mut result = match result {
        Ok(_) => {
            let mounted = host.as_ref().expect("attached host");
            let connection = listener.as_ref().expect("attached listener");
            tokio::select! {
                _ = stop.cancelled() => Ok(()),
                error = mounted.wait_failure() => Err(error.into()),
                result = connection.done.clone() => match result {
                    Err(error) => Err(error),
                    Ok(()) => Err(Error::Invalid("mount listener stopped unexpectedly")),
                },
                error = files.wait_failure() => Err(error.into()),
            }
        }
        Err(error) => Err(error),
    };
    retain_failure(&failure, &result);
    if let Some(mounted) = host.as_ref() {
        // Drain publisher syscalls and release its mounted root descriptor
        // before OS unmount. Ordinary sync and native reply RPCs remain served.
        result = Error::combine(result, mounted.prepare_unmount().await.map_err(Error::from));
        retain_failure(&failure, &result);
    }
    if attempted {
        let connection = listener.as_ref().expect("attempted mount listener");
        // A failed command can still have installed a volume. The exact private
        // resource in the actual table is the authority for our cleanup scope.
        result = Error::combine(
            result,
            filesystem::unmount_owned(&config.path, &connection.resource).await,
        );
        retain_failure(&failure, &result);
    }
    if let Some(mounted) = host {
        // No timeout, socket event or failed command can discharge native reply
        // ownership. A probe-only session may await real Detach/NOTE_EXIT here.
        result = Error::combine(result, mounted.close().await.map_err(Error::from));
        retain_failure(&failure, &result);
    }
    if let Some(connection) = listener {
        result = Error::combine(result, connection.close().await);
    }
    retain_failure(&failure, &result);
    result
}

fn retain_failure(failure: &watch::Sender<Option<Error>>, result: &Result<()>) {
    if let Err(error) = result {
        failure.send_if_modified(|current| {
            if current.is_none() {
                *current = Some(error.clone());
                true
            } else {
                false
            }
        });
    }
}
