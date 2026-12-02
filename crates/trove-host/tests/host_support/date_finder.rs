//! Signed daily daemon startup and same-window evidence on a disposable replica.
#[path = "../daemon_views/support.rs"]
mod process;

use super::{NasHost, id, subscription::samples};
pub(crate) use process::guarded;
use process::{Daemon, check, successful_exit, unmounted};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::process::{Child, Command};
use trove_host::{Error, Result};
use trove_management::api::SubscriptionKey;

pub(crate) struct Volume {
    run: PathBuf,
    mount: PathBuf,
    mapping: PathBuf,
    workspace: String,
    root_item: String,
    view: String,
    mount_id: String,
}

impl Volume {
    pub(crate) async fn new(
        mapping: &Path,
        workspace: &str,
        root_item: &str,
        view: &str,
    ) -> Result<Self> {
        let base = std::env::var_os("TROVE_DAEMON_VIEW_RUN_ROOT")
            .ok_or(Error::Invalid("signed volume needs its private run root"))?;
        let run = tempfile::Builder::new()
            .prefix("date-")
            .tempdir_in(fs::canonicalize(base)?)?
            .keep();
        // Finder can resolve volumes by their display name when it follows a file reference.
        let name = run
            .file_name()
            .ok_or(Error::Invalid("missing fixture name"))?;
        let mount = run.join(name);
        fs::create_dir(&mount)?;
        fs::create_dir(run.join("native"))?;
        let init = Command::new(env!("CARGO_BIN_EXE_trove-daemon"))
            .arg("--data-root")
            .arg(run.join("library"))
            .arg("init")
            .output()
            .await?;
        check(
            init.status.success(),
            "could not initialize isolated mount replica",
        )?;
        Ok(Self {
            run,
            mount,
            mapping: mapping.into(),
            workspace: workspace.into(),
            root_item: root_item.into(),
            view: view.into(),
            mount_id: id(),
        })
    }

    pub(crate) async fn mounted(
        &self,
        initialize: bool,
        probe: impl AsyncFnOnce(&Path) -> Result<()>,
    ) -> Result<String> {
        let mount = &self.mount;
        let phase = if initialize { "mount-init" } else { "mount" };
        let mut command = Command::new(env!("CARGO_BIN_EXE_trove-daemon"));
        command
            .arg("--data-root")
            .arg(self.run.join("library"))
            .args(["--log-filter", "off", phase])
            .arg("--mount-id")
            .arg(&self.mount_id)
            .arg("--mount-path")
            .arg(mount)
            .arg("--workspace-id")
            .arg(&self.workspace)
            .arg("--root-item-id")
            .arg(&self.root_item)
            .arg("--remote-read-config")
            .arg(&self.mapping)
            .arg("--sync-metadata")
            .arg("--view")
            .arg(format!("{}=date-type", self.view))
            .arg("--volume-name")
            .arg(mount.file_name().expect("fixture has a name"))
            .arg("--uid")
            .arg(nix::unistd::geteuid().to_string())
            .arg("--gid")
            .arg(nix::unistd::getegid().to_string())
            .env("TROVE_BROWSER_NATIVE_DIR", self.run.join("native"));
        let mut daemon = Daemon::spawn(command, &self.run, phase).await?;
        let observed = guarded(async {
            let startup = daemon.ready().await?;
            check(
                startup["mount_id"] == self.mount_id && startup["mount_path"] == json!(mount),
                "unexpected startup identity",
            )?;
            let session = startup["mount_session"]
                .as_str()
                .and_then(|s| uuid::Uuid::parse_str(s).ok())
                .ok_or(Error::Invalid("missing signed mount session"))?
                .to_string();
            check(
                nix::sys::statfs::statfs(mount).is_ok_and(|s| s.filesystem_type_name() == "weftfs"),
                "expected a signed weftfs mount",
            )?;
            Box::pin(probe(mount)).await?;
            Ok((startup, session))
        })
        .await;
        let stopped = daemon.stop("-TERM").await.and_then(|output| {
            successful_exit(&output, observed.as_ref().ok().map(|(startup, _)| startup))
        });
        let detached = unmounted(&self.run, mount, phase).await;
        Error::combine(observed, Error::combine(stopped, detached)).map(|(_, session)| session)
    }

    pub(super) async fn verify_finder_cache(&self) -> Result<()> {
        let cache = weft_file_cache::FileCache::open(
            self.run.join("library/mount-cache"),
            Default::default(),
        )
        .map_err(|_| Error::Invalid("could not reopen the signed volume's read cache"))?;
        let result = samples().into_iter().try_for_each(|(_, bytes)| {
            let version = weft_core::files::Manifest {
                hash: blake3::hash(bytes).to_hex().to_string(),
                size: bytes.len() as u64,
            };
            check(
                cache
                    .coverage(&version)
                    .is_ok_and(|c| c.cached_bytes == version.size),
                "missing verified content in the signed volume's private cache",
            )
        });
        Error::combine(
            result,
            cache
                .close()
                .await
                .map_err(|_| Error::Invalid("could not close the signed volume's read cache")),
        )
    }
}

pub(super) struct Observer {
    child: Child,
    events: PathBuf,
    window: u64,
}

impl Observer {
    pub(super) async fn open(
        root: &Path,
        folder: &Path,
        volume: &Volume,
        nas: &NasHost,
        key: &SubscriptionKey,
    ) -> Result<Self> {
        let tool = std::env::var_os("TROVE_TEST_FINDER_PROBE")
            .ok_or(Error::Invalid("Finder probe required"))?;
        let cli = std::env::var_os("TROVE_TEST_MANAGEMENT_CLI")
            .ok_or(Error::Invalid("management CLI required"))?;
        let spec = root.join("finder.json");
        let events = root.join("finder-events.jsonl");
        let endpoints = nas
            .endpoints()
            .ok_or(Error::Invalid("NAS endpoints missing"))?;
        super::support::write(
            &spec,
            &serde_json::to_vec(&json!({
                "trove":PathBuf::from(cli), "socket":endpoints.management_socket,
                "workspace":key.workspace_id, "subscription":key.item_id,
                "mount":{"id":volume.mount_id, "data_root":volume.run.join("library"), "cas_root":volume.run.join("library/cas")},
            }))
            .map_err(|_| Error::Invalid("invalid Finder sample"))?,
        );
        let child = Command::new("python3")
            .arg(tool)
            .arg(folder)
            .arg(spec)
            .arg(&events)
            .args(["--timeout", "90", "--discover-new"])
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let mut observer = Self {
            child,
            events,
            window: 0,
        };
        let ready = observer.event("ready", None).await?;
        observer.window = ready["window_id"]
            .as_u64()
            .ok_or(Error::Invalid("missing Finder window ID"))?;
        Ok(observer)
    }

    async fn event(&mut self, name: &str, leaf: Option<&str>) -> Result<Value> {
        tokio::time::timeout(Duration::from_secs(100), async {
            let mut poll = tokio::time::interval(Duration::from_millis(50));
            loop {
                poll.tick().await;
                let exited = self.child.try_wait()?.is_some();
                let text = match fs::read_to_string(&self.events) {
                    Ok(text) => text,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
                    Err(error) => return Err(error.into()),
                };
                for line in text.lines() {
                    if let Ok(event) = serde_json::from_str::<Value>(line)
                        && event["event"] == name
                        && leaf.is_none_or(|name| event["name"] == name)
                    {
                        return Ok(event);
                    }
                }
                check(!exited, "Finder observer exited before the required event")?;
            }
        })
        .await
        .map_err(|_| Error::Invalid("timed out waiting for the Finder window"))?
    }

    pub(super) async fn sample(&mut self, index: usize, command: &str) -> Result<()> {
        let (source, body) = samples()[index];
        let name = format!("fx.Sample room {source}.bin");
        let sample = self.event("sample", Some(&name)).await?;
        let read = &sample["read"];
        check(
            sample["window_id"] == self.window
                && read["status"] == "read"
                && read["command_id"] == command
                && read["published_files"] == index + 1
                && read["sha256"] == format!("{:x}", Sha256::digest(body))
                && read["length"] == body.len()
                && read["cold_first_block"] == true
                && read["content_hash"] == blake3::hash(body).to_hex().as_str()
                && read["published_targets"]
                    .as_object()
                    .is_some_and(|targets| targets.values().any(|v| v == &read["canonical_file"]))
                && read["published_targets"]
                    .as_object()
                    .map(|targets| targets.len())
                    == Some(index + 1),
            "Finder did not read the committed target during the same job",
        )?;
        eprintln!(
            "signed Finder window {} observed member {} at {} s, verified {} bytes with {}/3 published",
            self.window,
            index + 1,
            sample["visible_at_s"],
            read["length"],
            index + 1
        );
        if index == 1 {
            let finished = self.event("finished", None).await?;
            check(
                finished["status"] == "observed" && self.child.wait().await?.success(),
                "Finder observation failed",
            )?;
        }
        Ok(())
    }
}
