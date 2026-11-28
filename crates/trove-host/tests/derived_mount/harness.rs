//! Isolated transport and normal shutdown adapted from Weft's generation gate.
use super::{Result, check, fixture, id, record};
use futures::FutureExt;
use serde_json::json;
use std::{
    os::unix::fs::MetadataExt,
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use trove_host::{Config, TroveHost, mount::derived::Namespace};
use weft_file_host::mount::{MountHost, MountOptions};
use weft_mount_bridge::{self as wire, MountService};
use weft_mount_catalog::{
    CatalogStore, DerivedGeneration, DerivedPhase, GenerationRootRef, MountConfig,
};
use weft_plugin_host::PluginHandle;

pub const WAIT: Duration = Duration::from_secs(90);

fn status<T, E: std::fmt::Display>(result: &std::result::Result<T, E>) -> serde_json::Value {
    json!({"ok":result.is_ok(),"error":result.as_ref().err().map(ToString::to_string)})
}

#[derive(Clone, Copy)]
pub enum Case {
    StableList,
    SourceTree,
    Failure,
}

enum Prepared {
    StableList(super::contract::Prepared),
    SourceTree(super::source_tree::Prepared),
    Failure(super::contract::Prepared),
}

pub fn config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.into(),
            log_filter: "off".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(30),
                max_staging_bytes: 8 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

fn gate_type() -> Result<wire::FileSystemType> {
    let value = std::env::var("WEFT_FSKIT_GATE_TYPE")
        .map_err(|_| "WEFT_FSKIT_GATE_TYPE=weftvq3 is required before library creation")?;
    let selected = wire::FileSystemType::parse(value)?;
    check(
        selected.as_str() == "weftvq3",
        "this gate requires isolated weftvq3",
    )?;
    Ok(selected)
}

async fn command(program: &'static str, arguments: Vec<String>) -> Result<()> {
    // Arguments and child output may contain the resource credential. Record
    // only the exit classification after output() joins this exact child.
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new(program)
            .args(arguments)
            .env("LC_ALL", "C")
            .output()
    })
    .await??;
    check(
        output.status.success(),
        "owned native command failed; private output omitted",
    )
}

async fn mount_table() -> Result<String> {
    let output = tokio::task::spawn_blocking(|| {
        std::process::Command::new("/sbin/mount")
            .env("LC_ALL", "C")
            .output()
    })
    .await??;
    check(output.status.success(), "mount table failed")?;
    Ok(String::from_utf8(output.stdout)?)
}

fn owned(table: &str, path: &Path, resource: &str) -> Result<bool> {
    let marker = format!(" on {} (", path.display());
    let rows: Vec<_> = table
        .lines()
        .filter(|line| line.contains(&marker))
        .collect();
    if rows.is_empty() {
        return Ok(false);
    }
    check(
        rows.len() == 1 && rows[0].starts_with(&format!("{resource}{marker}weftvq3,")),
        "mount path/resource/type identity mismatch",
    )?;
    Ok(true)
}

pub struct Native {
    pub host: Arc<TroveHost>,
    pub mount: Arc<MountHost>,
    pub options: MountOptions,
    pub path: PathBuf,
    pub info: Option<wire::MountInfo>,
    resource: String,
    stop: weft_core::CancellationToken,
    server: tokio::task::JoinHandle<std::io::Result<()>>,
    leases: Mutex<Vec<String>>,
}

impl Native {
    pub async fn new(
        host: Arc<TroveHost>,
        mut options: MountOptions,
        path: PathBuf,
        initialize: bool,
    ) -> Result<Self> {
        check(
            !mount_table()
                .await?
                .lines()
                .any(|line| line.contains(&format!(" on {} (", path.display()))),
            "fixture path already mounted",
        )?;
        check(
            options.filesystem_type.as_str() == "weftvq3",
            "production type forbidden",
        )?;
        options.derived_namespace = Some(Arc::new(Namespace::new(host.files().owner())));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let token = trove_core::capability_token()?;
        let expected = format!("Bearer {token}");
        let authorizer: wire::rpc::Authorizer = Arc::new(move |context| {
            if context
                .header("authorization")
                .is_some_and(|value| value.as_bytes() == expected.as_bytes())
            {
                Ok(())
            } else {
                Err(weft_core::ConnectError::unauthenticated(
                    "fixture credential required",
                ))
            }
        });
        let mount = if initialize {
            host.files().initialize_mount(options.clone()).await?
        } else {
            host.files().open_mount(options.clone()).await?
        };
        let router = wire::rpc::register(mount.clone(), authorizer, connectrpc::Router::new());
        let service = weft_core::rpc::configured_service(router);
        let stop = weft_core::CancellationToken::new();
        let stopped = stop.clone();
        let server = tokio::spawn(async move {
            weft_core::server::serve_tcp_service(listener, service, stopped).await
        });
        let resource = format!(
            "weftvq3://{address}/?mount={}&token={token}",
            options.catalog.mount_id
        );
        Ok(Self {
            host,
            mount,
            options,
            path,
            info: None,
            resource,
            stop,
            server,
            leases: Mutex::new(Vec::new()),
        })
    }

    pub async fn attach(&mut self, run: &Path) -> Result<()> {
        command(
            "/sbin/mount",
            vec![
                "-F".into(),
                "-t".into(),
                "weftvq3".into(),
                self.resource.clone(),
                self.path.display().to_string(),
            ],
        )
        .await?;
        check(
            owned(&mount_table().await?, &self.path, &self.resource)?,
            "native command did not mount",
        )?;
        self.info = Some(self.mount.attach_mounted(self.path.clone()).await?);
        check(
            nix::sys::statfs::statfs(&self.path)?.filesystem_type_name() == "weftvq3",
            "not isolated FSKit",
        )?;
        record(
            run,
            "mounted",
            json!({"filesystem_type":"weftvq3","mount_id":self.options.catalog.mount_id,"session":self.session()?.session_id}),
        )
    }

    pub fn session(&self) -> Result<wire::MountSession> {
        Ok(self
            .info
            .as_ref()
            .ok_or("native mount is not attached")?
            .session
            .clone())
    }

    pub async fn catalog(&self) -> Result<CatalogStore> {
        Ok(CatalogStore::open(&self.host.files().platform()).await?)
    }

    pub async fn current(&self, name: &str) -> Result<DerivedGeneration> {
        self.catalog()
            .await?
            .derived_generations(&self.options.catalog.mount_id)
            .await?
            .into_iter()
            .find(|row| row.name == name && row.phase == DerivedPhase::Current)
            .ok_or_else(|| "current derived generation absent".into())
    }

    pub async fn root(&self, generation: &DerivedGeneration) -> Result<GenerationRootRef> {
        let catalog = self.catalog().await?;
        let mount = &self.options.catalog.mount_id;
        let mut root = catalog
            .generation_root(mount, &generation.binding.generation_id)
            .await?;
        root.root = catalog
            .lookup(mount, generation.parent, &generation.name)
            .await?;
        check(
            root.root.canonical_item_id == generation.binding.generation_id,
            "public directory generation differs",
        )?;
        Ok(root)
    }

    pub fn target(&self, root: &GenerationRootRef) -> Result<wire::ItemRequest> {
        Ok(wire::ItemRequest {
            session: self.session()?,
            item: wire::ItemIdentity {
                occurrence_id: root.root.occurrence_id.0,
                file_id: root.root.file_id.0,
            },
            native_incarnation: root.root.native_incarnation,
        })
    }

    pub async fn begin(&self, root: &GenerationRootRef) -> Result<String> {
        let lease_id = id();
        self.leases.lock().unwrap().push(lease_id.clone());
        self.mount
            .begin_directory(wire::BeginDirectoryRequest {
                target: self.target(root)?,
                lease_id: lease_id.clone(),
            })
            .await?;
        Ok(lease_id)
    }

    pub async fn end(&self, lease_id: String) -> Result<()> {
        self.mount
            .end_directory(wire::EndDirectoryRequest {
                session: self.session()?,
                lease_id: lease_id.clone(),
            })
            .await?;
        self.leases
            .lock()
            .unwrap()
            .retain(|value| value != &lease_id);
        Ok(())
    }

    pub async fn close(self, run: &Path) -> Result<()> {
        let leases = self.leases.lock().unwrap().clone();
        let mut failures = Vec::new();
        for lease in leases {
            if let Err(error) = self.end(lease).await {
                failures.push(format!("directory lease close: {error}"));
            }
        }
        let prepared = self.mount.prepare_unmount().await;
        let unmounted: Result<()> = async {
            if owned(&mount_table().await?, &self.path, &self.resource)? {
                command("/sbin/umount", vec![self.path.display().to_string()]).await?;
            }
            check(
                !owned(&mount_table().await?, &self.path, &self.resource)?,
                "owned mount still active",
            )
        }
        .await;
        // Preserve the service on unknown/failed unmount. A central operator may
        // normally unmount this exact path; no force or global cleanup is used.
        if unmounted.is_err() {
            if record(run, "cleanup-held", json!({"mount_path":self.path,"action":"normally unmount this exact owned path; keep this process alive"})).is_err() {
                failures.push("held evidence".into());
            }
            loop {
                let state = mount_table()
                    .await
                    .and_then(|table| owned(&table, &self.path, &self.resource));
                if matches!(state, Ok(false)) {
                    break;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
        let closed = self.mount.close().await;
        self.stop.cancel();
        let server = self.server.await;
        let detached =
            nix::sys::statfs::statfs(&self.path).map(|fs| fs.filesystem_type_name() != "weftvq3");
        let empty = std::fs::read_dir(&self.path).map(|mut rows| rows.next().is_none());
        let evidence = record(
            run,
            "native-close",
            json!({"prepare":status(&prepared),"normal_unmount":status(&unmounted),"mount_close":status(&closed),"listener_join":status(&server),"listener_result":server.as_ref().ok().map(status),"detached":matches!(&detached,Ok(true)),"mountpoint_empty":matches!(&empty,Ok(true)),"lease_failures":failures}),
        );
        check(
            prepared.is_ok()
                && unmounted.is_ok()
                && closed.is_ok()
                && matches!(server, Ok(Ok(())))
                && matches!(detached, Ok(true))
                && matches!(empty, Ok(true))
                && failures.is_empty(),
            "native cleanup failed; all outcomes recorded",
        )?;
        evidence
    }
}

async fn close_host(host: &TroveHost, plugin: Option<&PluginHandle>, run: &Path) -> Result<()> {
    let closed = host.close().await;
    let repeated = host.close().await;
    let exit = match plugin {
        Some(plugin) => Some(plugin.wait_exit().await),
        None => None,
    };
    let provider_ok = exit.as_ref().is_none_or(|result| {
        result.as_ref().is_ok_and(|exit| {
            !exit.forced && exit.status.as_ref().is_some_and(|status| status.success())
        })
    });
    let evidence = record(
        run,
        "host-close",
        json!({"close":status(&closed),"repeated_close":status(&repeated),"provider_present":plugin.is_some(),"provider_wait":exit.as_ref().map(status),"provider_joined_normal":provider_ok}),
    );
    check(
        closed.is_ok() && repeated.is_ok() && provider_ok,
        "host/provider cleanup failed; all outcomes recorded",
    )?;
    evidence
}

pub struct Reopen {
    pub options: MountOptions,
    pub generations: Vec<DerivedGeneration>,
    pub files: Vec<(PathBuf, Vec<u8>)>,
    pub listings: Vec<(PathBuf, std::collections::BTreeSet<String>)>,
    pub session: String,
}

pub async fn run(case: Case) -> Result<()> {
    let filesystem_type = gate_type()?;
    // All opt-in inputs are checked before creating any library or native state.
    let registration = fixture::provider()?;
    let base = PathBuf::from(
        std::env::var_os("WEFT_VQ3_PRODUCT_RUN_ROOT")
            .ok_or("WEFT_VQ3_PRODUCT_RUN_ROOT is required")?,
    );
    check(
        base.is_absolute() && base.is_dir(),
        "run root must be an existing absolute evidence directory",
    )?;
    let label = match case {
        Case::StableList => "stable-list",
        Case::SourceTree => "source-tree",
        Case::Failure => "failed-candidate",
    };
    let run = base.join(format!("{label}-{}", id()));
    std::fs::create_dir(&run)?;
    let run = std::fs::canonicalize(run)?;
    let path = run.join("mount");
    std::fs::create_dir(&path)?;
    record(
        &run,
        "source",
        json!({"case":label,"real_product":true,"real_local_import":true,"filesystem_type":"weftvq3","test_blake3":blake3::hash(include_bytes!("../derived_mount.rs")).to_hex().to_string(),"harness_blake3":blake3::hash(include_bytes!("harness.rs")).to_hex().to_string(),"fixture_blake3":blake3::hash(include_bytes!("fixture.rs")).to_hex().to_string(),"contract_blake3":blake3::hash(include_bytes!("contract.rs")).to_hex().to_string(),"source_tree_blake3":blake3::hash(include_bytes!("source_tree.rs")).to_hex().to_string(),"syscalls_blake3":blake3::hash(include_bytes!("syscalls.rs")).to_hex().to_string()}),
    )?;
    let host = TroveHost::initialize(config(&run.join("library"))).await?;
    let mut plugin = None;
    let mut native = None;
    let business = AssertUnwindSafe(async {
        plugin = Some(host.files().register_local_import(registration).await?);
        host.management()
            .attach_plugin(plugin.as_ref().ok_or("provider missing")?.clone(), None)
            .await?;
        let fixture =
            fixture::Fixture::new(&host, plugin.as_ref().ok_or("provider missing")?, &run).await?;
        let ownership = std::fs::metadata(&path)?;
        let options = MountOptions {
            filesystem_type,
            derived_namespace: None,
            catalog: MountConfig {
                mount_id: id(),
                space: fixture.library.space(),
                root_item_id: fixture.root.clone(),
                max_realized_entries: 16384,
            },
            cache: Default::default(),
            writeback: weft_writeback::Limits {
                max_dirty_bytes: 8 * 1024 * 1024,
                max_sessions: 128,
                max_operations_per_session: 1024,
            },
            uid: ownership.uid(),
            gid: ownership.gid(),
            volume_name: "Trove VQ3 product gate".into(),
            remote: None,
        };
        // Populate before mounting, so initialization is not a refresh race.
        let prepared = match case {
            Case::StableList => Prepared::StableList(super::contract::prepare(&fixture).await?),
            Case::SourceTree => Prepared::SourceTree(super::source_tree::prepare(&fixture).await?),
            Case::Failure => Prepared::Failure(super::contract::prepare_failure(&fixture).await?),
        };
        native = Some(Native::new(host.clone(), options, path.clone(), true).await?);
        let mounted = native.as_mut().ok_or("native host missing")?;
        mounted.attach(&run).await?;
        match prepared {
            Prepared::StableList(prepared) => {
                super::contract::exercise(mounted, &fixture, prepared, &run).await
            }
            Prepared::SourceTree(prepared) => {
                super::source_tree::exercise(mounted, &fixture, prepared, &run).await
            }
            Prepared::Failure(prepared) => {
                super::contract::exercise_failure(mounted, &fixture, prepared, &run).await
            }
        }
    })
    .catch_unwind()
    .await;
    let business: Result<Reopen> = business.unwrap_or_else(|_| {
        Err("product exercise panicked; normal cleanup still attempted".into())
    });
    let cleanup = match native {
        Some(native) => native.close(&run).await,
        None => Ok(()),
    };
    let host_cleanup = close_host(&host, plugin.as_ref(), &run).await;
    record(
        &run,
        "first-session-result",
        json!({"business":status(&business),"native_cleanup":status(&cleanup),"host_cleanup":status(&host_cleanup)}),
    )?;
    let saved = business?;
    cleanup?;
    host_cleanup?;
    drop(plugin);
    drop(host);
    let reopened = TroveHost::open(config(&run.join("library"))).await?;
    let mut native = None;
    let business = AssertUnwindSafe(async {
        native =
            Some(Native::new(reopened.clone(), saved.options.clone(), path.clone(), false).await?);
        let mounted = native.as_mut().ok_or("reopened native host missing")?;
        // Verify the exact saved definition and input version before attach can run maintenance.
        for expected in &saved.generations {
            let actual = mounted.current(&expected.name).await?;
            check(
                actual.binding == expected.binding,
                "strict reopen changed saved plan or token",
            )?;
        }
        mounted.attach(&run).await?;
        check(
            mounted.session()?.session_id != saved.session,
            "strict reopen reused native session",
        )?;
        tokio::task::spawn_blocking(move || -> Result<()> {
            for (relative, bytes) in saved.files {
                check(
                    std::fs::read(path.join(relative))? == bytes,
                    "strict reopen file bytes differ",
                )?;
            }
            for (relative, names) in saved.listings {
                check(
                    super::syscalls::listing(&path.join(relative))? == names,
                    "strict reopen listing differs",
                )?;
            }
            Ok(())
        })
        .await??;
        record(
            &run,
            "strict-reopen",
            json!({"passed":true,"same_saved_plans_and_tokens":true,"new_session":true}),
        )
    })
    .catch_unwind()
    .await
    .unwrap_or_else(|_| Err("reopen exercise panicked; normal cleanup still attempted".into()));
    let cleanup = match native {
        Some(native) => native.close(&run).await,
        None => Ok(()),
    };
    let host_cleanup = close_host(&reopened, None, &run).await;
    record(
        &run,
        "reopen-result",
        json!({"business":status(&business),"native_cleanup":status(&cleanup),"host_cleanup":status(&host_cleanup)}),
    )?;
    business?;
    cleanup?;
    host_cleanup?;
    record(&run, "verdict", json!({"passed":true,"case":label}))
}
