//! Central-only production CLI/FSKit contract. Requires signed, installed,
//! enabled production WeftFSKit (`weftfs`) and explicit native mount authority.
//! Set TROVE_DAEMON_VIEW_RUN_ROOT to an existing short absolute directory, e.g.
//! /private/tmp/trove-views. Each private run is retained for central cleanup, even on
//! success; this test never deletes a mount directory or force-stops a process.
#![cfg(target_os = "macos")]

#[path = "daemon_views/support.rs"]
mod support;

use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    os::unix::{
        ffi::OsStrExt,
        fs::{DirBuilderExt, MetadataExt, PermissionsExt},
    },
    path::PathBuf,
    time::Duration,
};
use support::{Daemon, check, guarded, record, successful_exit, unmounted};
use tokio::process::Command;
use trove_core::library::{
    ItemContentKind, ItemMutation, ItemPredicate, ItemQueryScope, ItemSpaceKey, Library,
    catalog::facts::TimeField,
    views::{
        CREATED_VIEW, DatePolicy, DateSourceReduce, DateSourceSelector, DateTimeZone,
        DateUnitSelector, EntryIdentity, MemberOpen, Node, Operation, QueryRef, QueryRegistry,
        QuerySpec, ResultUnit, ViewDefinition, ViewPageRequest, ViewRef, ViewSpec, ViewTarget,
        names::{NameTemplate, NameToken},
        presets,
    },
};
use trove_host::{Config, Error, Result, TroveHost};
use weft_mount_catalog::DerivedInputVersion;
use weft_mount_catalog::{CatalogStore, DerivedPhase, FileId, OccurrenceId};
use weft_storage::items::ItemReadVersion;

const SAMPLE: &[u8] = b"Trove saved View actual daemon/FSKit bytes\n";
const NAMES: [&str; 3] = ["文件库", "评分影片", "sample.txt"];

struct Fixture {
    run: PathBuf,
    library: PathBuf,
    cas: PathBuf,
    mount: PathBuf,
    native: PathBuf,
    workspace: String,
    mount_id: String,
    volume: String,
}

impl Fixture {
    fn new() -> Result<Self> {
        let base = PathBuf::from(std::env::var_os("TROVE_DAEMON_VIEW_RUN_ROOT").ok_or(
            Error::Invalid("TROVE_DAEMON_VIEW_RUN_ROOT must name an existing short directory"),
        )?);
        check(
            base.is_absolute() && base.is_dir(),
            "run root must be an existing absolute directory",
        )?;
        let directory = tempfile::Builder::new()
            .prefix("v-")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir_in(fs::canonicalize(base)?)?;
        let run = directory.path();
        // Darwin sockaddr_un.sun_path is 104 bytes including the terminator.
        for socket in ["library/management.sock", "library/platform.sock"] {
            check(
                run.join(socket).as_os_str().as_bytes().len() < 104,
                "run root is too long for Darwin sockets; use a short canonical directory",
            )?;
        }
        check(
            run.to_str().is_some(),
            "native mount requires a UTF-8 run path",
        )?;
        let fixture = Self {
            library: run.join("library"),
            cas: run.join("cas"),
            mount: run.join("mount"),
            native: run.join("native"),
            workspace: uuid::Uuid::now_v7().to_string(),
            mount_id: uuid::Uuid::now_v7().to_string(),
            volume: format!("Trove daemon-views {}", uuid::Uuid::now_v7().simple()),
            run: directory.keep(),
        };
        for path in [&fixture.mount, &fixture.native] {
            fs::DirBuilder::new().mode(0o700).create(path)?;
        }
        eprintln!(
            "[daemon-views] retained run directory: {}",
            fixture.run.display()
        );
        record(
            &fixture.run,
            "fixture",
            serde_json::json!({
                "mount_id":fixture.mount_id,"workspace":fixture.workspace,"mount_path":fixture.mount,
                "filesystem_type":"weftfs","external_cas":fixture.cas,
            }),
        )?;
        Ok(fixture)
    }

    fn config(&self) -> Config {
        Config {
            files: weft_file_host::Config {
                data_root: self.library.clone(),
                log_filter: "off".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 8 * 1024 * 1024,
                },
            },
            routes: None,
        }
    }

    async fn initialize(&self) -> Result<String> {
        let host = TroveHost::initialize_with_cas(self.config(), self.cas.clone()).await?;
        let result = guarded(async {
            let library = Library::local(host.files().owner(), self.workspace.clone());
            let made = library
                .apply(
                    uuid::Uuid::now_v7().to_string(),
                    None,
                    vec![ItemMutation::Create {
                        temp_id: "root".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                        title: "CLI root".into(),
                        properties: Default::default(),
                        file: None,
                    }],
                )
                .await?;
            check(
                host.files().cas_root() == self.cas,
                "external CAS binding differs",
            )?;
            check(
                !self.library.join("cas").exists(),
                "unexpected internal CAS fallback",
            )?;
            made.created_items
                .get("root")
                .cloned()
                .ok_or(Error::Invalid("root receipt missing"))
        })
        .await;
        Error::combine(result, host.close().await)
    }

    async fn spawn(
        &self,
        root: &str,
        operation: &str,
        views: &[String],
        phase: &'static str,
    ) -> Result<Daemon> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_trove-daemon"));
        command
            .arg("--data-root")
            .arg(&self.library)
            .args(["--log-filter", "off", "--staging-bytes", "8388608"])
            .arg(operation)
            .arg("--cas-root")
            .arg(&self.cas)
            .arg("--workspace-id")
            .arg(&self.workspace)
            .arg("--root-item-id")
            .arg(root)
            .arg("--mount-id")
            .arg(&self.mount_id)
            .arg("--mount-path")
            .arg(&self.mount)
            .arg("--volume-name")
            .arg(&self.volume)
            .arg("--uid")
            .arg(nix::unistd::geteuid().as_raw().to_string())
            .arg("--gid")
            .arg(nix::unistd::getegid().as_raw().to_string())
            .args([
                "--max-realized-entries",
                "1024",
                "--cache-bytes",
                "8388608",
                "--cache-resident-bytes",
                "8388608",
                "--cache-blocks",
                "128",
                "--dirty-bytes",
                "8388608",
                "--write-sessions",
                "8",
                "--write-operations",
                "128",
            ])
            .env("TROVE_BROWSER_NATIVE_DIR", &self.native);
        for view in views {
            command.arg("--view").arg(view);
        }
        Daemon::spawn(command, &self.run, phase).await
    }

    async fn mounted(
        &self,
        root: &str,
        phase: &'static str,
        views: &[String],
        files: &[String],
        signal: &'static str,
    ) -> Result<Observation> {
        let initialize = views.is_empty();
        let mut daemon = self
            .spawn(
                root,
                if initialize { "mount-init" } else { "mount" },
                views,
                phase,
            )
            .await?;
        let result = guarded(async {
            let startup = daemon.ready().await?;
            check(
                startup["mount_id"] == self.mount_id
                    && startup["mount_path"] == serde_json::json!(self.mount)
                    && startup["management_socket"]
                        == serde_json::json!(self.library.join("management.sock"))
                    && startup["platform_socket"]
                        == serde_json::json!(self.library.join("platform.sock")),
                "startup record does not describe this isolated mount",
            )?;
            let session = startup["mount_session"]
                .as_str()
                .filter(|value| uuid::Uuid::parse_str(value).is_ok())
                .ok_or(Error::Invalid("startup mount session is not a UUID"))?
                .to_owned();
            let path = self.mount.clone();
            let files = files.to_vec();
            let inodes = tokio::task::spawn_blocking(move || -> Result<BTreeMap<String, u64>> {
                check(
                    nix::sys::statfs::statfs(&path)
                        .map_err(|_| Error::Invalid("mounted statfs failed"))?
                        .filesystem_type_name()
                        == "weftfs",
                    "the actual mount is not production weftfs",
                )?;
                if initialize {
                    let mut file = fs::OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(path.join("sample.txt"))?;
                    file.write_all(SAMPLE)?;
                    file.sync_all()?;
                    drop(file);
                }
                check(
                    fs::read(path.join("sample.txt"))? == SAMPLE,
                    "ordinary mounted sample bytes differ",
                )?;
                let mut inodes = BTreeMap::from([
                    (String::new(), fs::metadata(&path)?.ino()),
                    (
                        "sample.txt".into(),
                        fs::metadata(path.join("sample.txt"))?.ino(),
                    ),
                ]);
                for (name, filename) in NAMES[..2].iter().zip(&files) {
                    let directory = path.join(name);
                    check(
                        fs::metadata(&directory)?.is_dir(),
                        "saved View is not a real directory",
                    )?;
                    let names = fs::read_dir(&directory)?
                        .map(|entry| entry.map(|entry| entry.file_name()))
                        .collect::<std::io::Result<Vec<_>>>()?;
                    check(
                        names.len() == 1 && names[0] == std::ffi::OsStr::new(filename),
                        "mounted View listing differs from ViewStore.page_mount",
                    )?;
                    let relative = format!("{name}/{filename}");
                    check(
                        fs::read(path.join(&relative))? == SAMPLE,
                        "saved View lookup/read bytes differ",
                    )?;
                    // Request write access without truncating or writing bytes.
                    check(
                        fs::OpenOptions::new()
                            .write(true)
                            .open(path.join(&relative))
                            .is_err(),
                        "saved View admitted a writable file handle",
                    )?;
                    inodes.insert((*name).into(), fs::metadata(&directory)?.ino());
                    inodes.insert(relative.clone(), fs::metadata(path.join(relative))?.ino());
                }
                Ok(inodes)
            })
            .await??;
            Ok((startup, Observation { session, inodes }))
        })
        .await;
        // No assertion or early ? can bypass signal + wait after spawn.
        let stopped = daemon.stop(signal).await;
        let close = stopped.and_then(|output| {
            successful_exit(&output, result.as_ref().ok().map(|(startup, _)| startup))
        });
        let detached = unmounted(&self.run, &self.mount, phase).await;
        Error::combine(result, Error::combine(close, detached)).map(|(_, observed)| observed)
    }
}

struct Prepared {
    views: Vec<String>,
    files: Vec<String>,
    sample_id: String,
    version: ItemReadVersion,
}

async fn prepare(fixture: &Fixture, root: &str) -> Result<Prepared> {
    let host = TroveHost::open_with_cas(fixture.config(), fixture.cas.clone()).await?;
    let result = guarded(async {
        let library = Library::local(host.files().owner(), fixture.workspace.clone());
        let children = library.children(Some(root.into()), String::new(), 128).await?;
        let sample = children.entries.iter().find(|entry| {
            entry.item.kind == ItemContentKind::File
                && entry.edge.as_ref().is_some_and(|edge| edge.name == "sample.txt")
        }).ok_or(Error::Invalid("OS-created File is absent from Library.children"))?;
        check(!children.has_more, "unexpected fixture child pagination")?;
        let sample_id = sample.item.id.clone();
        let read = host.read_file(fixture.workspace.clone(), sample_id.clone(), 0, SAMPLE.len() as u32).await?;
        check(read.eof && read.bytes == SAMPLE, "sample did not persist in the external CAS")?;
        // Members enriches date metadata, so install the existing indexed date
        // schemas. No Work, rating, or representation graph is needed here.
        library.catalog().initialize().await?;
        let views = library.view_store();
        views.initialize().await?;
        let mut ids = Vec::new();
        // Save the conflict candidate now too: all later daemon phases use the
        // identical metadata input, including the expected publication failure.
        for index in 0..3 {
            let query = QueryRef { id: format!("daemon-views:file-query:{index}"), version: 1 };
            let registry = QueryRegistry::new(vec![QuerySpec {
                identity: query.clone(), scope: ItemQueryScope::All,
                predicate: ItemPredicate::Ids { ids: vec![sample_id.clone()] }.into(),
                result_unit: ResultUnit::Artifact,
            }])?;
            let definition = ViewDefinition {
                identity: ViewRef { id: format!("daemon-views:view-files:{index}"), version: 1 },
                query: query.clone(), unit: DateUnitSelector::Identity,
                dates: DatePolicy {
                    fields: vec![presets::field(TimeField::Published, DateSourceSelector::Unit)],
                    reduce: DateSourceReduce::Earliest, group_tz: DateTimeZone::Fixed { seconds: 0 },
                },
                minimum_date: None, order: Vec::new(),
                providers: Vec::new(),
                tree: Node { id: "files".into(), operation: Operation::Members {
                    name: NameTemplate { tokens: vec![NameToken::Title], separator: " ".into() },
                    open: MemberOpen::File,
                }},
            };
            let made = views.create(
                uuid::Uuid::now_v7().to_string(),
                None,
                ViewSpec::for_mount(
                    format!("View {index}"),
                    definition,
                    registry.compile(&query)?,
                    Vec::new(),
                    true,
                ),
                true,
            ).await?;
            ids.push(made.created_items.get(CREATED_VIEW).cloned().ok_or(Error::Invalid("view receipt missing"))?);
        }
        let mut files = Vec::new();
        for id in &ids[..2] {
            let plan = views.open_mount(id.clone()).await?;
            let page = views.page_mount(id.clone(), ViewPageRequest {
                view: plan.definition.identity.clone(), directory: plan.root.clone(),
                generation: Some(plan.generation.clone()), after: String::new(), limit: 128,
            }).await?;
            check(page.read_only && !page.has_more && page.entries.len() == 1, "view must have one File member")?;
            check(matches!(&page.entries[0].identity, EntryIdentity::Item { unit: ResultUnit::Artifact, id } if id == &sample_id)
                && matches!(&page.entries[0].target, ViewTarget::File { item } if item.id == sample_id),
                "view did not resolve the actual File identity")?;
            files.push(page.entries[0].name.clone());
        }
        let version = ItemReadVersion::from(&library.state().await?);
        let views = ids.iter().zip(NAMES).map(|(id, name)| format!("{id}={name}")).collect();
        Ok(Prepared { views, files, sample_id, version })
    }).await;
    Error::combine(result, host.close().await)
}

struct Observation {
    session: String,
    inodes: BTreeMap<String, u64>,
}

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
struct Boundary {
    boundary: String,
    parent: OccurrenceId,
    generation: String,
    input: DerivedInputVersion,
    digest: String,
    root_occurrence: OccurrenceId,
    root_file: FileId,
}

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
struct Snapshot {
    identity: String,
    version: ItemReadVersion,
    root_occurrence: OccurrenceId,
    root_file: FileId,
    boundaries: BTreeMap<String, Boundary>,
}

async fn snapshot(
    fixture: &Fixture,
    root: &str,
    prepared: &Prepared,
    phase: &str,
) -> Result<(Snapshot, usize)> {
    let host = TroveHost::open_with_cas(fixture.config(), fixture.cas.clone()).await?;
    let result = guarded(async {
        let library = Library::local(host.files().owner(), fixture.workspace.clone());
        let version = ItemReadVersion::from(&library.state().await?);
        check(
            version == prepared.version,
            "metadata input changed during the stable reopen contract",
        )?;
        check(
            host.files().cas_root() == fixture.cas && !fixture.library.join("cas").exists(),
            "CAS binding changed on reopen",
        )?;
        let read = host
            .read_file(
                fixture.workspace.clone(),
                prepared.sample_id.clone(),
                0,
                SAMPLE.len() as u32,
            )
            .await?;
        check(
            read.eof && read.bytes == SAMPLE,
            "strict reopen lost the sample CAS bytes",
        )?;
        let catalog = CatalogStore::open(&host.files().platform())
            .await
            .map_err(weft_file_host::Error::from)?;
        let roots = catalog
            .realized(&fixture.mount_id, Some(root), None, OccurrenceId(0), 2)
            .await
            .map_err(weft_file_host::Error::from)?;
        check(
            roots.len() == 1 && roots[0].present,
            "the actual mounted root is absent or ambiguous",
        )?;
        let generations = catalog
            .derived_generations(&fixture.mount_id)
            .await
            .map_err(weft_file_host::Error::from)?;
        let mut boundaries = BTreeMap::new();
        for generation in generations
            .iter()
            .filter(|row| row.phase == DerivedPhase::Current)
        {
            check(
                generation.parent == roots[0].occurrence_id
                    && NAMES[..2].contains(&generation.name.as_str()),
                "current View is not under this mount's actual root",
            )?;
            check(
                generation.binding.input.version == prepared.version
                    && generation.binding.input.space
                        == ItemSpaceKey {
                            app_id: "trove".into(),
                            workspace_id: fixture.workspace.clone(),
                        },
                "publication used a different metadata version",
            )?;
            let saved_root = catalog
                .generation_root(&fixture.mount_id, &generation.binding.generation_id)
                .await
                .map_err(weft_file_host::Error::from)?;
            check(
                saved_root.boundary_id == generation.boundary_id
                    && saved_root.parent == generation.parent
                    && saved_root.name == generation.name,
                "generation root differs from its publication boundary",
            )?;
            let published = catalog
                .lookup(&fixture.mount_id, generation.parent, &generation.name)
                .await
                .map_err(weft_file_host::Error::from)?;
            check(
                published.canonical_item_id == generation.binding.generation_id,
                "published directory selected a different generation",
            )?;
            let binding = Boundary {
                boundary: generation.boundary_id.clone(),
                parent: generation.parent,
                generation: generation.binding.generation_id.clone(),
                input: generation.binding.input.clone(),
                digest: generation.binding.plan.digest.clone(),
                root_occurrence: published.occurrence_id,
                root_file: published.file_id,
            };
            check(
                boundaries
                    .insert(generation.name.clone(), binding)
                    .is_none(),
                "duplicate current View boundary",
            )?;
        }
        check(
            boundaries.len() == 2,
            "expected exactly two current View boundaries",
        )?;
        let snapshot = Snapshot {
            identity: host.files().owner().identity().to_owned(),
            version,
            root_occurrence: roots[0].occurrence_id,
            root_file: roots[0].file_id,
            boundaries,
        };
        record(
            &fixture.run,
            phase,
            serde_json::json!({"catalog":snapshot,"generation_rows":generations.len()}),
        )?;
        Ok((snapshot, generations.len()))
    })
    .await;
    Error::combine(result, host.close().await)
}

async fn conflict(
    fixture: &Fixture,
    root: &str,
    prepared: &Prepared,
) -> Result<std::process::Output> {
    let mut daemon = fixture
        .spawn(root, "mount", &prepared.views, "conflict")
        .await?;
    let result = guarded(daemon.wait()).await;
    // Usually already reaped by wait. Startup errors/timeouts still receive a
    // normal signal and another bounded actual wait before they are reported.
    let stopped = daemon.stop("-TERM").await.map(|_| ());
    let detached = unmounted(&fixture.run, &fixture.mount, "conflict").await;
    Error::combine(result, Error::combine(stopped, detached))
}

fn collision_result(
    output: &std::process::Output,
    fixture: &Fixture,
    root: &str,
    prepared: &Prepared,
) -> Result<()> {
    check(
        output.status.code() == Some(1),
        "publication collision must fail normally with exit 1",
    )?;
    check(
        output.stdout.is_empty(),
        "failed publication emitted startup JSON",
    )?;
    let stderr =
        std::str::from_utf8(&output.stderr).map_err(|_| Error::Invalid("stderr is not UTF-8"))?;
    check(
        stderr.starts_with("Trove host failed:"),
        "missing classified daemon failure",
    )?;
    for value in [
        fixture.workspace.as_str(),
        fixture.mount_id.as_str(),
        fixture.volume.as_str(),
        root,
    ] {
        check(!stderr.contains(value), "stderr disclosed a CLI input")?;
    }
    for path in [
        &fixture.run,
        &fixture.library,
        &fixture.cas,
        &fixture.mount,
        &fixture.native,
    ] {
        check(
            !stderr.contains(
                path.to_str()
                    .ok_or(Error::Invalid("fixture path is not UTF-8"))?,
            ),
            "stderr disclosed a fixture path",
        )?;
    }
    for selection in &prepared.views {
        let (id, name) = selection
            .split_once('=')
            .ok_or(Error::Invalid("invalid fixture selection"))?;
        check(
            !stderr.contains(selection) && !stderr.contains(id) && !stderr.contains(name),
            "stderr disclosed a saved View selection",
        )?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central only: production signed/enabled weftfs, native mount authorization, and TROVE_DAEMON_VIEW_RUN_ROOT"]
async fn actual_daemon_views_publish_reopen_and_conflict_close() -> Result<()> {
    let fixture = Fixture::new()?;
    let root = fixture.initialize().await?;
    let baseline = fixture.mounted(&root, "no-view", &[], &[], "-TERM").await?;
    let prepared = prepare(&fixture, &root).await?;
    let first = fixture
        .mounted(
            &root,
            "publish",
            &prepared.views[..2],
            &prepared.files,
            "-INT",
        )
        .await?;
    check(
        first.session != baseline.session,
        "new mount reused the old native session",
    )?;
    let (original, row_count) = snapshot(&fixture, &root, &prepared, "published-catalog").await?;
    let reversed = [prepared.views[1].clone(), prepared.views[0].clone()];
    let reopened = fixture
        .mounted(&root, "reordered", &reversed, &prepared.files, "-TERM")
        .await?;
    check(
        reopened.session != first.session && reopened.inodes == first.inodes,
        "reopen must have a fresh session and the same native file identities",
    )?;
    let (same, same_count) = snapshot(&fixture, &root, &prepared, "reopened-catalog").await?;
    check(
        same == original && same_count == row_count,
        "unchanged-input reorder replaced a boundary, token, generation or root identity",
    )?;
    let output = conflict(&fixture, &root, &prepared).await?;
    let failed_publication = collision_result(&output, &fixture, &root, &prepared);
    // Reopen after confirmed wait/unmount even if the exit/stderr check failed.
    // Unknown cleanup returns above, preserving the exact process/run instead.
    let recovered = snapshot(&fixture, &root, &prepared, "failed-publication-catalog")
        .await
        .and_then(|(current, _)| {
            check(
                current == original,
                "failed publication changed either existing boundary",
            )
        });
    Error::combine(failed_publication, recovered)?;
    record(
        &fixture.run,
        "complete",
        serde_json::json!({"passed":true,"normal_unmounts":4,"cleanup":"central"}),
    )
}
