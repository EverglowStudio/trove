//! Opt-in Catalyst companion. Use a fresh private .artifacts/e03-*/client
//! initialized and paired by trove-nas-mount. The NAS video must have a
//! directory parent. No file body is requested before shared-ready.json.
//! Create trigger once for mount traffic and stop after closing the GUI client.
use super::*;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::MetadataExt,
    time::{Instant, SystemTime},
};
use tracing::instrument::WithSubscriber;
use trove_core::library::{ItemContentKind, ItemFile, Library};
use weft_core::{client::Client, files::FileError, items::DIRECTORY_RELATION, peer::PeerScope};
use weft_file_cache::{Manifest, ReadPeer};
use weft_mount_bridge::{self as wire, MountService};

type Check<T> = std::result::Result<T, &'static str>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Pair {
    workspace_id: String,
    pairing_id: String,
    item_id: String,
    hash: String,
    size: u64,
    media_type: String,
}

fn input() -> (PathBuf, Pair) {
    let root = PathBuf::from(std::env::var_os("TROVE_E03_PAIR_ROOT").expect("explicit E03 root"));
    assert!(root.is_absolute() && root.canonicalize().unwrap() == root);
    assert_eq!(root.parent().unwrap().file_name().unwrap(), ".artifacts");
    assert!(
        root.file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("e03-")
    );
    let meta = fs::metadata(&root).unwrap();
    assert_eq!(meta.uid(), nix::unistd::geteuid().as_raw());
    assert_eq!(meta.mode() & 0o077, 0);
    assert!(root.join("client").symlink_metadata().unwrap().is_dir());
    for name in [
        "stop",
        "trigger",
        "shared-ready.json",
        "shared-read.json",
        "shared-closed.json",
    ] {
        assert!(
            !root.join(name).try_exists().unwrap(),
            "stale E03 control or receipt"
        );
    }
    let path = root.join("paired.json");
    assert!(path.symlink_metadata().unwrap().is_file());
    let pair: Pair =
        serde_json::from_slice(&fs::read(path).unwrap()).expect("E03 fixture metadata");
    assert!(pair.workspace_id.starts_with("synthetic-mg22e03"));
    // Local ingest publishes the original bytes with a generic content type.
    assert!(pair.size > 0 && pair.media_type == "application/octet-stream");
    Manifest {
        hash: pair.hash.clone(),
        size: pair.size,
    }
    .validate()
    .expect("fixed video version");
    (root, pair)
}

fn publish(root: &Path, name: &str, value: Value) -> Check<()> {
    let mut file = tempfile::NamedTempFile::new_in(root).map_err(|_| "create receipt")?;
    serde_json::to_writer(file.as_file_mut(), &value).map_err(|_| "write receipt")?;
    file.persist_noclobber(root.join(name))
        .map_err(|_| "publish receipt")?;
    Ok(())
}

async fn connect(host: &TroveHost, pair: &Pair) -> Check<Client> {
    let record = host
        .files()
        .owner()
        .paired_record("trove", &pair.workspace_id, &pair.pairing_id)
        .await
        .map_err(|_| "enabled pairing required")?;
    let endpoint = url::Url::parse(&record.base_url).map_err(|_| "invalid NAS URL")?;
    let local = match endpoint.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain(name)) => name.trim_end_matches('.') == "localhost",
        None => true,
    };
    if record.route.as_str() != "https" || local {
        return Err("direct HTTPS pairing required");
    }
    Client::peer(
        &record.base_url,
        &record.trusted_cert_pem,
        &record.bearer_token,
    )
    .map_err(|_| "invalid peer configuration")
}

async fn metadata(
    host: &TroveHost,
    pair: &Pair,
    client: &Client,
) -> Check<(ReadPeer, String, String)> {
    let scope = PeerScope {
        app_id: "trove".into(),
        workspace_id: pair.workspace_id.clone(),
    };
    let identity = client
        .peer_identity(scope.clone())
        .await
        .map_err(|_| "identify NAS")?;
    if identity.app_id != scope.app_id
        || identity.workspace_id != scope.workspace_id
        || identity.service_generation.is_empty()
    {
        return Err("NAS scope mismatch");
    }
    let peer =
        ReadPeer::scoped(client.clone(), scope, identity.node_id).map_err(|_| "scope read peer")?;
    let nas = Library::new(client.clone(), &pair.workspace_id);
    let video = nas
        .get(pair.item_id.clone())
        .await
        .map_err(|_| "NAS video metadata")?
        .summary;
    let expected = ItemFile {
        hash: pair.hash.clone(),
        size: pair.size,
        media_type: pair.media_type.clone(),
    };
    if !video.alive
        || video.id != pair.item_id
        || video.kind != ItemContentKind::File
        || video.file.as_ref() != Some(&expected)
    {
        return Err("NAS video version mismatch");
    }
    let edge = nas
        .parents(video.id.clone(), String::new(), 128)
        .await
        .map_err(|_| "NAS video parents")?
        .entries
        .into_iter()
        .filter_map(|entry| entry.edge)
        .find(|edge| {
            edge.visible
                && edge.alive
                && edge.child == video.id
                && edge.relation == DIRECTORY_RELATION
        })
        .ok_or("NAS video needs a visible directory parent")?;

    // Observe normal pairing recovery; never synthesize or import a local Item.
    let local = Library::local(host.files().owner(), &pair.workspace_id);
    let mut changes = host.files().owner().changes();
    wait_for_inputs(
        host,
        &pair.workspace_id,
        &edge.parent,
        &[],
        Duration::from_secs(90),
    )
    .await
    .map_err(|_| "replicated mount root")?;
    loop {
        changes
            .borrow_and_update()
            .clone()
            .map_err(|_| "metadata stream failed")?;
        match local.get(video.id.clone()).await {
            Ok(item) if item.summary == video => {
                let parents = local
                    .parents(video.id.clone(), String::new(), 128)
                    .await
                    .map_err(|_| "local video parents")?;
                if parents
                    .entries
                    .iter()
                    .any(|entry| entry.edge.as_ref() == Some(&edge))
                {
                    return Ok((peer, edge.parent, edge.name));
                }
            }
            Ok(_) => {}
            Err(error) if error.code == weft_core::ErrorCode::NotFound => {}
            Err(_) => return Err("local video metadata"),
        }
        changes
            .changed()
            .await
            .map_err(|_| "metadata stream stopped")?;
    }
}

fn require_remote(host: &TroveHost, pair: &Pair) -> Check<()> {
    match host.files().files().store().open_reader(&pair.hash) {
        Err(FileError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        _ => Err("expected absent local original"),
    }
}

fn check_version(snapshot: &wire::Snapshot, pair: &Pair) -> Check<()> {
    let entry = &snapshot.entry;
    let file = entry.file.as_ref().ok_or("not a mounted file")?;
    if entry.canonical_item_id != pair.item_id
        || file.hash != pair.hash
        || file.size != pair.size
        || file.media_type != pair.media_type
    {
        return Err("mounted file version mismatch");
    }
    Ok(())
}

async fn read_ranges(mount: &MountHost, target: wire::ItemRequest, pair: &Pair) -> Check<()> {
    let opened = mount
        .open(wire::OpenRequest {
            target: target.clone(),
            handle_id: uuid::Uuid::now_v7().to_string(),
            mode: wire::OpenMode::Read,
        })
        .await
        .map_err(|_| "mount open")?;
    let handle = wire::HandleRequest {
        session: target.session,
        handle_id: opened.handle_id,
    };
    let result = async {
        if !opened.immutable_reader {
            return Err("expected a fixed reader");
        }
        check_version(&opened.snapshot, pair)?;
        let length = pair.size.min(64 * 1024) as u32;
        let last = pair.size - u64::from(length);
        for offset in [last, last / 2, 0] {
            let mut previous = None;
            for _ in 0..2 {
                let read = mount
                    .read(wire::ReadRequest {
                        handle: handle.clone(),
                        offset,
                        length,
                    })
                    .await
                    .map_err(|_| "mount range read")?;
                check_version(&read.snapshot, pair)?;
                if read.data.len() != length as usize
                    || previous.as_ref().is_some_and(|data| data != &read.data)
                {
                    return Err("inconsistent repeated range");
                }
                previous = Some(read.data);
            }
        }
        Ok(())
    }
    .await;
    MountService::close(mount, handle)
        .await
        .map_err(|_| "mount handle close")?;
    result
}

async fn probe(
    root: &Path,
    mount: &MountHost,
    target: wire::ItemRequest,
    pair: &Pair,
    cached_bytes: u64,
) -> Check<()> {
    // Capture only the host's redacted block observations. A coalesced block
    // can have multiple observers; these records are not summed as wire bytes.
    let logs = tempfile::tempdir_in(root).map_err(|_| "range diagnostics directory")?;
    let logging = weft_host_logging::Logging::open(logs.path(), "off,weft::mount_read=debug")
        .map_err(|_| "range diagnostics")?;
    let unix_us = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(|_| "clock")?
        .as_micros();
    let started = Instant::now();
    let result = read_ranges(mount, target, pair)
        .with_subscriber(logging.dispatch())
        .await;
    let elapsed = started.elapsed();
    logging
        .close()
        .await
        .map_err(|_| "drain range diagnostics")?;
    let records = fs::read_to_string(logs.path().join(weft_host_logging::ACTIVE_FILE))
        .map_err(|_| "read range diagnostics")?;
    let mut blocks = Vec::new();
    for line in records.lines() {
        let row: Value = serde_json::from_str(line).map_err(|_| "decode range diagnostics")?;
        if row["fields"]["event"] == "mount.read.block" {
            blocks.push(row["fields"].clone());
        }
    }
    publish(
        root,
        "shared-read.json",
        json!({
            "cachedBytesBeforeRead": cached_bytes, "startedUnixUs": unix_us,
            "elapsedUs": elapsed.as_micros(), "readOk": result.is_ok(), "blocks": blocks
        }),
    )?;
    result
}

async fn serve(
    host: &TroveHost,
    mount: &MountHost,
    info: &wire::MountInfo,
    name: String,
    root: &Path,
    pair: &Pair,
) -> Check<u64> {
    let retained = mount
        .lookup(wire::LookupRequest {
            target: wire::ItemRequest {
                session: info.session.clone(),
                item: info.root.entry.identity(),
                native_incarnation: info.root.native_incarnation,
            },
            name,
        })
        .await
        .map_err(|_| "lookup mounted video")?;
    let target = wire::ItemRequest {
        session: info.session.clone(),
        item: retained.entry.identity(),
        native_incarnation: retained.native_incarnation,
    };
    let reclaim = wire::ReclaimRequest {
        target: target.clone(),
        retain_id: retained.retain_id.clone().ok_or("missing retain")?,
    };
    let result = async {
        check_version(&retained, pair)?;
        let endpoints = host.listen().map_err(|_| "local UDS listeners")?;
        let cache = mount.read_cache();
        let version = Manifest {
            hash: pair.hash.clone(),
            size: pair.size,
        };
        let coverage = || cache.coverage(&version).map_err(|_| "cache coverage");
        let before = coverage()?;
        publish(
            root,
            "shared-ready.json",
            json!({
                "platformSock": endpoints.platform, "managementSock": endpoints.management,
                "workspaceId": pair.workspace_id, "itemId": pair.item_id, "hash": pair.hash, "size": pair.size,
                "cachedBytes": before.cached_bytes, "cachedBlocks": before.cached_blocks
            }),
        )?;
        let controls = async {
            let mut triggered = false;
            while !root.join("stop").is_file() {
                if !triggered && root.join("trigger").is_file() {
                    triggered = true;
                    probe(root, mount, target.clone(), pair, coverage()?.cached_bytes).await?;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            require_remote(host, pair)?;
            Ok(coverage()?.cached_bytes)
        };
        tokio::select! {
            result = tokio::time::timeout(Duration::from_secs(1400), controls) => result.unwrap_or(Err("stop timeout")),
            _ = host.wait_shared_stopped() => Err("daemon stopped"),
            _ = mount.wait_failure() => Err("mount failed"),
        }
    }.await;
    mount.reclaim(reclaim).await.map_err(|_| "mount reclaim")?;
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a private paired ephemeral NAS and the Catalyst local daemon client"]
async fn shared_lan_video() -> Check<()> {
    let (root, pair) = input();
    let host = TroveHost::open_for_mount(library(&root.join("client")), None, None)
        .await
        .map_err(|_| "open paired client")?;
    let mut connection = None;
    let mut cache = None;
    let result = async {
        let client = connection.insert(connect(&host, &pair).await?);
        let (peer, parent, name) =
            tokio::time::timeout(Duration::from_secs(120), metadata(&host, &pair, client))
                .await
                .map_err(|_| "metadata timeout")??;
        require_remote(&host, &pair)?;
        let directory = tempfile::tempdir_in(&root).map_err(|_| "empty mount directory")?;
        let mut config = mount_config(directory.path().into(), pair.workspace_id.clone(), parent);
        config.remote = Some(RemoteVolume::read_only(peer));
        config.validate().map_err(|_| "mount configuration")?;
        filesystem::Directory::prepare(config.path.clone(), host.files().root().into())
            .await
            .map_err(|_| "mount directory validation")?;
        let mount = host
            .files()
            .initialize_mount(config.options())
            .await
            .map_err(|_| "mount catalog")?;
        cache = Some(mount.read_cache());
        let info = mount
            .bootstrap(wire::BootstrapRequest {
                mount_id: config.mount_id.clone(),
                process: weft_file_host::mount::extension_process_identity(
                    std::process::id(),
                    uuid::Uuid::now_v7().to_string(),
                )
                .map_err(|_| "process identity")?,
            })
            .await
            .map_err(|_| "bootstrap")?;
        config.publish_file_source(&host.file_source, &mount);
        let owned = mount.clone();
        let mut lifetime = Lifetime::spawn(move |signals| async move {
            let exit = native_detach(&owned, &signals.stop).await;
            owned.close().await?;
            Ok(exit)
        });
        lifetime.mount_id = Some(config.mount_id);
        host.admission.lock().unwrap().mount = Some(lifetime);
        let outcome = serve(&host, &mount, &info, name, &root, &pair).await;
        mount.detach(info.session).await.map_err(|_| "detach")?;
        tokio::time::timeout(Duration::from_secs(30), host.wait_mount_stopped())
            .await
            .map_err(|_| "join mount timeout")?
            .map_err(|_| "join mount")?;
        outcome
    }
    .await;
    let closed = tokio::time::timeout(Duration::from_secs(30), host.close()).await;
    if let Some(client) = connection {
        client.close().await;
    }
    closed
        .map_err(|_| "host drain timeout")?
        .map_err(|_| "host drain")?;
    let cached_bytes = result?;
    let snapshot = cache.unwrap().snapshot();
    assert!(host.file_source.lock().unwrap().is_none());
    assert!(snapshot.closing && snapshot.error.is_none());
    assert_eq!(
        (
            snapshot.pins,
            snapshot.requests,
            snapshot.in_flight,
            snapshot.resident_bytes
        ),
        (0, 0, 0, 0)
    );
    publish(
        &root,
        "shared-closed.json",
        json!({
            "cachedBytesBeforeDetach": cached_bytes, "pins": snapshot.pins, "requests": snapshot.requests,
            "inFlight": snapshot.in_flight, "residentBytes": snapshot.resident_bytes, "fileSourceReleased": true
        }),
    )
}
