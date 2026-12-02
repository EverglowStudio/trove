//! Exercise the real file-host service with an isolated graph and the test process's
//! own bootstrap identity. No OS mount, native publisher or file bytes are needed.
use super::{config, library};
use crate::{TroveHost, mount::Config};
use std::{collections::BTreeSet, net::TcpListener, time::Duration};
use weft_core::{client::Client, items::*, peer::PeerScope};
use weft_file_cache::ReadPeer;
use weft_file_host::mount::{MountHost, extension_process_identity};
use weft_mount_bridge::{self as wire, MountService};

mod saved;

const ROOTS: [&str; 6] = [
    "date-type",
    "native",
    "imported-file",
    "_objects",
    "rated",
    "stash",
];

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn peer(endpoint: &TcpListener, cert: &str) -> ReadPeer {
    ReadPeer::scoped(
        Client::peer(
            &format!("https://{}", endpoint.local_addr().unwrap()),
            cert,
            &"x".repeat(32),
        )
        .unwrap(),
        PeerScope {
            app_id: "trove".into(),
            workspace_id: "remote-fixture".into(),
        },
        "fixture-node".into(),
    )
    .unwrap()
}

fn link(parent: ItemRef, child: &str, name: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: id(),
        relation: DIRECTORY_RELATION.into(),
        parent,
        child: ItemRef::Temp(child.into()),
        name: name.into(),
        order: ItemOrderTarget::End,
        types: Vec::new(),
        properties: Default::default(),
    }
}

async fn seed(host: &TroveHost, config: &Config) {
    // These are metadata assertions only; the advertised file is absent from the CAS.
    let mut rows = vec![ItemMutation::Create {
        temp_id: "probe".into(),
        kind: ItemContentKind::File,
        types: Vec::new(),
        title: "probe.txt".into(),
        properties: Default::default(),
        file: Some(ItemFile {
            hash: "ab".repeat(32),
            size: 1,
            media_type: "text/plain".into(),
        }),
    }];
    for name in ROOTS {
        rows.push(ItemMutation::Create {
            temp_id: name.into(),
            kind: ItemContentKind::Metadata,
            types: vec![DIRECTORY_TYPE.into()],
            title: name.into(),
            properties: Default::default(),
            file: None,
        });
        rows.push(link(ItemRef::Id(config.root_item_id.clone()), name, name));
        rows.push(link(ItemRef::Temp(name.into()), "probe", "probe.txt"));
    }
    host.files()
        .owner()
        .item_apply(ApplyItems {
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: config.workspace_id.clone(),
            },
            command_id: id(),
            expected_version: None,
            mutations: rows,
        })
        .await
        .unwrap();
}

fn target(session: &wire::MountSession, entry: &wire::Snapshot) -> wire::ItemRequest {
    wire::ItemRequest {
        session: session.clone(),
        item: entry.entry.identity(),
        native_incarnation: entry.native_incarnation,
    }
}

async fn page(
    mount: &MountHost,
    target: &wire::ItemRequest,
    through: &str,
    limit: u32,
) -> wire::DirectoryPage {
    mount
        .page(wire::PageRequest {
            target: target.clone(),
            through: through.into(),
            limit,
            lease_id: None,
            include_dots: false,
        })
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn six_local_roots_page_before_during_and_after_a_failed_cold_read() {
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().join("library");
    let endpoint = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    endpoint.set_nonblocking(true).unwrap();
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()])
        .unwrap()
        .cert
        .pem();

    let host = TroveHost::initialize(library(&data)).await.unwrap();
    let mut config = config(&host, temp.path().join("unused")).await;
    seed(&host, &config).await;
    let initial_peer = peer(&endpoint, &cert);
    config.remote = Some(crate::mount::RemoteVolume::read_only(initial_peer.clone()));
    host.files()
        .initialize_mount(config.options())
        .await
        .unwrap();
    host.close().await.unwrap();
    initial_peer.close().await;
    drop(host);

    let read_peer = peer(&endpoint, &cert);
    config.remote = Some(crate::mount::RemoteVolume::read_only(read_peer.clone()));
    let host = TroveHost::open(library(&data)).await.unwrap();
    let mount = host.files().open_mount(config.options()).await.unwrap();
    let info = mount
        .bootstrap(wire::BootstrapRequest {
            mount_id: config.mount_id.clone(),
            process: extension_process_identity(std::process::id(), id()).unwrap(),
        })
        .await
        .unwrap();
    let root = target(&info.session, &info.root);
    let first = page(&mount, &root, "", 3).await;
    assert!(first.has_more);
    assert_eq!(first.entries.len(), 3);
    let rest = page(&mount, &root, &first.through, 3).await;
    assert!(!rest.has_more);
    assert_eq!(rest.entries.len(), 3);
    let mut names = BTreeSet::new();
    let mut probe = None;
    for directory in first.entries.into_iter().chain(rest.entries) {
        assert!(names.insert(directory.entry.name.clone()));
        let parent = target(&info.session, &directory);
        let entries = page(&mount, &parent, "", 1).await;
        assert!(!entries.has_more);
        assert_eq!(entries.entries.len(), 1);
        let entry = &entries.entries[0];
        assert_eq!(entry.entry.name, "probe.txt");
        if directory.entry.name == "_objects" {
            probe = Some((parent, entry.clone()));
        }
    }
    assert_eq!(names, ROOTS.map(String::from).into_iter().collect());

    // Page advertises an occurrence; the native client looks it up to retain
    // that exact file incarnation before Open, then reclaims it after Close.
    let (parent, listed) = probe.unwrap();
    assert!(listed.retain_id.is_none());
    let retained = mount
        .lookup(wire::LookupRequest {
            target: parent,
            name: listed.entry.name.clone(),
        })
        .await
        .unwrap();
    let file = target(&info.session, &retained);
    assert_eq!(file, target(&info.session, &listed));
    let reclaim = wire::ReclaimRequest {
        target: file.clone(),
        retain_id: retained.retain_id.expect("Lookup must retain the file"),
    };
    let opened = mount
        .open(wire::OpenRequest {
            target: file,
            handle_id: id(),
            mode: wire::OpenMode::Read,
        })
        .await
        .unwrap();
    // A listening socket keeps even a transient unwanted connection observable.
    // No server has replied; opening the handle and paging all six roots must be local.
    assert_eq!(
        endpoint.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let endpoint = tokio::net::TcpListener::from_std(endpoint).unwrap();
    let handle = wire::HandleRequest {
        session: info.session.clone(),
        handle_id: opened.handle_id,
    };
    let mut read = mount.read(wire::ReadRequest {
        handle: handle.clone(),
        offset: 0,
        length: 1,
    });
    let (unanswered, _) = tokio::select! {
        result = &mut read => panic!("cold read completed before reaching the peer: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(10), endpoint.accept()) => result.unwrap().unwrap(),
    };
    // The peer holds the TLS handshake open while a local directory page runs.
    tokio::select! {
        biased;
        _ = &mut read => panic!("local page waited for the remote read"),
        local = page(&mount, &root, "", 3) => assert_eq!(local.through, first.through),
    }
    drop(unanswered);
    let wire::MountError::Failure { code, .. } =
        tokio::time::timeout(Duration::from_secs(10), read)
            .await
            .unwrap()
            .unwrap_err();
    assert_eq!(code, wire::FailureCode::Unavailable);
    let next = page(&mount, &root, &first.through, 3).await;
    assert!(!next.has_more);
    assert_eq!(next.entries.len(), 3);
    MountService::close(&*mount, handle).await.unwrap();
    mount.reclaim(reclaim).await.unwrap();
    mount.detach(info.session).await.unwrap();
    host.close().await.unwrap();
    read_peer.close().await;
}
