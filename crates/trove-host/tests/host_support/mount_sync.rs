use super::{
    NasHost, remote_read,
    support::{self, WAIT, id, space},
};
use trove_core::library::{
    Library,
    views::{CREATED_VIEW, ViewSpec, presets},
};
use trove_host::{TroveHost, mount};
use weft_core::{
    CancellationToken,
    files::Manifest,
    items::{DIRECTORY_TYPE, ItemContentKind, ItemFile, ItemMutation, LocalFileStatus},
};
use weft_file_cache::{FileCache, Priority};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the centrally provisioned disposable PostgreSQL database"]
async fn configured_mount_syncs_a_saved_date_view_and_reads_new_files_by_version() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let root = temp.path();
    let input = support::input(root);
    NasHost::initialize(input.config.clone())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let nas = NasHost::open(input.config).await.unwrap();
    let workspace = space().workspace_id;
    let source = Library::local(nas.owner(), &workspace);
    source.catalog().initialize().await.unwrap();
    source.view_store().initialize().await.unwrap();
    let definition = presets::date_type();
    let matching = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let view = source
        .view_store()
        .create(
            id(),
            None,
            ViewSpec::for_mount("date-type", definition.clone(), matching, Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let mount_root = source
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "Library".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap()
        .created_items["root"]
        .clone();
    let peer_file = support::pair_file(
        root,
        &format!("https://{}", nas.endpoints().unwrap().listen),
    );
    let mapping = root.join("remote-read.json");
    support::write(
        &mapping,
        &serde_json::to_vec(&serde_json::json!({
            "local_workspace_id": workspace, "remote_workspace_id": workspace,
            "expected_node_id": nas.owner().identity(), "pair_file": peer_file,
        }))
        .unwrap(),
    );
    let client_root = root.join("mac");
    TroveHost::initialize(support::mac(&client_root))
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let mut previous = None;
    for (index, content) in [b"old sample body".as_slice(), b"new sample body"]
        .into_iter()
        .enumerate()
    {
        let mut peer = remote_read::read(&mapping, &workspace, true).unwrap();
        let mac =
            TroveHost::open_for_mount(support::mac(&client_root), None, peer.metadata_route())
                .await
                .unwrap();
        let owner = mac.files().owner();
        let session = peer.start_metadata(&owner).await.unwrap().unwrap();
        mount::wait_for_inputs(&mac, &workspace, &mount_root, &[&view], WAIT)
            .await
            .unwrap();
        let local = Library::local(owner.clone(), &workspace);
        assert_eq!(
            local
                .view_store()
                .get(view.clone())
                .await
                .unwrap()
                .spec
                .mount
                .unwrap()
                .definition,
            definition
        );
        if let Some(expected) = previous.take() {
            assert!(local.get(expected).await.unwrap().summary.file.is_some());
        }
        let path = root.join(format!("sample-{index}"));
        support::write(&path, content);
        let manifest = nas
            .owner()
            .files()
            .unwrap()
            .import_file(path)
            .await
            .unwrap();
        let file = ItemFile {
            hash: manifest.hash.clone(),
            size: manifest.size,
            media_type: "application/octet-stream".into(),
        };
        let item = source
            .apply(
                id(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "sample".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: format!("sample-{index}"),
                    properties: Default::default(),
                    file: Some(file.clone()),
                }],
            )
            .await
            .unwrap()
            .created_items["sample"]
            .clone();
        nas.owner()
            .item_mark_local_ready(space(), item.clone())
            .await
            .unwrap();
        let observed = support::wait_item(&owner, &item)
            .await
            .summary
            .file
            .unwrap();
        assert_eq!(observed, file);
        let local_status = owner.item_file_state(space(), item.clone()).await.unwrap();
        assert_eq!(local_status.status, LocalFileStatus::Missing);
        let cache =
            FileCache::open(root.join(format!("cache-{index}")), Default::default()).unwrap();
        let version = Manifest {
            hash: observed.hash,
            size: observed.size,
        };
        assert_eq!(cache.coverage(&version).unwrap().cached_bytes, 0);
        let reader = cache
            .open_remote(version, peer.volume.read_peer().clone(), 60)
            .unwrap();
        let bytes = reader
            .read_at(2, 9, Priority::Foreground, CancellationToken::new())
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(bytes.as_slice(), &content[2..9]);
        drop(bytes);
        tokio::time::timeout(WAIT, reader.close())
            .await
            .unwrap()
            .unwrap();
        cache.close().await.unwrap();
        session.close().await.unwrap();
        mac.close().await.unwrap();
        peer.volume.close().await;
        previous = Some(item);
    }
    nas.close().await.unwrap();
}
