//! A mounted selection on a SQLite replica is adjudicated by its paired NAS.
#[path = "finder_trash.rs"]
mod finder_trash;
#[path = "../../src/mount/derived/tests/generation.rs"]
mod generation;

use super::{
    NasHost, date_history, import_local, remote_read,
    support::{self, WAIT, id},
};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use trove_core::library::{
    Library,
    views::{CREATED_VIEW, ViewLookupRequest, ViewSpec, presets},
};
use trove_host::{TroveHost, mount::derived};
use trove_management::{
    Management,
    api::{MemberTrashReceipt, RecentlyDeletedEntries, RecentlyDeletedPage},
    recently_deleted::TrashScope,
};
use weft_mount_catalog::{
    CatalogError, CatalogStore, DerivedFileSelection, DerivedMount, DerivedNamespace, MountConfig,
    OccurrenceId,
};

fn mapping(
    root: &Path,
    workspace: &str,
    node: &str,
    pair: &Path,
    management_token: Option<&Path>,
) -> PathBuf {
    let path = root.join(id());
    support::write(
        &path,
        &serde_json::to_vec(&serde_json::json!({
            "local_workspace_id": workspace, "remote_workspace_id": workspace,
            "expected_node_id": node, "pair_file": pair, "management_token_file": management_token,
        }))
        .unwrap(),
    );
    path
}

async fn listing(host: &Management, workspace: &str) -> RecentlyDeletedEntries {
    host.list_recently_deleted(
        &TrashScope::library_owner(workspace).unwrap(),
        RecentlyDeletedPage {
            workspace_id: workspace.into(),
            limit: 16,
            ..Default::default()
        },
    )
    .await
    .unwrap()
}

async fn select(
    mac: &TroveHost,
    ns: Arc<derived::Namespace>,
    library: &Library,
    view: &str,
    root_item_id: &str,
    day: &str,
    leaf: &str,
) -> DerivedFileSelection {
    let mount_id = id();
    let catalog = CatalogStore::initialize(&mac.files().platform())
        .await
        .unwrap()
        .with_derived_namespace(Some(ns.clone()));
    catalog
        .create_mount(&MountConfig {
            mount_id: mount_id.clone(),
            space: library.space(),
            root_item_id: root_item_id.into(),
            max_realized_entries: 10_000,
        })
        .await
        .unwrap();
    let view = library
        .view_store()
        .open_mount(view.to_owned())
        .await
        .unwrap();
    let candidate = catalog
        .begin_derived(
            &mount_id,
            &DerivedMount {
                boundary_id: id(),
                parent: OccurrenceId::ROOT,
                name: "date-type".into(),
                plan: derived::mount_plan(&view, &view.root).unwrap(),
            },
        )
        .await
        .unwrap();
    let plan = ns
        .prepare(&candidate.binding.plan, &candidate.binding.input)
        .await
        .unwrap();
    let ready = catalog
        .complete_derived(&mount_id, &candidate.binding, &plan)
        .await
        .unwrap();
    let mut current = generation::install_generation(&catalog, ready, None).await;
    for name in [day, "other", leaf] {
        current = catalog
            .lookup(&mount_id, current.occurrence_id, name)
            .await
            .unwrap();
    }
    catalog
        .selected_derived_file(&mount_id, current.stamp())
        .await
        .unwrap()
        .unwrap()
}

async fn restore_from_cli(root: &Path, nas: &NasHost, receipt: &MemberTrashReceipt) {
    let key = receipt.key.as_option().unwrap();
    let command_id = id();
    let output = tokio::time::timeout(
        WAIT,
        tokio::process::Command::new(
            std::env::var_os("TROVE_TEST_MANAGEMENT_CLI").expect("matching trove CLI is required"),
        )
        .arg("--remote")
        .arg(format!("https://{}", nas.endpoints().unwrap().listen))
        .arg("--trusted-cert-file")
        .arg(root.join("certificate.pem"))
        .arg("--library-token-file")
        .arg(root.join("cli-library-token"))
        .arg("--management-token-file")
        .arg(root.join("management"))
        .args([
            "recently-deleted",
            "restore",
            &key.trash_id,
            "--deletion-revision",
            &key.deletion_revision.to_string(),
            "--workspace",
            &key.workspace_id,
            "--command-id",
            &command_id,
        ])
        .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let restored: MemberTrashReceipt = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(restored.key, receipt.key);
    assert_eq!(restored.command_id, command_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated PostgreSQL, the local-import provider and a matching trove CLI"]
async fn trash_and_restore_at_the_verified_library_authority() {
    Box::pin(round_trip(false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an unlocked Finder, a disposable signed weftfs volume, isolated PostgreSQL and the local-import provider"]
async fn finder_delete_cancel_confirm_and_restore_share_one_signed_session() {
    Box::pin(round_trip(true)).await;
}

async fn round_trip(signed: bool) {
    let tmp = tempfile::tempdir_in("/tmp").unwrap();
    let root = tmp.path();
    let mut input = support::input(root);
    let token = root.join("management");
    let wrong = root.join("wrong");
    support::write(&root.join("cli-library-token"), support::TOKEN.as_bytes());
    support::write(&token, b"isolated-management-contract-token-123456789");
    support::write(&wrong, b"isolated-different-contract-token-123456789");
    input.config.management_token_file = Some(token.clone());
    NasHost::initialize(input.config.clone())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let nas = NasHost::open(input.config.clone()).await.unwrap();
    let workspace = &input.config.workspace_id;
    let node = nas.owner().identity().to_owned();
    let library = Library::local(nas.owner(), workspace);
    library.catalog().initialize().await.unwrap();
    library.view_store().initialize().await.unwrap();
    let definition = presets::date_type();
    let query = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let view = library
        .view_store()
        .create(
            id(),
            None,
            ViewSpec::for_mount("date-type", definition, query, Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let source = root.join("source");
    std::fs::create_dir(&source).unwrap();
    let bytes = b"file kept on the NAS during trash and restore";
    support::write(&source.join("member.bin"), bytes);
    let (_, mappings) = import_local(&nas, workspace, &source, bytes.len()).await;
    let file = &mappings
        .mappings
        .iter()
        .find(|row| !row.directory)
        .unwrap()
        .item_id;
    let root_item = &mappings
        .mappings
        .iter()
        .find(|row| row.directory)
        .unwrap()
        .item_id;
    let day = date_history::imported_day(&nas.owner(), &library, file).await;
    let url = format!("https://{}", nas.endpoints().unwrap().listen);
    let pair = support::pair_file_for(root, &url, workspace);
    let managed_path = mapping(root, workspace, &node, &pair, Some(&token));
    if signed {
        let pages = finder_trash::seed(&library, &view, file).await;
        let volume = date_history::finder::Volume::new(&managed_path, workspace, root_item, &view)
            .await
            .unwrap();
        let mut original = None;
        let session = volume
            .mounted(true, async |mounted| {
                original = Some(pages.inodes(mounted)?);
                Box::pin(finder_trash::exercise(root, mounted, &nas, &pages, bytes)).await?;
                assert_eq!(Some(pages.inodes(mounted)?), original);
                Ok(())
            })
            .await
            .unwrap();
        let reopened = volume
            .mounted(false, async |mounted| {
                assert_eq!(Some(pages.inodes(mounted)?), original);
                Ok(())
            })
            .await
            .unwrap();
        assert_ne!(session, reopened);
        Box::pin(pages.verify_restored(&library)).await;
        nas.close().await.unwrap();
        return;
    }
    let mut managed = remote_read::read(&managed_path, workspace, true).unwrap();
    let config = support::mac(&root.join("mac"));
    TroveHost::initialize(config.clone())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let mac = TroveHost::open_for_mount(config, None, managed.metadata_route())
        .await
        .unwrap();
    let owner = mac.files().owner();
    let session = managed.start_metadata(&owner).await.unwrap().unwrap();
    let replica = Library::local(owner.clone(), workspace);
    trove_host::mount::wait_for_inputs(&mac, workspace, root_item, &[&view], WAIT)
        .await
        .unwrap();
    date_history::catch_up(
        &owner,
        &replica,
        library.state().await.unwrap().applied_version,
    )
    .await;
    let before = date_history::file_at_date(&replica, &view, &day, file).await;
    let namespace = |volume: &trove_host::mount::RemoteVolume| {
        derived::Namespace::for_mount(owner.clone(), mac.management(), Some(volume))
    };
    let ns = Arc::new(namespace(&managed.volume));
    let selected = select(
        &mac,
        ns.clone(),
        &replica,
        &view,
        root_item,
        &day,
        &before.name,
    )
    .await;
    assert_eq!(selected.entry.canonical_item_id, *file);
    let other_node = id();
    for rejected in [
        mapping(root, workspace, &node, &pair, None),
        mapping(root, workspace, &other_node, &pair, Some(&token)),
        mapping(root, workspace, &node, &pair, Some(&wrong)),
    ] {
        let rejected = remote_read::read(&rejected, workspace, true).unwrap();
        assert!(matches!(
            namespace(&rejected.volume)
                .remove_file(&id(), &selected)
                .await,
            Err(CatalogError::PermissionDenied)
        ));
        rejected.volume.close().await;
    }
    assert!(
        listing(&nas.management(), workspace)
            .await
            .entries
            .is_empty()
    );
    assert!(
        listing(&mac.management(), workspace)
            .await
            .entries
            .is_empty()
    );

    let command_id = id();
    ns.remove_file(&command_id, &selected).await.unwrap();
    ns.remove_file(&command_id, &selected).await.unwrap();
    let page = listing(&nas.management(), workspace).await;
    let [record] = page.entries.as_slice() else {
        panic!("expected one NAS deletion")
    };
    let deletion = record.deletion.as_option().unwrap();
    assert_eq!(deletion.command_id, command_id);
    assert_eq!(record.member.as_option().unwrap().file_id, *file);
    assert_eq!(record.origin.as_option().unwrap().name, before.name);
    assert!(
        listing(&mac.management(), workspace)
            .await
            .entries
            .is_empty()
    );
    date_history::catch_up(
        &owner,
        &replica,
        library.state().await.unwrap().applied_version,
    )
    .await;
    let hidden = replica.view_store().open_mount(view.clone()).await.unwrap();
    assert!(
        replica
            .view_store()
            .lookup_mount(
                view.clone(),
                ViewLookupRequest {
                    view: hidden.definition.identity,
                    generation: hidden.generation,
                    directory: hidden.root,
                    name: day.clone(),
                }
            )
            .await
            .unwrap()
            .entry
            .is_none()
    );

    restore_from_cli(root, &nas, deletion).await;
    date_history::catch_up(
        &owner,
        &replica,
        library.state().await.unwrap().applied_version,
    )
    .await;
    let restored = date_history::file_at_date(&replica, &view, &day, file).await;
    assert_eq!(
        (restored.name, restored.identity),
        (before.name, before.identity)
    );
    let file_state = owner
        .item_file_state(replica.space(), file.clone())
        .await
        .unwrap();
    assert_eq!(
        file_state.status,
        weft_core::items::LocalFileStatus::Missing
    );
    assert_eq!(file_state.verified_bytes, 0);
    assert!(
        listing(&nas.management(), workspace)
            .await
            .entries
            .is_empty()
    );

    session.close().await.unwrap();
    nas.close().await.unwrap();
    assert!(matches!(
        ns.remove_file(&id(), &selected).await,
        Err(CatalogError::AuthorityUnavailable)
    ));
    assert!(
        listing(&mac.management(), workspace)
            .await
            .entries
            .is_empty()
    );
    managed.volume.close().await;
    mac.close().await.unwrap();
    let reopened = NasHost::open(input.config.clone()).await.unwrap();
    assert!(
        listing(&reopened.management(), workspace)
            .await
            .entries
            .is_empty()
    );
    reopened.close().await.unwrap();
}
