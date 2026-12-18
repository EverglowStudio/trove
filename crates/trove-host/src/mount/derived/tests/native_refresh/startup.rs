use super::*;
use crate::mount::derived::startup::resume;
use tokio_util::sync::CancellationToken;

async fn native(library: &Library, label: &str) -> DerivedPlan {
    let mut providers = native_providers();
    providers[0].label = label.into();
    let def = presets::native_with_providers(&providers);
    let plan = Views::new(library, presets::registry().unwrap(), vec![def.clone()])
        .unwrap()
        .open(&def.identity)
        .await
        .unwrap();
    mount_plan(&plan, &plan.root).unwrap()
}

async fn advance(library: &Library, root: &str, title: &str) {
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(root.into()),
                title: title.into(),
            }],
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_view_resumes_reopened_native_ready_and_tracks_later_changes() {
    Box::pin(reopen_ready(false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_view_accepts_background_winner_only_with_the_requested_target() {
    Box::pin(reopen_ready(true)).await;
}

async fn reopen_ready(background_wins: bool) {
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().join("library");
    let host = crate::TroveHost::initialize(mount_tests::library(&data))
        .await
        .unwrap();
    let config = mount_tests::config(&host, temp.path().join("unused")).await;
    let mount_id = &config.mount_id;
    let library = Library::local(host.files().owner(), &config.workspace_id);
    library.catalog().initialize().await.unwrap();
    let mut options = config.options();
    options.derived_namespace = Some(Arc::new(Namespace::for_mount(
        host.files().owner(),
        host.management(),
        None,
    )));
    let mount = host.files().initialize_mount(options).await.unwrap();
    let catalog = CatalogStore::open(&host.files().platform()).await.unwrap();
    let mut desired = DerivedMount {
        boundary_id: id(),
        parent: OccurrenceId::ROOT,
        name: "native".into(),
        plan: native(&library, "Before").await,
    };
    let initial = mount.prepare_derived(desired.clone()).await.unwrap();
    let old = generation::install_generation(&catalog, initial, None).await;
    advance(&library, &config.root_item_id, "before ready").await;
    desired.plan = native(&library, "After").await;
    let ready = mount
        .prepare_derived_rule_switch(desired.clone(), None, CancellationToken::new())
        .await
        .unwrap()
        .unwrap();
    let ready_head = library.state().await.unwrap().change_head;
    advance(&library, &config.root_item_id, "after ready").await;
    let latest = library.state().await.unwrap().change_head;
    assert!(latest > ready_head);
    mount.close().await.unwrap();
    drop((catalog, mount, library));
    host.close().await.unwrap();
    drop(host);

    let host = crate::TroveHost::open(mount_tests::library(&data))
        .await
        .unwrap();
    let mut options = config.options();
    options.derived_namespace = Some(Arc::new(Namespace::for_mount(
        host.files().owner(),
        host.management(),
        None,
    )));
    let mount = host.files().open_mount(options).await.unwrap();
    let catalog = CatalogStore::open(&host.files().platform()).await.unwrap();
    let library = Library::local(host.files().owner(), &config.workspace_id);
    desired.plan = native(&library, "After").await;
    let previous = catalog
        .current_derived_generation(mount_id, &desired.boundary_id)
        .await
        .unwrap()
        .unwrap();
    assert!(previous.binding.input.version.change_head < ready_head);
    let mut different = desired.clone();
    different.plan = native(&library, "Wrong").await;
    assert!(
        resume(&catalog, mount_id, &previous, &different, async |_| panic!(
            "wrong target"
        ))
        .await
        .is_err()
    );
    let mut future = previous.clone();
    future.binding.input.version.change_head = latest;
    assert!(
        resume(&catalog, mount_id, &future, &desired, async |_| panic!(
            "regression"
        ))
        .await
        .is_err()
    );
    let mut wrong_epoch = previous.clone();
    wrong_epoch.binding.input.version.epoch = id();
    assert!(
        resume(
            &catalog,
            mount_id,
            &wrong_epoch,
            &desired,
            async |_| panic!("epoch")
        )
        .await
        .is_err()
    );
    assert!(matches!(
        resume(&catalog, mount_id, &previous, &desired, async |_| {
            Err(weft_file_host::Error::Publisher(
                weft_mount_publisher::Error::ReplyLost,
            ))
        })
        .await,
        Err(weft_file_host::Error::Publisher(
            weft_mount_publisher::Error::ReplyLost
        ))
    ));
    let result = resume(&catalog, mount_id, &previous, &desired, async |switch| {
        assert_eq!(switch.next, ready);
        assert_eq!(switch.expected, Some(old.stamp()));
        if background_wins {
            generation::install_generation(&catalog, ready.clone(), switch.expected).await;
            let conflict = catalog
                .prepare_generation_switch(&switch)
                .await
                .unwrap_err();
            assert!(matches!(conflict, CatalogError::Conflict));
            Err(weft_file_host::Error::Publisher(
                weft_mount_publisher::Error::Catalog(conflict),
            ))
        } else {
            Ok(generation::settle_switch(&catalog, &switch).await)
        }
    })
    .await
    .unwrap();
    assert_eq!(result, None);
    let current = catalog
        .current_derived_generation(mount_id, &desired.boundary_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.binding.generation_id, ready.generation_id);
    assert_eq!(current.binding.input.version.change_head, ready_head);
    assert_eq!(current.dirty.through, latest);
    assert_eq!(current.binding.plan.digest, desired.plan.digest);
    assert!(
        resume(&catalog, mount_id, &previous, &desired, async |_| panic!(
            "duplicate"
        ))
        .await
        .unwrap()
        .is_none()
    );
    assert!(
        resume(&catalog, mount_id, &previous, &different, async |_| panic!(
            "overwrite"
        ))
        .await
        .is_err()
    );
    mount.close().await.unwrap();
    host.close().await.unwrap();
}
