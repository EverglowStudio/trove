//! Reopen a real catalog containing the previous renderer's preset digests
//! and filenames. Drive publication callbacks without mounting an OS volume.
use super::*;
use unicode_normalization::UnicodeNormalization;

// Before the dual budget, only provider components participated in the digest.
fn previous_plan(mut plan: ViewPlan) -> DerivedPlan {
    let mut encoded = saved_plan(&plan, &plan.root).unwrap();
    let inputs = plan.digest_inputs().unwrap();
    let mut providers = inputs.component_refs();
    providers.retain(|(id, _)| id.starts_with("provider:"));
    let digest = |root: &DerivedDirectory| {
        compute_derived_plan_digest(
            FORMAT,
            root,
            &inputs.definition_bytes,
            &inputs.renderer_version,
            &providers,
        )
        .unwrap()
    };
    plan.generation.plan = digest(&DerivedDirectory {
        key: b"trove:plan".to_vec(),
    });
    encoded.bytes = serde_json::to_vec(&plan).unwrap();
    encoded.digest = digest(&encoded.root);
    encoded
}

// Seed the old immutable generation using the same identities and hierarchy.
// The only file in this fixture used to fit entirely in the NFC budget.
struct PreviousNames {
    reader: Namespace,
    plans: BTreeMap<String, DerivedPlan>,
    title: String,
}

impl DerivedNamespace for PreviousNames {
    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        _: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move { Ok(plan.clone()) })
    }

    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            let binding = DerivedBinding {
                plan: self.plans[&binding.plan.digest].clone(),
                ..binding.clone()
            };
            let mut page = self.reader.page(&binding, directory, after, limit).await?;
            for entry in &mut page.entries {
                if entry.name.ends_with(".mp4") {
                    let (prefix, _) = entry.name.split_once('が').unwrap();
                    entry.name = format!("{prefix}{}.mp4", self.title);
                }
            }
            Ok(page)
        })
    }
}

async fn video(catalog: &CatalogStore, mount: &str, root: &Entry, path: &str) -> (Entry, Entry) {
    let parent = lookup_path(catalog, mount, root, path).await;
    let page = catalog
        .page(mount, parent.occurrence_id, "", 8)
        .await
        .unwrap();
    let entry = page
        .entries
        .into_iter()
        .find(|e| e.name.ends_with(".mp4"))
        .unwrap();
    (parent, entry)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clean_name_upgrade_reopens_and_republishes_both_presets_without_item_writes() {
    Box::pin(exercise_upgrade()).await;
}

async fn exercise_upgrade() {
    let temp = tempfile::tempdir().unwrap();
    let data = temp.path().join("library");
    let host = crate::TroveHost::initialize(mount_tests::library(&data))
        .await
        .unwrap();
    let config = mount_tests::config(&host, temp.path().join("unused")).await;
    let mount_id = &config.mount_id;
    let library = Library::local(host.files().owner(), &config.workspace_id);
    library.catalog().initialize().await.unwrap();
    let saved = library.saved_views();
    saved.initialize().await.unwrap();
    let title = "が".repeat(44);
    let (_, file_id) = publish_work_media(
        &library,
        &host.files().owner(),
        &temp.path().join("clip"),
        "alpha",
        "creator",
        "Artist",
        "work",
        &title,
        "video",
        "clip.mp4",
        "video",
        b"synthetic video",
        JULY_01,
    )
    .await;
    let mut providers = native_providers();
    providers[0].layout = NativeViewLayout::CreatorFlat;
    let mut selections = Vec::new();
    for (name, definition, path) in [
        (
            "native",
            presets::native_with_providers(&providers),
            "Alpha/Artist",
        ),
        (
            "date-type",
            presets::date_type_with_providers(&providers),
            "2026-07-01",
        ),
    ] {
        let matching = presets::registry()
            .unwrap()
            .compile(&definition.query)
            .unwrap();
        let item_id = saved
            .create(id(), None, definition, matching, true)
            .await
            .unwrap()
            .created_items[saved::CREATED_VIEW]
            .clone();
        selections.push((item_id, name, path));
    }
    let before = ItemReadVersion::from(&library.state().await.unwrap());
    let mut previous = PreviousNames {
        reader: Namespace::new(host.files().owner()),
        plans: BTreeMap::new(),
        title,
    };
    let mut requests = Vec::new();
    for (item_id, name, path) in selections {
        let plan = saved.open(item_id.clone()).await.unwrap();
        let encoded = saved_plan(&plan, &plan.root).unwrap();
        let old = previous_plan(plan);
        previous.plans.insert(old.digest.clone(), encoded);
        requests.push((
            item_id,
            path,
            DerivedMount {
                boundary_id: id(),
                parent: OccurrenceId::ROOT,
                name: name.into(),
                plan: old,
            },
        ));
    }
    let mut options = config.options();
    options.derived_namespace = Some(Arc::new(previous));
    let mount = host.files().initialize_mount(options).await.unwrap();
    let catalog = CatalogStore::open(&host.files().platform()).await.unwrap();
    for (_, _, request) in &requests {
        let candidate = mount.prepare_derived(request.clone()).await.unwrap();
        generation::install_generation(&catalog, candidate, None).await;
    }
    mount.close().await.unwrap();
    drop(catalog);
    drop(mount);
    drop(library);
    host.close().await.unwrap();

    let host = crate::TroveHost::open(mount_tests::library(&data))
        .await
        .unwrap();
    let namespace = Arc::new(Namespace::for_mount(
        host.files().owner(),
        host.management(),
        None,
    ));
    let mut options = config.options();
    options.derived_namespace = Some(namespace.clone());
    let mount = host.files().open_mount(options).await.unwrap();
    let catalog = CatalogStore::open(&host.files().platform())
        .await
        .unwrap()
        .with_derived_namespace(Some(namespace));
    let library = Library::local(host.files().owner(), &config.workspace_id);
    for (item_id, path, mut desired) in requests {
        let current = catalog
            .current_derived_generation(mount_id, &desired.boundary_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.binding.plan, desired.plan);
        let plan = library.saved_views().open(item_id).await.unwrap();
        assert!(!can_defer_startup_rule_switch(&current.binding.plan, &plan));
        desired.plan = saved_plan(&plan, &plan.root).unwrap();
        assert_eq!(desired.plan.root, current.binding.plan.root);
        assert!(
            catalog
                .derived_rule_switch_needed(mount_id, &desired)
                .await
                .unwrap()
        );
        let old_root = catalog
            .applied_lookup(mount_id, desired.parent, &desired.name)
            .await
            .unwrap()
            .unwrap();
        let (_, old) = video(&catalog, mount_id, &old_root, path).await;
        assert!(old.name.len() <= 245 && old.name.nfd().collect::<String>().len() > 255);

        let candidate = mount.prepare_derived(desired.clone()).await.unwrap();
        let new_root =
            generation::install_generation(&catalog, candidate, Some(old_root.stamp())).await;
        assert_ne!(new_root.canonical_item_id, old_root.canonical_item_id);
        assert!(
            !catalog
                .derived_rule_switch_needed(mount_id, &desired)
                .await
                .unwrap()
        );
        let (parent, entry) = video(&catalog, mount_id, &new_root, path).await;
        assert_eq!(entry.canonical_item_id, file_id);
        assert_eq!(entry.file, old.file);
        assert!(entry.name.ends_with("….mp4"));
        let nfd: String = entry.name.nfd().collect();
        assert!(nfd.len() <= 245);
        assert_eq!(
            catalog
                .lookup(mount_id, parent.occurrence_id, &nfd)
                .await
                .unwrap(),
            entry
        );
        assert!(matches!(
            catalog
                .lookup(mount_id, parent.occurrence_id, &old.name)
                .await,
            Err(CatalogError::NotFound)
        ));
    }
    assert_eq!(
        ItemReadVersion::from(&library.state().await.unwrap()),
        before
    );
    mount.close().await.unwrap();
    host.close().await.unwrap();
}
