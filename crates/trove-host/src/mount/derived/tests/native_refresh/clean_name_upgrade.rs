//! Reopen a real catalog containing the previous renderer's preset digests
//! and filenames. Drive publication callbacks without mounting an OS volume.
use super::*;
use unicode_normalization::UnicodeNormalization;

// Before the dual budget, only provider components participated in the digest.
fn previous_plan(
    plan: &ViewPlan,
    root: &DirectoryKey,
    view_item_id: &str,
    selection_path: &[String],
) -> DerivedPlan {
    let mut plan = plan.clone();
    let mut encoded = mount_plan_for_view(&plan, root, view_item_id, &[], selection_path).unwrap();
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
    let stored = StoredMountPlan {
        plan,
        view_item_id: Some(view_item_id.to_owned()),
        subroot: Vec::new(),
        selection_path: selection_path.to_vec(),
    };
    encoded.bytes = serde_json::to_vec(&stored).unwrap();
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
async fn clean_name_upgrade_reopens_without_view_selections_and_refreshes_titles() {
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
    let views = library.view_store();
    views.initialize().await.unwrap();
    let title = "が".repeat(44);
    let (work_id, file_id) = publish_work_media(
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
        let item_id = views
            .create(
                id(),
                None,
                ViewSpec::for_mount(name, definition, matching, Vec::new(), true),
                true,
            )
            .await
            .unwrap()
            .created_items[CREATED_VIEW]
            .clone();
        selections.push((item_id, name, path));
    }
    let query = QueryRef {
        id: "test:files".into(),
        version: 1,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::Ids {
            ids: vec![file_id.clone()],
        }
        .into(),
        result_unit: ResultUnit::Work,
    }])
    .unwrap();
    let hash_def = ViewDefinition {
        identity: ViewRef {
            id: "trove:objects".into(),
            version: 1,
        },
        query: query.clone(),
        unit: DateUnitSelector::Identity,
        dates: presets::default_dates(),
        minimum_date: None,
        order: vec![],
        providers: vec![],
        tree: Node {
            id: "files".into(),
            operation: Operation::Members {
                name: NameTemplate {
                    tokens: vec![NameToken::FileHash],
                    separator: String::new(),
                },
                open: MemberOpen::File,
            },
        },
    };
    let hash_view_id = views
        .create(
            id(),
            None,
            ViewSpec::for_mount(
                "_objects",
                hash_def,
                registry.compile(&query).unwrap(),
                Vec::new(),
                true,
            ),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let before = ItemReadVersion::from(&library.state().await.unwrap());
    let mut previous = PreviousNames {
        reader: Namespace::new(host.files().owner()),
        plans: BTreeMap::new(),
        title,
    };
    let mut requests = Vec::new();
    for (item_id, name, path) in selections {
        let plan = views.open_mount(item_id.clone()).await.unwrap();
        let encoded = mount_plan_for_view(&plan, &plan.root, &item_id, &[], &[]).unwrap();
        let old = previous_plan(&plan, &plan.root, &item_id, &[]);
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
    let hash_plan = views.open_mount(hash_view_id.clone()).await.unwrap();
    let hash_request = DerivedMount {
        boundary_id: id(),
        parent: OccurrenceId::ROOT,
        name: "_objects".into(),
        plan: previous_plan(&hash_plan, &hash_plan.root, &hash_view_id, &[]),
    };
    let encoded =
        mount_plan_for_view(&hash_plan, &hash_plan.root, &hash_view_id, &[], &[]).unwrap();
    assert_eq!(hash_request.plan, encoded);
    previous.plans.insert(encoded.digest.clone(), encoded);
    let mut options = config.options();
    options.derived_namespace = Some(Arc::new(previous));
    let mount = host.files().initialize_mount(options).await.unwrap();
    let catalog = CatalogStore::open(&host.files().platform()).await.unwrap();
    for (_, _, request) in &requests {
        let candidate = mount.prepare_derived(request.clone()).await.unwrap();
        generation::install_generation(&catalog, candidate, None).await;
    }
    let hash_candidate = mount.prepare_derived(hash_request.clone()).await.unwrap();
    let hash_root = generation::install_generation(&catalog, hash_candidate, None).await;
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
        .with_derived_namespace(Some(namespace.clone()));
    let library = Library::local(host.files().owner(), &config.workspace_id);
    let mut retained = Vec::new();
    let providers = host.management().provider_views().await;
    let hash_current = catalog
        .current_derived_generation(mount_id, &hash_request.boundary_id)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        rule_switch::plan_rule_switch(&host.files(), &hash_current, &providers)
            .await
            .unwrap(),
        rule_switch::RuleSwitchDecision::Keep
    ));
    assert_eq!(
        hash_current.binding.generation_id,
        hash_root.canonical_item_id
    );
    for (item_id, path, mut desired) in requests {
        let current = catalog
            .current_derived_generation(mount_id, &desired.boundary_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.binding.plan, desired.plan);
        let plan = library
            .view_store()
            .open_mount(item_id.clone())
            .await
            .unwrap();
        assert!(!can_defer_startup_rule_switch(&current.binding.plan, &plan));
        desired.plan = mount_plan_for_view(&plan, &plan.root, &item_id, &[], &[]).unwrap();
        assert_eq!(desired.plan.root, current.binding.plan.root);
        // A selection may have published only a child directory. Rechecking
        // the same program must preserve that exact key across a digest change.
        let first_component = path.split('/').next().unwrap().to_owned();
        let child = library
            .view_store()
            .lookup_mount(
                item_id.clone(),
                ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: plan.root.clone(),
                    generation: plan.generation.clone(),
                    name: first_component.clone(),
                },
            )
            .await
            .unwrap()
            .entry
            .unwrap();
        let ViewTarget::Directory { key } = child.target else {
            panic!("expected a selectable subdirectory");
        };
        let selection_path = vec![first_component];
        let mut nested = current.clone();
        nested.binding.plan = previous_plan(&plan, &key, &item_id, &selection_path);
        let rule_switch::RuleSwitchDecision::Replace(switch) =
            rule_switch::plan_rule_switch(&host.files(), &nested, &providers)
                .await
                .unwrap()
        else {
            panic!("expected Replace decision for nested stale renderer digest");
        };
        assert_eq!(
            switch.desired.plan,
            mount_plan_for_view(&plan, &key, &item_id, &[], &selection_path).unwrap()
        );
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

        // No --view selections. The startup reconciler sees only the retained
        // boundary, saved programs and live provider rules. Drive the native
        // publisher callbacks directly on this unmounted test catalog.
        let rule_switch::RuleSwitchDecision::Replace(switch) =
            rule_switch::plan_rule_switch(&host.files(), &current, &providers)
                .await
                .unwrap()
        else {
            panic!("expected Replace decision for stale renderer digest");
        };
        assert_eq!(switch.desired, desired);
        let candidate = mount
            .prepare_derived_rule_switch(
                switch.desired,
                None,
                tokio_util::sync::CancellationToken::new(),
            )
            .await
            .unwrap()
            .unwrap();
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
        retained.push((desired, path));
    }
    assert_eq!(
        ItemReadVersion::from(&library.state().await.unwrap()),
        before
    );
    library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(work_id),
                title: "Updated title".into(),
            }],
        )
        .await
        .unwrap();
    for _ in 0..32 {
        if !mount.refresh_derived().await.unwrap() {
            break;
        }
    }
    for (desired, path) in retained {
        let root = catalog
            .applied_lookup(mount_id, desired.parent, &desired.name)
            .await
            .unwrap()
            .unwrap();
        let (_, updated) = video(&catalog, mount_id, &root, path).await;
        assert_eq!(updated.canonical_item_id, file_id);
        assert!(updated.name.contains("Updated title"), "{}", updated.name);
    }
    assert_eq!(
        catalog
            .current_derived_generation(mount_id, &hash_request.boundary_id)
            .await
            .unwrap()
            .unwrap()
            .binding
            .generation_id,
        hash_root.canonical_item_id
    );
    mount.close().await.unwrap();
    host.close().await.unwrap();
}
