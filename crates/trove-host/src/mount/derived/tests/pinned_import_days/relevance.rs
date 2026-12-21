use super::{
    paged::{assert_dirty_days, complete, lookup_path, partial_plan},
    *,
};
use std::collections::BTreeSet;
use trove_core::library::{
    ItemOrderTarget,
    catalog::{
        ARTIFACT_FILE_RELATION, ExternalId, Record, SUBSCRIPTION_CONFIG_PROPERTY,
        SUBSCRIPTION_REVISION_PROPERTY, SubscriptionConfig, SubscriptionDraft, SubscriptionKind,
        TAG_TYPE, WORK_ARTIFACT_RELATION, facts::SOURCE_PROVIDER,
    },
};
use weft_core::items::DIRECTORY_RELATION;
use weft_file_host::mount::MountHost;

mod continuous;
mod scale;
mod stale;
mod tagged;

const PROVIDER: &str = "fixture";
const TAG: &str = "archive-tag";
const CONTROL: &str = "2026-07-01/fixture. old.mp4";
const RENAMED: &str = "2026-07-01/fixture. renamed.mp4";

struct DateFixture {
    host: Arc<crate::TroveHost>,
    mount: Arc<MountHost>,
    config: crate::mount::Config,
    catalog: CatalogStore,
    namespace: Arc<Namespace>,
    request: DerivedMount,
    root: Entry,
    library: Library,
    space: ItemSpaceKey,
    subscription: String,
    tag: String,
    old_file: String,
    directory: tempfile::TempDir,
}

impl DateFixture {
    async fn new() -> Self {
        Self::from_definition(daily_definition()).await
    }

    async fn from_definition(definition: (ViewDefinition, CompiledQuery)) -> Self {
        Self::with_entry_limit(definition, None).await
    }

    async fn with_entry_limit(
        (mut definition, matching): (ViewDefinition, CompiledQuery),
        max_realized_entries: Option<u64>,
    ) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let host =
            crate::TroveHost::initialize(mount_tests::library(&directory.path().join("library")))
                .await
                .unwrap();
        let mut config = mount_tests::config(&host, directory.path().join("unused")).await;
        if let Some(limit) = max_realized_entries {
            config.max_realized_entries = limit;
        }
        let owner = host.files().owner();
        let library = Library::local(owner.clone(), &config.workspace_id);
        let space = library.space();
        library.catalog().initialize().await.unwrap();
        library.view_store().initialize().await.unwrap();
        initialize_snapshot_filter(&library).await;
        let subscription = library
            .catalog()
            .ensure_subscription(
                id(),
                SubscriptionDraft {
                    kind: SubscriptionKind::Collection,
                    title: "Archive".into(),
                    external_id: ExternalId {
                        namespace: PROVIDER.into(),
                        value: "archive".into(),
                    },
                    source_provider: PROVIDER.into(),
                    config: SubscriptionConfig {
                        enabled: false,
                        interval_secs: 3600,
                        manual_only: false,
                        filters: Default::default(),
                        route_policy: Default::default(),
                        execution_node_id: "fixture-node".into(),
                        parent_item_id: None,
                        account_ref: None,
                        initial_window: None,
                    },
                },
            )
            .await
            .unwrap()
            .item_id;
        let tag = library
            .catalog()
            .create(
                id(),
                Record {
                    type_id: TAG_TYPE.into(),
                    title: TAG.into(),
                    external_id: Some(ExternalId {
                        namespace: PROVIDER.into(),
                        value: TAG.into(),
                    }),
                    properties: [(SOURCE_PROVIDER.into(), PROVIDER.into())].into(),
                },
            )
            .await
            .unwrap()
            .created_items["record"]
            .clone();
        let old_file = publish(
            &library,
            &owner,
            &directory.path().join("publication"),
            "old.mp4",
            b"old",
            JULY_01,
        )
        .await;
        definition.identity.id = DATE_TYPE_VIEW.into();
        let plan = ViewPlan::from_compiled(
            definition,
            matching,
            &read::ViewReadState {
                space: space.clone(),
                version: (&library.state().await.unwrap()).into(),
            },
        )
        .unwrap();
        assert!(plan.is_partitioned(&plan.root));
        let namespace = Arc::new(Namespace::for_mount(owner, host.management(), None));
        let mut options = config.options();
        options.derived_namespace = Some(namespace.clone());
        let mount = host.files().initialize_mount(options).await.unwrap();
        let catalog = CatalogStore::open(&host.files().platform())
            .await
            .unwrap()
            .with_derived_namespace(Some(namespace.clone()));
        let request = DerivedMount {
            boundary_id: id(),
            parent: OccurrenceId::ROOT,
            name: "date-type".into(),
            plan: mount_plan(&plan, &plan.root).unwrap(),
        };
        let root = generation::install_generation(
            &catalog,
            mount.prepare_derived(request.clone()).await.unwrap(),
            None,
        )
        .await;
        Self {
            host,
            mount,
            config,
            catalog,
            namespace,
            request,
            root,
            library,
            space,
            subscription,
            tag,
            old_file,
            directory,
        }
    }

    async fn publish_file(&self, name: &str, instant: i64) -> String {
        let (item_id, file) = self.stage_file(name, instant).await;
        self.project_file(name, instant, &item_id, &file, None)
            .await;
        item_id
    }

    async fn stage_file(&self, name: &str, instant: i64) -> (String, ItemFile) {
        let input = self.directory.path().join("publication");
        std::fs::write(&input, name.as_bytes()).unwrap();
        let owner = self.host.files().owner();
        let manifest = owner.files().unwrap().import_file(&input).await.unwrap();
        let file = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: if name.ends_with(".jpg") {
                "image/jpeg"
            } else {
                "video/mp4"
            }
            .into(),
        };
        let item_id = self
            .library
            .apply(
                id(),
                None,
                vec![
                    ItemMutation::Create {
                        temp_id: "body".into(),
                        kind: ItemContentKind::File,
                        types: vec![],
                        title: name.into(),
                        properties: [(
                            "weft:publication:first_published_at_ms".into(),
                            instant.into(),
                        )]
                        .into(),
                        file: Some(file.clone()),
                    },
                    ItemMutation::Link {
                        temp_id: "placement".into(),
                        parent: ItemRef::Id(self.config.root_item_id.clone()),
                        child: ItemRef::Temp("body".into()),
                        relation: DIRECTORY_RELATION.into(),
                        types: vec![],
                        name: name.into(),
                        properties: [(
                            "weft:publication:source_member".into(),
                            "fixture-member".into(),
                        )]
                        .into(),
                        order: ItemOrderTarget::End,
                    },
                ],
            )
            .await
            .unwrap()
            .created_items["body"]
            .clone();
        (item_id, file)
    }

    async fn project_file(
        &self,
        name: &str,
        instant: i64,
        item_id: &str,
        file: &ItemFile,
        view: Option<&ProviderViewSpec>,
    ) {
        // Keep the same flat video path when a view supplies a default creator role.
        let metadata = serde_json::json!({
            "author": { "external_id": { "namespace": PROVIDER, "value": format!("author-{name}") }, "role": "author" },
            "work": { "external_id": { "namespace": PROVIDER, "value": format!("work-{name}") }, "title": name },
            "media": { "external_id": { "namespace": PROVIDER, "value": format!("media-{name}") }, "name": name, "kind": if file.media_type == "image/jpeg" { "image" } else { "video" } },
            "tags": [TAG],
        });
        let public = PublicationMetadata::parse(&serde_json::to_vec(&metadata).unwrap()).unwrap();
        self.library
            .catalog()
            .project_metadata(
                PROVIDER,
                PublishedFile {
                    item_id,
                    file: Some(file),
                    first_published_at_ms: Some(instant),
                    view,
                    ..Default::default()
                },
                &public,
            )
            .await
            .unwrap();
    }

    async fn representation(&self, file: &str) -> (String, String, String) {
        let parent = async |child: String, relation: &str| {
            let page = self
                .library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::Parents {
                            relation: relation.into(),
                            child,
                        },
                        predicate: Default::default(),
                        order: Vec::new(),
                    },
                    String::new(),
                    2,
                )
                .await
                .unwrap();
            let [entry] = page.entries.as_slice() else {
                panic!("expected one parent for a published file or artifact");
            };
            (
                entry.item.id.clone(),
                entry.edge.as_ref().unwrap().id.clone(),
            )
        };
        let (artifact, edge) = parent(file.to_owned(), ARTIFACT_FILE_RELATION).await;
        let (work, _) = parent(artifact.clone(), WORK_ARTIFACT_RELATION).await;
        (work, artifact, edge)
    }

    async fn edit_subscription(&self, enabled: bool) {
        self.library
            .catalog()
            .set_subscription_enabled(id(), self.subscription.clone(), enabled)
            .await
            .unwrap();
    }

    async fn pin(&self) -> DerivedSnapshot<'_> {
        self.namespace
            .pin(&self.request.plan, &self.space)
            .await
            .unwrap()
            .unwrap()
    }

    async fn close(&self) {
        self.mount.close().await.unwrap();
        self.host.close().await.unwrap();
    }
}

async fn assert_publication_and_config_batches(
    fixture: &DateFixture,
    previous: &DerivedInputVersion,
    snapshot: &DerivedSnapshot<'_>,
    published: String,
) {
    let mut after = previous.version.clone();
    let through = snapshot.input.version.clone();
    let space = previous.space.clone();
    let subscription = fixture.subscription.clone();
    fixture
        .host
        .files()
        .owner()
        .storage(move |store| {
            Box::pin(async move {
                assert_eq!(through.change_head - after.change_head, 3);
                for (items, edges) in [(1, 1), (3, 4), (0, 0)] {
                    let end = after.change_head + 1;
                    let page = store
                        .item_change_summary_page_through(&space, &after, &through, end)
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(page.through.change_head, end);
                    let summary = page.summary;
                    assert!(
                        !summary.items_overflow
                            && !summary.edges_overflow
                            && !summary.sets_overflow
                    );
                    assert!(!summary.definitions_changed && !summary.existing_edges_changed);
                    assert_eq!(summary.created_item_ids.len(), items);
                    assert_eq!(summary.added_edges.len(), edges);
                    if items == 1 {
                        assert_eq!(
                            summary.created_item_ids,
                            BTreeSet::from([published.clone()])
                        );
                        assert_eq!(
                            summary.relations,
                            BTreeSet::from([DIRECTORY_RELATION.into()])
                        );
                        assert_eq!(summary.properties.len(), 2);
                    }
                    if items == 0 {
                        assert_eq!(
                            summary.touched_item_ids,
                            BTreeSet::from([subscription.clone()])
                        );
                        assert_eq!(
                            summary.properties,
                            BTreeSet::from([
                                SUBSCRIPTION_CONFIG_PROPERTY.into(),
                                SUBSCRIPTION_REVISION_PROPERTY.into(),
                            ])
                        );
                        assert!(
                            summary.title_item_ids.is_empty()
                                && summary.membership_item_ids.is_empty()
                        );
                    }
                    after = page.through;
                }
                Ok(())
            })
        })
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn date_refresh_keeps_publication_incremental_next_to_subscription_edit() {
    Box::pin(publication_then_subscription_edit()).await;
}

async fn publication_then_subscription_edit() {
    let fixture = DateFixture::new().await;
    let catalog = &fixture.catalog;
    let mount = &fixture.config.mount_id;
    let previous = current(catalog, mount).await;
    let control = lookup_path(catalog, mount, &fixture.root, CONTROL)
        .await
        .unwrap();
    let published = fixture.publish_file("new.mp4", JULY_02).await;
    {
        let snapshot = fixture.pin().await;
        let refresh = snapshot
            .reader
            .plan_refresh(&previous, &snapshot.input)
            .await
            .unwrap();
        assert!(
            matches!(refresh, DerivedRefresh::Partial { .. }),
            "the two publication batches alone must admit an incremental refresh"
        );
    }
    fixture.edit_subscription(true).await;
    let snapshot = fixture.pin().await;
    assert_publication_and_config_batches(&fixture, &previous.input, &snapshot, published).await;
    assert_new_file_refresh(&fixture, &previous, &snapshot, &control, false, "new.mp4").await;
    drop(snapshot);
    fixture.close().await;
}

async fn assert_new_file_refresh(
    fixture: &DateFixture,
    previous: &DerivedBinding,
    snapshot: &DerivedSnapshot<'_>,
    control: &Entry,
    in_other: bool,
    name: &str,
) {
    let catalog = &fixture.catalog;
    let mount = &fixture.config.mount_id;
    let other_days: &[u8] = if in_other { &[2] } else { &[] };
    let refresh = partial_plan(snapshot, previous, &[2], other_days, true).await;
    let (_, result) = complete(
        catalog,
        mount,
        &fixture.request,
        snapshot,
        previous,
        &refresh,
    )
    .await;
    let next =
        generation::install_generation(catalog, result.unwrap(), Some(fixture.root.stamp())).await;
    let unchanged = lookup_path(catalog, mount, &next, CONTROL).await.unwrap();
    assert_eq!(unchanged.file_id, control.file_id);
    assert_eq!(unchanged.native_incarnation, control.native_incarnation);
    let changed = all_files(catalog, mount, next.occurrence_id).await;
    assert_eq!(changed.len(), 2);
    let prefix = if in_other { "other/" } else { "" };
    assert!(changed.contains_key(&format!("2026-07-02/{prefix}fixture. {name}")));
    let (_, full) = complete_full(catalog, mount, &fixture.request, snapshot).await;
    let rebuilt = generation::install_generation(catalog, full.unwrap(), Some(next.stamp())).await;
    assert_eq!(
        all_files(catalog, mount, rebuilt.occurrence_id).await,
        changed
    );
}

async fn publish_reusing_tag(
    fixture: &mut DateFixture,
    also_author: bool,
) -> (DerivedBinding, Entry) {
    use trove_core::library::catalog::{
        AUTHOR_TYPE, CATALOG_TYPE, projection::PUBLICATION_PROVIDER,
    };

    // Start with a tag that predates provider attribution. Registering a view
    // makes the projection write both provider properties in the claim batch.
    let tag = ItemRef::Id(fixture.tag.clone());
    let mut setup = vec![ItemMutation::SetProperty {
        item: tag.clone(),
        key: SOURCE_PROVIDER.into(),
        value: None,
    }];
    if also_author {
        setup.push(ItemMutation::AddType {
            item: tag,
            type_id: AUTHOR_TYPE.into(),
        });
    }
    fixture.library.apply(id(), None, setup).await.unwrap();
    let (file_id, file) = fixture.stage_file("new.jpg", JULY_02).await;

    // Pin the untyped File in the previous generation so the refresh sees
    // exactly the single catalog batch, including the pre-existing tag.
    let catalog = &fixture.catalog;
    let mount = &fixture.config.mount_id;
    fixture.root = {
        let snapshot = fixture.pin().await;
        let (_, full) = complete_full(catalog, mount, &fixture.request, &snapshot).await;
        generation::install_generation(catalog, full.unwrap(), Some(fixture.root.stamp())).await
    };
    let previous = current(catalog, mount).await;
    let control = lookup_path(catalog, mount, &fixture.root, CONTROL)
        .await
        .unwrap();
    let before = fixture.library.get(fixture.tag.clone()).await.unwrap();
    assert!(before.summary.alive);
    assert_eq!(before.summary.kind, ItemContentKind::Metadata);
    let mut types = BTreeSet::from([CATALOG_TYPE, TAG_TYPE]);
    if also_author {
        types.insert(AUTHOR_TYPE);
    }
    assert_eq!(
        before
            .summary
            .types
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>(),
        types
    );
    let mut expected = before.properties;
    for key in [SOURCE_PROVIDER, PUBLICATION_PROVIDER] {
        assert!(expected.insert(key.into(), PROVIDER.into()).is_none());
    }
    let (definition, _) = daily_definition();
    fixture
        .project_file(
            "new.jpg",
            JULY_02,
            &file_id,
            &file,
            Some(&definition.providers[0]),
        )
        .await;
    let updated = fixture.library.get(fixture.tag.clone()).await.unwrap();
    assert_eq!(updated.properties, expected);
    assert_tag_claim_batch(fixture, &previous.input, file_id).await;
    (previous, control)
}

async fn assert_tag_claim_batch(
    fixture: &DateFixture,
    previous: &DerivedInputVersion,
    file_id: String,
) {
    use trove_core::library::catalog::WORK_TAG_RELATION;
    use weft_storage::items::ItemChangeDelta;
    let space = fixture.space.clone();
    let from = previous.version.clone();
    let to = fixture.pin().await.input.version.clone();
    assert_eq!(to.change_head - from.change_head, 1);
    let summary = fixture
        .namespace
        .owner
        .storage(move |store| {
            Box::pin(async move {
                let ItemChangeDelta::Summary(summary) =
                    store.item_change_summary(&space, &from, &to).await.unwrap()
                else {
                    panic!("expected a single publication summary");
                };
                Ok(summary)
            })
        })
        .await
        .unwrap();
    assert!(!summary.existing_edges_changed && !summary.files_changed);
    assert_eq!(
        summary
            .touched_item_ids
            .difference(&summary.created_item_ids)
            .cloned()
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([fixture.tag.clone(), file_id.clone()])
    );
    assert!(!summary.title_item_ids.contains(&fixture.tag));
    assert!(!summary.membership_item_ids.contains(&fixture.tag));
    assert!(summary.untyped_item_ids.contains(&file_id));
    assert!(summary.membership_item_ids.contains(&file_id));
    for (relation, target) in [
        (WORK_TAG_RELATION, &fixture.tag),
        (ARTIFACT_FILE_RELATION, &file_id),
    ] {
        assert!(summary.added_edges.iter().any(|edge| {
            edge.relation == relation
                && &edge.child == target
                && summary.created_item_ids.contains(&edge.parent)
        }));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn date_refresh_localizes_file_claim_with_existing_tag_enrichment() {
    let mut fixture = DateFixture::new().await;
    let (previous, control) = Box::pin(publish_reusing_tag(&mut fixture, false)).await;
    let snapshot = fixture.pin().await;
    Box::pin(assert_new_file_refresh(
        &fixture, &previous, &snapshot, &control, true, "new.jpg",
    ))
    .await;
    drop(snapshot);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn date_refresh_requires_full_for_claim_with_existing_author_tag() {
    let mut fixture = DateFixture::new().await;
    let (previous, _) = Box::pin(publish_reusing_tag(&mut fixture, true)).await;
    let snapshot = fixture.pin().await;
    let refresh = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap();
    assert!(
        matches!(refresh, DerivedRefresh::Full(_)),
        "a tag with a second role cannot be assumed independent of the date view"
    );
    drop(snapshot);
    fixture.close().await;
}

async fn install_full_for_unproved_change(fixture: &DateFixture, root: &Entry) -> Entry {
    let mount = &fixture.config.mount_id;
    let snapshot = fixture.pin().await;
    let previous = current(&fixture.catalog, mount).await;
    let refresh = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap();
    assert!(matches!(refresh, DerivedRefresh::Full(_)));
    let (_, full) = complete_full(&fixture.catalog, mount, &fixture.request, &snapshot).await;
    generation::install_generation(&fixture.catalog, full.unwrap(), Some(root.stamp())).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn date_refresh_does_not_reuse_unproved_existing_placements() {
    Box::pin(existing_placement_changes()).await;
}

async fn existing_placement_changes() {
    let fixture = DateFixture::new().await;
    let mount = &fixture.config.mount_id;
    let catalog = &fixture.catalog;
    let old = lookup_path(catalog, mount, &fixture.root, CONTROL)
        .await
        .unwrap();
    fixture.publish_file("peer.mp4", JULY_02).await;
    let bindings = fixture
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    relation: ARTIFACT_FILE_RELATION.into(),
                    child: fixture.old_file.clone(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    let [binding] = bindings.entries.as_slice() else {
        panic!("expected exactly one original media binding");
    };
    let works = fixture
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    relation: WORK_ARTIFACT_RELATION.into(),
                    child: binding.item.id.clone(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    let [work] = works.entries.as_slice() else {
        panic!("expected exactly one owning Work");
    };
    fixture
        .library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(work.item.id.clone()),
                title: "renamed.mp4".into(),
            }],
        )
        .await
        .unwrap();
    fixture.edit_subscription(true).await;
    let renamed = install_full_for_unproved_change(&fixture, &fixture.root).await;
    let files = all_files(catalog, mount, renamed.occurrence_id).await;
    assert!(!files.contains_key(CONTROL));
    assert_eq!(files[RENAMED], old.file.unwrap());
    assert!(files.contains_key("2026-07-02/fixture. peer.mp4"));

    // A File without a date facet can still be a visible representation. The
    // File's old placement cannot be established from its current Item alone.
    let added = fixture.publish_file("later.mp4", JULY_02 + DAY_MS).await;
    let new_body = fixture
        .library
        .get(added)
        .await
        .unwrap()
        .summary
        .file
        .unwrap();
    fixture
        .library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetFile {
                item: ItemRef::Id(fixture.old_file.clone()),
                file: new_body.clone(),
            }],
        )
        .await
        .unwrap();
    fixture.edit_subscription(false).await;
    let replaced = install_full_for_unproved_change(&fixture, &renamed).await;
    let files = all_files(catalog, mount, replaced.occurrence_id).await;
    assert_eq!(files[RENAMED], new_body);
    assert!(files.contains_key("2026-07-03/fixture. later.mp4"));
    fixture.close().await;
}

#[tokio::test]
async fn binding_subscription_to_existing_author_is_unchanged_and_renaming_author_is_partial() {
    use trove_core::library::catalog::{
        ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION, CATALOG_TYPE, EXTERNAL_ID_PROPERTY,
        FILE_TYPE, PUBLIC_IDENTITY_TYPE, WORK_TYPE,
        facts::{IS_PREFERRED, MEDIA_KIND},
    };

    let fixture = DateFixture::new().await;
    let catalog = &fixture.catalog;
    let mount = &fixture.config.mount_id;

    // Publish a second work on JULY_02 so we verify author edits stay scoped to JULY_01.
    fixture.publish_file("second-day.mp4", JULY_02).await;

    // Attach an existing public_identity/author to the JULY_01 work.
    let bindings = fixture
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    relation: ARTIFACT_FILE_RELATION.into(),
                    child: fixture.old_file.clone(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    let [binding] = bindings.entries.as_slice() else {
        panic!("expected JULY_01 artifact binding");
    };
    let works = fixture
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    relation: WORK_ARTIFACT_RELATION.into(),
                    child: binding.item.id.clone(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    let [work] = works.entries.as_slice() else {
        panic!("expected JULY_01 work");
    };
    let ext = ExternalId {
        namespace: PROVIDER.into(),
        value: "creator:existing-1".into(),
    };
    let author_id = fixture
        .library
        .apply(
            id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "author".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![
                        CATALOG_TYPE.into(),
                        PUBLIC_IDENTITY_TYPE.into(),
                        AUTHOR_TYPE.into(),
                    ],
                    title: "Creator One".into(),
                    properties: [
                        (EXTERNAL_ID_PROPERTY.into(), ext.key().unwrap().into()),
                        (SOURCE_PROVIDER.into(), PROVIDER.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "authored".into(),
                    parent: ItemRef::Temp("author".into()),
                    child: ItemRef::Id(work.item.id.clone()),
                    relation: AUTHORED_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap()
        .created_items["author"]
        .clone();

    // Advance the materialized view to include the new author + JULY_02 work.
    let mut root = {
        let snapshot = fixture.pin().await;
        let (_, full) = complete_full(catalog, mount, &fixture.request, &snapshot).await;
        generation::install_generation(catalog, full.unwrap(), Some(fixture.root.stamp())).await
    };

    // 1. Binding a subscription onto the existing author only adds `trove:subscription`
    // and subscription config properties -> date-type MUST plan Unchanged.
    let bound = fixture
        .library
        .catalog()
        .ensure_subscription(
            id(),
            SubscriptionDraft {
                kind: SubscriptionKind::PublicIdentity,
                title: "Creator One".into(),
                external_id: ext,
                source_provider: PROVIDER.into(),
                config: SubscriptionConfig {
                    enabled: true,
                    interval_secs: 3600,
                    manual_only: false,
                    filters: Default::default(),
                    route_policy: Default::default(),
                    execution_node_id: "fixture-node".into(),
                    parent_item_id: None,
                    account_ref: None,
                    initial_window: None,
                },
            },
        )
        .await
        .unwrap();
    assert_eq!(bound.item_id, author_id);
    {
        let snapshot = fixture.pin().await;
        let previous = current(catalog, mount).await;
        let refresh = snapshot
            .reader
            .plan_refresh(&previous, &snapshot.input)
            .await
            .unwrap();
        assert!(
            matches!(refresh, DerivedRefresh::Unchanged(_)),
            "binding subscription onto existing author must stay Unchanged, got {refresh:?}"
        );
        if let DerivedRefresh::Unchanged(plan) = refresh {
            assert!(
                catalog
                    .advance_derived_unchanged(mount, &previous, &snapshot.input, &plan)
                    .await
                    .unwrap()
            );
        }
    }

    // 1b. Publishing a new Work (on JULY_02 + DAY_MS) while enriching the existing
    // author's non-title properties in the same commit MUST stay Partial (only JULY_03).
    let july_03 = JULY_02 + DAY_MS;
    let extra_file_path = fixture.directory.path().join("july03.mp4");
    std::fs::write(&extra_file_path, b"july-03-video").unwrap();
    let extra_manifest = fixture
        .namespace
        .owner
        .files()
        .unwrap()
        .import_file(&extra_file_path)
        .await
        .unwrap();
    let staged_file_id = fixture
        .library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "staged".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: "july03.mp4".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: extra_manifest.hash.clone(),
                    size: extra_manifest.size,
                    media_type: "video/mp4".into(),
                }),
            }],
        )
        .await
        .unwrap()
        .created_items["staged"]
        .clone();
    // Advance the view past the untyped staged file commit.
    {
        let snapshot = fixture.pin().await;
        let previous = current(catalog, mount).await;
        let refresh = snapshot
            .reader
            .plan_refresh(&previous, &snapshot.input)
            .await
            .unwrap();
        if let DerivedRefresh::Unchanged(plan) = refresh {
            let _ = catalog
                .advance_derived_unchanged(mount, &previous, &snapshot.input, &plan)
                .await
                .unwrap();
        }
    }
    fixture
        .library
        .apply(
            id(),
            None,
            vec![
                ItemMutation::SetProperty {
                    item: ItemRef::Id(author_id.clone()),
                    key: "trove:aliases".into(),
                    value: Some(serde_json::json!(["creator-one"])),
                },
                ItemMutation::AddType {
                    item: ItemRef::Id(staged_file_id.clone()),
                    type_id: CATALOG_TYPE.into(),
                },
                ItemMutation::AddType {
                    item: ItemRef::Id(staged_file_id.clone()),
                    type_id: FILE_TYPE.into(),
                },
                ItemMutation::Create {
                    temp_id: "w3".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "July 03 Work".into(),
                    properties: [(SOURCE_PROVIDER.into(), PROVIDER.into())].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a3".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "july03.mp4".into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), PROVIDER.into()),
                        (MEDIA_KIND.into(), "video".into()),
                        (TimeField::FirstImport.property().into(), july_03.into()),
                        (TimeField::LatestImport.property().into(), july_03.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "e-auth".into(),
                    parent: ItemRef::Id(author_id.clone()),
                    child: ItemRef::Temp("w3".into()),
                    relation: AUTHORED_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "e-art".into(),
                    parent: ItemRef::Temp("w3".into()),
                    child: ItemRef::Temp("a3".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "e-file".into(),
                    parent: ItemRef::Temp("a3".into()),
                    child: ItemRef::Id(staged_file_id),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(IS_PREFERRED.into(), true.into())].into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    {
        let snapshot = fixture.pin().await;
        let previous = current(catalog, mount).await;
        let refresh = snapshot
            .reader
            .plan_refresh(&previous, &snapshot.input)
            .await
            .unwrap();
        assert_dirty_days(&refresh, &[3], &[]);
        // Also confirm native's `only_claimed_files` accepts this exact commit for a
        // Work-typed native plan (while rejecting an Author-typed custom native plan).
        let native_def = trove_core::library::views::presets::native_with_providers(&[]);
        let native_matching = trove_core::library::views::presets::registry()
            .unwrap()
            .compile(&native_def.query)
            .unwrap();
        let native_plan = trove_core::library::views::ViewPlan::from_compiled(
            native_def.clone(),
            native_matching,
            &trove_core::library::views::read::ViewReadState {
                space: fixture.library.space(),
                version: snapshot.input.version.clone(),
            },
        )
        .unwrap();
        let mut author_native_plan = native_plan.clone();
        author_native_plan.matching.query.predicate = weft_core::items::ItemPredicate::Filter {
            filter: ItemFilter {
                types: vec![AUTHOR_TYPE.into()],
                ..Default::default()
            },
        };
        let (summary_delta, author_plan_delta) = fixture
            .namespace
            .owner
            .storage({
                let space = fixture.library.space();
                let from = previous.input.version.clone();
                let to = snapshot.input.version.clone();
                let wp = native_plan.clone();
                let ap = author_native_plan.clone();
                move |store| {
                    Box::pin(async move {
                        let delta = store.item_change_summary(&space, &from, &to).await.unwrap();
                        let weft_storage::items::ItemChangeDelta::Summary(s) = delta else {
                            panic!("expected summary delta");
                        };
                        let w_ok = crate::mount::derived::refresh::only_claimed_files_for_test(
                            store, &space, &to, &wp, &s,
                        )
                        .await
                        .unwrap();
                        let a_ok = crate::mount::derived::refresh::only_claimed_files_for_test(
                            store, &space, &to, &ap, &s,
                        )
                        .await
                        .unwrap();
                        Ok((w_ok, a_ok))
                    })
                }
            })
            .await
            .unwrap();
        assert!(
            summary_delta,
            "native only_claimed_files must accept claimed file + unchanged-title pure author enrichment on a Work-typed native view"
        );
        assert!(
            !author_plan_delta,
            "native only_claimed_files must reject pure author edits when a custom native view selects AUTHOR_TYPE units"
        );
        let (_, full) = complete_full(catalog, mount, &fixture.request, &snapshot).await;
        root = generation::install_generation(catalog, full.unwrap(), Some(root.stamp())).await;
    }

    // 1b-neg. Re-homing a pre-existing Work by linking an existing pure Author to it
    // while setting SOURCE_PROVIDER MUST cause `only_claimed_files` to return false.
    {
        let prev = current(catalog, mount).await;
        fixture
            .library
            .apply(
                id(),
                None,
                vec![
                    ItemMutation::SetProperty {
                        item: ItemRef::Id(author_id.clone()),
                        key: SOURCE_PROVIDER.into(),
                        value: Some(serde_json::json!(PROVIDER)),
                    },
                    ItemMutation::Link {
                        temp_id: "rehome".into(),
                        parent: ItemRef::Id(author_id.clone()),
                        child: ItemRef::Id(work.item.id.clone()),
                        relation: AUTHORED_RELATION.into(),
                        types: Vec::new(),
                        name: String::new(),
                        properties: Default::default(),
                        order: ItemOrderTarget::End,
                    },
                ],
            )
            .await
            .unwrap();
        let snapshot = fixture.pin().await;
        let native_def = trove_core::library::views::presets::native_with_providers(&[]);
        let native_matching = trove_core::library::views::presets::registry()
            .unwrap()
            .compile(&native_def.query)
            .unwrap();
        let native_plan = trove_core::library::views::ViewPlan::from_compiled(
            native_def,
            native_matching,
            &trove_core::library::views::read::ViewReadState {
                space: fixture.library.space(),
                version: snapshot.input.version.clone(),
            },
        )
        .unwrap();
        let accepted = fixture
            .namespace
            .owner
            .storage({
                let space = fixture.library.space();
                let from = prev.input.version.clone();
                let to = snapshot.input.version.clone();
                move |store| {
                    Box::pin(async move {
                        let delta = store.item_change_summary(&space, &from, &to).await.unwrap();
                        let weft_storage::items::ItemChangeDelta::Summary(s) = delta else {
                            panic!("expected summary delta");
                        };
                        Ok(crate::mount::derived::refresh::only_claimed_files_for_test(
                            store,
                            &space,
                            &to,
                            &native_plan,
                            &s,
                        )
                        .await
                        .unwrap())
                    })
                }
            })
            .await
            .unwrap();
        assert!(
            !accepted,
            "linking an existing author to a pre-existing work must fail closed in only_claimed_files"
        );
        let (_, full) = complete_full(catalog, mount, &fixture.request, &snapshot).await;
        root = generation::install_generation(catalog, full.unwrap(), Some(root.stamp())).await;
    }

    // 1c. Metadata-only enrichment on an existing pure Work (e.g. updating published_ms)
    // without creating items/edges must stay Partial on that Work's import day.
    fixture
        .library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(work.item.id.clone()),
                key: TimeField::Published.property().into(),
                value: Some(serde_json::json!(JULY_01)),
            }],
        )
        .await
        .unwrap();
    {
        let snapshot = fixture.pin().await;
        let previous = current(catalog, mount).await;
        let refresh = snapshot
            .reader
            .plan_refresh(&previous, &snapshot.input)
            .await
            .unwrap();
        assert_dirty_days(&refresh, &[1], &[]);
        let (_, full) = complete_full(catalog, mount, &fixture.request, &snapshot).await;
        root = generation::install_generation(catalog, full.unwrap(), Some(root.stamp())).await;
    }

    // 2. Renaming the existing author must localize strictly to its JULY_01 + JULY_03 days
    // via RetainedImportDays instead of rebuilding the whole date-type view (JULY_02 untouched).
    fixture
        .library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(author_id.clone()),
                title: "Creator One Renamed".into(),
            }],
        )
        .await
        .unwrap();
    {
        let snapshot = fixture.pin().await;
        let previous = current(catalog, mount).await;
        let refresh = snapshot
            .reader
            .plan_refresh(&previous, &snapshot.input)
            .await
            .unwrap();
        assert_dirty_days(&refresh, &[1, 3], &[]);
    }

    // 3. Deleting the author (alive=false) must still fail closed to Full.
    fixture
        .library
        .apply(
            id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(author_id),
            }],
        )
        .await
        .unwrap();
    {
        let snapshot = fixture.pin().await;
        let previous = current(catalog, mount).await;
        let refresh = snapshot
            .reader
            .plan_refresh(&previous, &snapshot.input)
            .await
            .unwrap();
        assert!(
            matches!(refresh, DerivedRefresh::Full(_)),
            "deleting author must fail closed to Full, got {refresh:?}"
        );
    }
    let _ = root;
    fixture.close().await;
}

#[tokio::test]
async fn date_type_representation_metadata_resync_stays_partial_and_structural_edit_fails_closed() {
    use trove_core::library::catalog::facts::{
        DATE_FACTS, PAGE_ORDINAL, PRESENTATION_FACTS, SOURCE_KEY,
    };
    let fixture = DateFixture::new().await;
    let catalog = &fixture.catalog;
    let mount = &fixture.config.mount_id;

    // Add a second day (JULY_02) and advance the initial view to include both days.
    fixture.publish_file("day2.mp4", JULY_02).await;
    let _root = {
        let snapshot = fixture.pin().await;
        let previous = current(catalog, mount).await;
        let refresh = snapshot
            .reader
            .plan_refresh(&previous, &snapshot.input)
            .await
            .unwrap();
        let DerivedRefresh::Partial {
            plan,
            dirty_directories,
            dirty_subtrees,
            root_append,
        } = refresh
        else {
            panic!("expected Partial refresh when adding day2.mp4");
        };
        let prepared = catalog
            .begin_derived_using(mount, &fixture.request, Some(&snapshot))
            .await
            .unwrap();
        let next = catalog
            .complete_derived_with_checkpoints(
                mount,
                &prepared.binding,
                &plan,
                Some(DerivedReuse {
                    previous: &previous,
                    dirty_directories: &dirty_directories,
                    dirty_subtrees: &dirty_subtrees,
                    root_append: root_append.as_ref(),
                }),
                Some(&snapshot),
                &|| Ok(()),
            )
            .await
            .unwrap();
        Box::pin(generation::install_generation(
            catalog,
            next,
            Some(fixture.root.stamp()),
        ))
        .await
    };

    // Verify cached_plan_hints agrees with decode_plan and rejects tampered bytes
    // even when `digest` is reused.
    let initial = current(catalog, mount).await;
    assert!(is_partitioned_plan(&initial.plan));
    assert_eq!(
        view_refresh_priority(&initial.plan),
        pacing::ViewRefreshPriority::Foreground
    );
    let mut tampered = initial.plan.clone();
    tampered.bytes.push(b' ');
    assert!(!is_partitioned_plan(&tampered));
    assert_eq!(
        view_refresh_priority(&tampered),
        pacing::ViewRefreshPriority::Background
    );

    let (work_id, artifact_id, rep_edge_id) = fixture.representation(&fixture.old_file).await;

    // 1. Idempotent subscription overlap re-sync: updates Work + Artifact titles and
    // binding order and display properties (`trove:date_facts`, `trove:presentation_facts`,
    // `trove:source_key`) plus an existing `trove:representation` edge without touching
    // any structural/partition property. Must plan Partial strictly for JULY_01!
    fixture
        .library
        .apply(
            id(),
            None,
            vec![
                ItemMutation::SetTitle {
                    item: ItemRef::Id(work_id.clone()),
                    title: "day1-resynced-work".into(),
                },
                ItemMutation::SetTitle {
                    item: ItemRef::Id(artifact_id.clone()),
                    title: "day1-resynced.mp4".into(),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(work_id.clone()),
                    key: SOURCE_KEY.into(),
                    value: Some(serde_json::json!("fixture:resync:day1")),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(artifact_id.clone()),
                    key: PAGE_ORDINAL.into(),
                    value: Some(serde_json::json!(2)),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(artifact_id.clone()),
                    key: PRESENTATION_FACTS.into(),
                    value: Some(serde_json::json!({"original_name": "day1-resynced.mp4"})),
                },
                ItemMutation::EditEdgeProperties {
                    edge_id: rep_edge_id.clone(),
                    mutations: vec![weft_core::items::ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: DATE_FACTS.into(),
                        value: weft_core::items::ItemPropertyValue::Json(serde_json::json!({
                            "binding_imported": {"field": "binding_imported_ms"}
                        })),
                    }],
                },
            ],
        )
        .await
        .unwrap();
    {
        let snapshot = fixture.pin().await;
        let previous = current(catalog, mount).await;
        let refresh = snapshot
            .reader
            .plan_refresh(&previous, &snapshot.input)
            .await
            .unwrap();
        assert_dirty_days(&refresh, &[1], &[]);
    }

    // 2. Editing a structural/partition property (`trove:time:first_import_ms`) on the
    // existing Artifact alongside the existing `trove:representation` edge MUST still
    // fail closed to Full because the Artifact could move out of its previous day.
    fixture
        .library
        .apply(
            id(),
            None,
            vec![
                ItemMutation::SetProperty {
                    item: ItemRef::Id(artifact_id.clone()),
                    key: TimeField::FirstImport.property().into(),
                    value: Some(serde_json::json!(JULY_02)),
                },
                ItemMutation::EditEdgeProperties {
                    edge_id: rep_edge_id,
                    mutations: vec![weft_core::items::ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: SOURCE_KEY.into(),
                        value: weft_core::items::ItemPropertyValue::Json(serde_json::json!(
                            "fixture:moved:day1"
                        )),
                    }],
                },
            ],
        )
        .await
        .unwrap();
    {
        let snapshot = fixture.pin().await;
        let previous = current(catalog, mount).await;
        let refresh = snapshot
            .reader
            .plan_refresh(&previous, &snapshot.input)
            .await
            .unwrap();
        assert!(
            matches!(refresh, DerivedRefresh::Full(_)),
            "structural first_import_ms edit must fail closed to Full, got {refresh:?}"
        );
    }

    fixture.close().await;
}

async fn album_fixture() -> DateFixture {
    let (mut definition, matching) = daily_definition();
    let mut album = definition.providers[0].clone();
    album.id = "album".into();
    album.group_as_work_in_date_type = true;
    album.date_creator_split_at = None;
    definition.providers.push(album);
    let mut grouped = presets::date_type_with_providers(&definition.providers);
    grouped.query = definition.query;
    DateFixture::from_definition((grouped, matching)).await
}

async fn project_page(
    f: &DateFixture,
    publication: &(String, ItemFile),
    day: i64,
    member: &str,
    ordinal: i64,
    title: &str,
) {
    let metadata = serde_json::json!({
        "work": { "external_id": { "namespace": "album", "value": "shared" }, "title": title },
        "media": {
            "external_id": { "namespace": "album", "value": member },
            "name": member, "kind": "image", "page_ordinal": ordinal,
        },
    });
    let public = PublicationMetadata::parse(&serde_json::to_vec(&metadata).unwrap()).unwrap();
    f.library
        .catalog()
        .project_metadata(
            "album",
            PublishedFile {
                item_id: &publication.0,
                file: Some(&publication.1),
                first_published_at_ms: Some(day),
                ..Default::default()
            },
            &public,
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn date_refresh_reorders_pages_across_import_days_with_interleaved_publications() {
    Box::pin(reorder_pages()).await;
}

async fn reorder_pages() {
    const CONTROL_DAYS: usize = 24;
    let floor = now_ns();
    let f = album_fixture().await;
    let catalog = &f.catalog;
    let mount = &f.config.mount_id;
    let input = f.directory.path().join("publication");
    let owner = f.host.files().owner();
    for n in 1..=CONTROL_DAYS {
        let name = format!("control-{n}.mp4");
        publish(
            &f.library,
            &owner,
            &input,
            &name,
            name.as_bytes(),
            JULY_01 - n as i64 * DAY_MS,
        )
        .await;
    }
    let day3 = JULY_02 + DAY_MS;
    let day4 = day3 + DAY_MS;
    let a = f.stage_file("a.jpg", JULY_02).await;
    let b = f.stage_file("b.jpg", JULY_02).await;
    let c = f.stage_file("c.jpg", day3).await;
    project_page(&f, &a, JULY_02, "a.jpg", 1, "Before").await;
    project_page(&f, &b, JULY_02, "b.jpg", 2, "Before").await;
    project_page(&f, &c, day3, "c.jpg", 3, "Before").await;
    f.publish_file("untouched.jpg", JULY_02).await;
    let baseline = {
        let snapshot = f.pin().await;
        let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
        generation::install_generation(catalog, full.unwrap(), Some(f.root.stamp())).await
    };
    let before = all_files(catalog, mount, baseline.occurrence_id).await;
    assert_eq!(before.len(), CONTROL_DAYS + 5);
    assert!(
        before
            .iter()
            .any(|(p, file)| p.ends_with("/0001.jpg") && file == &a.1)
    );

    // Keep each publication as its own operation, as in a coalesced change page.
    // The Work rename also affects c, which has no new representation edit.
    project_page(&f, &a, JULY_02, "a.jpg", 2, "After").await;
    let fresh = f.stage_file("fresh.mp4", day4).await;
    project_page(&f, &b, JULY_02, "b.jpg", 1, "After").await;
    f.project_file("fresh.mp4", day4, &fresh.0, &fresh.1, None)
        .await;
    let snapshot = f.pin().await;
    let previous = current(catalog, mount).await;
    // A purely additive publication may commit past the pin. Its file must
    // appear in neither generation until the next refresh.
    publish(
        &f.library,
        &owner,
        &input,
        "after-pin.mp4",
        b"after",
        day4 + DAY_MS,
    )
    .await;
    let start = std::time::Instant::now();
    let refresh = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap();
    assert_dirty_days(&refresh, &[2, 3, 4], &[2, 3]);
    let (_, result) = complete(catalog, mount, &f.request, &snapshot, &previous, &refresh).await;
    let partial =
        generation::install_generation(catalog, result.unwrap(), Some(baseline.stamp())).await;
    let partial_time = start.elapsed();
    let actual = snapshot_tree(catalog, mount, partial.occurrence_id, floor).await;
    let after = all_files(catalog, mount, partial.occurrence_id).await;
    assert_eq!(after.len(), CONTROL_DAYS + 6);
    assert!(
        after
            .iter()
            .any(|(p, file)| p.ends_with("/0001.jpg") && file == &b.1)
    );
    assert!(
        after
            .iter()
            .any(|(p, file)| p.contains("After") && file == &c.1)
    );
    assert!(after.values().any(|file| file == &fresh.1));
    let start = std::time::Instant::now();
    let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
    let rebuilt =
        generation::install_generation(catalog, full.unwrap(), Some(partial.stamp())).await;
    eprintln!(
        "date-type mixed page edits partial {partial_time:?}, full {:?}",
        start.elapsed()
    );
    assert_eq!(
        actual,
        snapshot_tree(catalog, mount, rebuilt.occurrence_id, floor).await
    );
    drop(snapshot);
    f.close().await;
}

#[tokio::test]
async fn date_refresh_keeps_title_filters_structural_when_page_order_changes() {
    let (definition, _) = daily_definition();
    let query = presets::date_type_query(
        definition.query.clone(),
        ItemPredicate::Title {
            value: "Before".into(),
            prefix: false,
        },
    )
    .unwrap();
    let matching = QueryRegistry::new(vec![query])
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let f = DateFixture::from_definition((definition, matching)).await;
    let catalog = &f.catalog;
    let mount = &f.config.mount_id;
    let a = f.stage_file("member.jpg", JULY_02).await;
    project_page(&f, &a, JULY_02, "member.jpg", 1, "Before").await;
    let baseline = {
        let snapshot = f.pin().await;
        let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
        generation::install_generation(catalog, full.unwrap(), Some(f.root.stamp())).await
    };
    assert_eq!(
        all_files(catalog, mount, baseline.occurrence_id)
            .await
            .len(),
        1
    );
    project_page(&f, &a, JULY_02, "member.jpg", 2, "After").await;
    let rebuilt = install_full_for_unproved_change(&f, &baseline).await;
    assert!(
        all_files(catalog, mount, rebuilt.occurrence_id)
            .await
            .is_empty()
    );
    f.close().await;
}

fn flat_members(file: &str, days: impl IntoIterator<Item = i64>) -> Vec<ItemMutation> {
    use trove_core::library::catalog::{
        ARTIFACT_TYPE, CATALOG_TYPE, WORK_TYPE,
        facts::{IS_PREFERRED, MEDIA_KIND, MEDIA_ROLE},
    };
    let mut changes = vec![ItemMutation::Create {
        temp_id: "work".into(),
        kind: ItemContentKind::Metadata,
        types: vec![CATALOG_TYPE.into(), WORK_TYPE.into()],
        title: "Publication".into(),
        properties: [(SOURCE_PROVIDER.into(), PROVIDER.into())].into(),
        file: None,
    }];
    for (i, day) in days.into_iter().enumerate() {
        let member = format!("member-{i}");
        changes.push(ItemMutation::Create {
            temp_id: member.clone(),
            kind: ItemContentKind::Metadata,
            types: vec![CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
            title: format!("{member}.mp4"),
            properties: [
                (SOURCE_PROVIDER.into(), PROVIDER.into()),
                (MEDIA_KIND.into(), "video".into()),
                (MEDIA_ROLE.into(), "primary".into()),
                (TimeField::FirstImport.property().into(), day.into()),
                (TimeField::LatestImport.property().into(), day.into()),
            ]
            .into(),
            file: None,
        });
        changes.push(ItemMutation::Link {
            temp_id: format!("work-{i}"),
            parent: ItemRef::Temp("work".into()),
            child: ItemRef::Temp(member.clone()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: vec![],
            name: String::new(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
        changes.push(ItemMutation::Link {
            temp_id: format!("file-{i}"),
            parent: ItemRef::Temp(member),
            child: ItemRef::Id(file.into()),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: vec![],
            name: format!("member-{i}.mp4"),
            properties: [
                (IS_PREFERRED.into(), true.into()),
                (MEDIA_ROLE.into(), "primary".into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
    }
    changes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn date_refresh_publishes_one_multi_page_commit_like_a_full_rebuild() {
    use weft_storage::items::MAX_CHANGE_SUMMARY_IDS;

    // Repeated IDs in the saved Work predicate consume two raw selection
    // targets even though the footprint contains only one ID.
    let (definition, _) = daily_definition();
    let excluded = ItemPredicate::Not {
        predicate: Box::new(ItemPredicate::Ids { ids: vec![id()] }),
    };
    let query = presets::date_type_query(
        definition.query.clone(),
        ItemPredicate::And {
            predicates: vec![excluded.clone(), excluded],
        },
    )
    .unwrap();
    let matching = QueryRegistry::new(vec![query])
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let fixture = DateFixture::from_definition((definition, matching)).await;
    let catalog = &fixture.catalog;
    let mount = &fixture.config.mount_id;
    let previous = current(catalog, mount).await;
    let control = lookup_path(catalog, mount, &fixture.root, CONTROL)
        .await
        .unwrap();

    // More than a page of new members share one Work and one existing File.
    // The last member lands on a different day from every other member.
    let days = std::iter::repeat_n(JULY_02, MAX_CHANGE_SUMMARY_IDS).chain([JULY_02 + DAY_MS]);
    let changes = flat_members(&fixture.old_file, days);
    fixture.library.apply(id(), None, changes).await.unwrap();
    let snapshot = fixture.pin().await;
    assert_eq!(
        snapshot.input.version.change_head,
        previous.input.version.change_head + 1
    );
    let refresh = partial_plan(&snapshot, &previous, &[2, 3], &[], true).await;
    let (_, result) = complete(
        catalog,
        mount,
        &fixture.request,
        &snapshot,
        &previous,
        &refresh,
    )
    .await;
    let next =
        generation::install_generation(catalog, result.unwrap(), Some(fixture.root.stamp())).await;
    let unchanged = lookup_path(catalog, mount, &next, CONTROL).await.unwrap();
    assert_eq!(unchanged.native_incarnation, control.native_incarnation);
    let incremental = all_files(catalog, mount, next.occurrence_id).await;
    assert_eq!(incremental.len(), MAX_CHANGE_SUMMARY_IDS + 2);
    let (_, full) = complete_full(catalog, mount, &fixture.request, &snapshot).await;
    let rebuilt = generation::install_generation(catalog, full.unwrap(), Some(next.stamp())).await;
    assert_eq!(
        all_files(catalog, mount, rebuilt.occurrence_id).await,
        incremental
    );
    drop(snapshot);
    fixture.close().await;
}
