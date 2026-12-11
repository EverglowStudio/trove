use super::*;
use std::collections::BTreeSet;
use trove_management::{
    api::{RecentlyDeletedPage, RestoreMemberRequest},
    recently_deleted::TrashScope,
};
use weft_mount_catalog::DerivedRefresh;
use weft_storage::items::{ItemChangeDelta, MAX_CHANGE_SUMMARY_IDS};

const MEDIA_COUNT: usize = 134;
const JULY_03: i64 = JULY_02 + DAY_MS;
const JULY_04: i64 = JULY_03 + DAY_MS;
const ADDITIONS: &[(u8, &str)] = &[(2, "video"), (2, "other"), (4, "other")];
const WITH_VISIBILITY_CHANGE: &[(u8, &str)] =
    &[(2, "video"), (2, "other"), (3, "video"), (4, "other")];

async fn assert_many_change_pages(
    owner: &Owner,
    original: &DerivedInputVersion,
    latest: &DerivedInputVersion,
) {
    let mut after = original.version.clone();
    let expected = latest.version.clone();
    let space = original.space.clone();
    owner
        .storage(move |store| {
            Box::pin(async move {
                assert_eq!(expected.change_head - after.change_head, 268);
                assert!(matches!(
                    store
                        .item_change_summary(&space, &after, &expected)
                        .await
                        .unwrap(),
                    ItemChangeDelta::Overflow
                ));
                let mut items = BTreeSet::new();
                let mut edges = BTreeSet::new();
                let mut pages = 0;
                while after != expected {
                    let page = store
                        .item_change_summary_page(&space, &after, &expected)
                        .await
                        .unwrap()
                        .unwrap();
                    assert!(after.change_head < page.through.change_head);
                    assert!(page.through.change_head <= expected.change_head);
                    assert!(!page.summary.existing_edges_changed);
                    items.extend(page.summary.created_item_ids);
                    edges.extend(page.summary.added_edges);
                    after = page.through;
                    pages += 1;
                }
                assert!(pages > 1);
                assert!(items.len() > MAX_CHANGE_SUMMARY_IDS);
                assert!(edges.len() > MAX_CHANGE_SUMMARY_IDS);
                Ok(())
            })
        })
        .await
        .unwrap();
}

pub(super) async fn partial_plan(
    snapshot: &DerivedSnapshot<'_>,
    previous: &DerivedBinding,
    expected: &[(u8, &str)],
    merge_calendar: bool,
) -> DerivedRefresh {
    let refresh = snapshot
        .reader
        .plan_refresh(previous, &snapshot.input)
        .await
        .unwrap();
    let DerivedRefresh::Partial {
        dirty_directories,
        dirty_subtrees,
        root_append,
        ..
    } = &refresh
    else {
        let decision = match refresh {
            DerivedRefresh::Unchanged(_) => "Unchanged",
            DerivedRefresh::Full(_) => "Full",
            DerivedRefresh::Partial { .. } => unreachable!(),
        };
        panic!("expected a partial refresh for {expected:?}, got {decision}");
    };
    let date_count = expected
        .iter()
        .map(|(day, _)| day)
        .collect::<BTreeSet<_>>()
        .len();
    assert_eq!(dirty_directories.len(), 1 + date_count + expected.len());
    assert_eq!(
        root_append.as_ref().map(|append| append.entries.len()),
        merge_calendar.then_some(date_count)
    );
    let partitions: BTreeSet<_> = dirty_subtrees
        .iter()
        .map(|key| {
            let directory: DirectoryKey = decode(key, MAX_DERIVED_KEY_BYTES).unwrap();
            let [calendar, category] = directory.groups.as_slice() else {
                panic!("expected a category within a calendar day");
            };
            let GroupValue::Date {
                key:
                    DateGroupKey::Day {
                        year: 2026,
                        month: 7,
                        day,
                    },
            } = calendar.value
            else {
                panic!("expected a July calendar day");
            };
            let GroupValue::Branch { id } = &category.value else {
                panic!("expected a media category");
            };
            (day, id.clone())
        })
        .collect();
    assert_eq!(
        partitions,
        expected
            .iter()
            .map(|&(day, category)| (day, category.to_owned()))
            .collect()
    );
    refresh
}

pub(super) async fn complete(
    catalog: &CatalogStore,
    mount: &str,
    request: &DerivedMount,
    snapshot: &DerivedSnapshot<'_>,
    previous: &DerivedBinding,
    refresh: &DerivedRefresh,
) -> (DerivedBinding, CatalogResult<GenerationRootRef>) {
    let DerivedRefresh::Partial {
        plan,
        dirty_directories,
        dirty_subtrees,
        root_append,
    } = refresh
    else {
        unreachable!("partial_plan checks the decision")
    };
    let candidate = catalog
        .begin_derived_using(mount, request, Some(snapshot))
        .await
        .unwrap()
        .binding;
    let result = catalog
        .complete_derived_using(
            mount,
            &candidate,
            plan,
            Some(DerivedReuse {
                previous,
                dirty_directories,
                dirty_subtrees,
                root_append: root_append.as_ref(),
            }),
            Some(snapshot),
        )
        .await;
    (candidate, result)
}

pub(super) async fn lookup_path(
    catalog: &CatalogStore,
    mount: &str,
    root: &Entry,
    path: &str,
) -> CatalogResult<Entry> {
    let mut current = root.clone();
    for name in path.split('/') {
        current = catalog.lookup(mount, current.occurrence_id, name).await?;
    }
    Ok(current)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn date_refresh_partitions_a_large_publication_span_with_trash_and_restore() {
    Box::pin(paged_import_days()).await;
}

async fn paged_import_days() {
    let directory = tempfile::tempdir().unwrap();
    let host =
        crate::TroveHost::initialize(mount_tests::library(&directory.path().join("library")))
            .await
            .unwrap();
    let config = mount_tests::config(&host, directory.path().join("unused")).await;
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), &config.workspace_id);
    let space = library.space();
    library.catalog().initialize().await.unwrap();
    library.saved_views().initialize().await.unwrap();
    initialize_snapshot_filter(&library).await;

    let input = directory.path().join("publication");
    publish(&library, &owner, &input, "old.mp4", b"old", JULY_01).await;
    publish(&library, &owner, &input, "seed.mp4", b"seed", JULY_02).await;
    publish(
        &library,
        &owner,
        &input,
        "selected.mp4",
        b"selected",
        JULY_03,
    )
    .await;
    let (mut definition, matching) = daily_definition();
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
    let management = host.management();
    let namespace = Arc::new(Namespace::for_mount(
        owner.clone(),
        management.clone(),
        None,
    ));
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
        plan: saved_plan(&plan, &plan.root).unwrap(),
    };
    let mount_id = &config.mount_id;
    let old = generation::install_generation(
        &catalog,
        mount.prepare_derived(request.clone()).await.unwrap(),
        None,
    )
    .await;
    let previous = current(&catalog, mount_id).await;
    let control = lookup_path(&catalog, mount_id, &old, "2026-07-01/video")
        .await
        .unwrap();
    let existing = lookup_path(&catalog, mount_id, &old, "2026-07-02/video")
        .await
        .unwrap();
    let original_path = "2026-07-03/video/fixture. selected.mp4";
    let original = lookup_path(&catalog, mount_id, &old, original_path)
        .await
        .unwrap();
    let selected = catalog
        .selected_derived_file(mount_id, original.stamp())
        .await
        .unwrap()
        .unwrap();

    // Match the observed span of 268 additive batches, with both categories
    // recurring across summary pages and a subsequent managed visibility edit.
    for index in 0..MEDIA_COUNT {
        let (extension, date) = if index % 2 == 0 {
            ("mp4", JULY_02)
        } else if index == MEDIA_COUNT - 1 {
            ("jpg", JULY_04)
        } else {
            ("jpg", JULY_02)
        };
        let name = format!("member-{index:03}.{extension}");
        publish(&library, &owner, &input, &name, name.as_bytes(), date).await;
    }
    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    assert_many_change_pages(&owner, &previous.input, &snapshot.input).await;
    let additions = partial_plan(&snapshot, &previous, ADDITIONS, true).await;
    namespace.remove_file(&id(), &selected).await.unwrap();
    let (stale, result) = complete(
        &catalog, mount_id, &request, &snapshot, &previous, &additions,
    )
    .await;
    assert!(matches!(result, Err(CatalogError::StaleDirectory)));
    drop(snapshot);
    catalog
        .release_derived(mount_id, &stale.generation_id)
        .await
        .unwrap();
    assert_eq!(current(&catalog, mount_id).await, previous);

    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    let with_delete = partial_plan(&snapshot, &previous, WITH_VISIBILITY_CHANGE, false).await;
    let (_, result) = complete(
        &catalog,
        mount_id,
        &request,
        &snapshot,
        &previous,
        &with_delete,
    )
    .await;
    let after_delete =
        generation::install_generation(&catalog, result.unwrap(), Some(old.stamp())).await;
    drop(snapshot);
    assert!(matches!(
        catalog
            .lookup(mount_id, after_delete.occurrence_id, "2026-07-03")
            .await,
        Err(CatalogError::NotFound)
    ));
    let unchanged = lookup_path(&catalog, mount_id, &after_delete, "2026-07-01/video")
        .await
        .unwrap();
    assert_eq!(unchanged.file_id, control.file_id);
    assert!(weft_mount_catalog::shared_occurrence_ordinal(unchanged.occurrence_id).is_some());
    assert_eq!(unchanged.native_incarnation, unchanged.occurrence_id.0);
    assert_ne!(unchanged.native_incarnation, control.native_incarnation);
    let refreshed = lookup_path(&catalog, mount_id, &after_delete, "2026-07-02/video")
        .await
        .unwrap();
    assert_eq!(refreshed.file_id, existing.file_id);

    let scope = TrashScope::library_owner(&config.workspace_id).unwrap();
    let trash = management
        .list_recently_deleted(
            &scope,
            RecentlyDeletedPage {
                workspace_id: config.workspace_id.clone(),
                limit: 16,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let deletion = trash.entries[0].deletion.as_option().unwrap();
    management
        .restore_member(
            &scope,
            RestoreMemberRequest {
                command_id: id(),
                key: deletion.key.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let snapshot = namespace.pin(&request.plan, &space).await.unwrap().unwrap();
    partial_plan(&snapshot, &previous, WITH_VISIBILITY_CHANGE, true).await;
    let after_restore = complete_partial(
        &catalog,
        mount_id,
        &request,
        &snapshot,
        after_delete,
        &[DateGroupKey::Day {
            year: 2026,
            month: 7,
            day: 3,
        }],
        true,
    )
    .await;
    let restored = lookup_path(&catalog, mount_id, &after_restore, original_path)
        .await
        .unwrap();
    assert_eq!(restored.file_id, original.file_id);
    assert_eq!(restored.canonical_item_id, original.canonical_item_id);
    let actual = all_files(&catalog, mount_id, after_restore.occurrence_id).await;
    assert_eq!(actual.len(), MEDIA_COUNT + 3);
    assert!(actual.contains_key("2026-07-02/video/fixture. member-000.mp4"));
    assert!(actual.contains_key("2026-07-02/other/fixture. member-001.jpg"));
    assert!(actual.contains_key("2026-07-04/other/fixture. member-133.jpg"));

    let (_, result) = complete_full(&catalog, mount_id, &request, &snapshot).await;
    let rebuilt =
        generation::install_generation(&catalog, result.unwrap(), Some(after_restore.stamp()))
            .await;
    assert_eq!(
        all_files(&catalog, mount_id, rebuilt.occurrence_id).await,
        actual
    );
    drop(snapshot);
    mount.close().await.unwrap();
    host.close().await.unwrap();
}
