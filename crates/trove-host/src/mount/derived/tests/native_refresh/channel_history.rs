//! Recompile a whole channel when an existing Work vacates its day.
use super::*;
use std::{collections::BTreeMap, time::Instant};
use weft_mount_catalog::{
    AttributeSnapshot, DerivedBuildDecision, DerivedBuildOutcome, EntryKind, FileId,
    NativeDirectoryAccess, NativePageRequest,
};

const HISTORY: usize = 130;
const PER_DAY: usize = 5;
const CHANNEL: &str = "Beta/History";

struct Day {
    name: String,
    start_ms: i64,
    // In first-import order, which determines the collision suffix.
    files: Vec<(String, ItemFile)>,
}

impl Day {
    fn mtime_ns(&self) -> i64 {
        (self.start_ms + DAY_MS - 1_000) * 1_000_000
    }
}

async fn seed(h: &NativeHarness) -> (Vec<Day>, String, String) {
    let owner = h.host.files().owner();
    // Count back from July 1 at midnight UTC+8 without using the view's date resolver.
    let dates = [(7, 1), (6, 30), (5, 31), (4, 30), (3, 31), (2, 28)]
        .into_iter()
        .flat_map(|(month, last)| (1..=last).rev().map(move |day| (month, day)))
        .take(HISTORY + 1);
    let mut days = Vec::new();
    let mut moved = None;
    let mut works = BTreeSet::new();
    for (offset, (month, day)) in dates.enumerate() {
        let start_ms = JULY_01 - offset as i64 * DAY_MS;
        let mut files = Vec::new();
        let count = if offset == 0 { 1 } else { PER_DAY };
        for slot in 0..count {
            let key = format!("history-{offset}-{slot}");
            let (work, file) = Box::pin(publish_work_media(
                &h.library,
                &owner,
                &h.scratch,
                "beta",
                "history",
                "History",
                &key,
                "Episode",
                &format!("video-{key}"),
                "episode.mp4",
                "video",
                key.as_bytes(),
                start_ms + slot as i64 * 1_000,
            ))
            .await;
            if offset == 0 {
                moved = Some(work.clone());
            }
            assert!(works.insert(work));
            files.push((
                file,
                ItemFile {
                    hash: blake3::hash(key.as_bytes()).to_hex().to_string(),
                    size: key.len() as u64,
                    media_type: "video/mp4".into(),
                },
            ));
        }
        days.push(Day {
            name: format!("2026-{month:02}-{day:02}"),
            start_ms,
            files,
        });
    }
    let authors = h
        .library
        .catalog()
        .lookup(
            Some(AUTHOR_TYPE.into()),
            ExternalId {
                namespace: "beta".into(),
                value: "history".into(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(authors.entries.len(), 1);
    assert_eq!(days.len(), HISTORY + 1);
    eprintln!(
        "native channel seeded days={} works={}",
        days.len(),
        works.len()
    );
    (days, moved.unwrap(), authors.entries[0].item.id.clone())
}

async fn complete_channel(
    h: &NativeHarness,
    snapshot: &DerivedSnapshot<'_>,
    author: &str,
) -> GenerationRootRef {
    let previous = current_binding(&h.catalog, &h.mount_id).await;
    assert_eq!(
        snapshot.input.version.change_head,
        previous.input.version.change_head + 1
    );
    let DerivedRefresh::Partial {
        plan,
        dirty_directories,
        dirty_subtrees,
        root_append: None,
    } = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap()
    else {
        panic!("expected a partial refresh after moving an existing Work");
    };
    assert_eq!(dirty_subtrees.len(), 1);
    let key = dirty_subtrees.first().unwrap();
    let channel: DirectoryKey = decode(key, MAX_DERIVED_KEY_BYTES).unwrap();
    let groups: Vec<_> = channel.groups.iter().map(|g| &g.value).collect();
    assert!(matches!(groups.as_slice(), [
        GroupValue::Branch { id: arm },
        GroupValue::Branch { id: provider },
        GroupValue::Branch { id: kind },
        GroupValue::Item { id }
    ] if arm == "registered" && provider == "beta" && kind == "creators" && id == author));
    // The provider and root are the only listed ancestors of the channel.
    let mut provider = channel;
    provider.node = provider.groups[2].node.clone();
    provider.groups.truncate(2);
    assert_eq!(
        dirty_directories,
        BTreeSet::from([
            plan.root.key.clone(),
            encode(&provider, MAX_DERIVED_KEY_BYTES).unwrap(),
            key.clone(),
        ])
    );
    let candidate = h
        .catalog
        .begin_derived_using(&h.mount_id, &h.request, Some(snapshot))
        .await
        .unwrap();
    Box::pin(h.catalog.complete_derived_using(
        &h.mount_id,
        &candidate.binding,
        &plan,
        Some(DerivedReuse {
            previous: &previous,
            dirty_directories: &dirty_directories,
            dirty_subtrees: &dirty_subtrees,
            root_append: None,
        }),
        Some(snapshot),
    ))
    .await
    .unwrap()
}

async fn rebuild(h: &mut NativeHarness, dirty_channel: Option<&str>) -> DerivedInputVersion {
    let probe = h.namespace.retry_probe.get_or_init(Default::default);
    let start = Instant::now();
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    let next = match dirty_channel {
        Some(author) => Box::pin(complete_channel(h, &snapshot, author)).await,
        None => {
            Box::pin(complete_full_native(
                &h.catalog,
                &h.mount_id,
                &h.request,
                &snapshot,
            ))
            .await
        }
    };
    let install = Instant::now();
    h.root = Box::pin(generation::install_generation(
        &h.catalog,
        next,
        Some(h.root.stamp()),
    ))
    .await;
    let end = Instant::now();
    let build = probe.builds.lock().unwrap().pop().unwrap();
    assert_eq!(build.outcome, DerivedBuildOutcome::Ready);
    assert_eq!(
        build.decision,
        if dirty_channel.is_some() {
            DerivedBuildDecision::Partial
        } else {
            DerivedBuildDecision::Full
        }
    );
    eprintln!(
        "native channel {:?} total_ms={} build_ms={} install_ms={} product_pages={} page_entries={} page_ms={}",
        build.decision,
        (end - start).as_millis(),
        build.elapsed.as_millis(),
        (end - install).as_millis(),
        build.metrics.product_pages,
        build.metrics.page_entries,
        build.metrics.page_time.as_millis()
    );
    snapshot.input
}

async fn children(h: &NativeHarness, parent: &Entry, limit: u32) -> Vec<AttributeSnapshot> {
    let mut after = String::new();
    let mut entries = Vec::new();
    loop {
        let page = h
            .catalog
            .page_native(
                &h.mount_id,
                NativePageRequest {
                    directory: parent.occurrence_id,
                    native_incarnation: parent.native_incarnation,
                    after: &after,
                    limit,
                    has_lease: false,
                },
                |_| Ok(NativeDirectoryAccess::Held(false)),
            )
            .await
            .unwrap()
            .unwrap();
        entries.extend(page.entries);
        if !page.has_more {
            return entries;
        }
        assert_ne!(page.through, after);
        after = page.through;
    }
}

#[derive(Debug, PartialEq, Eq)]
struct FileVersion {
    id: FileId,
    incarnation: u64,
    revision: u64,
    mtime_ns: i64,
}

async fn check_channel(
    h: &NativeHarness,
    days: &[Day],
) -> (BTreeMap<String, FileVersion>, Vec<FileId>) {
    let cas = h.host.files().files();
    let channel = lookup_path(&h.catalog, &h.mount_id, &h.root, CHANNEL).await;
    let attrs = h
        .catalog
        .attributes_native(
            &h.mount_id,
            channel.occurrence_id,
            channel.native_incarnation,
        )
        .await
        .unwrap();
    assert_eq!(attrs.attributes.modify_time_ns, days[0].mtime_ns());
    let actual = children(h, &channel, 128).await;
    assert_eq!(actual.len(), days.len());
    let mut versions = BTreeMap::new();
    let mut order = Vec::new();
    for (directory, day) in actual.into_iter().zip(days) {
        assert_eq!(directory.entry.kind, EntryKind::Directory);
        assert_eq!(directory.entry.name, day.name);
        assert_eq!(directory.attributes.modify_time_ns, day.mtime_ns());
        let mut expected: BTreeMap<_, _> = day
            .files
            .iter()
            .enumerate()
            .map(|(index, file)| {
                let name = if index == 0 {
                    "Episode.mp4".to_owned()
                } else {
                    format!("Episode ({}).mp4", index + 1)
                };
                (name, file)
            })
            .collect();
        // Split the colliding files over multiple native pages as well.
        for child in children(h, &directory.entry, 2).await {
            let file = child.entry;
            let (id, payload) = expected
                .remove(&file.name)
                .expect("unexpected or repeated name");
            assert_eq!(file.kind, EntryKind::File);
            assert_eq!(&file.canonical_item_id, id);
            assert_eq!(file.file.as_ref(), Some(payload));
            // Verify every chunk and the whole hash in the fixture's local CAS.
            cas.ready_path(&payload.hash).await.unwrap();
            assert_eq!(file.content_revision, Some(file.revision));
            assert_eq!(child.attributes.link_count, 1);
            order.push(file.file_id);
            let version = FileVersion {
                id: file.file_id,
                incarnation: file.native_incarnation,
                revision: file.revision,
                mtime_ns: child.attributes.modify_time_ns,
            };
            assert!(versions.insert(file.canonical_item_id, version).is_none());
        }
        assert!(expected.is_empty(), "missing file in {}", day.name);
    }
    (versions, order)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "offline SQLite channel rebuild with 651 published Works and three installed generations"]
async fn native_channel_move_across_pages_preserves_file_versions_and_matches_full() {
    let mut providers = native_providers();
    providers[1].layout = NativeViewLayout::ChannelDateFlat;
    let mut h = Box::pin(NativeHarness::with_providers(providers)).await;
    let (mut days, moved, author) = Box::pin(seed(&h)).await;
    Box::pin(rebuild(&mut h, None)).await;
    let (original, _) = Box::pin(check_channel(&h, &days)).await;

    // Move the only Work on the newest day into the oldest day on the last page.
    let isolated = days.remove(0);
    let target = days.last_mut().unwrap();
    target.files.extend(isolated.files);
    h.library
        .apply(
            id(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(moved),
                key: TimeField::Published.property().into(),
                value: Some(target.start_ms.into()),
            }],
        )
        .await
        .unwrap();
    let input = Box::pin(rebuild(&mut h, Some(&author))).await;
    let channel = lookup_path(&h.catalog, &h.mount_id, &h.root, CHANNEL).await;
    assert!(matches!(
        h.catalog
            .lookup(&h.mount_id, channel.occurrence_id, &isolated.name)
            .await,
        Err(CatalogError::NotFound)
    ));
    let (versions, order) = Box::pin(check_channel(&h, &days)).await;
    assert!(
        versions == original,
        "partial refresh changed a file version"
    );
    let partial = Box::pin(snapshot_tree(
        &h.catalog,
        &h.mount_id,
        h.root.occurrence_id,
        h.compile_floor_ns,
    ))
    .await;

    // A new pin must independently enumerate the same input without subtree reuse.
    assert_eq!(Box::pin(rebuild(&mut h, None)).await, input);
    let (rebuilt, full_order) = Box::pin(check_channel(&h, &days)).await;
    assert!(versions == rebuilt, "file versions diverged from full");
    assert!(order == full_order, "native file order diverged from full");
    let full = Box::pin(snapshot_tree(
        &h.catalog,
        &h.mount_id,
        h.root.occurrence_id,
        h.compile_floor_ns,
    ))
    .await;
    assert!(partial.0 == full.0, "display order diverged from full");
    assert!(partial.1 == full.1, "installed tree diverged from full");
    h.close().await;
}
