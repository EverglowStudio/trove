use super::*;
use std::{collections::BTreeMap, ops::Range, sync::Weak};
use trove_core::library::ItemFilter;

#[tokio::test]
async fn oversized_directory_reuses_its_materialization_across_pages() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("paging.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::local(owner.clone(), "directory-paging");
    library.catalog().initialize().await.unwrap();
    let mutations: Vec<_> = (0..=MAX_CACHED_ENTRIES)
        .map(|index| ItemMutation::Create {
            temp_id: title(index),
            title: title(index),
            kind: ItemContentKind::File,
            types: vec![presets::FILE_RELATION.into()],
            properties: Default::default(),
            file: Some(ItemFile {
                hash: format!("{index:064x}"),
                size: 1,
                media_type: "application/octet-stream".into(),
            }),
        })
        .collect();
    let mut ids = BTreeMap::new();
    for chunk in mutations.chunks(64) {
        ids.extend(
            library
                .apply(uuid::Uuid::now_v7().to_string(), None, chunk.to_vec())
                .await
                .unwrap()
                .created_items,
        );
    }
    let namespace = Namespace::new(owner.clone());
    let files = ItemPredicate::from(ItemFilter {
        types: vec![presets::FILE_RELATION.into()],
        properties: Vec::new(),
    });
    let ordinary = binding(
        &library,
        &namespace,
        ItemPredicate::And {
            predicates: vec![
                files.clone(),
                ItemPredicate::Not {
                    predicate: Box::new(ItemPredicate::Title {
                        value: title(MAX_CACHED_ENTRIES),
                        prefix: false,
                    }),
                },
            ],
        },
    )
    .await;
    let oversized = binding(&library, &namespace, files).await;

    let ordinary_first = namespace
        .page(&ordinary, &ordinary.plan.root, "", 128)
        .await
        .unwrap();
    assert_names(&ordinary_first, 0..128);
    let ordinary_entries = cached_entries(&namespace, &ordinary).unwrap();

    let root = &oversized.plan.root;
    let first = namespace.page(&oversized, root, "", 128).await.unwrap();
    assert_names(&first, 0..128);
    assert!(first.has_more && !first.through.is_empty());
    let first_entries = cached_entries(&namespace, &oversized);
    let second = namespace
        .page(&oversized, root, &first.through, 128)
        .await
        .unwrap();
    assert_names(&second, 128..256);
    assert!(second.has_more && !second.through.is_empty());
    let first_entries = first_entries.expect("oversized directory retained for continuation");
    assert!(first_entries.ptr_eq(&cached_entries(&namespace, &oversized).unwrap()));

    assert!(ordinary_entries.ptr_eq(&cached_entries(&namespace, &ordinary).unwrap()));
    let ordinary_last = namespace
        .page(&ordinary, &ordinary.plan.root, &ordinary_first.through, 128)
        .await
        .unwrap();
    assert_names(&ordinary_last, 128..256);
    assert!(!ordinary_last.has_more && ordinary_last.through.is_empty());
    assert!(ordinary_entries.upgrade().is_none());

    let last = namespace
        .page(&oversized, root, &second.through, 128)
        .await
        .unwrap();
    assert_names(&last, 256..257);
    assert!(!last.has_more && last.through.is_empty());
    assert!(first_entries.upgrade().is_none());

    namespace.page(&oversized, root, "", 128).await.unwrap();
    let previous = cached_entries(&namespace, &oversized).unwrap();
    let replacement = DerivedBinding {
        generation_id: uuid::Uuid::now_v7().to_string(),
        ..oversized.clone()
    };
    let replacement_first = namespace.page(&replacement, root, "", 128).await.unwrap();
    let replacement_entries = cached_entries(&namespace, &replacement).unwrap();
    assert!(previous.upgrade().is_none());

    library
        .apply(
            "invalidate-paging".into(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(ids[&title(0)].clone()),
                title: "changed".into(),
            }],
        )
        .await
        .unwrap();
    assert!(matches!(
        namespace
            .page(&replacement, root, &replacement_first.through, 128)
            .await,
        Err(CatalogError::StaleDirectory)
    ));
    assert!(replacement_entries.upgrade().is_none());
    drop(namespace);
    drop(library);
    owner.close().await.unwrap();
}

async fn binding(
    library: &Library,
    namespace: &Namespace,
    predicate: ItemPredicate,
) -> DerivedBinding {
    binding_with_open(library, namespace, predicate, MemberOpen::File).await
}

async fn binding_with_open(
    library: &Library,
    namespace: &Namespace,
    predicate: ItemPredicate,
    open: MemberOpen,
) -> DerivedBinding {
    let query = QueryRef {
        id: "paging-files".into(),
        version: 1,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: query.clone(),
        scope: ItemQueryScope::All,
        predicate: predicate.into(),
        result_unit: ResultUnit::Artifact,
    }])
    .unwrap();
    let mut definition = presets::native();
    if matches!(&open, MemberOpen::Directory { .. }) {
        // A foreground identity makes this small synthetic tree eligible for pinning.
        definition.identity.id = "paging:rated".into();
    }
    definition.query = query;
    definition.unit = DateUnitSelector::Identity;
    definition.order = vec![ItemQueryOrder::Title {
        direction: ItemSortDirection::Asc,
    }];
    definition.tree = Node {
        id: "files".into(),
        operation: Operation::Members {
            name: NameTemplate {
                tokens: vec![NameToken::Title],
                separator: " ".into(),
            },
            open,
        },
    };
    let views = Views::new(library, registry, vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let saved = mount_plan(&plan, &plan.root).unwrap();
    let input = DerivedInputVersion {
        space: library.space(),
        version: (&library.state().await.unwrap()).into(),
    };
    let plan = namespace.prepare(&saved, &input).await.unwrap();
    DerivedBinding {
        generation_id: uuid::Uuid::now_v7().to_string(),
        input,
        plan,
    }
}

#[tokio::test]
async fn pinned_pages_decode_only_one_exact_plan_per_generation_and_reader() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("pinned.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::local(owner.clone(), "pinned-pages");
    library.catalog().initialize().await.unwrap();
    let files = (0..2)
        .map(|index| ItemMutation::Create {
            temp_id: title(index),
            title: title(index),
            kind: ItemContentKind::File,
            types: vec![presets::FILE_RELATION.into()],
            properties: Default::default(),
            file: Some(ItemFile {
                hash: format!("{:064x}", index + 1),
                size: 1,
                media_type: "application/octet-stream".into(),
            }),
        })
        .collect();
    let ids = library.apply("seed".into(), None, files).await.unwrap();
    let namespace = Namespace::new(owner.clone());
    let bound = binding_with_open(
        &library,
        &namespace,
        ItemPredicate::Ids {
            ids: ids.created_items.into_values().collect(),
        },
        MemberOpen::Directory {
            next: Box::new(Node {
                id: "leaf".into(),
                operation: Operation::Members {
                    name: NameTemplate {
                        tokens: vec![NameToken::Title],
                        separator: " ".into(),
                    },
                    open: MemberOpen::File,
                },
            }),
        },
    )
    .await;
    let pin = namespace
        .pin(&bound.plan, &bound.input.space)
        .await
        .unwrap()
        .unwrap();
    let reader = &pin.reader;
    let root = &bound.plan.root;
    let decodes = || namespace.pinned_page_decodes.load(Ordering::Relaxed);
    let first = reader.page(&bound, root, "", 1).await.unwrap();
    assert_names(&first, 0..1);
    assert!(first.has_more);
    let DerivedTarget::Directory(child) = &first.entries[0].target else {
        panic!("expected a directory")
    };
    let leaf = reader.page(&bound, child, "", 1).await.unwrap();
    assert_names(&leaf, 0..1);
    let second = reader.page(&bound, root, &first.through, 1).await.unwrap();
    assert_names(&second, 1..2);
    assert!(!second.has_more);
    let again = reader.page(&bound, child, "", 1).await.unwrap();
    assert_names(&again, 0..1);
    assert_eq!(namespace.materialization_count(), 3);
    assert_eq!(decodes(), 1);

    let mut bytes = bound.clone();
    let mut stored = decode_stored_plan(&bound.plan).unwrap();
    stored.view_item_id = Some("invalid".into());
    bytes.plan.bytes = encode(&stored, MAX_DERIVED_PLAN_BYTES).unwrap();
    let mut format = bound.clone();
    format.plan.format += 1;
    let mut root_key = bound.clone();
    root_key.plan.root.key[0] = b'!';
    let mut digest = bound.clone();
    digest.plan.digest = "a".repeat(64);
    for bad in [bytes, format, root_key, digest] {
        let expected = decode_plan(&bad.plan).err().expect("invalid plan");
        let before = decodes();
        for _ in 0..2 {
            let error = reader
                .page(&bad, root, "", 1)
                .await
                .err()
                .expect("rejected");
            assert_eq!(
                std::mem::discriminant(&error),
                std::mem::discriminant(&expected)
            );
        }
        assert_names(&reader.page(&bound, child, "", 1).await.unwrap(), 0..1);
        assert_eq!(decodes(), before + 2);
    }
    assert!(matches!(
        reader.page(&bound, child, &first.through, 1).await,
        Err(CatalogError::Invalid)
    ));
    let mut invalid = bound.clone();
    invalid.generation_id.clear();
    invalid.plan.format += 1;
    let before = decodes();
    assert!(matches!(
        reader.page(&invalid, root, "", 1).await,
        Err(CatalogError::Invalid)
    ));
    assert_eq!(decodes(), before);

    let mut space = bound.clone();
    space.input.space.workspace_id = "other-space".into();
    let mut version = bound.clone();
    version.input.version.change_head += 1;
    for _ in 0..2 {
        assert!(matches!(
            reader.page(&space, root, "", 2).await,
            Err(CatalogError::StaleDirectory)
        ));
        assert!(matches!(
            reader.page(&version, child, &first.through, 1).await,
            Err(CatalogError::Invalid)
        ));
        reader.page(&bound, child, "", 1).await.unwrap();
    }
    assert_eq!(decodes(), before + 4);

    let mut next = bound.clone();
    next.generation_id = uuid::Uuid::now_v7().to_string();
    let before = decodes();
    reader.page(&next, root, "", 2).await.unwrap();
    reader.page(&bound, root, "", 2).await.unwrap();
    assert_eq!(decodes(), before + 2);
    drop(pin);
    let fresh = namespace
        .pin(&bound.plan, &bound.input.space)
        .await
        .unwrap()
        .unwrap();
    fresh.reader.page(&bound, root, "", 2).await.unwrap();
    assert_eq!(decodes(), before + 3);
    drop(fresh);
    drop(namespace);
    drop(library);
    owner.close().await.unwrap();
}

fn cached_entries(
    namespace: &Namespace,
    binding: &DerivedBinding,
) -> Option<Weak<Vec<DerivedEntry>>> {
    namespace
        .pending_pages
        .lock()
        .unwrap()
        .iter()
        .find(|row| {
            row.generation_id == binding.generation_id && row.directory == binding.plan.root
        })
        .and_then(|row| match &row.entries {
            CachedEntries::Memory(entries) => Some(Arc::downgrade(entries)),
            CachedEntries::Spilled(_) => None,
        })
}

fn cached_spilled(
    namespace: &Namespace,
    binding: &DerivedBinding,
) -> Option<Weak<SpilledDirectory>> {
    namespace
        .pending_pages
        .lock()
        .unwrap()
        .iter()
        .find(|row| {
            row.generation_id == binding.generation_id && row.directory == binding.plan.root
        })
        .and_then(|row| match &row.entries {
            CachedEntries::Spilled(spilled) => Some(Arc::downgrade(spilled)),
            CachedEntries::Memory(_) => None,
        })
}

fn title(index: usize) -> String {
    format!("file {index:03}")
}

fn assert_names(page: &DerivedPage, range: Range<usize>) {
    assert_eq!(
        page.entries
            .iter()
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>(),
        range.map(title).collect::<Vec<_>>(),
    );
}

fn synthetic_cached_directory(tag: &str, count: usize, name_len: usize) -> CachedDirectory {
    let entries: Vec<DerivedEntry> = (0..count)
        .map(|index| DerivedEntry {
            identity: format!("{tag}-id-{index:04}").into_bytes(),
            name: format!("{tag}-{index:04}-{}", "x".repeat(name_len)),
            target: DerivedTarget::Directory(DerivedDirectory {
                key: format!("{tag}-key-{index:04}").into_bytes(),
            }),
            mtime_ns: None,
        })
        .collect();
    CachedDirectory::new(
        uuid::Uuid::now_v7().to_string(),
        ViewGeneration {
            epoch: "epoch-1".into(),
            change_head: 1,
            plan: "a".repeat(64),
        },
        DerivedDirectory {
            key: format!("dir-{tag}").into_bytes(),
        },
        Arc::new(entries),
    )
}

#[test]
fn pending_pages_enforces_byte_budget_with_fifo_eviction_and_oversized_cap() {
    assert_eq!(MAX_PENDING_PAGE_BYTES, 64 * 1024 * 1024);

    let first = synthetic_cached_directory("first", 4, 32);
    let second = synthetic_cached_directory("second", 4, 32);
    let third = synthetic_cached_directory("third", 4, 32);
    let max_bytes = first.bytes + second.bytes + 64;

    let mut cache = PendingPages::with_limits(16, 256, max_bytes);
    cache.insert(first).unwrap();
    cache.insert(second).unwrap();
    assert_eq!(cache.ordinary.len(), 2);
    assert!(cache.total_bytes() <= max_bytes);

    // Inserting a third ordinary directory exceeds max_bytes -> evicts oldest FIFO.
    cache.insert(third).unwrap();
    assert_eq!(cache.ordinary.len(), 2);
    assert!(cache.total_bytes() <= max_bytes);
    let retained_keys: Vec<_> = cache
        .ordinary
        .iter()
        .map(|row| row.directory.key.clone())
        .collect();
    assert_eq!(
        retained_keys,
        vec![b"dir-second".to_vec(), b"dir-third".to_vec()]
    );

    // An oversized directory (> max_entries, <= max_bytes) evicts enough ordinary
    // slots so total bytes across ordinary + oversized stays within max_bytes.
    let mut small_limit_cache = PendingPages::with_limits(16, 2, max_bytes);
    let o1 = synthetic_cached_directory("o1", 2, 16);
    let o2 = synthetic_cached_directory("o2", 2, 16);
    let oversized = synthetic_cached_directory("big", 5, 32);
    assert!(oversized.bytes <= max_bytes);
    small_limit_cache.insert(o1).unwrap();
    small_limit_cache.insert(o2).unwrap();
    small_limit_cache.insert(oversized).unwrap();
    assert!(small_limit_cache.oversized.is_some());
    assert!(small_limit_cache.total_bytes() <= max_bytes);

    // A single directory larger than max_bytes spills to an anonymous tempfile so
    // it remains resumable while keeping in-memory bytes strictly bounded.
    let huge = synthetic_cached_directory("huge", 32, 128);
    assert!(huge.bytes > max_bytes);
    small_limit_cache.insert(huge).unwrap();
    assert!(small_limit_cache.total_bytes() <= max_bytes);
    let spilled_row = small_limit_cache
        .iter()
        .find(|row| row.directory.key == b"dir-huge")
        .expect("oversized directory must be retained as a spilled handle");
    let CachedEntries::Spilled(spilled) = &spilled_row.entries else {
        panic!("expected spilled entries for directory exceeding max_bytes");
    };
    assert_eq!(spilled.len, 32);
    let head = spilled.read_range(0, 4).unwrap();
    let tail = spilled.read_range(28, 32).unwrap();
    let mid = spilled.read_range(10, 14).unwrap();
    assert_eq!(head.len(), 4);
    assert!(head[0].name.starts_with("huge-0000-"));
    assert!(tail[3].name.starts_with("huge-0031-"));
    assert!(mid[0].name.starts_with("huge-0010-"));
}

#[tokio::test]
async fn wide_directory_exceeding_byte_budget_spills_and_materializes_exactly_once() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("budget.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::local(owner.clone(), "byte-budget-paging");
    library.catalog().initialize().await.unwrap();
    let count = 300usize;
    let mutations: Vec<_> = (0..count)
        .map(|index| ItemMutation::Create {
            temp_id: title(index),
            title: title(index),
            kind: ItemContentKind::File,
            types: vec![presets::FILE_RELATION.into()],
            properties: Default::default(),
            file: Some(ItemFile {
                hash: format!("{index:064x}"),
                size: 1,
                media_type: "application/octet-stream".into(),
            }),
        })
        .collect();
    let mut ids = BTreeMap::new();
    for chunk in mutations.chunks(64) {
        ids.extend(
            library
                .apply(uuid::Uuid::now_v7().to_string(), None, chunk.to_vec())
                .await
                .unwrap()
                .created_items,
        );
    }
    let namespace = Namespace::new(owner.clone());
    // Set an explicit tiny byte budget far smaller than the ~40 KiB in-memory
    // materialization of 300 entries, forcing a spill to an anonymous tempfile.
    let byte_budget = 1024;
    *namespace.pending_pages.lock().unwrap() = PendingPages::with_limits(16, 256, byte_budget);
    let files = ItemPredicate::from(ItemFilter {
        types: vec![presets::FILE_RELATION.into()],
        properties: Vec::new(),
    });
    let bound = binding(&library, &namespace, files).await;
    assert_eq!(namespace.materialization_count(), 0);

    let mut after = String::new();
    let mut collected = Vec::new();
    let mut pages = 0;
    let mut first_cursor = String::new();
    let mut spilled_handle: Option<Weak<SpilledDirectory>> = None;
    loop {
        let page = namespace
            .page(&bound, &bound.plan.root, &after, 64)
            .await
            .unwrap();
        assert_eq!(
            namespace.materialization_count(),
            1,
            "oversized spilled directory must materialize exactly once across all pages"
        );
        assert!(
            namespace.pending_pages.lock().unwrap().total_bytes() <= byte_budget,
            "in-memory pending pages must stay within byte budget while spilled"
        );
        if pages == 0 {
            first_cursor = page.through.clone();
            let weak = cached_spilled(&namespace, &bound)
                .expect("first page must retain a spilled directory handle");
            assert!(cached_entries(&namespace, &bound).is_none());
            spilled_handle = Some(weak);
        } else if page.has_more {
            let current_weak = cached_spilled(&namespace, &bound)
                .expect("continuation page must reuse the spilled directory handle");
            assert!(spilled_handle.as_ref().unwrap().ptr_eq(&current_weak));
        }
        collected.extend(page.entries.into_iter().map(|entry| entry.name));
        pages += 1;
        if pages == 3 {
            // Re-reading an earlier cursor mid-enumeration seeks within the same
            // spill file without triggering rematerialization.
            let replay = namespace
                .page(&bound, &bound.plan.root, &first_cursor, 64)
                .await
                .unwrap();
            assert_names(&replay, 64..128);
            assert_eq!(namespace.materialization_count(), 1);
        }
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    assert_eq!(pages, 5);
    assert_eq!(collected, (0..count).map(title).collect::<Vec<_>>());
    assert_eq!(namespace.materialization_count(), 1);
    assert!(
        spilled_handle.unwrap().upgrade().is_none(),
        "completing the final page must drop the spilled handle and release its fd"
    );
    assert_eq!(namespace.pending_pages.lock().unwrap().total_bytes(), 0);

    // Invalidating the generation mid-enumeration drops the spilled handle cleanly.
    let restarted = namespace
        .page(&bound, &bound.plan.root, "", 64)
        .await
        .unwrap();
    assert_eq!(namespace.materialization_count(), 2);
    let stale_handle =
        cached_spilled(&namespace, &bound).expect("restarted enumeration must spill");
    library
        .apply(
            "invalidate-spilled-paging".into(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(ids[&title(0)].clone()),
                title: "changed".into(),
            }],
        )
        .await
        .unwrap();
    assert!(matches!(
        namespace
            .page(&bound, &bound.plan.root, &restarted.through, 64)
            .await,
        Err(CatalogError::StaleDirectory)
    ));
    assert_eq!(namespace.materialization_count(), 2);
    assert!(
        stale_handle.upgrade().is_none(),
        "stale directory error must drop the spilled handle and release its fd"
    );
    assert_eq!(namespace.pending_pages.lock().unwrap().total_bytes(), 0);

    drop(namespace);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn bounded_streaming_spill_preserves_late_page_global_naming_parity() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("spill-parity.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::local(owner.clone(), "spill-parity");
    library.catalog().initialize().await.unwrap();

    // Seed >256 colliding & non-colliding File items where duplicate titles
    // span early and late backend pages.
    let mut mutations = Vec::new();
    for i in 0..3usize {
        mutations.push(ItemMutation::Create {
            temp_id: format!("early-dup-{i}"),
            title: "shared.jpg".into(),
            kind: ItemContentKind::File,
            types: vec![presets::FILE_RELATION.into()],
            properties: Default::default(),
            file: Some(ItemFile {
                hash: format!("{:064x}", 1_000 + i),
                size: 10,
                media_type: "image/jpeg".into(),
            }),
        });
    }
    for i in 0..220usize {
        mutations.push(ItemMutation::Create {
            temp_id: format!("pad-{i:04}"),
            title: format!("padding-{i:04}-entry.jpg"),
            kind: ItemContentKind::File,
            types: vec![presets::FILE_RELATION.into()],
            properties: Default::default(),
            file: Some(ItemFile {
                hash: format!("{:064x}", 2_000 + i),
                size: 10,
                media_type: "image/jpeg".into(),
            }),
        });
    }
    // Late-page entries colliding with early-page `shared.jpg`!
    for i in 0..3usize {
        mutations.push(ItemMutation::Create {
            temp_id: format!("late-dup-{i}"),
            title: "shared.jpg".into(),
            kind: ItemContentKind::File,
            types: vec![presets::FILE_RELATION.into()],
            properties: Default::default(),
            file: Some(ItemFile {
                hash: format!("{:064x}", 3_000 + i),
                size: 10,
                media_type: "image/jpeg".into(),
            }),
        });
    }
    for chunk in mutations.chunks(64) {
        library
            .apply(uuid::Uuid::now_v7().to_string(), None, chunk.to_vec())
            .await
            .unwrap();
    }

    let files_pred = ItemPredicate::from(ItemFilter {
        types: vec![presets::FILE_RELATION.into()],
        properties: Vec::new(),
    });

    // Reference unspilled enumeration (64 MiB default budget).
    let reference_ns = Namespace::new(owner.clone());
    let ref_bound = binding(&library, &reference_ns, files_pred.clone()).await;
    let mut expected = Vec::new();
    let mut after = String::new();
    loop {
        let page = reference_ns
            .page(&ref_bound, &ref_bound.plan.root, &after, 64)
            .await
            .unwrap();
        expected.extend(page.entries.into_iter().map(|e| e.name));
        if !page.has_more {
            break;
        }
        after = page.through;
    }

    // Tight 2 KiB budget forcing `trove-core::Views::materialize_directory_bounded`
    // AND `PendingPages` to spill both Phase 1 entries and external sort runs.
    let spilled_ns = Namespace::new(owner.clone());
    *spilled_ns.pending_pages.lock().unwrap() = PendingPages::with_limits(16, 256, 2048);
    let spill_bound = binding(&library, &spilled_ns, files_pred).await;
    let mut actual = Vec::new();
    let mut after = String::new();
    loop {
        let page = spilled_ns
            .page(&spill_bound, &spill_bound.plan.root, &after, 64)
            .await
            .unwrap();
        assert_eq!(spilled_ns.materialization_count(), 1);
        actual.extend(page.entries.into_iter().map(|e| e.name));
        if !page.has_more {
            break;
        }
        after = page.through;
    }

    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 226);
    assert!(
        actual.iter().filter(|n| n.starts_with("shared")).count() == 6,
        "all 6 colliding shared.jpg entries must be disambiguated deterministically"
    );

    drop(spilled_ns);
    drop(reference_ns);
    drop(library);
    owner.close().await.unwrap();
}
