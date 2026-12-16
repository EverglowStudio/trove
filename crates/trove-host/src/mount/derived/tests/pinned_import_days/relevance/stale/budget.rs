use super::*;
use retry::CompletedDays;
use std::sync::Weak;

fn cache() -> CompletedDays {
    CompletedDays::new(ItemReadVersion {
        epoch: id(),
        change_head: 1,
    })
}

fn memory(day: u8, count: usize, total_bytes: Option<usize>) -> CachedDirectory {
    let generation = id();
    let version = ViewGeneration {
        epoch: id(),
        change_head: 1,
        plan: "a".repeat(64),
    };
    let directory = DerivedDirectory { key: vec![day] };
    let mut entries = vec![
        DerivedEntry {
            identity: Vec::new(),
            name: "file".into(),
            target: DerivedTarget::Directory(directory.clone()),
            mtime_ns: None,
        };
        count
    ];
    if let Some(total) = total_bytes {
        // Use the normal memory accounting, including the directory overhead.
        let extra = total - cached_directory_bytes(&generation, &version, &directory, &entries);
        for (i, entry) in entries.iter_mut().enumerate() {
            entry
                .identity
                .resize(extra / count + usize::from(i < extra % count), day);
        }
    }
    CachedDirectory::new(generation, version, directory, Arc::new(entries))
}

fn insert(days: &mut CompletedDays, row: CachedDirectory) -> Weak<dyn Send + Sync> {
    let weak = match &row.entries {
        CachedEntries::Memory(entries) => Arc::downgrade(entries) as Weak<dyn Send + Sync>,
        CachedEntries::Spilled(file) => Arc::downgrade(file) as Weak<dyn Send + Sync>,
    };
    days.insert(row);
    weak
}

#[test]
fn largest_day_survives_the_shared_entry_limit() {
    let mut days = cache();
    let smaller = insert(&mut days, memory(1, 23_885, None));
    let largest = insert(&mut days, memory(2, 41_651, None));
    assert!(smaller.upgrade().is_some() && largest.upgrade().is_some());
    assert!(
        insert(&mut days, memory(3, 65_537, None))
            .upgrade()
            .is_none()
    );
    // A competing day one entry over the remaining budget cannot displace
    // the largest day or disturb the exact fit.
    let replacement = insert(&mut days, memory(4, 23_886, None));
    assert!(replacement.upgrade().is_none());
    assert!(smaller.upgrade().is_some() && largest.upgrade().is_some());
    let larger = insert(&mut days, memory(5, 41_652, None));
    assert!(smaller.upgrade().is_none() && largest.upgrade().is_none());
    assert!(larger.upgrade().is_some());
    drop(days);
    assert!(larger.upgrade().is_none());
}

#[test]
fn memory_and_anonymous_spill_share_one_byte_limit() {
    assert_eq!(MAX_PENDING_PAGE_BYTES, 64 * 1024 * 1024);
    for excess in [0, 1] {
        let row = memory(1, 129, None);
        let CachedEntries::Memory(entries) = row.entries else {
            unreachable!()
        };
        let file = Arc::new(SpilledDirectory::from_entries(&entries).unwrap());
        let stored = file.stored_bytes as usize;
        assert!(stored > 0);
        let spill = CachedDirectory::spilled(row.generation_id, row.version, row.directory, file);
        let bytes = MAX_PENDING_PAGE_BYTES - stored - spill.bytes + excess;
        let mut days = cache();
        let spilled = insert(&mut days, spill);
        assert!(spilled.upgrade().is_some());
        let large = insert(&mut days, memory(2, 41_651, Some(bytes)));
        assert!(large.upgrade().is_some());
        assert_eq!(spilled.upgrade().is_some(), excess == 0);
        drop(days);
        assert!(large.upgrade().is_none() && spilled.upgrade().is_none());
    }
}

#[test]
fn equal_days_keep_the_first_result_and_bound_the_directory_count() {
    let mut days = cache();
    let retained: Vec<_> = (1..=16)
        .map(|day| insert(&mut days, memory(day, 129, None)))
        .collect();
    assert!(insert(&mut days, memory(1, 130, None)).upgrade().is_none());
    assert!(insert(&mut days, memory(17, 129, None)).upgrade().is_none());
    assert!(retained.iter().all(|day| day.upgrade().is_some()));
    let larger = insert(&mut days, memory(18, 130, None));
    assert!(larger.upgrade().is_some());
    assert!(retained[..15].iter().all(|day| day.upgrade().is_some()));
    assert!(retained[15].upgrade().is_none());
    drop(days);
    assert!(retained.iter().all(|day| day.upgrade().is_none()));
    assert!(larger.upgrade().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_larger_day_on_the_next_pin_evicts_only_one_proven_day() {
    let f = DateFixture::new().await;
    let mount = &f.config.mount_id;
    let previous = current(&f.catalog, mount).await;
    let mut pins = f.namespace.refresh_pins(&previous.plan, &f.space).unwrap();
    let probe = f.namespace.retry_probe.get_or_init(Default::default);
    probe.resume.notify_one();
    let dates = (0..16).map(|i| JULY_02 + i * DAY_MS);
    f.library
        .apply(id(), None, flat_members(&f.old_file, dates))
        .await
        .unwrap();
    for last in [17, 18] {
        if last == 18 {
            let added = [JULY_02 + 16 * DAY_MS; 2];
            f.library
                .apply(id(), None, flat_members(&f.old_file, added))
                .await
                .unwrap();
        }
        let snapshot = pins.pin().await.unwrap().unwrap();
        let dates = (2..=last).collect::<Vec<_>>();
        let DerivedRefresh::Partial {
            plan,
            dirty_directories,
            ..
        } = partial_plan(&snapshot, &previous, &dates, &[], true).await
        else {
            unreachable!()
        };
        let candidate = f
            .catalog
            .begin_derived_using(mount, &f.request, Some(&snapshot))
            .await
            .unwrap();
        let binding = DerivedBinding {
            plan,
            ..candidate.binding
        };
        let mut days = BTreeMap::new();
        for key in dirty_directories {
            let directory: DirectoryKey = decode(&key, MAX_DERIVED_KEY_BYTES).unwrap();
            if let Some(group) = directory.groups.first()
                && let GroupValue::Date {
                    key: DateGroupKey::Day { day, .. },
                } = group.value
            {
                days.insert(day, DerivedDirectory { key });
            }
        }
        // Page the new, larger day first on the retry. The last equal-sized
        // day from the first pin loses its slot and must be read again.
        for day in (18..=last).chain(2..=17) {
            let first = snapshot
                .reader
                .page(&binding, &days[&day], "", 1)
                .await
                .unwrap();
            assert!(first.has_more);
            let rest = snapshot
                .reader
                .page(&binding, &days[&day], &first.through, MAX_PAGE)
                .await
                .unwrap();
            assert!(!rest.has_more);
            assert_eq!(rest.entries.len(), if day == 18 { 2 } else { 1 });
        }
        drop(snapshot);
        f.catalog
            .release_derived(mount, &binding.generation_id)
            .await
            .unwrap();
    }
    let materialized = probe.materialized.lock().unwrap().clone();
    let expected: Vec<_> = (2..=17)
        .chain([18, 17])
        .map(|day| DateGroupKey::Day {
            year: 2026,
            month: 7,
            day,
        })
        .collect();
    assert_eq!(materialized, expected);
    assert_eq!(probe.day_reads.load(Ordering::Relaxed), 18);
    let completed = probe.completed.lock().unwrap().clone();
    assert_eq!(completed.len(), 32);
    assert!(completed[15].upgrade().is_none());
    assert!(completed[..15].iter().all(|weak| weak.upgrade().is_some()));
    assert!(completed[16].upgrade().is_some());
    drop(pins);
    assert!(completed.iter().all(|weak| weak.upgrade().is_none()));
    assert_eq!(current(&f.catalog, mount).await, previous);
    f.close().await;
}
