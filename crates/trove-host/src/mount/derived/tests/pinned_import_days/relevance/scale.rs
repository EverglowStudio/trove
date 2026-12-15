use super::*;
use std::time::{Duration, Instant};
use weft_mount_catalog::MAX_PAGE;

#[derive(Default)]
struct PageStats {
    pages: usize,
    entries: usize,
    first: Duration,
    continuations: Duration,
}

// Time the catalog's actual product reads. A second walk would hit a different
// cache state and include directories reused by the partial generation.
struct TimedPages<'a> {
    reader: &'a dyn DerivedNamespace,
    stats: &'a Mutex<PageStats>,
}

impl DerivedNamespace for TimedPages<'_> {
    fn prepare<'a>(
        &'a self,
        plan: &'a DerivedPlan,
        input: &'a DerivedInputVersion,
    ) -> DerivedFuture<'a, DerivedPlan> {
        self.reader.prepare(plan, input)
    }

    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            let start = Instant::now();
            let page = self.reader.page(binding, directory, after, limit).await?;
            let elapsed = start.elapsed();
            let mut stats = self.stats.lock().unwrap();
            stats.pages += 1;
            stats.entries += page.entries.len();
            if after.is_empty() {
                stats.first += elapsed;
            } else {
                stats.continuations += elapsed;
            }
            Ok(page)
        })
    }
}

async fn measure_flat_videos(total: usize, days: usize) {
    let floor = now_ns();
    // Only the ten-thousand-video case needs extra room for three generations.
    let entry_limit = (total == 10_000).then_some(40_000);
    let f = DateFixture::with_entry_limit(daily_definition(), entry_limit).await;
    let mount = &f.config.mount_id;
    let catalog = &f.catalog;
    let owner = f.host.files().owner();
    let input = f.directory.path().join("publication");
    let hot = total.div_ceil(days);
    for i in 0..total {
        let name = format!("video-{i:05}.mp4");
        let day = JULY_02 + (i % days) as i64 * DAY_MS;
        publish(&f.library, &owner, &input, &name, name.as_bytes(), day).await;
    }
    let baseline = {
        let snapshot = f.pin().await;
        let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
        generation::install_generation(catalog, full.unwrap(), Some(f.root.stamp())).await
    };
    let before = all_files(catalog, mount, baseline.occurrence_id).await;
    assert_eq!(before.len(), total + 1); // Includes the fixture's July 1 control.
    assert_eq!(
        before
            .keys()
            .filter(|p| p.starts_with("2026-07-02/fixture. "))
            .count(),
        hot
    );
    let previous = current(catalog, mount).await;
    publish(&f.library, &owner, &input, "added.mp4", b"added", JULY_02).await;

    let stats = Mutex::new(PageStats::default());
    let before_reads = f.namespace.materialization_count();
    let start = Instant::now();
    let snapshot = f.pin().await;
    let refresh = partial_plan(&snapshot, &previous, &[2], &[], true).await;
    let planned = start.elapsed();
    let (_, result) = {
        let measured = DerivedSnapshot {
            input: snapshot.input.clone(),
            reader: Box::new(TimedPages {
                reader: snapshot.reader.as_ref(),
                stats: &stats,
            }),
        };
        complete(catalog, mount, &f.request, &measured, &previous, &refresh).await
    };
    let partial =
        generation::install_generation(catalog, result.unwrap(), Some(baseline.stamp())).await;
    let elapsed = start.elapsed();
    let materializations = f.namespace.materialization_count() - before_reads;
    let stats = stats.into_inner().unwrap();
    eprintln!(
        "date-type old={total} days={days} hot={hot} added=1 partial_s={:.6} pin_plan_s={:.6} \
         pages={} entries={} materializations={materializations} page_s={:.6} first_s={:.6} continuation_s={:.6}",
        elapsed.as_secs_f64(),
        planned.as_secs_f64(),
        stats.pages,
        stats.entries,
        (stats.first + stats.continuations).as_secs_f64(),
        stats.first.as_secs_f64(),
        stats.continuations.as_secs_f64()
    );
    // The calendar is merged and the fixed "other" directory is reused.
    assert_eq!(stats.entries, hot + 2);
    assert_eq!(stats.pages, stats.entries.div_ceil(MAX_PAGE as usize));
    assert_eq!(
        materializations, 1,
        "the day must be materialized only once"
    );
    let actual = snapshot_tree(catalog, mount, partial.occurrence_id, floor).await;
    assert_eq!(
        actual.1.values().filter(|e| e.file.is_some()).count(),
        total + 2
    );
    assert!(actual.1["2026-07-02"].semantic_mtime_ns.is_some());
    assert!(actual.1["2026-07-02/fixture. added.mp4"].file.is_some());
    for (path, file) in before {
        assert_eq!(actual.1[&path].file.as_ref(), Some(&file));
    }
    let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
    let rebuilt =
        generation::install_generation(catalog, full.unwrap(), Some(partial.stamp())).await;
    assert_eq!(
        actual,
        snapshot_tree(catalog, mount, rebuilt.occurrence_id, floor).await
    );
    drop(snapshot);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "offline date refresh measurement"]
async fn flat_videos_128() {
    Box::pin(measure_flat_videos(128, 1)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "offline date refresh measurement"]
async fn flat_videos_512() {
    Box::pin(measure_flat_videos(512, 1)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "offline date refresh control"]
async fn flat_videos_512_across_16_days() {
    Box::pin(measure_flat_videos(512, 16)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "offline date refresh measurement with ten thousand videos"]
async fn flat_videos_10000() {
    Box::pin(measure_flat_videos(10_000, 1)).await;
}
