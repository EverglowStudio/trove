//! Measure the real public page, property hydration and selection-count APIs.
use super::{
    Failure, Result, digest, elapsed_ns,
    metadata::{self, RATING},
};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Instant,
};
use trove_core::library::{
    Library,
    catalog::{WORK_TYPE, facts::MEDIA_KIND},
};
use weft_core::{client::Client, items::*, service::Owner};

#[derive(Clone, Copy, Serialize)]
pub struct Options {
    pub seed: u64,
    pub page_size: u32,
    pub samples: u32,
    pub warmup: u32,
}
pub fn specification(seed: u64) -> ItemQuery {
    ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemFilter {
            types: vec![WORK_TYPE.into()],
            properties: vec![
                ItemPropertyFilter {
                    path: vec![RATING.into()],
                    operator: ItemPropertyOperator::Gte,
                    value: ItemScalar::Integer(60),
                },
                ItemPropertyFilter {
                    path: vec![MEDIA_KIND.into()],
                    operator: ItemPropertyOperator::Eq,
                    value: ItemScalar::String("video".into()),
                },
            ],
        }
        .into(),
        order: vec![ItemQueryOrder::Shuffle { seed }],
    }
}

struct Point {
    before: String,
    ids: Vec<String>,
    through: String,
    has_more: bool,
}
#[derive(Serialize)]
pub struct Series {
    pub raw_ns: Vec<u64>,
    pub p50_ns: Option<u64>,
    pub p95_ns: Option<u64>,
}
impl Series {
    fn from_raw(raw_ns: Vec<u64>) -> Self {
        let mut sorted = raw_ns.clone();
        sorted.sort_unstable();
        let p50_ns = sorted.get(sorted.len().saturating_sub(1) / 2).copied();
        let p95_ns = if sorted.len() >= 100 {
            sorted.get((sorted.len() * 95).div_ceil(100) - 1).copied()
        } else {
            None
        };
        Self {
            raw_ns,
            p50_ns,
            p95_ns,
        }
    }
}
#[derive(Serialize)]
pub struct SamplePoint {
    pub page_index: usize,
    pub entries: usize,
    pub summary: Series,
    pub rating_hydration: Series,
    pub count: Series,
    pub page_count_rating: Series,
}
#[derive(Serialize)]
pub struct Report {
    pub options: Options,
    pub boundary: &'static str,
    pub members: u64,
    pub pages: usize,
    pub last_page_entries: usize,
    pub members_sha256: String,
    pub order_sha256: String,
    pub changed_seed_cursor_rejected: bool,
    pub first: SamplePoint,
    pub continuation: Option<SamplePoint>,
    pub deep: Option<SamplePoint>,
    pub combined: CombinedReport,
}

#[derive(Serialize)]
pub struct InitialPage {
    pub page_index: usize,
    pub entries: usize,
    pub total: u64,
    pub elapsed_ns: u64,
}
#[derive(Serialize)]
pub struct CombinedPoint {
    pub page_index: usize,
    pub entries: usize,
    pub total_call: Series,
}
#[derive(Serialize)]
pub struct CombinedReport {
    pub boundary: &'static str,
    pub first_new_seed: InitialPage,
    /// Real continuation calls, including the empty terminal page; no percentiles.
    pub initial_sequential: Vec<InitialPage>,
    pub changed_seed_cursor_rejected: bool,
    pub first: CombinedPoint,
    pub continuation: Option<CombinedPoint>,
    pub deep: Option<CombinedPoint>,
    /// A new seed on every call; matching data is already warm, order is recomputed.
    pub random_refresh: Series,
}

fn combined_request(query: &ItemQuery, after: &str, limit: u32) -> ItemQueryPageRequest {
    ItemQueryPageRequest {
        query: query.clone(),
        after: after.into(),
        limit,
        paths: vec![vec![RATING.into()]],
    }
}

fn check_combined(
    page: &ItemQueryPage,
    expected: &BTreeMap<String, i64>,
    version: &ItemReadVersion,
) -> Result<()> {
    if page.total != expected.len() as u64
        || page.version != *version
        || page.properties.len() != page.page.entries.len()
    {
        return Err(Failure("combined_count_or_version"));
    }
    for (entry, properties) in page.page.entries.iter().zip(&page.properties) {
        if properties.owner
            != (ItemPropertyOwner::Item {
                id: entry.item.id.clone(),
            })
            || properties.values.len() != 1
            || properties.values[0].path != [RATING]
            || properties.values[0]
                .value
                .as_ref()
                .and_then(serde_json::Value::as_i64)
                != expected.get(&entry.item.id).copied()
        {
            return Err(Failure("combined_rating"));
        }
    }
    Ok(())
}

async fn initial_combined(
    library: &Library,
    query: &ItemQuery,
    expected: &BTreeMap<String, i64>,
    version: &ItemReadVersion,
    page_size: u32,
) -> Result<(Vec<InitialPage>, Vec<Point>)> {
    let mut times = Vec::new();
    let mut points = Vec::new();
    let mut seen = BTreeSet::new();
    let mut before = String::new();
    loop {
        let request = combined_request(query, &before, page_size);
        let start = Instant::now();
        let result = library
            .catalog()
            .works_page(request)
            .await
            .map_err(|_| Failure("combined_initial"))?;
        let elapsed_ns = elapsed_ns(start);
        check_combined(&result, expected, version)?;
        times.push(InitialPage {
            page_index: times.len() + 1,
            entries: result.page.entries.len(),
            total: result.total,
            elapsed_ns,
        });
        let ids = result
            .page
            .entries
            .iter()
            .map(|entry| entry.item.id.clone())
            .collect::<Vec<_>>();
        for id in &ids {
            if !seen.insert(id.clone()) || !expected.contains_key(id) {
                return Err(Failure("combined_initial_membership"));
            }
        }
        if !ids.is_empty() || points.is_empty() {
            points.push(Point {
                before: before.clone(),
                ids,
                through: result.page.through.clone(),
                has_more: result.page.has_more,
            });
        }
        if result.page.entries.is_empty() {
            if result.page.has_more || seen != expected.keys().cloned().collect() {
                return Err(Failure("combined_initial_missing"));
            }
            break;
        }
        if result.page.through.is_empty()
            || result.page.through == before
            || times.len() > expected.len() + 1
        {
            return Err(Failure("combined_initial_cursor"));
        }
        // Read the actual empty page after the final nonempty page as well.
        before = result.page.through;
    }
    Ok((times, points))
}

async fn sample_combined(
    library: &Library,
    query: &ItemQuery,
    expected: &BTreeMap<String, i64>,
    version: &ItemReadVersion,
    point: &Point,
    index: usize,
    options: Options,
) -> Result<CombinedPoint> {
    let mut raw = Vec::new();
    for iteration in 0..options.warmup + options.samples {
        let request = combined_request(query, &point.before, options.page_size);
        let start = Instant::now();
        let result = library
            .catalog()
            .works_page(request)
            .await
            .map_err(|_| Failure("combined_sample"))?;
        let ns = elapsed_ns(start);
        check_page(&result.page, point)?;
        check_combined(&result, expected, version)?;
        if iteration >= options.warmup {
            raw.push(ns);
        }
    }
    Ok(CombinedPoint {
        page_index: index + 1,
        entries: point.ids.len(),
        total_call: Series::from_raw(raw),
    })
}

async fn sample_random_refresh(
    library: &Library,
    expected: &BTreeMap<String, i64>,
    version: &ItemReadVersion,
    options: Options,
) -> Result<Series> {
    let mut raw = Vec::new();
    for iteration in 0..options.warmup + options.samples {
        let seed = options.seed.wrapping_add(4096 * (u64::from(iteration) + 1)) % 99_999_999 + 1;
        let request = combined_request(&specification(seed), "", options.page_size);
        let start = Instant::now();
        let result = library
            .catalog()
            .works_page(request)
            .await
            .map_err(|_| Failure("combined_random_refresh"))?;
        let ns = elapsed_ns(start);
        check_combined(&result, expected, version)?;
        let ids: BTreeSet<_> = result
            .page
            .entries
            .iter()
            .map(|entry| &entry.item.id)
            .collect();
        if ids.len() != result.page.entries.len()
            || result.page.entries.len() != expected.len().min(options.page_size as usize)
        {
            return Err(Failure("combined_random_refresh_membership"));
        }
        if iteration >= options.warmup {
            raw.push(ns);
        }
    }
    Ok(Series::from_raw(raw))
}

pub async fn benchmark(
    library: &Library,
    owner: &Arc<Owner>,
    expected: &BTreeMap<String, i64>,
    options: Options,
) -> Result<Report> {
    if options.samples == 0
        || options.samples > 1000
        || options.warmup > 100
        || !(1..=128).contains(&options.page_size)
    {
        return Err(Failure("benchmark_options"));
    }
    let state = library
        .state()
        .await
        .map_err(|_| Failure("benchmark_state"))?;
    if state.pending != 0 {
        return Err(Failure("benchmark_pending"));
    }
    let version = ItemReadVersion::from(&state);
    let client = Client::direct(owner.clone());
    let query = specification(options.seed);
    // The first use of this seed precedes every legacy traversal, warmup and
    // oracle query. Audit prepared only identities/ratings without this shuffle.
    let (mut initial, combined_points) =
        initial_combined(library, &query, expected, &version, options.page_size).await?;
    let count_request = CountSelectionMembers {
        space: library.space(),
        request: ItemSelectionCountRequest {
            scope: ItemSelectionScope {
                selection: ItemSelection::Query {
                    query: query.clone(),
                },
                groups: Vec::new(),
                unit_predicate: Default::default(),
                generation: "stash-benchmark-v1".into(),
            },
            mode: DateCountMode::Exact,
        },
    };
    let mut points = Vec::new();
    let mut all = Vec::new();
    let mut seen = BTreeSet::new();
    let mut before = String::new();
    loop {
        let page = library
            .catalog()
            .works(query.clone(), before.clone(), options.page_size)
            .await
            .map_err(|_| Failure("benchmark_setup"))?;
        let ids = page
            .entries
            .iter()
            .map(|entry| entry.item.id.clone())
            .collect::<Vec<_>>();
        for id in &ids {
            if !seen.insert(id.clone()) || !expected.contains_key(id) {
                return Err(Failure("benchmark_membership"));
            }
        }
        all.extend(ids.clone());
        let more = page.has_more;
        points.push(Point {
            before: before.clone(),
            ids,
            through: page.through.clone(),
            has_more: more,
        });
        if !more {
            break;
        }
        if page.through.is_empty() || page.through == before || points.len() > expected.len() + 1 {
            return Err(Failure("benchmark_cursor"));
        }
        before = page.through;
    }
    if seen != expected.keys().cloned().collect() {
        return Err(Failure("benchmark_missing_members"));
    }
    // Traverse again outside all samples: each continuation is reproduced, not just the measured pages.
    for point in &points {
        let page = library
            .catalog()
            .works(query.clone(), point.before.clone(), options.page_size)
            .await
            .map_err(|_| Failure("benchmark_repeat"))?;
        check_page(&page, point)?;
    }
    let mut changed_seed_cursor_rejected = false;
    if !points[0].through.is_empty() {
        let result = library
            .catalog()
            .works(
                specification(options.seed.wrapping_add(30_000_000)),
                points[0].through.clone(),
                options.page_size,
            )
            .await;
        match result {
            Err(error) if error.code == weft_core::ErrorCode::InvalidArgument => {
                changed_seed_cursor_rejected = true
            }
            _ => return Err(Failure("changed_seed_cursor_accepted")),
        }
    }
    let first = sample(
        library,
        &client,
        &query,
        &count_request,
        &version,
        expected,
        &points[0],
        0,
        options,
    )
    .await?;
    let continuation = if points.len() > 1 {
        Some(
            sample(
                library,
                &client,
                &query,
                &count_request,
                &version,
                expected,
                &points[1],
                1,
                options,
            )
            .await?,
        )
    } else {
        None
    };
    let deep = if points.len() > 2 {
        let last = points.len() - 1;
        Some(
            sample(
                library,
                &client,
                &query,
                &count_request,
                &version,
                expected,
                &points[last],
                last,
                options,
            )
            .await?,
        )
    } else {
        None
    };
    if points.len() != combined_points.len()
        || points
            .iter()
            .zip(&combined_points)
            .any(|(old, combined)| old.ids != combined.ids)
    {
        return Err(Failure("combined_legacy_members_differ"));
    }
    let mut combined_seed_rejected = false;
    if !combined_points[0].through.is_empty() {
        let changed = specification(options.seed.wrapping_add(30_000_000));
        let result = library
            .catalog()
            .works_page(combined_request(
                &changed,
                &combined_points[0].through,
                options.page_size,
            ))
            .await;
        match result {
            Err(error) if error.code == weft_core::ErrorCode::InvalidArgument => {
                combined_seed_rejected = true
            }
            _ => return Err(Failure("combined_changed_seed_cursor_accepted")),
        }
    }
    let combined_first = sample_combined(
        library,
        &query,
        expected,
        &version,
        &combined_points[0],
        0,
        options,
    )
    .await?;
    let combined_continuation = if combined_points.len() > 1 {
        Some(
            sample_combined(
                library,
                &query,
                expected,
                &version,
                &combined_points[1],
                1,
                options,
            )
            .await?,
        )
    } else {
        None
    };
    let combined_deep = if combined_points.len() > 2 {
        let index = combined_points.len() - 1;
        Some(
            sample_combined(
                library,
                &query,
                expected,
                &version,
                &combined_points[index],
                index,
                options,
            )
            .await?,
        )
    } else {
        None
    };
    let random_refresh = sample_random_refresh(library, expected, &version, options).await?;
    if state
        != library
            .state()
            .await
            .map_err(|_| Failure("benchmark_state"))?
    {
        return Err(Failure("benchmark_state_changed"));
    }
    Ok(Report {
        options,
        boundary: "same-instance Library catalog page + Client rating hydration + exact selection count; no HTTP; oracle/setup/validation excluded",
        members: expected.len() as u64,
        pages: points.len(),
        last_page_entries: points.last().ok_or(Failure("benchmark_setup"))?.ids.len(),
        members_sha256: digest(&seen)?,
        order_sha256: digest(&all)?,
        changed_seed_cursor_rejected,
        first,
        continuation,
        deep,
        combined: CombinedReport {
            boundary: "one Catalog works_page call: same-snapshot match/page/exact-count/selected-rating; initial seed use precedes all shuffle setup; not OS-cold-cache or HTTP",
            first_new_seed: initial.remove(0),
            initial_sequential: initial,
            changed_seed_cursor_rejected: combined_seed_rejected,
            first: combined_first,
            continuation: combined_continuation,
            deep: combined_deep,
            random_refresh,
        },
    })
}

fn check_page(page: &ItemList, point: &Point) -> Result<()> {
    if page
        .entries
        .iter()
        .map(|entry| entry.item.id.as_str())
        .collect::<Vec<_>>()
        != point.ids.iter().map(String::as_str).collect::<Vec<_>>()
        || page.has_more != point.has_more
        || page.through != point.through
    {
        return Err(Failure("benchmark_page_changed"));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn sample(
    library: &Library,
    client: &Client,
    query: &ItemQuery,
    count_request: &CountSelectionMembers,
    version: &ItemReadVersion,
    expected: &BTreeMap<String, i64>,
    point: &Point,
    index: usize,
    options: Options,
) -> Result<SamplePoint> {
    let mut summary = Vec::new();
    let mut hydration = Vec::new();
    let mut count = Vec::new();
    let mut full = Vec::new();
    for iteration in 0..options.warmup + options.samples {
        let query = query.clone();
        let after = point.before.clone();
        let count_request = count_request.clone();
        let started = Instant::now();
        let page = library
            .catalog()
            .works(query, after, options.page_size)
            .await
            .map_err(|_| Failure("benchmark_page"))?;
        let page_ns = elapsed_ns(started);
        let hydrating = Instant::now();
        let properties = metadata::hydrate(
            client,
            library,
            page.entries
                .iter()
                .map(|entry| entry.item.id.clone())
                .collect(),
            vec![vec![RATING.into()]],
            version.clone(),
        )
        .await?;
        let hydration_ns = elapsed_ns(hydrating);
        let counting = Instant::now();
        let counted = client
            .item_selection_count(count_request)
            .await
            .map_err(|_| Failure("benchmark_count"))?;
        let count_ns = elapsed_ns(counting);
        let full_ns = elapsed_ns(started);
        // Oracle checks and hashing never contribute to the successful samples.
        check_page(&page, point)?;
        if !counted.exact
            || counted.value != expected.len() as u64
            || properties.version != *version
            || properties.entries.len() != point.ids.len()
        {
            return Err(Failure("benchmark_count_or_version"));
        }
        for (entry, id) in properties.entries.iter().zip(&point.ids) {
            if entry.owner != (ItemPropertyOwner::Item { id: id.clone() })
                || entry.values.len() != 1
                || entry.values[0]
                    .value
                    .as_ref()
                    .and_then(serde_json::Value::as_i64)
                    != expected.get(id).copied()
            {
                return Err(Failure("benchmark_rating"));
            }
        }
        if iteration >= options.warmup {
            summary.push(page_ns);
            hydration.push(hydration_ns);
            count.push(count_ns);
            full.push(full_ns);
        }
    }
    Ok(SamplePoint {
        page_index: index + 1,
        entries: point.ids.len(),
        summary: Series::from_raw(summary),
        rating_hydration: Series::from_raw(hydration),
        count: Series::from_raw(count),
        page_count_rating: Series::from_raw(full),
    })
}
