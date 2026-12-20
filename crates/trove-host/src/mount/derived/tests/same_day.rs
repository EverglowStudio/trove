use super::*;
use std::time::{Duration, Instant};
use trove_core::library::{
    ItemOrderTarget,
    catalog::{
        self, ARTIFACT_FILE_RELATION, WORK_ARTIFACT_RELATION,
        facts::{MEDIA_KIND, MEDIA_ROLE, PAGE_ORDINAL, SOURCE_PROVIDER, TimeField},
    },
};
use uuid::Uuid;

mod projected;

const DAY: i64 = 1_782_921_600_000;

fn file(index: usize) -> ItemFile {
    ItemFile {
        hash: format!("{index:064x}"),
        size: 1024,
        media_type: "video/mp4".into(),
    }
}

fn title(index: usize, count: usize) -> String {
    match index {
        1 | 2 => "shared".into(),
        i if i == count - 1 => "shared (2)".into(),
        i if i == count => "shared".into(),
        _ => format!("video-{index:05}"),
    }
}

// Keep SQL order, collision order and insertion order independent. The last
// page reserves a literal suffix and contains the oldest duplicate.
async fn seed(library: &Library, count: usize, real: usize) -> (Vec<DerivedEntry>, [Uuid; 5]) {
    let mut template = None;
    let mut expected = Vec::with_capacity(count);
    for start in (1..=real).step_by(128) {
        let range = start..=(start + 127).min(real);
        let mut mutations = Vec::new();
        for index in range.clone().rev() {
            let work = format!("w{index}");
            let artifact = format!("a{index}");
            let body = format!("f{index}");
            let imported = DAY + (count - index) as i64;
            mutations.extend([
                ItemMutation::Create {
                    temp_id: work.clone(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), catalog::WORK_TYPE.into()],
                    title: title(index, count),
                    properties: [(SOURCE_PROVIDER.into(), "fixture".into())].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: artifact.clone(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), catalog::ARTIFACT_TYPE.into()],
                    title: artifact.clone(),
                    properties: [
                        (MEDIA_KIND.into(), "video".into()),
                        (TimeField::FirstImport.property().into(), imported.into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: body.clone(),
                    kind: ItemContentKind::File,
                    types: vec![catalog::FILE_TYPE.into()],
                    title: format!("video-{index:05}.mp4"),
                    properties: Default::default(),
                    file: Some(file(index)),
                },
                ItemMutation::Link {
                    temp_id: format!("wa{index}"),
                    parent: ItemRef::Temp(work),
                    child: ItemRef::Temp(artifact.clone()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: vec![],
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: format!("af{index}"),
                    parent: ItemRef::Temp(artifact),
                    child: ItemRef::Temp(body),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: vec![],
                    name: String::new(),
                    properties: [
                        (MEDIA_ROLE.into(), "primary".into()),
                        (PAGE_ORDINAL.into(), (index as i64).into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ]);
        }
        let receipt = library
            .apply(format!("seed-{start}"), None, mutations)
            .await
            .unwrap();
        for index in range {
            let ids = [
                &receipt.created_items[&format!("w{index}")],
                &receipt.created_items[&format!("a{index}")],
                &receipt.created_items[&format!("f{index}")],
                &receipt.created_edges[&format!("wa{index}")],
                &receipt.created_edges[&format!("af{index}")],
            ]
            .map(|s| Uuid::parse_str(s).unwrap());
            template.get_or_insert(ids);
            expected.push(expected_file(index, count, ids));
        }
    }
    (expected, template.unwrap())
}

fn expected_file(index: usize, count: usize, ids: [Uuid; 5]) -> DerivedEntry {
    let name = match index {
        1 => "shared (4)".into(),
        2 => "shared (3)".into(),
        _ => title(index, count),
    };
    let [work, artifact, body, _, binding] = ids.map(|id| id.to_string());
    let identity = EntryIdentity::Representation {
        work,
        artifact,
        binding: binding.clone(),
        file: body.clone(),
        alias: None,
    };
    DerivedEntry {
        identity: serde_json::to_vec(&identity).unwrap(),
        name: format!("fixture. {name}.mp4"),
        target: DerivedTarget::MemberFile {
            member_id: binding,
            canonical_item_id: body,
            file: file(index),
        },
        mtime_ns: None,
    }
}

async fn measure(total: usize) {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("same-day.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::local(owner.clone(), "same-day");
    library.catalog().initialize().await.unwrap();
    let setup = Instant::now();
    let (expected, _) = seed(&library, total - 1, total - 1).await;
    eprintln!("date-type rows={total} setup={:?}", setup.elapsed());
    run(&owner, &library, &expected, 1).await;
    drop(library);
    owner.close().await.unwrap();
}

async fn run(owner: &Arc<Owner>, library: &Library, expected: &[DerivedEntry], rounds: usize) {
    let total = expected.len() + 1;
    let mut timings = [Vec::new(), Vec::new(), Vec::new()];
    let plan = library
        .views()
        .unwrap()
        .open(&presets::date_type().identity)
        .await
        .unwrap();
    let saved = mount_plan(&plan, &plan.root).unwrap();
    let space = library.space();
    let partitions = plan
        .retained_import_day_partitions(&[
            [(TimeField::FirstImport.property().into(), DAY.into())].into()
        ])
        .unwrap();
    let other = &partitions.subtrees[0];
    let folder = DerivedEntry {
        identity: serde_json::to_vec(&EntryIdentity::Directory { key: other.clone() }).unwrap(),
        name: "other".into(),
        target: DerivedTarget::Directory(DerivedDirectory {
            key: serde_json::to_vec(other).unwrap(),
        }),
        mtime_ns: partitions.days[0].mtime_ns,
    };
    for round in 1..=rounds {
        let namespace = Namespace::new(owner.clone());
        let pin = namespace.pin(&saved, &space).await.unwrap().unwrap();
        assert_eq!(pin.input.version.epoch, plan.generation.epoch);
        assert_eq!(pin.input.version.change_head, plan.generation.change_head);
        let binding = DerivedBinding {
            generation_id: uuid::Uuid::now_v7().to_string(),
            input: pin.input.clone(),
            plan: pin.reader.prepare(&saved, &pin.input).await.unwrap(),
        };
        let root = pin
            .reader
            .page(&binding, &binding.plan.root, "", 128)
            .await
            .unwrap();
        assert!(!root.has_more);
        assert_eq!(root.entries.len(), 1);
        assert_eq!(root.entries[0].name, "2026-07-02");
        let DerivedTarget::Directory(ref day) = root.entries[0].target else {
            panic!("missing day")
        };
        let before = namespace.materialization_count();
        let start = Instant::now();
        let first = pin.reader.page(&binding, day, "", 128).await.unwrap();
        let cold = start.elapsed();
        assert!(first.has_more);
        assert_eq!(first.entries.len(), 128);
        assert_eq!(first.entries[0], folder);
        assert_eq!(first.entries[1..], expected[..127]);
        let cached_bytes = namespace.pending_pages.lock().unwrap().total_bytes();
        assert!(cached_bytes <= MAX_PENDING_PAGE_BYTES);
        let start = Instant::now();
        let repeated = pin.reader.page(&binding, day, "", 128).await.unwrap();
        let hot = start.elapsed();
        assert_eq!(first, repeated);
        let mut after = first.through;
        let mut rest = Duration::ZERO;
        for offset in (128..total).step_by(128) {
            let start = Instant::now();
            let page = pin.reader.page(&binding, day, &after, 128).await.unwrap();
            rest += start.elapsed();
            let end = (offset + 128).min(total);
            assert_eq!(page.entries, expected[offset - 1..end - 1]);
            assert_eq!(page.has_more, end < total);
            assert_eq!(page.through.is_empty(), !page.has_more);
            after = page.through;
        }
        assert_eq!(namespace.materialization_count() - before, 1);
        assert_eq!(namespace.pending_pages.lock().unwrap().total_bytes(), 0);
        eprintln!(
            "date-type rows={total} round={round} pages={} cold128={cold:?} hot128={hot:?} rest={rest:?} cached_bytes={cached_bytes}",
            total.div_ceil(128)
        );
        for (samples, elapsed) in timings.iter_mut().zip([cold, hot, rest]) {
            samples.push(elapsed);
        }
    }
    for (stage, mut samples) in ["cold128", "hot128", "rest"].into_iter().zip(timings) {
        samples.sort_unstable();
        eprintln!(
            "date-type rows={total} stage={stage} rounds={rounds} p50={:?} p95={:?} max={:?}",
            samples[rounds.div_ceil(2) - 1],
            samples[(rounds * 95).div_ceil(100) - 1],
            samples[rounds - 1],
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_day_matches_every_binding_and_late_collision() {
    Box::pin(measure(131)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "offline pinned SQLite date-type measurement"]
async fn pinned_day_10000() {
    Box::pin(measure(10_000)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "offline pinned SQLite date-type measurement"]
async fn pinned_day_41651() {
    Box::pin(measure(41_651)).await;
}
