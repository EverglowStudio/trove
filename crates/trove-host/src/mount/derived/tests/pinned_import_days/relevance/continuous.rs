//! Exercise repeated splits between additions and edits to retained members.
use super::*;
use std::time::Instant;
use trove_core::library::catalog::facts::SOURCE_KEY;
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};

struct Page {
    work: usize,
    name: String,
    day: i64,
    file: (String, ItemFile),
}

impl Page {
    async fn stage(f: &DateFixture, work: usize, name: String, day: i64) -> Self {
        let file = f.stage_file(&name, day).await;
        Self {
            work,
            name,
            day,
            file,
        }
    }

    async fn project(&self, f: &DateFixture, ordinal: usize, revision: usize, enrich: bool) {
        let work = self.work;
        let mut metadata = serde_json::json!({
            "author": { "external_id": { "namespace": "album", "value": "creator" }, "role": "author" },
            "work": {
                "external_id": { "namespace": "album", "value": format!("work-{work}") },
                "title": format!("Album {work} rev {revision}"),
            },
            "media": {
                "external_id": { "namespace": "album", "value": self.name },
                "name": self.name, "kind": "image", "page_ordinal": ordinal,
            },
        });
        if enrich {
            metadata["author"]["aliases"] = serde_json::json!([format!("credit-{revision}")]);
        }
        let public = PublicationMetadata::parse(&serde_json::to_vec(&metadata).unwrap()).unwrap();
        f.library
            .catalog()
            .project_metadata(
                "album",
                PublishedFile {
                    item_id: &self.file.0,
                    file: Some(&self.file.1),
                    first_published_at_ms: Some(self.day),
                    ..Default::default()
                },
                &public,
            )
            .await
            .unwrap();
    }
}

async fn mixed_import(rounds: usize, works: usize) {
    let floor = now_ns();
    let f = album_fixture().await;
    let catalog = &f.catalog;
    let mount = &f.config.mount_id;
    let input = f.directory.path().join("publication");
    let owner = f.host.files().owner();
    let mut pages = Vec::new();
    let mut bindings = Vec::new();
    for i in 0..rounds {
        let ordinal = i / works + 1;
        let day = if ordinal.is_multiple_of(4) {
            JULY_02 + DAY_MS
        } else {
            JULY_02
        };
        let page = Page::stage(&f, i % works, format!("page-{i:04}.jpg"), day).await;
        page.project(&f, ordinal, 0, false).await;
        if i < works {
            let (work, _, edge) = f.representation(&page.file.0).await;
            bindings.push((work, edge));
        }
        pages.push(page);
    }
    let baseline = {
        let snapshot = f.pin().await;
        let (_, full) = complete_full(catalog, mount, &f.request, &snapshot).await;
        generation::install_generation(catalog, full.unwrap(), Some(f.root.stamp())).await
    };
    let previous = current(catalog, mount).await;
    assert_eq!(
        all_files(catalog, mount, baseline.occurrence_id)
            .await
            .len(),
        rounds + 1
    );

    // Keep separate commits for file publication, adjacent page swaps,
    // existing metadata edits and new pages by the same author.
    for (i, page) in pages.iter().enumerate() {
        let name = format!("video-{i:04}.mp4");
        let day = if i.is_multiple_of(5) {
            JULY_02 + 2 * DAY_MS
        } else {
            JULY_02
        };
        publish(&f.library, &owner, &input, &name, name.as_bytes(), day).await;
        let swapped = ((i / works) ^ 1) + 1;
        page.project(&f, swapped, 2 * i + 1, false).await;
        let (work, edge) = &bindings[page.work];
        f.library
            .apply(
                id(),
                None,
                vec![
                    ItemMutation::SetProperty {
                        item: ItemRef::Id(work.clone()),
                        key: SOURCE_KEY.into(),
                        value: Some(format!("work:{i}").into()),
                    },
                    ItemMutation::EditEdgeProperties {
                        edge_id: edge.clone(),
                        mutations: vec![ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key: SOURCE_KEY.into(),
                            value: ItemPropertyValue::Json(format!("source:{i}").into()),
                        }],
                    },
                ],
            )
            .await
            .unwrap();
        if i.is_multiple_of(4) {
            let fresh = Page::stage(&f, page.work, format!("fresh-{i:04}.jpg"), JULY_02).await;
            fresh.project(&f, rounds + i + 1, 2 * i + 2, true).await;
        }
    }
    let snapshot = f.pin().await;
    let changes = snapshot.input.version.change_head - previous.input.version.change_head;
    assert_eq!(changes, (4 * rounds + 2 * rounds.div_ceil(4)) as u64);
    publish(
        &f.library,
        &owner,
        &input,
        "post.mp4",
        b"post",
        JULY_02 + 3 * DAY_MS,
    )
    .await;
    let start = Instant::now();
    let refresh = snapshot
        .reader
        .plan_refresh(&previous, &snapshot.input)
        .await
        .unwrap();
    eprintln!(
        "date-type mixed commits={changes} plan_s={:.6}",
        start.elapsed().as_secs_f64()
    );
    assert_dirty_days(&refresh, &[2, 3, 4], &[2, 3]);
    let (_, result) = complete(catalog, mount, &f.request, &snapshot, &previous, &refresh).await;
    let partial =
        generation::install_generation(catalog, result.unwrap(), Some(baseline.stamp())).await;
    let actual = snapshot_tree(catalog, mount, partial.occurrence_id, floor).await;
    assert_eq!(
        actual.1.values().filter(|e| e.file.is_some()).count(),
        1 + 2 * rounds + rounds.div_ceil(4)
    );
    assert!(actual.1["2026-07-02"].semantic_mtime_ns.is_some());
    assert!(!actual.1.contains_key("2026-07-05"));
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
async fn repeated_page_edits_and_publications_match_the_pinned_rebuild() {
    Box::pin(mixed_import(8, 2)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "offline date refresh measurement"]
async fn mixed_import_128() {
    Box::pin(mixed_import(128, 4)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "offline date refresh measurement exceeding the member cache"]
async fn mixed_import_256() {
    Box::pin(mixed_import(256, 2)).await;
}
