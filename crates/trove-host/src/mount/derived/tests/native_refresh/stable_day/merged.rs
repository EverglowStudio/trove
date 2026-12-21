//! Four independent edits between the installed generation and a single refresh pin.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merged_retitles_rebuild_one_day_and_renumber_all_siblings() {
    Box::pin(exercise_merged(Edit::Retitle)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merged_retitles_with_a_day_move_rebuild_the_channel() {
    Box::pin(exercise_merged(Edit::Move)).await;
}

async fn exercise_merged(last: Edit) {
    let mut providers = native_providers();
    providers[1].layout = NativeViewLayout::ChannelDateFlat;
    let mut h = Box::pin(NativeHarness::with_providers(providers)).await;
    let catalog = &h.catalog;
    let mount = &h.mount_id;
    let mut works = Vec::new();
    for (index, title) in ["First", "Second", "Third", "Fourth", "Collision"]
        .into_iter()
        .enumerate()
    {
        let pair = Box::pin(publish_work_media(
            &h.library,
            &h.host.files().owner(),
            &h.scratch,
            "beta",
            "creator-b",
            "Creator B",
            title,
            title,
            &format!("clip-{title}"),
            &format!("{title}.mp4"),
            "video",
            title.as_bytes(),
            JULY_02 + index as i64 * 10_000,
        ))
        .await;
        works.push(pair);
    }
    // The untouched sibling was imported last and must lose the bare name.
    let (_, sibling) = works.pop().unwrap();
    h.root = Box::pin(baseline_root(&h)).await;
    let history = "Beta/Creator B/2026-07-01";
    let today = "Beta/Creator B/2026-07-02";
    let day = lookup_path(catalog, mount, &h.root, history).await;
    let before = first_child(catalog, mount, &day).await;
    let day = lookup_path(catalog, mount, &h.root, today).await;
    let bare = lookup_path(catalog, mount, &day, "Collision.mp4").await;
    assert_eq!(bare.canonical_item_id, sibling);

    let previous = current_binding(catalog, mount).await;
    let mut ids = BTreeSet::new();
    for (index, (work, file)) in works.iter().enumerate() {
        let edit = if index == 3 { last } else { Edit::Retitle };
        let artifact = Box::pin(resync(&h, work, file, edit)).await;
        assert!(ids.insert(work.clone()));
        assert!(ids.insert(artifact));
        assert!(ids.insert(file.clone()));
    }
    let snapshot = h
        .namespace
        .pin(&h.request.plan, &h.space)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        snapshot.input.version.change_head,
        previous.input.version.change_head + 4
    );
    h.root = Box::pin(install_refresh(
        &h,
        &snapshot,
        previous,
        last,
        Channel::Creator,
    ))
    .await;

    if last == Edit::Move {
        let (_, moved) = works.pop().unwrap();
        let day = lookup_path(catalog, mount, &h.root, "Beta/Creator B/2026-07-03").await;
        assert_eq!(
            first_child(catalog, mount, &day).await.canonical_item_id,
            moved
        );
    } else {
        let day = lookup_path(catalog, mount, &h.root, history).await;
        let after = first_child(catalog, mount, &day).await;
        assert_eq!(after.file_id, before.file_id);
        assert!(weft_mount_catalog::shared_occurrence_ordinal(after.occurrence_id).is_some());
    }
    let day = lookup_path(catalog, mount, &h.root, today).await;
    let entries = catalog
        .page(mount, day.occurrence_id, "", 16)
        .await
        .unwrap()
        .entries;
    assert_eq!(entries.len(), works.len() + 1);
    let files = works.into_iter().map(|(_, file)| file).chain([sibling]);
    for (index, file) in files.enumerate() {
        let name = if index == 0 {
            "Collision.mp4".to_owned()
        } else {
            format!("Collision ({}).mp4", index + 1)
        };
        let entry = entries.iter().find(|entry| entry.name == name).unwrap();
        assert_eq!(entry.canonical_item_id, file, "{name}");
    }
    h.root = Box::pin(assert_matches_full(
        catalog,
        mount,
        &h.request,
        &snapshot,
        h.root,
        h.compile_floor_ns,
    ))
    .await;
    drop(snapshot);
    h.close().await;
}
