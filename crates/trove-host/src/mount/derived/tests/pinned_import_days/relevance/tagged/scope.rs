use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn link_only_resync_with_a_prior_visible_tag_assertion_stays_partial() {
    let f = DateFixture::new().await;
    let mount = &f.config.mount_id;
    let file = f.publish_file("member.mp4", JULY_02).await;
    let (work, artifact, binding) = f.representation(&file).await;
    let baseline = generation::install_generation(
        &f.catalog,
        f.mount.prepare_derived(f.request.clone()).await.unwrap(),
        Some(f.root.stamp()),
    )
    .await;
    let previous = current(&f.catalog, mount).await;
    let mut changes = resync(&work, &artifact, &binding, &f.tag);
    // Refresh provenance while preserving the two indexed import times.
    let item = f.library.get(artifact.clone()).await.unwrap();
    let mut dates = item.properties[DATE_FACTS].clone();
    for field in ["first_import", "latest_import"] {
        dates[field]["raw"] = serde_json::json!({
            "kind": "epoch_nanoseconds", "value": JULY_02 * 1_000_000
        });
        dates[field]["source_record"]["field"] = "/publication/import_ns".into();
        dates[field]["import_event_id"] = "refresh".into();
    }
    let ItemMutation::SetProperty { value, .. } = &mut changes[1] else {
        unreachable!()
    };
    *value = Some(dates);
    f.library.apply(id(), None, changes).await.unwrap();
    let snapshot = f.pin().await;
    assert_resync_summary(&f, &previous, &snapshot.input, &work, &artifact, &file).await;
    let summary = resync_summary(&f, &previous, &snapshot.input).await;
    assert_eq!(summary.property_paths.len(), 21);
    let mut window = observation::ChangeWindow::new(&previous, &snapshot.input);
    let (refresh, reason) = f.namespace.refresh_plan(&mut window, None).await.unwrap();
    assert!(
        matches!(refresh, DerivedRefresh::Partial { .. }),
        "{reason}"
    );
    assert_dirty_days(&refresh, &[2], &[]);
    drop(snapshot);
    drop(baseline);
    f.close().await;
}
