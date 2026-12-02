use super::*;

pub(super) async fn exercise_crashes(node: Node, root: &Path, url: &str, backend: &str) {
    let store = &node.management.store;
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    let cutoff = now_ms().unwrap();
    let volume = node.cas.root().parent().unwrap().to_owned();
    let mut objects = Vec::new();
    let mut available_delta = 0i128;
    for full in [false, true] {
        let source = root.join(if full { "full-crash" } else { "partial-crash" });
        let byte = if full { 129 } else { 149 };
        fs::write(&source, vec![byte; 4 * 1024 * 1024]).unwrap();
        let file = node
            .owner
            .files()
            .unwrap()
            .import_file(&source)
            .await
            .unwrap();
        let member = new_member(&node.platform, &scope, &file, None).await;
        let file_id = member.member.as_option().unwrap().file_id.clone();
        let deleted = store
            .delete_member(&node.platform, &scope, member, || Ok(cutoff - RETENTION_MS))
            .await
            .unwrap();
        store
            .expire_reclamation_scope(WORKSPACE, cutoff)
            .await
            .unwrap();
        let row = entry::Entity::find_by_id(trash_id(&deleted))
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap();
        let candidate = Candidate::from_row(&row).unwrap();
        let available_before = available(&volume);
        store
            .interrupt_reclamation_for_test(&node.cas, candidate, full)
            .await
            .unwrap();
        available_delta += i128::from(available(&volume)) - i128::from(available_before);
        let prepared = node.receipt(&deleted).await;
        assert_eq!(prepared.state, ReclamationState::Prepared);
        assert_eq!(prepared.blob.unwrap().links, 1);
        assert!(!named(node.cas.root(), "objects", &file.hash).exists());
        assert_eq!(
            named(node.cas.root(), "manifests", &file.hash).exists(),
            !full
        );
        let local = node
            .owner
            .item_file_state(scope.space(), file_id.clone())
            .await
            .unwrap();
        assert_eq!(local.status, LocalFileStatus::Ready);
        objects.push((file, file_id, deleted));
    }
    node.close().await;
    let node = Node::open(root, url, false).await;
    let available_before = available(&volume);
    let run_id = node.trigger().await;
    let result = node
        .wait_for(run_id, |run| run.state == RunState::Succeeded)
        .await;
    assert_eq!(result.steps[0].reclaimed, 2);
    assert_eq!(result.steps[0].bytes, 8 * 1024 * 1024);
    available_delta += i128::from(available(&volume)) - i128::from(available_before);
    let mut unlinked_inode_allocation = 0;
    for (file, file_id, original) in &objects {
        assert!(!named(node.cas.root(), "objects", &file.hash).exists());
        assert!(!named(node.cas.root(), "manifests", &file.hash).exists());
        let receipt = node.receipt(original).await;
        assert_eq!(receipt.state, ReclamationState::Released);
        assert_eq!(receipt.logical_bytes(), file.size);
        assert_eq!(receipt.allocated_bytes(true), 0);
        unlinked_inode_allocation += receipt.allocated_bytes(false);
        let local = node
            .owner
            .item_file_state(scope.space(), file_id.clone())
            .await
            .unwrap();
        assert_eq!(local.status, LocalFileStatus::Missing);
    }
    let retry_id = node.trigger().await;
    let retry = node
        .wait_for(retry_id, |run| run.state == RunState::Succeeded)
        .await;
    assert_eq!(retry.steps[0].processed, 0);
    println!(
        "RECLAMATION_RECOVERY backend={backend} partial_and_both_absent=2 logical_bytes={} unique_inode_blocks_bytes={unlinked_inode_allocation} measured_available_delta={available_delta}",
        result.steps[0].bytes
    );
    node.close().await;
}
