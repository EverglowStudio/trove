//! Direct contracts only. The million-library run and new process boundaries
//! belong to the separate central runner, not these small fixtures.
use super::*;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use std::sync::atomic::Ordering;
use trove_core::library::Library;
use weft_core::items::*;

#[test]
fn post_audit_identity_rejects_seed_frontier_and_foreign_roots() {
    let expected = ItemSpaceState {
        key: evidence::space(),
        epoch: evidence::EPOCH.into(),
        peer_id: evidence::WRITER,
        head: 1999,
        change_head: 1999,
        pending: 0,
        applied_version: vec![ItemPeerVersion {
            peer_id: evidence::WRITER,
            counter: 1999,
        }],
        item_count: evidence::ITEMS,
        edge_count: evidence::EDGES,
    };
    assert!(evidence::original_state(&expected).is_ok());
    let mut old = expected.clone();
    old.head = 1995;
    old.change_head = 1995;
    old.applied_version[0].counter = 1995;
    assert!(evidence::original_state(&old).is_err());
    let mut other = expected.clone();
    other.epoch = uuid::Uuid::new_v4().to_string();
    assert!(evidence::original_state(&other).is_err());
    other = expected.clone();
    other.peer_id += 1;
    assert!(evidence::original_state(&other).is_err());
    other = expected;
    other.key.app_id = "another-product".into();
    assert!(evidence::original_state(&other).is_err());
    assert!(io::disjoint(Path::new("/library"), Path::new("/library/evidence")).is_err());
}

#[test]
fn evidence_is_create_new_bounded_and_uuid_map_is_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("receipt.json");
    io::write(&file, &json!({"ok":true})).unwrap();
    let before = io::file_hash(&file).unwrap();
    assert!(io::write(&file, &json!({"ok":false})).is_err());
    assert_eq!(io::file_hash(&file).unwrap(), before);
    assert!(io::read::<Value>(&file, 1).is_err());
    let id = uuid::Uuid::new_v4().to_string();
    let map = dir.path().join("items.uuid-map");
    std::fs::write(&map, &id).unwrap();
    let before = io::file_hash(&map).unwrap();
    let mut read = io::IdMap::open(&map, 1).unwrap();
    assert_eq!(read.get(0).unwrap(), id);
    assert!(read.get(1).is_err());
    assert_eq!(io::file_hash(&map).unwrap(), before);
    assert!(io::IdMap::open(&map, 2).is_err());
}

#[test]
fn fixed_utf8_recipe_is_nonempty_identity_bound_and_offline_bounded() {
    let mut recipe = evidence::Recipe {
        ordinal: 10_000,
        input_id: "input-000010000".into(),
        item_id: uuid::Uuid::new_v4().to_string(),
        seed: "weft-products-20260920:10000".into(),
        bytes: 4096,
    };
    let base = evidence::text(&recipe, 0).unwrap();
    assert_eq!(base.len(), 4096);
    assert!(base.starts_with("段落 00000000 / input-000010000："));
    let offline = evidence::text(&recipe, 33).unwrap();
    assert!(offline.starts_with(&base));
    assert!(offline.ends_with("P21 offline revision 33\n"));
    assert!(evidence::text(&recipe, 34).is_err());
    recipe.input_id = "input-000010010".into();
    assert_ne!(
        io::sha256(base.as_bytes()),
        io::sha256(evidence::text(&recipe, 0).unwrap().as_bytes())
    );
}

#[tokio::test]
async fn transport_counts_polled_bytes_eof_failure_and_cancellation_without_collecting_samples() {
    let metrics = network::Metrics::new(false);
    let exchange = network::Exchange::new(metrics.clone(), network::class("/items/Fragment"));
    let mut request = network::Observed::new(
        Full::new(Bytes::from_static(b"request")),
        exchange.clone(),
        false,
        false,
        false,
    );
    while let Some(frame) = request.frame().await {
        frame.unwrap();
    }
    let mut response = network::Observed::new(
        Full::new(Bytes::from_static(b"actual bytes")),
        exchange.clone(),
        true,
        true,
        false,
    );
    while let Some(frame) = response.frame().await {
        frame.unwrap();
    }
    drop(request);
    drop(response);
    drop(exchange);
    let abandoned = network::Exchange::new(metrics.clone(), network::class("/items/Fragment"));
    let response = network::Observed::new(
        Full::new(Bytes::from_static(b"unpolled")),
        abandoned.clone(),
        true,
        true,
        false,
    );
    drop(response);
    drop(abandoned);
    let failed = network::Exchange::new(metrics.clone(), network::class("/items/Fragment"));
    let mut response = network::Observed::new(
        Full::new(Bytes::from_static(b"error")),
        failed.clone(),
        true,
        true,
        true,
    );
    while let Some(frame) = response.frame().await {
        frame.unwrap();
    }
    drop(response);
    drop(failed);
    let snapshot = metrics.snapshot();
    let count = &snapshot["classes"][3];
    assert_eq!(count["request_bytes"], 7);
    assert_eq!(count["response_bytes"], 17);
    assert_eq!(count["calls"], 3);
    assert_eq!(count["complete"], 1);
    assert_eq!(count["failed"], 1);
    assert_eq!(count["cancelled"], 1);
    assert_eq!(count["inflight"], 0);
    assert_eq!(network::class("/items/BodyStates"), 5);
    assert_eq!(network::class("/items/BodyPage"), 6);
}

async fn wait_state(client: &Client, expected: &ItemSpaceState) -> Result<ItemSpaceState> {
    let at = Instant::now();
    loop {
        let actual = client.item_state(evidence::space()).await?;
        if scenario::converged(&actual, expected) {
            return Ok(actual);
        }
        check(
            at.elapsed() < Duration::from_secs(60),
            "small direct contract did not converge",
        )?;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_text(
    client: &Client,
    recipes: &[evidence::Recipe],
    proofs: &[bodies::Proof],
) -> Result<()> {
    let at = Instant::now();
    loop {
        let mut ready = true;
        for proof in &proofs[..2] {
            let actual = client.item_body_state(proof.key.clone()).await?;
            ready &= actual.applied_version == proof.applied_version
                && actual.availability == ItemBodyAvailability::Ready
                && actual.pending == 0;
        }
        if ready {
            bodies::verify(client, recipes, proofs, true).await?;
            return Ok(());
        }
        check(
            at.elapsed() < Duration::from_secs(60),
            "small body contract did not converge",
        )?;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_pair_gap_selected_bodies_disabled_reopen_and_owned_cleanup() {
    let temp = tempfile::tempdir().unwrap();
    let source_root = temp.path().join("source");
    let target_root = temp.path().join("target");
    let source = TroveHost::initialize(config(&source_root)).await.unwrap();
    let mut target = None;
    let mut service = None;
    let mut clients = Vec::new();
    let stop = Stop::quiet();
    let run_id = uuid::Uuid::new_v4().to_string();
    let token = format!("p21-test-{}", uuid::Uuid::new_v4());
    let result: Result<()> = async {
        let library = Library::local(source.files().owner(), evidence::space().workspace_id);
        let create: Vec<_> = ["root", "other", "one", "two", "never"]
            .into_iter()
            .map(|id| ItemMutation::Create {
                temp_id: id.into(),
                kind: if id == "root" || id == "other" {
                    ItemContentKind::Metadata
                } else {
                    ItemContentKind::Text
                },
                types: if id == "root" || id == "other" {
                    vec![weft_core::items::DIRECTORY_TYPE.into()]
                } else {
                    vec!["trove:document".into()]
                },
                title: id.into(),
                properties: Default::default(),
                file: None,
            })
            .collect();
        let made = library.apply("create".into(), None, create).await?;
        let root = made.created_items["root"].clone();
        let mut links = Vec::new();
        for id in ["one", "two", "never"] {
            links.push(ItemMutation::Link {
                relation: weft_core::items::DIRECTORY_RELATION.into(),
                types: Vec::new(),
                temp_id: id.into(),
                parent: ItemRef::Id(root.clone()),
                child: ItemRef::Id(made.created_items[id].clone()),
                name: id.into(),
                properties: Default::default(),
                order: ItemOrderTarget::End,
            });
        }
        library.apply("links".into(), None, links).await?;
        let recipes: Vec<_> = ["one", "two", "never"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| evidence::Recipe {
                ordinal: evidence::DOC_ORDINALS[i],
                input_id: format!("input-{:09}", evidence::DOC_ORDINALS[i]),
                item_id: made.created_items[name].clone(),
                seed: format!("contract-{i}"),
                bytes: 4096,
            })
            .collect();
        let left = Client::direct(source.files().owner());
        clients.push(left.clone());
        let mut log = io::fresh(&temp.path().join("commands.ndjson"))?;
        let mut proofs = Vec::new();
        for recipe in &recipes {
            proofs.push(bodies::edit(&left, recipe, 0, &run_id, &mut log, &stop).await?);
        }
        service = Some(network::Service::open(source.files().owner(), &token, true).await?);
        let proxy = service.as_ref().ok_or("proxy")?;
        let url = proxy.url.clone();
        let metrics = proxy.metrics.clone();
        target = Some(TroveHost::initialize(config(&target_root)).await?);
        let right = Client::direct(target.as_ref().ok_or("target")?.files().owner());
        clients.push(right.clone());
        scenario::pair(&right, &url, &token, &run_id, true).await?;
        let began = Instant::now();
        while metrics.blocked.load(Ordering::SeqCst) == 0 || metrics.header_calls() == 0 {
            check(
                began.elapsed() < Duration::from_secs(60),
                "small fragment gate did not trigger",
            )?;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let gap = right.item_state(evidence::space()).await?;
        check(gap.pending > 0, "actual missing-fragment state")?;
        check(metrics.payload_calls() == 0, "unselected payload transfer")?;
        right.close().await;
        target.as_ref().ok_or("target")?.close().await?;
        metrics
            .remaining_fragments
            .store(u64::MAX, Ordering::SeqCst);
        target = Some(TroveHost::open(config(&target_root)).await?);
        let right = Client::direct(target.as_ref().ok_or("target")?.files().owner());
        clients.push(right.clone());
        // No item_pair here: the persisted enabled production pair restores itself.
        let complete = wait_state(&right, &left.item_state(evidence::space()).await?).await?;
        check(
            complete.epoch == gap.epoch && complete.peer_id == gap.peer_id,
            "same-root replica changed",
        )?;
        bodies::verify(&right, &recipes, &proofs, false).await?;
        check(
            metrics.payload_calls() == 0,
            "organization-only sync loaded text",
        )?;
        let began = Instant::now();
        while metrics.dropped_ack.load(Ordering::SeqCst) == 0 {
            check(
                began.elapsed() < Duration::from_secs(60),
                "real ACK drop was not observed",
            )?;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        for recipe in &recipes[..2] {
            right
                .item_body_select(SelectItemBody {
                    key: bodies::key(recipe),
                    selected: true,
                })
                .await?;
        }
        wait_text(&right, &recipes, &proofs).await?;
        scenario::pair(&right, &url, &token, &run_id, false).await?;
        check(
            scenario::peer(&right, &run_id).await? == "Disabled",
            "disable did not close old session",
        )?;
        let disabled = right.item_state(evidence::space()).await?;
        let old_proofs = proofs.clone();
        for revision in 1..=2 {
            for (i, recipe) in recipes[..2].iter().enumerate() {
                proofs[i] = bodies::edit(&left, recipe, revision, &run_id, &mut log, &stop).await?;
            }
        }
        library
            .apply(
                "offline-title".into(),
                None,
                vec![ItemMutation::SetTitle {
                    item: ItemRef::Id(root.clone()),
                    title: "offline".into(),
                }],
            )
            .await?;
        check(
            right.item_state(evidence::space()).await? == disabled,
            "disabled metadata advanced",
        )?;
        bodies::verify(&right, &recipes, &old_proofs, true).await?;
        right.close().await;
        target.as_ref().ok_or("target")?.close().await?;
        target = Some(TroveHost::open(config(&target_root)).await?);
        let right = Client::direct(target.as_ref().ok_or("target")?.files().owner());
        clients.push(right.clone());
        check(
            !scenario::persisted_pair(
                &target.as_ref().ok_or("target")?.files().owner(),
                &url,
                &run_id,
            )
            .await?
            .enabled,
            "disabled pairing did not persist",
        )?;
        check(
            right.item_state(evidence::space()).await? == disabled,
            "disabled reopen changed cursor",
        )?;
        bodies::verify(&right, &recipes, &old_proofs, true).await?;
        scenario::pair(&right, &url, &token, &run_id, true).await?;
        let settled = wait_state(&right, &left.item_state(evidence::space()).await?).await?;
        wait_text(&right, &recipes, &proofs).await?;
        check(settled.epoch == gap.epoch, "catchup replaced target")?;
        let target_library = Library::local(
            target.as_ref().ok_or("target")?.files().owner(),
            evidence::space().workspace_id,
        );
        check(
            target_library.get(root.clone()).await? == library.get(root.clone()).await?,
            "metadata projection differs",
        )?;
        check(
            target_library
                .children(Some(root.clone()), String::new(), 128)
                .await?
                == library.children(Some(root), String::new(), 128).await?,
            "directory identity/order differs",
        )?;
        right.close().await;
        target.as_ref().ok_or("target")?.close().await?;
        target = Some(TroveHost::open(config(&target_root)).await?);
        let right = Client::direct(target.as_ref().ok_or("target")?.files().owner());
        clients.push(right.clone());
        check(
            right.item_state(evidence::space()).await? == settled,
            "final reopen changed local epoch/cursor",
        )?;
        bodies::verify(&right, &recipes, &proofs, true).await?;
        right.close().await;
        left.close().await;
        Ok(())
    }
    .await;
    let mut cleanup = Vec::new();
    for client in clients {
        client.close().await;
    }
    if let Some(target) = target {
        if let Err(e) = target.close().await {
            cleanup.push(e.to_string());
        }
        if let Err(e) = target.close().await {
            cleanup.push(e.to_string());
        }
    }
    if let Some(service) = service {
        cleanup.extend(service.close().await);
    }
    if let Err(e) = source.close().await {
        cleanup.push(e.to_string());
    }
    if let Err(e) = source.close().await {
        cleanup.push(e.to_string());
    }
    assert!(
        result.is_ok() && cleanup.is_empty(),
        "primary: {:?}; cleanup: {cleanup:?}",
        result.err().map(|e| e.to_string())
    );
}
