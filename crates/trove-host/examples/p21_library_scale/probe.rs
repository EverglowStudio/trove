use super::{
    Args, Result, Stop, check,
    disk::IdMap,
    observe::{self, Directory, EdgeFact, Parents, Probe, Seed},
};
use serde_json::{Value, json};
use std::time::Instant;
use trove_core::library::Library;
use trove_host::TroveHost;
use weft_core::{ErrorCode, items::*, service::Owner};

fn ordered(previous: &mut Option<(String, String)>, edge: &ItemEdge) -> Result<()> {
    let next = (edge.position.clone(), edge.id.clone());
    check(
        !edge.position.is_empty()
            && edge
                .position
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'A'..=b'F').contains(&b)),
        "canonical Entry position",
    )?;
    check(
        previous.as_ref().is_none_or(|p| p < &next),
        "Entry keyset order/duplicate",
    )?;
    *previous = Some(next);
    Ok(())
}

async fn directory(library: &Library, expected: &Directory, stop: &Stop) -> Result<Value> {
    let mut after = String::new();
    let mut offset = 0usize;
    let mut previous = None;
    let mut pages = Vec::new();
    loop {
        stop.check()?;
        let at = Instant::now();
        let page = library
            .children(Some(expected.id.clone()), after.clone(), 128)
            .await?;
        let elapsed = observe::ms(at);
        let end = (offset + 128).min(expected.first.len());
        check(
            page.entries.len() == end - offset,
            "directory witness cardinality",
        )?;
        for (entry, fact) in page.entries.iter().zip(&expected.first[offset..end]) {
            let edge = entry.edge.as_ref().ok_or("missing Entry")?;
            check(
                EdgeFact::from(edge) == *fact && entry.item.id == fact.child && entry.item.alive,
                "directory Item/Entry/name identity",
            )?;
            ordered(&mut previous, edge)?;
        }
        check(
            page.has_more == (expected.count > end as u64),
            "directory has_more",
        )?;
        check(
            page.entries.is_empty() || page.through != after,
            "directory cursor stalled",
        )?;
        pages.push(json!({"after_index":offset,"entries":page.entries.len(),"has_more":page.has_more,"ms":elapsed}));
        offset = end;
        if offset >= expected.first.len() {
            break;
        }
        after = page.through;
    }
    Ok(
        json!({"input_ordinal":expected.ordinal,"parent_id":expected.id,"expected_total":expected.count,"pages":pages}),
    )
}

async fn parents(library: &Library, expected: &Parents, stop: &Stop) -> Result<Value> {
    let mut after = String::new();
    let mut offset = 0usize;
    let mut timings = Vec::new();
    loop {
        stop.check()?;
        let at = Instant::now();
        let page = library
            .parents(expected.id.clone(), after.clone(), 2)
            .await?;
        timings.push(observe::ms(at));
        let end = (offset + 2).min(expected.edges.len());
        check(page.entries.len() == end - offset, "parents cardinality")?;
        for (entry, expected) in page.entries.iter().zip(&expected.edges[offset..end]) {
            check(
                entry.item.id == expected.parent
                    && entry.item.alive
                    && entry.edge.as_ref().map(EdgeFact::from).as_ref() == Some(expected),
                "parents canonical identity/name",
            )?;
        }
        check(
            page.has_more == (end < expected.edges.len()),
            "parents has_more",
        )?;
        if !page.has_more {
            break;
        }
        check(page.through != after, "parents cursor stalled")?;
        after = page.through;
        offset = end;
    }
    Ok(
        json!({"input_ordinal":expected.ordinal,"item_id":expected.id,"edges":expected.edges.len(),"page_ms":timings}),
    )
}

pub async fn edge(library: &Library, child: &str, id: &str) -> Result<ItemEdge> {
    let page = library
        .parents(child.to_owned(), String::new(), 128)
        .await?;
    check(!page.has_more, "bounded mutation witness parents")?;
    page.entries
        .into_iter()
        .filter_map(|entry| entry.edge)
        .find(|edge| edge.id == id)
        .ok_or_else(|| "expected Entry absent".into())
}

async fn mutate(
    library: &Library,
    owner: &Owner,
    command: &str,
    mutation: ItemMutation,
    items: u64,
    edges: u64,
) -> Result<Value> {
    let state = library.state().await?;
    let before = observe::cache(owner).await?;
    let at = Instant::now();
    let result = library
        .apply(
            command.into(),
            Some(state.applied_version.clone()),
            vec![mutation.clone()],
        )
        .await?;
    let elapsed = observe::ms(at);
    observe::receipt(&result, false)?;
    check(
        result.created_items.is_empty() && result.created_edges.is_empty(),
        "edit unexpectedly created identities",
    )?;
    check(
        result.state.item_count == state.item_count
            && result.state.edge_count == state.edge_count
            && result.state.head == state.head + 1,
        "edit counts/history",
    )?;
    let after = observe::cache(owner).await?;
    let delta = observe::local_delta(&before, &after, items, edges)?;
    let retry_at = Instant::now();
    let duplicate = library
        .apply(
            command.into(),
            Some(state.applied_version),
            vec![mutation.clone()],
        )
        .await?;
    let retry_ms = observe::ms(retry_at);
    observe::receipt(&duplicate, true)?;
    check(
        duplicate.receipt.batch_id == result.receipt.batch_id
            && duplicate.receipt.sequence == result.receipt.sequence
            && library.state().await? == result.state,
        "retry changed receipt identity or state",
    )?;
    let after_retry = observe::cache(owner).await?;
    observe::local_delta(&after, &after_retry, 0, 0)?;
    Ok(
        json!({"command_id":command,"mutation":mutation,"receipt":result.receipt,"retry_receipt":duplicate.receipt,"apply_ms":elapsed,"retry_ms":retry_ms,"cache_delta":delta}),
    )
}

async fn tail(
    library: &Library,
    parent: &str,
    expected_count: u64,
    stop: &Stop,
) -> Result<ItemEdge> {
    let mut after = String::new();
    let mut count = 0;
    let mut last = None;
    let mut previous = None;
    loop {
        stop.check()?;
        let page = library
            .children(Some(parent.into()), after.clone(), 128)
            .await?;
        for entry in page.entries {
            let edge = entry.edge.ok_or("tail Entry")?;
            check(
                edge.parent == parent && edge.child == entry.item.id,
                "tail identity",
            )?;
            ordered(&mut previous, &edge)?;
            last = Some(edge);
            count += 1;
        }
        check(count <= expected_count, "tail duplicate/excess entries")?;
        if !page.has_more {
            break;
        }
        check(page.through != after, "tail cursor stalled")?;
        after = page.through;
    }
    check(count == expected_count, "tail missing entries")?;
    last.ok_or_else(|| "tail missing".into())
}

pub async fn run(host: &TroveHost, args: &Args, seed: &Seed, stop: &Stop) -> Result<Value> {
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), &seed.workspace_id);
    let initial_cache = observe::cache(&owner).await?;
    check(
        initial_cache.resident_docs == 0 && initial_cache.imports == 0,
        "strict reopen must start with empty organization cache",
    )?;
    check(
        library.state().await? == seed.state,
        "strict reopen lost space epoch/version/counts",
    )?;
    let mut map = IdMap::open(&args.evidence_root, "items", seed.limit)?;

    let mut after = String::new();
    let mut roots = Vec::new();
    let mut roots_ms = Vec::new();
    loop {
        stop.check()?;
        let at = Instant::now();
        let page = library.children(None, after.clone(), 1).await?;
        roots_ms.push(observe::ms(at));
        for entry in page.entries {
            check(
                entry.edge.is_none() && entry.item.alive,
                "root query must contain canonical Items",
            )?;
            roots.push(entry.item.id);
        }
        check(roots.len() <= seed.roots.len(), "unexpected root")?;
        if !page.has_more {
            break;
        }
        check(page.through != after, "root cursor stalled")?;
        after = page.through;
    }
    check(
        roots == seed.roots,
        "root identities differ from included input edges",
    )?;
    let mut directories = Vec::new();
    for expected in &seed.directories {
        directories.push(directory(&library, expected, stop).await?);
    }
    let mut parent_pages = Vec::new();
    for expected in &seed.parents {
        parent_pages.push(parents(&library, expected, stop).await?);
    }
    let queried_cache = observe::cache(&owner).await?;
    check(
        queried_cache.imports == 0
            && queried_cache.projected_items == 0
            && queried_cache.projected_edges == 0,
        "read-only probe loaded or projected CRDT shards",
    )?;

    let saved = &seed.first_command;
    let at = Instant::now();
    let retry = library
        .apply(saved.command_id.clone(), None, saved.mutations.clone())
        .await?;
    let seed_retry_ms = observe::ms(at);
    observe::receipt(&retry, true)?;
    check(
        retry.receipt.batch_id == saved.result.receipt.batch_id
            && retry.receipt.sequence == saved.result.receipt.sequence
            && retry.created_items == saved.result.created_items
            && retry.created_edges == saved.result.created_edges,
        "seed command/receipt did not survive a new process",
    )?;
    for (input, id) in &retry.created_items {
        let (mapped, command) = map.get(super::input::ordinal(input)?)?;
        check(
            mapped == *id && command == 1,
            "disk input/UUID/command mapping differs from durable receipt",
        )?;
    }
    check(
        library.state().await? == seed.state,
        "seed command replay changed state",
    )?;
    let after_retry = observe::cache(&owner).await?;
    check(
        after_retry.imports == 0,
        "duplicate seed command imported shards",
    )?;
    observe::local_delta(&queried_cache, &after_retry, 0, 0)?;

    let root = seed
        .directories
        .iter()
        .find(|d| d.ordinal == 0)
        .ok_or("root directory witness")?;
    let target = seed
        .directories
        .iter()
        .find(|d| d.ordinal == 1)
        .ok_or("move target witness")?;
    let original = root
        .first
        .iter()
        .find(|e| e.child != target.id && e.child != root.id)
        .ok_or("movable Entry")?;
    let anchor = target.first.first().ok_or("name collision anchor")?;
    let before_edge = edge(&library, &original.child, &original.id).await?;
    let mut events = Vec::new();
    stop.check()?;
    events.push(
        mutate(
            &library,
            &owner,
            "p21-probe-move",
            ItemMutation::MoveEdge {
                edge_id: original.id.clone(),
                parent: ItemRef::Id(target.id.clone()),
                order: ItemOrderTarget::Start,
            },
            0,
            1,
        )
        .await?,
    );
    let first = library
        .children(Some(target.id.clone()), String::new(), 1)
        .await?;
    check(
        first
            .entries
            .first()
            .and_then(|entry| entry.edge.as_ref())
            .is_some_and(|e| {
                e.id == original.id && e.child == original.child && e.name == original.name
            }),
        "MoveEdge Start did not preserve identity/name",
    )?;
    let mut expected_moved = EdgeFact::from(&before_edge);
    expected_moved.parent = target.id.clone();
    check(
        EdgeFact::from(&edge(&library, &original.child, &original.id).await?) == expected_moved,
        "move changed unrelated Entry fields",
    )?;

    stop.check()?;
    events.push(
        mutate(
            &library,
            &owner,
            "p21-probe-reorder",
            ItemMutation::ReorderEdge {
                edge_id: original.id.clone(),
                order: ItemOrderTarget::End,
            },
            0,
            1,
        )
        .await?,
    );
    let verify_at = Instant::now();
    let last = tail(&library, &target.id, target.count + 1, stop).await?;
    let end_verification_ms = observe::ms(verify_at);
    check(
        last.id == original.id && EdgeFact::from(&last) == expected_moved,
        "ReorderEdge End changed identity/name or failed to order",
    )?;

    stop.check()?;
    events.push(
        mutate(
            &library,
            &owner,
            "p21-probe-name-conflict",
            ItemMutation::SetEdgeName {
                edge_id: original.id.clone(),
                name: anchor.name.clone(),
            },
            0,
            1,
        )
        .await?,
    );
    let moved = edge(&library, &original.child, &original.id).await?;
    let collision_anchor = edge(&library, &anchor.child, &anchor.id).await?;
    expected_moved.name = anchor.name.clone();
    check(
        EdgeFact::from(&moved) == expected_moved
            && EdgeFact::from(&collision_anchor) == *anchor
            && moved.id != collision_anchor.id
            && moved.name == collision_anchor.name,
        "same-name Entries must retain separate identities",
    )?;

    stop.check()?;
    let (cold_id, _) = map.get(seed.limit - 1)?;
    let before_item = library.get(cold_id.clone()).await?;
    let title = format!("P21 cold update input-{:09}", seed.limit - 1);
    let cold = mutate(
        &library,
        &owner,
        "p21-probe-cold-title",
        ItemMutation::SetTitle {
            item: ItemRef::Id(cold_id.clone()),
            title: title.clone(),
        },
        1,
        0,
    )
    .await?;
    check(
        cold["cache_delta"]["imports"] == 1,
        "cold Item update must actually import its Item shard",
    )?;
    events.push(cold);
    let cold_item = library.get(cold_id).await?;
    let mut expected_item = before_item.clone();
    expected_item.summary.title = title;
    check(
        cold_item == expected_item,
        "cold title changed unrelated Item/body identity",
    )?;
    let final_state = library.state().await?;
    let conflict = library
        .apply(
            "p21-probe-stale-version".into(),
            Some(seed.state.applied_version.clone()),
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(cold_item.summary.id.clone()),
                title: "must not commit".into(),
            }],
        )
        .await;
    check(
        matches!(conflict, Err(ref e) if e.code == ErrorCode::Aborted),
        "stale version must explicitly conflict",
    )?;
    check(
        library.state().await? == final_state
            && library.get(cold_item.summary.id.clone()).await? == cold_item,
        "failed stale command changed state",
    )?;
    let final_cache = observe::cache(&owner).await?;
    observe::budget(&final_cache)?;
    let mut item_bag = seed.item_bag.clone();
    item_bag.replace(&before_item, &cold_item)?;
    let mut edge_bag = seed.edge_bag.clone();
    edge_bag.replace(&EdgeFact::from(&before_edge), &EdgeFact::from(&moved))?;
    let probe = Probe {
        state: final_state,
        item_bag,
        edge_bag,
        cold_item,
        moved,
        name_collision_anchor: collision_anchor,
    };
    disk_events(&args.evidence_root.join("probe-commands.json"), &events)?;
    Ok(
        json!({"probe":probe,"root_page_ms":roots_ms,"directory_pages":directories,"parent_pages":parent_pages,
            "seed_duplicate_receipt":retry.receipt,"seed_retry_ms":seed_retry_ms,"mutations":events,"reorder_full_target_verification_ms":end_verification_ms,
            "initial_cache":initial_cache,"after_read_only_cache":queried_cache,"final_cache":final_cache,
            "boundary":"No rebuild in this process. Query timers exclude assertion work. Tail traversal validates End separately from reorder latency. Name collision is an explicit probe mutation, not an invented input fact."
        }),
    )
}

fn disk_events(path: &std::path::Path, events: &[Value]) -> Result<()> {
    super::disk::write_json(path, &events)
}
