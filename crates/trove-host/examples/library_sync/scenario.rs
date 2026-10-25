use super::{
    Result, Stop, audit, bodies, check,
    evidence::{self, Corpus},
    io,
};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use trove_core::library::Library;
use weft_core::{client::Client, items::*, proto::weft::items::v1 as pb, service::Owner};
use weft_storage::pairings::{PairingRoute, PairingState};

#[derive(Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub state: ItemSpaceState,
    pub witnesses: audit::Witnesses,
    pub bodies: Vec<bodies::Proof>,
    pub organization_receipts: Vec<ItemBatchReceipt>,
}

pub async fn snapshot(
    owner: &Arc<Owner>,
    client: &Client,
    corpus: &Corpus,
    offline: bool,
    organization_receipts: Vec<ItemBatchReceipt>,
) -> Result<Snapshot> {
    let mut bodies = Vec::new();
    for (i, recipe) in corpus.recipes.iter().enumerate() {
        let value = client.item_body_get(bodies::key(recipe)).await?;
        check(!value.state.selected, "source selection leaked")?;
        bodies.push(bodies::proof(
            recipe,
            if offline && i < 2 { 33 } else { 0 },
            &value,
        )?);
    }
    Ok(Snapshot {
        state: client.item_state(evidence::space()).await?,
        witnesses: audit::witnesses(owner, corpus).await?,
        bodies,
        organization_receipts,
    })
}

pub async fn prepare(
    owner: &Arc<Owner>,
    client: &Client,
    corpus: &Corpus,
    output: &Path,
    stop: &Stop,
) -> Result<Snapshot> {
    audit::original(owner, corpus).await?;
    let mut log = io::fresh(&output.join("body-prepare.ndjson"))?;
    for recipe in &corpus.recipes {
        bodies::edit(client, recipe, 0, &corpus.run_id, &mut log, stop).await?;
    }
    let result = snapshot(owner, client, corpus, false, Vec::new()).await?;
    check(
        result.state == corpus.original,
        "body preparation changed organization",
    )?;
    io::write(&output.join("prepared.json"), &result)?;
    Ok(result)
}

pub async fn offline(
    owner: &Arc<Owner>,
    client: &Client,
    corpus: &Corpus,
    output: &Path,
    stop: &Stop,
) -> Result<Snapshot> {
    let prior: Snapshot = io::read(&output.join("prepared.json"), 1024 * 1024)?;
    check(
        client.item_state(evidence::space()).await? == prior.state,
        "source changed before offline commands",
    )?;
    let mut log = io::fresh(&output.join("offline-commands.ndjson"))?;
    for revision in 1..=33 {
        for recipe in &corpus.recipes[..2] {
            bodies::edit(client, recipe, revision, &corpus.run_id, &mut log, stop).await?;
        }
    }
    let library = Library::local(owner.clone(), evidence::space().workspace_id);
    let commands = [
        (
            "cross-shard",
            vec![
                ItemMutation::SetTitle {
                    item: ItemRef::Id(corpus.root_id.clone()),
                    title: "P21 P11 offline root".into(),
                },
                ItemMutation::SetTitle {
                    item: ItemRef::Id(corpus.cold.summary.id.clone()),
                    title: "P21 P11 offline cold item".into(),
                },
            ],
        ),
        (
            "move",
            vec![ItemMutation::MoveEdge {
                edge_id: corpus.moved.id.clone(),
                parent: ItemRef::Id(corpus.root_id.clone()),
                order: ItemOrderTarget::Start,
            }],
        ),
        (
            "reorder",
            vec![ItemMutation::ReorderEdge {
                edge_id: corpus.moved.id.clone(),
                order: ItemOrderTarget::End,
            }],
        ),
    ];
    let mut receipts = Vec::new();
    for (name, mutations) in commands {
        stop.check()?;
        let command_id = format!("p21-{}-{name}", corpus.run_id);
        let before = library.state().await?;
        let apply_at = Instant::now();
        let result = library
            .apply(
                command_id.clone(),
                Some(before.applied_version.clone()),
                mutations.clone(),
            )
            .await?;
        let apply_ms = super::ms(apply_at);
        check(
            result.receipt.applied
                && result.receipt.durable
                && !result.receipt.duplicate
                && result.state.pending == 0
                && result.state.head == before.head + 1
                && result.state.change_head == before.change_head + 1,
            "offline organization receipt",
        )?;
        let retry_at = Instant::now();
        let duplicate = library
            .apply(
                command_id.clone(),
                Some(before.applied_version),
                mutations.clone(),
            )
            .await?;
        let retry_ms = super::ms(retry_at);
        check(
            duplicate.receipt.applied
                && duplicate.receipt.durable
                && duplicate.receipt.duplicate
                && duplicate.receipt.batch_id == result.receipt.batch_id
                && duplicate.receipt.sequence == result.receipt.sequence
                && duplicate.state == result.state,
            "offline command replay changed receipt/state",
        )?;
        let manifest = client
            .item_manifest(GetItemManifest {
                space: evidence::space(),
                batch_id: result.receipt.batch_id.clone(),
            })
            .await?
            .ok_or("committed manifest missing")?;
        if name == "cross-shard" {
            check(
                manifest.parts.len() >= 2,
                "offline witness did not cross actual shards",
            )?;
        }
        io::line(
            &mut log,
            &json!({"kind":"organization","command_id":command_id,
            "mutations":mutations,"receipt":result.receipt,"retry_receipt":duplicate.receipt,
            "state":result.state,"manifest_parts":manifest.parts.len(),
            "apply_ms":apply_ms,"retry_ms":retry_ms}),
        )?;
        receipts.push(result.receipt);
    }
    let result = snapshot(owner, client, corpus, true, receipts).await?;
    check(
        result.state.item_count == evidence::ITEMS
            && result.state.edge_count == evidence::EDGES
            && result.state.epoch == corpus.original.epoch
            && result.state.peer_id == corpus.original.peer_id
            && result.state.head == corpus.original.head + 3,
        "offline scope/identity/counts",
    )?;
    let moved = &result.witnesses.edges[0];
    check(
        moved.id == corpus.moved.id
            && moved.child == corpus.moved.child
            && moved.parent == corpus.root_id
            && moved.name == corpus.moved.name,
        "move/reorder changed immutable Entry identity",
    )?;
    // Check the complete target directory order independently of mutation latency.
    let order_at = Instant::now();
    let mut after = String::new();
    let mut last = None;
    let mut count = 0_u64;
    loop {
        stop.check()?;
        let page = library
            .children(Some(corpus.root_id.clone()), after.clone(), 128)
            .await?;
        for entry in page.entries {
            count += 1;
            last = entry.edge;
        }
        check(count <= evidence::EDGES, "offline directory count")?;
        if !page.has_more {
            break;
        }
        check(page.through != after, "offline order cursor")?;
        after = page.through;
    }
    check(last.as_ref() == Some(moved), "offline End order witness")?;
    io::line(
        &mut log,
        &json!({"kind":"directory_order_check","entries":count,
        "elapsed_ms":super::ms(order_at),"last":last,
        "boundary":"Separate directory verification after the three timed mutations; not the full million projection."}),
    )?;
    io::write(&output.join("offline.json"), &result)?;
    Ok(result)
}

pub async fn pair(
    client: &Client,
    url: &str,
    token: &str,
    run_id: &str,
    enabled: bool,
) -> Result<pb::PeerStatus> {
    let id = format!("p21-{run_id}");
    let status = client
        .item_pair(pb::PairRequest {
            pairing_id: id.clone(),
            scope: Some(pb::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: evidence::space().workspace_id,
                ..Default::default()
            })
            .into(),
            base_url: url.into(),
            bearer_token: token.into(),
            ssh_loopback: true,
            enabled,
            ..Default::default()
        })
        .await?;
    check(
        status.pairing_id == id && status.peer == url,
        "Pair returned a different pairing identity or endpoint",
    )?;
    Ok(status)
}

pub async fn peer(client: &Client, run_id: &str) -> Result<String> {
    let id = format!("p21-{run_id}");
    let request = pb::PeerRequest {
        pairing_id: id.clone(),
        scope: Some(pb::ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: evidence::space().workspace_id,
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    let mut watch = client.item_watch_peer(request);
    let status = watch.next().await.ok_or("peer watch ended")??;
    drop(watch);
    check(
        status.pairing_id == id,
        "WatchPeer returned a different pairing identity",
    )?;
    Ok(status.phase)
}

/// Disabled records persist without a restored in-memory peer session. Read the
/// exact record through this Host's Owner; never turn WatchPeer NotFound into Disabled.
pub async fn persisted_pair(owner: &Owner, url: &str, run_id: &str) -> Result<PairingState> {
    let scope = evidence::space();
    let key = scope.clone();
    let id = format!("p21-{run_id}");
    let lookup_id = id.clone();
    let state = owner
        .storage(move |store| {
            Box::pin(async move {
                // Only the credential-free state crosses the actor boundary.
                Ok(store
                    .pairing_get(&key.app_id, &key.workspace_id, &lookup_id)
                    .await
                    .map(|record| record.map(|record| record.state())))
            })
        })
        .await??
        .ok_or("persisted pairing record missing after reopen")?;
    check(
        state.id == id
            && state.app_id == scope.app_id
            && state.workspace_id == scope.workspace_id
            && state.base_url == url
            && state.route == PairingRoute::SshLoopback,
        "persisted pairing identity/endpoint/route mismatch",
    )?;
    Ok(state)
}

pub fn converged(actual: &ItemSpaceState, expected: &ItemSpaceState) -> bool {
    actual.key == expected.key
        && actual.pending == 0
        && expected.pending == 0
        && actual.applied_version == expected.applied_version
        && actual.item_count == expected.item_count
        && actual.edge_count == expected.edge_count
}

pub async fn wait_organization(
    owner: &Arc<Owner>,
    expected: &Snapshot,
    began: Instant,
    limit: Duration,
    stop: &Stop,
) -> Result<Value> {
    let library = Library::local(owner.clone(), evidence::space().workspace_id);
    let mut first_page = None;
    let mut polls = 0_u64;
    loop {
        stop.check()?;
        check(
            began.elapsed() <= limit,
            "operator wait limit reached; no performance PASS",
        )?;
        let state = owner.item_state(evidence::space()).await?;
        polls += 1;
        if first_page.is_none() {
            let at = Instant::now();
            let page = library.children(None, String::new(), 128).await?;
            if !page.entries.is_empty() {
                first_page = Some(json!({"since_start_ms":super::ms(began),
                    "query_ms":super::ms(at),"page":page,"state":state,
                    "boundary":"First observed real root page; may be partially synchronized."}));
            }
        }
        if converged(&state, &expected.state) {
            return Ok(
                json!({"state":state,"frontier_ms":super::ms(began),"state_polls":polls,
                "first_page":first_page,"boundary":"item_state may perform bounded recovery. Full graph and body checks excluded."}),
            );
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

pub async fn wait_bodies(
    client: &Client,
    corpus: &Corpus,
    expected: &Snapshot,
    began: Instant,
    limit: Duration,
    stop: &Stop,
) -> Result<Value> {
    let mut polls = 0_u64;
    loop {
        stop.check()?;
        check(began.elapsed() <= limit, "operator body wait limit reached")?;
        let mut ready = true;
        for proof in &expected.bodies[..2] {
            let state = client.item_body_state(proof.key.clone()).await?;
            ready &= state.availability == ItemBodyAvailability::Ready
                && state.pending == 0
                && state.applied_version == proof.applied_version;
        }
        polls += 1;
        if ready {
            let states = bodies::verify(client, &corpus.recipes, &expected.bodies, true).await?;
            return Ok(json!({"states":states,"body_ms":super::ms(began),"state_polls":polls}));
        }
        let never = client.item_body_get(expected.bodies[2].key.clone()).await?;
        check(
            !never.state.selected && never.text.is_none() && never.state.head == 0,
            "never-selected payload appeared while waiting",
        )?;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

pub async fn changes(
    client: &Client,
    previous: &ItemSpaceState,
    expected: &Snapshot,
) -> Result<Value> {
    let mut after = previous.change_head;
    let mut seen = Vec::new();
    loop {
        let page = client
            .item_changes(PageItems {
                space: evidence::space(),
                epoch: Some(previous.epoch.clone()),
                after,
                limit: 128,
            })
            .await?;
        check(
            converged(&page.state, &expected.state),
            "change cursor not at settled organization",
        )?;
        for entry in page.entries {
            check(entry.sequence == after + 1, "applied change sequence gap")?;
            after = entry.sequence;
            seen.push(entry.batch_id);
            check(
                seen.len() <= expected.organization_receipts.len(),
                "unexpected offline applied operation",
            )?;
        }
        if !page.has_more {
            break;
        }
        check(page.through == after, "applied cursor stalled")?;
    }
    let expected_ids: Vec<_> = expected
        .organization_receipts
        .iter()
        .map(|r| r.batch_id.clone())
        .collect();
    check(
        seen == expected_ids,
        "applied changes did not match actual offline receipts",
    )?;
    Ok(json!({"epoch":previous.epoch,"from":previous.change_head,"through":after,"batch_ids":seen}))
}
