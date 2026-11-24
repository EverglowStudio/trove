//! Explicit full traversal/raw reconstruction belongs only to this separate process.
use super::{
    Args, Result, Stop, check,
    disk::{self, Bag, IdMap},
    observe::{self, Counts, EdgeFact, Probe, Seed},
};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, time::Instant};
use trove_core::library::Library;
use trove_host::TroveHost;
use weft_core::{items::*, service::Owner};

#[derive(Debug, PartialEq, Serialize)]
struct Projection {
    items: Bag,
    edges: Bag,
    counts: Counts,
    initialized_body_headers: u64,
    ordered_projection_sha256: String,
}

async fn projection(
    library: &Library,
    owner: &Owner,
    seed: &Seed,
    args: &Args,
    stop: &Stop,
) -> Result<Projection> {
    let mut map = IdMap::open(&args.evidence_root, "items", seed.limit)?;
    let mut out = Projection {
        items: Bag::default(),
        edges: Bag::default(),
        counts: Counts::default(),
        initialized_body_headers: 0,
        ordered_projection_sha256: String::new(),
    };
    let mut digest = Sha256::new();
    for first in (0..seed.limit).step_by(128) {
        stop.check()?;
        let mut ids = Vec::new();
        for ordinal in first..(first + 128).min(seed.limit) {
            ids.push(map.get(ordinal)?.0);
        }
        let key = library.space();
        // Typed Store reads in the same product Owner, batched only to reduce actor
        // crossings. Never use FileHost::platform's different cache, or raw SQL.
        let (items, bodies) = owner
            .storage(move |store| {
                Box::pin(async move {
                    let operation: std::result::Result<_, ItemError> = async {
                        let mut items = Vec::new();
                        let mut bodies = 0;
                        for id in ids {
                            let item = store
                                .item_get(&key, &id)
                                .await?
                                .ok_or(ItemError::NotFound)?;
                            if item.summary.kind.has_body() {
                                let header = store
                                    .item_body_state(&ItemBodyKey {
                                        space: key.clone(),
                                        item_id: id.clone(),
                                    })
                                    .await?;
                                if header.availability != ItemBodyAvailability::Ready
                                    || header.selected
                                    || header.head != 1
                                    || header.pending != 0
                                    || item.body_ref.as_deref() != Some(&id)
                                {
                                    return Err(ItemError::Schema);
                                }
                                bodies += 1;
                            } else if item.body_ref.is_some() {
                                return Err(ItemError::Schema);
                            }
                            items.push(item);
                        }
                        Ok((items, bodies))
                    }
                    .await;
                    Ok(operation)
                })
            })
            .await??;
        out.initialized_body_headers += bodies;
        for item in items {
            check(item.summary.alive, "canonical Item unexpectedly deleted")?;
            disk::uuid(&item.summary.id)?;
            out.items.add(&item)?;
            digest.update(serde_json::to_vec(&item)?);
            digest.update(b"\n");
            match item.summary.kind {
                ItemContentKind::Metadata
                    if item
                        .summary
                        .types
                        .iter()
                        .any(|t| t == weft_core::items::DIRECTORY_TYPE) =>
                {
                    out.counts.folders += 1
                }
                ItemContentKind::Metadata => {
                    return Err("unexpected non-directory metadata in fixed corpus".into());
                }
                ItemContentKind::Text => out.counts.documents += 1,
                ItemContentKind::File => {
                    out.counts.files += 1;
                    out.counts.descriptor_bytes += item
                        .summary
                        .file
                        .as_ref()
                        .ok_or("audited file descriptor missing")?
                        .size;
                }
                ItemContentKind::Structured => return Err("unexpected audited message".into()),
            }
            if item.summary.kind != ItemContentKind::Metadata
                || !item
                    .summary
                    .types
                    .iter()
                    .any(|t| t == weft_core::items::DIRECTORY_TYPE)
            {
                continue;
            }
            let mut after = String::new();
            let mut previous = None;
            loop {
                stop.check()?;
                let page = library
                    .children(Some(item.summary.id.clone()), after.clone(), 128)
                    .await?;
                for entry in page.entries {
                    let edge = entry.edge.as_ref().ok_or("audit Entry missing")?;
                    check(
                        edge.parent == item.summary.id
                            && edge.child == entry.item.id
                            && edge.relation == weft_core::items::DIRECTORY_RELATION
                            && edge.types.is_empty()
                            && edge.visible
                            && edge.alive
                            && entry.item.alive
                            && !edge.position.is_empty(),
                        "audit Entry endpoints/visibility/position",
                    )?;
                    let position = (edge.position.clone(), edge.id.clone());
                    check(
                        previous.as_ref().is_none_or(|p| p < &position),
                        "audit Entry order or duplicate",
                    )?;
                    previous = Some(position);
                    out.edges.add(&EdgeFact::from(edge))?;
                    digest.update(serde_json::to_vec(&entry)?);
                    digest.update(b"\n");
                }
                check(
                    out.edges.count <= seed.state.edge_count,
                    "audit duplicate/excess Entries",
                )?;
                if !page.has_more {
                    break;
                }
                check(page.through != after, "audit cursor stalled")?;
                after = page.through;
            }
        }
    }
    let key = library.space();
    let local = owner
        .storage(move |store| {
            Box::pin(async move { Ok(store.item_local_files(&key, "", 1).await) })
        })
        .await??;
    check(
        local.entries.is_empty() && !local.has_more,
        "unexpected local file selection/availability",
    )?;
    check(
        out.counts == seed.counts
            && out.items.count == seed.state.item_count
            && out.edges.count == seed.state.edge_count
            && out.initialized_body_headers == seed.counts.documents,
        "canonical/edge/body counts differ from seed",
    )?;
    out.ordered_projection_sha256 = format!("{:x}", digest.finalize());
    Ok(out)
}

async fn history(
    owner: &Owner,
    state: &ItemSpaceState,
    seed: &Seed,
    args: &Args,
    stop: &Stop,
) -> Result<Value> {
    let mut item_map = IdMap::open(&args.evidence_root, "items", seed.limit)?;
    let mut edge_map = IdMap::open(&args.evidence_root, "edges", super::input::EDGES)?;
    let mut mapped_items = 0u64;
    let mut mapped_edges = 0u64;
    let mut cursor = 0u64;
    let mut operations = 0u64;
    let mut parts = 0u64;
    let mut chunks = 0u64;
    let mut fragment_bytes = 0u64;
    let mut manifest_json_bytes = 0u64;
    let mut shards = BTreeSet::new();
    let mut digest = Sha256::new();
    loop {
        stop.check()?;
        let key = state.key.clone();
        let epoch = state.epoch.clone();
        let page = owner
            .storage(move |store| {
                Box::pin(async move { Ok(store.item_page(&key, Some(&epoch), cursor, 128).await) })
            })
            .await??;
        check(page.state == *state, "history cursor changed state")?;
        for batch in page.entries {
            check(
                batch.sequence == operations + 1 && batch.batch_id == batch.manifest.batch_id,
                "history sequence/manifest identity",
            )?;
            operations += 1;
            for (input, id) in &batch.manifest.created_items {
                let (mapped, command) = item_map.get(super::input::ordinal(input)?)?;
                check(
                    mapped == *id
                        && command == batch.sequence
                        && batch.manifest.command_id == format!("p21-seed-items-{command}"),
                    "raw Item command/UUID mapping",
                )?;
                mapped_items += 1;
            }
            for (input, id) in &batch.manifest.created_edges {
                let ordinal = input
                    .strip_prefix("entry-")
                    .ok_or("raw Entry input identity")?
                    .parse()?;
                let (mapped, command) = edge_map.get(ordinal)?;
                check(
                    mapped == *id
                        && command == batch.sequence
                        && batch.manifest.command_id == format!("p21-seed-edges-{command}"),
                    "raw Entry command/UUID mapping",
                )?;
                mapped_edges += 1;
            }
            let json = serde_json::to_vec(&batch.manifest)?;
            manifest_json_bytes += json.len() as u64;
            digest.update(&json);
            digest.update(b"\n");
            for part in batch.manifest.parts {
                parts += 1;
                shards.insert(part.doc_id.clone());
                let mut offset = 0u32;
                let mut part_hash = blake3::Hasher::new();
                while offset < part.bytes {
                    stop.check()?;
                    let key = state.key.clone();
                    let batch_id = batch.batch_id.clone();
                    let doc = part.doc_id.clone();
                    let chunk = owner
                        .storage(move |store| {
                            Box::pin(async move {
                                Ok(store.item_fragment(&key, &batch_id, &doc, offset).await)
                            })
                        })
                        .await??
                        .ok_or("raw fragment missing")?;
                    check(
                        chunk.batch_id == batch.batch_id
                            && chunk.doc_id == part.doc_id
                            && chunk.offset == offset
                            && chunk.total_bytes == part.bytes
                            && chunk.hash == part.hash
                            && !chunk.bytes.is_empty()
                            && chunk.bytes.len() <= MAX_ITEM_FRAGMENT_CHUNK_BYTES,
                        "raw fragment metadata/bound",
                    )?;
                    offset = offset
                        .checked_add(chunk.bytes.len() as u32)
                        .ok_or("fragment offset overflow")?;
                    check(offset <= part.bytes, "raw fragment exceeds declared length")?;
                    part_hash.update(&chunk.bytes);
                    digest.update(&chunk.bytes);
                    fragment_bytes += chunk.bytes.len() as u64;
                    chunks += 1;
                }
                check(
                    part_hash.finalize().to_hex().as_str() == part.hash,
                    "raw fragment BLAKE3 mismatch",
                )?;
            }
        }
        if !page.has_more {
            break;
        }
        check(page.through > cursor, "raw cursor stalled")?;
        cursor = page.through;
    }
    check(operations == state.head, "history missing operations")?;
    check(
        mapped_items == seed.state.item_count && mapped_edges == seed.state.edge_count,
        "raw history/mapping cardinality",
    )?;
    Ok(
        json!({"operations":operations,"parts":parts,"shards":shards.len(),"chunks":chunks,"mapped_items":mapped_items,"mapped_edges":mapped_edges,"organization_fragment_payload_bytes":fragment_bytes,
            "reserialized_manifest_json_bytes":manifest_json_bytes,"history_sha256":format!("{:x}",digest.finalize()),
            "boundary":"Actual bounded typed fragment reads with complete part hashes. Logical history payload is not physical SQL/checkpoint/index bytes. Body history is not read."
        }),
    )
}

pub async fn run(host: &TroveHost, args: &Args, seed: &Seed, stop: &Stop) -> Result<Value> {
    let report: Value = disk::read_json(&args.evidence_root.join("probe.json"))?;
    check(
        report["status"] == "complete" && report["source"] == seed.source,
        "completed probe from same binary required",
    )?;
    let probe: Probe = serde_json::from_value(report["result"]["probe"].clone())?;
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), &seed.workspace_id);
    let initial_cache = observe::cache(&owner).await?;
    check(
        initial_cache.resident_docs == 0 && initial_cache.imports == 0,
        "audit must be a fresh process",
    )?;
    let state = library.state().await?;
    check(
        state == probe.state,
        "second strict reopen lost probe state",
    )?;
    check(
        library.get(probe.cold_item.summary.id.clone()).await? == probe.cold_item,
        "cold edit did not survive process reopen",
    )?;
    for expected in [&probe.moved, &probe.name_collision_anchor] {
        check(
            super::probe::edge(&library, &expected.child, &expected.id).await? == *expected,
            "Entry mutation/position lost across reopen",
        )?;
    }
    let at = Instant::now();
    let before = projection(&library, &owner, seed, args, stop).await?;
    let before_ms = observe::ms(at);
    check(
        before.items == probe.item_bag && before.edges == probe.edge_bag,
        "full canonical projection differs from original input plus exact probe edits",
    )?;
    let at = Instant::now();
    let raw = history(&owner, &state, seed, args, stop).await?;
    let raw_read_ms = observe::ms(at);
    check(
        observe::cache(&owner).await?.imports == 0,
        "projection/history audit reads imported organization shards",
    )?;
    stop.check()?;
    let key = library.space();
    let at = Instant::now();
    let rebuilt = owner
        .storage_write(move |store| {
            Box::pin(async move { Ok(store.item_rebuild_from_genesis(&key).await) })
        })
        .await??;
    let rebuild_ms = observe::ms(at);
    check(rebuilt == state, "raw rebuild changed epoch/version/counts")?;
    let at = Instant::now();
    let after = projection(&library, &owner, seed, args, stop).await?;
    let after_ms = observe::ms(at);
    check(
        before == after && library.state().await? == state,
        "raw reconstruction changed canonical Items, Entry order/names/properties, body headers or receipts",
    )?;
    let final_cache = observe::cache(&owner).await?;
    observe::budget(&final_cache)?;
    Ok(
        json!({"state":state,"projection":after,"history":raw,"initial_cache":initial_cache,"final_cache":final_cache,
            "timings":{"full_projection_before_ms":before_ms,"raw_history_read_hash_ms":raw_read_ms,"raw_rebuild_ms":rebuild_ms,"full_projection_after_ms":after_ms},
            "boundary":"Explicit maintenance audit on the original product root after probe. The separate probe never calls rebuild. Full traversal/audit costs are not reopen or query latency."
        }),
    )
}
