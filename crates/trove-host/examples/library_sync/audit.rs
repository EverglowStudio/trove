//! Full identity/order traversal is explicit and never part of a convergence poll.
use super::{
    Result, Stop, check,
    evidence::{self, Corpus},
    io,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use trove_core::library::Library;
use weft_core::{items::*, service::Owner};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Projection {
    pub items: u64,
    pub edges: u64,
    pub folders: u64,
    pub documents: u64,
    pub files: u64,
    pub descriptor_bytes: u64,
    pub ordered_projection_sha256: String,
}

pub async fn projection(owner: &Arc<Owner>, corpus: &Corpus, stop: &Stop) -> Result<Projection> {
    let library = Library::local(owner.clone(), evidence::space().workspace_id);
    let before = owner.item_state(evidence::space()).await?;
    let mapping = corpus.old_evidence_root.join("items.uuid-map");
    let mapping_hash = corpus
        .sidecar_hashes
        .get("items.uuid-map")
        .ok_or("UUID map proof")?;
    check(
        io::file_hash(&mapping)? == *mapping_hash,
        "UUID map changed before full check",
    )?;
    let mut map = io::IdMap::open(&mapping, evidence::ITEMS)?;
    let mut out = Projection {
        items: 0,
        edges: 0,
        folders: 0,
        documents: 0,
        files: 0,
        descriptor_bytes: 0,
        ordered_projection_sha256: String::new(),
    };
    let mut hash = Sha256::new();
    for first in (0..evidence::ITEMS).step_by(128) {
        stop.check()?;
        let mut ids = Vec::with_capacity(128);
        for ordinal in first..(first + 128).min(evidence::ITEMS) {
            ids.push(map.get(ordinal)?);
        }
        let key = evidence::space();
        let items = owner
            .storage(move |store| {
                Box::pin(async move {
                    let read: std::result::Result<Vec<Item>, ItemError> = async {
                        let mut items = Vec::with_capacity(ids.len());
                        for id in ids {
                            items.push(
                                store
                                    .item_get(&key, &id)
                                    .await?
                                    .ok_or(ItemError::NotFound)?,
                            );
                        }
                        Ok(items)
                    }
                    .await;
                    Ok(read)
                })
            })
            .await??;
        for item in items {
            check(item.summary.alive, "full check found deleted Item")?;
            out.items += 1;
            hash.update(serde_json::to_vec(&item)?);
            hash.update(b"\n");
            match item.summary.kind {
                ItemContentKind::Metadata
                    if item
                        .summary
                        .types
                        .iter()
                        .any(|t| t == weft_core::items::DIRECTORY_TYPE) =>
                {
                    out.folders += 1
                }
                ItemContentKind::Metadata => {
                    return Err("unexpected non-directory metadata in fixed corpus".into());
                }
                ItemContentKind::Text => {
                    out.documents += 1;
                    check(
                        item.body_ref.as_deref() == Some(item.summary.id.as_str()),
                        "body identity",
                    )?;
                }
                ItemContentKind::File => {
                    out.files += 1;
                    out.descriptor_bytes +=
                        item.summary.file.as_ref().ok_or("file descriptor")?.size;
                }
                ItemContentKind::Structured => {
                    return Err("unexpected message in fixed corpus".into());
                }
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
                    let edge = entry.edge.as_ref().ok_or("missing Entry identity")?;
                    check(
                        edge.parent == item.summary.id
                            && edge.child == entry.item.id
                            && edge.relation == weft_core::items::DIRECTORY_RELATION
                            && edge.types.is_empty()
                            && edge.alive
                            && edge.visible
                            && entry.item.alive
                            && !edge.position.is_empty(),
                        "full check Entry endpoints/visibility",
                    )?;
                    let order = (edge.position.clone(), edge.id.clone());
                    check(
                        previous.as_ref().is_none_or(|p| p < &order),
                        "Entry order/duplicate",
                    )?;
                    previous = Some(order);
                    hash.update(serde_json::to_vec(&entry)?);
                    hash.update(b"\n");
                    out.edges += 1;
                    check(out.edges <= evidence::EDGES, "excess Entries")?;
                }
                if !page.has_more {
                    break;
                }
                check(page.through != after, "directory cursor stalled")?;
                after = page.through;
            }
        }
    }
    check(
        out.items == evidence::ITEMS
            && out.edges == evidence::EDGES
            && out.folders == 10_000
            && out.documents == 99_000
            && out.files == 891_000
            && out.descriptor_bytes == 120_435_696_640,
        "full corpus counts",
    )?;
    check(
        owner.item_state(evidence::space()).await? == before,
        "organization changed during full check",
    )?;
    let key = evidence::space();
    let local = owner
        .storage(move |store| {
            Box::pin(async move { Ok(store.item_local_files(&key, "", 1).await) })
        })
        .await??;
    check(
        local.entries.is_empty() && !local.has_more,
        "unexpected file/CAS selection",
    )?;
    cache(owner).await?;
    check(
        io::file_hash(&mapping)? == *mapping_hash,
        "UUID map changed during full check",
    )?;
    out.ordered_projection_sha256 = format!("{:x}", hash.finalize());
    Ok(out)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Witnesses {
    pub items: Vec<Item>,
    pub edges: Vec<ItemEdge>,
    pub roots: Vec<String>,
}

pub async fn edge(library: &Library, child: &str, id: &str) -> Result<ItemEdge> {
    let mut after = String::new();
    loop {
        let page = library.parents(child.into(), after.clone(), 128).await?;
        for entry in page.entries {
            if let Some(edge) = entry.edge
                && edge.id == id
            {
                return Ok(edge);
            }
        }
        if !page.has_more {
            return Err("witness Entry missing".into());
        }
        check(page.through != after, "parents cursor stalled")?;
        after = page.through;
    }
}

pub async fn witnesses(owner: &Arc<Owner>, corpus: &Corpus) -> Result<Witnesses> {
    let library = Library::local(owner.clone(), evidence::space().workspace_id);
    let items = vec![
        library.get(corpus.root_id.clone()).await?,
        library.get(corpus.cold.summary.id.clone()).await?,
    ];
    let edges = vec![
        edge(&library, &corpus.moved.child, &corpus.moved.id).await?,
        edge(&library, &corpus.anchor.child, &corpus.anchor.id).await?,
    ];
    let mut after = String::new();
    let mut roots = Vec::new();
    loop {
        let page = library.children(None, after.clone(), 128).await?;
        for entry in page.entries {
            check(entry.edge.is_none() && entry.item.alive, "root identity")?;
            roots.push(entry.item.id);
        }
        check(roots.len() <= corpus.roots.len(), "unexpected root")?;
        if !page.has_more {
            break;
        }
        check(page.through != after, "root cursor stalled")?;
        after = page.through;
    }
    check(roots == corpus.roots, "original roots changed")?;
    Ok(Witnesses {
        items,
        edges,
        roots,
    })
}

pub async fn original(owner: &Arc<Owner>, corpus: &Corpus) -> Result<()> {
    let state = owner.item_state(evidence::space()).await?;
    evidence::original_state(&state)?;
    check(
        state == corpus.original,
        "original post-audit state changed",
    )?;
    let actual = witnesses(owner, corpus).await?;
    check(
        actual.items[1] == corpus.cold
            && actual.edges == vec![corpus.moved.clone(), corpus.anchor.clone()],
        "post-probe cold/move/reorder/name-collision witnesses changed",
    )?;
    Ok(())
}

pub async fn cache(owner: &Owner) -> Result<ItemCacheStats> {
    let stats = owner
        .storage(|store| Box::pin(async move { Ok(store.item_cache_stats()) }))
        .await?;
    check(
        stats.peak_docs <= MAX_ITEM_CACHE_DOCS
            && stats.peak_encoded_bytes <= MAX_ITEM_CACHE_BYTES
            && stats.candidate_peak_docs <= 8
            && stats.candidate_peak_encoded_bytes <= MAX_ITEM_ASSEMBLY_BYTES,
        "ordinary cache/candidate budget",
    )?;
    Ok(stats)
}

pub fn limits() -> Result<()> {
    check(
        MAX_ITEM_PAGE == 128
            && MAX_ITEM_MESSAGE == 6 * 1024 * 1024
            && MAX_ITEM_FRAGMENT_CHUNK_BYTES == 256 * 1024
            && MAX_ITEM_MUTATIONS == 1024
            && MAX_ITEM_CACHE_DOCS == 8
            && MAX_ITEM_CACHE_BYTES == 64 * 1024 * 1024
            && MAX_ITEM_MANIFEST_PARTS == 128
            && MAX_ITEM_CANDIDATE_BYTES == 256 * 1024 * 1024
            && MAX_ITEM_ASSEMBLY_BYTES == 64 * 1024 * 1024
            && MAX_ITEM_RECOVERY_OPERATIONS == 128,
        "compiled production budgets changed",
    )
}
