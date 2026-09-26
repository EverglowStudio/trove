//! A single current-anchor query, followed by full source/publication proofs.
use super::{
    control::verify_file,
    window::{Result, same_source},
};
use crate::library::{
    LIBRARY_PAGE_SIZE, LibraryEntry, LibraryError,
    runtime::{Shared, entry},
};
use std::sync::Arc;
use trove_core::library::{ItemChildrenAnchor, ItemSpaceState, Library};
use uniffi::async_runtime::BoxFuture;
use weft_core::{
    ErrorCode,
    client::Client,
    items::{ItemFile, ItemList},
};

struct RowProof {
    id: u64,
    source: LibraryEntry,
    output: Option<(String, ItemFile)>,
}
pub(in crate::library) struct Validated {
    pub generation: u64,
    pub navigation: u64,
    result: Result<Page>,
}
struct Page {
    entries: Vec<LibraryEntry>,
    through: String,
    has_more: bool,
    stamp: ItemSpaceState,
    rows: Vec<(u64, Result<LibraryEntry>)>,
}

pub(in crate::library) fn same_stamp(a: &ItemSpaceState, b: &ItemSpaceState) -> bool {
    a.epoch == b.epoch && a.change_head == b.change_head && a.applied_version == b.applied_version
}

pub(in crate::library) fn mark_pending(shared: &Shared) {
    let mut state = shared.lock();
    if state.view.closing {
        return;
    }
    state.window.generation = state.window.generation.saturating_add(1);
    state.window.needed = true;
    state.thumbnails.pending = true;
    state.view.loading = true;
    state.view.through.clear();
    state.view.has_more = false;
    state.view.error = None;
    shared.publish(&state);
}

pub(in crate::library) fn start(
    shared: &Arc<Shared>,
    library: &Arc<Library>,
    client: &Client,
) -> Option<BoxFuture<'static, Validated>> {
    let (generation, navigation, parent, anchor, rows) = {
        let mut state = shared.lock();
        if state.view.closing || !state.window.needed {
            return None;
        }
        state.window.needed = false;
        let rows = state
            .thumbnails
            .rows
            .iter()
            .map(|row| RowProof {
                id: row.id,
                source: row.source.clone(),
                output: row.output.as_ref().map(|output| {
                    (
                        output.inner.published_item.clone(),
                        output.inner.published_file.clone(),
                    )
                }),
            })
            .collect();
        (
            state.window.generation,
            state.navigation_epoch,
            state.view.parent_item_id.clone(),
            state.window.anchor.clone(),
            rows,
        )
    };
    let (library, client) = (library.clone(), client.clone());
    Some(Box::pin(async move {
        Validated {
            generation,
            navigation,
            result: read(&library, &client, parent, anchor, rows).await,
        }
    }))
}

async fn read(
    library: &Library,
    client: &Client,
    parent: Option<String>,
    anchor: Option<LibraryEntry>,
    rows: Vec<RowProof>,
) -> Result<Page> {
    let before = library.state().await?;
    let page = query(library, parent, anchor).await?;
    if page.entries.len() > LIBRARY_PAGE_SIZE as usize {
        return Err(LibraryError::Integrity);
    }
    let entries: Vec<_> = page.entries.into_iter().map(entry).collect();
    let mut validated = Vec::with_capacity(rows.len());
    for row in rows {
        let result = async {
            let source = entries
                .iter()
                .find(|entry| same_source(entry, &row.source))
                .ok_or(LibraryError::VersionChanged)?;
            let file = source.file.as_ref().ok_or(LibraryError::Integrity)?;
            verify_file(
                client,
                &library.space(),
                &source.item_id,
                &ItemFile {
                    hash: file.hash.clone(),
                    size: file.size,
                    media_type: file.media_type.clone(),
                },
            )
            .await?;
            if let Some((item, file)) = &row.output {
                verify_file(client, &library.space(), item, file).await?;
            }
            Ok(source.clone())
        }
        .await;
        if let Err(error) = result.as_ref()
            && *error != LibraryError::VersionChanged
        {
            // A failed metadata read is not evidence of an obsolete generation.
            // Preserve unknown, database and non-anchor NotFound failures.
            return Err(*error);
        }
        validated.push((row.id, result));
    }
    let after = library.state().await?;
    if !same_stamp(&before, &after) {
        return Err(LibraryError::NotReady);
    }
    Ok(Page {
        entries,
        through: page.through,
        has_more: page.has_more,
        stamp: after,
        rows: validated,
    })
}

async fn query(
    library: &Library,
    parent: Option<String>,
    anchor: Option<LibraryEntry>,
) -> Result<ItemList> {
    let Some(anchor) = anchor else {
        // An empty window has no displayed position to preserve.
        return library
            .children(parent, String::new(), LIBRARY_PAGE_SIZE)
            .await
            .map_err(Into::into);
    };
    let anchor = match parent {
        Some(parent_id) => ItemChildrenAnchor::Entry {
            parent_id,
            entry_id: anchor.entry_id.ok_or(LibraryError::Integrity)?,
        },
        None => ItemChildrenAnchor::Root {
            item_id: anchor.item_id,
        },
    };
    // Only this endpoint's NotFound means the live anchor disappeared. Source,
    // publication, state and database failures keep their actual classification.
    library
        .children_window(anchor, LIBRARY_PAGE_SIZE)
        .await
        .map_err(|error| {
            if error.code == ErrorCode::NotFound {
                LibraryError::VersionChanged
            } else {
                error.into()
            }
        })
}

pub(in crate::library) fn commit(shared: &Shared, proof: Validated) {
    let mut state = shared.lock();
    if state.view.closing
        || state.navigation_epoch != proof.navigation
        || state.window.generation != proof.generation
    {
        return;
    }
    match proof.result {
        Ok(page) => {
            let Some(revision) = state.view.revision.checked_add(1) else {
                state.view.error = Some(LibraryError::Worker);
                shared.publish(&state);
                return;
            };
            state.view.revision = revision;
            state.view.entries = page.entries;
            state.view.through = page.through;
            state.view.has_more = page.has_more;
            state.view.loading = false;
            state.view.error = None;
            state.window.stamp = Some(page.stamp);
            state.window.anchor = state.view.entries.first().cloned();
            state.thumbnails.revision = revision;
            state.thumbnails.pending = false;
            for (id, result) in page.rows {
                match result {
                    Ok(source) => {
                        if let Some(row) = state.thumbnails.rows.iter_mut().find(|row| row.id == id)
                        {
                            row.source = source;
                        }
                    }
                    Err(error) => state.thumbnails.fail_row(id, error),
                }
            }
        }
        Err(LibraryError::NotReady) => {
            // A concrete namespace mutation invalidated this proof. Coalesce one
            // fresh request; never restart a cursor or spin within the read future.
            state.window.needed = true;
        }
        Err(error) => {
            state.view.loading = false;
            state.view.error = Some(error);
            state.thumbnails.pending = true;
            let ids: Vec<_> = state.thumbnails.rows.iter().map(|row| row.id).collect();
            for id in ids {
                state.thumbnails.fail_row(id, error);
            }
        }
    }
    shared.publish(&state);
}
