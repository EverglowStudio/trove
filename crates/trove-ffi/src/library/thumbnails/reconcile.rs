//! A single current-anchor query, followed by full source/publication proofs.
use super::{
    control::verify_file,
    rows::{Result, same_source},
};
use crate::library::{
    LIBRARY_PAGE_SIZE, LibraryEntry, LibraryError,
    directory::{Intent, Loaded, Query, same_stamp},
    runtime::{Backing, Shared, entry},
};
use rust_runtime::BoxFuture;
use rust_state::{Input, TaskId};
use std::sync::Arc;
use trove_core::library::{ItemChildrenAnchor, Library};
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
    id: TaskId,
    result: Result<Loaded>,
}

pub(in crate::library) fn start(
    shared: &Arc<Shared>,
    library: &Arc<Library>,
    client: &Client,
    backing: &Arc<Backing>,
) -> Option<BoxFuture<'static, Validated>> {
    let (id, parent, anchor, rows) = {
        let mut state = shared.lock();
        if !state.directory().validate {
            return None;
        }
        let (id, Query::Window { parent, anchor }) = shared
            .dispatch(&mut state, Input::Send(Intent::Validate))
            .ok()??
        else {
            return None;
        };
        let rows = state
            .thumbnails
            .state()
            .rows
            .iter()
            .map(|row| RowProof {
                id: row.id,
                source: row.source.clone(),
                output: state.thumbnails.outputs.get(&row.id).map(|output| {
                    (
                        output.inner.published_item.clone(),
                        output.inner.published_file.clone(),
                    )
                }),
            })
            .collect();
        (id, parent, anchor, rows)
    };
    let (library, client, backing) = (library.clone(), client.clone(), backing.clone());
    Some(Box::pin(async move {
        Validated {
            id,
            result: read(&library, &client, &backing, parent, anchor, rows).await,
        }
    }))
}

async fn read(
    library: &Library,
    client: &Client,
    backing: &Backing,
    parent: Option<String>,
    anchor: Option<LibraryEntry>,
    rows: Vec<RowProof>,
) -> Result<Loaded> {
    backing.verify_pairing_live(&library.space()).await?;
    let before = library.state().await?;
    backing.verify_pairing_live(&library.space()).await?;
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
                backing,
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
                verify_file(client, backing, &library.space(), item, file).await?;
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
    backing.verify_pairing_live(&library.space()).await?;
    let after = library.state().await?;
    if !same_stamp(&before, &after) {
        return Err(LibraryError::NotReady);
    }
    Ok(Loaded {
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
    let _ = shared.dispatch(
        &mut shared.lock(),
        Input::Receive {
            id: proof.id,
            reply: proof.result,
        },
    );
}
