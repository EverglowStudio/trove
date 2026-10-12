use super::*;
use std::{sync::Arc, time::Duration};
use trove_management::Error;
use weft_core::{
    ConnectError,
    client::Client,
    files::{FileError, FileReader},
    items::GetItem,
    managed_files::ManagedFileError,
    peer::PeerScope,
    service::Owner,
};

pub(super) const CALL: Duration = Duration::from_secs(30);
pub(super) fn rpc(error: ConnectError) -> Error {
    Error::Plugin(weft_plugin_host::Error::Rpc(Arc::new(error)))
}
pub(super) fn cas(error: ManagedFileError) -> Error {
    match error {
        ManagedFileError::File(FileError::Cancelled) => {
            Error::Ingest(weft_ingest::Error::Cancelled)
        }
        ManagedFileError::File(FileError::Integrity(_) | FileError::Invalid(_)) => {
            rpc(ConnectError::data_loss("retention CAS integrity failed"))
        }
        ManagedFileError::File(FileError::Io(error))
            if error.kind() == std::io::ErrorKind::NotFound =>
        {
            rpc(ConnectError::not_found("retention CAS object missing"))
        }
        ManagedFileError::File(FileError::Remote(error)) => rpc(error),
        ManagedFileError::Capacity => Error::Capacity,
        ManagedFileError::Closed => Error::Closed,
        error => Error::Ingest(weft_ingest::Error::Cas(Arc::new(error))),
    }
}
pub(super) fn stop(cancel: &CancellationToken, shutdown: &CancellationToken) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(Error::Ingest(weft_ingest::Error::Cancelled));
    }
    if shutdown.is_cancelled() {
        return Err(Error::Closed);
    }
    Ok(())
}
pub(super) async fn metadata(owner: &Owner, request: &RetentionRequest) -> Result<()> {
    let file = &request.artifact.output;
    let state = owner.item_state(file.space().clone()).await.map_err(rpc)?;
    if state.key != *file.space() || !covers(&state.applied_version, &file.required_applied) {
        return Err(Error::Evidence("retention metadata fence not applied"));
    }
    if owner
        .item_get_file_meta(GetItem {
            space: file.space().clone(),
            item_id: file.item_id.clone(),
        })
        .await
        .map_err(rpc)?
        != file.file
    {
        return Err(Error::Conflict);
    }
    Ok(())
}
pub(super) async fn source(client: &Client, request: &RetentionRequest) -> Result<String> {
    tokio::time::timeout(CALL, async {
        let file = &request.artifact.output;
        let identity = client
            .peer_identity(PeerScope {
                app_id: file.space().app_id.clone(),
                workspace_id: file.space().workspace_id.clone(),
            })
            .await
            .map_err(rpc)?;
        if identity.node_id != request.artifact.key.execution_node_id
            || identity.app_id != file.space().app_id
            || identity.workspace_id != file.space().workspace_id
            || uuid::Uuid::parse_str(&identity.service_generation).is_err()
        {
            return Err(Error::Conflict);
        }
        let state = client.item_state(file.space().clone()).await.map_err(rpc)?;
        if state.key != *file.space()
            || state.epoch != request.space_epoch
            || !covers(&state.applied_version, &file.required_applied)
        {
            return Err(Error::Conflict);
        }
        let item = client
            .item_get(GetItem {
                space: file.space().clone(),
                item_id: file.item_id.clone(),
            })
            .await
            .map_err(rpc)?;
        if !item.summary.alive || item.summary.file.as_ref() != Some(&file.file) {
            return Err(Error::Conflict);
        }
        Ok(identity.service_generation)
    })
    .await
    .map_err(|_| {
        rpc(ConnectError::deadline_exceeded(
            "retention source check timed out",
        ))
    })?
}
pub(super) async fn bytes(owner: &Owner, request: &RetentionRequest) -> Result<FileReader> {
    let file = &request.artifact.output.file;
    let files = owner.files().map_err(rpc)?;
    // Keep the descriptor pin through full scan, final checks, and SQL commit.
    let reader = files.open_reader(&file.hash).await.map_err(cas)?;
    if reader.manifest().hash != file.hash || reader.manifest().size != file.size {
        return Err(rpc(ConnectError::data_loss(
            "retention exact manifest mismatch",
        )));
    }
    files.ready_path(&file.hash).await.map_err(cas)?;
    Ok(reader)
}
