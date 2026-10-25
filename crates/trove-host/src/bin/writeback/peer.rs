use super::{mismatch, types::PeerInstance};
use crate::host_support::Result;
use weft_core::{client::Client, items::ItemSpaceKey, peer::PeerScope};

pub async fn identify(client: &Client, space: &ItemSpaceKey, node: &str) -> Result<PeerInstance> {
    let value = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        client.peer_identity(PeerScope {
            app_id: space.app_id.clone(),
            workspace_id: space.workspace_id.clone(),
        }),
    )
    .await
    .map_err(|_| weft_core::ConnectError::deadline_exceeded("writeback peer probe timed out"))??;
    if value.app_id != space.app_id
        || value.workspace_id != space.workspace_id
        || value.node_id != node
        || !super::types::uuid(&value.service_generation)
    {
        return Err(mismatch());
    }
    Ok(PeerInstance {
        node_id: value.node_id,
        service_generation: value.service_generation,
    })
}

pub async fn require(client: &Client, space: &ItemSpaceKey, expected: &PeerInstance) -> Result<()> {
    if identify(client, space, &expected.node_id).await? != *expected {
        return Err(mismatch());
    }
    Ok(())
}
