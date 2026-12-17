use super::*;
use serde_json::{Value, json};
use weft_plugin_sdk::incremental_discovery::Start;

pub const ARCHIVE: &str = "pair-archive";
pub const FEED: &str = "pair-feed";
pub const OLD: &str = "pair-older-file";
pub const NEW: &str = "pair-new-file";
pub const ARCHIVE_HEAD: &[u8] = b"archive-head";
pub const FEED_HEAD: &[u8] = b"feed-head";
pub const NEXT_HEAD: &[u8] = b"feed-next";
pub const CURSOR: &str = "older-page";
pub const CHUNK: usize = 32 * 1024;
pub const FIRST_CHUNKS: usize = 16;
pub const HISTORY_CHUNKS: usize = 48;
pub const FEED_CHUNKS: usize = 32;

pub(super) fn metadata(bytes: Vec<u8>) -> Vec<u8> {
    let mut metadata: Value = serde_json::from_slice(&bytes).unwrap();
    metadata["subscriptions"] = json!({"targets":[{
        "kind":"public_identity", "target_prefix":ARCHIVE,
        "continuous_history":true, "history_target":true
    }]});
    serde_json::to_vec(&metadata).unwrap()
}

pub(super) fn handles(target: &str) -> bool {
    matches!(target, ARCHIVE | FEED | OLD | NEW)
}

fn chunks(file: &str) -> u8 {
    match file {
        OLD => 64,
        NEW => 48,
        _ => panic!("unexpected pair file"),
    }
}

pub fn body(file: &str) -> Vec<u8> {
    let first = if file == OLD { 1 } else { 101 };
    (0..chunks(file))
        .flat_map(|index| std::iter::repeat_n(index + first, CHUNK))
        .collect()
}

fn target(id: &str) -> Target {
    let mut entry = Target {
        id: id.into(),
        display_name: id.into(),
        directory: matches!(id, ARCHIVE | FEED),
        version: "v1".into(),
        ..Default::default()
    };
    if !entry.directory {
        let author = if id == OLD { ARCHIVE } else { FEED };
        entry.display_name = format!("{id}.bin");
        entry.size = Some(u64::from(chunks(id)) * CHUNK as u64);
        entry.public_metadata = serde_json::to_vec(&json!({
            "author":{"external_id":{"namespace":"fixture","value":author}},
            "work":{"external_id":{"namespace":"fixture","value":id},"title":id},
            "media":{"external_id":{"namespace":"fixture","value":id},"name":entry.display_name,"kind":"file"}
        }))
        .unwrap();
    }
    entry
}

pub(super) async fn discover(
    call: Call,
    request: DiscoverRequest,
) -> Result<DiscoveryStream, ConnectError> {
    let mut frame = DiscoveryFrame {
        invocation: Some(call.invocation.clone()).into(),
        entry: Some(target(&request.target)).into(),
        sequence: 1,
        r#final: true,
        ..Default::default()
    };
    if !request.describe_only {
        frame.candidate_checkpoint = match (request.target.as_str(), &request.incremental.start) {
            (ARCHIVE, None) => ARCHIVE_HEAD.to_vec(),
            (FEED, None) => FEED_HEAD.to_vec(),
            (ARCHIVE, Some(Start::Backfill(range))) => {
                assert_eq!(range.after, b"trove.history.v1");
                assert_eq!(
                    serde_json::from_slice::<Value>(&range.through).unwrap(),
                    json!({"cursor":null,"since":null})
                );
                frame.targets.push(target(OLD));
                serde_json::to_vec(&json!({"cursor":CURSOR,"scanned":1})).unwrap()
            }
            (FEED, Some(Start::Checkpoint(head))) if head == FEED_HEAD => {
                progress_gate(&call, b'd').await?;
                frame.targets.push(target(NEW));
                NEXT_HEAD.to_vec()
            }
            _ => return Err(ConnectError::invalid_argument("unexpected pair discovery")),
        };
    }
    Ok(Box::pin(futures::stream::iter([Ok(frame)])))
}

pub(super) fn read(call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
    let id = request.target.id.clone();
    let bytes = body(&id);
    Ok(Box::pin(async_stream::try_stream! {
        for (index, chunk) in bytes.chunks_exact(CHUNK).enumerate() {
            yield ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: (index + 1) as u64,
                offset: (index * CHUNK) as u64,
                data: chunk.to_vec(),
                ..Default::default()
            };
            match (id.as_str(), index + 1) {
                (OLD, FIRST_CHUNKS) => progress_gate(&call, b'a').await?,
                (OLD, HISTORY_CHUNKS) => progress_gate(&call, b'c').await?,
                (NEW, FIRST_CHUNKS) => progress_gate(&call, b'b').await?,
                (NEW, FEED_CHUNKS) => progress_gate(&call, b'e').await?,
                _ => {}
            }
        }
        yield ReadFrame {
            invocation: Some(call.invocation).into(),
            sequence: (bytes.len() / CHUNK + 1) as u64,
            offset: bytes.len() as u64,
            complete: true,
            ..Default::default()
        };
    }))
}
