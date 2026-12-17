use super::*;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, Ordering};
use weft_plugin_sdk::incremental_discovery::Start;

pub const ARCHIVE: &str = "pair-archive";
pub const RESUME_ARCHIVE: &str = "pair-archive-resume";
pub const RESUME_FILE: &str = "pair-resume-file";
pub const FEED: &str = "pair-feed";
pub const QUOTA_DUE: &str = "pair-quota-due";
pub const QUOTA_ACTIVE: &str = "pair-quota-active";
pub const QUOTA_OTHER: &str = "pair-quota-other";
pub const OLD: &str = "pair-older-file";
pub const NEW: &str = "pair-new-file";
pub const ARCHIVE_HEAD: &[u8] = b"archive-head";
pub const FEED_HEAD: &[u8] = b"feed-head";
pub const NEXT_HEAD: &[u8] = b"feed-next";
pub const CURSOR: &str = "older-page";
pub const CHUNK: usize = 32 * 1024;
pub const READ_PREFIX: usize = 4 * weft_core::files::CHUNK_SIZE;
pub const FIRST_CHUNKS: usize = 16;
pub const HISTORY_CHUNKS: usize = 48;
pub const FEED_CHUNKS: usize = 32;

// Each SDK process has its own pin. Only a fault at the Read gate can change it.
static SOURCE_CHANGED: AtomicBool = AtomicBool::new(false);

pub(super) fn metadata(bytes: Vec<u8>) -> Vec<u8> {
    let mut metadata: Value = serde_json::from_slice(&bytes).unwrap();
    metadata["subscriptions"] = json!({"targets":[{
        "kind":"public_identity", "target_prefix":ARCHIVE,
        "continuous_history":true, "history_target":true
    }]});
    serde_json::to_vec(&metadata).unwrap()
}

fn directory(id: &str) -> bool {
    matches!(
        id,
        ARCHIVE | FEED | RESUME_ARCHIVE | QUOTA_DUE | QUOTA_ACTIVE | QUOTA_OTHER
    )
}

pub(super) fn handles(target: &str) -> bool {
    directory(target) || matches!(target, OLD | NEW | RESUME_FILE)
}

fn chunks(file: &str) -> u8 {
    match file {
        OLD => 64,
        NEW => 48,
        // Three full retry segments and a final tail, within the 4 MiB staging limit.
        RESUME_FILE => 112,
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
        directory: directory(id),
        version: "v1".into(),
        ..Default::default()
    };
    if !entry.directory {
        let author = match id {
            OLD => ARCHIVE,
            RESUME_FILE => RESUME_ARCHIVE,
            _ => FEED,
        };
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
    if request.describe_only
        && request.target == RESUME_FILE
        && SOURCE_CHANGED.load(Ordering::SeqCst)
    {
        frame.entry.as_option_mut().unwrap().version = "v2".into();
        progress_gate(&call, b'v').await?;
    }
    if !request.describe_only {
        frame.candidate_checkpoint = match (request.target.as_str(), &request.incremental.start) {
            (id @ (QUOTA_DUE | QUOTA_ACTIVE | QUOTA_OTHER), start) => {
                let tag = format!("{id}/{}", call.invocation.instance_id);
                tagged_gate(&call, &tag).await?;
                match start {
                    None => FEED_HEAD.to_vec(),
                    Some(Start::Checkpoint(head)) if id == QUOTA_DUE && head == FEED_HEAD => {
                        NEXT_HEAD.to_vec()
                    }
                    _ => {
                        return Err(ConnectError::invalid_argument(
                            "unexpected quota checkpoint",
                        ));
                    }
                }
            }
            (ARCHIVE | RESUME_ARCHIVE, None) => ARCHIVE_HEAD.to_vec(),
            (FEED, None) => FEED_HEAD.to_vec(),
            (ARCHIVE | RESUME_ARCHIVE, Some(Start::Backfill(range))) => {
                assert_eq!(range.after, b"trove.history.v1");
                assert_eq!(
                    serde_json::from_slice::<Value>(&range.through).unwrap(),
                    json!({"cursor":null,"since":null})
                );
                frame
                    .targets
                    .push(target(if request.target == RESUME_ARCHIVE {
                        RESUME_FILE
                    } else {
                        OLD
                    }));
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

async fn resume_gate(call: &Call) -> Result<(), ConnectError> {
    let mut socket =
        tokio::net::UnixStream::connect(std::env::var_os("TROVE_FIXTURE_EVENTS").unwrap())
            .await
            .unwrap();
    socket.write_u8(b'w').await.unwrap();
    let reply = tokio::select! {
        _ = call.cancelled.cancelled() => return Err(ConnectError::canceled("fixture cancelled")),
        reply = socket.read_u8() => reply.unwrap(),
    };
    let mut error = ConnectError::unavailable("fixture upstream unavailable");
    match reply {
        b'r' => return Ok(()),
        b'!' => {}
        b'v' => SOURCE_CHANGED.store(true, Ordering::SeqCst),
        b't' => {
            error
                .trailers_mut()
                .insert("retry-after", "900".parse().unwrap());
        }
        _ => panic!("unexpected resume gate reply"),
    }
    Err(error)
}

pub(super) fn read(call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
    let id = request.target.id.clone();
    let bytes = body(&id);
    let start = request.offset as usize;
    Ok(Box::pin(async_stream::try_stream! {
        if id == RESUME_FILE {
            let tag = serde_json::to_string(&(
                &call.invocation.request_id, &request.target.version, request.offset,
            )).unwrap();
            tagged_gate(&call, &tag).await?;
        }
        for (index, chunk) in bytes[start..].chunks_exact(CHUNK).enumerate() {
            yield ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: (index + 1) as u64,
                offset: (start + index * CHUNK) as u64,
                data: chunk.to_vec(),
                ..Default::default()
            };
            match (id.as_str(), index + 1) {
                // The retry has now exceeded the first high water by one frame only.
                (RESUME_FILE, 2) if start == READ_PREFIX => progress_gate(&call, b'p').await?,
                // Leave a partial CAS block past the verified prefix on each interrupted Read.
                (RESUME_FILE, n) if n * CHUNK == READ_PREFIX + CHUNK => resume_gate(&call).await?,
                (OLD, FIRST_CHUNKS) => progress_gate(&call, b'a').await?,
                (OLD, HISTORY_CHUNKS) => progress_gate(&call, b'c').await?,
                (NEW, FIRST_CHUNKS) => progress_gate(&call, b'b').await?,
                (NEW, FEED_CHUNKS) => progress_gate(&call, b'e').await?,
                _ => {}
            }
        }
        yield ReadFrame {
            invocation: Some(call.invocation).into(),
            sequence: ((bytes.len() - start) / CHUNK + 1) as u64,
            offset: bytes.len() as u64,
            complete: true,
            ..Default::default()
        };
    }))
}
