use super::*;

pub const ROOT: &str = "ordinary-paged";
pub const FIRST: &str = "file-z";
pub const MIDDLE: &str = "file-a";
pub const LAST: &str = "file-m";
pub const MIDDLE_CONTENT: &[u8] =
    b"next provider fixture bytes through Connect, disk, CAS and Item";
pub const PREFIX: &[u8] = &[0, 255, 17];
pub const HEAD: &[u8] = &[230, 0];

pub(crate) fn file(id: &str) -> Option<Target> {
    if ![FIRST, MIDDLE, LAST].contains(&id) {
        return None;
    }
    let name = format!("{id}.bin");
    let external = serde_json::json!({"namespace":"fixture", "value":id});
    let envelope = serde_json::json!({
        "author":{"external_id":{"namespace":"fixture","value":ROOT}},
        "work":{"external_id":external,"title":id},
        "media":{"external_id":external,"name":name,"kind":"file","collection":"Sample room"}
    });
    Some(Target {
        id: id.into(),
        display_name: name,
        version: "v1".into(),
        size: Some(body(id).len() as u64),
        public_metadata: serde_json::to_vec(&envelope).unwrap(),
        ..Default::default()
    })
}

pub(crate) fn body(id: &str) -> &'static [u8] {
    if id == MIDDLE {
        MIDDLE_CONTENT
    } else {
        CONTENT
    }
}

pub(super) fn discover(
    call: &Call,
    request: &DiscoverRequest,
) -> Result<DiscoveryStream, ConnectError> {
    let root = Target {
        id: ROOT.into(),
        display_name: "Paged".into(),
        version: "v1".into(),
        directory: true,
        ..Default::default()
    };
    let mut final_page = DiscoveryFrame {
        invocation: Some(call.invocation.clone()).into(),
        entry: Some(root).into(),
        sequence: 1,
        r#final: true,
        ..Default::default()
    };
    let mut frames = Vec::new();
    if !request.describe_only {
        let page_cursor = b"opaque-next-page";
        let start = request.incremental.start.as_ref();
        let recovering =
            matches!(start, Some(incremental_discovery::Start::Checkpoint(head)) if head == PREFIX);
        if request.cursor.is_empty() {
            let mut first_page = final_page.clone();
            first_page.r#final = false;
            first_page.cursor = page_cursor.into();
            if !recovering {
                first_page.targets.push(file(FIRST).unwrap());
            }
            first_page.targets.push(file(MIDDLE).unwrap());
            first_page.checkpoints.push(TargetCheckpoint {
                target_id: MIDDLE.into(),
                position: 20,
                checkpoint: PREFIX.to_vec(),
                ..Default::default()
            });
            frames.push(first_page);
            final_page.sequence = 2;
        } else if request.cursor != page_cursor {
            return Err(ConnectError::invalid_argument("unrecognized page cursor"));
        }
        final_page.targets.push(file(LAST).unwrap());
        final_page.checkpoints.push(TargetCheckpoint {
            target_id: LAST.into(),
            position: 30,
            checkpoint: vec![17, 255, 0],
            ..Default::default()
        });
        final_page.candidate_checkpoint = HEAD.to_vec();
        final_page.confirmed_skips = 1;
        final_page.skip_counts.push(DiscoverySkip {
            unit: SkipUnit::Record.into(),
            reason: SkipReason::NoMedia.into(),
            count: 1,
            ..Default::default()
        });
    }
    frames.push(final_page);
    Ok(Box::pin(futures::stream::iter(frames.into_iter().map(Ok))))
}
