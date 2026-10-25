use super::*;
use weft_core::items::ItemFile;

#[cfg(not(target_arch = "wasm32"))]
mod connect_contracts;
mod wire_contracts;

// Serialization/control input only, not evidence of a real probe or weft-ingest publication.
fn source() -> VideoSourceRequest {
    VideoSourceRequest {
        workspace_id: "library".into(),
        source_item_id: "fa3266c6-4bdd-4f25-8d48-98305d29a70b".into(),
        expected: ItemFile {
            hash: "a".repeat(64),
            size: 4096,
            media_type: "video/x-matroska".into(),
        },
    }
}

fn producer() -> VideoProducer {
    VideoProducer {
        artifact: "d".repeat(64),
        tools: VideoToolIdentity {
            ffmpeg: ToolFingerprint {
                version: "ffmpeg version contract".into(),
                executable_blake3: "1".repeat(64),
                version_output_blake3: "2".repeat(64),
            },
            ffprobe: ToolFingerprint {
                version: "ffprobe version contract".into(),
                executable_blake3: "3".repeat(64),
                version_output_blake3: "4".repeat(64),
            },
        },
    }
}

fn probe_receipt() -> VideoProbeReceipt {
    VideoProbeReceipt {
        source: source(),
        producer: producer(),
        streams: vec![
            VideoStreamInfo {
                index: 2,
                kind: VideoStreamKind::Video,
                codec: "h264".into(),
                time_base: "1/90000".into(),
                width: Some(1920),
                height: Some(1080),
                sample_rate: None,
                channels: None,
            },
            VideoStreamInfo {
                index: 7,
                kind: VideoStreamKind::Audio,
                codec: "aac".into(),
                time_base: "1/48000".into(),
                width: None,
                height: None,
                sample_rate: Some(48000),
                channels: Some(2),
            },
            VideoStreamInfo {
                index: 11,
                kind: VideoStreamKind::Subtitle,
                codec: "subrip".into(),
                time_base: "1/1000".into(),
                width: None,
                height: None,
                sample_rate: None,
                channels: None,
            },
        ],
    }
}

fn request() -> RemuxRequest {
    RemuxRequest {
        source: source(),
        expected_producer: producer(),
        streams: vec![2, 7],
    }
}

fn operation(request: RemoteRemuxRequest) -> RemoteRemuxOperation {
    RemoteRemuxOperation {
        producer_node_id: "owner-c97b3d58-c423-4b19-bcfc-3879b0d611ea".into(),
        operation_id: "f6d257c3-e6e8-4697-a4eb-c4cdf3e179c4".into(),
        request,
    }
}

fn probe_operation() -> RemoteRemuxOperation {
    operation(RemoteRemuxRequest::Probe(source()))
}

fn remux_operation() -> RemoteRemuxOperation {
    operation(RemoteRemuxRequest::Remux(request()))
}

fn ready() -> ReadyRemux {
    ReadyRemux {
        output_item_id: "7725a312-3898-448e-84db-f5c5892083b6".into(),
        published_file: ItemFile {
            hash: "b".repeat(64),
            size: 2048,
            media_type: "application/octet-stream".into(),
        },
        recipe_key: "c".repeat(64),
        recipe_version: 1,
        producer: producer(),
        publication_command_id: "e".repeat(64),
        streams: vec![2, 7],
        reused: false,
    }
}

fn probe_finished() -> RemoteRemuxFinished {
    RemoteRemuxFinished {
        operation: probe_operation(),
        outcome: Ok(RemoteRemuxResult::Probed(probe_receipt())),
    }
}

fn remux_finished() -> RemoteRemuxFinished {
    RemoteRemuxFinished {
        operation: remux_operation(),
        outcome: Ok(RemoteRemuxResult::Ready(ready())),
    }
}
