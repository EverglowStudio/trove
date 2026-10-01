use super::*;
use buffa::{ExtensionSet, Message};
use weft_core::ErrorCode;

fn unknown<M: ExtensionSet>(mut value: M) -> M {
    *value.unknown_fields_mut() =
        buffa::UnknownFields::decode_from_slice(&[0xf8, 0x07, 1]).unwrap();
    value
}

#[test]
fn exact_probe_remux_and_optional_facts_roundtrip_without_mime_rewrite() {
    for finished in [probe_finished(), remux_finished()] {
        let bytes = api::RemoteRemuxFinished::try_from(finished.clone())
            .unwrap()
            .encode_to_vec();
        let decoded = api::RemoteRemuxFinished::decode_from_slice(&bytes).unwrap();
        assert_eq!(RemoteRemuxFinished::try_from(decoded).unwrap(), finished);
        for event in [
            RemoteRemuxEvent::Accepted(finished.operation.clone()),
            RemoteRemuxEvent::Finished(Box::new(finished)),
        ] {
            let wire = api::RemoteRemuxEvent::try_from(event.clone()).unwrap();
            assert_eq!(RemoteRemuxEvent::try_from(wire).unwrap(), event);
        }
    }
    for reused in [false, true] {
        for mime in ["application/octet-stream", "video/mp4", "application/mp4"] {
            let mut value = ready();
            value.reused = reused;
            value.published_file.media_type = mime.into();
            let wire = api::ReadyRemux::try_from(value.clone()).unwrap();
            assert_eq!(ReadyRemux::try_from(wire).unwrap(), value);
        }
    }
    for kind in [
        VideoStreamKind::Video,
        VideoStreamKind::Audio,
        VideoStreamKind::Subtitle,
        VideoStreamKind::Other,
    ] {
        let mut stream = probe_receipt().streams.remove(0);
        stream.kind = kind;
        let wire = api::VideoStreamInfo::try_from(stream.clone()).unwrap();
        assert_eq!(VideoStreamInfo::try_from(wire).unwrap(), stream);
    }
}

#[test]
fn maps_bind_actual_noncontiguous_indices_source_and_both_tool_fingerprints() {
    let probe = probe_receipt();
    request().validate_for(&probe).unwrap();
    for streams in [
        vec![],
        vec![0, 1],
        vec![2, 2],
        vec![7, 2],
        vec![128],
        (0..9).collect(),
    ] {
        let mut value = request();
        value.streams = streams;
        assert!(value.validate_for(&probe).is_err());
    }
    let mut other = probe.clone();
    other.streams[0].kind = VideoStreamKind::Other;
    assert!(request().validate_for(&other).is_err());
    let mut duplicate = probe.clone();
    duplicate.streams[1].index = 2;
    assert!(duplicate.validate().is_err());
    let mut wrong_source = probe.clone();
    wrong_source.source.expected.size += 1;
    assert!(request().validate_for(&wrong_source).is_err());
    for field in 0..7 {
        let mut value = request();
        mutate_producer(&mut value.expected_producer, field);
        assert!(value.validate_for(&probe).is_err());
    }
    let mut boundary = request();
    boundary.streams = vec![0, 1, 2, 3, 4, 5, 6, 127];
    boundary.validate().unwrap();
    // Preserve actual facts; an observed index above the selectable bound is not relabeled.
    let mut unselectable = probe;
    unselectable.streams[0].index = 128;
    unselectable.validate().unwrap();
    assert!(request().validate_for(&unselectable).is_err());
}

pub(super) fn mutate_producer(value: &mut VideoProducer, field: usize) {
    match field {
        0 => value.artifact = "f".repeat(64),
        1 => value.tools.ffmpeg.version.push('x'),
        2 => value.tools.ffmpeg.executable_blake3 = "f".repeat(64),
        3 => value.tools.ffmpeg.version_output_blake3 = "f".repeat(64),
        4 => value.tools.ffprobe.version.push('x'),
        5 => value.tools.ffprobe.executable_blake3 = "f".repeat(64),
        _ => value.tools.ffprobe.version_output_blake3 = "f".repeat(64),
    }
}

#[test]
fn finished_kind_source_producer_selection_and_distinct_output_are_required() {
    let mut wrong_kind = probe_finished();
    wrong_kind.outcome = Ok(RemoteRemuxResult::Ready(ready()));
    assert!(wrong_kind.validate().is_err());
    let mut wrong_kind = remux_finished();
    wrong_kind.outcome = Ok(RemoteRemuxResult::Probed(probe_receipt()));
    assert!(wrong_kind.validate().is_err());
    for field in 0..5 {
        let mut value = probe_finished();
        let Ok(RemoteRemuxResult::Probed(receipt)) = &mut value.outcome else {
            unreachable!()
        };
        match field {
            0 => receipt.source.workspace_id.push('x'),
            1 => receipt.source.source_item_id = ready().output_item_id,
            2 => receipt.source.expected.hash = "b".repeat(64),
            3 => receipt.source.expected.size += 1,
            _ => receipt.source.expected.media_type = "video/mp4".into(),
        }
        receipt.validate().unwrap();
        assert!(api::RemoteRemuxFinished::try_from(value).is_err());
    }
    for field in 0..10 {
        let mut value = remux_finished();
        let Ok(RemoteRemuxResult::Ready(receipt)) = &mut value.outcome else {
            unreachable!()
        };
        match field {
            0..7 => mutate_producer(&mut receipt.producer, field),
            7 => receipt.streams = vec![2],
            8 => receipt.output_item_id = source().source_item_id,
            // Same hash with the unchanged 2048-byte output contradicts the 4096-byte source.
            _ => receipt.published_file.hash = source().expected.hash,
        }
        receipt.validate().unwrap();
        let mut wire = api::RemoteRemuxFinished::try_from(remux_finished()).unwrap();
        wire.outcome = Some(api::remote_remux_finished::Outcome::Ready(Box::new(
            receipt.clone().try_into().unwrap(),
        )));
        assert!(value.validate().is_err());
        assert!(api::RemoteRemuxFinished::try_from(value).is_err());
        assert!(RemoteRemuxFinished::try_from(wire).is_err());
    }
}

#[test]
fn missing_unknown_nested_fields_and_enum_values_are_rejected() {
    assert!(VideoSourceRequest::try_from(api::VideoSourceRequest::default()).is_err());
    assert!(VideoToolIdentity::try_from(api::VideoToolIdentity::default()).is_err());
    assert!(VideoProducer::try_from(api::VideoProducer::default()).is_err());
    assert!(VideoProbeReceipt::try_from(api::VideoProbeReceipt::default()).is_err());
    assert!(RemuxRequest::try_from(api::RemuxRequest::default()).is_err());
    assert!(ReadyRemux::try_from(api::ReadyRemux::default()).is_err());
    assert!(RemoteRemuxOperation::try_from(api::RemoteRemuxOperation::default()).is_err());
    assert!(RemoteRemuxFinished::try_from(api::RemoteRemuxFinished::default()).is_err());
    assert!(RemoteRemuxEvent::try_from(api::RemoteRemuxEvent::default()).is_err());
    let mut source = api::VideoSourceRequest::try_from(source()).unwrap();
    source.expected = Some(unknown(source.expected.into_option().unwrap())).into();
    assert!(VideoSourceRequest::try_from(source).is_err());
    let mut producer = api::VideoProducer::try_from(producer()).unwrap();
    let mut tools = producer.tools.into_option().unwrap();
    tools.ffprobe = Some(unknown(tools.ffprobe.into_option().unwrap())).into();
    producer.tools = Some(tools).into();
    assert!(VideoProducer::try_from(producer).is_err());
    let receipt = api::VideoProbeReceipt::try_from(probe_receipt()).unwrap();
    let mut bad = receipt.clone();
    bad.streams[0] = unknown(bad.streams[0].clone());
    assert!(VideoProbeReceipt::try_from(bad).is_err());
    let mut bad = receipt;
    bad.producer = Some(unknown(bad.producer.into_option().unwrap())).into();
    assert!(VideoProbeReceipt::try_from(bad).is_err());
    for code in [0, -1, 5, 999] {
        let mut stream = api::VideoStreamInfo::try_from(probe_receipt().streams.remove(0)).unwrap();
        stream.kind = code.into();
        assert!(VideoStreamInfo::try_from(stream).is_err());
    }
    let wire =
        api::RemoteRemuxEvent::try_from(RemoteRemuxEvent::Finished(Box::new(remux_finished())))
            .unwrap();
    assert!(RemoteRemuxEvent::try_from(unknown(wire)).is_err());
}

#[test]
fn file_identity_facts_and_existing_media_budgets_are_strict() {
    for size in [0, MAX_SOURCE_BYTES + 1] {
        let mut value = source();
        value.expected.size = size;
        assert!(value.validate().is_err());
    }
    let mut value = source();
    value.expected.size = MAX_SOURCE_BYTES;
    value.validate().unwrap();
    for size in [0, MAX_OUTPUT_BYTES + 1] {
        let mut value = ready();
        value.published_file.size = size;
        assert!(value.validate().is_err());
    }
    let mut value = ready();
    value.published_file.size = MAX_OUTPUT_BYTES;
    value.validate().unwrap();
    for hash in ["A".repeat(64), "a".repeat(63), String::new()] {
        let mut value = source();
        value.expected.hash = hash;
        assert!(value.validate().is_err());
    }
    for mime in [String::new(), "x".repeat(256), "video/\0mp4".into()] {
        let mut value = ready();
        value.published_file.media_type = mime;
        assert!(value.validate().is_err());
    }
    for version in [String::new(), "x".repeat(257), "ffmpeg\0".into()] {
        let mut value = producer();
        value.tools.ffmpeg.version = version;
        assert!(value.validate().is_err());
    }
    for codec in [String::new(), "x".repeat(257), "h264\0".into()] {
        let mut stream = probe_receipt().streams.remove(0);
        stream.codec = codec;
        assert!(stream.validate().is_err());
    }
    for base in ["", "0/1", "1/0", "1/-1", "1/1000000001", "1/1/1", "N/A"] {
        let mut stream = probe_receipt().streams.remove(0);
        stream.time_base = base.into();
        assert!(stream.validate().is_err());
    }
    for field in 0..4 {
        let mut stream = probe_receipt().streams.remove(0);
        match field {
            0 => stream.width = Some(0),
            1 => stream.height = Some(0),
            2 => stream.sample_rate = Some(0),
            _ => stream.channels = Some(0),
        }
        assert!(stream.validate().is_err());
    }
    let mut value = source();
    value.source_item_id = value.source_item_id.to_uppercase();
    assert!(value.validate().is_err());
    for scope in ["", "folder/name", "space name"] {
        let mut value = source();
        value.workspace_id = scope.into();
        assert!(value.validate().is_err());
    }
    let mut value = ready();
    value.recipe_version = 2;
    assert!(value.validate().is_err());
    for field in 0..3 {
        let mut value = ready();
        match field {
            0 => value.recipe_key.clear(),
            1 => value.producer.artifact.clear(),
            _ => value.publication_command_id.clear(),
        }
        assert!(value.validate().is_err());
    }
}

#[test]
fn combined_probe_facts_are_rejected_above_frame_budget_without_truncation() {
    let mut receipt = probe_receipt();
    let mut stream = receipt.streams[0].clone();
    stream.codec = "x".repeat(MAX_CODEC_BYTES);
    receipt.streams = (0..MAX_STREAMS as u32)
        .map(|index| VideoStreamInfo {
            index,
            ..stream.clone()
        })
        .collect();
    receipt.validate().unwrap(); // All individual fields are valid.
    assert_eq!(
        api::VideoProbeReceipt::try_from(receipt.clone())
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    assert_eq!(receipt.streams.len(), MAX_STREAMS);
    let mut wire = api::VideoProbeReceipt::try_from(probe_receipt()).unwrap();
    wire.streams = receipt
        .streams
        .into_iter()
        .map(|stream| stream.try_into().unwrap())
        .collect();
    assert_eq!(
        VideoProbeReceipt::try_from(wire.clone()).unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    let mut finished = api::RemoteRemuxFinished::try_from(probe_finished()).unwrap();
    finished.outcome = Some(api::remote_remux_finished::Outcome::Probed(Box::new(wire)));
    assert_eq!(
        RemoteRemuxFinished::try_from(finished).unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    let mut small = probe_receipt();
    small.streams = (0..=MAX_STREAMS as u32)
        .map(|index| VideoStreamInfo {
            index,
            ..probe_receipt().streams[0].clone()
        })
        .collect();
    assert!(small.validate().is_err());
    let mut control = api::RemuxRequest::try_from(request()).unwrap();
    let mut source = control.source.into_option().unwrap();
    source.workspace_id = "x".repeat(MAX_CONTROL_BYTES);
    control.source = Some(source).into();
    assert_eq!(
        RemuxRequest::try_from(control).unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
}

#[test]
fn failures_reuse_finite_preview_codes_and_preserve_every_cleanup_in_order() {
    for primary in 1..=19 {
        let wire = api::PreviewFailure {
            primary: primary.into(),
            cleanup: (1..MAX_FAILURE_CAUSES)
                .map(|i| ((i % 19 + 1) as i32).into())
                .collect(),
            ..Default::default()
        };
        let failure = PreviewFailure::try_from(wire.clone()).unwrap();
        let original =
            crate::library::preview::api::PreviewFailure::try_from(failure.clone()).unwrap();
        assert_eq!(original.primary.to_i32(), primary);
        assert_eq!(
            original
                .cleanup
                .iter()
                .map(|code| code.to_i32())
                .collect::<Vec<_>>(),
            wire.cleanup
                .iter()
                .map(|code| code.to_i32())
                .collect::<Vec<_>>()
        );
        assert_eq!(api::PreviewFailure::try_from(failure).unwrap(), wire);
    }
    for code in [0, -1, 20, 999] {
        for cleanup in [false, true] {
            let wire = api::PreviewFailure {
                primary: if cleanup { 1.into() } else { code.into() },
                cleanup: if cleanup { vec![code.into()] } else { vec![] },
                ..Default::default()
            };
            assert!(PreviewFailure::try_from(wire).is_err());
        }
    }
    let too_many = PreviewFailure {
        primary: PreviewFailureCode::Cancelled,
        cleanup: vec![PreviewFailureCode::Worker; MAX_FAILURE_CAUSES],
    };
    assert!(api::PreviewFailure::try_from(too_many).is_err());
    let too_many = api::PreviewFailure {
        primary: 5.into(),
        cleanup: vec![10.into(); MAX_FAILURE_CAUSES],
        ..Default::default()
    };
    assert!(PreviewFailure::try_from(too_many).is_err());
}

#[test]
fn equal_content_remux_keeps_distinct_item_and_exact_wire_completion() {
    let mut finished = remux_finished();
    let Ok(RemoteRemuxResult::Ready(receipt)) = &mut finished.outcome else {
        unreachable!()
    };
    let original = source();
    receipt.published_file.hash = original.expected.hash;
    receipt.published_file.size = original.expected.size;
    assert_ne!(receipt.output_item_id, original.source_item_id);
    finished.validate().unwrap();
    let bytes = api::RemoteRemuxFinished::try_from(finished.clone())
        .unwrap()
        .encode_to_vec();
    let decoded = api::RemoteRemuxFinished::decode_from_slice(&bytes).unwrap();
    assert_eq!(RemoteRemuxFinished::try_from(decoded).unwrap(), finished);
}
