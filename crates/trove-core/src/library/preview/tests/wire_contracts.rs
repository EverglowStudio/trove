use super::*;
use buffa::{ExtensionSet, Message};

#[test]
fn actual_protobuf_roundtrips_preserve_all_native_fields() {
    macro_rules! roundtrip {
        ($native:expr, $wire:ty, $domain:ty) => {{
            let expected = $native;
            let wire = <$wire>::try_from(expected.clone()).unwrap();
            let bytes = wire.encode_to_vec();
            let decoded = <$wire>::decode_from_slice(&bytes).unwrap();
            assert_eq!(<$domain>::try_from(decoded).unwrap(), expected);
        }};
    }
    roundtrip!(request(), api::ThumbnailRequest, ThumbnailRequest);
    roundtrip!(operation(), api::PreviewOperation, PreviewOperation);
    roundtrip!(ready(), api::ReadyPreview, ReadyPreview);
    roundtrip!(finished(), api::PreviewFinished, PreviewFinished);
    roundtrip!(tile_request(), api::TileRequest, TileRequest);
    roundtrip!(tile_operation(), api::PreviewOperation, PreviewOperation);
    roundtrip!(tile_ready(), api::ReadyTile, ReadyTile);
    roundtrip!(tile_finished(), api::PreviewFinished, PreviewFinished);
    roundtrip!(
        PreviewEvent::Accepted(operation()),
        api::PreviewEvent,
        PreviewEvent
    );
    roundtrip!(
        PreviewEvent::Finished(Box::new(finished())),
        api::PreviewEvent,
        PreviewEvent
    );
    let failure = PreviewFailure {
        primary: PreviewFailureCode::VersionChanged,
        cleanup: vec![PreviewFailureCode::Worker, PreviewFailureCode::Storage],
    };
    roundtrip!(failure.clone(), api::PreviewFailure, PreviewFailure);
    roundtrip!(
        PreviewFinished {
            operation: operation(),
            outcome: Err(failure)
        },
        api::PreviewFinished,
        PreviewFinished
    );
    let mut value = ready();
    value.reused = true;
    value.published_file.media_type = "image/png".into();
    roundtrip!(value, api::ReadyPreview, ReadyPreview);
}

#[test]
fn every_failure_code_survives_as_primary_and_cleanup_without_text() {
    use PreviewFailureCode::*;
    let categories = [
        InvalidInput,
        VersionChanged,
        NotReady,
        Busy,
        Cancelled,
        Closed,
        Unsupported,
        Storage,
        Derivation,
        Worker,
        Timeout,
        Io,
        Cas,
        Ingest,
        Host,
        Job,
        Media,
        Tool,
        Unavailable,
    ];
    for primary in categories {
        let expected = PreviewFailure {
            primary,
            cleanup: categories.to_vec(),
        };
        let wire = api::PreviewFailure::try_from(expected.clone()).unwrap();
        let bytes = wire.encode_to_vec();
        let decoded = api::PreviewFailure::decode_from_slice(&bytes).unwrap();
        assert_eq!(PreviewFailure::try_from(decoded).unwrap(), expected);
    }
    for invalid in [0, -1, 20, i32::MAX] {
        assert!(
            PreviewFailure::try_from(api::PreviewFailure {
                primary: invalid.into(),
                ..Default::default()
            })
            .is_err()
        );
        assert!(
            PreviewFailure::try_from(api::PreviewFailure {
                primary: 1.into(),
                cleanup: vec![invalid.into()],
                ..Default::default()
            })
            .is_err()
        );
    }
}

#[test]
fn empty_and_missing_messages_never_become_native_results() {
    assert!(ThumbnailRequest::try_from(api::ThumbnailRequest::default()).is_err());
    assert!(PreviewOperation::try_from(api::PreviewOperation::default()).is_err());
    assert!(ReadyPreview::try_from(api::ReadyPreview::default()).is_err());
    assert!(PreviewFinished::try_from(api::PreviewFinished::default()).is_err());
    assert!(PreviewEvent::try_from(api::PreviewEvent::default()).is_err());
    let mut missing_file = api::ThumbnailRequest::try_from(request()).unwrap();
    missing_file.expected = None.into();
    assert!(ThumbnailRequest::try_from(missing_file).is_err());
    let mut missing_request = api::PreviewOperation::try_from(operation()).unwrap();
    missing_request.request = None;
    assert!(PreviewOperation::try_from(missing_request).is_err());
    let mut missing_outcome = api::PreviewFinished::try_from(finished()).unwrap();
    missing_outcome.outcome = None;
    assert!(PreviewFinished::try_from(missing_outcome).is_err());
}

#[test]
fn unknown_fields_are_rejected_at_nested_boundaries() {
    fn unknown<M: Message + buffa::ExtensionSet>(mut value: M) -> M {
        *value.unknown_fields_mut() =
            buffa::UnknownFields::decode_from_slice(&[0xf8, 0x07, 1]).unwrap();
        value
    }
    assert!(
        ThumbnailRequest::try_from(unknown(api::ThumbnailRequest::try_from(request()).unwrap()))
            .is_err()
    );
    assert!(
        PreviewOperation::try_from(unknown(
            api::PreviewOperation::try_from(operation()).unwrap()
        ))
        .is_err()
    );
    assert!(
        ReadyPreview::try_from(unknown(api::ReadyPreview::try_from(ready()).unwrap())).is_err()
    );
    assert!(
        PreviewFinished::try_from(unknown(api::PreviewFinished::try_from(finished()).unwrap()))
            .is_err()
    );
    let mut nested = api::ThumbnailRequest::try_from(request()).unwrap();
    nested.expected = Some(unknown(nested.expected.into_option().unwrap())).into();
    assert!(ThumbnailRequest::try_from(nested).is_err());
    let mut nested = api::PreviewFinished::try_from(finished()).unwrap();
    nested.outcome = Some(api::preview_finished::Outcome::Ready(Box::new(unknown(
        api::ReadyPreview::try_from(ready()).unwrap(),
    ))));
    assert!(PreviewFinished::try_from(nested).is_err());
}

#[test]
fn identity_recipe_file_and_explicit_message_budgets_are_strict() {
    for size in [0, i64::MAX as u64 + 1] {
        let mut value = request();
        value.expected.size = size;
        assert!(value.validate().is_err());
    }
    for hash in ["A".repeat(64), "a".repeat(63), String::new()] {
        let mut value = request();
        value.expected.hash = hash;
        assert!(value.validate().is_err());
    }
    for mime in [String::new(), "x".repeat(256), "image/\0png".into()] {
        let mut value = request();
        value.expected.media_type = mime;
        assert!(value.validate().is_err());
    }
    for scope in ["", "folder/name", "space name"] {
        let mut value = request();
        value.workspace_id = scope.into();
        assert!(value.validate().is_err());
    }
    let mut value = request();
    value.source_item_id = value.source_item_id.to_uppercase();
    assert!(value.validate().is_err());
    // An idempotent Thumbnail may retain its source Item and complete file.
    // Per-field mismatches and Tile's distinct-Item rule have separate cases below.
    assert!(same_item_thumbnail().validate().is_ok());
    let mut value = ready();
    value.recipe_version = 2;
    assert!(value.validate().is_err());
    let mut value = ready();
    value.max_edge = 2048;
    assert!(value.validate().is_err());
    let mut value = ready();
    value.published_file.media_type = "image/jpeg".into();
    assert!(value.validate().is_err());
    let mut value = ready();
    value.published_file.size = 8 * 1024 * 1024 + 1;
    assert!(value.validate().is_err());
    for field in [0, 1, 2] {
        let mut value = ready();
        match field {
            0 => value.recipe_key.clear(),
            1 => value.producer_artifact.clear(),
            _ => value.publication_command_id.clear(),
        }
        assert!(value.validate().is_err());
    }
    let mut oversized = api::ThumbnailRequest::try_from(request()).unwrap();
    oversized.workspace_id = "x".repeat(MAX_CONTROL_BYTES);
    assert_eq!(
        ThumbnailRequest::try_from(oversized).unwrap_err().code,
        weft_core::ErrorCode::ResourceExhausted
    );
    let mut oversized = api::ReadyPreview::try_from(ready()).unwrap();
    oversized.producer_artifact = "x".repeat(MAX_FRAME_BYTES);
    assert_eq!(
        ReadyPreview::try_from(oversized).unwrap_err().code,
        weft_core::ErrorCode::ResourceExhausted
    );
    let mut failure = PreviewFailure {
        primary: PreviewFailureCode::Worker,
        cleanup: vec![PreviewFailureCode::Storage; MAX_FAILURE_CAUSES - 1],
    };
    assert!(failure.validate().is_ok());
    failure.cleanup.push(PreviewFailureCode::Storage);
    assert!(failure.validate().is_err());
    let wire = api::PreviewFailure {
        primary: 10.into(),
        cleanup: vec![8.into(); MAX_FAILURE_CAUSES],
        ..Default::default()
    };
    assert!(PreviewFailure::try_from(wire).is_err());
}

// Structural input only; the real Host contract supplies the weft-ingest/Ready/CAS proof.
fn same_item_thumbnail() -> PreviewFinished {
    let mut value = finished();
    let PreviewReady::Thumbnail(receipt) = value.outcome.as_mut().unwrap() else {
        panic!("thumbnail fixture")
    };
    receipt.output_item_id = value.operation.request.source_item_id().to_owned();
    thumbnail_mut(&mut value.operation).expected = receipt.published_file.clone();
    receipt.original_metadata = ImageSourceMetadata {
        stored_width: receipt.output_pixels.width,
        stored_height: receipt.output_pixels.height,
        exif_orientation: 1,
        oriented_width: receipt.output_pixels.width,
        oriented_height: receipt.output_pixels.height,
    };
    value
}

#[test]
fn same_item_thumbnail_roundtrips_with_complete_file_independent_of_reused() {
    for reused in [false, true] {
        for mime in ["application/octet-stream", "image/png"] {
            let mut value = same_item_thumbnail();
            thumbnail_mut(&mut value.operation).expected.media_type = mime.into();
            let PreviewReady::Thumbnail(receipt) = value.outcome.as_mut().unwrap() else {
                panic!("thumbnail fixture")
            };
            receipt.published_file.media_type = mime.into();
            receipt.reused = reused;
            assert!(value.validate().is_ok());
            let bytes = api::PreviewFinished::try_from(value.clone())
                .unwrap()
                .encode_to_vec();
            let decoded = api::PreviewFinished::decode_from_slice(&bytes).unwrap();
            assert_eq!(PreviewFinished::try_from(decoded).unwrap(), value);
        }
    }
}

#[test]
fn same_item_thumbnail_requires_each_file_field_and_tile_stays_distinct() {
    for reused in [false, true] {
        let mut base = same_item_thumbnail();
        let PreviewReady::Thumbnail(receipt) = base.outcome.as_mut().unwrap() else {
            panic!("thumbnail fixture")
        };
        receipt.reused = reused;
        for field in 0..3 {
            let mut value = base.clone();
            let PreviewReady::Thumbnail(receipt) = value.outcome.as_mut().unwrap() else {
                panic!("thumbnail fixture")
            };
            match field {
                0 => receipt.published_file.hash = "c".repeat(64),
                1 => receipt.published_file.size += 1,
                _ => receipt.published_file.media_type = "image/png".into(),
            }
            assert!(
                receipt.validate().is_ok(),
                "each field is structurally valid"
            );
            let mut wire = api::PreviewFinished::try_from(base.clone()).unwrap();
            wire.outcome = Some(api::preview_finished::Outcome::Ready(Box::new(
                api::ReadyPreview::try_from(receipt.clone()).unwrap(),
            )));
            assert_eq!(
                value.validate().unwrap_err().code,
                weft_core::ErrorCode::InvalidArgument
            );
            assert!(api::PreviewFinished::try_from(value).is_err());
            assert!(PreviewFinished::try_from(wire).is_err());
        }

        let mut value = tile_finished();
        let PreviewReady::Tile(receipt) = value.outcome.as_mut().unwrap() else {
            panic!("tile fixture")
        };
        receipt.reused = reused;
        let PreviewRequest::Tile(request) = &mut value.operation.request else {
            panic!("tile request fixture")
        };
        request.expected = receipt.published_file.clone();
        // Equal files on distinct Items remain valid for Tile.
        assert!(value.validate().is_ok());
        let mut wire = api::PreviewFinished::try_from(value.clone()).unwrap();
        let PreviewReady::Tile(receipt) = value.outcome.as_mut().unwrap() else {
            panic!("tile fixture")
        };
        receipt.output_item_id = value.operation.request.source_item_id().to_owned();
        assert!(receipt.validate().is_ok());
        wire.outcome = Some(api::preview_finished::Outcome::TileReady(Box::new(
            api::ReadyTile::try_from(receipt.clone()).unwrap(),
        )));
        assert_eq!(
            value.validate().unwrap_err().code,
            weft_core::ErrorCode::InvalidArgument
        );
        assert!(api::PreviewFinished::try_from(value).is_err());
        assert!(PreviewFinished::try_from(wire).is_err());
    }
}

#[test]
fn actual_facts_are_required_even_on_reuse_and_have_oriented_bounds() {
    for reused in [false, true] {
        let mut value = ready();
        value.reused = reused;
        let wire = api::ReadyPreview::try_from(value).unwrap();
        let mut missing_original = wire.clone();
        missing_original.original_metadata = None.into();
        assert!(ReadyPreview::try_from(missing_original).is_err());
        let mut missing_pixels = wire;
        missing_pixels.output_pixels = None.into();
        assert!(ReadyPreview::try_from(missing_pixels).is_err());

        let mut value = tile_ready();
        value.reused = reused;
        let wire = api::ReadyTile::try_from(value.clone()).unwrap();
        assert_eq!(ReadyTile::try_from(wire.clone()).unwrap(), value);
        let mut missing = wire;
        missing.original_metadata = None.into();
        assert!(ReadyTile::try_from(missing).is_err());
    }
    let mut metadata = ready().original_metadata;
    for orientation in 1..=8 {
        metadata.exif_orientation = orientation;
        (metadata.oriented_width, metadata.oriented_height) = if orientation >= 5 {
            (metadata.stored_height, metadata.stored_width)
        } else {
            (metadata.stored_width, metadata.stored_height)
        };
        assert!(metadata.validate().is_ok());
        metadata.oriented_width += 1;
        assert!(metadata.validate().is_err());
    }
    let mut metadata = ready().original_metadata;
    metadata.exif_orientation = 0;
    assert!(metadata.validate().is_err());
    let mut metadata = ready().original_metadata;
    metadata.stored_width = u32::MAX;
    assert!(metadata.validate().is_err());
    let mut tile = tile_ready();
    tile.region.x = tile.original_metadata.oriented_width;
    assert!(tile.validate().is_err());
    let mut tile = tile_ready();
    tile.output_pixels.width = tile.region.width + 1;
    assert!(tile.validate().is_err());
}

#[test]
fn tile_identity_kind_and_nested_facts_never_relax_thumbnail_or_epoch() {
    for edge in [0, TILE_MAX_EDGE + 1] {
        let mut request = tile_request();
        request.max_edge = edge;
        assert!(request.validate().is_err());
    }
    let mut request = tile_request();
    request.view_epoch = 0;
    assert!(request.validate().is_err());
    let mut request = tile_request();
    request.region.x = u32::MAX;
    assert!(request.validate().is_err());
    let mut request = tile_request();
    request.region.width = 0;
    assert!(request.validate().is_err());
    let mut wrong_kind = finished();
    wrong_kind.outcome = Ok(PreviewReady::Tile(tile_ready()));
    assert!(wrong_kind.validate().is_err());
    let mut wrong_kind = tile_finished();
    wrong_kind.outcome = Ok(PreviewReady::Thumbnail(ready()));
    assert!(wrong_kind.validate().is_err());
    for field in 0..3 {
        let mut value = tile_finished();
        let PreviewReady::Tile(tile) = value.outcome.as_mut().unwrap() else {
            panic!("tile fixture")
        };
        match field {
            0 => tile.view_epoch += 1,
            1 => tile.region.x += 1,
            _ => tile.max_edge += 1,
        }
        assert!(
            tile.validate().is_ok(),
            "the mismatch is with the accepted request"
        );
        assert!(value.validate().is_err());
    }
    let mut nested = api::TileRequest::try_from(tile_request()).unwrap();
    let mut region = nested.region.into_option().unwrap();
    *region.unknown_fields_mut() =
        buffa::UnknownFields::decode_from_slice(&[0xf8, 0x07, 1]).unwrap();
    nested.region = Some(region).into();
    assert!(TileRequest::try_from(nested).is_err());
    let mut nested = api::ReadyTile::try_from(tile_ready()).unwrap();
    let mut original = nested.original_metadata.into_option().unwrap();
    *original.unknown_fields_mut() =
        buffa::UnknownFields::decode_from_slice(&[0xf8, 0x07, 1]).unwrap();
    nested.original_metadata = Some(original).into();
    assert!(ReadyTile::try_from(nested).is_err());
    assert!(TileRequest::try_from(api::TileRequest::default()).is_err());
    assert!(ReadyTile::try_from(api::ReadyTile::default()).is_err());
}
