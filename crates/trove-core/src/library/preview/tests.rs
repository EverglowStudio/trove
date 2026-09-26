use super::*;
use weft_core::items::ItemFile;

#[cfg(not(target_arch = "wasm32"))]
mod connect_contracts;
mod wire_contracts;

fn request() -> ThumbnailRequest {
    ThumbnailRequest {
        workspace_id: "library".into(),
        source_item_id: "fa3266c6-4bdd-4f25-8d48-98305d29a70b".into(),
        expected: ItemFile {
            hash: "a".repeat(64),
            size: 1024,
            media_type: "image/tiff".into(),
        },
    }
}

fn operation() -> PreviewOperation {
    PreviewOperation {
        producer_node_id: "owner-c97b3d58-c423-4b19-bcfc-3879b0d611ea".into(),
        operation_id: "f6d257c3-e6e8-4697-a4eb-c4cdf3e179c4".into(),
        request: PreviewRequest::Thumbnail(request()),
    }
}

// Serialization/control input only. This is not a claim of a real published derivation.
fn ready() -> ReadyPreview {
    ReadyPreview {
        output_item_id: "7725a312-3898-448e-84db-f5c5892083b6".into(),
        published_file: ItemFile {
            hash: "b".repeat(64),
            size: 512,
            media_type: "application/octet-stream".into(),
        },
        recipe_key: "c".repeat(64),
        recipe_version: 1,
        max_edge: 1024,
        producer_artifact: "d".repeat(64),
        publication_command_id: "e".repeat(64),
        reused: false,
        original_metadata: ImageSourceMetadata {
            stored_width: 6000,
            stored_height: 4000,
            exif_orientation: 6,
            oriented_width: 4000,
            oriented_height: 6000,
        },
        output_pixels: ImagePixelSize {
            width: 683,
            height: 1024,
        },
    }
}

fn finished() -> PreviewFinished {
    PreviewFinished {
        operation: operation(),
        outcome: Ok(PreviewReady::Thumbnail(ready())),
    }
}

fn thumbnail_mut(operation: &mut PreviewOperation) -> &mut ThumbnailRequest {
    match &mut operation.request {
        PreviewRequest::Thumbnail(value) => value,
        PreviewRequest::Tile(_) => panic!("expected thumbnail control fixture"),
    }
}

fn tile_request() -> TileRequest {
    let original = request();
    TileRequest {
        workspace_id: original.workspace_id,
        source_item_id: original.source_item_id,
        expected: original.expected,
        region: ImageRegion {
            x: 1250,
            y: 2250,
            width: 1500,
            height: 1500,
        },
        max_edge: 1000,
        view_epoch: 42,
    }
}

fn tile_operation() -> PreviewOperation {
    PreviewOperation {
        request: PreviewRequest::Tile(tile_request()),
        ..operation()
    }
}

fn tile_ready() -> ReadyTile {
    let base = ready();
    let request = tile_request();
    ReadyTile {
        output_item_id: base.output_item_id,
        published_file: base.published_file,
        recipe_key: base.recipe_key,
        recipe_version: base.recipe_version,
        max_edge: request.max_edge,
        producer_artifact: base.producer_artifact,
        publication_command_id: base.publication_command_id,
        reused: base.reused,
        region: request.region,
        view_epoch: request.view_epoch,
        original_metadata: base.original_metadata,
        output_pixels: ImagePixelSize {
            width: 1000,
            height: 1000,
        },
    }
}

fn tile_finished() -> PreviewFinished {
    PreviewFinished {
        operation: tile_operation(),
        outcome: Ok(PreviewReady::Tile(tile_ready())),
    }
}
