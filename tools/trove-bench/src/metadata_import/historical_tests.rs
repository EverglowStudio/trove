use super::*;
use serde_json::json;
use trove_core::library::catalog::facts::{DATE_FACTS, TimeField, TimeInput, TimeValue};

fn artifact_row(pointers: serde_json::Value) -> source::Row {
    let table = *source::TABLES
        .iter()
        .find(|table| table.name == "artifacts")
        .unwrap();
    source::Row {
        table,
        key: "[1]".into(),
        fingerprint: "fixture".into(),
        has_view_children: false,
        fields: [(source::METADATA_POINTERS_KEY.into(), pointers)]
            .into_iter()
            .collect(),
    }
}

#[test]
fn effective_artifact_import_prefers_first_valid_pointer_and_preserves_civil_prefix() {
    let instant = crate::historical::effective_artifact_import(
        "source:1",
        &artifact_row(json!({
            "/local_import/imported_at": "2026-05-28T04:00:00Z",
            "/local_import/last_imported_at": "2026-06-02T04:00:00Z",
        })),
    );
    assert_eq!(instant.field, TimeField::LatestImport);
    assert_eq!(
        instant.value,
        TimeValue::Instant {
            utc_ms: 1_779_940_800_000
        }
    );
    assert_eq!(
        instant.source_record.field,
        "metadata_json#/local_import/imported_at"
    );

    let civil_fallback = crate::historical::effective_artifact_import(
        "source:2",
        &artifact_row(json!({
            "/external_media/download/imported_at": "2026-06-03 14:22:00",
        })),
    );
    assert_eq!(
        civil_fallback.value,
        TimeValue::CivilDate {
            year: 2026,
            month: 6,
            day: 3,
        }
    );
    assert_eq!(
        civil_fallback.raw,
        Some(TimeInput::Text("2026-06-03 14:22:00".into()))
    );

    let missing =
        crate::historical::effective_artifact_import("source:3", &artifact_row(json!({})));
    assert!(matches!(missing.value, TimeValue::Unknown { .. }));
}

#[tokio::test]
async fn import_projects_effective_latest_import_without_retired_date_properties() {
    let fixture = Fixture::new().await;
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    let hash = blake3::hash(b"fixture-video").as_bytes().to_vec();
    insert(
        &connection,
        "blobs",
        &[("hash", hash.clone().into()), ("size_bytes", 13_i64.into())],
    )
    .await;
    insert(
        &connection,
        "resources",
        &[
            ("id", 1_i64.into()),
            ("provider_id", "provider-a".into()),
            ("title", "Sample Work".into()),
        ],
    )
    .await;
    insert(
        &connection,
        "artifacts",
        &[
            ("id", 1_i64.into()),
            ("resource_id", 1_i64.into()),
            ("kind", "video".into()),
            ("mime_type", "video/mp4".into()),
            ("original_filename", "clip.mp4".into()),
            (
                "metadata_json",
                json!({
                    "local_import": {"imported_at": "2026-05-28T04:00:00Z"},
                    "external_media": {"provider": "provider-a"},
                })
                .to_string()
                .into(),
            ),
        ],
    )
    .await;
    insert(
        &connection,
        "artifact_blobs",
        &[
            ("id", 1_i64.into()),
            ("artifact_id", 1_i64.into()),
            ("blob_hash", hash.into()),
            ("role", "content".into()),
        ],
    )
    .await;
    connection.close().await.unwrap();

    let open = fixture.open(false).await;
    open.engine(true, None)
        .run(&mut open.reports())
        .await
        .unwrap();
    let artifact_id = open
        .journal
        .get("entity", "artifacts", "[1]")
        .await
        .unwrap()
        .unwrap()
        .id;
    let artifact = open.library.get(artifact_id).await.unwrap();
    assert_eq!(
        artifact.properties[TimeField::LatestImport.property()],
        1_779_940_800_000_i64
    );
    assert_eq!(
        artifact.properties[DATE_FACTS]["latest_import"]["raw"]["value"],
        "2026-05-28T04:00:00Z"
    );
    assert!(
        artifact
            .properties
            .keys()
            .all(|key| key == DATE_FACTS || !key.starts_with("trove:date_"))
    );
    open.close().await;
}
