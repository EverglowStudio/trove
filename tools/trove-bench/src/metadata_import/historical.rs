//! Effective artifact import-time normalization over frozen source metadata pointers.
use super::source::Row;
use serde_json::Value;
use trove_core::library::catalog::{
    facts::{FactOrigin, TimeFact, TimeField, TimeInput, TimeValue},
    normalize::normalize_time,
};

pub(super) const MANAGED_TABLES: &[(&str, &[(&str, &str)])] = &[
    (
        "managed_output_owners",
        &[
            ("output_id", "INTEGER"),
            ("view_name", "TEXT"),
            ("view_rel_path", "TEXT"),
        ],
    ),
    (
        "managed_outputs",
        &[
            ("id", "INTEGER"),
            ("destination_rel_path", "TEXT"),
            ("blob_hash", "BLOB"),
            ("kind", "TEXT"),
            ("state", "TEXT"),
        ],
    ),
];

pub(super) fn effective_artifact_import(source_key: &str, row: &Row) -> TimeFact {
    let normalize = |pointer, input| {
        normalize_time(
            TimeField::LatestImport,
            input,
            FactOrigin {
                source_key: source_key.into(),
                field: format!("metadata_json#{pointer}"),
            },
            None,
        )
    };
    for pointer in [
        "/local_import/imported_at",
        "/local_import/last_imported_at",
        "/external_media/download/imported_at",
        "/download/imported_at",
    ] {
        let Some(raw) = row.metadata(pointer).and_then(Value::as_str) else {
            continue;
        };
        let input = TimeInput::Text(raw.into());
        let fact = normalize(pointer, Some(input.clone()));
        if matches!(
            fact.value,
            TimeValue::Instant { .. } | TimeValue::CivilDate { .. }
        ) {
            return fact;
        }
        // Preserve a valid YYYY-MM-DD civil prefix when the source string lacks a
        // usable UTC offset, keeping the original raw text intact.
        if let Some(prefix) = raw.trim().get(..10) {
            let mut fact = normalize(pointer, Some(TimeInput::Text(prefix.into())));
            if matches!(fact.value, TimeValue::CivilDate { .. }) {
                fact.raw = Some(input);
                return fact;
            }
        }
    }
    normalize("/local_import/last_imported_at", None)
}
