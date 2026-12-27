//! Shared UI smoke fixture verification extracted out of `smoke_action.rs` so
//! `smoke_recording.rs` has zero dependency on legacy Mac-only `RST4` recording.

use super::UiFfiError;
use std::collections::BTreeMap;
use trove_core::library::{
    ItemFilter, ItemQuery, ItemQueryPageRequest, ItemQueryScope, Library,
    catalog::{WORK_TYPE, facts::SOURCE_PROVIDER},
};

fn failure(message: &'static str) -> UiFfiError {
    UiFfiError::FailedPrecondition {
        message: message.into(),
    }
}

fn denied() -> UiFfiError {
    UiFfiError::PermissionDenied {
        message: "expected the active local UI smoke fixture".into(),
    }
}

/// Verify that `library` contains the exact isolated synthetic 4-work UI smoke fixture
/// (`Forest 01`, `Sunset 01..03`) tagged with `source_provider = "fixture"`, returning the
/// title -> item ID map.
pub(super) async fn fixture_works(
    library: &Library,
) -> Result<BTreeMap<String, String>, UiFfiError> {
    let page = library
        .query_page(ItemQueryPageRequest {
            query: ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![WORK_TYPE.into()],
                    ..Default::default()
                }
                .into(),
                order: Vec::new(),
            },
            after: String::new(),
            limit: 4,
            paths: vec![vec![SOURCE_PROVIDER.into()]],
        })
        .await
        .map_err(|_| failure("cannot verify smoke action fixture"))?;
    let works = page
        .page
        .entries
        .iter()
        .map(|entry| (entry.item.title.clone(), entry.item.id.clone()))
        .collect::<BTreeMap<_, _>>();
    if page.total != 4
        || !works.keys().map(String::as_str).eq([
            "Forest 01",
            "Sunset 01",
            "Sunset 02",
            "Sunset 03",
        ])
        || page.properties.len() != 4
        || page.properties.iter().any(|row| {
            row.values
                .first()
                .and_then(|v| v.value.as_ref())
                .and_then(serde_json::Value::as_str)
                != Some("fixture")
        })
    {
        return Err(denied());
    }
    Ok(works)
}
