//! Shared UI smoke fixture verification and 6-scenario native CAS seeding.

use super::UiFfiError;
use std::collections::BTreeMap;
use trove_core::library::{
    ItemFilter, ItemQuery, ItemQueryPageRequest, ItemQueryScope, Library,
    catalog::{WORK_TYPE, facts::SOURCE_PROVIDER},
};
use trove_ui::smoke::SmokeScenario;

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

/// Verify that `library` contains one of the 6 exact isolated synthetic UI smoke fixtures
/// with EVERY work tagged `source_provider = "fixture"`, strictly rejecting empty or
/// production libraries.
pub(super) async fn verify_any_smoke_fixture(
    library: &Library,
) -> Result<SmokeScenario, UiFfiError> {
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
            limit: 64,
            paths: vec![vec![SOURCE_PROVIDER.into()]],
        })
        .await
        .map_err(|_| failure("cannot verify smoke fixture provenance"))?;

    if page.total == 0
        || page.total > 64
        || page.page.entries.len() as u64 != page.total
        || page.properties.len() != page.page.entries.len()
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

    let mut actual_titles: Vec<String> = page
        .page
        .entries
        .iter()
        .map(|entry| entry.item.title.clone())
        .collect();
    actual_titles.sort();

    for scenario in SmokeScenario::ALL {
        let expected = trove_ui::smoke_fixture::scenario_expected_work_titles(scenario);
        if actual_titles == expected {
            return Ok(scenario);
        }
    }
    Err(denied())
}

#[cfg(unix)]
impl crate::TroveLibrary {
    /// Seed any of the 6 isolated smoke scenarios into a fresh local native `TroveHost`,
    /// importing real PNG/MP4 bytes into CAS and marking every file item `LocalFileStatus::Ready`.
    pub async fn seed_ui_smoke_native_scenario(
        root: String,
        workspace_id: String,
        scenario_name: &str,
    ) -> Result<String, crate::LibraryError> {
        use crate::LibraryError;
        use std::{collections::BTreeSet, io::Write, path::Path};
        use weft_core::items::LocalFileStatus;

        let scenario =
            SmokeScenario::parse(scenario_name).map_err(|_| LibraryError::InvalidInput)?;
        if scenario == SmokeScenario::SearchAndRate {
            return crate::library::smoke::seed_native(root, workspace_id).await;
        }
        let path = Path::new(&root);
        let valid_ws = crate::library::valid_scope(&workspace_id)
            && workspace_id
                .strip_prefix("ui-smoke-")
                .is_some_and(|suffix| !suffix.is_empty());
        if !valid_ws || !path.is_absolute() || path.try_exists().unwrap_or(true) {
            return Err(LibraryError::InvalidInput);
        }

        let library = Self::initialize_local(root, workspace_id).await?;
        let seed_result = async {
            let host = library.native_host().ok_or(LibraryError::Unsupported)?;
            let owner = host.files().owner();
            let blobs = trove_ui::smoke_fixture::scenario_media_blobs(scenario)
                .map_err(|_| LibraryError::Media)?;
            let mut imported_hashes = BTreeSet::new();
            for blob in &blobs {
                let staging_root = host.files().root().to_owned();
                let payload = blob.bytes.clone();
                let tmp = tokio::task::spawn_blocking(move || {
                    let mut file = tempfile::NamedTempFile::new_in(staging_root)
                        .map_err(|_| LibraryError::Storage)?;
                    file.write_all(&payload)
                        .map_err(|_| LibraryError::Storage)?;
                    Ok::<_, LibraryError>(file)
                })
                .await
                .map_err(|_| LibraryError::Worker)??;
                let manifest = host
                    .files()
                    .files()
                    .import_file(tmp.path())
                    .await
                    .map_err(|_| LibraryError::Storage)?;
                if manifest.hash != blob.hash || manifest.size != blob.size {
                    return Err(LibraryError::Integrity);
                }
                imported_hashes.insert(manifest.hash);
            }

            let (core, _) = library.core_library();
            let fixture_json = trove_ui::smoke_fixture::seed_scenario(&core, scenario)
                .await
                .map_err(|_| LibraryError::Storage)?;

            #[derive(serde::Deserialize)]
            struct SeededPayload {
                #[serde(default)]
                files: Vec<trove_ui::smoke_fixture::SeededFileRecord>,
            }
            let payload: SeededPayload =
                serde_json::from_str(&fixture_json).map_err(|_| LibraryError::Integrity)?;
            for file in &payload.files {
                if !imported_hashes.contains(&file.hash) {
                    return Err(LibraryError::Integrity);
                }
                let ready = owner
                    .item_mark_local_ready(core.space(), file.file_item_id.clone())
                    .await
                    .map_err(|_| LibraryError::Storage)?;
                if ready.item_id != file.file_item_id
                    || ready.status != LocalFileStatus::Ready
                    || ready.hash != file.hash
                    || ready.verified_bytes != file.size
                {
                    return Err(LibraryError::Integrity);
                }
            }
            Ok::<String, LibraryError>(fixture_json)
        }
        .await;

        let report = library.close().await;
        if report.first_error.is_some()
            || !report.cleanup_errors.is_empty()
            || !report.media_drained
            || !report.client_local_drained
            || !report.client_cleanup_acknowledged
            || report.host_closed != Some(true)
            || !report.cache_closed
        {
            return Err(LibraryError::Worker);
        }
        seed_result
    }
}
