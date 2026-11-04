//! Admit only the exact successful raw-transfer receipt. No database query
//! contributes an expected state, identity or import completion claim.
use crate::{Args, Failure, Result, read_bounded, regular, source};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};
use trove_core::library::ItemSpaceState;

pub struct Binding {
    pub database: PathBuf,
    pub state: ItemSpaceState,
    pub summary: Value,
}

pub fn pinned(path: &Path, expected: &str) -> Result<Value> {
    if expected.len() != 64 || !expected.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Failure("receipt_sha256"));
    }
    let bytes = read_bounded(path, 16 * 1024 * 1024)?;
    if source::hex(&Sha256::digest(&bytes)) != expected {
        return Err(Failure("receipt_changed"));
    }
    serde_json::from_slice(&bytes).map_err(|_| Failure("receipt_json"))
}

fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or(Failure("transfer_shape"))
}

pub fn admit(args: &Args) -> Result<Binding> {
    let transfer = pinned(&args.transfer_report, &args.transfer_sha256)?;
    if transfer["mode"] != "metadata-graph-transfer"
        || transfer["status"] != "passed"
        || transfer["finished"].as_str().is_none_or(str::is_empty)
        || transfer["result"]["transfer_complete"] != true
        || transfer["result"]["resources_closed"] != true
        || transfer["result"]["outcome"] != "completed"
        || transfer["all_wrappers_waited"] != true
        || transfer["source_identity_unchanged"] != true
        || transfer["scope"]["resume"].as_bool().is_none()
        || transfer["remaining_objects"]
            .as_array()
            .is_none_or(|v| !v.is_empty())
    {
        return Err(Failure("transfer_not_complete_closed"));
    }

    let source_database = args.import_root.join("library.sqlite");
    if Path::new(required(&transfer["scope"], "source_database")?) != source_database {
        return Err(Failure("transfer_source_root"));
    }
    let frozen = &transfer["expected_source"];
    let source_expected = pinned(
        Path::new(required(frozen, "path")?),
        required(frozen, "sha256")?,
    )?;
    if frozen["ready_checked_before_receive"] != true
        || frozen["inputs_unchanged"] != true
        || frozen["expected"] != source_expected["expected"]
        || source_expected["scope"]["sql_schema"] != 10
        || source_expected["scope"]["source_database"] != transfer["scope"]["source_database"]
    {
        return Err(Failure("transfer_source_expected"));
    }
    let source_before = &transfer["results"]["serve"]["measurement"]["result"]["source_before"];
    for role in ["serve", "receive"] {
        let result = &transfer["results"][role];
        let measured = &result["measurement"];
        if result["normal_close"] != true
            || result["unknown"] != false
            || result["errors"].as_array().is_none_or(|v| !v.is_empty())
            || result["process"]["exit_code"] != 0
            || result["process"]["status"] != "passed"
            || measured["schema_version"] != 1
            || measured["suite"] != "metadata_transfer"
            || measured["phase"] != role
            || measured["status"] != "passed"
            || measured["business_status"] != "passed"
            || !measured["error"].is_null()
            || measured["input"]["space"] != transfer["scope"]["space"]
            || measured["result"]["source_before"] != *source_before
            || measured["result"]["source_after"] != *source_before
        {
            return Err(Failure("transfer_role_not_closed"));
        }
    }
    let expected_fields = frozen["expected"]
        .as_object()
        .ok_or(Failure("transfer_source_expected"))?;
    for (key, value) in expected_fields {
        if source_before.get(key) != Some(value) {
            return Err(Failure("transfer_source_state"));
        }
    }
    let receive = &transfer["results"]["receive"]["measurement"]["result"];
    let state: ItemSpaceState = serde_json::from_value(receive["target_after"].clone())
        .map_err(|_| Failure("transfer_target_state"))?;
    if state.pending != 0
        || state.key.app_id != "trove"
        || serde_json::to_value(&state.key).map_err(|_| Failure("encoding"))?
            != transfer["scope"]["space"]
        || receive["target_after"]["epoch"] != receive["target_before"]["epoch"]
        || receive["target_after"]["epoch"] == source_before["epoch"]
        || receive["terminal_pending_page"]["entries"] != json!([])
        || receive["terminal_pending_page"]["has_more"] != false
        || receive["chunks"] != receive["durable_chunks"]
    {
        return Err(Failure("transfer_target_state"));
    }
    for key in ["head", "item_count", "edge_count", "applied_version"] {
        if receive["target_after"][key] != source_before[key] {
            return Err(Failure("transfer_not_converged"));
        }
    }
    for key in ["through", "batches", "durable_batches_at_receive"] {
        if receive[key] != source_before["head"] {
            return Err(Failure("transfer_not_converged"));
        }
    }
    let database = PathBuf::from(required(&transfer["scope"], "target_database")?);
    regular(&database)?;
    regular(&source_database)?; // Stat only; never open the old library.
    let target_meta = fs::metadata(&database).map_err(|_| Failure("target_metadata"))?;
    for protected in [
        &source_database,
        &args.source,
        &args.import_root.join("import.sqlite"),
    ] {
        let metadata = fs::metadata(protected).map_err(|_| Failure("source_metadata"))?;
        if (metadata.dev(), metadata.ino()) == (target_meta.dev(), target_meta.ino()) {
            return Err(Failure("target_aliases_source"));
        }
    }
    Ok(Binding {
        summary: json!({"transfer_report_sha256":args.transfer_sha256,
            "import_report_sha256":args.import_report_sha256,
            "target_database":database, "expected_target_state":state,
            "expected_source":frozen, "target_binding":"actual_complete_raw_transfer_receipt",
            "original_library_opened":false, "target_import_marker_created":false,
            "expected_refreshed_from_database":false, "coverage":"full"}),
        database,
        state,
    })
}
