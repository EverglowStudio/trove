//! Historical evidence is immutable provenance, not the new executable's identity.
use super::{Args, Result, check, io};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{BufRead, BufReader, Read},
    path::{Path, PathBuf},
};
use weft_core::items::*;

pub const ITEMS: u64 = 1_000_000;
pub const EDGES: u64 = 1_042_143;
pub const EPOCH: &str = "40163ba4-1559-41fc-b446-857af03003c4";
pub const WRITER: u64 = 5_613_729_285_382_879_205;
pub const DOC_ORDINALS: [u64; 3] = [10_000, 10_010, 10_020];
const REPORTS: [(&str, &str); 3] = [
    (
        "seed.json",
        "619f1b57b59286b08a38e334739876bc4ea2ba014c929e77462150b2554ae434",
    ),
    (
        "probe.json",
        "7b51abfcebb58de853fa8685e939744f134e745e31973d1beac224699eceead8",
    ),
    (
        "raw-audit.json",
        "8df3ca8710a7f7c69fc2424d1d55e01094be275e586a7f7d1e41bdbf0eaa579a",
    ),
];
const INPUTS: [(&str, &str, u64); 3] = [
    (
        "manifest.json",
        "0a409f6481e8f4fc4a4f067adb0f1cbf9a58fbdf51ac5dc5e504c2e9bd18ca91",
        0,
    ),
    (
        "items.ndjson",
        "cdec89b4174c19ec7e8e6d3b59234b4fa5ded634817ae29ea3ede86e5ebe48e3",
        185_767_303,
    ),
    (
        "edges.ndjson",
        "6b6cfc4831c6c6ed73bd34b0c046bba7d74a3a0fa834918bcef9d6e58a6ddd1d",
        99_136_242,
    ),
];

#[derive(Clone, Serialize, Deserialize)]
pub struct Recipe {
    pub ordinal: u64,
    pub input_id: String,
    pub item_id: String,
    pub seed: String,
    pub bytes: usize,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Corpus {
    pub run_id: String,
    pub source_root: PathBuf,
    pub target_root: PathBuf,
    pub old_evidence_root: PathBuf,
    pub fixtures: PathBuf,
    pub old_source: Value,
    pub report_hashes: BTreeMap<String, String>,
    pub sidecar_hashes: BTreeMap<String, String>,
    pub original: ItemSpaceState,
    pub original_projection: String,
    pub roots: Vec<String>,
    pub root_id: String,
    pub cold: Item,
    pub moved: ItemEdge,
    pub anchor: ItemEdge,
    pub recipes: Vec<Recipe>,
}

pub fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "p21-rooted-million".into(),
    }
}

pub fn original_state(state: &ItemSpaceState) -> Result<()> {
    check(
        state.key == space()
            && state.epoch == EPOCH
            && state.peer_id == WRITER
            && state.head == 1999
            && state.change_head == 1999
            && state.pending == 0
            && state.item_count == ITEMS
            && state.edge_count == EDGES
            && state.applied_version
                == vec![ItemPeerVersion {
                    peer_id: WRITER,
                    counter: 1999,
                }],
        "source is not the original post-probe/post-audit 1999 library",
    )
}

fn complete(report: &Value) -> Result<()> {
    check(
        report["schema"] == 1
            && report["status"] == "complete"
            && report["first_error"].is_null()
            && report["close_error"].is_null()
            && report["repeated_close_error"].is_null()
            && report["errors_in_order"]
                .as_array()
                .is_some_and(Vec::is_empty),
        "original report did not complete its operation and owned closes",
    )
}

pub fn load(args: &Args) -> Result<Corpus> {
    let mut reports = Vec::new();
    let mut report_hashes = BTreeMap::new();
    for (name, hash) in REPORTS {
        let path = args.old_evidence_root.join(name);
        check(
            io::file_hash(&path)? == hash,
            "historical report SHA mismatch",
        )?;
        let value: Value = io::read(&path, 8 * 1024 * 1024)?;
        complete(&value)?;
        report_hashes.insert(name.into(), hash.into());
        reports.push(value);
    }
    let seed = &reports[0]["result"]["seed"];
    let probe = &reports[1]["result"]["probe"];
    let audit = &reports[2]["result"];
    let source_root: PathBuf = serde_json::from_value(seed["library_root"].clone())?;
    let fixtures: PathBuf = serde_json::from_value(seed["fixture"].clone())?;
    check(
        source_root == args.source_root
            && fixtures == args.fixtures
            && source_root.canonicalize()? == source_root
            && fixtures.canonicalize()? == fixtures
            && seed["limit"] == ITEMS
            && seed["workspace_id"] == space().workspace_id
            && seed["schema"] == 1,
        "old source root/fixture/space/size/schema binding mismatch",
    )?;
    check(
        reports.iter().all(|r| r["source"] == seed["source"])
            && seed["source"]["executable_sha256"]
                == "a3788ed8fcf13ea8989cb554d7c6a8a846c9948a407ab641ddf1cc34db03f5c1"
            && seed["source"]["compiled_cargo_lock_sha256"]
                == "52c1bc4730f6653fb4a98705da89dbe3cdb7f77c539bddeb8d0bf4ea112ba8e1",
        "historical data provenance mismatch",
    )?;
    let original: ItemSpaceState = serde_json::from_value(probe["state"].clone())?;
    original_state(&original)?;
    check(
        audit["state"] == probe["state"],
        "probe/audit state mismatch",
    )?;
    let sidecar_hashes: BTreeMap<String, String> =
        serde_json::from_value(seed["sidecar_sha256"].clone())?;
    let names = [
        "commands.ndjson",
        "edges.command-map",
        "edges.uuid-map",
        "incoming.counts",
        "items.command-map",
        "items.uuid-map",
    ];
    check(sidecar_hashes.len() == names.len(), "sidecar set changed")?;
    for name in names {
        check(
            sidecar_hashes.get(name).is_some_and(|h| h.len() == 64)
                && io::file_hash(&args.old_evidence_root.join(name))? == sidecar_hashes[name],
            "historical sidecar SHA mismatch",
        )?;
    }
    for (name, hash, bytes) in INPUTS {
        let path = fixtures.join(name);
        check(io::file_hash(&path)? == hash, "original input SHA mismatch")?;
        if bytes != 0 {
            check(
                File::open(path)?.metadata()?.len() == bytes,
                "original input length",
            )?;
        }
    }
    let mut ids = io::IdMap::open(&args.old_evidence_root.join("items.uuid-map"), ITEMS)?;
    let recipes = recipes(&fixtures.join("items.ndjson"), &mut ids)?;
    let original_projection = audit["projection"]["ordered_projection_sha256"]
        .as_str()
        .ok_or("original projection hash")?
        .to_owned();
    check(
        original_projection == "91b1abbfb102ca921ef70cfff632e13751a77cae6852cc215a57c8ee4ad46dbf",
        "post-audit projection mismatch",
    )?;
    Ok(Corpus {
        run_id: args.run_id.clone(),
        source_root,
        target_root: args.target_root.clone(),
        old_evidence_root: args.old_evidence_root.clone(),
        fixtures,
        old_source: seed["source"].clone(),
        report_hashes,
        sidecar_hashes,
        original,
        original_projection,
        roots: serde_json::from_value(seed["roots"].clone())?,
        root_id: ids.get(0)?,
        cold: serde_json::from_value(probe["cold_item"].clone())?,
        moved: serde_json::from_value(probe["moved"].clone())?,
        anchor: serde_json::from_value(probe["name_collision_anchor"].clone())?,
        recipes,
    })
}

fn recipes(path: &Path, ids: &mut io::IdMap) -> Result<Vec<Recipe>> {
    let mut reader = BufReader::new(File::open(path)?);
    let mut selected = Vec::new();
    for ordinal in 0..=DOC_ORDINALS[2] {
        let mut line = Vec::new();
        (&mut reader).take(65_537).read_until(b'\n', &mut line)?;
        check(
            line.len() <= 65_536 && line.last() == Some(&b'\n'),
            "bounded input row",
        )?;
        if DOC_ORDINALS.contains(&ordinal) {
            let row: Value = serde_json::from_slice(&line)?;
            let input_id = format!("input-{ordinal:09}");
            check(
                row["input_id"] == input_id
                    && row["kind"] == "document"
                    && row["text_bytes"] == 4096,
                "fixed document ordinal/recipe mismatch",
            )?;
            let seed = row["text_seed"]
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or("text seed")?;
            selected.push(Recipe {
                ordinal,
                input_id,
                item_id: ids.get(ordinal)?,
                seed: seed.into(),
                bytes: 4096,
            });
        }
    }
    check(
        selected.len() == 3,
        "two selected and one never-selected recipe required",
    )?;
    Ok(selected)
}

/// Exact UTF-8 recipe in workspace tools/product_fixtures.py::text_bytes.
pub fn text(recipe: &Recipe, revision: u32) -> Result<String> {
    check(
        recipe.bytes == 4096 && revision <= 33,
        "fixed body recipe bounds",
    )?;
    let mut bytes = Vec::with_capacity(recipe.bytes + 64);
    let mut block = 0;
    while bytes.len() < recipe.bytes {
        let digest = format!(
            "{:x}",
            Sha256::digest(format!("{}:{}:{block}", recipe.seed, recipe.input_id).as_bytes())
        );
        let line = format!("段落 {block:08} / {}：{digest}。\n", recipe.input_id);
        let remaining = recipe.bytes - bytes.len();
        let mut end = line.len().min(remaining);
        while !line.is_char_boundary(end) {
            end -= 1;
        }
        bytes.extend_from_slice(&line.as_bytes()[..end]);
        if end < line.len() {
            bytes.resize(recipe.bytes, b' ');
        }
        block += 1;
    }
    if revision != 0 {
        bytes.extend_from_slice(format!("\nP21 offline revision {revision:02}\n").as_bytes());
    }
    Ok(String::from_utf8(bytes)?)
}
