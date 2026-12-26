//! Print a device-compatible index for the named subdirectories of the current directory.
use serde_json::{Value, json};
use std::{collections::BTreeSet, error::Error, fs, path::Path};
use trove_media_library::Package;

fn index(root: &Path, names: impl IntoIterator<Item = String>) -> Result<String, Box<dyn Error>> {
    let mut ids = BTreeSet::new();
    let mut entries = Vec::new();
    for name in names {
        if name.is_empty()
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
            || entries.len() == 256
        {
            return Err("use up to 256 simple directory names".into());
        }
        let dir = root.join(&name);
        let manifest = fs::read_to_string(dir.join("manifest.json"))?;
        let script = (serde_json::from_str::<Value>(&manifest)?["entry"] == "main.js")
            .then(|| fs::read_to_string(dir.join("main.js")))
            .transpose()?;
        let package = Package::parse(&manifest, script.as_deref())?;
        let preview = package.preview();
        if !ids.insert(preview.id.clone()) {
            return Err(format!("duplicate package ID in {name}").into());
        }
        entries.push(json!({
            "id": preview.id,
            "manifest": format!("{name}/manifest.json"),
            "digest": preview.digest,
        }));
    }
    let output = serde_json::to_string_pretty(&entries)?;
    if entries.is_empty() || output.len() >= 64 * 1024 {
        return Err("the index must contain packages and fit in 64 KiB".into());
    }
    Ok(output)
}

fn main() -> Result<(), Box<dyn Error>> {
    println!("{}", index(Path::new("."), std::env::args().skip(1))?);
    Ok(())
}

#[test]
fn example_index_is_deterministic_and_rejects_duplicate_ids() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples");
    let names = ["series", "metadata", "script", "scraper"].map(String::from);
    let raw = index(&root, names.clone()).unwrap();
    assert_eq!(raw, index(&root, names).unwrap());
    let entries: Vec<trove_media_library::RepositoryEntry> = serde_json::from_str(&raw).unwrap();
    assert_eq!(entries.len(), 4);
    assert_eq!(entries[3].manifest, "scraper/manifest.json");
    assert!(index(&root, ["series".into(), "series".into()]).is_err());
    assert!(index(&root, ["../series".into()]).is_err());
}
