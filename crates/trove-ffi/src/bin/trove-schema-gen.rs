//! Deterministic single-source UI schema generator CLI (`--write` / `--check`).
//!
//! Generates:
//! - `apps/apple/Sources/UI/GeneratedModels.swift`
//! - `packages/panels/src/generated-types.ts`

#[cfg(target_arch = "wasm32")]
fn main() {}

#[cfg(not(target_arch = "wasm32"))]
fn main() -> std::process::ExitCode {
    use std::path::PathBuf;
    use std::process::ExitCode;
    use trove_ffi::ui::schema::{
        SWIFT_OUTPUT_REL_PATH, TS_OUTPUT_REL_PATH, canonical_schema, render_swift,
        render_typescript,
    };

    let args: Vec<String> = std::env::args().skip(1).collect();
    let check_only = args.iter().any(|a| a == "--check");
    let write_files = args.iter().any(|a| a == "--write") || !check_only;

    let repo_root = args
        .windows(2)
        .find_map(|w| (w[0] == "--root").then(|| PathBuf::from(&w[1])))
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .and_then(|p| p.parent())
                .expect("crates/trove-ffi sits two levels under trove repo root")
                .to_path_buf()
        });

    let doc = canonical_schema();
    let targets = [
        (repo_root.join(SWIFT_OUTPUT_REL_PATH), render_swift(&doc)),
        (repo_root.join(TS_OUTPUT_REL_PATH), render_typescript(&doc)),
    ];

    let mut drifted = false;
    for (path, expected) in targets {
        if check_only {
            match std::fs::read_to_string(&path) {
                Ok(actual) if actual == expected => {
                    println!("OK: {}", path.display());
                }
                Ok(_) => {
                    eprintln!("DRIFT: {} does not match live Rust schema", path.display());
                    drifted = true;
                }
                Err(err) => {
                    eprintln!("MISSING: {} ({err})", path.display());
                    drifted = true;
                }
            }
        } else if write_files {
            if let Some(parent) = path.parent()
                && let Err(err) = std::fs::create_dir_all(parent)
            {
                eprintln!("ERROR creating {}: {err}", parent.display());
                return ExitCode::FAILURE;
            }
            if let Err(err) = std::fs::write(&path, expected) {
                eprintln!("ERROR writing {}: {err}", path.display());
                return ExitCode::FAILURE;
            }
            println!("WROTE: {}", path.display());
        }
    }

    if drifted {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
