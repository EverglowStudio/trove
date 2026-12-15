//! Exercise the real extension checkpoint adapter against the native executable.
//! Only metadata and synthetic command outcomes cross the child process pipes.
#![cfg(unix)]

#[test]
fn extension_native_capture_journal() {
    let status = std::process::Command::new("node")
        .args(["--test", "--test-timeout=15000", "tests/capture-native.mjs"])
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../extension"))
        .env(
            "TROVE_BROWSER_NATIVE_BIN",
            env!("CARGO_BIN_EXE_trove-browser-native"),
        )
        .status()
        .expect("Node is required for the extension contract");
    assert!(status.success());
}
