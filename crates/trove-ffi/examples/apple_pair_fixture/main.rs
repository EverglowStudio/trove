//! Synthetic, authenticated loopback Host for the Apple Pair contracts.
//! Run with a private TMPDIR, a pinned weft-media-derive binary and media tool directory.
//! Pass --capture with TROVE_BROWSER_BIN, TROVE_BROWSER_SHA256 and TROVE_BROWSER_ARTIFACT
//! for the live receiver contract. Without it, only the two capture admission cases apply.
//! Consume environment.json privately. Create "stop" beside it after the last client closes.

#[cfg(unix)]
mod host;

#[cfg(unix)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    host::main()
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("apple_pair_fixture requires a Unix host");
    std::process::ExitCode::FAILURE
}
