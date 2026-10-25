//! Coordinator-run, authenticated Library media Library fixture; never fabricates media or Ready.

#[cfg(unix)]
#[path = "web_library_fixture/app.rs"]
mod app;

#[cfg(unix)]
fn main() -> std::process::ExitCode {
    app::main()
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("web_library_fixture 需要 Unix 原生宿主");
    std::process::ExitCode::FAILURE
}
