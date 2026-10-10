#[cfg(unix)]
use std::os::fd::AsFd;

#[cfg(unix)]
use trove_browser_helper::native::{Config, Error, Pipe, default_directory, run_host};

#[cfg(unix)]
async fn host() -> Result<(), Error> {
    let mut args = std::env::args_os().skip(1);
    let origin = args
        .next()
        .ok_or(Error::InvalidRequest)?
        .into_string()
        .map_err(|_| Error::InvalidRequest)?;
    if args.next().is_some() {
        return Err(Error::InvalidRequest);
    }
    let origin = origin.strip_suffix('/').unwrap_or(&origin).to_owned();
    let config = Config {
        directory: default_directory()?,
        extension_origin: origin,
    };
    let input = std::io::stdin()
        .as_fd()
        .try_clone_to_owned()
        .map_err(|_| Error::Disconnected)?;
    let output = std::io::stdout()
        .as_fd()
        .try_clone_to_owned()
        .map_err(|_| Error::Disconnected)?;
    run_host(config, Pipe::new(input)?, Pipe::new(output)?).await
}

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    match host().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(code) => {
            eprintln!("{{\"code\":\"{code}\"}}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("{{\"code\":\"unsupported_page\"}}");
    std::process::ExitCode::FAILURE
}
