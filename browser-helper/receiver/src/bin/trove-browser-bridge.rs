#[cfg(unix)]
mod unix {
    use std::{fs::OpenOptions, io::Write, os::unix::fs::OpenOptionsExt, path::PathBuf};

    use clap::{Parser, Subcommand};
    use trove_browser_contract::{Capture, MAX_LIFETIME_MS, unix_ms};
    use trove_browser_helper::{
        CancellationToken,
        native::{Client, Config, Error, Selection, default_directory},
    };
    use uuid::Uuid;

    #[derive(Parser)]
    #[command(about = "Typed local browser handoff; no download, credential update or publication")]
    pub struct Args {
        #[arg(long)]
        directory: Option<PathBuf>,
        #[arg(long)]
        extension_origin: String,
        #[command(subcommand)]
        command: Command,
    }

    #[derive(Subcommand)]
    enum Command {
        List {
            #[arg(long)]
            page_url: String,
            /// Probe only this already-known profile UUID.
            #[arg(long)]
            browser_id: Option<String>,
            #[arg(long)]
            expires_at_ms: Option<u64>,
        },
        Capture {
            #[arg(long)]
            page_url: String,
            #[arg(long)]
            output: PathBuf,
            /// Request session headers only using Chrome's existing site/cookies permissions.
            #[arg(long)]
            include_session: bool,
            #[arg(long, requires = "tab_id")]
            browser_id: Option<String>,
            #[arg(long, requires = "browser_id")]
            tab_id: Option<u64>,
            #[arg(long)]
            request_id: Option<String>,
            #[arg(long)]
            expires_at_ms: Option<u64>,
        },
    }

    fn expiry(value: Option<u64>) -> Result<u64, Error> {
        Ok(value.unwrap_or(unix_ms().map_err(|_| Error::Expired)? + MAX_LIFETIME_MS))
    }

    fn save(path: &std::path::Path, capture: &Capture) -> Result<(), Error> {
        let bytes = capture
            .encode(unix_ms().map_err(|_| Error::Expired)?)
            .map_err(|_| Error::Protocol)?;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_CLOEXEC)
            .open(path)
            .map_err(|_| Error::InvalidRequest)?;
        file.write_all(&bytes)
            .and_then(|()| file.sync_all())
            .map_err(|_| Error::CaptureFailed)
    }

    pub async fn run(args: Args) -> Result<(), Error> {
        let client = Client::new(Config {
            directory: match args.directory {
                Some(path) => path,
                None => default_directory()?,
            },
            extension_origin: args.extension_origin,
        })?;
        match args.command {
            Command::List {
                page_url,
                browser_id,
                expires_at_ms,
            } => {
                let tabs = client
                    .list(&page_url, expiry(expires_at_ms)?, browser_id.as_deref())
                    .await?;
                println!(
                    "{}",
                    serde_json::to_string(&tabs).map_err(|_| Error::Protocol)?
                );
            }
            Command::Capture {
                page_url,
                output,
                include_session,
                browser_id,
                tab_id,
                request_id,
                expires_at_ms,
            } => {
                let selected = match (browser_id, tab_id) {
                    (Some(browser_id), Some(tab_id)) => Some(Selection { browser_id, tab_id }),
                    (None, None) => None,
                    _ => return Err(Error::InvalidRequest),
                };
                let request_id = request_id.unwrap_or_else(|| Uuid::new_v4().to_string());
                let expires_at_ms = expiry(expires_at_ms)?;
                let stop = CancellationToken::new();
                let signal_stop = stop.clone();
                let mut terminate =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                        .map_err(|_| Error::Disconnected)?;
                let signal = tokio::spawn(async move {
                    tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
                    signal_stop.cancel();
                });
                let result = client
                    .capture(
                        &request_id,
                        &page_url,
                        expires_at_ms,
                        include_session,
                        selected.as_ref(),
                        &stop,
                    )
                    .await;
                signal.abort();
                let _ = signal.await;
                let capture = result?;
                save(&output, &capture)?;
                let receipt = capture.receipt().map_err(|_| Error::Protocol)?;
                println!(
                    "{}",
                    serde_json::to_string(&receipt).map_err(|_| Error::Protocol)?
                );
            }
        }
        Ok(())
    }

    pub fn arguments() -> Result<Option<Args>, Error> {
        match Args::try_parse() {
            Ok(args) => Ok(Some(args)),
            Err(error)
                if matches!(
                    error.kind(),
                    clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
                ) =>
            {
                error.print().map_err(|_| Error::Disconnected)?;
                Ok(None)
            }
            Err(_) => Err(Error::InvalidRequest),
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::os::unix::fs::PermissionsExt;
        use trove_browser_contract::CapturedPage;

        #[test]
        fn list_accepts_only_an_explicit_profile_selector_without_a_tab_guess() {
            let base = [
                "trove-browser-bridge",
                "--extension-origin",
                "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "list",
                "--page-url",
                "https://example.test/page",
            ];
            let all = Args::try_parse_from(base).unwrap();
            assert!(matches!(
                all.command,
                Command::List {
                    browser_id: None,
                    ..
                }
            ));
            let one = Args::try_parse_from(
                base.into_iter()
                    .chain(["--browser-id", "10000000-0000-4000-8000-000000000002"]),
            )
            .unwrap();
            assert!(
                matches!(one.command, Command::List { browser_id: Some(id), .. }
                if id == "10000000-0000-4000-8000-000000000002")
            );
        }

        #[test]
        fn session_is_default_off_and_requires_explicit_flag() {
            let base = [
                "trove-browser-bridge",
                "--extension-origin",
                "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "capture",
                "--page-url",
                "https://example.test/page",
                "--output",
                "/tmp/synthetic-capture",
            ];
            let default = Args::try_parse_from(base).unwrap();
            assert!(matches!(
                default.command,
                Command::Capture {
                    include_session: false,
                    ..
                }
            ));
            let enabled =
                Args::try_parse_from(base.into_iter().chain(["--include-session"])).unwrap();
            assert!(matches!(
                enabled.command,
                Command::Capture {
                    include_session: true,
                    ..
                }
            ));
        }

        #[test]
        fn output_is_private_create_new_and_never_replaces() {
            let path = std::env::temp_dir().join(format!("trove-native-output-{}", Uuid::new_v4()));
            let now = unix_ms().unwrap();
            let capture = Capture {
                version: 1,
                capture_id: Uuid::new_v4().to_string(),
                provider: "video".into(),
                captured_at_ms: now,
                expires_at_ms: now + 10_000,
                page: CapturedPage {
                    url: "https://example.test/page".into(),
                    title: "test".into(),
                    source_key: None,
                    headers: None,
                },
                media: vec![],
            };
            save(&path, &capture).unwrap();
            let bytes = std::fs::read(&path).unwrap();
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
            assert_eq!(save(&path, &capture), Err(Error::InvalidRequest));
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
            std::fs::remove_file(path).unwrap();
        }
    }
}

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    let result = match unix::arguments() {
        Ok(Some(args)) => unix::run(args).await,
        Ok(None) => Ok(()),
        Err(code) => Err(code),
    };
    match result {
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
