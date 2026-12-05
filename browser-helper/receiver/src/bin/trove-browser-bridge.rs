#[cfg(unix)]
mod unix {
    use std::{
        fs::OpenOptions,
        io::{Read, Write},
        os::{
            fd::AsFd,
            unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt},
        },
        path::{Path, PathBuf},
    };

    use clap::{Parser, Subcommand};
    use trove_browser_contract::{Capture, MAX_LIFETIME_MS, unix_ms};
    use trove_browser_helper::{
        CancellationToken,
        native::{
            BridgeErrorCode, BridgeResponseFrame, BridgeStateSnapshot, CaptureOptions, Client,
            Config, Error, MAX_CONTROL_BYTES, MediaSelection, Pipe, Selection, default_directory,
            load_configured_nodes,
        },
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
            #[arg(
                long,
                required_unless_present = "page_url_file",
                conflicts_with = "page_url_file"
            )]
            page_url: Option<String>,
            /// Read one strict JSON string containing the full page URL from a private file.
            #[arg(long, required_unless_present = "page_url")]
            page_url_file: Option<PathBuf>,
            /// Probe only this already-known profile UUID.
            #[arg(long)]
            browser_id: Option<String>,
            #[arg(long)]
            expires_at_ms: Option<u64>,
        },
        Capture {
            #[arg(
                long,
                required_unless_present = "page_url_file",
                conflicts_with = "page_url_file"
            )]
            page_url: Option<String>,
            /// Read one strict JSON string containing the full page URL from a private file.
            #[arg(long, required_unless_present = "page_url")]
            page_url_file: Option<PathBuf>,
            #[arg(long)]
            output: PathBuf,
            /// Request session headers only using Chrome's existing site/cookies permissions.
            #[arg(long)]
            include_session: bool,
            /// Read a strict {provider,url} media selection from a private input file.
            #[arg(long, conflicts_with = "media_selection_stdin")]
            media_selection_file: Option<PathBuf>,
            /// Read the same bounded selection from private stdin, never argv.
            #[arg(long)]
            media_selection_stdin: bool,
            #[arg(long, requires = "tab_id")]
            browser_id: Option<String>,
            #[arg(long, requires = "browser_id")]
            tab_id: Option<u64>,
            #[arg(long)]
            request_id: Option<String>,
            #[arg(long)]
            expires_at_ms: Option<u64>,
        },
        /// Attach a live multi-node state publisher & bridge session to a Chrome profile socket.
        ServeBridge {
            #[arg(long)]
            browser_id: String,
        },
    }

    fn expiry(value: Option<u64>) -> Result<u64, Error> {
        let now = unix_ms().map_err(|_| Error::Expired)?;
        let expires = value.unwrap_or(now + MAX_LIFETIME_MS);
        if expires <= now || expires - now > MAX_LIFETIME_MS {
            return Err(Error::Expired);
        }
        Ok(expires)
    }

    fn read_bounded(input: impl Read) -> Result<Vec<u8>, Error> {
        let mut bytes = Vec::new();
        input
            .take((MAX_CONTROL_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|_| Error::InvalidRequest)?;
        if bytes.len() > MAX_CONTROL_BYTES {
            return Err(Error::ResourceExhausted);
        }
        Ok(bytes)
    }

    fn read_selection(input: impl Read) -> Result<MediaSelection, Error> {
        MediaSelection::parse(&read_bounded(input)?)
    }

    fn regular_file(path: &Path) -> Result<Vec<u8>, Error> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_CLOEXEC | nix::libc::O_NONBLOCK)
            .open(path)
            .map_err(|_| Error::InvalidRequest)?;
        let metadata = file.metadata().map_err(|_| Error::InvalidRequest)?;
        if !metadata.is_file() || metadata.uid() != nix::unistd::Uid::effective().as_raw() {
            return Err(Error::InvalidRequest);
        }
        read_bounded(file)
    }

    fn selection_file(path: &Path) -> Result<MediaSelection, Error> {
        MediaSelection::parse(&regular_file(path)?)
    }

    fn page_input(value: Option<String>, file: Option<PathBuf>) -> Result<String, Error> {
        match (value, file) {
            (Some(value), None) => Ok(value),
            (None, Some(path)) => {
                serde_json::from_slice(&regular_file(&path)?).map_err(|_| Error::InvalidRequest)
            }
            _ => Err(Error::InvalidRequest),
        }
    }

    async fn selection_pipe(
        pipe: Pipe,
        expires_at_ms: u64,
        stop: &CancellationToken,
    ) -> Result<MediaSelection, Error> {
        use tokio::io::AsyncReadExt;
        let remaining = expires_at_ms.saturating_sub(unix_ms().map_err(|_| Error::Expired)?);
        if stop.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if remaining == 0 {
            return Err(Error::Expired);
        }
        let mut input = pipe.take((MAX_CONTROL_BYTES + 1) as u64);
        let mut bytes = Vec::new();
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Err(Error::Cancelled),
            _ = tokio::time::sleep(std::time::Duration::from_millis(remaining)) => return Err(Error::Expired),
            result = input.read_to_end(&mut bytes) => result.map_err(|_| Error::InvalidRequest)?,
        };
        MediaSelection::parse(&bytes)
    }

    async fn selection_stdin(
        expires_at_ms: u64,
        stop: &CancellationToken,
    ) -> Result<MediaSelection, Error> {
        // Reuse the existing reactor-backed pipe; no blocking stdin worker or
        // detached reader can survive cancellation/expiry while awaiting EOF.
        let fd = std::io::stdin()
            .as_fd()
            .try_clone_to_owned()
            .map_err(|_| Error::InvalidRequest)?;
        let file = std::fs::File::from(fd);
        let metadata = file.metadata().map_err(|_| Error::InvalidRequest)?;
        if metadata.is_file() {
            return read_selection(file);
        }
        if !metadata.file_type().is_fifo() && !metadata.file_type().is_socket() {
            return Err(Error::InvalidRequest);
        }
        selection_pipe(Pipe::new(file.into())?, expires_at_ms, stop).await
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
        let directory = match args.directory {
            Some(path) => path,
            None => default_directory()?,
        };
        let client = Client::new(Config {
            directory: directory.clone(),
            extension_origin: args.extension_origin,
        })?;
        match args.command {
            Command::List {
                page_url,
                page_url_file,
                browser_id,
                expires_at_ms,
            } => {
                let expires_at_ms = expiry(expires_at_ms)?;
                let page_url = page_input(page_url, page_url_file)?;
                let tabs = client
                    .list(&page_url, expires_at_ms, browser_id.as_deref())
                    .await?;
                println!(
                    "{}",
                    serde_json::to_string(&tabs).map_err(|_| Error::Protocol)?
                );
            }
            Command::Capture {
                page_url,
                page_url_file,
                output,
                include_session,
                media_selection_file,
                media_selection_stdin,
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
                let request_id = request_id.unwrap_or_else(|| Uuid::now_v7().to_string());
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
                let result = async {
                    let page_url = page_input(page_url, page_url_file)?;
                    let media_selection = match (media_selection_file, media_selection_stdin) {
                        (Some(path), false) => Some(selection_file(&path)?),
                        (None, true) => Some(selection_stdin(expires_at_ms, &stop).await?),
                        (None, false) => None,
                        _ => return Err(Error::InvalidRequest),
                    };
                    client
                        .capture(
                            &request_id,
                            &page_url,
                            expires_at_ms,
                            CaptureOptions {
                                include_session,
                                media_selection,
                            },
                            selected.as_ref(),
                            &stop,
                        )
                        .await
                }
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
            Command::ServeBridge { browser_id } => {
                let stop = CancellationToken::new();
                let cancel = stop.clone();
                let mut terminate =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                        .map_err(|_| Error::Disconnected)?;
                let signal = tokio::spawn(async move {
                    tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
                    cancel.cancel();
                });
                let initial = BridgeStateSnapshot {
                    host_connected: true,
                    nodes: load_configured_nodes(&directory),
                    ..Default::default()
                };
                let (_tx, mut rx) = tokio::sync::watch::channel(initial);
                let result = client
                    .run_bridge_session(
                        &browser_id,
                        &mut rx,
                        |request| async move {
                            BridgeResponseFrame::error(
                                &request.request_id,
                                BridgeErrorCode::HostUnavailable,
                                None,
                            )
                        },
                        &stop,
                    )
                    .await;
                signal.abort();
                let _ = signal.await;
                result?;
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
        fn page_input_is_required_and_url_or_private_file_are_mutually_exclusive() {
            for command in ["list", "capture"] {
                let mut base = vec![
                    "trove-browser-bridge",
                    "--extension-origin",
                    "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    command,
                ];
                if command == "capture" {
                    base.extend(["--output", "/private/synthetic-capture"]);
                }
                assert!(Args::try_parse_from(&base).is_err());
                let file = Args::try_parse_from(
                    base.iter()
                        .copied()
                        .chain(["--page-url-file", "/private/page.json"]),
                )
                .unwrap();
                let (url, file) = match file.command {
                    Command::List {
                        page_url,
                        page_url_file,
                        ..
                    }
                    | Command::Capture {
                        page_url,
                        page_url_file,
                        ..
                    } => (page_url, page_url_file),
                    Command::ServeBridge { .. } => unreachable!("list/capture fixture"),
                };
                assert!(url.is_none());
                assert_eq!(file, Some(PathBuf::from("/private/page.json")));
                assert!(
                    Args::try_parse_from(base.iter().copied().chain([
                        "--page-url-file",
                        "/private/page.json",
                        "--page-url",
                        "https://example.test/page#full",
                    ]))
                    .is_err()
                );
                assert!(
                    Args::try_parse_from(base.iter().copied().chain(["--page-url-stdin"])).is_err()
                );
            }
            let args = Args::try_parse_from([
                "trove-browser-bridge",
                "--extension-origin",
                "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "capture",
                "--page-url-file",
                "/private/page.json",
                "--media-selection-stdin",
                "--output",
                "/private/synthetic-capture",
            ])
            .unwrap();
            assert!(matches!(
                args.command,
                Command::Capture {
                    media_selection_stdin: true,
                    ..
                }
            ));
        }

        #[test]
        fn private_page_file_preserves_one_strict_json_string_and_uses_regular_file_guards() {
            let path = std::env::temp_dir().join(format!("trove-native-page-{}", Uuid::now_v7()));
            let alias = path.with_extension("link");
            let original = "https://example.test/page?signature=synthetic#show-related";
            std::fs::write(&path, serde_json::to_vec(original).unwrap()).unwrap();
            assert_eq!(page_input(None, Some(path.clone())).unwrap(), original);
            assert_eq!(page_input(Some(original.into()), None).unwrap(), original);
            assert_eq!(page_input(None, None), Err(Error::InvalidRequest));
            assert_eq!(
                page_input(Some(original.into()), Some(path.clone())),
                Err(Error::InvalidRequest)
            );
            std::os::unix::fs::symlink(&path, &alias).unwrap();
            assert_eq!(
                page_input(None, Some(alias.clone())),
                Err(Error::InvalidRequest)
            );
            assert_eq!(
                page_input(None, Some(path.parent().unwrap().into())),
                Err(Error::InvalidRequest)
            );
            for invalid in [
                b"".as_slice(),
                b"null",
                b"123",
                br#"{"page_url":"https://example.test/"}"#,
                br#"["https://example.test/"]"#,
                br#""https://example.test/" "trailing""#,
                b"\xff",
            ] {
                std::fs::write(&path, invalid).unwrap();
                assert_eq!(
                    page_input(None, Some(path.clone())),
                    Err(Error::InvalidRequest)
                );
            }
            std::fs::write(&path, vec![b' '; MAX_CONTROL_BYTES + 1]).unwrap();
            assert_eq!(
                page_input(None, Some(path.clone())),
                Err(Error::ResourceExhausted)
            );
            // JSON transport whitespace is legal; whitespace within the URL is
            // preserved for the original Client's canonical validation.
            std::fs::write(&path, b" \n\" https://example.test/page#full \"\n").unwrap();
            assert_eq!(
                page_input(None, Some(path.clone())).unwrap(),
                " https://example.test/page#full "
            );
            std::fs::remove_file(alias).unwrap();
            std::fs::remove_file(path).unwrap();
        }

        #[tokio::test]
        async fn private_page_keeps_canonical_deadline_checks_and_fixed_errors() {
            let path = std::env::temp_dir().join(format!("trove-native-page-{}", Uuid::now_v7()));
            for command in ["list", "capture"] {
                for page in [
                    " https://example.test/secret#fragment ",
                    "https://EXAMPLE.test/secret#fragment",
                    "https://user:secret@example.test/page",
                    "file:///synthetic-private",
                ] {
                    std::fs::write(&path, serde_json::to_vec(page).unwrap()).unwrap();
                    let mut argv = vec![
                        "trove-browser-bridge",
                        "--extension-origin",
                        "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        command,
                        "--page-url-file",
                        path.to_str().unwrap(),
                    ];
                    if command == "capture" {
                        argv.extend(["--output", "/private/synthetic-unused-output"]);
                    }
                    assert_eq!(
                        run(Args::try_parse_from(&argv).unwrap()).await,
                        Err(Error::InvalidRequest)
                    );
                    argv.extend(["--expires-at-ms", "1"]);
                    assert_eq!(
                        run(Args::try_parse_from(&argv).unwrap()).await,
                        Err(Error::Expired)
                    );
                }
            }
            assert_eq!(Error::InvalidRequest.to_string(), "invalid_request");
            assert_eq!(Error::Expired.to_string(), "expired");
            std::fs::remove_file(path).unwrap();
        }

        #[test]
        fn media_selection_uses_bounded_private_stdin_or_file_not_an_argv_url() {
            assert_eq!(expiry(Some(0)), Err(Error::Expired));
            assert_eq!(expiry(Some(u64::MAX)), Err(Error::Expired));
            let base = [
                "trove-browser-bridge",
                "--extension-origin",
                "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "capture",
                "--page-url",
                "https://example.test/page#show-related",
                "--output",
                "/private/synthetic-capture",
            ];
            let stdin =
                Args::try_parse_from(base.into_iter().chain(["--media-selection-stdin"])).unwrap();
            assert!(matches!(
                stdin.command,
                Command::Capture {
                    media_selection_stdin: true,
                    media_selection_file: None,
                    ..
                }
            ));
            let file = Args::try_parse_from(
                base.into_iter()
                    .chain(["--media-selection-file", "/private/selection.json"]),
            )
            .unwrap();
            assert!(matches!(
                file.command,
                Command::Capture {
                    media_selection_stdin: false,
                    media_selection_file: Some(_),
                    ..
                }
            ));
            assert!(
                Args::try_parse_from(base.into_iter().chain([
                    "--media-selection-file",
                    "/private/selection.json",
                    "--media-selection-stdin"
                ]))
                .is_err()
            );
            assert!(
                Args::try_parse_from(
                    base.into_iter()
                        .chain(["--media-url", "https://example.test/private"])
                )
                .is_err()
            );
            let input = br#"{"provider":"site-single-b","url":"https://single-b.example/api/videos/123/original-video-config"}"#;
            let selected = read_selection(input.as_slice()).unwrap();
            assert_eq!(selected.provider, "site-single-b");
            assert_eq!(
                selected.url,
                "https://single-b.example/api/videos/123/original-video-config"
            );
            for invalid in [
                b"".as_slice(),
                br#"{"provider":"browser","url":"https://example.test/a","extra":0}"#.as_slice(),
                br#"{"provider":"browser","url":"https://example.test/a","url":"https://example.test/b"}"#.as_slice(),
                br#"{"provider":"browser","url":"https://example.test/a"}{}"#.as_slice(),
            ] {
                assert!(matches!(read_selection(invalid), Err(Error::InvalidRequest)));
            }
            assert!(matches!(
                read_selection(vec![b' '; MAX_CONTROL_BYTES + 1].as_slice()),
                Err(Error::ResourceExhausted)
            ));
        }

        #[test]
        fn selection_file_is_read_from_one_regular_owned_nofollow_descriptor() {
            let path =
                std::env::temp_dir().join(format!("trove-native-selection-{}", Uuid::now_v7()));
            let alias = path.with_extension("link");
            let bytes = br#"{"provider":"browser","url":"https://example.test/media"}"#;
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)
                .unwrap();
            file.write_all(bytes).unwrap();
            drop(file);
            assert_eq!(
                selection_file(&path).unwrap().url,
                "https://example.test/media"
            );
            std::os::unix::fs::symlink(&path, &alias).unwrap();
            assert!(matches!(selection_file(&alias), Err(Error::InvalidRequest)));
            assert!(matches!(
                selection_file(path.parent().unwrap()),
                Err(Error::InvalidRequest)
            ));
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
            std::fs::remove_file(alias).unwrap();
            std::fs::remove_file(path).unwrap();
        }

        #[tokio::test]
        async fn selection_pipe_requires_eof_and_observes_cancel_deadline_and_bound() {
            use tokio::io::AsyncWriteExt;
            for mode in ["eof", "cancel", "expired", "oversize"] {
                let (read, write) = nix::unistd::pipe().unwrap();
                let reader = Pipe::new(read).unwrap();
                let mut writer = Pipe::new(write).unwrap();
                let stop = CancellationToken::new();
                let cancelled = stop.clone();
                let deadline = unix_ms().unwrap() + if mode == "expired" { 100 } else { 5_000 };
                let input =
                    tokio::spawn(async move { selection_pipe(reader, deadline, &cancelled).await });
                let prefix = br#"{"provider":"browser","url":"https://example.test/media"}"#;
                writer.write_all(prefix).await.unwrap();
                // A complete JSON prefix is not permission to accept a stream
                // whose final contents have not arrived.
                assert!(!input.is_finished());
                if mode == "cancel" {
                    stop.cancel();
                }
                if mode == "oversize" {
                    writer
                        .write_all(&vec![b' '; MAX_CONTROL_BYTES + 1 - prefix.len()])
                        .await
                        .unwrap();
                }
                if mode == "eof" {
                    drop(writer);
                }
                let result = tokio::time::timeout(std::time::Duration::from_secs(5), input)
                    .await
                    .unwrap()
                    .unwrap();
                match mode {
                    "eof" => assert_eq!(result.unwrap().url, "https://example.test/media"),
                    "cancel" => assert!(matches!(result, Err(Error::Cancelled))),
                    "expired" => assert!(matches!(result, Err(Error::Expired))),
                    "oversize" => assert!(matches!(result, Err(Error::ResourceExhausted))),
                    _ => unreachable!(),
                }
            }
        }

        #[test]
        fn output_is_private_create_new_and_never_replaces() {
            let path = std::env::temp_dir().join(format!("trove-native-output-{}", Uuid::now_v7()));
            let now = unix_ms().unwrap();
            let capture = Capture {
                version: 1,
                capture_id: Uuid::now_v7().to_string(),
                provider: "site-variants".into(),
                captured_at_ms: now,
                expires_at_ms: now + 10_000,
                page: CapturedPage {
                    url: "https://example.test/page".into(),
                    title: "test".into(),
                    source_key: None,
                    headers: None,
                },
                media: vec![],
                page_metadata: None,
                selected_asset_ids: Vec::new(),
                observed_snapshot: None,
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
