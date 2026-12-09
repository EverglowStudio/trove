use std::{
    fs,
    os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt},
    path::PathBuf,
    time::Duration,
};

use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use trove_browser_contract::{Capture, CapturedMedia, CapturedPage, ScopedHeaders};
use uuid::Uuid;

use super::{
    CaptureOptions, Client, Config, Error, MAX_CONTROL_BYTES, MAX_FRAME_BYTES, Pipe, Selection,
    framing, local, run_host,
    wire::{self, Connected, Hello, HelloKind, Outcome, Reply, ReplyKind, Request, Tab},
};

mod bridge;
mod credential_status;
mod credential_tabs;
mod credential_watch;
mod media_selection;

const ORIGIN: &str = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const PAGE: &str = "https://example.test/watch/selected";
const PROFILE1: &str = "10000000-0000-4000-8000-000000000001";
const PROFILE2: &str = "10000000-0000-4000-8000-000000000002";
const WAIT: Duration = Duration::from_secs(5);

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        // Keep UDS names below macOS sun_path even when TMPDIR is long.
        let path = PathBuf::from("/tmp").join(format!("tn-{}", Uuid::now_v7().simple()));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }

    fn config(&self) -> Config {
        Config {
            directory: self.0.clone(),
            extension_origin: ORIGIN.into(),
        }
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

struct Browser {
    input: Pipe,
    output: Pipe,
    owner: JoinHandle<Result<(), Error>>,
    socket: PathBuf,
}

impl Browser {
    async fn start(config: Config, id: &str) -> Self {
        let (host_input, browser_output) = nix::unistd::pipe().unwrap();
        let (browser_input, host_output) = nix::unistd::pipe().unwrap();
        let owner = tokio::spawn(run_host(
            config.clone(),
            Pipe::new(host_input).unwrap(),
            Pipe::new(host_output).unwrap(),
        ));
        let mut input = Pipe::new(browser_output).unwrap();
        let output = Pipe::new(browser_input).unwrap();
        framing::write(
            &mut input,
            &Hello {
                version: 1,
                kind: HelloKind::Hello,
                browser_id: id.into(),
            },
            MAX_FRAME_BYTES,
        )
        .await
        .unwrap();
        let socket = config.directory.join(format!("{id}.sock"));
        tokio::time::timeout(WAIT, async {
            while !socket.exists() {
                assert!(
                    !owner.is_finished(),
                    "native owner exited before its listener"
                );
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        Self {
            input,
            output,
            owner,
            socket,
        }
    }

    async fn next(&mut self) -> Request {
        loop {
            match self.message().await {
                wire::NativeMessage::Request(request) => return request,
                wire::NativeMessage::Status(frame) => frame
                    .validate(
                        self.socket.file_stem().unwrap().to_str().unwrap(),
                        wire::now().unwrap(),
                    )
                    .unwrap(),
                wire::NativeMessage::BridgeState(_)
                | wire::NativeMessage::BridgeAttach(_)
                | wire::NativeMessage::BridgeResponse(_) => {}
            }
        }
    }

    async fn message(&mut self) -> wire::NativeMessage {
        tokio::time::timeout(WAIT, framing::read(&mut self.output, MAX_CONTROL_BYTES))
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    }

    async fn reply(&mut self, reply: Reply) {
        framing::write(&mut self.input, &reply, MAX_FRAME_BYTES)
            .await
            .unwrap();
    }

    async fn close(self, expected: Result<(), Error>) {
        let Self {
            input,
            mut output,
            owner,
            socket,
        } = self;
        drop(input);
        assert_eq!(
            tokio::time::timeout(WAIT, owner).await.unwrap().unwrap(),
            expected
        );
        let mut tail = Vec::new();
        tokio::time::timeout(WAIT, output.read_to_end(&mut tail))
            .await
            .unwrap()
            .unwrap();
        assert!(!socket.exists());
    }
}

fn capture_request() -> Request {
    Request::Capture {
        version: 1,
        request_id: Uuid::now_v7().to_string(),
        page_url: PAGE.into(),
        tab_id: 7,
        include_session: false,
        media_selection: None,
        expires_at_ms: wire::now().unwrap() + 60_000,
    }
}

fn probe() -> Request {
    Request::Probe {
        version: 1,
        request_id: Uuid::now_v7().to_string(),
        page_url: PAGE.into(),
        expires_at_ms: wire::now().unwrap() + 60_000,
    }
}

fn capture(request: &Request) -> Capture {
    let time = wire::now().unwrap();
    Capture {
        version: 1,
        capture_id: request.id().into(),
        provider: "browser".into(),
        captured_at_ms: time,
        expires_at_ms: request.expiry().unwrap(),
        page: CapturedPage {
            url: PAGE.into(),
            title: "Synthetic page".into(),
            source_key: None,
            headers: None,
        },
        media: vec![CapturedMedia {
            url: "https://example.test/media.mp4".into(),
            display_name: "Synthetic media".into(),
            source_key: None,
            headers: ScopedHeaders {
                origin: "https://example.test".into(),
                values: vec![],
            },
        }],
        page_metadata: None,
        selected_asset_ids: Vec::new(),
        observed_snapshot: None,
    }
}

fn tabs(request: &Request, ids: &[u64]) -> Reply {
    Reply {
        version: 1,
        kind: ReplyKind::Result,
        request_id: request.id().into(),
        result: Outcome::Tabs {
            tabs: ids
                .iter()
                .map(|id| Tab {
                    id: *id,
                    window_id: 3,
                })
                .collect(),
        },
    }
}

fn captured(request: &Request) -> Reply {
    Reply {
        version: 1,
        kind: ReplyKind::Result,
        request_id: request.id().into(),
        result: Outcome::Capture {
            capture: Box::new(capture(request)),
        },
    }
}

async fn observer(config: &Config, profile: &str, request: &Request) -> UnixStream {
    let mut stream = UnixStream::connect(config.directory.join(format!("{profile}.sock")))
        .await
        .unwrap();
    let connected: Connected = framing::read(&mut stream, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(connected.browser_id, profile);
    assert_eq!(connected.extension_origin, ORIGIN);
    framing::write(&mut stream, request, MAX_CONTROL_BYTES)
        .await
        .unwrap();
    stream
}

async fn response(stream: &mut UnixStream) -> Reply {
    tokio::time::timeout(WAIT, framing::read(stream, MAX_FRAME_BYTES))
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

fn error(reply: Reply, expected: Error) {
    assert!(matches!(reply.result, Outcome::Error { code } if code == expected));
}

async fn busy(config: &Config) {
    let request = probe();
    let mut observer = observer(config, PROFILE1, &request).await;
    let reply = response(&mut observer).await;
    assert_eq!(reply.request_id, request.id());
    error(reply, Error::Busy);
}

#[tokio::test]
async fn framing_real_pipe_eof_truncation_lengths_and_unknown_fields() {
    for bytes in [
        vec![1],
        vec![1, 0],
        vec![1, 0, 0],
        vec![4, 0, 0, 0, b'{'],
        0_u32.to_ne_bytes().to_vec(),
        ((MAX_FRAME_BYTES + 1) as u32).to_ne_bytes().to_vec(),
    ] {
        let (read, write) = nix::unistd::pipe().unwrap();
        let mut read = Pipe::new(read).unwrap();
        let mut write = Pipe::new(write).unwrap();
        write.write_all(&bytes).await.unwrap();
        drop(write);
        assert!(matches!(
            framing::read::<_, Value>(&mut read, MAX_FRAME_BYTES).await,
            Err(Error::Protocol)
        ));
    }
    let (read, write) = nix::unistd::pipe().unwrap();
    let mut read = Pipe::new(read).unwrap();
    drop(write);
    assert!(
        framing::read::<_, Value>(&mut read, MAX_FRAME_BYTES)
            .await
            .unwrap()
            .is_none()
    );
    let invalid = json!({"version":1,"type":"hello","browser_id":PROFILE1,"secret":"never print"});
    assert!(serde_json::from_value::<Hello>(invalid).is_err());
}

#[tokio::test]
async fn framing_real_pipe_split_prefix_and_utf8_body_roundtrip() {
    let (read, write) = nix::unistd::pipe().unwrap();
    let mut read = Pipe::new(read).unwrap();
    let mut write = Pipe::new(write).unwrap();
    let expected = json!({"title":"合成", "count":17});
    let bytes = serde_json::to_vec(&expected).unwrap();
    let mut frame = (bytes.len() as u32).to_ne_bytes().to_vec();
    frame.extend(bytes);
    let writer = tokio::spawn(async move {
        for byte in frame {
            write.write_all(&[byte]).await.unwrap();
            tokio::task::yield_now().await;
        }
    });
    let actual: Value = framing::read(&mut read, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(actual, expected);
    writer.await.unwrap();
    assert!(
        framing::read::<_, Value>(&mut read, MAX_FRAME_BYTES)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn control_frame_budget_is_checked_before_reading_or_allocating_its_body() {
    let (read, write) = nix::unistd::pipe().unwrap();
    let mut read = Pipe::new(read).unwrap();
    let mut write = Pipe::new(write).unwrap();
    write
        .write_all(&((MAX_CONTROL_BYTES + 1) as u32).to_ne_bytes())
        .await
        .unwrap();
    // Keep the writer open: refusing the declared length must not wait for EOF.
    let result = tokio::time::timeout(
        WAIT,
        framing::read::<_, Request>(&mut read, MAX_CONTROL_BYTES),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::Protocol)));
    drop(write);
}

#[test]
fn wire_rejects_unsafe_ids_deadlines_fields_urls_and_session_types() {
    let request = capture_request();
    let value = serde_json::to_value(&request).unwrap();
    let time = wire::now().unwrap();
    for (key, replacement) in [
        ("version", json!(2)),
        ("request_id", json!("not-a-uuid")),
        ("tab_id", json!(wire::JS_MAX + 1)),
        ("page_url", json!("https://user:secret@example.test/")),
        ("page_url", json!("https://EXAMPLE.test/")),
        ("page_url", json!("file:///private")),
        ("expires_at_ms", json!(time)),
        ("expires_at_ms", json!(time + 300_001)),
        ("expires_at_ms", json!(wire::JS_MAX + 1)),
    ] {
        let mut changed = value.clone();
        changed[key] = replacement;
        let decoded: Request = serde_json::from_value(changed).unwrap();
        assert!(decoded.validate(time).is_err(), "{key}");
    }
    for (key, replacement) in [
        ("unknown", json!(0)),
        ("tab_id", json!(-1)),
        ("expires_at_ms", json!(0.5)),
        ("include_session", json!("false")),
    ] {
        let mut changed = value.clone();
        changed[key] = replacement;
        assert!(serde_json::from_value::<Request>(changed).is_err(), "{key}");
    }
    assert!(wire::uuid("A0000000-0000-4000-8000-000000000001").is_err());
    assert!(wire::page(&format!("https://example.test/{}", "a".repeat(16 * 1024))).is_err());
    let mut missing_session = value;
    missing_session
        .as_object_mut()
        .unwrap()
        .remove("include_session");
    let decoded: Request = serde_json::from_value(missing_session).unwrap();
    assert!(decoded.validate(time).is_ok());
    assert!(matches!(
        decoded,
        Request::Capture {
            include_session: false,
            ..
        }
    ));
}

#[test]
fn capture_keeps_full_contract_expected_page_request_deadline_and_default_header_allowlist() {
    let request = capture_request();
    assert!(
        captured(&request)
            .validate(&request, wire::now().unwrap())
            .is_ok()
    );
    let bad = [
        ("id", 0),
        ("page", 1),
        ("deadline", 2),
        ("timestamp", 3),
        ("session_header", 4),
        ("oversize", 5),
        ("duplicate", 6),
    ];
    for (label, case) in bad {
        let mut body = capture(&request);
        match case {
            0 => body.capture_id = Uuid::now_v7().to_string(),
            1 => body.page.url = "https://example.test/other".into(),
            2 => body.expires_at_ms += 1,
            3 => body.captured_at_ms = wire::JS_MAX + 1,
            4 => body.media[0]
                .headers
                .values
                .push(trove_browser_contract::CapturedHeader {
                    name: "Cookie".into(),
                    value: "synthetic-only".into(),
                }),
            5 => {
                body.media = (0..128)
                    .map(|n| CapturedMedia {
                        url: format!("https://example.test/{n}/{}", "a".repeat(4200)),
                        display_name: "media".into(),
                        source_key: None,
                        headers: ScopedHeaders {
                            origin: "https://example.test".into(),
                            values: vec![],
                        },
                    })
                    .collect()
            }
            6 => body.media.push(body.media[0].clone()),
            _ => unreachable!(),
        }
        let reply = Reply {
            version: 1,
            kind: ReplyKind::Result,
            request_id: request.id().into(),
            result: Outcome::Capture {
                capture: Box::new(body),
            },
        };
        assert!(
            reply.validate(&request, wire::now().unwrap()).is_err(),
            "{label}"
        );
    }
    assert!(
        tabs(&request, &[1])
            .validate(&request, wire::now().unwrap())
            .is_err()
    );
    let request = probe();
    assert!(
        tabs(&request, &[1, 1])
            .validate(&request, wire::now().unwrap())
            .is_err()
    );
    assert!(
        tabs(&request, &(0..129).collect::<Vec<_>>())
            .validate(&request, wire::now().unwrap())
            .is_err()
    );
    assert!(
        tabs(&request, &[wire::JS_MAX + 1])
            .validate(&request, wire::now().unwrap())
            .is_err()
    );
    let mut unknown = serde_json::to_value(captured(&capture_request())).unwrap();
    unknown["result"]["capture"]["page"]["secret"] = json!("not allowed");
    assert!(serde_json::from_value::<Reply>(unknown).is_err());
}

#[test]
fn default_capture_allows_only_case_insensitive_user_agent_in_page_and_media() {
    let request = capture_request();
    for page_headers in [true, false] {
        for name in [
            "user-agent",
            "User-Agent",
            "uSeR-aGeNt",
            "cookie",
            "Cookie",
            "cOoKiE",
            "authorization",
            "Authorization",
            "aUtHoRiZaTiOn",
            "x-custom-authorization",
            "X-Custom-Authorization",
            "x-CuStOm-AuThOrIzAtIoN",
            "referer",
            "accept",
            "user-agent-extra",
        ] {
            let mut reply = captured(&request);
            let Outcome::Capture { capture } = &mut reply.result else {
                unreachable!()
            };
            let headers = if page_headers {
                capture.page.headers.get_or_insert_with(|| ScopedHeaders {
                    origin: "https://example.test".into(),
                    values: vec![],
                })
            } else {
                &mut capture.media[0].headers
            };
            headers.values.push(trove_browser_contract::CapturedHeader {
                name: name.into(),
                value: "synthetic-only".into(),
            });
            // These are all valid original Capture headers; the native default
            // authorization gate, rather than an unrelated parse error, rejects them.
            capture.encode(wire::now().unwrap()).unwrap();
            let result = reply.validate(&request, wire::now().unwrap());
            if name.eq_ignore_ascii_case("user-agent") {
                assert_eq!(result, Ok(()), "page={page_headers}, name={name}");
            } else {
                assert_eq!(
                    result,
                    Err(Error::Protocol),
                    "page={page_headers}, name={name}"
                );
            }
        }
    }
}

#[test]
fn default_user_agent_keeps_original_header_scope_size_and_duplicate_checks() {
    let request = capture_request();
    for page_headers in [true, false] {
        for case in 0..3 {
            let mut reply = captured(&request);
            let Outcome::Capture { capture } = &mut reply.result else {
                unreachable!()
            };
            let headers = if page_headers {
                capture.page.headers.get_or_insert_with(|| ScopedHeaders {
                    origin: "https://example.test".into(),
                    values: vec![],
                })
            } else {
                &mut capture.media[0].headers
            };
            headers.values.push(trove_browser_contract::CapturedHeader {
                name: "User-Agent".into(),
                value: "Synthetic browser/1.0".into(),
            });
            match case {
                0 => headers.origin = "https://other.test".into(),
                1 => headers.values[0].value = "x".repeat(trove_browser_contract::MAX_HEADER_BYTES),
                2 => headers.values.push(trove_browser_contract::CapturedHeader {
                    name: "uSeR-aGeNt".into(),
                    value: "Synthetic browser/1.0".into(),
                }),
                _ => unreachable!(),
            }
            assert!(capture.encode(wire::now().unwrap()).is_err());
            assert_eq!(
                reply.validate(&request, wire::now().unwrap()),
                Err(Error::Protocol)
            );
        }
    }
}

#[tokio::test]
async fn private_directory_socket_origin_and_original_lock_are_enforced() {
    let dir = Directory::new();
    let config = dir.config();
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(matches!(
        local::Endpoint::bind(&config, PROFILE1),
        Err(Error::Protocol)
    ));
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700)).unwrap();
    let lock_path = dir.0.join(format!("{PROFILE1}.lock"));
    let mut first = local::Endpoint::bind(&config, PROFILE1).unwrap();
    let inode = fs::metadata(&lock_path).unwrap().ino();
    assert!(matches!(
        local::Endpoint::bind(&config, PROFILE1),
        Err(Error::Busy)
    ));
    first.close().unwrap();
    drop(first);
    let mut second = local::Endpoint::bind(&config, PROFILE1).unwrap();
    assert_eq!(fs::metadata(&lock_path).unwrap().ino(), inode);
    second.close().unwrap();
    drop(second);
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let mut wrong = config.clone();
    wrong.extension_origin = "chrome-extension://bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into();
    assert!(matches!(
        Client::new(wrong)
            .unwrap()
            .list(PAGE, wire::now().unwrap() + 60_000, None)
            .await,
        Err(Error::Protocol)
    ));
    fs::set_permissions(&browser.socket, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(matches!(
        Client::new(config.clone())
            .unwrap()
            .list(PAGE, wire::now().unwrap() + 60_000, None)
            .await,
        Err(Error::Protocol)
    ));
    fs::set_permissions(&browser.socket, fs::Permissions::from_mode(0o600)).unwrap();
    let request = probe();
    let mut socket = observer(&config, PROFILE1, &request).await;
    let observed = browser.next().await;
    assert_eq!(observed.id(), request.id());
    browser.reply(tabs(&observed, &[])).await;
    response(&mut socket).await;
    drop(socket);
    browser.close(Ok(())).await;
    assert_eq!(fs::metadata(lock_path).unwrap().ino(), inode);
}

#[tokio::test]
async fn changed_original_lock_is_not_unlinked_or_replaced_during_close() {
    let dir = Directory::new();
    let config = dir.config();
    let mut endpoint = local::Endpoint::bind(&config, PROFILE1).unwrap();
    let path = dir.0.join(format!("{PROFILE1}.lock"));
    let original = fs::metadata(&path).unwrap().ino();
    fs::rename(&path, dir.0.join("original-lock")).unwrap();
    fs::write(&path, b"replacement").unwrap();
    let replacement = fs::metadata(&path).unwrap().ino();
    assert_ne!(original, replacement);
    assert_eq!(endpoint.close(), Err(Error::Protocol));
    assert_eq!(fs::metadata(&path).unwrap().ino(), replacement);
    assert_eq!(fs::read(&path).unwrap(), b"replacement");
}

#[tokio::test]
async fn ninth_profile_and_ninth_idle_client_are_not_admitted() {
    let dir = Directory::new();
    let config = dir.config();
    let mut endpoints = Vec::new();
    for _ in 0..8 {
        endpoints.push(local::Endpoint::bind(&config, &Uuid::now_v7().to_string()).unwrap());
    }
    assert_eq!(local::profiles(&config).unwrap().len(), 8);
    assert!(matches!(
        local::Endpoint::bind(&config, PROFILE1),
        Err(Error::Busy)
    ));
    for endpoint in &mut endpoints {
        endpoint.close().unwrap();
    }
    drop(endpoints);
    // A separate directory gives the connection bound its own real listener.
    let clients_dir = Directory::new();
    let browser = Browser::start(clients_dir.config(), PROFILE1).await;
    let mut clients = Vec::new();
    for _ in 0..8 {
        let mut socket = UnixStream::connect(&browser.socket).await.unwrap();
        let _: Connected = framing::read(&mut socket, MAX_FRAME_BYTES)
            .await
            .unwrap()
            .unwrap();
        clients.push(socket);
    }
    let mut rejected = UnixStream::connect(&browser.socket).await.unwrap();
    assert!(
        tokio::time::timeout(
            WAIT,
            framing::read::<_, Connected>(&mut rejected, MAX_FRAME_BYTES)
        )
        .await
        .unwrap()
        .unwrap()
        .is_none()
    );
    browser.close(Ok(())).await;
    drop(clients);
}

#[tokio::test]
async fn real_native_pipes_and_uds_list_then_default_user_agent_capture_roundtrip() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let client_config = config.clone();
    let list = tokio::spawn(async move {
        Client::new(client_config)
            .unwrap()
            .list(PAGE, wire::now().unwrap() + 60_000, None)
            .await
    });
    let request = browser.next().await;
    assert!(matches!(&request, Request::Probe { page_url, .. } if page_url == PAGE));
    browser.reply(tabs(&request, &[7])).await;
    let matches = list.await.unwrap().unwrap();
    assert_eq!(matches.len(), 1);
    assert_eq!(
        (
            matches[0].browser_id.as_str(),
            matches[0].tab_id,
            matches[0].window_id
        ),
        (PROFILE1, 7, 3)
    );
    let id = Uuid::now_v7().to_string();
    let selected_id = id.clone();
    let operation = tokio::spawn(async move {
        Client::new(config)
            .unwrap()
            .capture(
                &selected_id,
                PAGE,
                wire::now().unwrap() + 60_000,
                CaptureOptions::default(),
                Some(&Selection {
                    browser_id: PROFILE1.into(),
                    tab_id: 7,
                }),
                &CancellationToken::new(),
            )
            .await
    });
    let request = browser.next().await;
    assert!(
        matches!(&request, Request::Capture { request_id, tab_id: 7, include_session: false, .. } if request_id == &id)
    );
    let mut captured_body = capture(&request);
    captured_body.page.headers = Some(ScopedHeaders {
        origin: "https://example.test".into(),
        values: vec![trove_browser_contract::CapturedHeader {
            name: "User-Agent".into(),
            value: "Synthetic browser/1.0".into(),
        }],
    });
    captured_body.media[0]
        .headers
        .values
        .push(trove_browser_contract::CapturedHeader {
            name: "uSeR-aGeNt".into(),
            value: "Synthetic browser/1.0".into(),
        });
    let expected = captured_body.encode(wire::now().unwrap()).unwrap();
    let body = Capture::parse(&expected, wire::now().unwrap()).unwrap();
    browser
        .reply(Reply {
            version: 1,
            kind: ReplyKind::Result,
            request_id: id,
            result: Outcome::Capture {
                capture: Box::new(body),
            },
        })
        .await;
    let actual = operation.await.unwrap().unwrap();
    assert_eq!(actual.encode(wire::now().unwrap()).unwrap(), expected);
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn explicit_session_roundtrip_retains_original_scoped_header_contract() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let operation = tokio::spawn(async move {
        Client::new(config)
            .unwrap()
            .capture(
                &Uuid::now_v7().to_string(),
                PAGE,
                wire::now().unwrap() + 60_000,
                CaptureOptions {
                    include_session: true,
                    ..Default::default()
                },
                Some(&Selection {
                    browser_id: PROFILE1.into(),
                    tab_id: 7,
                }),
                &CancellationToken::new(),
            )
            .await
    });
    let request = browser.next().await;
    assert!(matches!(
        request,
        Request::Capture {
            include_session: true,
            ..
        }
    ));
    let mut reply = captured(&request);
    let Outcome::Capture { capture } = &mut reply.result else {
        unreachable!()
    };
    capture.page.headers = Some(ScopedHeaders {
        origin: "https://example.test".into(),
        values: vec![trove_browser_contract::CapturedHeader {
            name: "Cookie".into(),
            value: "synthetic-session".into(),
        }],
    });
    assert!(reply.validate(&request, wire::now().unwrap()).is_ok());
    let mut without_session = request.clone();
    if let Request::Capture {
        include_session, ..
    } = &mut without_session
    {
        *include_session = false;
    }
    assert_eq!(
        reply.validate(&without_session, wire::now().unwrap()),
        Err(Error::Protocol)
    );
    let Outcome::Capture { capture } = &mut reply.result else {
        unreachable!()
    };
    capture.page.headers.as_mut().unwrap().origin = "https://other.test".into();
    assert_eq!(
        reply.validate(&request, wire::now().unwrap()),
        Err(Error::Protocol)
    );
    let Outcome::Capture { capture } = &mut reply.result else {
        unreachable!()
    };
    capture.page.headers.as_mut().unwrap().origin = "https://example.test".into();
    browser.reply(reply).await;
    let body = operation.await.unwrap().unwrap();
    assert_eq!(
        body.page.headers.unwrap().values[0].value,
        "synthetic-session"
    );
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn multiple_profiles_are_observed_and_ambiguity_never_captures() {
    let dir = Directory::new();
    let config = dir.config();
    let mut first = Browser::start(config.clone(), PROFILE1).await;
    let mut second = Browser::start(config.clone(), PROFILE2).await;
    let client_config = config.clone();
    let operation = tokio::spawn(async move {
        Client::new(client_config)
            .unwrap()
            .capture(
                &Uuid::now_v7().to_string(),
                PAGE,
                wire::now().unwrap() + 60_000,
                CaptureOptions::default(),
                None,
                &CancellationToken::new(),
            )
            .await
    });
    let one = first.next().await;
    first.reply(tabs(&one, &[7])).await;
    let two = second.next().await;
    second.reply(tabs(&two, &[7])).await;
    assert!(matches!(
        operation.await.unwrap(),
        Err(Error::InvalidRequest)
    ));
    let client_config = config.clone();
    let automatic = tokio::spawn(async move {
        Client::new(client_config)
            .unwrap()
            .capture(
                &Uuid::now_v7().to_string(),
                PAGE,
                wire::now().unwrap() + 60_000,
                CaptureOptions::default(),
                None,
                &CancellationToken::new(),
            )
            .await
    });
    let one = first.next().await;
    assert!(matches!(one, Request::Probe { .. }));
    first.reply(tabs(&one, &[])).await;
    let two = second.next().await;
    assert!(matches!(two, Request::Probe { .. }));
    second.reply(tabs(&two, &[19])).await;
    let selected = second.next().await;
    assert!(matches!(selected, Request::Capture { tab_id: 19, .. }));
    second
        .reply(Reply::error(selected.id(), Error::PermissionRequired))
        .await;
    assert!(matches!(
        automatic.await.unwrap(),
        Err(Error::PermissionRequired)
    ));
    // Explicit selection has no probe/fallback in the other profile.
    let explicit = tokio::spawn(async move {
        Client::new(config)
            .unwrap()
            .capture(
                &Uuid::now_v7().to_string(),
                PAGE,
                wire::now().unwrap() + 60_000,
                CaptureOptions::default(),
                Some(&Selection {
                    browser_id: PROFILE1.into(),
                    tab_id: 7,
                }),
                &CancellationToken::new(),
            )
            .await
    });
    let selected = first.next().await;
    assert!(matches!(selected, Request::Capture { tab_id: 7, .. }));
    first
        .reply(Reply::error(selected.id(), Error::NoMedia))
        .await;
    assert!(matches!(explicit.await.unwrap(), Err(Error::NoMedia)));
    first.close(Ok(())).await;
    second.close(Ok(())).await;
}

#[tokio::test]
async fn explicit_profile_probe_does_not_require_another_profiles_site_permission() {
    let dir = Directory::new();
    let config = dir.config();
    let mut first = Browser::start(config.clone(), PROFILE1).await;
    let mut second = Browser::start(config.clone(), PROFILE2).await;
    let client_config = config.clone();
    let all = tokio::spawn(async move {
        Client::new(client_config)
            .unwrap()
            .list(PAGE, wire::now().unwrap() + 60_000, None)
            .await
    });
    let denied = first.next().await;
    first
        .reply(Reply::error(denied.id(), Error::PermissionRequired))
        .await;
    assert!(matches!(all.await.unwrap(), Err(Error::PermissionRequired)));
    let client_config = config.clone();
    let selected = tokio::spawn(async move {
        Client::new(client_config)
            .unwrap()
            .list(PAGE, wire::now().unwrap() + 60_000, Some(PROFILE2))
            .await
    });
    let observed = second.next().await;
    assert!(matches!(observed, Request::Probe { .. }));
    second.reply(tabs(&observed, &[41])).await;
    let tabs = selected.await.unwrap().unwrap();
    assert_eq!(tabs.len(), 1);
    assert_eq!(
        (tabs[0].browser_id.as_str(), tabs[0].tab_id),
        (PROFILE2, 41)
    );
    let missing = Uuid::now_v7().to_string();
    assert!(matches!(
        Client::new(config)
            .unwrap()
            .list(PAGE, wire::now().unwrap() + 60_000, Some(&missing))
            .await,
        Err(Error::Disconnected)
    ));
    first.close(Ok(())).await;
    second.close(Ok(())).await;
}

#[tokio::test]
async fn observer_drop_keeps_busy_until_matching_terminal_even_after_wrong_id() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let request = capture_request();
    let socket = observer(&config, PROFILE1, &request).await;
    assert_eq!(browser.next().await.id(), request.id());
    drop(socket);
    let cancel = browser.next().await;
    assert!(matches!(&cancel, Request::Cancel { request_id, .. } if request_id == request.id()));
    busy(&config).await;
    browser
        .reply(Reply::error(&Uuid::now_v7().to_string(), Error::Cancelled))
        .await;
    busy(&config).await;
    browser
        .reply(Reply::error(request.id(), Error::Cancelled))
        .await;
    let next = probe();
    let mut observer = observer(&config, PROFILE1, &next).await;
    assert_eq!(browser.next().await.id(), next.id());
    browser.reply(tabs(&next, &[])).await;
    assert_eq!(response(&mut observer).await.request_id, next.id());
    drop(observer);
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn explicit_cancel_waits_for_worker_and_duplicate_observer_cannot_cancel_owner() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let client_config = config.clone();
    let id = Uuid::now_v7().to_string();
    let request_id = id.clone();
    let operation = tokio::spawn(async move {
        Client::new(client_config)
            .unwrap()
            .capture(
                &request_id,
                PAGE,
                wire::now().unwrap() + 60_000,
                CaptureOptions::default(),
                Some(&Selection {
                    browser_id: PROFILE1.into(),
                    tab_id: 7,
                }),
                &cancel,
            )
            .await
    });
    let request = browser.next().await;
    let mut duplicate = observer(&config, PROFILE1, &request).await;
    error(response(&mut duplicate).await, Error::Protocol);
    drop(duplicate);
    // A different request observes busy while the first worker is still active.
    busy(&config).await;
    stop.cancel();
    let cancel = browser.next().await;
    assert!(matches!(cancel, Request::Cancel { request_id, .. } if request_id == id));
    assert!(!operation.is_finished());
    busy(&config).await;
    browser
        .reply(Reply::error(request.id(), Error::Cancelled))
        .await;
    assert!(matches!(operation.await.unwrap(), Err(Error::Cancelled)));
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn wrong_reply_id_cancels_original_but_cannot_release_busy() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let request = capture_request();
    let mut active = observer(&config, PROFILE1, &request).await;
    browser.next().await;
    browser
        .reply(Reply::error(&Uuid::now_v7().to_string(), Error::Cancelled))
        .await;
    let cancel = browser.next().await;
    assert!(matches!(cancel, Request::Cancel { request_id, .. } if request_id == request.id()));
    busy(&config).await;
    let mut wrong_version = Reply::error(request.id(), Error::Cancelled);
    wrong_version.version = 2;
    browser.reply(wrong_version).await;
    busy(&config).await;
    browser
        .reply(Reply::error(request.id(), Error::Cancelled))
        .await;
    error(response(&mut active).await, Error::Protocol);
    drop(active);
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn expiration_sends_cancel_but_cannot_claim_worker_terminal() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let mut request = capture_request();
    if let Request::Capture { expires_at_ms, .. } = &mut request {
        *expires_at_ms = wire::now().unwrap() + 100;
    }
    let mut observer = observer(&config, PROFILE1, &request).await;
    assert_eq!(browser.next().await.id(), request.id());
    let cancel = browser.next().await;
    assert!(matches!(cancel, Request::Cancel { request_id, .. } if request_id == request.id()));
    busy(&config).await;
    browser
        .reply(Reply::error(request.id(), Error::Cancelled))
        .await;
    error(response(&mut observer).await, Error::Expired);
    drop(observer);
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn request_history_is_bounded_and_replays_do_not_reexecute() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let first = probe();
    for index in 0..128 {
        let request = if index == 0 { first.clone() } else { probe() };
        let mut socket = observer(&config, PROFILE1, &request).await;
        let observed = browser.next().await;
        assert_eq!(observed.id(), request.id());
        browser.reply(tabs(&observed, &[])).await;
        assert!(matches!(
            response(&mut socket).await.result,
            Outcome::Tabs { .. }
        ));
    }
    let mut replay = observer(&config, PROFILE1, &first).await;
    error(response(&mut replay).await, Error::Protocol);
    drop(replay);
    busy(&config).await;
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn browser_eof_closes_listener_and_joins_active_and_partial_frame_clients() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let request = capture_request();
    let mut active = observer(&config, PROFILE1, &request).await;
    browser.next().await;
    let mut partial = UnixStream::connect(&browser.socket).await.unwrap();
    let _: Connected = framing::read(&mut partial, MAX_FRAME_BYTES)
        .await
        .unwrap()
        .unwrap();
    partial.write_all(&[32, 0]).await.unwrap();
    browser.close(Err(Error::Disconnected)).await;
    assert!(
        framing::read::<_, Reply>(&mut active, MAX_FRAME_BYTES)
            .await
            .unwrap()
            .is_none()
    );
    let mut byte = [0];
    assert_eq!(partial.read(&mut byte).await.unwrap(), 0);
}

#[tokio::test]
async fn truncated_browser_reply_still_closes_and_joins_every_local_client() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let request = capture_request();
    let mut active = observer(&config, PROFILE1, &request).await;
    browser.next().await;
    browser.input.write_all(&[100, 0, 0]).await.unwrap();
    browser.close(Err(Error::Protocol)).await;
    assert!(
        framing::read::<_, Reply>(&mut active, MAX_FRAME_BYTES)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn browser_eof_cancels_a_blocked_native_writer_without_stdin_threads() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let wire::NativeMessage::Status(initial) = browser.message().await else {
        panic!("expected initial credential status clear");
    };
    initial.validate(PROFILE1, wire::now().unwrap()).unwrap();
    assert_eq!(initial.host_state, super::CredentialHostState::Unavailable);
    assert_eq!(initial.sequence, 1);
    assert_eq!(initial.failure, None);
    assert!(initial.bindings.is_empty());
    let mut request = capture_request();
    if let Request::Capture { page_url, .. } = &mut request {
        *page_url = format!("https://example.test/{}", "x".repeat(16_000));
    }
    let active = observer(&config, PROFILE1, &request).await;
    // Do not drain the capture body. Closing Chrome input must still join the host.
    let mut prefix = [0; 4];
    browser.output.read_exact(&mut prefix).await.unwrap();
    assert!(u32::from_ne_bytes(prefix) > 16_000);
    browser.close(Err(Error::Disconnected)).await;
    drop(active);
}

fn credential_request(provider: &str, page_url: &str) -> Request {
    let expires_at_ms = wire::now().unwrap() + 60_000;
    let declaration = credential_declaration(provider);
    Request::Credentials {
        version: 1,
        request_id: Uuid::now_v7().to_string(),
        page_url: page_url.into(),
        tab_id: 7,
        target: Box::new(trove_browser_contract::CredentialTarget {
            rule_ref: declaration.rule_ref("synthetic-artifact").unwrap(),
            collection: declaration.collection.clone(),
            version: 1,
            session_id: Uuid::now_v7().to_string(),
            provider: provider.into(),
            account_id: Uuid::now_v7().to_string(),
            account_label: "Synthetic account".into(),
            remote_id: "selected-not-authenticated".into(),
            node_id: "fixture-owner".into(),
            account_revision: "9007199254740993".into(),
            credential_revision: "0".into(),
            expires_at_ms,
        }),
        expires_at_ms,
    }
}

fn credential_reply(request: &Request, cookie: &str) -> Reply {
    let Request::Credentials {
        target,
        page_url,
        expires_at_ms,
        ..
    } = request
    else {
        unreachable!()
    };
    Reply {
        version: 1,
        kind: ReplyKind::Result,
        request_id: request.id().into(),
        result: Outcome::Credentials {
            refresh: Box::new(trove_browser_contract::CredentialRefresh {
                version: 1,
                request_id: request.id().into(),
                session_id: target.session_id.clone(),
                provider: target.provider.clone(),
                origin: trove_browser_contract::http_url(page_url)
                    .unwrap()
                    .origin()
                    .ascii_serialization(),
                captured_at_ms: wire::now().unwrap(),
                expires_at_ms: *expires_at_ms,
                rule_ref: target.rule_ref.clone(),
                materials: text_materials(serde_json::json!({
                    "cookie": cookie, "user_agent": "Synthetic native browser"
                })),
            }),
        },
    }
}

#[test]
fn credential_wire_binds_provider_origin_session_identity_and_expiry() {
    for (provider, page, cookie) in [
        (
            "trove.alpha",
            "https://alpha.example/home",
            "auth_token=synthetic; ct0=synthetic",
        ),
        (
            "trove.beta",
            "https://creator.beta.example/posts/123",
            "BETA_SESS=synthetic; aux_token=synthetic",
        ),
        (
            "trove.gamma",
            "https://www.gamma.example/home",
            "session_id=synthetic; browser_flags={\"enabled\":true,\"group\":\"fixture\"}",
        ),
        (
            "trove.flat-api",
            "https://flat.example/",
            "uid=123; uid_sig=synthetic",
        ),
        (
            "trove.multi-origin",
            "https://mirror.example/",
            "member_id=123; pass_hash=synthetic",
        ),
    ] {
        let request = credential_request(provider, page);
        request.validate(wire::now().unwrap()).unwrap();
        let reply = credential_reply(&request, cookie);
        reply.validate(&request, wire::now().unwrap()).unwrap();
        for field in [
            "request", "session", "provider", "origin", "expiry", "cookie",
        ] {
            let mut reply = credential_reply(&request, cookie);
            let Outcome::Credentials { refresh } = &mut reply.result else {
                unreachable!()
            };
            match field {
                "request" => refresh.request_id = Uuid::now_v7().to_string(),
                "session" => refresh.session_id = Uuid::now_v7().to_string(),
                "provider" => refresh.provider = "trove.other".into(),
                "origin" => refresh.origin = "https://other.invalid".into(),
                "expiry" => refresh.expires_at_ms += 1,
                "cookie" => *text_material_mut(refresh, "cookie") = "other=synthetic".into(),
                _ => unreachable!(),
            }
            assert_eq!(
                reply.validate(&request, wire::now().unwrap()),
                Err(Error::Protocol)
            );
        }
        let mut wrong = request.clone();
        if let Request::Credentials { page_url, .. } = &mut wrong {
            *page_url = "https://other.invalid".into();
        }
        assert_eq!(
            wrong.validate(wire::now().unwrap()),
            Err(Error::InvalidRequest)
        );
        let encoded = serde_json::to_vec(&request).unwrap();
        assert!(!String::from_utf8(encoded).unwrap().contains("synthetic;"));
    }
}

#[test]
fn credential_wire_rejects_foreign_rules_and_undeclared_materials() {
    let request = credential_request("trove.alpha", "https://alpha.example/home");
    request.validate(wire::now().unwrap()).unwrap();
    let valid = credential_reply(&request, "auth_token=synthetic; ct0=synthetic");
    valid.validate(&request, wire::now().unwrap()).unwrap();
    let value = serde_json::to_value(valid).unwrap();
    for mutation in [
        "artifact",
        "digest",
        "duplicate",
        "unknown",
        "capture_substitution",
    ] {
        let mut changed = value.clone();
        let refresh = &mut changed["result"]["refresh"];
        match mutation {
            "artifact" => refresh["rule_ref"]["artifact"] = json!("different-artifact"),
            "digest" => refresh["rule_ref"]["declaration_digest"] = json!("0".repeat(64)),
            "duplicate" => {
                let material = refresh["materials"][0].clone();
                refresh["materials"].as_array_mut().unwrap().push(material);
            }
            "unknown" => refresh["materials"][0]["id"] = json!("undeclared_secret"),
            "capture_substitution" => {
                refresh["materials"][0]["value"] =
                    json!({"kind":"capture_v1","value":capture(&capture_request())});
            }
            _ => unreachable!(),
        }
        let changed: Reply = serde_json::from_value(changed).unwrap();
        assert_eq!(
            changed.validate(&request, wire::now().unwrap()),
            Err(Error::Protocol),
            "{mutation}"
        );
    }
}

#[test]
fn credential_wire_accepts_complete_dynamic_shapes_and_rejects_cookie_substitution() {
    use serde_json::json;
    for (provider, page, session) in [
        (
            "trove.headers",
            "https://headers.example/",
            json!({"authorization":"Token token=synthetic","cookie":null,"client_data":null,"user_agent":"Synthetic UA"}),
        ),
        (
            "trove.identity",
            "https://identity.example/",
            json!({"account_id":"9007199254740993","auth_token":"synthetic","client_id":"synthetic","session_id":"synthetic","check_key":"synthetic","user_agent":"Synthetic UA"}),
        ),
        (
            "trove.cookie-bound",
            "https://bound.example/",
            json!({"cookie":"auth_id=123","auth_id":"123","x_bc":"synthetic","app_token":"synthetic","x_rev":"synthetic","user_agent":"Synthetic UA"}),
        ),
        (
            "trove.bearer",
            "https://bearer.example/",
            json!({"device_id":"synthetic","access_token":"synthetic","captcha_token":"synthetic","user_agent":"Synthetic UA"}),
        ),
    ] {
        let request = credential_request(provider, page);
        request.validate(wire::now().unwrap()).unwrap();
        let mut reply = credential_reply(&request, "aux=synthetic");
        assert!(reply.validate(&request, wire::now().unwrap()).is_err());
        let Outcome::Credentials { refresh } = &mut reply.result else {
            unreachable!()
        };
        refresh.materials = text_materials(session.clone());
        reply.validate(&request, wire::now().unwrap()).unwrap();
        let encoded = serde_json::to_vec(&reply).unwrap();
        let decoded: Reply = serde_json::from_slice(&encoded).unwrap();
        decoded.validate(&request, wire::now().unwrap()).unwrap();
        let Outcome::Credentials { refresh } = decoded.result else {
            unreachable!()
        };
        assert_eq!(materials_json(&refresh), session);
    }
}

#[tokio::test]
async fn native_credential_collection_budget_error_remains_typed_and_drains() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let Request::Credentials {
        request_id,
        page_url,
        expires_at_ms,
        target,
        ..
    } = credential_request("trove.alpha", "https://alpha.example/home")
    else {
        unreachable!()
    };
    let operation = tokio::spawn(async move {
        Client::new(config)
            .unwrap()
            .credentials(
                &request_id,
                &page_url,
                expires_at_ms,
                *target,
                &Selection {
                    browser_id: PROFILE1.into(),
                    tab_id: 7,
                },
                &CancellationToken::new(),
            )
            .await
    });
    let request = browser.next().await;
    browser
        .reply(Reply::error(request.id(), Error::ResourceExhausted))
        .await;
    assert!(matches!(
        tokio::time::timeout(WAIT, operation)
            .await
            .unwrap()
            .unwrap(),
        Err(Error::ResourceExhausted)
    ));
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn native_credentials_use_the_explicit_profile_and_original_native_owner() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let request = credential_request("trove.gamma", "https://www.gamma.example/home");
    let Request::Credentials {
        request_id,
        page_url,
        expires_at_ms,
        target,
        ..
    } = request.clone()
    else {
        unreachable!()
    };
    let operation = tokio::spawn(async move {
        Client::new(config)
            .unwrap()
            .credentials(
                &request_id,
                &page_url,
                expires_at_ms,
                *target,
                &Selection {
                    browser_id: PROFILE1.into(),
                    tab_id: 7,
                },
                &CancellationToken::new(),
            )
            .await
    });
    let received = browser.next().await;
    assert_eq!(
        serde_json::to_value(&received).unwrap(),
        serde_json::to_value(&request).unwrap()
    );
    let cookie = "session_id=synthetic; browser_flags={\"enabled\":true,\"group\":\"fixture\"}";
    browser.reply(credential_reply(&received, cookie)).await;
    let refresh = operation.await.unwrap().unwrap();
    assert_eq!(text_material(&refresh, "cookie"), cookie);
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn native_credentials_cancellation_drains_the_same_browser_operation() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let request = credential_request("trove.beta", "https://beta.example/");
    let Request::Credentials {
        request_id,
        page_url,
        expires_at_ms,
        target,
        ..
    } = request.clone()
    else {
        unreachable!()
    };
    let stop = CancellationToken::new();
    let cancelled = stop.clone();
    let operation = tokio::spawn(async move {
        Client::new(config)
            .unwrap()
            .credentials(
                &request_id,
                &page_url,
                expires_at_ms,
                *target,
                &Selection {
                    browser_id: PROFILE1.into(),
                    tab_id: 7,
                },
                &cancelled,
            )
            .await
    });
    let received = browser.next().await;
    stop.cancel();
    let cancelled = browser.next().await;
    assert!(matches!(cancelled, Request::Cancel { request_id, .. } if request_id == request.id()));
    assert!(!operation.is_finished());
    browser
        .reply(Reply::error(received.id(), Error::Cancelled))
        .await;
    assert!(matches!(operation.await.unwrap(), Err(Error::Cancelled)));
    browser.close(Ok(())).await;
}

// Fixture declarations are ordinary provider data, never a production provider switch.
fn credential_declaration(provider: &str) -> trove_browser_contract::rules::Declaration {
    let value = match provider {
        "trove.alpha" => json!({
            "version": 1,
            "provider": "trove.alpha",
            "collection": {
                "page_scopes": [
                    {"origin": "https://alpha.example", "include_subdomains": false},
                    {"origin": "https://alt-alpha.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "cookies_v1",
                    "parameters": {"root": "alpha.example", "names": ["auth_token", "ct0"]}
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": {"kind": "cookie_header"},
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["auth_token"],
                            "allowed": ["auth_token", "ct0"],
                            "token_values": true
                        }
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "cookie_session", "path": ["credentials"], "allow_anonymous": false}
                ],
                "replace": [
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "kind": {"kind": "constant", "value": "session"},
                                "cookie": {"kind": "field", "id": "cookie"},
                                "user_agent": {"kind": "field", "id": "user_agent"}
                            }
                        },
                        "if_absent": false
                    }
                ]
            }
        }),
        "trove.beta" => json!({
            "version": 1,
            "provider": "trove.beta",
            "collection": {
                "page_scopes": [
                    {"origin": "https://beta.example", "include_subdomains": true}
                ],
                "collector": {
                    "capability": "cookies_v1",
                    "parameters": {"root": "beta.example", "names": null}
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": {"kind": "cookie_header"},
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["BETA_SESS"],
                            "allowed": null,
                            "token_values": false
                        }
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "cookie_session", "path": ["credentials"], "allow_anonymous": true}
                ],
                "replace": [
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "kind": {"kind": "constant", "value": "session"},
                                "cookie": {"kind": "field", "id": "cookie"},
                                "user_agent": {"kind": "field", "id": "user_agent"}
                            }
                        },
                        "if_absent": false
                    }
                ]
            }
        }),
        "trove.gamma" => json!({
            "version": 1,
            "provider": "trove.gamma",
            "collection": {
                "page_scopes": [
                    {"origin": "https://www.gamma.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "cookies_v1",
                    "parameters": {"root": "gamma.example", "names": null}
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": {"kind": "cookie_header"},
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["session_id"],
                            "allowed": null,
                            "token_values": false
                        }
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "cookie_session", "path": ["credentials"], "allow_anonymous": false}
                ],
                "replace": [
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "kind": {"kind": "constant", "value": "session"},
                                "cookie": {"kind": "field", "id": "cookie"},
                                "user_agent": {"kind": "field", "id": "user_agent"}
                            }
                        },
                        "if_absent": false
                    }
                ]
            }
        }),
        "trove.flat-api" => json!({
            "version": 1,
            "provider": "trove.flat-api",
            "collection": {
                "page_scopes": [
                    {"origin": "https://flat.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "cookies_v1",
                    "parameters": {"root": "flat.example", "names": ["uid", "uid_sig"]}
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": {"kind": "cookie_header"},
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["uid", "uid_sig"],
                            "allowed": ["uid", "uid_sig"],
                            "token_values": false
                        }
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "absent", "path": ["credentials"]},
                    {
                        "kind": "allowed_origin",
                        "path": ["api_origin"],
                        "origins": ["https://flat.example"]
                    }
                ],
                "replace": [
                    {"path": ["cookie"], "value": {"kind": "field", "id": "cookie"}, "if_absent": false},
                    {"path": ["user_agent"], "value": {"kind": "field", "id": "user_agent"}, "if_absent": false}
                ]
            }
        }),
        "trove.multi-origin" => json!({
            "version": 1,
            "provider": "trove.multi-origin",
            "collection": {
                "page_scopes": [
                    {"origin": "https://primary.example", "include_subdomains": false},
                    {"origin": "https://mirror.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "cookies_v1",
                    "parameters": {"root": "primary.example", "names": null}
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": {"kind": "cookie_header"},
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["member_id", "pass_hash"],
                            "allowed": null,
                            "token_values": false
                        }
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "origin_matches", "path": ["site"]}
                ],
                "replace": [
                    {"path": ["site"], "value": {"kind": "origin"}, "if_absent": true},
                    {"path": ["cookie"], "value": {"kind": "field", "id": "cookie"}, "if_absent": false},
                    {"path": ["user_agent"], "value": {"kind": "field", "id": "user_agent"}, "if_absent": false}
                ]
            }
        }),
        "trove.headers" => json!({
            "version": 1,
            "provider": "trove.headers",
            "collection": {
                "page_scopes": [
                    {"origin": "https://headers.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "request_headers_v1",
                    "parameters": {
                        "scope": {
                            "origin": "https://api.headers.example",
                            "path": "/api/v1/",
                            "path_match": "prefix",
                            "required_headers": ["authorization"],
                            "optional_headers": ["cookie", "x-client-data"]
                        },
                        "cookie_root": "headers.example"
                    }
                },
                "fields": [
                    {
                        "id": "authorization",
                        "source": {"kind": "header", "name": "authorization", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 16384}
                    },
                    {
                        "id": "cookie",
                        "source": {"kind": "header", "name": "cookie", "transform": "none"},
                        "required": false,
                        "validation": {
                            "kind": "cookie",
                            "required": [],
                            "allowed": null,
                            "token_values": false
                        }
                    },
                    {
                        "id": "client_data",
                        "source": {"kind": "header", "name": "x-client-data", "transform": "none"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {
                        "kind": "allowed_origin",
                        "path": ["api_origin"],
                        "origins": ["https://api.headers.example"]
                    }
                ],
                "replace": [
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "authorization": {"kind": "field", "id": "authorization"},
                                "cookie": {"kind": "field", "id": "cookie"},
                                "client_data": {"kind": "field", "id": "client_data"}
                            }
                        },
                        "if_absent": false
                    },
                    {
                        "path": ["user_agent"],
                        "value": {"kind": "field", "id": "user_agent"},
                        "if_absent": false
                    }
                ]
            }
        }),
        "trove.cookie-bound" => json!({
            "version": 1,
            "provider": "trove.cookie-bound",
            "collection": {
                "page_scopes": [
                    {"origin": "https://bound.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "request_headers_v1",
                    "parameters": {
                        "scope": {
                            "origin": "https://bound.example",
                            "path": "/api2/v2/",
                            "path_match": "prefix",
                            "required_headers": ["cookie", "x-bc", "app-token", "x-rev"],
                            "optional_headers": []
                        },
                        "cookie_root": "bound.example"
                    }
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": {"kind": "header", "name": "cookie", "transform": "none"},
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["auth_id"],
                            "allowed": null,
                            "token_values": false
                        }
                    },
                    {
                        "id": "auth_id",
                        "source": {"kind": "cookie_value", "field": "cookie", "name": "auth_id"},
                        "required": true,
                        "validation": {"kind": "positive_u64"}
                    },
                    {
                        "id": "x_bc",
                        "source": {"kind": "header", "name": "x-bc", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    },
                    {
                        "id": "app_token",
                        "source": {"kind": "header", "name": "app-token", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    },
                    {
                        "id": "x_rev",
                        "source": {"kind": "header", "name": "x-rev", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {
                    "version": 1,
                    "rule_source": {
                        "url": "https://rules.bound.example/signing.json",
                        "time_unit": "milliseconds",
                        "user_id_mode": "session"
                    }
                },
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "one_of_present", "paths": [["rules"], ["rule_source"]]},
                    {
                        "kind": "allowed_origin",
                        "path": ["api_base"],
                        "origins": ["https://bound.example"]
                    }
                ],
                "replace": [
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "cookie": {"kind": "field", "id": "cookie"},
                                "auth_id": {"kind": "field", "id": "auth_id"},
                                "x_bc": {"kind": "field", "id": "x_bc"},
                                "app_token": {"kind": "field", "id": "app_token"},
                                "x_rev": {"kind": "field", "id": "x_rev"},
                                "user_agent": {"kind": "field", "id": "user_agent"}
                            }
                        },
                        "if_absent": false
                    }
                ]
            }
        }),
        "trove.bearer" => json!({
            "version": 1,
            "provider": "trove.bearer",
            "collection": {
                "page_scopes": [
                    {"origin": "https://bearer.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "request_headers_v1",
                    "parameters": {
                        "scope": {
                            "origin": "https://api.bearer.example",
                            "path": "/drive/v1/",
                            "path_match": "prefix",
                            "required_headers": ["authorization", "x-device-id"],
                            "optional_headers": ["x-captcha-token"]
                        },
                        "cookie_root": "bearer.example"
                    }
                },
                "fields": [
                    {
                        "id": "device_id",
                        "source": {"kind": "header", "name": "x-device-id", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 256}
                    },
                    {
                        "id": "access_token",
                        "source": {"kind": "header", "name": "authorization", "transform": "strip_bearer"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 16384}
                    },
                    {
                        "id": "captcha_token",
                        "source": {"kind": "header", "name": "x-captcha-token", "transform": "none"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 16384}
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "kind_if_present", "path": ["credentials"], "expected": "browser"},
                    {
                        "kind": "allowed_origin",
                        "path": ["auth_base"],
                        "origins": ["https://auth.bearer.example"]
                    },
                    {
                        "kind": "allowed_origin",
                        "path": ["api_base"],
                        "origins": ["https://api.bearer.example"]
                    }
                ],
                "replace": [
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "kind": {"kind": "constant", "value": "browser"},
                                "device_id": {"kind": "field", "id": "device_id"},
                                "access_token": {"kind": "field", "id": "access_token"},
                                "captcha_token": {"kind": "field", "id": "captcha_token"},
                                "user_agent": {"kind": "field", "id": "user_agent"}
                            }
                        },
                        "if_absent": false
                    }
                ]
            }
        }),
        "trove.identity" => json!({
            "version": 1,
            "provider": "trove.identity",
            "collection": {
                "page_scopes": [
                    {"origin": "https://identity.example", "include_subdomains": false},
                    {"origin": "https://www.identity.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "token_identity_v1",
                    "parameters": {
                        "scope": {
                            "origin": "https://api.identity.example",
                            "path": "/api/v1/",
                            "path_match": "prefix",
                            "required_headers": ["authorization", "x-client-id", "x-session-id"],
                            "optional_headers": []
                        },
                        "cookie_root": "identity.example"
                    }
                },
                "fields": [
                    {
                        "id": "account_id",
                        "source": {"kind": "account_identity"},
                        "required": true,
                        "validation": {"kind": "positive_u64"}
                    },
                    {
                        "id": "auth_token",
                        "source": {"kind": "header", "name": "authorization", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 16384}
                    },
                    {
                        "id": "client_id",
                        "source": {"kind": "header", "name": "x-client-id", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    },
                    {
                        "id": "session_id",
                        "source": {"kind": "header", "name": "x-session-id", "transform": "none"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    },
                    {
                        "id": "check_key",
                        "source": {"kind": "session_check_key"},
                        "required": true,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    },
                    {
                        "id": "user_agent",
                        "source": {"kind": "user_agent"},
                        "required": false,
                        "validation": {"kind": "header", "max_bytes": 1024}
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {
                        "kind": "allowed_origin",
                        "path": ["api_base"],
                        "origins": ["https://api.identity.example"]
                    }
                ],
                "replace": [
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "account_id": {"kind": "field", "id": "account_id"},
                                "auth_token": {"kind": "field", "id": "auth_token"},
                                "client_id": {"kind": "field", "id": "client_id"},
                                "session_id": {"kind": "field", "id": "session_id"},
                                "check_key": {"kind": "field", "id": "check_key"},
                                "user_agent": {"kind": "field", "id": "user_agent"}
                            }
                        },
                        "if_absent": false
                    }
                ]
            }
        }),
        "trove.session" => json!({
            "version": 1,
            "provider": "trove.session",
            "collection": {
                "page_scopes": [
                    {"origin": "https://www.session.example", "include_subdomains": false}
                ],
                "collector": {
                    "capability": "session_capture_v1",
                    "parameters": {
                        "scope": {
                            "origin": "https://www.session.example",
                            "path": "/api/user/info",
                            "path_match": "exact",
                            "required_headers": ["authorization"],
                            "optional_headers": []
                        },
                        "cookie_root": "session.example"
                    }
                },
                "fields": [
                    {
                        "id": "secret",
                        "source": {"kind": "query", "name": "secret"},
                        "required": true,
                        "validation": {"kind": "hex", "length": 16}
                    },
                    {
                        "id": "capture",
                        "source": {"kind": "session_capture"},
                        "required": true,
                        "validation": {"kind": "capture_v1"}
                    }
                ]
            },
            "context": {
                "initial": {},
                "guards": [
                    {"kind": "only_keys", "path": [], "keys": ["browser", "secret"]}
                ],
                "replace": [
                    {
                        "path": ["browser"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "version": {"kind": "constant", "value": 1},
                                "capture": {"kind": "field", "id": "capture"}
                            }
                        },
                        "if_absent": false
                    },
                    {
                        "path": ["secret"],
                        "value": {"kind": "field", "id": "secret"},
                        "if_absent": false
                    }
                ]
            }
        }),
        other => panic!("unknown synthetic fixture provider: {other}"),
    };
    trove_browser_contract::rules::Declaration::parse(&serde_json::to_vec(&value).unwrap()).unwrap()
}

fn text_materials(value: serde_json::Value) -> Vec<trove_browser_contract::rules::Material> {
    use trove_browser_contract::rules::{Material, MaterialValue};
    value
        .as_object()
        .unwrap()
        .iter()
        .filter_map(|(id, value)| {
            value.as_str().map(|text| Material {
                id: id.clone(),
                value: MaterialValue::Text(text.into()),
            })
        })
        .collect()
}

fn materials_json(value: &trove_browser_contract::CredentialRefresh) -> serde_json::Value {
    let mut result = serde_json::Map::new();
    for material in &value.materials {
        let trove_browser_contract::rules::MaterialValue::Text(text) = &material.value else {
            panic!("text fixture required")
        };
        result.insert(material.id.clone(), serde_json::Value::String(text.clone()));
    }
    if value.provider == "trove.headers" {
        for field in ["cookie", "client_data"] {
            result.entry(field).or_insert(serde_json::Value::Null);
        }
    }
    serde_json::Value::Object(result)
}

fn text_material<'a>(value: &'a trove_browser_contract::CredentialRefresh, id: &str) -> &'a str {
    let material = value
        .materials
        .iter()
        .find(|material| material.id == id)
        .unwrap();
    let trove_browser_contract::rules::MaterialValue::Text(text) = &material.value else {
        panic!("text fixture required")
    };
    text
}
fn text_material_mut<'a>(
    value: &'a mut trove_browser_contract::CredentialRefresh,
    id: &str,
) -> &'a mut String {
    let material = value
        .materials
        .iter_mut()
        .find(|material| material.id == id)
        .unwrap();
    let trove_browser_contract::rules::MaterialValue::Text(text) = &mut material.value else {
        panic!("text fixture required")
    };
    text
}

#[tokio::test]
async fn discover_profiles_handles_missing_dir_active_sockets_bridge_meta_and_tampering() {
    // 1) Non-existent native_dir returns empty list gracefully.
    let absent_root = Directory::new();
    let absent_dir = absent_root.0.join("not-created-yet");
    let absent_client = Client::new(Config {
        directory: absent_dir.clone(),
        extension_origin: ORIGIN.into(),
    })
    .unwrap();
    assert!(absent_client.discover_profiles().unwrap().is_empty());

    // 2) Empty existing directory returns empty list.
    let dir = Directory::new();
    let config = dir.config();
    let client = Client::new(config.clone()).unwrap();
    assert!(client.discover_profiles().unwrap().is_empty());

    // 3) Multiple active profiles plus bridge-preferences.json and nodes.json return sorted IDs.
    let mut ep2 = local::Endpoint::bind(&config, PROFILE2).unwrap();
    let mut ep1 = local::Endpoint::bind(&config, PROFILE1).unwrap();
    let prefs_store = super::BridgePreferencesStore::in_directory(&dir.0);
    prefs_store
        .save(&super::BridgeTargetPreferences {
            capture_target_node_id: Some("local".into()),
            subscription_target_node_id: Some("nas-1".into()),
        })
        .unwrap();
    let nodes_path = dir.0.join("nodes.json");
    fs::write(&nodes_path, br#"{"nodes":[]}"#).unwrap();
    fs::set_permissions(&nodes_path, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(
        client.discover_profiles().unwrap(),
        vec![PROFILE1.to_owned(), PROFILE2.to_owned()]
    );

    // 4) Closing a profile removes its .sock while keeping .lock; only active sockets are listed.
    ep1.close().unwrap();
    drop(ep1);
    assert_eq!(
        client.discover_profiles().unwrap(),
        vec![PROFILE2.to_owned()]
    );
    ep2.close().unwrap();
    drop(ep2);
    assert!(client.discover_profiles().unwrap().is_empty());

    // 5) Unexpected rogue files and bad directory permissions still fail closed with Error::Protocol.
    let rogue = dir.0.join("unexpected.txt");
    fs::write(&rogue, b"rogue").unwrap();
    assert_eq!(client.discover_profiles(), Err(Error::Protocol));
    fs::remove_file(&rogue).unwrap();

    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(client.discover_profiles(), Err(Error::Protocol));
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(client.discover_profiles().unwrap().is_empty());
}

#[tokio::test]
async fn retained_lock_files_from_closed_profiles_do_not_block_new_active_profiles() {
    let dir = Directory::new();
    let config = dir.config();
    let client = Client::new(config.clone()).unwrap();

    // Open and cleanly close 10 distinct profiles, leaving 10 retained .lock inodes behind.
    for _ in 0..10 {
        let id = Uuid::now_v7().to_string();
        let mut ep = local::Endpoint::bind(&config, &id).unwrap();
        ep.close().unwrap();
    }
    assert!(client.discover_profiles().unwrap().is_empty());

    // Eight new concurrent active profiles must still bind and be discovered cleanly,
    // while a ninth concurrent active profile is rejected with Error::Busy.
    let mut active_ids = Vec::new();
    let mut active = Vec::new();
    for _ in 0..8 {
        let id = Uuid::now_v7().to_string();
        active.push(local::Endpoint::bind(&config, &id).unwrap());
        active_ids.push(id);
    }
    active_ids.sort();
    assert_eq!(client.discover_profiles().unwrap(), active_ids);
    assert!(matches!(
        local::Endpoint::bind(&config, &Uuid::now_v7().to_string()),
        Err(Error::Busy)
    ));

    for ep in &mut active {
        ep.close().unwrap();
    }
    drop(active);
    assert!(client.discover_profiles().unwrap().is_empty());
}
