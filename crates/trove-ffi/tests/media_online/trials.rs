use super::{
    Library, LibraryError, MediaMetadataQuery as Query, MediaPluginGrant, MediaTrial, TroveLibrary,
    TroveMediaBrowser, TroveMediaPreview,
};
use bytes::Bytes;
use http_body_util::Full;
use hyper::{Response, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{
    convert::Infallible,
    fmt::Write,
    sync::{Arc, mpsc},
};
use tokio::net::TcpListener;
use weft_core::CancellationToken;

type Package = (Arc<TroveMediaPreview>, MediaPluginGrant);
type Calls = mpsc::Receiver<(String, Value)>;

fn expect(calls: &Calls, path: &str, input: Value) {
    assert_eq!(calls.try_recv().unwrap(), (path.to_owned(), input));
    assert_eq!(calls.try_recv(), Err(mpsc::TryRecvError::Empty));
}

fn package(base: &str, id: &str, capabilities: &[&str], keys: &[&str], version: &str) -> Package {
    let manifest = json!({
        "id":id, "version":version, "apiVersion":1, "entry":"main.js",
        "permissions":{"network":[]}, "capabilities":capabilities, "lookupKeys":keys
    });
    // Expose only the declared entry points and capture each entire JS argument.
    let mut script = String::new();
    for entry in capabilities {
        let path = if version == "2" { "broken" } else { *entry };
        write!(
            script,
            r#"
            export async function {entry}(q, ctx) {{
                return ctx.http.getJson("/{path}", {{query:{{input:JSON.stringify(q)}}}});
            }}
        "#
        )
        .unwrap();
    }
    let preview = TroveMediaPreview::local(manifest.to_string(), Some(script)).unwrap();
    assert_eq!(preview.info().lookup_keys, keys);
    let grant = MediaPluginGrant {
        digest: preview.info().digest,
        instance: "desk".into(),
        base: base.into(),
        allow_local: true,
        allow_post: false,
        scraper_id: None,
        access: None,
    };
    (preview, grant)
}

async fn serve(socket: TcpListener, log: mpsc::Sender<(String, Value)>, stop: CancellationToken) {
    loop {
        let stream = tokio::select! {
            _ = stop.cancelled() => return,
            accepted = socket.accept() => accepted.unwrap().0,
        };
        http1::Builder::new()
            .keep_alive(false)
            .serve_connection(
                TokioIo::new(stream),
                service_fn(|req| {
                    assert_eq!(req.method(), hyper::Method::GET);
                    let path = req.uri().path();
                    let mut args =
                        url::form_urlencoded::parse(req.uri().query().unwrap().as_bytes());
                    let (name, value) = args.next().unwrap();
                    assert_eq!(name, "input");
                    assert!(args.next().is_none());
                    log.send((path.into(), serde_json::from_str(&value).unwrap()))
                        .unwrap();
                    let body = match path {
                        "/lookupMetadata" => json!([{"id":"result", "title":"Episode"}]),
                        "/lookupDanmaku" => {
                            json!({"id":"ep12", "xml":"<i><d p='1,1,25,16777215'>hello</d></i>"})
                        }
                        "/catalog" => json!({"items":[{"key":"ep12","title":"Episode"}]}),
                        "/resolveStream" | "/broken" => json!({}),
                        _ => panic!("unexpected endpoint {path}"),
                    };
                    std::future::ready(Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(
                        body.to_string(),
                    )))))
                }),
            )
            .await
            .unwrap();
    }
}

async fn check_scrapers(browser: &TroveMediaBrowser, base: &str, calls: &Calls) {
    for (kind, query, key, invalid) in [
        (
            "release_code",
            Query::Release {
                code: "AB-12".into(),
            },
            json!({"kind":"release_code","code":"AB-12"}),
            Query::Release {
                code: "bad/code".into(),
            },
        ),
        (
            "canonical_external_id",
            Query::External {
                provider: "series".into(),
                key: "12".into(),
            },
            json!({"kind":"canonical_external_id","provider":"series","key":"12"}),
            Query::External {
                provider: "".into(),
                key: "12".into(),
            },
        ),
        (
            "title_hints",
            Query::from("Episode"),
            json!({"kind":"title_hints","hints":{"title":"Episode"}}),
            Query::from(" "),
        ),
    ] {
        let scraper = || package(base, kind, &["lookupMetadata"], &[kind], "1");
        let undeclared = Query::Fingerprint {
            algorithm: "example".into(),
            digest: "0123456789abcdef".into(),
        };
        for query in [invalid.clone(), undeclared.clone()] {
            let (preview, grant) = scraper();
            assert!(
                browser
                    .install(preview, grant, MediaTrial::Metadata { query })
                    .await
                    .is_err()
            );
        }
        assert_eq!(calls.try_recv(), Err(mpsc::TryRecvError::Empty));
        let (preview, grant) = scraper();
        let id = browser
            .install(
                preview,
                grant,
                MediaTrial::Metadata {
                    query: query.clone(),
                },
            )
            .await
            .unwrap();
        let input = json!({"key":key,"max_candidates":8});
        expect(calls, "/lookupMetadata", input.clone());
        let state = browser.snapshot();
        let info = state.plugins.iter().find(|p| p.key == id).unwrap();
        assert_eq!(info.lookup_keys, [kind]);
        for bad in [invalid, undeclared] {
            assert!(browser.lookup(id.clone(), bad).await.is_err());
        }
        assert_eq!(calls.try_recv(), Err(mpsc::TryRecvError::Empty));
        let rows = browser.lookup(id, query).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].external_id(), "result");
        expect(calls, "/lookupMetadata", input);
    }
}

async fn check_comments_and_playback(browser: &TroveMediaBrowser, base: &str, calls: &Calls) {
    let comments = || package(base, "cues", &["lookupDanmaku"], &[], "1");
    let danmaku = |key: &str| MediaTrial::Danmaku {
        episode_key: key.into(),
    };
    let (preview, grant) = comments();
    assert!(browser.install(preview, grant, danmaku("")).await.is_err());
    assert_eq!(calls.try_recv(), Err(mpsc::TryRecvError::Empty));
    let (preview, grant) = comments();
    browser
        .install(preview, grant, danmaku("ep12"))
        .await
        .unwrap();
    expect(
        calls,
        "/lookupDanmaku",
        json!({"key":{"kind":"canonical_external_id","provider":"cues","key":"ep12"}}),
    );

    let (preview, grant) = package(base, "mixed", &["catalog", "resolveStream"], &[], "1");
    let mixed = browser
        .install(
            preview,
            grant,
            MediaTrial::Catalog {
                title: "Episode".into(),
            },
        )
        .await
        .unwrap();
    let catalog = json!({"title":"Episode","cursor":null,"category":null});
    expect(calls, "/catalog", catalog.clone());
    browser.browse(mixed, "Episode".into()).await.unwrap();
    expect(calls, "/catalog", catalog);
    assert!(matches!(
        browser
            .play(browser.snapshot().revision, 0, "phone".into())
            .await,
        Err(LibraryError::InvalidInput)
    ));
    expect(calls, "/resolveStream", json!({"key":"ep12"}));
}

async fn check_upgrade(
    browser: Arc<TroveMediaBrowser>,
    library: &Arc<TroveLibrary>,
    base: &str,
    calls: &Calls,
) {
    let previous = browser
        .snapshot()
        .plugins
        .into_iter()
        .find(|p| p.id == "title_hints")
        .unwrap();
    let upgrade = || {
        package(
            base,
            &previous.id,
            &["lookupMetadata"],
            &["title_hints", "url"],
            "2",
        )
    };
    let trial = || MediaTrial::Metadata {
        query: Query::from("Episode"),
    };
    // The old digest cannot authorize the added URL capability.
    let (preview, mut grant) = upgrade();
    grant.digest.clone_from(&previous.digest);
    assert_eq!(
        browser.install(preview, grant, trial()).await,
        Err(LibraryError::PermissionDenied)
    );
    assert_eq!(calls.try_recv(), Err(mpsc::TryRecvError::Empty));
    // Even with fresh approval, malformed candidates must not replace v1.
    let (preview, grant) = upgrade();
    assert_eq!(
        browser.install(preview, grant, trial()).await,
        Err(LibraryError::InvalidInput)
    );
    let input =
        json!({"key":{"kind":"title_hints","hints":{"title":"Episode"}},"max_candidates":8});
    expect(calls, "/broken", input.clone());
    browser
        .lookup(previous.key.clone(), Query::from("Episode"))
        .await
        .unwrap();
    expect(calls, "/lookupMetadata", input.clone());
    browser.close().await;
    drop(browser);
    let restored = TroveMediaBrowser::new(library.clone());
    restored.restore().await.unwrap();
    let info = restored
        .snapshot()
        .plugins
        .into_iter()
        .find(|p| p.key == previous.key)
        .unwrap();
    assert_eq!(info.digest, previous.digest);
    assert_eq!(info.lookup_keys, ["title_hints"]);
    restored
        .lookup(previous.key, Query::from("Episode"))
        .await
        .unwrap();
    expect(calls, "/lookupMetadata", input);
    restored.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trials_use_only_declared_keys_and_preserve_approved_sources() {
    let dir = tempfile::tempdir().unwrap();
    let library = TroveLibrary::initialize_local(
        dir.path().join("host").display().to_string(),
        "personal".into(),
    )
    .await
    .unwrap();
    // Device-local receipts may change, but no Item mutation is authorized.
    let core = Library::local(library.native_host().unwrap().files().owner(), "personal");
    let before = core.state().await.unwrap();
    let browser = TroveMediaBrowser::new(library.clone());
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", socket.local_addr().unwrap());
    let (log, calls) = mpsc::channel();
    let stop = CancellationToken::new();
    let server = tokio::spawn(serve(socket, log, stop.clone()));

    check_scrapers(&browser, &base, &calls).await;
    check_comments_and_playback(&browser, &base, &calls).await;
    check_upgrade(browser, &library, &base, &calls).await;
    assert_eq!(core.state().await.unwrap(), before);
    drop(core);
    let report = library.close().await;
    assert!(report.media_drained && report.first_error.is_none());
    stop.cancel();
    server.await.unwrap();
    assert_eq!(calls.try_recv(), Err(mpsc::TryRecvError::Disconnected));
}
