use bytes::Bytes;
use http_body_util::Full;
use hyper::{Response, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use serde_json::json;
use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
};
use tokio::{
    io::AsyncReadExt,
    net::TcpListener,
    time::{Duration, timeout},
};
use trove_ffi::{MediaPluginGrant, TroveLibrary, TroveMediaBrowser, TroveMediaPreview};
use weft_core::CancellationToken;

const SCRIPT: &str = r#"
export async function catalog({title, cursor}, ctx) {
    const id = ctx.config.provider;
    if (title && id === "normal") await ctx.http.getJson("/search");
    if (title && (id === "paged" || id === "ambiguous" || id === "incomplete")) {
        const page = Number(cursor || 1);
        const more = page < (id === "incomplete" ? 9 : 2);
        const exact = id === "ambiguous" || (id === "incomplete" ? page === 1 : page === 2);
        return {items:[{key:"page"+page,title:"Episode", timelineKey:exact ? "series:1:cut1" : "series:1:cut2",stream:"/episode"}],
                cursor:more ? String(page+1) : null};
    }
    const timelineKey = id === "alternate" ? "series:1:cut2" : "series:1:cut1";
    return {items:[{key:"one", title:"Episode", timelineKey, stream:"/episode"}]};
}
export async function lookupDanmaku({key}, ctx) {
    const result = await ctx.http.getJson("/" + ctx.config.provider);
    return {id:key.key, xml:result.xml};
}
"#;

async fn install(browser: &TroveMediaBrowser, base: &str, id: &str) -> String {
    let direct = id == "direct";
    let capabilities = if direct {
        vec!["lookupDanmaku"]
    } else {
        vec!["catalog", "lookupDanmaku"]
    };
    let manifest = json!({
        "id":id, "version":"1", "apiVersion":1, "entry":"main.js",
        "permissions":{"network":[]}, "capabilities":capabilities
    });
    let preview = TroveMediaPreview::local(manifest.to_string(), Some(SCRIPT.into())).unwrap();
    let grant = MediaPluginGrant {
        digest: preview.info().digest,
        instance: id.into(),
        base: base.into(),
        allow_local: true,
        allow_post: false,
        scraper_id: None,
        access: None,
    };
    browser
        .install(
            preview,
            grant,
            if direct {
                trove_ffi::MediaTrial::Danmaku {
                    episode_key: "direct-one".into(),
                }
            } else {
                trove_ffi::MediaTrial::Catalog {
                    title: String::new(),
                }
            },
        )
        .await
        .unwrap()
}

#[derive(Default)]
struct Requests {
    total: usize,
    limited: usize,
    normal: usize,
    alternate: usize,
    recover: usize,
    paged: usize,
    direct: usize,
}

impl Requests {
    fn reply(&mut self, path: &str) -> Response<Full<Bytes>> {
        self.total += 1;
        let response = Response::builder();
        let (response, body) = match path {
            "/episode" => (
                response
                    .status(206)
                    .header("etag", "\"v1\"")
                    .header("content-range", "bytes 0-0/128"),
                "Y",
            ),
            "/search" => (response, "{}"),
            "/limited" => {
                self.limited += 1;
                (response.status(429).header("retry-after", "60"), "{}")
            }
            "/recover" => {
                self.recover += 1;
                if self.recover == 1 {
                    (response.status(429).header("retry-after", "1"), "{}")
                } else {
                    (
                        response,
                        r#"{"xml":"<i><d p='2,1,25,16777215'>recovered</d></i>"}"#,
                    )
                }
            }
            "/normal" => {
                self.normal += 1;
                // A repeated lookup must not silently replace the first cue.
                let body = if self.normal == 1 {
                    r#"{"xml":"<i><d p='1,1,25,16777215'>original</d></i>"}"#
                } else {
                    r#"{"xml":"<i><d p='1,1,25,16777215'>replacement</d></i>"}"#
                };
                (response, body)
            }
            "/paged" => {
                self.paged += 1;
                (
                    response,
                    r#"{"xml":"<i><d p='3,1,25,16777215'>exact</d></i>"}"#,
                )
            }
            "/direct" => {
                self.direct += 1;
                (
                    response,
                    r#"{"xml":"<i><d p='4,1,25,16777215'>explicit</d></i>"}"#,
                )
            }
            "/alternate" => {
                self.alternate += 1;
                (
                    response,
                    r#"{"xml":"<i><d p='2,1,25,16777215'>manual</d></i>"}"#,
                )
            }
            _ => panic!("unexpected path {path}"),
        };
        response
            .body(Full::new(Bytes::from_static(body.as_bytes())))
            .unwrap()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn limited_comments_preserve_matches_and_closed_playback_rejects_requests() {
    let dir = tempfile::tempdir().unwrap();
    let library = TroveLibrary::initialize_local(
        dir.path().join("host").display().to_string(),
        "personal".into(),
    )
    .await
    .unwrap();
    let browser = TroveMediaBrowser::new(library.clone());
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", socket.local_addr().unwrap());
    let requests = Arc::new(Mutex::new(Requests::default()));
    let log = requests.clone();
    let stop = CancellationToken::new();
    let shutdown = stop.clone();
    let server = tokio::spawn(async move {
        loop {
            let stream = tokio::select! {
                _ = shutdown.cancelled() => return,
                accepted = socket.accept() => accepted.unwrap().0,
            };
            http1::Builder::new()
                .keep_alive(false)
                .serve_connection(
                    TokioIo::new(stream),
                    service_fn(|req| {
                        let reply = log.lock().unwrap().reply(req.uri().path());
                        std::future::ready(Ok::<_, Infallible>(reply))
                    }),
                )
                .await
                .unwrap();
        }
    });

    let video = install(&browser, &base, "video").await;
    let limited = install(&browser, &base, "limited").await;
    let alternate = install(&browser, &base, "alternate").await;
    let normal = install(&browser, &base, "normal").await;
    browser.browse(video, String::new()).await.unwrap();
    let playback = browser
        .play(browser.snapshot().revision, 0, "phone".into())
        .await
        .unwrap();
    let providers = vec![limited, alternate.clone(), normal];
    for expected in [1, 0] {
        let added = browser
            .match_comments(providers.clone(), "Episode".into(), playback.clone())
            .await
            .unwrap();
        assert_eq!(added, expected);
        assert_eq!(playback.comment_count().await.unwrap(), 1);
        let counts = requests.lock().unwrap();
        assert_eq!(counts.alternate, 0);
        if expected == 1 {
            assert_eq!(counts.limited, 1);
        }
    }
    let attempts = requests.lock().unwrap().limited;
    let matches = browser
        .comment_matches(alternate, "Episode".into(), playback.clone())
        .await
        .unwrap();
    let selected = matches.items()[0].clone();
    playback
        .merge_comments(selected.clone(), -100)
        .await
        .unwrap();
    assert_eq!(playback.comment_count().await.unwrap(), 2);
    playback
        .filter_comments(vec!["original".into()], false)
        .await
        .unwrap();
    assert_eq!(playback.comment_count().await.unwrap(), 1);

    let retry = install(&browser, &base, "recover").await;
    let attempt =
        || browser.match_comments(vec![retry.clone()], "Episode".into(), playback.clone());
    assert_eq!(attempt().await.unwrap(), 0);
    assert_eq!(attempt().await.unwrap(), 0);
    assert_eq!(requests.lock().unwrap().recover, 1);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(attempt().await.unwrap(), 1);
    assert_eq!(requests.lock().unwrap().recover, 2);
    assert_eq!(playback.comment_count().await.unwrap(), 2);

    // An exact hit counts only after all pages have been considered.
    let mut paged = vec![];
    for id in ["ambiguous", "incomplete", "paged"] {
        paged.push(install(&browser, &base, id).await);
    }
    let added = browser
        .match_comments(paged, "Episode".into(), playback.clone())
        .await
        .unwrap();
    assert_eq!(added, 1);
    assert_eq!(requests.lock().unwrap().paged, 1);
    assert_eq!(playback.comment_count().await.unwrap(), 3);

    let direct = install(&browser, &base, "direct").await;
    assert_eq!(requests.lock().unwrap().direct, 1);
    let choice = browser
        .comment_matches(direct.clone(), "direct-one".into(), playback.clone())
        .await
        .unwrap();
    assert!(!choice.has_more());
    assert_eq!(choice.items().len(), 1);
    assert_eq!(requests.lock().unwrap().direct, 1);
    playback
        .merge_comments(choice.items()[0].clone(), 0)
        .await
        .unwrap();
    assert_eq!(requests.lock().unwrap().direct, 2);
    assert_eq!(playback.comment_count().await.unwrap(), 4);
    browser.disable(direct).await.unwrap();
    assert_eq!(playback.comment_count().await.unwrap(), 3);
    assert!(
        playback
            .merge_comments(choice.items()[0].clone(), 0)
            .await
            .is_err()
    );
    assert_eq!(requests.lock().unwrap().direct, 2);

    // Reject a late response even if the source itself is still approved.
    let stalled = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", stalled.local_addr().unwrap());
    let delayed = install(&browser, &endpoint, "stalled").await;
    let old = playback.clone();
    let client = browser.clone();
    let in_flight = tokio::spawn(async move {
        client
            .match_comments(vec![delayed], "Episode".into(), old)
            .await
    });
    let mut connection = timeout(Duration::from_secs(3), async {
        let mut socket = stalled.accept().await.unwrap().0;
        let mut head = vec![];
        while !head.ends_with(b"\r\n\r\n") {
            assert!(head.len() < 16384);
            head.push(socket.read_u8().await.unwrap());
        }
        assert!(head.starts_with(b"GET /stalled "));
        socket
    })
    .await
    .unwrap();

    // Leave the browser and origin live so only playback closure can guard both paths.
    assert!(
        playback
            .media()
            .close()
            .await
            .unwrap()
            .first_error
            .is_none()
    );
    timeout(Duration::from_secs(1), async {
        assert!(in_flight.await.unwrap().is_err());
        let mut byte = [0u8; 1];
        match connection.read(&mut byte).await {
            Ok(0) => (),
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => (),
            other => panic!("old comment lookup still owns its connection: {other:?}"),
        }
    })
    .await
    .expect("closing playback must cancel and drain its comment request");
    let before = requests.lock().unwrap().total;
    let auto = browser
        .match_comments(providers, "Episode".into(), playback.clone())
        .await;
    let manual = playback.merge_comments(selected, 0).await;
    browser.close().await;
    let after = requests.lock().unwrap().total;
    stop.cancel();
    server.await.unwrap();
    let report = library.close().await;
    assert!(report.media_drained && report.first_error.is_none());
    assert_eq!(
        (attempts, auto.is_err(), manual.is_err(), after - before),
        (1, true, true, 0),
        "429 attempts, automatic rejection ({auto:?}), manual rejection ({manual:?}), requests after close"
    );
}
