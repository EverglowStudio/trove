#![cfg(target_os = "macos")]
//! Two independent online 4K sessions, plus offline publication and metadata
//! over the same bounded loopback link. Run alongside the paired and BT probes.
use bytes::Bytes;
use http_body_util::Full;
use hyper::{Request, Response, body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use serde_json::json;
use std::{
    collections::BTreeSet,
    convert::Infallible,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt},
    net::TcpListener,
    sync::Mutex,
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval, sleep, sleep_until, timeout},
};
use trove_ffi::*;
use weft_core::CancellationToken;

#[path = "media_contention/coverage.rs"]
mod coverage;
#[path = "media_contention/local.rs"]
mod local;

const BUNDLE: &str = r#"
export function catalog() {
    const items = ["a","b"].map(key=>({key,title:key,stream:"/play/"+key}));
    for (let n=0;n<100;n++) {
        const key="work"+n;
        items.push({key,title:key,work:key,stream:"/download/"+key});
    }
    return {items};
}
export async function lookupMetadata(q,ctx) {
    const data=await ctx.http.getJson("/meta/"+q.key.hints.title);
    return data.items.slice(0,q.max_candidates);
}
"#;

struct Link {
    film: PathBuf,
    import: PathBuf,
    lane: Mutex<[Vec<std::ops::Range<u64>>; 2]>,
    wait: AtomicU64,
    bytes: [AtomicU64; 4],
}

impl Link {
    async fn get(&self, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
        let path = req.uri().path();
        let mut reply = Response::builder().header("connection", "close");
        let (lane, start_byte, body) = if let Some(name) = path.strip_prefix("/meta/") {
            let rows: Vec<_> = (0..100)
                .map(|i| json!({"id":format!("{name}-{i}"),"title":format!("{name} {i}")}))
                .collect();
            let mut body = json!({"items":rows}).to_string().into_bytes();
            body.resize(256 << 10, b' ');
            reply = reply.header("content-type", "application/json");
            (3, 0, body)
        } else {
            let lane = match path {
                "/play/a" => 0,
                "/play/b" => 1,
                s if s.starts_with("/download/") => 2,
                _ => panic!("unknown resource"),
            };
            let mut file = tokio::fs::File::open(if lane == 2 { &self.import } else { &self.film })
                .await
                .unwrap();
            let len = file.metadata().await.unwrap().len();
            let range = req.headers()["range"]
                .to_str()
                .unwrap()
                .strip_prefix("bytes=")
                .unwrap();
            let (a, b) = range.split_once('-').unwrap();
            let (a, b) = (a.parse::<u64>().unwrap(), b.parse::<u64>().unwrap());
            assert!(a <= b && b < len && b - a < 4 << 20);
            file.seek(std::io::SeekFrom::Start(a)).await.unwrap();
            let mut data = vec![0; (b - a + 1) as usize];
            file.read_exact(&mut data).await.unwrap();
            reply = reply
                .status(206)
                .header("content-range", format!("bytes {a}-{b}/{len}"))
                .header("content-type", "video/mp4")
                .header("etag", "\"stable\"");
            // Model a 32 Mbps background origin, independently of the shared link.
            if lane == 2 {
                sleep(Duration::from_secs_f64(data.len() as f64 / 4e6)).await;
            }
            (lane, a, data)
        };
        sleep(Duration::from_millis(2)).await;
        let start = Instant::now();
        let mut players = self.lane.lock().await;
        self.wait
            .fetch_max(start.elapsed().as_micros() as u64, Ordering::Relaxed);
        sleep(Duration::from_secs_f64(body.len() as f64 / 125e6)).await;
        self.bytes[lane].fetch_add(body.len() as u64, Ordering::Relaxed);
        if let Some(requests) = players.get_mut(lane) {
            requests.push(start_byte..start_byte + body.len() as u64);
        }
        Ok(reply
            .header("content-length", body.len())
            .body(Full::new(body.into()))
            .unwrap())
    }

    async fn serve(self: Arc<Self>, listener: TcpListener, stop: CancellationToken) {
        let mut requests = JoinSet::new();
        loop {
            tokio::select! {
                _ = stop.cancelled()=> break,
                Some(done)=requests.join_next()=>done.unwrap(),
                accepted=listener.accept(),if requests.len()<24=>{
                    let stream=accepted.unwrap().0;
                    let link=self.clone();
                    requests.spawn(async move {
                        // Playback may cancel a speculative read at end of stream.
                        let _=http1::Builder::new().keep_alive(false)
                            .serve_connection(TokioIo::new(stream),service_fn(|req|link.get(req))).await;
                    });
                }
            }
        }
        while let Some(r) = requests.join_next().await {
            r.unwrap();
        }
    }
}

struct Client {
    app: Arc<TroveLibrary>,
    browser: Arc<TroveMediaBrowser>,
    plugin: String,
    revision: u64,
}

impl Client {
    async fn open(dir: &Path, base: &str) -> Self {
        let app = TroveLibrary::initialize_local(dir.display().to_string(), "local".into())
            .await
            .unwrap();
        let browser = TroveMediaBrowser::new(app.clone());
        let manifest = json!({"id":"contention","apiVersion":1,"version":"1","entry":"main.js",
            "permissions":{"network":[]},"capabilities":["catalog","lookupMetadata"],"lookupKeys":["title_hints"]});
        let preview = TroveMediaPreview::local(manifest.to_string(), Some(BUNDLE.into())).unwrap();
        let grant = MediaPluginGrant {
            digest: preview.info().digest,
            instance: "local".into(),
            base: base.into(),
            allow_local: true,
            allow_post: false,
            scraper_id: None,
            access: None,
        };
        let plugin = browser
            .install(
                preview,
                grant,
                trove_ffi::MediaTrial::Catalog {
                    title: String::new(),
                },
            )
            .await
            .unwrap();
        browser.browse(plugin.clone(), String::new()).await.unwrap();
        let page = browser.snapshot();
        assert_eq!(page.entries.len(), 102);
        Self {
            app,
            browser,
            plugin,
            revision: page.revision,
        }
    }
    async fn close(self) {
        self.browser.close().await;
        drop(self.browser);
        assert!(self.app.close().await.first_error.is_none());
    }
}

fn p95(samples: &mut [Duration]) -> Duration {
    samples.sort_unstable();
    samples[(samples.len() * 95).div_ceil(100) - 1]
}

async fn play(client: &Client, slot: u32, seconds: u64) -> bool {
    let start = Instant::now();
    let playback = client
        .browser
        .play(client.revision, slot, "viewer".into())
        .await
        .unwrap();
    let session = playback.media();
    let renderer = session.present_native(3840, 2160, 1., 2).await.unwrap();
    renderer.set_audio(true, 0.).await.unwrap();
    let generation = session.command(MediaCommand::Play).unwrap().generation;
    let mut ticks = interval(Duration::from_secs_f64(1. / 60.));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut first = None;
    let mut audio = None;
    let mut drift = Vec::new();
    let mut pictures = 0;
    let mut progress = 60;
    let last = loop {
        ticks.tick().await;
        renderer.draw(3840, 2160, 1., 1. / 60., 1.).unwrap();
        let state = session.snapshot();
        assert!(state.error.is_none(), "player {slot}: {:?}", state.error);
        let frame = renderer.observations();
        assert!(
            start.elapsed() < Duration::from_secs(seconds + 15),
            "player {slot}: {frame:?}"
        );
        if frame.generation != generation {
            continue;
        }
        if frame.audio_read > 0 {
            audio.get_or_insert(start.elapsed());
        }
        if frame.timing.pictures > pictures {
            pictures = frame.timing.pictures;
            first.get_or_insert(start.elapsed());
            if let Some(delta) = frame.timing.drift {
                drift.push(delta);
            }
        }
        if start.elapsed().as_secs() >= progress {
            println!(
                "player={slot} elapsed_s={progress} pictures={pictures} stalls={}",
                frame.timing.stalls
            );
            progress += 60;
        }
        if frame.timing.ended {
            break frame.timing;
        }
    };
    let close = Instant::now();
    assert_eq!(
        timeout(Duration::from_secs(5), renderer.close())
            .await
            .unwrap()
            .unwrap(),
        MediaCloseResult::default()
    );
    let close = close.elapsed();
    let budget = session.snapshot().budget;
    assert_eq!(
        (
            budget.resources,
            budget.in_flight,
            budget.compressed_bytes,
            budget.decoded_bytes
        ),
        (0, 0, 0, 0)
    );
    let (first, audio) = (first.unwrap(), audio.unwrap());
    let expected = seconds * 60;
    let av = p95(&mut drift);
    println!(
        "player={slot} frames={pictures}/{expected} av_p95_us={} first_us={} audio_us={} stalls={} starved={} close_us={} pairs={}",
        av.as_micros(),
        first.as_micros(),
        audio.as_micros(),
        last.stalls,
        last.starved,
        close.as_micros(),
        drift.len()
    );
    pictures <= expected
        && (expected - pictures) * 100 < expected
        && av <= Duration::from_millis(80)
        && first <= Duration::from_millis(1500)
        && audio <= first + Duration::from_millis(300)
        && last.stalls == 0
        && last.starved == 0
        && close <= Duration::from_secs(2)
}

async fn background(client: &Client, seconds: u64, len: u64) -> bool {
    let count: u32 = if seconds == 12 { 2 } else { 100 };
    let interval = Duration::from_secs(seconds) / count;
    let start = Instant::now();
    let mut waits = Vec::new();
    let mut searches = Vec::new();
    let mut ids = BTreeSet::new();
    for i in 0..count {
        let due = start + interval * i;
        sleep_until(due).await;
        let wait = due.elapsed();
        waits.push(wait);
        let name = format!("work{i}");
        let episode = client
            .browser
            .play(client.revision, i + 2, "import".into())
            .await
            .unwrap();
        let begin = Instant::now();
        let job = episode.download_offline(format!("{name}.mp4")).unwrap();
        let (target, elapsed) = tokio::join!(job.wait(), async {
            let rows = client
                .browser
                .lookup(client.plugin.clone(), name.as_str().into())
                .await
                .unwrap();
            let elapsed = begin.elapsed();
            assert_eq!(rows.len(), 8);
            assert_eq!(rows[0].title(), format!("{name} 0"));
            elapsed
        });
        let file = target.unwrap();
        assert!(ids.insert(episode.clip_id()));
        assert_eq!(episode.media().snapshot().source.size, len);
        assert_eq!(
            episode.media().close().await.unwrap(),
            MediaCloseResult::default()
        );
        let library = trove_core::library::Library::local(
            client.app.native_host().unwrap().files().owner(),
            "local",
        );
        let stored = library
            .media()
            .clip_files(&episode.clip_id())
            .await
            .unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].item_id, file.item_id);
        assert_eq!(stored[0].file.size, len);
        assert!(stored[0].local_ready);
        searches.push(elapsed);
        println!(
            "import={i} wait_us={} metadata_us={} finished_ms={}",
            wait.as_micros(),
            elapsed.as_micros(),
            start.elapsed().as_millis()
        );
    }
    let p = p95(&mut searches);
    println!(
        "downloads={count} max_wait_us={} metadata_p95_us={}",
        waits.iter().max().unwrap().as_micros(),
        p.as_micros()
    );
    p <= Duration::from_millis(100)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Metal, WEFT_UHD_MOVIE, TROVE_CONTENTION_IMPORT and TROVE_CONTENTION_SECONDS"]
async fn two_online_players_during_download_and_lookup() {
    let (seconds, count) = match std::env::var("TROVE_CONTENTION_SECONDS").unwrap().as_str() {
        "12" => (12, 2),
        "1800" => (1800, 100),
        _ => panic!("expected 12 or 1800 seconds"),
    };
    let film = PathBuf::from(std::env::var_os("WEFT_UHD_MOVIE").unwrap());
    let import = PathBuf::from(std::env::var_os("TROVE_CONTENTION_IMPORT").unwrap());
    let size = std::fs::metadata(&film).unwrap().len();
    let len = std::fs::metadata(&import).unwrap().len();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let link = Arc::new(Link {
        film,
        import,
        lane: Mutex::default(),
        wait: Default::default(),
        bytes: Default::default(),
    });
    let dir = tempfile::tempdir().unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(link.clone().serve(listener, stop.clone()));
    let a = Client::open(&dir.path().join("viewer-a"), &base).await;
    let b = Client::open(&dir.path().join("viewer-b"), &base).await;
    let worker = Client::open(&dir.path().join("scheduler"), &base).await;
    let result = timeout(Duration::from_secs(seconds + 60), async {
        tokio::join!(
            Box::pin(play(&a, 0, seconds)),
            Box::pin(play(&b, 1, seconds)),
            Box::pin(background(&worker, seconds, len))
        )
    })
    .await
    .unwrap();
    let close = Instant::now();
    tokio::join!(a.close(), b.close(), worker.close());
    assert!(close.elapsed() <= Duration::from_secs(5));
    stop.cancel();
    server.await.unwrap();
    let sent = link.bytes.each_ref().map(|v| v.load(Ordering::Relaxed));
    println!(
        "link seconds={seconds} sent={sent:?} wait_max_us={} close_ms={}",
        link.wait.load(Ordering::Relaxed),
        close.elapsed().as_millis()
    );
    coverage::verify(&link.film, size, &sent, &mut *link.lane.lock().await);
    assert!(sent[2] >= count * len && sent[3] >= count * (256 << 10));
    assert_eq!(result, (true, true, true));
}
