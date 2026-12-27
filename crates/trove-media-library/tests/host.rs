use serde_json::json;
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::Notify,
};
use trove_core::library::{
    Library,
    media::{MediaMetadata, MetadataPriority, PlaybackStart},
};
use trove_media_library::{timeline::Timeline, *};
use weft_core::service::Owner;
use weft_media::{MediaError, WorkPriority};

const META: &str = r#"export async function lookupMetadata(query,ctx) {
    const response=await ctx.http.getJson("/search",{query:{q:query.key.hints.title}});
    return response.items.map(r=>({id:r.id,title:r.name,authors:[
        {external_id:"fixture-1",display_name:"Lee",role:"actor"},
        {external_id:"fixture-1",display_name:"Lee",role:"director"}
    ]}));
}"#;
const CATALOG: &str = r#"export async function catalog(query,ctx) {
    const response=await ctx.http.getJson("/catalog");
    return {items:response.items.map(r=>({key:r.id,work:"show",title:r.name}))};
}
export function resolveStream({key}) { return {url:"/"+key+".mp4"}; }"#;

fn script_manifest(id: &str) -> String {
    let mut m = json!({"id":id,"version":"1","apiVersion":1,"entry":"main.js",
        "permissions":{"network":[]},"capabilities":["catalog","resolveStream"]});
    if id == "meta" {
        m["capabilities"] = json!(["lookupMetadata"]);
        m["lookupKeys"] = json!(["title_hints"]);
    }
    m.to_string()
}

fn template(base: &str, meta: bool) -> String {
    let mut doc = json!({"id":"series","version":"1","type":"http-json","base":base,"rows":"/items",
            "map":{"key":"/id","title":"/name"}});
    if meta {
        doc["lookup"] = json!("/search?q={title}");
        doc["id"] = json!("meta2");
    } else {
        doc["list"] = json!("/catalog");
        doc["map"]["stream"] = json!("/file");
        doc["map"]["work"] = json!("/work");
        doc["map"]["danmaku"] = json!("/comments");
        doc["map"]["subtitle"] = json!("/subs");
    }
    doc.to_string()
}

fn key() -> MetadataLookupKey {
    serde_json::from_value(json!({"kind":"title_hints","hints":{"title":"A&B"}})).unwrap()
}

#[derive(Clone, Copy)]
enum Fault {
    Disconnect,
    Stall,
    Progress,
    Status(u16),
    WrongRange,
}

#[derive(Default)]
struct Counters {
    replaced: AtomicBool,
    contacted: AtomicUsize,
    block: Notify,
    fault: std::sync::Mutex<Option<(Fault, tokio::time::Instant)>>,
    reads: AtomicUsize,
    unpinned: AtomicBool,
}

struct Server {
    base: String,
    metrics: Arc<Counters>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort()
    }
}

impl Server {
    fn approve(&self, p: Package) -> Arc<Source> {
        let digest = p.preview().digest.clone();
        p.approve(Approval {
            digest,
            instance: "home".into(),
            base: self.base.clone(),
            allow_local: true,
            allow_post: false,
            scraper_id: None,
        })
        .unwrap()
    }

    fn script(&self, id: &str, script: &str) -> Arc<Source> {
        self.approve(Package::parse(&script_manifest(id), Some(script)).unwrap())
    }

    async fn start(data: [Vec<u8>; 2]) -> Self {
        let data = Arc::new(data);
        let metrics = Arc::new(Counters::default());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let config = template(&base, false);
        let package = Package::parse(&config, None).unwrap();
        let meta = Package::parse(&script_manifest("meta"), Some(META)).unwrap();
        let index = json!([{"id":"series","digest":package.preview().digest,"manifest":"/config"},
            {"id":"meta","digest":meta.preview().digest,"manifest":"/meta/manifest.json"}])
        .to_string();
        let counters = metrics.clone();
        let task = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let (data, counters, config, index) = (
                    data.clone(),
                    counters.clone(),
                    config.clone(),
                    index.clone(),
                );
                tokio::spawn(async move {
                    let mut raw = vec![];
                    while !raw.ends_with(b"\r\n\r\n") && raw.len() < 16384 {
                        let Ok(byte) = stream.read_u8().await else {
                            return;
                        };
                        raw.push(byte);
                    }
                    let request = String::from_utf8(raw).unwrap().to_ascii_lowercase();
                    let path = request.split_ascii_whitespace().nth(1).unwrap();
                    counters.contacted.fetch_add(1, Ordering::SeqCst);
                    let mut code = "200 OK";
                    let mut extra = String::new();
                    let bytes = match path {
                        "/index" => index.into_bytes(),
                        "/config" => config.into_bytes(),
                        "/meta/manifest.json" => script_manifest("meta").into_bytes(),
                        "/meta/main.js" => META.as_bytes().to_vec(),
                        "/e1.xml" | "/e2.xml" | "/e1.srt" | "/e2.srt" => {
                            let fixtures = PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap());
                            std::fs::read(fixtures.join(&path[1..])).unwrap()
                        }
                        "/catalog" | "/catalog?q=a%26b&page=" | "/catalog?page=&q=a%26b"
                        | "/search?q=a%26b" => json!({"items":[
                            {"id":"e1","name":"First","work":"show","file":"e1.mp4","comments":"e1.xml","subs":"e1.srt"},
                            {"id":"e2","name":"Next","work":"show","file":"e2.mp4","comments":"e2.xml","subs":"e2.srt"}]})
                        .to_string()
                        .into_bytes(),
                        "/wait" => {
                            counters.block.notify_one();
                            let _ = stream.read_u8().await;
                            return;
                        }
                        "/e1.mp4" | "/e2.mp4" => {
                            let bytes = &data[usize::from(path == "/e2.mp4")];
                            let range = request
                                .lines()
                                .find_map(|s| s.strip_prefix("range: bytes="))
                                .unwrap();
                            let (start, end) = range.split_once('-').unwrap();
                            let (start, end) = (
                                start.parse::<usize>().unwrap(),
                                end.parse::<usize>().unwrap(),
                            );
                            if start != end {
                                counters.reads.fetch_add(1, Ordering::SeqCst);
                                if !request.contains("if-match: \"one\"") {
                                    counters.unpinned.store(true, Ordering::SeqCst);
                                }
                                let fault = *counters.fault.lock().unwrap();
                                if let Some((fault, until)) = fault
                                    && tokio::time::Instant::now() < until
                                {
                                    let head = match fault {
                                        Fault::Status(code) => format!(
                                            "HTTP/1.1 {code} Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                        ),
                                        _ => {
                                            let first = start + usize::from(matches!(fault, Fault::WrongRange));
                                            format!(
                                                "HTTP/1.1 206 Partial Content\r\nETag: \"one\"\r\nContent-Range: bytes {first}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                                bytes.len(), end - start + 1
                                            )
                                        }
                                    };
                                    let _ = stream.write_all(head.as_bytes()).await;
                                    if matches!(fault, Fault::Progress) {
                                        for chunk in bytes[start..=end].chunks(1024) {
                                            tokio::time::sleep(Duration::from_millis(750)).await;
                                            if stream.write_all(chunk).await.is_err() {
                                                break;
                                            }
                                        }
                                        return;
                                    }
                                    if !matches!(fault, Fault::Status(_)) {
                                        let _ = stream.write_all(b"X").await;
                                    }
                                    counters.block.notify_one();
                                    if matches!(fault, Fault::Stall | Fault::WrongRange) {
                                        let _ = stream.read_u8().await;
                                    }
                                    return;
                                }
                            }
                            if counters.replaced.load(Ordering::SeqCst)
                                && request.contains("if-match: \"one\"")
                            {
                                code = "412 Precondition Failed";
                                vec![]
                            } else {
                                code = "206 Partial Content";
                                extra = format!(
                                    "ETag: \"one\"\r\nContent-Range: bytes {start}-{end}/{}\r\n",
                                    bytes.len()
                                );
                                bytes[start..=end].to_vec()
                            }
                        }
                        _ => {
                            code = "404 Not Found";
                            vec![]
                        }
                    };
                    let head = format!(
                        "HTTP/1.1 {code}\r\nConnection: close\r\n{extra}Content-Length: {}\r\n\r\n",
                        bytes.len()
                    );
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(&bytes).await;
                });
            }
        });
        Self {
            base,
            metrics,
            task,
        }
    }
}

async fn content(opened: &Opened) -> weft_media::MediaResult<Vec<u8>> {
    let session = &opened.session;
    let state = session.snapshot();
    let mut output = vec![];
    while output.len() < state.source.size as usize {
        let offset = output.len();
        let len = (state.source.size as usize - offset).min(256 << 10);
        let chunk = session
            .read_at(state.generation, offset as u64, len, WorkPriority::Visible)?
            .wait()
            .await?;
        output.extend_from_slice(chunk.bytes()?);
    }
    Ok(output)
}

async fn interrupted(fault: Fault) -> (Server, Arc<Source>, Opened, tokio::time::Instant) {
    let server = Server::start([vec![7; 4096], vec![]]).await;
    let source = server.script("js", CATALOG);
    let item = source.catalog("", None).await.unwrap().items.remove(0);
    let opened = item.open().await.unwrap();
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    *server.metrics.fault.lock().unwrap() = Some((fault, until));
    (server, source, opened, until)
}

async fn recovers(fault: Fault) {
    let (server, _source, opened, until) = interrupted(fault).await;
    let bytes = tokio::time::timeout_at(until + Duration::from_secs(5), content(&opened))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bytes, vec![7; 4096]);
    assert!(tokio::time::Instant::now() >= until);
    assert!((2..=15).contains(&server.metrics.reads.load(Ordering::SeqCst)));
    assert!(!server.metrics.unpinned.load(Ordering::SeqCst));
    opened.session.close().await.unwrap();
}

#[tokio::test]
async fn recovery_disconnect_10s() {
    recovers(Fault::Disconnect).await;
}

#[tokio::test]
async fn recovery_stall_10s() {
    recovers(Fault::Stall).await;
}

#[tokio::test]
async fn recovery_allows_progress() {
    let (server, _source, opened, _) = interrupted(Fault::Progress).await;
    assert_eq!(content(&opened).await.unwrap(), vec![7; 4096]);
    assert_eq!(server.metrics.reads.load(Ordering::SeqCst), 1);
    opened.session.close().await.unwrap();
}

#[tokio::test]
async fn recovery_rejects_replacement() {
    let (server, _source, opened, _) = interrupted(Fault::Status(503)).await;
    let replace = async {
        server.metrics.block.notified().await;
        server.metrics.replaced.store(true, Ordering::SeqCst);
        *server.metrics.fault.lock().unwrap() = None;
    };
    let (result, ()) = tokio::join!(content(&opened), replace);
    assert_eq!(result.unwrap_err(), MediaError::SourceChanged);
    assert_eq!(server.metrics.reads.load(Ordering::SeqCst), 2);
    opened.session.close().await.unwrap();
}

#[tokio::test]
async fn recovery_drains() {
    for (action, fault) in [
        ("cancel", Fault::Stall),
        ("close", Fault::Stall),
        ("disable", Fault::Stall),
        ("cancel", Fault::Status(504)),
    ] {
        let (server, source, opened, _) = interrupted(fault).await;
        let session = &opened.session;
        let task = session
            .read_at(
                session.snapshot().generation,
                0,
                4096,
                WorkPriority::Visible,
            )
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), server.metrics.block.notified())
            .await
            .unwrap();
        if matches!(fault, Fault::Status(_)) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            match action {
                "cancel" => task.cancel(),
                "close" => {
                    session.close().await.unwrap();
                }
                _ => source.disable().await,
            }
            assert!(task.wait().await.is_err());
            session.close().await.unwrap();
        })
        .await
        .unwrap();
        let budget = session.snapshot().budget;
        assert_eq!((budget.in_flight, budget.compressed_bytes), (0, 0));
        assert_eq!(server.metrics.reads.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn recovery_terminal_errors() {
    for (fault, error) in [
        (Fault::WrongRange, MediaError::Integrity),
        (Fault::Status(200), MediaError::Integrity),
        (Fault::Status(416), MediaError::SourceChanged),
        (Fault::Status(403), MediaError::Io),
        (Fault::Status(429), MediaError::Io),
    ] {
        let (server, _source, opened, _) = interrupted(fault).await;
        assert_eq!(content(&opened).await.unwrap_err(), error);
        assert_eq!(server.metrics.reads.load(Ordering::SeqCst), 1);
        opened.session.close().await.unwrap();
    }
}

#[tokio::test]
async fn authoring_examples_use_stable_identifiers_across_all_combinations() {
    let server = Server::start([b"alpha".to_vec(), b"beta".to_vec()]).await;
    let install = |manifest: &str, script: Option<&str>| {
        let text = manifest.replace("https://media.example.org/", &server.base);
        server.approve(Package::parse(&text, script).unwrap())
    };
    let sources = [
        install(include_str!("../examples/series/manifest.json"), None),
        install(
            include_str!("../examples/script/manifest.json"),
            Some(include_str!("../examples/script/main.js")),
        ),
    ];
    let scrapers = [
        install(include_str!("../examples/metadata/manifest.json"), None),
        install(
            include_str!("../examples/scraper/manifest.json"),
            Some(include_str!("../examples/scraper/main.js")),
        ),
    ];
    for source in sources {
        for scraper in &scrapers {
            let rows = source.catalog("A&B", None).await.unwrap();
            let matches = scraper.lookup(key()).await.unwrap();
            assert_eq!(rows.items[1].key, matches[1].id);
            assert_eq!(matches[1].title, "Next");
            let playback = rows.items[1].open().await.unwrap();
            assert_eq!(content(&playback).await.unwrap(), b"beta");
            assert!(
                playback
                    .session
                    .close()
                    .await
                    .unwrap()
                    .first_error
                    .is_none()
            );
        }
        source.disable().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repository_trials_and_cross_product() {
    let server = Server::start([b"alpha".to_vec(), b"beta".to_vec()]).await;
    let repo = Repository::new(&format!("{}/index", server.base), true).unwrap();
    let mut entries = repo.index().await.unwrap();
    let config = server.approve(repo.inspect(Some(&entries[0])).await.unwrap());
    entries[0].digest = "0".repeat(64);
    assert!(matches!(
        repo.inspect(Some(&entries[0])).await,
        Err(Error::Denied)
    ));
    let direct = Repository::new(&format!("{}/meta/manifest.json", server.base), true).unwrap();
    let js = server.approve(direct.inspect(None).await.unwrap());
    assert_eq!(server.metrics.contacted.load(Ordering::SeqCst), 5);
    let scrapers = [
        js,
        server.approve(Package::parse(&template(&server.base, true), None).unwrap()),
    ];
    for src in [config, server.script("js", CATALOG)] {
        for scraper in &scrapers {
            let page = src.catalog("", None).await.unwrap();
            let matches = scraper.lookup(key()).await.unwrap();
            assert_eq!(matches.len(), 2);
            let opened = page.items[1].open().await.unwrap();
            assert_eq!(opened.source.work, "show");
            assert_eq!(opened.source.episode, matches[1].id);
            assert_eq!(content(&opened).await.unwrap(), b"beta");
            assert!(opened.session.close().await.unwrap().first_error.is_none());
        }
    }
}

#[tokio::test]
async fn reject_cross_origin_cancel_pending_and_invalidate_stale_handles() {
    let server = Server::start([vec![1; 20], vec![2; 10]]).await;
    let slot = Slot::default();
    let source = server.script("js", CATALOG);
    slot.install(source.clone(), Trial::Catalog).await.unwrap();
    let item = source.catalog("", None).await.unwrap().items.remove(0);
    let before = server.metrics.contacted.load(Ordering::SeqCst);
    let bad = server.script(
        "js",
        r#"export async function catalog(q,c){
        return await c.http.getJson("https://other.invalid/data");
    }"#,
    );
    assert!(slot.install(bad.clone(), Trial::Catalog).await.is_err());
    assert!(!bad.is_active());
    assert!(Arc::ptr_eq(&source, &slot.current().await.unwrap()));
    assert_eq!(server.metrics.contacted.load(Ordering::SeqCst), before);
    let stream = item.open().await.unwrap();
    server.metrics.replaced.store(true, Ordering::SeqCst);
    assert_eq!(
        content(&stream).await.unwrap_err(),
        MediaError::SourceChanged
    );
    let next = server.script("js", CATALOG);
    slot.install(next.clone(), Trial::Catalog).await.unwrap();
    assert!(matches!(item.open().await, Err(Error::Disabled)));
    let pending = server.script(
        "wait",
        r#"export async function catalog(q,c){
        return await c.http.getJson("/wait");
    }"#,
    );
    let reader = pending.clone();
    let read = tokio::spawn(async move { reader.catalog("", None).await });
    tokio::time::timeout(Duration::from_secs(3), server.metrics.block.notified())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), pending.disable())
        .await
        .unwrap();
    assert!(matches!(read.await.unwrap(), Err(Error::Disabled)));
    assert!(next.is_active());
    slot.disable().await;
    assert!(!next.is_active());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TROVE_MEDIA_FIXTURES from tools/media_fixtures.py"]
async fn two_episodes_to_item_graph() {
    let root = PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap());
    let bytes = ["e1", "e2"].map(|id| std::fs::read(root.join(format!("{id}.mp4"))).unwrap());
    let server = Server::start(bytes.clone()).await;
    let repo = Repository::new(&format!("{}/index", server.base), true).unwrap();
    let entries = repo.index().await.unwrap();
    let source = server.approve(repo.inspect(Some(&entries[0])).await.unwrap());
    let scraper = server.approve(repo.inspect(Some(&entries[1])).await.unwrap());
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", dir.path().join("test.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::local(owner.clone(), "personal");
    let page = source.catalog("", None).await.unwrap();
    let mut clips = vec![];
    for (idx, entry) in page.items.iter().enumerate() {
        let opened = entry.open().await.unwrap();
        let binding = opened.register(&library, &entry.title).await.unwrap();
        assert_eq!(content(&opened).await.unwrap(), bytes[idx]);
        let text = entry.subtitle().await.unwrap().unwrap();
        assert_eq!(
            text,
            std::fs::read_to_string(root.join(format!("{}.srt", entry.key))).unwrap()
        );
        let track = entry.sidecar(&binding.clip_id).await.unwrap().unwrap();
        let mut timeline = Timeline::new(&binding.clip_id).unwrap();
        timeline.set_track(track, 0).unwrap();
        let offline = Timeline::from_json(&binding.clip_id, &timeline.to_json().unwrap()).unwrap();
        let cues = offline.range(&binding.clip_id, 0, 12_000_000).unwrap();
        assert_eq!(cues.len(), 4);
        assert!(
            cues.iter()
                .all(|c| c.text.starts_with(&format!("第{}集", idx + 1)))
        );
        let media = library.media();
        let session = media
            .start(&binding.clip_id, "phone", PlaybackStart::Resume)
            .await
            .unwrap();
        let position = 4200 + idx as u64;
        assert!(media.save(&session, 1, position, false).await.unwrap());
        let row = scraper.lookup(key()).await.unwrap().remove(idx);
        media
            .apply_metadata(
                &binding.work_id,
                &[MediaMetadata {
                    provider: scraper.id().into(),
                    revision: "one".into(),
                    title: Some(row.title.clone()),
                    summary: None,
                }],
                &MetadataPriority {
                    title: vec![scraper.id().into()],
                    summary: vec![],
                },
            )
            .await
            .unwrap();
        assert_eq!(
            opened.register(&library, &row.title).await.unwrap(),
            binding
        );
        assert_eq!(
            media.resume(&binding.clip_id).await.unwrap()[0].position_ms,
            position
        );
        assert!(opened.session.close().await.unwrap().first_error.is_none());
        println!(
            "{} checked {} bytes and {} cues, resumed at {}ms",
            entry.key,
            bytes[idx].len(),
            cues.len(),
            position
        );
        clips.push(binding);
    }
    assert_eq!(clips[0].work_id, clips[1].work_id);
    assert_ne!(clips[0].clip_id, clips[1].clip_id);
    let tv = library
        .media()
        .start(&clips[0].clip_id, "tv", PlaybackStart::Resume)
        .await
        .unwrap();
    assert_eq!(tv.position_ms, 4200);
    let replacement = server.approve(Package::parse(&template(&server.base, true), None).unwrap());
    let candidate = replacement.lookup(key()).await.unwrap().remove(0);
    let media = library.media();
    media
        .apply_metadata(
            &clips[0].work_id,
            &[MediaMetadata {
                provider: replacement.id().into(),
                revision: "two".into(),
                title: Some(candidate.title),
                summary: None,
            }],
            &MetadataPriority {
                title: vec![replacement.id().into(), scraper.id().into()],
                summary: vec![],
            },
        )
        .await
        .unwrap();
    let reopened = page.items[0].open().await.unwrap();
    let binding = reopened
        .register(&library, &page.items[0].title)
        .await
        .unwrap();
    assert_eq!(binding, clips[0]);
    assert_eq!(
        media
            .start(&binding.clip_id, "laptop", PlaybackStart::Resume)
            .await
            .unwrap()
            .position_ms,
        4200
    );
    assert!(
        reopened
            .session
            .close()
            .await
            .unwrap()
            .first_error
            .is_none()
    );
    scraper.disable().await;
    replacement.disable().await;
    source.disable().await;
}

#[path = "host/sidecar_limit.rs"]
mod sidecar_limit;
