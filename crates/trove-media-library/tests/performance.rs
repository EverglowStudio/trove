//! cargo test -p trove-media-library --test performance -- --ignored --nocapture
//! The installation clock starts after inert preview and includes the trial,
//! cache publication and SQLite receipt. Each trial has a fresh install root.
//! Lookup timing includes the entire loopback request and Rust validation.
use serde_json::json;
use std::time::{Duration, Instant};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use trove_media_library::{
    Approval, MetadataLookupKey, Package, Source, Trial, installation::Installations,
};

const PILOTS: usize = 5;
const SAMPLES: usize = 100;
const PACKAGE_BYTES: usize = 1 << 20;
const RESPONSE_BYTES: usize = 256 << 10;
const SCRIPT: &str = r#"export async function lookupMetadata(q, ctx) {
    const response = await ctx.http.getJson("/search", {query:{q:q.key.hints.title}});
    return response.items.slice(0, q.max_candidates).map(row => ({id:row.id, title:row.name}));
}
// "#;

fn fixture() -> String {
    let rows: Vec<_> = (0..100)
        .map(|i| json!({"id":i.to_string(),"name":format!("作品 {i}")}))
        .collect();
    let mut body = json!({"items":rows, "padding":""});
    body["padding"] = "x".repeat(RESPONSE_BYTES - body.to_string().len()).into();
    let body = body.to_string();
    assert_eq!(body.len(), RESPONSE_BYTES);
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

fn key() -> MetadataLookupKey {
    serde_json::from_value(json!({"kind":"title_hints","hints":{"title":"sample"}})).unwrap()
}

fn approval(package: &Package, base: &str) -> Approval {
    Approval {
        digest: package.preview().digest.clone(),
        instance: "local".into(),
        base: base.into(),
        allow_local: true,
        allow_post: false,
        scraper_id: None,
    }
}

async fn measure_lookup(source: &Source) -> Duration {
    let key = key();
    let start = Instant::now();
    let rows = source.lookup(key).await.unwrap();
    let elapsed = start.elapsed();
    assert_eq!(rows.len(), 8);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row.id, i.to_string());
        assert_eq!(row.title, format!("作品 {i}"));
    }
    elapsed
}

fn gate(name: &str, mut samples: Vec<Duration>, limit_ms: u64) -> bool {
    assert_eq!(samples.len(), SAMPLES);
    samples.sort_unstable();
    let rank = |p: usize| samples[(SAMPLES * p).div_ceil(100) - 1];
    let ok = rank(95) <= Duration::from_millis(limit_ms);
    println!(
        "{name} n={SAMPLES} p50_us={} p95_us={} max_us={} limit_ms={limit_ms} passed={ok}",
        rank(50).as_micros(),
        rank(95).as_micros(),
        rank(100).as_micros()
    );
    ok
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "local installation and metadata latency gate"]
async fn installation_and_lookup() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let body = fixture();
    let server = tokio::spawn(async move {
        for _ in 0..3 * (PILOTS + SAMPLES) {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut raw = Vec::new();
            while !raw.ends_with(b"\r\n\r\n") {
                assert!(raw.len() < 16384);
                raw.push(stream.read_u8().await.unwrap());
            }
            assert!(raw.starts_with(b"GET /search?q=sample HTTP/1.1\r\n"));
            stream.write_all(body.as_bytes()).await.unwrap();
        }
    });
    let doc = json!({"id":"template","version":"1","type":"http-json","base":base,
        "lookup":"/search?q={title}","rows":"/items","map":{"key":"/id","title":"/name"}});
    let config = Package::parse(&doc.to_string(), None).unwrap();
    let grant = approval(&config, &base);
    let config = config.approve(grant).unwrap();
    let mut installs = Vec::new();
    let mut scripts = Vec::new();
    let mut templates = Vec::new();
    for i in 0..PILOTS + SAMPLES {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let store = Installations::open(root.join("state"), root.join("cache"))
            .await
            .unwrap();
        let manifest = json!({"id":"script","version":i.to_string(),"apiVersion":1,
            "entry":"main.js","permissions":{"network":[]},"capabilities":["lookupMetadata"],
            "lookupKeys":["title_hints"]})
        .to_string();
        // The archive starts with the eight-byte manifest length.
        let module = format!(
            "{SCRIPT}{}",
            "x".repeat(PACKAGE_BYTES - 8 - manifest.len() - SCRIPT.len())
        );
        let package = Package::parse(&manifest, Some(&module)).unwrap();
        let grant = approval(&package, &base);
        let trial = Trial::Metadata(Box::new(key()));
        let start = Instant::now();
        let installed = store.install(package, grant, None, trial).await.unwrap();
        let elapsed = start.elapsed();
        let js = measure_lookup(&installed.source).await;
        let template = measure_lookup(&config).await;
        println!(
            "{}",
            json!({"sample":i+1,"pilot":i<PILOTS,"install_us":elapsed.as_micros(),
                "js_us":js.as_micros(),"config_us":template.as_micros()})
        );
        if i >= PILOTS {
            installs.push(elapsed);
            scripts.push(js);
            templates.push(template);
        }
        store.disable(&installed.key).await.unwrap();
        assert!(!installed.source.is_active());
    }
    config.disable().await;
    tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
    let passed = gate("install_1mib", installs, 1000)
        & gate("js_256kib", scripts, 100)
        & gate("config_256kib", templates, 100);
    assert!(passed);
}
