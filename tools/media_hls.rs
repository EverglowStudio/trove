// Installed alongside host.rs in the isolated decoder integration snapshot.
include!("host.rs");

use std::{collections::BTreeMap, path::Path, process::Command};
use tokio::io::{AsyncBufReadExt, BufReader};

struct Object {
    etag: String,
    data: Vec<u8>,
}

struct Samples {
    objects: BTreeMap<String, Object>,
    luma: BTreeMap<String, [u64; 2]>,
}

fn reference(input: &Path, seconds: &str) -> u64 {
    let frame = Command::new("ffmpeg")
        .args([
            "-nostdin", "-v", "error", "-threads", "1", "-ss", seconds, "-i",
        ])
        .arg(input)
        .args([
            "-an",
            "-frames:v",
            "1",
            "-vf",
            "extractplanes=y",
            "-threads",
            "1",
            "-f",
            "rawvideo",
            "-",
        ])
        .output()
        .unwrap();
    assert!(frame.status.success());
    assert_eq!(frame.stdout.len(), 640 * 360);
    frame.stdout.into_iter().map(u64::from).sum()
}

fn samples(kinds: &[&str]) -> Samples {
    let root = PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap())
        .canonicalize()
        .unwrap();
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let mut objects = BTreeMap::new();
    let mut luma = BTreeMap::new();
    let version = Command::new("ffmpeg").arg("-version").output().unwrap();
    assert!(version.status.success());
    println!(
        "{}",
        String::from_utf8(version.stdout)
            .unwrap()
            .lines()
            .next()
            .unwrap()
    );
    for id in ["e1", "e2"] {
        let input = root.join(format!("{id}.mp4"));
        luma.insert(id.to_owned(), ["0", "6"].map(|at| reference(&input, at)));
        for &kind in kinds {
            let ext = if kind == "mpegts" { "ts" } else { "m4s" };
            let dir = temp.path().join(format!("{id}-{kind}"));
            std::fs::create_dir(&dir).unwrap();
            let status = Command::new("ffmpeg")
                .current_dir(&dir)
                .args(["-nostdin", "-v", "error", "-n", "-i"])
                .arg(&input)
                .args([
                    "-map",
                    "0:v:0",
                    "-map",
                    "0:a:0",
                    "-c",
                    "copy",
                    "-f",
                    "hls",
                    "-hls_time",
                    "2",
                    "-hls_playlist_type",
                    "vod",
                    "-hls_segment_type",
                    kind,
                    "-hls_segment_filename",
                ])
                .arg(format!("part%02d.{ext}"))
                .arg("index.m3u8")
                .status()
                .unwrap();
            assert!(status.success());
            let mut segments = 0;
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                let name = path.file_name().unwrap().to_str().unwrap();
                segments += usize::from(name.ends_with(ext));
                let data = std::fs::read(&path).unwrap();
                let etag = format!("\"{}\"", blake3::hash(&data));
                assert!(
                    objects
                        .insert(format!("/{kind}/{id}/{name}"), Object { etag, data })
                        .is_none()
                );
            }
            assert_eq!(segments, 6);
            assert_eq!(
                objects.contains_key(&format!("/{kind}/{id}/init.mp4")),
                kind == "fmp4"
            );
        }
    }
    Samples { objects, luma }
}

async fn serve(objects: BTreeMap<String, Object>) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let metrics = Arc::new(Counters::default());
    let counters = metrics.clone();
    let mut items = vec![];
    for kind in ["mpegts", "fmp4"] {
        for id in ["e1", "e2"] {
            if !objects.contains_key(&format!("/{kind}/{id}/index.m3u8")) {
                continue;
            }
            items.push(json!({"id":format!("{kind}-{id}"),"name":id,"work":"show",
                "file":format!("/{kind}/{id}/index.m3u8"),
                "comments":format!("/{id}.xml"),"subs":format!("/{id}.srt")}));
        }
    }
    let catalog = json!({"items":items}).to_string();
    let task = tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut request = String::new();
            while !request.ends_with("\r\n\r\n") && request.len() < 16384 {
                if socket.read_line(&mut request).await.unwrap() == 0 {
                    break;
                }
            }
            if request.is_empty() {
                continue;
            }
            let path = request.split_ascii_whitespace().nth(1).unwrap();
            let mut extra = String::new();
            let (status, body) = if path == "/catalog" {
                ("200 OK", catalog.as_bytes())
            } else {
                let object = objects.get(path).expect("only generated HLS objects");
                let header = |key: &str| {
                    request
                        .lines()
                        .filter_map(|s| s.split_once(':'))
                        .find(|(k, _)| k.eq_ignore_ascii_case(key))
                        .map(|(_, v)| v.trim())
                };
                assert_eq!(header("Accept-Encoding"), Some("identity"));
                let range = header("Range").unwrap().strip_prefix("bytes=").unwrap();
                let (start, end) = range.split_once('-').unwrap();
                let (start, end) = (
                    start.parse::<usize>().unwrap(),
                    end.parse::<usize>().unwrap(),
                );
                let tag = header("If-Match");
                if tag.is_some_and(|value| value != object.etag) {
                    ("412 Precondition Failed", &[][..])
                } else if start > end || end >= object.data.len() {
                    ("416 Range Not Satisfiable", &[][..])
                } else {
                    if tag.is_none() {
                        assert_eq!(range, "0-0", "only probes may omit If-Match");
                    } else {
                        counters.contacted.fetch_add(1, Ordering::SeqCst);
                    }
                    extra = format!(
                        "ETag: {}\r\nContent-Range: bytes {start}-{end}/{}\r\n",
                        object.etag,
                        object.data.len()
                    );
                    ("206 Partial Content", &object.data[start..=end])
                }
            };
            let head = format!(
                "HTTP/1.1 {status}\r\nConnection: close\r\n{extra}Content-Length: {}\r\n\r\n",
                body.len()
            );
            let stream = socket.get_mut();
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
        }
    });
    Server {
        base,
        metrics,
        task,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_hls_decode_mpegts() {
    decode("mpegts").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_hls_decode_fmp4() {
    decode("fmp4").await;
}

async fn decode(kind: &'static str) {
    let Samples { objects, luma } = tokio::task::spawn_blocking(move || samples(&[kind]))
        .await
        .unwrap();
    assert_ne!(luma["e1"][0], luma["e2"][0]);
    assert_ne!(luma["e1"][1], luma["e2"][1]);
    let server = serve(objects).await;
    let source = server.approve(Package::parse(&template(&server.base, false), None).unwrap());
    let page = source.catalog("", None).await.unwrap();
    assert_eq!(page.items.len(), 2);
    let mut revisions = std::collections::HashSet::new();
    let mut reports = vec![];
    for entry in page.items {
        let opened = entry.open().await.unwrap();
        let desc = opened.session.snapshot().source;
        let weft_media::SourceIdentity::Versioned { version, .. } = desc.identity else {
            panic!("expected pinned HLS")
        };
        assert!(revisions.insert(version.clone()));
        let before = server.metrics.contacted.load(Ordering::SeqCst);
        let result = weft_liberika::decode_session(opened.session, 6_000_000).await;
        let reads = server.metrics.contacted.load(Ordering::SeqCst) - before;
        println!(
            "{} version={version} size={} conditional_reads={reads} {result:?}",
            entry.key, desc.size
        );
        reports.push((entry, reads, result));
    }
    source.disable().await;
    for (entry, reads, result) in reports {
        let report = result.unwrap_or_else(|e| panic!("{} decode failed: {e}", entry.key));
        assert!(reads > 0);
        for frame in [&report.first, &report.seeked] {
            assert_eq!((frame.width, frame.height), (640, 360));
            assert!(frame.pcm_frames > 0);
        }
        // AAC encoder priming can shift the first video timestamp relative
        // to the container origin. Check the exact pictures against the MP4.
        assert!(report.first.pts_us < 33_334);
        assert!(
            report.seeked.pts_us.abs_diff(6_000_000) < 100_000,
            "{} requested 6000000 us but got {} us",
            entry.key,
            report.seeked.pts_us
        );
        assert_eq!(report.seeked.pts_us - report.first.pts_us, 6_000_000);
        assert_eq!(
            [report.first.luma_sum, report.seeked.luma_sum],
            luma[&entry.title]
        );
        assert!(report.first.generation < report.seeked.generation);
        assert_eq!(report.close, weft_media::MediaCloseResult::default());
    }
}

// Compare the ranged transport against direct AVIO over the same bytes.
// In particular, MPEG-TS keyframe recovery must not depend on the source.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hls_transport_parity() {
    let Samples { objects, .. } = tokio::task::spawn_blocking(|| samples(&["mpegts", "fmp4"]))
        .await
        .unwrap();
    let temp = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let mut payloads = BTreeMap::new();
    for kind in ["mpegts", "fmp4"] {
        for id in ["e1", "e2"] {
            let mut bytes = Vec::new();
            let prefix = format!("/{kind}/{id}/");
            for (key, obj) in &objects {
                if key.starts_with(&prefix) && !key.ends_with(".m3u8") {
                    bytes.extend_from_slice(&obj.data);
                }
            }
            payloads.insert(format!("{kind}-{id}"), bytes);
        }
    }
    let server = serve(objects).await;
    let source = server.approve(Package::parse(&template(&server.base, false), None).unwrap());
    let page = source.catalog("", None).await.unwrap();
    assert_eq!(page.items.len(), 4);
    for entry in page.items {
        let expected = &payloads[&entry.key];
        let opened = entry.open().await.unwrap();
        assert_eq!(
            blake3::hash(&content(&opened).await.unwrap()),
            blake3::hash(expected)
        );
        let path = temp.path().join(&entry.key);
        std::fs::write(&path, expected).unwrap();
        let file = weft_media::LocalFileSource::open(path).unwrap();
        let local = weft_media::MediaSession::open(Arc::new(file)).unwrap();
        let a = weft_liberika::decode_session(local, 6_000_000)
            .await
            .unwrap();
        let b = weft_liberika::decode_session(opened.session, 6_000_000)
            .await
            .unwrap();
        println!(
            "{} bytes={} local_pts={} hls_pts={} local_luma={} hls_luma={}",
            entry.key,
            expected.len(),
            a.seeked.pts_us,
            b.seeked.pts_us,
            a.seeked.luma_sum,
            b.seeked.luma_sum
        );
        for (left, right) in [(a.first, b.first), (a.seeked, b.seeked)] {
            assert_eq!(left.pts_us, right.pts_us);
            assert_eq!(left.luma_sum, right.luma_sum);
            assert!(left.pcm_frames > 0 && right.pcm_frames > 0);
        }
        assert_eq!(a.close, weft_media::MediaCloseResult::default());
        assert_eq!(b.close, weft_media::MediaCloseResult::default());
    }
    source.disable().await;
}
