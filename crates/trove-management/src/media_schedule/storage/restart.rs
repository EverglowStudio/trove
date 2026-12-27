//! Exercise abrupt process loss without changing host settings or signalling a process.
use super::*;
use crate::media_schedule::tests::{Fixture, synthetic_mp4};
use std::{fs, path::Path, process::Stdio};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use trove_core::library::{
    ItemFilter, ItemPredicate, ItemQuery, ItemQueryScope, catalog::FILE_TYPE,
};
use weft_core::CancellationToken;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Point {
    FirstRange = 81,
    Verified = 82,
    Sealed = 83,
    Committed = 84,
}

const POINTS: [Point; 4] = [
    Point::FirstRange,
    Point::Verified,
    Point::Sealed,
    Point::Committed,
];
const TEST: &str = "media_schedule::storage::restart::rss_process_restart";
const CHILD: [&str; 4] = ["--exact", TEST, "--ignored", "--skip=__rss_restart_child"];
const CHUNK: usize = weft_core::files::CHECKPOINT_BYTES as usize;

tokio::task_local! {
    static INTERRUPT: Point;
}

pub(super) fn checkpoint(point: Point) {
    if INTERRUPT
        .try_with(|selected| *selected == point)
        .unwrap_or(false)
    {
        std::process::exit(point as i32);
    }
}

async fn open(root: &Path) -> Fixture {
    let mut f = Fixture::open(&format!("sqlite:{}", root.join("rss.db").display())).await;
    let cas = root.join("cas");
    f.owner
        .attach_files(weft_core::files::FileStore::open(&cas).unwrap())
        .unwrap();
    f.store.attach_host_operations(root.join("logs"), cas);
    f
}

async fn refresh(schedule: &MediaSchedule, root: &Path) -> RefreshReport {
    let report = Box::pin(schedule.refresh_rss(
        root.join("downloads"),
        VideoProbe::Portable,
        &CancellationToken::new(),
    ))
    .await
    .unwrap();
    assert!(report.failed.is_empty(), "{report:?}");
    assert_eq!(report.discovered, 1);
    report
}

#[tokio::test]
#[ignore = "requires ffmpeg and ffprobe on PATH and 40 GiB of free space"]
async fn rss_process_restart() {
    // Only this exact libtest invocation reads the parent's private pipe.
    // No path from the pipe is ever passed to the filesystem.
    if std::env::args().skip(1).eq(CHILD) {
        let root = std::env::current_dir().unwrap();
        let tmp = std::env::temp_dir().canonicalize().unwrap();
        assert_eq!(root.parent(), Some(tmp.as_path()));
        let name = root.file_name().unwrap().to_str().unwrap();
        assert!(name.starts_with("rss-restart-"));
        let mut line = String::new();
        std::io::stdin().read_line(&mut line).unwrap();
        let mut fields = line.split_whitespace();
        assert_eq!(fields.next(), Some(name));
        let code: i32 = fields.next().unwrap().parse().unwrap();
        let point = POINTS.into_iter().find(|p| *p as i32 == code).unwrap();
        let key = fields.next().unwrap();
        assert!(fields.next().is_none());
        assert!(root.join("rss.db").symlink_metadata().unwrap().is_file());
        for path in ["cas", "downloads"] {
            assert!(root.join(path).symlink_metadata().unwrap().is_dir());
        }
        let f = open(&root).await;
        let schedule = MediaSchedule::open(&f.store, "media", key).await.unwrap();
        INTERRUPT
            .scope(point, Box::pin(refresh(&schedule, &root)))
            .await;
        panic!("missed {point:?}");
    }

    let source = tempfile::tempdir().unwrap();
    let (_, mut bytes, _) = synthetic_mp4(source.path());
    // An actual final request overlaps the Mac writer's prefix flush.
    // Keep the last range short and non-aligned for journal replay.
    let size = 2 * CHUNK + 3 * CHUNK / 4 + 17;
    let padding = u32::try_from(size - bytes.len()).unwrap();
    bytes.extend(padding.to_be_bytes());
    bytes.extend_from_slice(b"free");
    bytes.resize(size, 0x57);
    for point in POINTS {
        Box::pin(restart(point, &bytes)).await;
    }
}

type Range = (usize, usize);

// Keep the same listener, bytes and validator across all three refreshes.
async fn serve_until<T>(
    listener: &TcpListener,
    bytes: &[u8],
    expected: &[Range],
    work: impl Future<Output = T>,
) -> T {
    let mut feeds = 0;
    let mut ranges = vec![];
    let result = tokio::select! {
        result = work => result,
        _ = serve(listener, bytes, &mut feeds, &mut ranges) => unreachable!(),
    };
    assert_eq!(feeds, 1);
    assert_eq!(ranges, expected);
    result
}

async fn serve(listener: &TcpListener, bytes: &[u8], feeds: &mut usize, ranges: &mut Vec<Range>) {
    let length = bytes.len();
    let origin = listener.local_addr().unwrap();
    let rss = format!(
        r#"<rss><channel><item><guid>a</guid><title>Series S01E01 [1080p]</title><enclosure type="video/mp4" length="{length}" url="http://{origin}/a.mp4"/></item></channel></rss>"#
    );
    loop {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = vec![];
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await.unwrap());
        }
        let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
        if request.starts_with("get /feed ") {
            *feeds += 1;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{rss}",
                rss.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
            continue;
        }
        assert!(request.starts_with("get /a.mp4 "));
        let (start, end) = request
            .lines()
            .find_map(|line| line.strip_prefix("range: bytes="))
            .unwrap()
            .split_once('-')
            .unwrap();
        let range: Range = (start.parse().unwrap(), end.parse().unwrap());
        ranges.push(range);
        let (start, end) = range;
        if range != (0, 4095) {
            assert!(request.lines().any(|line| line == "if-match: \"r1\""));
        }
        let response = format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{length}\r\nETag: \"r1\"\r\nConnection: close\r\n\r\n",
            end - start + 1
        );
        socket.write_all(response.as_bytes()).await.unwrap();
        socket.write_all(&bytes[start..=end]).await.unwrap();
    }
}

async fn restart(point: Point, bytes: &[u8]) {
    let dir = tempfile::Builder::new()
        .prefix("rss-restart-")
        .tempdir()
        .unwrap();
    let root = dir.path().canonicalize().unwrap();
    let downloads = root.join("downloads");
    fs::create_dir(&downloads).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/feed", listener.local_addr().unwrap());
    let f = open(&root).await;
    let key = LocalRss::approve(&f.store, "media", "Series".into(), url, RssScope::All)
        .await
        .unwrap();
    f.close().await;

    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(CHILD)
        .current_dir(&root)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let name = root.file_name().unwrap().to_str().unwrap();
    let instruction = format!("{name} {} {key}\n", point as i32);
    child
        .stdin
        .take()
        .unwrap()
        .write_all(instruction.as_bytes())
        .await
        .unwrap();
    let probe = (0, 4095);
    let second = (CHUNK, 2 * CHUNK - 1);
    let tail = (2 * CHUNK, bytes.len() - 1);
    // The next range has arrived but has not been journaled at FirstRange.
    let mut before = vec![probe, (0, CHUNK - 1), second];
    if point != Point::FirstRange {
        before.push(tail);
    }
    let status = serve_until(&listener, bytes, &before, child.wait())
        .await
        .unwrap();
    assert_eq!(status.code(), Some(point as i32), "{point:?}");

    let f = open(&root).await;
    let schedule = MediaSchedule::open(&f.store, "media", &key).await.unwrap();
    let [claim]: [Claim; 1] = schedule.pending().await.unwrap().try_into().unwrap();
    assert_eq!(
        claim.release.revision,
        blake3::hash(b"\"r1\"").to_hex().to_string()
    );
    let part = downloads.join(format!("{}.part", claim.command));
    let written = if point == Point::FirstRange {
        CHUNK
    } else {
        bytes.len()
    };
    assert_eq!(fs::read(&part).unwrap(), &bytes[..written]);
    assert_eq!(
        fs::metadata(part.with_extension("chunks")).unwrap().len(),
        (written.div_ceil(weft_core::files::CHUNK_SIZE) * 32) as u64
    );
    let hash = blake3::hash(bytes).to_hex().to_string();
    let cas = f.owner.files().unwrap().store();
    match point {
        Point::FirstRange | Point::Verified => assert!(matches!(
            cas.ready_path(&hash),
            Err(weft_core::files::FileError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound
        )),
        Point::Sealed | Point::Committed => {
            assert_eq!(fs::read(cas.ready_path(&hash).unwrap()).unwrap(), bytes);
        }
    }
    let prior = schedule.publication_receipt(&claim).await.unwrap();
    assert_eq!(prior.is_some(), point == Point::Committed);

    let expected: &[Range] = match point {
        Point::FirstRange => &[probe, second, tail],
        Point::Verified | Point::Sealed => &[probe],
        Point::Committed => &[],
    };
    let report = serve_until(&listener, bytes, expected, refresh(&schedule, &root)).await;
    let [Download::Published { file_id, clip_id }] = report.published.as_slice() else {
        panic!("{report:?}")
    };
    let again = serve_until(&listener, bytes, &[], refresh(&schedule, &root)).await;
    assert!(again.published.is_empty());
    assert_eq!(again.skipped, 1);
    assert!(schedule.pending().await.unwrap().is_empty());
    schedule
        .change(|state, _, _| {
            let slot = &state.slots[&claim.target.key()?];
            assert_eq!(slot.published.as_ref(), Some(&claim.command));
            Ok(())
        })
        .await
        .unwrap();
    let receipt = schedule.publication_receipt(&claim).await.unwrap().unwrap();
    assert!(receipt.mutation.receipt.durable && receipt.mutation.receipt.applied);
    assert_eq!(receipt.mutation.created_items.get("file"), Some(file_id));
    assert_eq!(receipt.outcome, clip_id.as_bytes());
    if let Some(prior) = prior {
        assert_eq!(prior.mutation.created_items.get("file"), Some(file_id));
        assert_eq!(
            prior.mutation.receipt.batch_id,
            receipt.mutation.receipt.batch_id
        );
        assert_eq!(prior.outcome, receipt.outcome);
    }
    let library = f.store.library("media").unwrap();
    let files = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemPredicate::Filter {
                    filter: ItemFilter {
                        types: vec![FILE_TYPE.into()],
                        properties: vec![],
                    },
                },
                order: vec![],
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(files.entries.len(), 1);
    assert_eq!(&files.entries[0].item.id, file_id);
    let rows = library.media().clip_files(clip_id).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0].item_id, file_id);
    assert!(rows[0].local_ready);
    assert!(rows[0].role == trove_core::library::media::MediaFileRole::Primary);
    assert_eq!(rows[0].file.hash, hash);
    assert_eq!(rows[0].file.size, bytes.len() as u64);
    assert_eq!(fs::read(cas.ready_path(&hash).unwrap()).unwrap(), bytes);
    for path in [downloads, root.join("cas/staging")] {
        assert!(
            fs::read_dir(&path).unwrap().next().is_none(),
            "{}",
            path.display()
        );
    }
    drop((library, schedule, cas));
    f.close().await;
    dir.close().unwrap();
}
