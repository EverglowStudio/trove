//! A closed media playlist is one immutable, seekable byte stream. The decoder
//! receives only the concatenated bytes, never playlist text or network URLs.
use super::{
    BoxFuture, Error, MediaError, MediaResult, MediaSession, ReadChannel, Remote, Representation,
    Result, SourceDescriptor, SourceIdentity, Transport, Url, VersionedRangeSource,
};
use m3u8_rs::MediaPlaylistType;
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use weft_media::{CancellationToken, MAX_IN_FLIGHT, MediaSource, READ_BLOCK_BYTES, SourceRead};

const MAX_SEGMENTS: usize = 4096;

// The parser tolerates unknown tags and incomplete input. Limit the grammar
// before parsing so an unsupported directive cannot silently change semantics.
fn resolve(http: &Transport, playlist: &Url, bytes: &[u8]) -> Result<(Vec<Url>, bool)> {
    let text = std::str::from_utf8(bytes).map_err(|_| Error::Invalid)?;
    let mut lines = text.lines().filter(|line| !line.is_empty());
    if lines.next() != Some("#EXTM3U") {
        return Err(Error::Invalid);
    }
    let mut ended = false;
    let mut pending = false;
    let mut uris = Vec::new();
    let mut init = None;
    for line in lines {
        if line.chars().any(char::is_control) || ended {
            return Err(Error::Invalid);
        }
        match line {
            "#EXT-X-ENDLIST" if !pending => ended = true,
            "#EXT-X-PLAYLIST-TYPE:VOD" | "#EXT-X-INDEPENDENT-SEGMENTS" => (),
            _ if line.starts_with("#EXT-X-MAP:")
                && uris.is_empty()
                && !pending
                && init.is_none() =>
            {
                let uri = line
                    .strip_prefix("#EXT-X-MAP:URI=\"")
                    .and_then(|v| v.strip_suffix('"'))
                    .filter(|s| !s.is_empty() && !s.contains('"'))
                    .ok_or(Error::Unsupported)?;
                init = Some(uri);
            }
            _ if line.starts_with("#EXTINF:") && !pending => pending = true,
            _ if [
                "#EXT-X-VERSION:",
                "#EXT-X-MEDIA-SEQUENCE:",
                "#EXT-X-TARGETDURATION:",
            ]
            .iter()
            .any(|tag| line.starts_with(tag))
                && uris.is_empty()
                && !pending => {}
            _ if line.starts_with("#EXT") => return Err(Error::Unsupported),
            _ if line.starts_with('#') => (),
            _ if pending => {
                pending = false;
                uris.push(line);
                if uris.len() > MAX_SEGMENTS {
                    return Err(Error::Budget);
                }
            }
            _ => return Err(Error::Invalid),
        }
    }
    if !ended || uris.is_empty() {
        return Err(Error::Unsupported);
    }
    let (rest, list) = m3u8_rs::parse_media_playlist(bytes).map_err(|_| Error::Invalid)?;
    if !rest.is_empty()
        || !list.end_list
        || list.target_duration == 0
        || !matches!(list.playlist_type, None | Some(MediaPlaylistType::Vod))
        || list.segments.len() != uris.len()
        || list.segments[0].map.as_ref().map(|m| m.uri.as_str()) != init
    {
        return Err(Error::Invalid);
    }
    let resolve_uri = |uri: &str| {
        if uri.is_empty() || uri.contains(['\\', ' ']) {
            return Err(Error::Invalid);
        }
        let joined = playlist.join(uri).map_err(|_| Error::Invalid)?;
        let url = http.media_address(joined.as_str())?;
        // A playlist served by a public CDN cannot direct authenticated
        // requests back to the account origin.
        if playlist.origin() != http.base.origin() && url.origin() == http.base.origin() {
            return Err(Error::Denied);
        }
        if url.path().to_ascii_lowercase().ends_with(".m3u8") {
            return Err(Error::Unsupported);
        }
        Ok(url)
    };
    let mut urls = Vec::with_capacity(uris.len() + 1);
    if let Some(uri) = init {
        urls.push(resolve_uri(uri)?);
    }
    for (segment, uri) in list.segments.into_iter().zip(uris) {
        if segment.uri != uri {
            return Err(Error::Invalid);
        }
        if !segment.duration.is_finite()
            || segment.duration <= 0.0
            || segment.key.is_some()
            || segment.byte_range.is_some()
            || segment.discontinuity
        {
            return Err(Error::Unsupported);
        }
        let url = resolve_uri(uri)?;
        let path = url.path().to_ascii_lowercase();
        if (init.is_none() && (path.ends_with(".m4s") || path.ends_with(".mp4")))
            || (init.is_some() && path.ends_with(".ts"))
        {
            return Err(Error::Unsupported);
        }
        urls.push(url);
    }
    Ok((urls, init.is_some()))
}

struct Part {
    start: u64,
    source: Arc<VersionedRangeSource>,
}

struct Vod {
    descriptor: SourceDescriptor,
    playlist: Arc<VersionedRangeSource>,
    requests: tokio::sync::Semaphore,
    fragmented: bool,
    parts: Vec<Part>,
}

fn descriptor(source_id: String, version: String, size: u64) -> SourceDescriptor {
    SourceDescriptor {
        identity: SourceIdentity::Versioned { source_id, version },
        size,
        representation: Representation::Original,
        channel: ReadChannel::Pinned,
    }
}

fn opening(error: MediaError) -> Error {
    match error {
        MediaError::Cancelled => Error::Disabled,
        MediaError::SourceChanged | MediaError::Integrity => Error::Unversioned,
        _ => Error::Transport,
    }
}

impl Transport {
    async fn pin(self: &Arc<Self>, url: &Url) -> Result<Arc<VersionedRangeSource>> {
        let (size, version) = self.pin_revision(url).await?;
        let id = blake3::hash(url.as_str().as_bytes()).to_hex().to_string();
        let upstream = Remote {
            http: self.clone(),
            url: url.clone().into(),
            size,
            version: version.clone(),
            renewal: None,
        };
        VersionedRangeSource::new(descriptor(id, version, size), Arc::new(upstream))
            .map(Arc::new)
            .map_err(|_| Error::Unversioned)
    }

    pub(super) async fn hls(
        self: &Arc<Self>,
        url: Url,
        source_id: &str,
    ) -> Result<Arc<MediaSession>> {
        let url = self.media_address(url.as_str())?;
        let playlist = self.pin(&url).await?;
        let length = playlist.descriptor().size;
        if length > READ_BLOCK_BYTES as u64 {
            return Err(Error::Budget);
        }
        let cancel = CancellationToken::new();
        let manifest = playlist
            .read_at(0, length as usize, cancel.clone())
            .await
            .map_err(opening)?;
        let (urls, fragmented) = resolve(self, &url, &manifest.bytes)?;
        // Keep four probes in flight even when one CDN response stalls.
        // Inline workers drop pending requests with the open future.
        let mut pinned = HashMap::new();
        let mut unique = Vec::new();
        for url in &urls {
            if pinned.insert(url, None).is_none() {
                unique.push(url);
            }
        }
        let next = AtomicUsize::new(0);
        let probe = || async {
            let mut results = Vec::new();
            while let Some(&url) = unique.get(next.fetch_add(1, Ordering::Relaxed)) {
                results.push((url, self.pin(url).await?));
            }
            Ok::<_, Error>(results)
        };
        let (a, b, c, d) = tokio::try_join!(probe(), probe(), probe(), probe())?;
        for (url, source) in [a, b, c, d].into_iter().flatten() {
            pinned.insert(url, Some(source));
        }
        let mut size = 0u64;
        let mut parts = Vec::with_capacity(urls.len());
        let mut hash = blake3::Hasher::new();
        hash.update(blake3::hash(&manifest.bytes).as_bytes());
        for url in &urls {
            let source = pinned
                .get(url)
                .and_then(Option::as_ref)
                .ok_or(Error::Invalid)?;
            parts.push(Part {
                start: size,
                source: source.clone(),
            });
            size = size
                .checked_add(source.descriptor().size)
                .filter(|s| *s <= i64::MAX as u64)
                .ok_or(Error::Budget)?;
        }
        for object in std::iter::once(&playlist).chain(parts.iter().map(|part| &part.source)) {
            let desc = object.descriptor();
            let SourceIdentity::Versioned { source_id, version } = desc.identity else {
                return Err(Error::Invalid);
            };
            hash.update(source_id.as_bytes());
            hash.update(blake3::hash(version.as_bytes()).as_bytes());
            hash.update(&desc.size.to_le_bytes());
        }
        playlist.read_at(0, 1, cancel).await.map_err(opening)?;
        let descriptor = descriptor(
            source_id.to_owned(),
            hash.finalize().to_hex().to_string(),
            size,
        );
        MediaSession::open(Arc::new(Vod {
            descriptor,
            playlist,
            requests: tokio::sync::Semaphore::new(MAX_IN_FLIGHT),
            fragmented,
            parts,
        }))
        .map_err(|_| Error::Invalid)
    }
}

impl MediaSource for Vod {
    fn assembles_segments(&self) -> bool {
        true
    }

    fn reuse_decoder_blocks(&self) -> bool {
        true
    }

    fn fragment_starts(&self) -> Vec<u64> {
        if self.fragmented {
            self.parts.iter().skip(1).map(|part| part.start).collect()
        } else {
            Vec::new()
        }
    }

    fn descriptor(&self) -> SourceDescriptor {
        self.descriptor.clone()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(async move {
            let end = offset
                .checked_add(length as u64)
                .ok_or(MediaError::InvalidInput)?;
            if end > self.descriptor.size || length > READ_BLOCK_BYTES {
                return Err(MediaError::InvalidInput);
            }
            let mut cursor = offset;
            let mut bytes = Vec::new();
            let first = self.parts.partition_point(|part| part.start <= offset) - 1;
            // A decoder block straddling a fragment boundary otherwise pays
            // two serial round trips just to inspect the next header. Drain
            // both bounded, conditional reads before validating the playlist.
            let pair = self.parts.get(first + 1).filter(|next| {
                next.start < end && end <= next.start + next.source.descriptor().size
            });
            // Count both sides of a split read against the physical limit.
            // Reserve together so adjacent reads never wait on each other.
            let permits = if pair.is_some() { 2 } else { 1 };
            let _slots = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(MediaError::Cancelled),
                result = self.requests.acquire_many(permits) => result.map_err(|_| MediaError::Cancelled)?,
            };
            if let Some(next) = pair {
                let part = &self.parts[first];
                let pair_stop = CancellationToken::new();
                let failure = std::sync::OnceLock::new();
                let piece = async |source: &VersionedRangeSource, at, count| {
                    source
                        .read_at(at, count, pair_stop.clone())
                        .await
                        .inspect_err(|error| {
                            let _ = failure.set(error.clone());
                            pair_stop.cancel();
                        })
                };
                let (left, right) = {
                    let both = async {
                        tokio::join!(
                            piece(
                                &part.source,
                                offset - part.start,
                                (next.start - offset) as usize
                            ),
                            piece(&next.source, 0, (end - next.start) as usize),
                        )
                    };
                    tokio::pin!(both);
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {
                            pair_stop.cancel();
                            let _ = both.await;
                            return Err(MediaError::Cancelled);
                        }
                        result = &mut both => result,
                    }
                };
                if let Some(error) = failure.into_inner() {
                    return Err(error);
                }
                let (left, right) = (left?, right?);
                self.playlist.read_at(0, 1, cancel).await?;
                bytes.reserve_exact(length);
                bytes.extend_from_slice(&left.bytes);
                bytes.extend_from_slice(&right.bytes);
                return Ok(SourceRead {
                    source: self.descriptor(),
                    bytes: bytes.into(),
                });
            }
            for part in &self.parts[first..] {
                if cursor == end {
                    break;
                }
                let local = cursor - part.start;
                let count = (end - cursor).min(part.source.descriptor().size - local);
                let chunk = part
                    .source
                    .read_at(local, count as usize, cancel.clone())
                    .await?;
                if cursor == offset && count == length as u64 {
                    self.playlist.read_at(0, 1, cancel).await?;
                    return Ok(SourceRead {
                        source: self.descriptor(),
                        bytes: chunk.bytes,
                    });
                }
                if cursor == offset {
                    bytes.reserve_exact(length);
                }
                bytes.extend_from_slice(&chunk.bytes);
                cursor += count;
            }
            // Do not release a partial buffer if any object or the list changed.
            self.playlist.read_at(0, 1, cancel).await?;
            Ok(SourceRead {
                source: self.descriptor(),
                bytes: bytes.into(),
            })
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async move {
            self.playlist.close().await?;
            for part in &self.parts {
                part.source.close().await?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Approval, Credential};
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
        sync::Notify,
        time::{Duration, timeout},
    };
    use weft_media::WorkPriority;

    const TS: &str = "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:5\n#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXTINF:5.000,\na.ts\n#EXTINF:2.000,\n../b.ts\n#EXT-X-ENDLIST\n";
    const MP4: &str = "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:5\n#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:4.000,\na.m4s\n#EXTINF:2.0,\n../b.m4s\n#EXT-X-ENDLIST\n";

    fn transport(base: String, domains: &[String]) -> Arc<Transport> {
        let grant = Approval {
            base,
            instance: "account".into(),
            digest: String::new(),
            allow_local: true,
            allow_post: false,
            scraper_id: None,
        };
        Arc::new(
            Transport::new(
                &grant,
                domains,
                Default::default(),
                Some(Credential::Bearer("fixture".into())),
            )
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn rejects_unsupported_playlists_and_confused_origins_before_probing() {
        let host = "media.example";
        let t = transport(
            format!("https://{host}/"),
            &[host.into(), "cdn.example".into()],
        );
        let root = t.media_address("/list.m3u8").unwrap();
        for bad in [
            TS.replace("#EXT-X-ENDLIST", ""),
            TS.replace("VOD", "EVENT"),
            TS.replace("a.ts", "https://other.example/a.ts"),
            TS.replace("a.ts", &format!("//user:pass@{host}/a.ts")),
            TS.replace("a.ts", "list.m3u8"),
            TS.replace("a.ts", "a.m4s"),
            TS.replace("a.ts", "#EXT-X-KEY:METHOD=AES-128,URI=\"key\"\na.ts"),
            TS.replace("a.ts", "#EXT-X-BYTERANGE:10@0\na.ts"),
            TS.replace("a.ts", "#EXT-X-DISCONTINUITY\na.ts"),
            MP4.replace("init.mp4\"", "init.mp4\",BYTERANGE=\"1@0\""),
            MP4.replace("a.m4s", "#EXT-X-MAP:URI=\"other\"\na.m4s"),
            "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000\nmedia.m3u8\n".to_owned(),
        ] {
            assert!(resolve(&t, &root, bad.as_bytes()).is_err());
        }
        let cdn = t.media_address("https://cdn.example/list.m3u8").unwrap();
        let (urls, fragmented) = resolve(&t, &cdn, TS.as_bytes()).unwrap();
        assert!(!fragmented);
        assert!(urls.iter().all(|u| u.origin() == cdn.origin()));
        let bounce = TS.replace("a.ts", "https://media.example/private");
        assert_eq!(resolve(&t, &cdn, bounce.as_bytes()), Err(Error::Denied));
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Fault {
        None,
        Weak,
        Missing,
        Whole,
        Shift,
        Change,
        ListChange,
        Precondition,
        Unsatisfiable,
        Stall,
        SlowProbe,
        Recover,
        ChangeAfterRetry,
        BusyAndReplaced,
    }

    struct Fixture {
        http: Arc<Transport>,
        started: Arc<Notify>,
        drained: Arc<Notify>,
        stop: CancellationToken,
        task: tokio::task::JoinHandle<()>,
    }

    impl Fixture {
        async fn start(list: &'static str, fault: Fault) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http = transport(format!("http://{}/", listener.local_addr().unwrap()), &[]);
            let started = Arc::new(Notify::new());
            let drained = Arc::new(Notify::new());
            let stop = CancellationToken::new();
            let (request, done, shutdown) = (started.clone(), drained.clone(), stop.clone());
            let task = tokio::spawn(async move {
                let mut served_segment = false;
                let mut served_prefix = false;
                let mut probes = std::collections::HashSet::new();
                let mut pending = None;
                loop {
                    let (socket, _) = tokio::select! {
                        _ = shutdown.cancelled() => return,
                        incoming = listener.accept() => incoming.unwrap(),
                    };
                    let mut socket = BufReader::new(socket);
                    let mut lines = Vec::new();
                    loop {
                        let mut line = String::new();
                        assert!(socket.read_line(&mut line).await.unwrap() > 0);
                        if line == "\r\n" {
                            break;
                        }
                        lines.push(line.trim_end().to_ascii_lowercase());
                    }
                    let path = lines[0].split_whitespace().nth(1).unwrap();
                    let object = match path {
                        "/vod/list.m3u8?access=opaque" => list,
                        "/vod/init.mp4" => "INIT",
                        "/vod/a.ts" | "/vod/a.m4s" => "abc",
                        "/b.ts" | "/b.m4s" => "defg",
                        "/vod/c.ts" | "/vod/d.ts" | "/vod/e.ts" => "x",
                        _ => panic!("unexpected object"),
                    };
                    assert!(lines.iter().any(|s| s == "authorization: bearer fixture"));
                    let range = lines
                        .iter()
                        .find_map(|s| s.strip_prefix("range: bytes="))
                        .unwrap();
                    let (start, end) = range.split_once('-').unwrap();
                    let start = start.parse::<usize>().unwrap();
                    let end = end.parse::<usize>().unwrap();
                    let conditional = lines.iter().any(|s| s == "if-match: \"v1\"");
                    if !conditional {
                        assert_eq!(range, "0-0");
                    }
                    let segment = path.starts_with("/b.") && conditional;
                    let check_list = path.contains("list.m3u8") && conditional && range == "0-0";
                    if fault == Fault::Stall && segment {
                        request.notify_one();
                        assert_eq!(socket.read(&mut [0; 1]).await.unwrap(), 0);
                        done.notify_one();
                        continue;
                    }
                    if fault == Fault::BusyAndReplaced && conditional && path == "/vod/a.m4s" {
                        socket.get_mut().write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        ).await.unwrap();
                        continue;
                    }
                    if matches!(fault, Fault::Recover | Fault::ChangeAfterRetry)
                        && conditional
                        && path == "/vod/a.m4s"
                    {
                        assert!(!served_prefix, "retry re-read the validated prefix");
                        served_prefix = true;
                    }
                    if matches!(fault, Fault::Recover | Fault::ChangeAfterRetry) && segment {
                        assert_eq!(range, "0-2");
                        if !served_segment {
                            served_segment = true;
                            socket.get_mut().write_all(
                                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            ).await.unwrap();
                            continue;
                        }
                    }
                    let status = match fault {
                        Fault::Whole if segment => "200 OK",
                        Fault::Precondition | Fault::BusyAndReplaced if segment => {
                            "412 Precondition Failed"
                        }
                        Fault::Unsatisfiable if segment => "416 Range Not Satisfiable",
                        _ => "206 Partial Content",
                    };
                    let tag = match fault {
                        Fault::Weak if path.contains("list.m3u8") => "ETag: W/\"v1\"\r\n",
                        Fault::Missing if path.contains("list.m3u8") => "",
                        Fault::Change | Fault::ChangeAfterRetry if segment => "ETag: \"v2\"\r\n",
                        Fault::ListChange if check_list && served_segment => "ETag: \"v2\"\r\n",
                        _ => "ETag: \"v1\"\r\n",
                    };
                    served_segment |= segment;
                    let actual = if fault == Fault::Shift && segment {
                        start + 1
                    } else {
                        start
                    };
                    let body = &object[start..=end];
                    let reply = format!(
                        "HTTP/1.1 {status}\r\n{tag}Content-Range: bytes {actual}-{end}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        object.len(),
                        body.len()
                    );
                    if fault == Fault::SlowProbe && !conditional && path.ends_with(".ts") {
                        assert!(probes.insert(path.to_owned()), "duplicate probe");
                        // Hold the first object until the fifth distinct probe arrives.
                        if path == "/vod/a.ts" && probes.len() < 5 {
                            pending = Some((socket.into_inner(), reply));
                            continue;
                        }
                        if probes.len() == 5
                            && let Some((mut stream, response)) = pending.take()
                        {
                            stream.write_all(response.as_bytes()).await.unwrap();
                        }
                    }
                    socket.get_mut().write_all(reply.as_bytes()).await.unwrap();
                }
            });
            Self {
                http,
                started,
                drained,
                stop,
                task,
            }
        }

        async fn open(&self) -> Result<Arc<MediaSession>> {
            let url = self.http.media_address("vod/list.m3u8?access=opaque")?;
            self.http.media(url, "episode", None).await
        }

        async fn finish(self) {
            self.stop.cancel();
            self.task.await.unwrap();
        }
    }

    async fn read(session: &MediaSession, start: u64, count: usize) -> MediaResult<Vec<u8>> {
        let task = session.read_at(
            session.snapshot().generation,
            start,
            count,
            WorkPriority::Visible,
        )?;
        let buffer = task.wait().await?;
        Ok(buffer.bytes()?.to_vec())
    }

    #[tokio::test]
    async fn range_reads_cross_segments_and_seek_back_through_one_map() {
        for (list, expected) in [(TS, "abcdefg"), (MP4, "INITabcdefg")] {
            let server = Fixture::start(list, Fault::None).await;
            let session = server.open().await.unwrap();
            let desc = session.snapshot().source;
            assert_eq!(desc.size, expected.len() as u64);
            assert!(!format!("{desc:?}").contains("opaque"));
            assert_eq!(read(&session, desc.size - 5, 4).await.unwrap(), b"cdef");
            assert_eq!(
                read(&session, 0, expected.len()).await.unwrap(),
                expected.as_bytes()
            );
            assert!(read(&session, desc.size, 0).await.unwrap().is_empty());
            session.close().await.unwrap();
            server.finish().await;
        }
    }

    #[tokio::test]
    async fn slow_probe_does_not_block_later_objects_or_reorder_repeated_segments() {
        let list = "#EXTM3U\n#EXT-X-TARGETDURATION:5\n#EXTINF:5,\na.ts\n#EXTINF:5,\n../b.ts\n#EXTINF:5,\na.ts\n#EXTINF:5,\nc.ts\n#EXTINF:5,\nd.ts\n#EXTINF:5,\ne.ts\n#EXT-X-ENDLIST\n";
        let server = Fixture::start(list, Fault::SlowProbe).await;
        let session = timeout(Duration::from_secs(3), server.open())
            .await
            .unwrap()
            .unwrap();
        let prefetch = session
            .read_at(
                session.snapshot().generation,
                2,
                11,
                WorkPriority::AdjacentPrefetch,
            )
            .unwrap();
        assert_eq!(
            prefetch.wait().await.unwrap().bytes().unwrap(),
            b"cdefgabcxxx"
        );
        session.close().await.unwrap();
        server.finish().await;
    }

    #[tokio::test]
    async fn missing_or_weak_playlist_version_never_opens() {
        for fault in [Fault::Weak, Fault::Missing] {
            let server = Fixture::start(TS, fault).await;
            assert!(matches!(server.open().await, Err(Error::Unversioned)));
            server.finish().await;
        }
    }

    #[tokio::test]
    async fn wrong_range_or_changed_revision_never_releases_a_partial_read() {
        for (fault, error) in [
            (Fault::Whole, MediaError::Integrity),
            (Fault::Shift, MediaError::Integrity),
            (Fault::Change, MediaError::SourceChanged),
            (Fault::ListChange, MediaError::SourceChanged),
            (Fault::Precondition, MediaError::SourceChanged),
            (Fault::Unsatisfiable, MediaError::SourceChanged),
        ] {
            let server = Fixture::start(TS, fault).await;
            let session = server.open().await.unwrap();
            let (offset, length) = if fault == Fault::Whole {
                (4, 2)
            } else {
                (2, 4)
            };
            assert_eq!(read(&session, offset, length).await.unwrap_err(), error);
            assert_eq!(session.snapshot().phase, weft_media::MediaPhase::Failed);
            let _ = session.close().await;
            server.finish().await;
        }
    }

    #[tokio::test]
    async fn cross_segment_prefetch_retries_only_the_failed_range_and_checks_revision() {
        for fault in [Fault::Recover, Fault::ChangeAfterRetry] {
            let server = Fixture::start(MP4, fault).await;
            let session = server.open().await.unwrap();
            let prefetch = session
                .read_at(
                    session.snapshot().generation,
                    6,
                    4,
                    WorkPriority::AdjacentPrefetch,
                )
                .unwrap();
            let result = timeout(Duration::from_secs(5), prefetch.wait())
                .await
                .unwrap();
            if fault == Fault::Recover {
                assert_eq!(result.unwrap().bytes().unwrap(), b"cdef");
                session.close().await.unwrap();
            } else {
                assert!(matches!(result, Err(MediaError::SourceChanged)));
                let _ = session.close().await;
            }
            server.finish().await;
        }
    }

    #[tokio::test]
    async fn changed_fragment_stops_and_drains_its_retrying_neighbor() {
        let server = Fixture::start(MP4, Fault::BusyAndReplaced).await;
        let session = server.open().await.unwrap();
        let result = timeout(Duration::from_secs(3), read(&session, 6, 4))
            .await
            .unwrap();
        assert!(matches!(result, Err(MediaError::SourceChanged)));
        let _ = session.close().await;
        assert_eq!(session.snapshot().budget, Default::default());
        server.finish().await;
    }

    #[tokio::test]
    async fn close_drops_the_in_flight_segment_request() {
        let server = Fixture::start(MP4, Fault::Stall).await;
        let session = server.open().await.unwrap();
        let read = session
            .read_at(session.snapshot().generation, 6, 4, WorkPriority::Visible)
            .unwrap();
        timeout(Duration::from_secs(3), async {
            server.started.notified().await;
            let charged = session.snapshot().budget.compressed_bytes;
            session.close().await.unwrap();
            assert!(read.wait().await.is_err());
            server.drained.notified().await;
            assert_eq!(charged, (READ_BLOCK_BYTES + 4 + 4) as u64);
        })
        .await
        .unwrap();
        server.finish().await;
    }
}
