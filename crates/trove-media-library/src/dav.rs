//! Depth-one browsing within an approved WebDAV collection. Only the transport
//! issues requests. Keep the original href and validator inside the native handle.
use super::{Episode, Error, Opened, Result, Source, Transport, validate_label};
use quick_xml::{NsReader, escape::resolve_xml_entity, events::Event, name::ResolveResult};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use url::Url;
use weft_media::SourceIdentity;

#[derive(Clone)]
pub struct DavEntry {
    /// Decoded path relative to the approved collection. Pass back unchanged.
    pub path: String,
    pub name: String,
    pub is_dir: bool,
    pub size: Option<u64>,
    file: Option<File>,
}

#[derive(Clone)]
struct File {
    episode: Episode,
    etag: Option<String>,
    length: Option<u64>,
}

impl DavEntry {
    /// A listing validator is only an index hint. Playback still checks the
    /// original against its first response before accepting any bytes.
    pub fn listing_etag(&self) -> Option<&str> {
        self.file.as_ref()?.etag.as_deref()
    }

    /// Access companion tracks for a file. Use DavEntry::open for playback
    /// so the original is checked against the listing's validators.
    pub fn episode(&self) -> Option<&super::Episode> {
        self.file.as_ref().map(|file| &file.episode)
    }

    /// Probe the original through the normal versioned media transport. If the
    /// listing supplied a validator or size it must still match the first 206.
    pub async fn open(&self) -> Result<Opened> {
        let file = self.file.as_ref().ok_or(Error::Unsupported)?;
        let opened = file.episode.open().await?;
        let descriptor = opened.session.snapshot().source;
        let same = matches!(&descriptor.identity, SourceIdentity::Versioned { version, .. }
            if file.etag.as_ref().is_none_or(|expected| expected == version))
            && file
                .length
                .is_none_or(|expected| expected == descriptor.size);
        if !same {
            let _ = opened.session.close().await;
            return Err(Error::Unversioned);
        }
        Ok(opened)
    }
}

impl Source {
    /// Use an empty string for the root and the returned directory path for
    /// subsequent levels. Catalog or script access alone never grants DAV.
    pub async fn dav_list(self: &Arc<Self>, directory: &str) -> Result<Vec<DavEntry>> {
        let _lease = self.lease().await?;
        if !self.package.capabilities.iter().any(|cap| cap == "webdav") {
            return Err(Error::Denied);
        }
        let url = collection(&self.http, directory)?;
        let bytes = self.http.propfind(url.as_str()).await?;
        let entries = listing(self, &url, directory, &bytes)?;
        self.check()?;
        Ok(entries)
    }
}

fn check_segment(segment: &str) -> Result<()> {
    if segment.is_empty()
        || matches!(segment, "." | "..")
        || segment.contains(['/', '\\'])
        || segment.chars().any(char::is_control)
    {
        return Err(Error::Denied);
    }
    Ok(())
}

fn collection(http: &Transport, directory: &str) -> Result<Url> {
    if directory.len() > 8192 {
        return Err(Error::Budget);
    }
    let mut url = http.address(http.base())?;
    {
        let mut path = url.path_segments_mut().map_err(|_| Error::Invalid)?;
        path.pop_if_empty();
        if !directory.is_empty() {
            for segment in directory.split('/') {
                check_segment(segment)?;
                path.push(segment);
            }
        }
        path.push("");
    }
    http.address(url.as_str())
}

// Form decoding would turn literal plus signs into spaces and replace bad UTF-8.
fn decode_segment(raw: &str) -> Result<String> {
    let mut bytes = raw.bytes();
    let mut decoded = Vec::with_capacity(raw.len());
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let mut digit = || {
                bytes
                    .next()
                    .and_then(|c| char::from(c).to_digit(16))
                    .ok_or(Error::Invalid)
            };
            decoded.push((digit()? * 16 + digit()?) as u8);
        } else {
            decoded.push(byte);
        }
    }
    let text = String::from_utf8(decoded).map_err(|_| Error::Invalid)?;
    check_segment(&text)?;
    Ok(text)
}

fn segments(url: &Url) -> Result<Vec<String>> {
    let path = url.path().strip_prefix('/').ok_or(Error::Invalid)?;
    let path = path.strip_suffix('/').unwrap_or(path);
    if path.is_empty() {
        return Ok(Vec::new());
    }
    path.split('/').map(decode_segment).collect()
}

fn child(
    http: &Transport,
    parent: &Url,
    prefix: &[String],
    href: &str,
) -> Result<Option<(Url, String)>> {
    if href.is_empty()
        || href.len() > 8192
        || href.contains(['\\', '?', '#'])
        || href.chars().any(char::is_control)
    {
        return Err(Error::Denied);
    }
    // Check dot segments before URL parsing normalizes them away.
    for part in href.split('/').filter(|part| !part.is_empty()) {
        decode_segment(part)?;
    }
    let resolved = parent.join(href).map_err(|_| Error::Invalid)?;
    let url = http.address(resolved.as_str())?;
    let parts = segments(&url)?;
    match parts.strip_prefix(prefix).ok_or(Error::Denied)? {
        [] => Ok(None),
        [name] => Ok(Some((url, name.clone()))),
        _ => Err(Error::Denied),
    }
}

fn listing(
    owner: &Arc<Source>,
    parent: &Url,
    directory: &str,
    bytes: &[u8],
) -> Result<Vec<DavEntry>> {
    let root = parse(bytes)?;
    let prefix = segments(parent)?;
    let mut seen = HashSet::new();
    let mut entries = Vec::new();
    let mut collection_seen = false;
    for row in root.children.iter().filter(|node| node.name == "response") {
        if let Some(status) = row.status()? {
            match status {
                401 | 403 => return Err(Error::Login),
                200 => (),
                _ => continue,
            }
        }
        let href = row.value("href")?.ok_or(Error::Invalid)?;
        let mut props = Vec::new();
        for part in row.children.iter().filter(|n| n.name == "propstat") {
            match part.status()?.ok_or(Error::Invalid)? {
                200 => props.push(part.one("prop")?.ok_or(Error::Invalid)?),
                401 | 403 => return Err(Error::Login),
                _ => (),
            }
        }
        if props.is_empty() {
            continue;
        }
        let property = |name: &str| {
            let mut matches = props
                .iter()
                .flat_map(|n| n.children.iter())
                .filter(|n| n.name == name);
            let value = matches.next();
            if matches.next().is_some() {
                return Err(Error::Invalid);
            }
            Ok(value)
        };
        let collection = property("resourcetype")?
            .map(|kind| kind.one("collection").map(|value| value.is_some()))
            .transpose()?;
        let Some((url, leaf)) = child(&owner.http, parent, &prefix, href)? else {
            if collection_seen || collection == Some(false) {
                return Err(Error::Invalid);
            }
            collection_seen = true;
            continue;
        };
        if entries.len() >= 2048 {
            return Err(Error::Budget);
        }
        if !seen.insert(leaf.clone()) {
            return Err(Error::Invalid);
        }
        let is_dir = collection.unwrap_or_else(|| url.path().ends_with('/'));
        let field = |name: &str| property(name)?.map(Node::scalar).transpose();
        let name = field("displayname")?
            .filter(|s| !s.is_empty())
            .unwrap_or(&leaf)
            .to_owned();
        validate_label(&name)?;
        let path = if directory.is_empty() {
            leaf
        } else {
            format!("{directory}/{leaf}")
        };
        let mut size = None;
        let mut file = None;
        if !is_dir {
            if url.path().ends_with('/') {
                return Err(Error::Invalid);
            }
            size = field("getcontentlength")?
                .filter(|s| !s.is_empty())
                .map(|s| s.parse::<u64>().map_err(|_| Error::Invalid))
                .transpose()?;
            let etag = field("getetag")?
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let key = blake3::hash(path.as_bytes()).to_hex().to_string();
            let episode = Episode {
                title: name.clone(),
                key: key.clone(),
                work: key.clone(),
                season: "default".into(),
                episode: key,
                cut: "original".into(),
                timeline_key: None,
                source_url: None,
                stream: Some(url),
                subtitle: None,
                danmaku: None,
                owner: owner.clone(),
            };
            file = Some(File {
                episode,
                etag,
                length: size,
            });
        }
        entries.push(DavEntry {
            name,
            path,
            is_dir,
            size,
            file,
        });
    }
    // A successful trial needs either the collection itself or a direct
    // child. An empty multistatus or only failed properties proves neither.
    if !collection_seen && entries.is_empty() {
        return Err(Error::Invalid);
    }
    associate_tracks(&mut entries);
    Ok(entries)
}

// Match only direct siblings from this validated listing. Keep the server's
// original URLs, including its escaping. Display labels are not identities.
fn associate_tracks(entries: &mut [DavEntry]) {
    #[derive(Default)]
    struct Group<'a> {
        videos: Vec<&'a mut Episode>,
        subtitles: Vec<&'a Url>,
        comments: Vec<&'a Url>,
    }

    let mut groups = HashMap::<&str, Group<'_>>::new();
    for entry in entries {
        let Some(file) = &mut entry.file else {
            continue;
        };
        let leaf = entry.path.rsplit('/').next().unwrap_or_default();
        let Some((stem, ext)) = leaf.rsplit_once('.') else {
            continue;
        };
        if stem.is_empty() {
            continue;
        }
        let episode = &mut file.episode;
        match ext.to_ascii_lowercase().as_str() {
            // Same video suffixes as the native directory reader.
            "mp4" | "m4v" | "mov" | "webm" | "mkv" | "avi" | "mpeg" | "mpg" | "ts" | "m2ts"
            | "ogv" => groups.entry(stem).or_default().videos.push(episode),
            "srt" => groups
                .entry(stem)
                .or_default()
                .subtitles
                .extend(episode.stream.as_ref()),
            "xml" => groups
                .entry(stem)
                .or_default()
                .comments
                .extend(episode.stream.as_ref()),
            _ => (),
        }
    }
    for mut group in groups.into_values() {
        let [video] = group.videos.as_mut_slice() else {
            continue;
        };
        if let [url] = group.subtitles.as_slice() {
            video.subtitle = Some((*url).clone());
        }
        if let [url] = group.comments.as_slice() {
            video.danmaku = Some((*url).clone());
        }
    }
}

#[derive(Default)]
struct Node {
    name: String,
    text: String,
    children: Vec<Node>,
}

impl Node {
    fn one(&self, name: &str) -> Result<Option<&Self>> {
        let mut children = self.children.iter().filter(|n| n.name == name);
        let first = children.next();
        if children.next().is_some() {
            return Err(Error::Invalid);
        }
        Ok(first)
    }

    fn scalar(&self) -> Result<&str> {
        if self.children.is_empty() {
            Ok(self.text.trim())
        } else {
            Err(Error::Invalid)
        }
    }

    fn value(&self, name: &str) -> Result<Option<&str>> {
        self.one(name)?.map(Self::scalar).transpose()
    }

    fn status(&self) -> Result<Option<u16>> {
        self.value("status")?
            .map(|s| {
                let mut fields = s.split_ascii_whitespace();
                if !fields.next().is_some_and(|f| f.starts_with("HTTP/")) {
                    return Err(Error::Invalid);
                }
                fields
                    .next()
                    .ok_or(Error::Invalid)?
                    .parse()
                    .map_err(|_| Error::Invalid)
            })
            .transpose()
    }
}

fn parse(bytes: &[u8]) -> Result<Node> {
    if bytes.len() > 4 << 20 {
        return Err(Error::Budget);
    }
    let mut reader = NsReader::from_str(std::str::from_utf8(bytes).map_err(|_| Error::Invalid)?);
    reader.config_mut().expand_empty_elements = true;
    reader.config_mut().check_comments = true;
    let mut stack = vec![Node::default()];
    let mut count = 0;
    loop {
        let first = reader.buffer_position() == 0;
        let (ns, event) = reader.read_resolved_event().map_err(|_| Error::Invalid)?;
        let node = stack.last_mut().ok_or(Error::Invalid)?;
        match event {
            Event::Decl(d) if first => {
                if d.encoding()
                    .transpose()
                    .map_err(|_| Error::Invalid)?
                    .is_some_and(|v| !v.eq_ignore_ascii_case(b"utf-8"))
                {
                    return Err(Error::Invalid);
                }
            }
            Event::Start(tag) => {
                count += 1;
                if count > 32_768 || stack.len() > 16 {
                    return Err(Error::Budget);
                }
                let name = match ns {
                    ResolveResult::Bound(ns) if ns.as_ref() == b"DAV:" => {
                        std::str::from_utf8(tag.local_name().as_ref())
                            .map_err(|_| Error::Invalid)?
                            .to_owned()
                    }
                    ResolveResult::Unknown(_) => return Err(Error::Invalid),
                    _ => String::new(),
                };
                stack.push(Node {
                    name,
                    ..Node::default()
                });
            }
            Event::End(_) => {
                let child = stack.pop().ok_or(Error::Invalid)?;
                stack.last_mut().ok_or(Error::Invalid)?.children.push(child);
            }
            Event::Text(t) => node.text.push_str(&t.decode().map_err(|_| Error::Invalid)?),
            Event::CData(t) => node.text.push_str(&t.decode().map_err(|_| Error::Invalid)?),
            Event::GeneralRef(r) => match r.resolve_char_ref().map_err(|_| Error::Invalid)? {
                Some(c) => node.text.push(c),
                None => node.text.push_str(
                    resolve_xml_entity(&r.decode().map_err(|_| Error::Invalid)?)
                        .ok_or(Error::Invalid)?,
                ),
            },
            Event::Comment(_) => (),
            Event::Eof if stack.len() == 1 => break,
            _ => return Err(Error::Invalid),
        }
    }
    let mut wrapper = stack.pop().ok_or(Error::Invalid)?;
    let root = wrapper.children.pop().ok_or(Error::Invalid)?;
    if !wrapper.children.is_empty() || !wrapper.text.trim().is_empty() || root.name != "multistatus"
    {
        return Err(Error::Invalid);
    }
    Ok(root)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Approval, Package};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use weft_media::WorkPriority;

    fn source(base: &str, dav: bool) -> Arc<Source> {
        let manifest = if dav {
            serde_json::json!({"id":"fixture","version":"1","type":"webdav","base":base})
        } else {
            serde_json::json!({
                "id":"fixture","version":"1","type":"http-json","base":base,
                "list":"/list","rows":"/items","map":{"key":"/id","title":"/name"}
            })
        };
        let package = Package::parse(&manifest.to_string(), None).unwrap();
        let digest = package.preview().digest.clone();
        package
            .approve(Approval {
                digest,
                instance: "fixture".into(),
                base: base.into(),
                allow_local: true,
                allow_post: false,
                scraper_id: None,
            })
            .unwrap()
    }

    fn row(href: &str, properties: &str) -> String {
        format!(
            r#"<D:response><D:href>{href}</D:href>
            <D:propstat><D:prop><D:displayname/></D:prop><D:status>HTTP/1.1 404 Missing</D:status></D:propstat>
            <D:propstat><D:prop>{properties}</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat>
            </D:response>"#
        )
    }

    fn document(rows: &str) -> String {
        format!(r#"<?xml version="1.0"?><D:multistatus xmlns:D="DAV:">{rows}</D:multistatus>"#)
    }

    #[tokio::test]
    async fn denies_unapproved_directory_and_outside_or_malformed_members() {
        let base = "http://127.0.0.1:1/root";
        let unapproved = source(base, false);
        assert!(matches!(unapproved.dav_list("").await, Err(Error::Denied)));
        let owner = source(base, true);
        for dir in ["..", "/absolute", "a/../b", "a\\b", "a//b"] {
            assert!(matches!(owner.dav_list(dir).await, Err(Error::Denied)));
        }
        let parent = collection(&owner.http, "").unwrap();
        for href in [
            "https://example.invalid/root/file",
            "//127.0.0.1:2/root/file",
            "/root2/wrong",
            "/root/a/b",
            "/root/a%2Fb",
            "/root/%5Cfile",
            "/root/%2E%2E/f",
            "/root/%ff",
            "/root/x?key=1",
            "/root/x#part",
            "/root/malformed%2",
        ] {
            let xml = document(&row(href, "<D:resourcetype/>"));
            assert!(listing(&owner, &parent, "", xml.as_bytes()).is_err());
        }
        for xml in [
            b"<multistatus/>".as_slice(),
            b"<multistatus xmlns='DAV:'>",
            b"\xff",
            b"<!DOCTYPE root><multistatus xmlns='DAV:'/>",
        ] {
            assert!(parse(xml).is_err());
        }
        let xml = document("<D:response><D:status>HTTP/1.1 403 Forbidden</D:status></D:response>");
        assert!(matches!(
            listing(&owner, &parent, "", xml.as_bytes()),
            Err(Error::Login)
        ));
        owner.disable().await;
        assert!(matches!(owner.dav_list("").await, Err(Error::Disabled)));
    }

    #[tokio::test]
    async fn absolute_hrefs_and_default_namespace_preserve_escaped_names() {
        let owner = source("http://127.0.0.1:1/library/", true);
        let parent = collection(&owner.http, "Season 1/extra").unwrap();
        assert_eq!(parent.path(), "/library/Season%201/extra/");
        let xml = br#"<multistatus xmlns="DAV:" xmlns:x="urn:other">
            <response><href>http://127.0.0.1:1/library/Season%201/extra/name%25%2B%26.mkv</href>
            <propstat><prop><resourcetype/><x:displayname>unrelated</x:displayname></prop>
            <status>HTTP/1.1 200 OK</status></propstat></response></multistatus>"#;
        let entries = listing(&owner, &parent, "Season 1/extra", xml).unwrap();
        assert_eq!(entries[0].name, "name%+&.mkv");
        assert_eq!(entries[0].path, "Season 1/extra/name%+&.mkv");
        assert_eq!(entries[0].size, None);
        let empty = document(&row(
            parent.path(),
            "<D:resourcetype><D:collection/></D:resourcetype>",
        ));
        assert!(
            listing(&owner, &parent, "Season 1/extra", empty.as_bytes())
                .unwrap()
                .is_empty()
        );
        assert!(listing(&owner, &parent, "Season 1/extra", document("").as_bytes()).is_err());
    }

    #[tokio::test]
    async fn ambiguous_and_lookalike_companions_are_not_selected() {
        let owner = source("http://127.0.0.1:1/media/", true);
        let parent = collection(&owner.http, "").unwrap();
        let rows = [
            "one.mp4",
            "one.mkv",
            "one.xml",
            "one.srt",
            "two.mov",
            "two.srt",
            "two.SRT",
            "two.xml",
            "three.webm",
            "three.XML",
            "three.xml",
            "three.srt",
            "four.mp4",
            "four.zh.srt",
            "Four.xml",
            "four.xml/",
            "four.mp4.srt",
            "five.jpg",
            "five.srt",
            "five.xml",
        ]
        .map(|href| row(href, "<D:displayname>four.srt</D:displayname>"))
        .concat();
        let entries = listing(&owner, &parent, "", document(&rows).as_bytes()).unwrap();
        for entry in &entries {
            let Some(episode) = entry.episode() else {
                assert!(entry.is_dir);
                assert_eq!(entry.path, "four.xml");
                continue;
            };
            assert_eq!(episode.subtitle.is_some(), entry.path == "three.webm");
            assert_eq!(episode.danmaku.is_some(), entry.path == "two.mov");
        }
    }

    #[tokio::test]
    async fn nested_original_uses_propfind_then_pinned_byte_ranges() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/media", listener.local_addr().unwrap());
        let owner = source(&base, true);
        let server = tokio::spawn(async move {
            let folder = "/media/%E5%89%A7%20+%25/";
            let original = format!("{folder}ep%231%3F.mp4");
            let collection = "<D:resourcetype><D:collection/></D:resourcetype>";
            let file = "<D:resourcetype/><D:getcontentlength>4</D:getcontentlength><D:getetag>&quot;v1&quot;</D:getetag><D:displayname>A &amp; B</D:displayname>";
            for i in [0, 0, 1, 2, 3, 4, 5, 6, 7] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut raw = Vec::new();
                while !raw.ends_with(b"\r\n\r\n") {
                    assert!(raw.len() < 16384);
                    raw.push(stream.read_u8().await.unwrap());
                }
                let headers = String::from_utf8(raw).unwrap();
                let request = headers.lines().next().unwrap();
                let lower = headers.to_ascii_lowercase();
                let (status, extra, body) = if i < 2 {
                    let path = if i == 0 { "/media/" } else { folder };
                    assert_eq!(request, format!("PROPFIND {path} HTTP/1.1"));
                    assert!(lower.contains("depth: 1\r\n"));
                    let length: usize = lower
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length: "))
                        .unwrap()
                        .parse()
                        .unwrap();
                    let mut body = vec![0; length];
                    stream.read_exact(&mut body).await.unwrap();
                    let member = if i == 0 {
                        row(folder, collection)
                    } else {
                        row("ep%231%3F.mp4", file)
                            + &row("ep%231%3F.SrT", "<D:displayname>other.srt</D:displayname>")
                            + &row("ep%231%3f.xml", "<D:displayname>other.xml</D:displayname>")
                            + &row("other.srt", "<D:displayname>ep#1?.srt</D:displayname>")
                            + &row("other.xml", "<D:displayname>ep#1?.xml</D:displayname>")
                    };
                    (
                        "207 Multi-Status",
                        String::new(),
                        document(&(row(path, collection) + &member)),
                    )
                } else if i == 5 {
                    assert_eq!(request, format!("GET {folder}ep%231%3F.SrT HTTP/1.1"));
                    (
                        "200 OK",
                        String::new(),
                        "1\n00:00:00,000 --> 00:00:01,000\nHello\n".into(),
                    )
                } else if i == 6 {
                    assert_eq!(request, format!("GET {folder}ep%231%3f.xml HTTP/1.1"));
                    (
                        "200 OK",
                        String::new(),
                        "<i><d p='1,1,25,0'>Hi</d></i>".into(),
                    )
                } else if i == 7 {
                    ("403 Forbidden", String::new(), String::new())
                } else {
                    assert_eq!(request, format!("GET {original} HTTP/1.1"));
                    let (range, body) = if i == 3 {
                        assert!(lower.contains("if-match: \"v1\"\r\n"));
                        ("2-3", "cd")
                    } else {
                        ("0-0", "a")
                    };
                    assert!(lower.contains(&format!("range: bytes={range}\r\n")));
                    let etag = if i == 4 { "v2" } else { "v1" };
                    (
                        "206 Partial Content",
                        format!("ETag: \"{etag}\"\r\nContent-Range: bytes {range}/4\r\n"),
                        body.into(),
                    )
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(resp.as_bytes()).await.unwrap();
            }
        });
        let slot = crate::Slot::default();
        slot.install(owner, crate::Trial::WebDav).await.unwrap();
        let owner = slot.current().await.unwrap();
        let dirs = owner.dav_list("").await.unwrap();
        assert_eq!(dirs.len(), 1);
        assert!(dirs[0].is_dir);
        assert!(dirs[0].episode().is_none());
        assert_eq!(dirs[0].path, "剧 +%");
        assert!(matches!(dirs[0].open().await, Err(Error::Unsupported)));
        let files = owner.dav_list(&dirs[0].path).await.unwrap();
        assert_eq!(files.len(), 5);
        let entry = &files[0];
        assert_eq!(entry.path, "剧 +%/ep#1?.mp4");
        assert_eq!(entry.name, "A & B");
        assert_eq!(entry.size, Some(4));
        let opened = entry.open().await.unwrap();
        let session = opened.session;
        let generation = session.snapshot().generation;
        let read = session
            .read_at(generation, 2, 2, WorkPriority::Visible)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(read.bytes().unwrap(), b"cd");
        drop(read);
        assert!(session.close().await.unwrap().first_error.is_none());
        assert!(matches!(entry.open().await, Err(Error::Unversioned)));
        let episode = entry.episode().unwrap();
        assert_eq!(
            episode.subtitle().await.unwrap().unwrap(),
            "1\n00:00:00,000 --> 00:00:01,000\nHello\n"
        );
        let track = episode.sidecar("clip").await.unwrap().unwrap();
        let mut timeline = crate::timeline::Timeline::new("clip").unwrap();
        timeline.set_track(track, 0).unwrap();
        assert_eq!(timeline.range("clip", 0, u64::MAX).unwrap()[0].text, "Hi");
        assert!(matches!(owner.dav_list("").await, Err(Error::Login)));
        server.await.unwrap();
        slot.disable().await;
        assert!(matches!(entry.open().await, Err(Error::Disabled)));
        assert!(matches!(episode.subtitle().await, Err(Error::Disabled)));
        assert!(matches!(
            episode.sidecar("clip").await,
            Err(Error::Disabled)
        ));
    }
}
