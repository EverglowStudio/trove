mod directory;
mod hls;
mod recovery;
pub(super) use directory::Directory;

use super::{Approval, Error, Result};
use reqwest::{Client, RequestBuilder, Response, StatusCode, Url, dns, header::*};
use serde_json::Value;
use std::{net::IpAddr, sync::Arc, time::Duration};
use tokio::sync::RwLock;
use trove_media_script::{CancellationToken, HttpRequest, ScriptError};
use weft_media::{
    BoxFuture, MediaError, MediaResult, MediaSession, RangeResponse, RangeUpstream, ReadChannel,
    Representation, SourceDescriptor, SourceIdentity, VersionedRangeSource,
};

/// Supplied separately by the account owner, absent from manifests, debug output and script input.
pub enum Credential {
    ApiKey(String),
    Bearer(String),
    Basic { username: String, password: String },
}

pub(super) struct Transport {
    client: Client,
    public_client: Client,
    media_hosts: Vec<String>,
    base: Url,
    post: bool,
    cancel: CancellationToken,
    pending: RwLock<()>,
    // Keep instance and operation budgets separate. A rate-limited
    // comment endpoint cannot delay video reads, subtitles or browsing.
    json_retry: RetryWindow,
    sidecar_retry: RetryWindow,
}

#[derive(Default)]
struct RetryWindow(std::sync::Mutex<Option<tokio::time::Instant>>);

impl RetryWindow {
    async fn send(&self, request: RequestBuilder) -> Result<Response> {
        if self
            .0
            .lock()
            .expect("retry window")
            .is_some_and(|t| t > tokio::time::Instant::now())
        {
            return Err(Error::Limited);
        }
        let response = request.send().await.map_err(|_| Error::Transport)?;
        match response.status() {
            StatusCode::OK => Ok(response),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Err(Error::Login),
            StatusCode::TOO_MANY_REQUESTS => {
                let seconds = response
                    .headers()
                    .get(RETRY_AFTER)
                    .and_then(|h| h.to_str().ok())
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(60)
                    .clamp(1, 24 * 60 * 60);
                let next = tokio::time::Instant::now() + Duration::from_secs(seconds);
                let mut until = self.0.lock().expect("retry window");
                *until = Some(until.map_or(next, |old| old.max(next)));
                Err(Error::Limited)
            }
            _ => Err(Error::Transport),
        }
    }
}

// Check every address used to establish a connection, including fresh DNS responses.
struct Resolver(bool);

fn public(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(v) => {
            !(v.is_private()
                || v.is_loopback()
                || v.is_link_local()
                || v.is_unspecified()
                || v.is_broadcast()
                || v.is_multicast()
                || v.is_documentation()
                || matches!(
                    v.octets(),
                    [0, ..] | [100, 64..=127, ..] | [198, 18..=19, ..] | [240..=255, ..]
                ))
        }
        IpAddr::V6(v) => (v.segments()[0] & 0xe000) == 0x2000 && !v.is_multicast(),
    }
}

impl dns::Resolve for Resolver {
    fn resolve(&self, name: dns::Name) -> dns::Resolving {
        let local = self.0;
        Box::pin(async move {
            let addrs = tokio::net::lookup_host((name.as_str(), 0))
                .await?
                .filter(move |addr| local || public(addr.ip()))
                .collect::<Vec<_>>();
            Ok(Box::new(addrs.into_iter()) as dns::Addrs)
        })
    }
}

fn valid(url: &Url) -> bool {
    url.username().is_empty()
        && url.password().is_none()
        && url.host().is_some()
        && url.fragment().is_none()
        && url.as_str().len() <= 8192
}

fn header(resp: &Response, name: HeaderName) -> Result<Option<String>> {
    let mut values = resp.headers().get_all(name).iter();
    let first = values
        .next()
        .map(|v| v.to_str().map(str::to_owned))
        .transpose()
        .map_err(|_| Error::Invalid)?;
    if values.next().is_some() {
        return Err(Error::Invalid);
    }
    Ok(first)
}

async fn bounded(mut resp: Response, cap: usize) -> Result<Vec<u8>> {
    if header(&resp, CONTENT_ENCODING)?.is_some_and(|s| !s.eq_ignore_ascii_case("identity")) {
        return Err(Error::Invalid);
    }
    let declared = resp.content_length().unwrap_or_default();
    if declared > cap as u64 {
        return Err(Error::Budget);
    }
    // In particular, a validated range must fit its exact session reservation.
    let mut bytes = Vec::with_capacity(declared as usize);
    while let Some(chunk) = resp.chunk().await.map_err(|_| Error::Transport)? {
        if chunk.len() > cap - bytes.len() {
            return Err(Error::Budget);
        }
        bytes.extend_from_slice(&chunk)
    }
    Ok(bytes)
}

impl Transport {
    pub(super) fn new(
        grant: &Approval,
        domains: &[String],
        cancel: CancellationToken,
        credential: Option<Credential>,
    ) -> Result<Self> {
        let base = Url::parse(&grant.base).map_err(|_| Error::Invalid)?;
        if !valid(&base)
            || base.query().is_some()
            || !(base.scheme() == "https" || (base.scheme() == "http" && grant.allow_local))
            || (!domains.is_empty() && !domains.iter().any(|d| Some(d.as_str()) == base.host_str()))
        {
            return Err(Error::Denied);
        }
        let ip = match base.host() {
            Some(url::Host::Ipv4(v)) => Some(IpAddr::V4(v)),
            Some(url::Host::Ipv6(v)) => Some(IpAddr::V6(v)),
            _ => None,
        };
        if !grant.allow_local && ip.is_some_and(|v| !public(v)) {
            return Err(Error::Denied);
        }
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
        if let Some(credential) = credential {
            let (name, value) = match credential {
                Credential::ApiKey(key) => (HeaderName::from_static("apikey"), key),
                Credential::Bearer(token) => (AUTHORIZATION, format!("Bearer {token}")),
                Credential::Basic { username, password } => {
                    use base64::Engine;
                    if username.is_empty() || username.contains(':') || password.is_empty() {
                        return Err(Error::Invalid);
                    }
                    let encoded = base64::engine::general_purpose::STANDARD
                        .encode(format!("{username}:{password}"));
                    (AUTHORIZATION, format!("Basic {encoded}"))
                }
            };
            let mut value = HeaderValue::from_str(&value).map_err(|_| Error::Invalid)?;
            value.set_sensitive(true);
            headers.insert(name, value);
        }
        let build = |local| {
            Client::builder()
                .user_agent("Trove/1.0")
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .no_gzip()
                .no_brotli()
                .no_deflate()
                .no_zstd()
                .dns_resolver(Arc::new(Resolver(local)))
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(15))
        };
        let client = build(grant.allow_local)
            .default_headers(headers)
            .build()
            .map_err(|_| Error::Transport)?;
        // An explicitly declared CDN receives neither the origin credentials nor LAN access.
        let public_client = build(false).build().map_err(|_| Error::Transport)?;
        Ok(Self {
            public_client,
            media_hosts: domains.to_vec(),
            base,
            post: grant.allow_post,
            client,
            cancel,
            pending: RwLock::new(()),
            json_retry: Default::default(),
            sidecar_retry: Default::default(),
        })
    }

    pub(super) fn base(&self) -> &str {
        self.base.as_str()
    }

    pub(super) fn address(&self, relative: &str) -> Result<Url> {
        let url = self.base.join(relative).map_err(|_| Error::Invalid)?;
        if !valid(&url) || url.origin() != self.base.origin() {
            return Err(Error::Denied);
        }
        Ok(url)
    }

    pub(super) async fn drain(&self) {
        drop(self.pending.write().await);
    }

    pub(super) fn media_address(&self, path: &str) -> Result<Url> {
        let url = self.base.join(path).map_err(|_| Error::Invalid)?;
        if !valid(&url) {
            return Err(Error::Denied);
        }
        if url.origin() == self.base.origin() {
            return Ok(url);
        }
        if url.scheme() == "https"
            && url.port().is_none()
            && matches!(url.host(), Some(url::Host::Domain(_)))
            && self
                .media_hosts
                .iter()
                .any(|d| Some(d.as_str()) == url.host_str())
        {
            return Ok(url);
        }
        Err(Error::Denied)
    }

    async fn run<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        let _busy = self.pending.read().await;
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => Err(Error::Disabled),
            result = work => result,
        }
    }

    async fn value(&self, req: RequestBuilder) -> Result<Value> {
        self.run(async {
            let resp = self.json_retry.send(req).await?;
            serde_json::from_slice(&bounded(resp, 1 << 20).await?).map_err(|_| Error::Invalid)
        })
        .await
    }

    pub(super) async fn json(&self, path: &str) -> Result<Value> {
        self.value(self.client.get(self.address(path)?)).await
    }

    pub(super) async fn sidecar(&self, path: &str) -> Result<Vec<u8>> {
        let request = self.client.get(self.address(path)?);
        self.run(async {
            let resp = self.sidecar_retry.send(request).await?;
            bounded(resp, super::timeline::MAX_XML_BYTES).await
        })
        .await
    }

    pub(super) async fn text(&self, path: &str, limit: usize) -> Result<String> {
        let url = self.address(path)?;
        self.run(async {
            let resp = self
                .client
                .get(url)
                .send()
                .await
                .map_err(|_| Error::Transport)?;
            if resp.status() != StatusCode::OK {
                return Err(Error::Transport);
            }
            String::from_utf8(bounded(resp, limit).await?).map_err(|_| Error::Invalid)
        })
        .await
    }

    pub(super) async fn propfind(&self, path: &str) -> Result<Vec<u8>> {
        let url = self.address(path)?;
        self.run(async {
            let method=reqwest::Method::from_bytes(b"PROPFIND").map_err(|_|Error::Invalid)?;
            let resp=self.client.request(method,url).header("depth","1").header(CONTENT_TYPE,"application/xml")
                .body(r#"<propfind xmlns="DAV:"><prop><displayname/><resourcetype/><getcontentlength/><getetag/></prop></propfind>"#)
                .send().await.map_err(|_|Error::Transport)?;
            match resp.status().as_u16(){
                207=>bounded(resp,4<<20).await,
                401|403=>Err(Error::Login),
                429=>Err(Error::Limited),
                _=>Err(Error::Transport),
            }
        }).await
    }

    pub(super) async fn script(
        &self,
        request: HttpRequest,
        directory: Option<&Directory>,
    ) -> std::result::Result<Value, ScriptError> {
        let mut url = self
            .address(&request.url)
            .map_err(|_| ScriptError::Denied)?;
        let options = request.options.as_object().ok_or(ScriptError::Denied)?;
        let response = match request.method {
            "GET" if directory.is_none() && options.keys().all(|k| k == "query") => {
                if let Some(query) = options.get("query") {
                    for (key, v) in query.as_object().ok_or(ScriptError::Denied)? {
                        let value = match v {
                            Value::String(s) => s.clone(),
                            Value::Number(_) | Value::Bool(_) => v.to_string(),
                            _ => return Err(ScriptError::Denied),
                        };
                        url.query_pairs_mut().append_pair(key, &value);
                    }
                }
                if !valid(&url) {
                    return Err(ScriptError::Limit);
                }
                self.value(self.client.get(url)).await
            }
            "POST" if self.post && options.len() == 1 && options.contains_key("body") => {
                let body = &options["body"];
                match directory {
                    Some(policy) if body.is_object() => policy.query(self, url, body).await,
                    Some(_) => return Err(ScriptError::Denied),
                    None => self.value(self.client.post(url).json(body)).await,
                }
            }
            _ => return Err(ScriptError::Denied),
        };
        response.map_err(|e| match e {
            Error::Denied => ScriptError::Denied,
            Error::Disabled => ScriptError::Cancelled,
            Error::Budget => ScriptError::Limit,
            _ => ScriptError::Http,
        })
    }

    fn range_request(&self, url: &Url, start: u64, end: u64) -> RequestBuilder {
        let client = if url.origin() == self.base.origin() {
            &self.client
        } else {
            &self.public_client
        };
        client
            .get(url.clone())
            .header(ACCEPT_ENCODING, "identity")
            .header(RANGE, format!("bytes={start}-{end}"))
    }

    async fn probe(&self, url: &Url, etag: Option<&str>) -> Result<RangeResponse> {
        self.run(async {
            let mut req = self.range_request(url, 0, 0);
            if let Some(tag) = etag {
                req = req.header(IF_MATCH, tag);
            }
            let resp = req.send().await.map_err(|_| Error::Transport)?;
            let status = resp.status().as_u16();
            if status != 206 {
                return Ok(RangeResponse {
                    status,
                    content_range: None,
                    content_length: None,
                    revision: None,
                    bytes: Default::default(),
                });
            }
            let revision = header(&resp, ETAG)?;
            let content_range = header(&resp, CONTENT_RANGE)?;
            let content_length = header(&resp, CONTENT_LENGTH)?.and_then(|s| s.parse::<u64>().ok());
            let bytes = bounded(resp, 1).await?.into();
            Ok(RangeResponse {
                status,
                content_range,
                content_length,
                revision,
                bytes,
            })
        })
        .await
    }

    async fn pin_revision(&self, url: &Url) -> Result<(u64, String)> {
        let probe = self.probe(url, None).await?;
        match probe.status {
            401 | 403 => return Err(Error::Login),
            429 => return Err(Error::Limited),
            206 if probe.content_length == Some(1) && probe.bytes.len() == 1 => (),
            _ => return Err(Error::Unversioned),
        }
        let size = probe
            .content_range
            .as_deref()
            .and_then(|s| s.strip_prefix("bytes 0-0/"))
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|n| *n > 0 && *n <= i64::MAX as u64)
            .ok_or(Error::Unversioned)?;
        if probe.content_range != Some(format!("bytes 0-0/{size}")) {
            return Err(Error::Unversioned);
        }
        let version = probe
            .revision
            .filter(|v| {
                (3..=512).contains(&v.len())
                    && v.starts_with('"')
                    && v.ends_with('"')
                    && v[1..v.len() - 1]
                        .bytes()
                        .all(|b| b > 32 && b != b'"' && b != 127)
            })
            .ok_or(Error::Unversioned)?;
        Ok((size, version))
    }

    pub(super) async fn media(
        self: &Arc<Self>,
        url: Url,
        source_id: &str,
        download: Option<directory::Download>,
    ) -> Result<Arc<MediaSession>> {
        if url
            .path()
            .rsplit_once('.')
            .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("m3u8"))
        {
            return self.hls(url, source_id).await;
        }
        let (size, version) = self.pin_revision(&url).await?;
        let desc = SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: source_id.to_owned(),
                version: version.clone(),
            },
            channel: if download.is_some() {
                ReadChannel::Renewable {
                    channel_id: source_id.to_owned(),
                }
            } else {
                ReadChannel::Pinned
            },
            representation: Representation::Original,
            size,
        };
        let upstream = Arc::new(Remote {
            http: self.clone(),
            url: RwLock::new(url),
            size,
            renewal: download.map(|request| Box::new((request, desc.clone()))),
            version,
        });
        let source = VersionedRangeSource::new(desc, upstream).map_err(|_| Error::Invalid)?;
        MediaSession::open(Arc::new(source)).map_err(|_| Error::Transport)
    }
}

struct Remote {
    http: Arc<Transport>,
    url: RwLock<Url>,
    size: u64,
    renewal: Option<Box<(directory::Download, SourceDescriptor)>>,
    version: String,
}

fn media_error(error: Error) -> MediaError {
    match error {
        Error::Disabled => MediaError::Cancelled,
        Error::Budget | Error::Invalid => MediaError::Integrity,
        _ => MediaError::Io,
    }
}

impl RangeUpstream for Remote {
    fn read_range(
        &self,
        offset: u64,
        length: usize,
        cancel: weft_media::CancellationToken,
    ) -> BoxFuture<'_, MediaResult<RangeResponse>> {
        Box::pin(async move {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => Err(MediaError::Cancelled),
                result = self.http.run(self.recover_range(offset, length)) => result.map_err(media_error),
            }
        })
    }

    fn renew(
        &self,
        cancel: weft_media::CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceDescriptor>> {
        Box::pin(async move {
            let (download, descriptor) = self.renewal.as_deref().ok_or(MediaError::Unsupported)?;
            tokio::select! {
                biased;
                _ = cancel.cancelled() => Err(MediaError::Cancelled),
                _ = self.http.cancel.cancelled() => Err(MediaError::Cancelled),
                result = async {
                    let url = download.fetch(&self.http).await.map_err(media_error)?;
                    if url.origin() != self.url.read().await.origin() {
                        return Err(MediaError::SourceChanged);
                    }
                    // Validate before publishing the new address to concurrent readers.
                    let probe = self.http.probe(&url, Some(&self.version)).await.map_err(media_error)?;
                    if probe.status != 206
                        || probe.revision.as_ref() != Some(&self.version)
                        || probe.content_range != Some(format!("bytes 0-0/{}", descriptor.size))
                        || probe.content_length != Some(1)
                        || probe.bytes.len() != 1
                    {
                        return Err(MediaError::SourceChanged);
                    }
                    let mut current = self.url.write().await;
                    if cancel.is_cancelled() || self.http.cancel.is_cancelled() {
                        return Err(MediaError::Cancelled);
                    }
                    *current = url;
                    Ok(descriptor.clone())
                } => result,
            }
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async { Ok(()) })
    }
}
