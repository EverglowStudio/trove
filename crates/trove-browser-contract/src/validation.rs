use std::{
    collections::HashSet,
    time::{SystemTime, UNIX_EPOCH},
};

use http::header::{HeaderName, HeaderValue};
use url::Url;

use crate::*;

pub fn unix_ms() -> Result<u64, Error> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Expired)?
        .as_millis()
        .try_into()
        .map_err(|_| Error::Expired)
}

pub fn text(value: &str, max: usize) -> Result<(), Error> {
    if value.is_empty() || value.len() > max || value.chars().any(char::is_control) {
        return Err(Error::Invalid);
    }
    Ok(())
}

/// HTTP is supported for explicit legacy sources and loopback fixtures. Redirects
/// may never downgrade HTTPS. Userinfo and non-network locators are rejected.
pub fn http_url(value: &str) -> Result<Url, Error> {
    text(value, MAX_URL_BYTES)?;
    let mut url = Url::parse(value).map_err(|_| Error::Invalid)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(Error::Invalid);
    }
    url.set_fragment(None);
    Ok(url)
}

impl Capture {
    /// Validate a live capture handoff against the receiver's current clock.
    pub fn validate(&self, now_ms: u64) -> Result<(), Error> {
        if self.version != VERSION {
            return Err(Error::Version);
        }
        if self.expires_at_ms <= now_ms || self.captured_at_ms > now_ms.saturating_add(30_000) {
            return Err(Error::Expired);
        }
        self.validate_structure()
    }

    /// Validate the recorded observation without asserting its current liveness.
    /// Account consumers must separately enforce provider, authorization and call
    /// scope. Capture intake must continue to use `validate` with the real clock.
    pub fn validate_structure(&self) -> Result<(), Error> {
        if self.version != VERSION {
            return Err(Error::Version);
        }
        if self.expires_at_ms <= self.captured_at_ms
            || self.expires_at_ms - self.captured_at_ms > MAX_LIFETIME_MS
        {
            return Err(Error::Expired);
        }
        for (value, limit) in [(&self.capture_id, 128), (&self.provider, 64)] {
            text(value, limit)?;
            if !value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            {
                return Err(Error::Invalid);
            }
        }
        let page_url = http_url(&self.page.url)?;
        if let Some(headers) = &self.page.headers {
            headers.validate(&page_url)?;
        }
        text(&self.page.title, 1024)?;
        validate_key(&self.page.source_key)?;
        if (self.media.is_empty() && self.provider == "browser") || self.media.len() > MAX_MEDIA {
            return Err(Error::Capacity);
        }
        // Generic captures cannot assert a site's business identity or site snapshot.
        if self.provider == "browser"
            && (self.page.source_key.is_some()
                || self.observed_snapshot.is_some()
                || self.media.iter().any(|media| media.source_key.is_some()))
        {
            return Err(Error::Invalid);
        }
        if let Some(metadata) = &self.page_metadata {
            metadata.validate()?;
        }
        if let Some(snapshot) = &self.observed_snapshot {
            snapshot.validate()?;
        }
        crate::snapshot::validate_selected_asset_ids(
            &self.selected_asset_ids,
            self.observed_snapshot.as_ref(),
        )?;
        let mut ids = HashSet::new();
        for media in &self.media {
            let url = http_url(&media.url)?;
            text(&media.display_name, 512)?;
            validate_key(&media.source_key)?;
            media.headers.validate(&url)?;
            if !ids.insert(media_id(self, media)?) {
                return Err(Error::Duplicate);
            }
        }
        Ok(())
    }
}

fn validate_key(key: &Option<String>) -> Result<(), Error> {
    if let Some(key) = key {
        text(key, 512)?;
    }
    Ok(())
}

impl ScopedHeaders {
    pub fn validate(&self, url: &Url) -> Result<(), Error> {
        if self.origin != url.origin().ascii_serialization() {
            return Err(Error::HeaderScope);
        }
        if self.values.len() > MAX_HEADERS {
            return Err(Error::Capacity);
        }
        let mut names = HashSet::new();
        let mut size = 0;
        for header in &self.values {
            let name =
                HeaderName::from_bytes(header.name.as_bytes()).map_err(|_| Error::HeaderScope)?;
            // Transport framing, cookies from responses, proxy controls and byte
            // validators are owned by Rust, never by captured page content.
            if matches!(
                name.as_str(),
                "host"
                    | "connection"
                    | "keep-alive"
                    | "transfer-encoding"
                    | "content-length"
                    | "content-encoding"
                    | "accept-encoding"
                    | "range"
                    | "te"
                    | "trailer"
                    | "upgrade"
                    | "set-cookie"
                    | "forwarded"
                    | "via"
            ) || name.as_str().starts_with("proxy-")
                || name.as_str().starts_with("if-")
                || name.as_str().starts_with("sec-")
                || name.as_str().starts_with("x-forwarded-")
                || !names.insert(name)
            {
                return Err(Error::HeaderScope);
            }
            text(&header.value, MAX_HEADER_BYTES)?;
            HeaderValue::from_str(&header.value).map_err(|_| Error::HeaderScope)?;
            size += header.name.len() + header.value.len();
            if size > MAX_HEADER_BYTES {
                return Err(Error::Capacity);
            }
        }
        Ok(())
    }
}
