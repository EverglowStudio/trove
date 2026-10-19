//! Public page metadata queried through a host-owned route, without a capture.

use serde::{Deserialize, Serialize};

use crate::{Error, http_url, text};

pub const ACTION: &str = "trove.page.metadata.v1";
pub const MAX_REQUEST_BYTES: usize = 32 * 1024;
pub const MAX_METADATA_BYTES: usize = 64 * 1024;
pub const MAX_TITLE_CHARS: usize = 240;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageMetadataRequest {
    pub url: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageMetadata {
    pub url: String,
    pub title: String,
    pub title_source: TitleSource,
    pub source_key: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TitleSource {
    OpenGraph,
    Document,
}

impl PageMetadataRequest {
    pub fn validate(&self) -> Result<(), Error> {
        validate_url(&self.url)
    }

    pub fn parse(bytes: &[u8]) -> Result<Self, Error> {
        let value: Self = decode(bytes, MAX_REQUEST_BYTES)?;
        value.validate()?;
        Ok(value)
    }

    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        self.validate()?;
        encode(self, MAX_REQUEST_BYTES)
    }
}

impl PageMetadata {
    pub fn validate(&self) -> Result<(), Error> {
        validate_url(&self.url)?;
        if self.title.is_empty()
            || self.title.trim() != self.title
            || self.title.chars().any(char::is_control)
        {
            return Err(Error::Invalid);
        }
        if self.title.chars().count() > MAX_TITLE_CHARS {
            return Err(Error::Capacity);
        }
        if let Some(key) = &self.source_key {
            text(key, 512)?;
            if key.trim().is_empty() {
                return Err(Error::Invalid);
            }
        }
        Ok(())
    }

    pub fn parse(bytes: &[u8]) -> Result<Self, Error> {
        let value: Self = decode(bytes, MAX_METADATA_BYTES)?;
        value.validate()?;
        Ok(value)
    }

    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        self.validate()?;
        encode(self, MAX_METADATA_BYTES)
    }
}

fn validate_url(value: &str) -> Result<(), Error> {
    http_url(value)?;
    if value.chars().any(char::is_whitespace) {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8], limit: usize) -> Result<T, Error> {
    if bytes.len() > limit {
        return Err(Error::Capacity);
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Invalid)
}

fn encode(value: &impl Serialize, limit: usize) -> Result<Vec<u8>, Error> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::Invalid)?;
    if bytes.len() > limit {
        return Err(Error::Capacity);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closed_contract_and_public_http_url() {
        let request = PageMetadataRequest {
            url: "https://example.test/article".into(),
        };
        assert_eq!(
            PageMetadataRequest::parse(&request.encode().unwrap()).unwrap(),
            request
        );
        for json in [
            r#"{"url":"https://example.test/","capture":{}}"#,
            r#"{"url":"https://example.test/","headers":[]}"#,
            r#"{"url":"https://user:secret@example.test/"}"#,
            r#"{"url":"file:///tmp/article"}"#,
            r#"{"url":" https://example.test/"}"#,
        ] {
            assert!(PageMetadataRequest::parse(json.as_bytes()).is_err());
        }
        assert_eq!(
            PageMetadataRequest::parse(&vec![b' '; MAX_REQUEST_BYTES + 1]),
            Err(Error::Capacity)
        );
    }

    #[test]
    fn title_is_required_bounded_by_characters_and_has_a_known_source() {
        let mut metadata = PageMetadata {
            url: "https://example.test/article".into(),
            title: "题".repeat(MAX_TITLE_CHARS),
            title_source: TitleSource::OpenGraph,
            source_key: None,
        };
        let bytes = metadata.encode().unwrap();
        assert_eq!(PageMetadata::parse(&bytes).unwrap(), metadata);
        assert!(String::from_utf8(bytes).unwrap().contains("open_graph"));
        metadata.title.push('题');
        assert_eq!(metadata.validate(), Err(Error::Capacity));
        for title in ["", " ", " title", "title\n", "a\u{7}b"] {
            metadata.title = title.into();
            assert_eq!(metadata.validate(), Err(Error::Invalid));
        }
        for json in [
            r#"{"url":"https://example.test/","title":"title","title_source":"capture","source_key":null}"#,
            r#"{"url":"https://example.test/","title":"title","title_source":"document","headers":{}}"#,
        ] {
            assert_eq!(PageMetadata::parse(json.as_bytes()), Err(Error::Invalid));
        }
    }
}
