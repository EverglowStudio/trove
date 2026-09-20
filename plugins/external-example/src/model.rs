use serde::{Deserialize, Serialize};
use weft_plugin_sdk::{ConnectError, DiscoverRequest, Target};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    pub id: String,
    pub name: String,
    pub version: String,
    pub size: Option<u64>,
    pub directory: bool,
}

impl Entry {
    pub fn target(self) -> Result<Target, ConnectError> {
        if validate_id(&self.id).is_err()
            || !strong_etag(&self.version)
            || self.name.is_empty()
            || self.name.len() > 512
            || self.name.chars().any(char::is_control)
            || (self.directory && self.size.is_some())
            || (!self.directory && self.size.is_none())
        {
            return Err(ConnectError::data_loss("invalid directory entry"));
        }
        Ok(Target {
            id: self.id,
            display_name: self.name,
            version: self.version,
            size: self.size,
            directory: self.directory,
            ..Default::default()
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Page {
    pub entries: Vec<Entry>,
    pub next_cursor: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Cursor {
    base: String,
    directory: String,
    page_size: u32,
    token: String,
}

impl Cursor {
    pub fn decode(request: &DiscoverRequest, base: &str) -> Result<Option<String>, ConnectError> {
        if request.cursor.is_empty() {
            return Ok(None);
        }
        if request.cursor.len() > 8192 {
            return Err(ConnectError::invalid_argument("cursor exceeds 8 KiB"));
        }
        let cursor: Self = serde_json::from_slice(&request.cursor)
            .map_err(|_| ConnectError::invalid_argument("invalid directory cursor"))?;
        if cursor.base != base
            || cursor.directory != request.target
            || cursor.page_size != request.page_size
            || !valid_token(&cursor.token)
        {
            return Err(ConnectError::invalid_argument(
                "cursor belongs to a different query",
            ));
        }
        Ok(Some(cursor.token))
    }

    pub fn encode(
        request: &DiscoverRequest,
        base: &str,
        page: &Page,
        previous: Option<String>,
    ) -> Result<Vec<u8>, ConnectError> {
        let Some(token) = &page.next_cursor else {
            return Ok(Vec::new());
        };
        if !valid_token(token) || previous.as_ref() == Some(token) || page.entries.is_empty() {
            return Err(ConnectError::data_loss("directory cursor did not advance"));
        }
        let cursor = Self {
            base: base.into(),
            directory: request.target.clone(),
            page_size: request.page_size,
            token: token.clone(),
        };
        let encoded = serde_json::to_vec(&cursor)
            .map_err(|_| ConnectError::internal("cursor encoding failed"))?;
        if encoded.len() > 8192 {
            return Err(ConnectError::resource_exhausted("cursor exceeds 8 KiB"));
        }
        Ok(encoded)
    }
}

fn valid_token(value: &str) -> bool {
    !value.is_empty() && value.len() <= 1024 && !value.chars().any(char::is_control)
}

pub(crate) fn validate_id(value: &str) -> Result<(), ConnectError> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        return Err(ConnectError::invalid_argument(
            "identity must contain 1..=128 ASCII letters, digits, underscores or hyphens",
        ));
    }
    Ok(())
}

pub(crate) fn strong_etag(value: &str) -> bool {
    let bytes = value.as_bytes();
    (2..=256).contains(&bytes.len())
        && bytes[0] == b'"'
        && bytes[bytes.len() - 1] == b'"'
        && bytes[1..bytes.len() - 1]
            .iter()
            .all(|byte| *byte == 0x21 || (0x23..=0x7e).contains(byte))
}
