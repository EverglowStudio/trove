use super::*;
use unicode_normalization::UnicodeNormalization;

pub(super) struct Identity {
    pub id: String,
    pub kind: &'static str,
    pub workspace: String,
    pub provider: String,
    pub remote_key: Option<String>,
    pub subscription_id: String,
    pub source_id: String,
}
pub(crate) fn uuid(value: &str) -> Result<()> {
    let id =
        ::uuid::Uuid::parse_str(value).map_err(|_| Error::Invalid("canonical UUID required"))?;
    if id.to_string() != value || id.is_nil() {
        return Err(Error::Invalid("canonical nonnil UUID required"));
    }
    Ok(())
}
pub(crate) fn text(value: &str, max: usize) -> Result<()> {
    if value.is_empty() || value.len() > max || value.contains('\0') {
        return Err(Error::Invalid("empty, NUL-containing, or oversized text"));
    }
    Ok(())
}
pub(crate) fn node_id(value: &str) -> Result<()> {
    // Match the platform peer component rule; Store identities are owner-UUIDs.
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return Err(Error::Invalid("canonical node component required"));
    }
    Ok(())
}
pub(super) fn kind(value: &str) -> Result<()> {
    if !matches!(value, "account" | "source" | "subscription" | "association") {
        return Err(Error::Invalid("unknown record kind"));
    }
    Ok(())
}
pub(super) fn page(after: &str, limit: u32) -> Result<()> {
    if limit == 0 || limit > MAX_PAGE {
        return Err(Error::Invalid("page limit must be 1 through 128"));
    }
    if !after.is_empty() {
        uuid(after)?;
    }
    Ok(())
}
pub(super) fn record(value: &mut Record) -> Result<Identity> {
    let mut identity = Identity {
        id: String::new(),
        kind: "",
        workspace: String::new(),
        provider: String::new(),
        remote_key: None,
        subscription_id: String::new(),
        source_id: String::new(),
    };
    match value
        .value
        .as_mut()
        .ok_or(Error::Invalid("record variant required"))?
    {
        record::Value::Account(v) => {
            uuid(&v.id)?;
            text(&v.provider, 128)?;
            text(&v.remote_id, 1024)?;
            text(&v.label, 512)?;
            identity.id = v.id.clone();
            identity.kind = "account";
            identity.provider = v.provider.clone();
            identity.remote_key = Some(blake3::hash(v.remote_id.as_bytes()).to_hex().to_string());
        }
        record::Value::Source(v) => {
            uuid(&v.id)?;
            node_id(&v.execution_node_id)?;
            text(&v.workspace_id, 256)?;
            text(&v.provider, 128)?;
            text(&v.remote_id, 4096)?;
            text(&v.label, 512)?;
            v.entry_name = v.entry_name.nfc().collect();
            text(&v.entry_name, 512)?;
            if matches!(v.entry_name.as_str(), "." | "..") || v.entry_name.contains('/') {
                return Err(Error::Invalid("invalid entry name"));
            }
            if let Some(parent) = &v.parent_item_id {
                uuid(parent)?;
            }
            identity.id = v.id.clone();
            identity.kind = "source";
            identity.workspace = v.workspace_id.clone();
            identity.provider = v.provider.clone();
            identity.remote_key = Some(blake3::hash(v.remote_id.as_bytes()).to_hex().to_string());
        }
        record::Value::Subscription(v) => {
            if v.check_interval_seconds == Some(0)
                || v.first_check_at_ms.is_some_and(|time| time < 0)
            {
                return Err(Error::Invalid("invalid subscription schedule"));
            }
            uuid(&v.id)?;
            text(&v.workspace_id, 256)?;
            text(&v.label, 512)?;
            identity.id = v.id.clone();
            identity.kind = "subscription";
            identity.workspace = v.workspace_id.clone();
        }
        record::Value::Association(v) => {
            uuid(&v.id)?;
            uuid(&v.subscription_id)?;
            uuid(&v.source_id)?;
            identity.id = v.id.clone();
            identity.kind = "association";
            identity.subscription_id = v.subscription_id.clone();
            identity.source_id = v.source_id.clone();
            identity.remote_key = Some(
                blake3::hash(format!("{}:{}", v.subscription_id, v.source_id).as_bytes())
                    .to_hex()
                    .to_string(),
            );
        }
    }
    encode(value)?;
    Ok(identity)
}
pub(crate) fn encode<T: serde::Serialize>(value: &T) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::Schema)?;
    if bytes.len() > MAX_RECORD_BYTES {
        return Err(Error::Capacity);
    }
    Ok(bytes)
}
pub(crate) fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > MAX_RECORD_BYTES {
        return Err(Error::Schema);
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Schema)
}
pub(crate) fn json_context(bytes: &[u8]) -> Result<serde_json::Map<String, serde_json::Value>> {
    if bytes.is_empty() || bytes.len() > MAX_CONTEXT_BYTES {
        return Err(Error::Invalid("bounded context JSON required"));
    }
    let value: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|_| Error::Invalid("invalid context JSON"))?;
    let serde_json::Value::Object(value) = value else {
        return Err(Error::Invalid("context must be an object"));
    };
    if value.contains_key("route") {
        return Err(Error::Invalid("route must be selected explicitly"));
    }
    Ok(value)
}
