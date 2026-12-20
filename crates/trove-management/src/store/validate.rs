use super::*;
use unicode_normalization::UnicodeNormalization;

pub(super) struct Identity {
    pub id: String,
    pub kind: &'static str,
    pub workspace: String,
    pub provider: String,
    pub remote_key: String,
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
    if !matches!(value, "account" | "source" | "subscription-provider-route") {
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
pub(crate) fn known_fields(message: &impl buffa::ExtensionSet) -> Result<()> {
    if !message.unknown_fields().is_empty() {
        return Err(Error::Invalid(
            "unknown management record or request fields",
        ));
    }
    Ok(())
}

pub(super) fn record(value: &mut Record) -> Result<Identity> {
    known_fields(value)?;
    let (id, kind, workspace, provider, remote) = match value
        .value
        .as_mut()
        .ok_or(Error::Invalid("record variant required"))?
    {
        record::Value::Account(v) => {
            uuid(&v.id)?;
            text(&v.provider, 128)?;
            text(&v.remote_id, 1024)?;
            text(&v.label, 512)?;
            (
                v.id.clone(),
                "account",
                String::new(),
                v.provider.clone(),
                &v.remote_id,
            )
        }
        record::Value::SubscriptionProviderRoute(v) => {
            known_fields(v.as_ref())?;
            uuid(&v.id)?;
            text(&v.workspace_id, 256)?;
            node_id(&v.provider)?;
            if matches!(v.provider.as_str(), "." | ".." | "weft.local-import") {
                return Err(Error::Invalid("network subscription provider required"));
            }
            if v.inherit == v.route.as_option().is_some() {
                return Err(Error::Invalid(
                    "select one network route or explicitly inherit",
                ));
            }
            if let Some(route) = v.route.as_option() {
                known_fields(route)?;
                match &route.selection {
                    Some(route_choice::Selection::Direct(true)) => {}
                    Some(route_choice::Selection::Node(id) | route_choice::Selection::Pool(id)) => {
                        weft_route::validate_route_id(id)
                            .map_err(|_| Error::Invalid("invalid subscription route identifier"))?;
                    }
                    _ => return Err(Error::Invalid("network subscription route required")),
                }
            }
            (
                v.id.clone(),
                "subscription-provider-route",
                v.workspace_id.clone(),
                v.provider.clone(),
                &v.provider,
            )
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
            (
                v.id.clone(),
                "source",
                v.workspace_id.clone(),
                v.provider.clone(),
                &v.remote_id,
            )
        }
    };
    Ok(Identity {
        id,
        kind,
        workspace,
        provider,
        remote_key: blake3::hash(remote.as_bytes()).to_hex().to_string(),
    })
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
    if value.contains_key("quality_account") || value.contains_key("quality_upgrade") {
        return Err(Error::Invalid("quality context is host owned"));
    }
    if value.contains_key("route") {
        return Err(Error::Invalid("route must be selected explicitly"));
    }
    Ok(value)
}

pub(crate) fn credential_context(
    bytes: &[u8],
) -> Result<serde_json::Map<String, serde_json::Value>> {
    let value = json_context(bytes)?;
    if value.contains_key(trove_core::library::catalog::SUBSCRIPTION_RUN_CONTEXT_KEY)
        || value.contains_key("retry_scan")
    {
        return Err(Error::Invalid(
            "account context must omit reserved subscription selectors",
        ));
    }
    Ok(value)
}
