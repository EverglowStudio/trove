//! Generic JSON sidecar parser (`trove.sidecar.v1` and configurable JSON Pointer
//! `SidecarFieldMap`), capped at 1 MiB and nesting depth `<= 16`.

use super::{
    MAX_GENERIC_JSON_BYTES, MAX_SIDECAR_JSON_DEPTH, ParsedSidecarAuthor, ParsedSidecarMetadata,
    ParsedSidecarTag, SidecarCollectionBudget, SidecarFormat, apply_summary_and_body,
    check_json_depth, epoch_number_to_ms, parse_flexible_timestamp, parse_namespaced_tag,
    validate_shared_tag_namespace,
};
use crate::library::catalog::identity::LocalPromotionEvidence;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use weft_core::ConnectError;

/// Explicit schema marker for canonical generic JSON sidecars.
pub const GENERIC_SIDECAR_SCHEMA_V1: &str = "trove.sidecar.v1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TroveSidecarV1 {
    schema: String,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    aliases: Vec<String>,
    #[serde(default)]
    summary: Option<String>,
    #[serde(default)]
    body_text: Option<String>,
    #[serde(default)]
    body_format: Option<String>,
    #[serde(default)]
    published_at: Option<String>,
    #[serde(default)]
    published_ms: Option<i64>,
    #[serde(default)]
    downloaded_ms: Option<i64>,
    #[serde(default)]
    source_url: Option<String>,
    #[serde(default)]
    collection: Option<String>,
    #[serde(default)]
    authors: Vec<ParsedSidecarAuthor>,
    #[serde(default)]
    tags: Vec<ParsedSidecarTag>,
    #[serde(default)]
    evidence: LocalPromotionEvidence,
    #[serde(default)]
    ext: Map<String, Value>,
}

/// Configurable RFC 6901 JSON Pointer field map for extracting `ParsedSidecarMetadata`
/// from arbitrary generic JSON sidecars.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SidecarFieldMap {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aliases: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authors: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_author_role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub download_client: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_hash: Option<String>,
    /// Map of destination `trove:ext` key -> RFC 6901 JSON Pointer in source JSON.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub ext_fields: BTreeMap<String, String>,
}

impl SidecarFieldMap {
    fn validate(&self) -> Result<(), ConnectError> {
        for ptr in [
            &self.title,
            &self.aliases,
            &self.summary,
            &self.body_text,
            &self.body_format,
            &self.published,
            &self.source_url,
            &self.collection,
            &self.authors,
            &self.tags,
            &self.download_client,
            &self.original_name,
            &self.content_hash,
        ]
        .into_iter()
        .flatten()
        .chain(self.ext_fields.values())
        {
            validate_json_pointer(ptr)?;
        }
        Ok(())
    }
}

fn validate_json_pointer(pointer: &str) -> Result<(), ConnectError> {
    if !pointer.is_empty() && !pointer.starts_with('/') {
        return Err(ConnectError::invalid_argument(format!(
            "invalid JSON Pointer '{pointer}': must start with '/'"
        )));
    }
    if pointer.contains('\0') || pointer.len() > 512 {
        return Err(ConnectError::invalid_argument("invalid JSON Pointer"));
    }
    Ok(())
}

/// Parse a canonical `trove.sidecar.v1` generic JSON sidecar from raw bytes.
pub fn parse_generic_json(bytes: &[u8]) -> Result<ParsedSidecarMetadata, ConnectError> {
    validate_generic_json_envelope(bytes)?;
    let parsed: TroveSidecarV1 = serde_json::from_slice(bytes)
        .map_err(|_| ConnectError::invalid_argument("invalid trove.sidecar.v1 JSON"))?;
    if parsed.schema != GENERIC_SIDECAR_SCHEMA_V1 {
        return Err(ConnectError::invalid_argument(format!(
            "unsupported generic sidecar schema '{}'; expected '{GENERIC_SIDECAR_SCHEMA_V1}'",
            parsed.schema
        )));
    }

    let mut out = ParsedSidecarMetadata {
        format: Some(SidecarFormat::GenericJson),
        title: parsed.title,
        aliases: parsed.aliases,
        summary: None,
        body_text: None,
        body_format: parsed.body_format,
        published_ms: parsed.published_ms,
        published_at: parsed.published_at.clone(),
        downloaded_ms: parsed.downloaded_ms,
        source_url: parsed.source_url,
        collection: parsed.collection,
        authors: parsed.authors,
        tags: parsed.tags,
        evidence: parsed.evidence,
        ext: parsed.ext,
    };
    if out.published_ms.is_none()
        && let Some(raw_date) = parsed.published_at.as_deref()
        && let Some((ms, norm)) = parse_flexible_timestamp(raw_date)
    {
        out.published_ms = ms;
        out.published_at = Some(norm);
    }
    apply_summary_and_body(&mut out, parsed.summary, parsed.body_text);
    out.validate_and_finalize()?;
    Ok(out)
}

/// Parse an arbitrary generic JSON sidecar using a caller-supplied RFC 6901
/// `SidecarFieldMap`, enforcing 1 MiB size, depth `<= 16`, and privacy gates.
pub fn parse_generic_json_with_map(
    bytes: &[u8],
    map: &SidecarFieldMap,
) -> Result<ParsedSidecarMetadata, ConnectError> {
    map.validate()?;
    validate_generic_json_envelope(bytes)?;

    let root: Value = serde_json::from_slice(bytes)
        .map_err(|_| ConnectError::invalid_argument("invalid generic JSON sidecar"))?;
    if !root.is_object() {
        return Err(ConnectError::invalid_argument(
            "generic JSON sidecar root must be a JSON object",
        ));
    }

    let mut out = ParsedSidecarMetadata {
        format: Some(SidecarFormat::GenericJson),
        ..ParsedSidecarMetadata::default()
    };
    let mut budget = SidecarCollectionBudget::default();

    out.title = ptr_string(&root, map.title.as_deref());
    if let Some(val) = ptr_value(&root, map.aliases.as_deref()) {
        match val {
            Value::String(s) => budget.push_alias(&mut out, s.clone())?,
            Value::Array(items) => {
                for item in items {
                    if let Some(s) = item.as_str() {
                        budget.push_alias(&mut out, s.to_owned())?;
                    }
                }
            }
            _ => {}
        }
    }

    let summary = ptr_string(&root, map.summary.as_deref());
    let body = ptr_string(&root, map.body_text.as_deref());
    apply_summary_and_body(&mut out, summary, body);

    out.body_format = ptr_string(&root, map.body_format.as_deref());
    out.source_url = ptr_string(&root, map.source_url.as_deref());
    out.collection = ptr_string(&root, map.collection.as_deref());

    if let Some(val) = ptr_value(&root, map.published.as_deref()) {
        match val {
            Value::String(s) => {
                if let Some((ms, norm)) = parse_flexible_timestamp(s) {
                    out.published_ms = ms;
                    out.published_at = Some(norm);
                }
            }
            Value::Number(_) => {
                out.published_ms = epoch_number_to_ms(val);
            }
            _ => {}
        }
    }

    let default_role = map
        .default_author_role
        .as_deref()
        .unwrap_or("author");
    if let Some(val) = ptr_value(&root, map.authors.as_deref()) {
        extract_mapped_authors(val, default_role, &mut out, &mut budget)?;
    }
    if let Some(val) = ptr_value(&root, map.tags.as_deref()) {
        extract_mapped_tags(val, &mut out, &mut budget)?;
    }

    out.evidence.download_client = ptr_string(&root, map.download_client.as_deref());
    out.evidence.original_name = ptr_string(&root, map.original_name.as_deref());
    out.evidence.content_hash = ptr_string(&root, map.content_hash.as_deref());

    for (ext_key, pointer) in &map.ext_fields {
        if let Some(val) = root.pointer(pointer)
            && !val.is_null()
        {
            budget.insert_ext(&mut out, ext_key.clone(), val.clone())?;
        }
    }

    out.validate_and_finalize()?;
    Ok(out)
}

fn validate_generic_json_envelope(bytes: &[u8]) -> Result<(), ConnectError> {
    if bytes.is_empty() {
        return Err(ConnectError::invalid_argument(
            "generic JSON sidecar is empty",
        ));
    }
    if bytes.len() > MAX_GENERIC_JSON_BYTES {
        return Err(ConnectError::invalid_argument(format!(
            "generic JSON sidecar exceeds maximum size of {MAX_GENERIC_JSON_BYTES} bytes"
        )));
    }
    check_json_depth(bytes, MAX_SIDECAR_JSON_DEPTH, "generic JSON sidecar")
}

fn ptr_value<'a>(root: &'a Value, pointer: Option<&str>) -> Option<&'a Value> {
    root.pointer(pointer?)
}

fn ptr_string(root: &Value, pointer: Option<&str>) -> Option<String> {
    let val = ptr_value(root, pointer)?;
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        }
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn extract_mapped_authors(
    val: &Value,
    default_role: &str,
    out: &mut ParsedSidecarMetadata,
    budget: &mut SidecarCollectionBudget,
) -> Result<(), ConnectError> {
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                budget.push_author(
                    out,
                    ParsedSidecarAuthor {
                        name: trimmed.to_owned(),
                        role: default_role.into(),
                        external_id: None,
                        source_url: None,
                        aliases: Vec::new(),
                    },
                )?;
            }
        }
        Value::Array(items) => {
            for item in items {
                extract_mapped_authors(item, default_role, out, budget)?;
            }
        }
        Value::Object(map) => {
            if let Some(name) = map
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let role = map
                    .get("role")
                    .and_then(Value::as_str)
                    .unwrap_or(default_role)
                    .to_owned();
                let external_id = map.get("external_id").or_else(|| map.get("id")).and_then(|v| {
                    match v {
                        Value::String(s) => Some(s.clone()),
                        Value::Number(n) => Some(n.to_string()),
                        _ => None,
                    }
                });
                let source_url = map
                    .get("source_url")
                    .or_else(|| map.get("url"))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                budget.push_author(
                    out,
                    ParsedSidecarAuthor {
                        name: name.to_owned(),
                        role,
                        external_id,
                        source_url,
                        aliases: Vec::new(),
                    },
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn extract_mapped_tags(
    val: &Value,
    out: &mut ParsedSidecarMetadata,
    budget: &mut SidecarCollectionBudget,
) -> Result<(), ConnectError> {
    match val {
        Value::String(s) => {
            for piece in s.split(',') {
                if let Some(tag) = parse_namespaced_tag(piece, None) {
                    budget.push_tag(out, tag)?;
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                match item {
                    Value::String(s) => {
                        if let Some(tag) = parse_namespaced_tag(s, None) {
                            budget.push_tag(out, tag)?;
                        }
                    }
                    Value::Object(map) => {
                        if let Some(name) = map.get("name").and_then(Value::as_str) {
                            let ns = match map.get("namespace").and_then(Value::as_str) {
                                Some(raw) => validate_shared_tag_namespace(raw)?,
                                None => None,
                            };
                            budget.push_tag(
                                out,
                                ParsedSidecarTag {
                                    name: name.to_owned(),
                                    namespace: ns,
                                },
                            )?;
                        }
                    }
                    _ => {}
                }
            }
        }
        Value::Object(map) => {
            for (ns, entry) in map {
                // Validate shared namespace ONCE BEFORE expanding per-tag entries.
                let validated_ns = validate_shared_tag_namespace(ns)?;
                match entry {
                    Value::Array(arr) => {
                        for item in arr {
                            if let Some(name) = item.as_str() {
                                budget.push_tag(
                                    out,
                                    ParsedSidecarTag {
                                        name: name.to_owned(),
                                        namespace: validated_ns.clone(),
                                    },
                                )?;
                            }
                        }
                    }
                    Value::String(csv) => {
                        for piece in csv.split(',') {
                            let piece = piece.trim();
                            if !piece.is_empty() {
                                budget.push_tag(
                                    out,
                                    ParsedSidecarTag {
                                        name: piece.to_owned(),
                                        namespace: validated_ns.clone(),
                                    },
                                )?;
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
    Ok(())
}
