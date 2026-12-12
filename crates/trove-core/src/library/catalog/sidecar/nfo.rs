//! Kodi / Jellyfin `.nfo` XML sidecar parser.
//!
//! Hardened against XXE/entity bombs (UTF-8/16/32 BOM-aware pre-parse rejection
//! of `<!DOCTYPE` and `<!ENTITY`), capped at 1 MiB, rejects conflicting multi-ID
//! nodes, and enforces path-confined relative art references.

use super::{
    MAX_NFO_BYTES, ParsedSidecarAuthor, ParsedSidecarMetadata, ParsedSidecarTag,
    SidecarCollectionBudget, SidecarFormat, apply_summary_and_body, parse_flexible_timestamp,
    parse_namespaced_tag,
    xml::{DoctypePolicy, XmlElement, parse_xml_document},
};
use crate::library::catalog::facts;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use weft_core::ConnectError;

/// Parse a Kodi/Jellyfin `.nfo` XML sidecar from raw bytes.
pub fn parse_nfo(bytes: &[u8]) -> Result<ParsedSidecarMetadata, ConnectError> {
    let root = parse_xml_document(
        bytes,
        MAX_NFO_BYTES,
        DoctypePolicy::ForbidAll,
        "NFO sidecar",
    )?;

    let mut out = ParsedSidecarMetadata {
        format: Some(SidecarFormat::Nfo),
        ..ParsedSidecarMetadata::default()
    };
    let mut budget = SidecarCollectionBudget::default();

    out.title = root.first_child_text("title").map(str::to_owned);
    for alias_tag in ["originaltitle", "sorttitle"] {
        for elem in root.children_named(alias_tag) {
            let trimmed = elem.text.trim();
            if !trimmed.is_empty() {
                budget.push_alias(&mut out, trimmed.to_owned())?;
            }
        }
    }

    let outline = root.first_child_text("outline").map(str::to_owned);
    let plot = root.first_child_text("plot").map(str::to_owned);
    apply_summary_and_body(&mut out, outline, plot);

    // Date priority: premiered -> releasedate -> aired -> year.
    for date_tag in ["premiered", "releasedate", "aired", "year"] {
        if let Some(raw) = root.first_child_text(date_tag)
            && let Some((ms, normalized)) = parse_flexible_timestamp(raw)
        {
            out.published_ms = ms;
            out.published_at = Some(normalized);
            break;
        }
    }

    // Parse and cross-validate `<uniqueid>`, `<id>`, and `<website>`.
    let mut unique_ids: BTreeMap<String, String> = BTreeMap::new();
    let mut default_unique_id: Option<String> = None;
    for elem in root.children_named("uniqueid") {
        let val = elem.text.trim();
        if val.is_empty() {
            continue;
        }
        facts::validate_public_text(val, "NFO uniqueid")?;
        let id_type = elem
            .attr("type")
            .map(|t| t.trim().to_ascii_lowercase())
            .filter(|t| !t.is_empty())
            .unwrap_or_else(|| "default".into());
        facts::validate_public_text(&id_type, "NFO uniqueid type")?;
        if let Some(prev) = unique_ids.get(&id_type) {
            if prev != val {
                return Err(ConnectError::invalid_argument(format!(
                    "conflicting NFO <uniqueid type=\"{id_type}\"> values"
                )));
            }
        } else {
            unique_ids.insert(id_type, val.to_owned());
        }
        let is_default = elem
            .attr("default")
            .is_some_and(|v| v.eq_ignore_ascii_case("true") || v == "1");
        if is_default {
            if let Some(prev) = &default_unique_id {
                if prev != val {
                    return Err(ConnectError::invalid_argument(
                        "conflicting default NFO <uniqueid> values",
                    ));
                }
            } else {
                default_unique_id = Some(val.to_owned());
            }
        }
    }

    let mut legacy_id: Option<String> = None;
    for elem in root.children_named("id") {
        let val = elem.text.trim();
        if val.is_empty() {
            continue;
        }
        facts::validate_public_text(val, "NFO id")?;
        if let Some(prev) = &legacy_id {
            if prev != val {
                return Err(ConnectError::invalid_argument(
                    "conflicting NFO <id> elements",
                ));
            }
        } else {
            legacy_id = Some(val.to_owned());
        }
    }
    if let (Some(def), Some(leg)) = (&default_unique_id, &legacy_id)
        && def != leg
    {
        return Err(ConnectError::invalid_argument(
            "conflicting NFO <id> and default <uniqueid> values",
        ));
    }
    if let Some(leg) = legacy_id {
        unique_ids.entry("id".into()).or_insert(leg);
    }

    let mut websites = Vec::new();
    for elem in root.children_named("website") {
        let val = elem.text.trim();
        if val.is_empty() {
            continue;
        }
        facts::validate_public_url(val, "NFO website")?;
        if !websites.iter().any(|existing| existing == val) {
            websites.push(val.to_owned());
        }
    }
    if websites.len() > 1 {
        return Err(ConnectError::invalid_argument(
            "conflicting NFO <website> elements",
        ));
    }
    if let Some(website) = websites.into_iter().next() {
        out.source_url = Some(website);
    } else if let Some(url_id) = unique_ids
        .values()
        .find(|val| val.starts_with("http://") || val.starts_with("https://"))
    {
        facts::validate_public_url(url_id, "NFO uniqueid url")?;
        out.source_url = Some(url_id.clone());
    }

    if !unique_ids.is_empty() {
        let mut id_map = Map::new();
        for (k, v) in unique_ids {
            id_map.insert(k, Value::String(v));
        }
        out.ext.insert("unique_ids".into(), Value::Object(id_map));
    }

    // Authors: actor, director, writer/credits, studio.
    for elem in root.children_named("actor") {
        let name = elem
            .first_child_text("name")
            .or_else(|| (!elem.text.trim().is_empty()).then_some(elem.text.trim()));
        if let Some(name) = name {
            budget.push_author(
                &mut out,
                ParsedSidecarAuthor {
                    name: name.to_owned(),
                    role: "actor".into(),
                    external_id: None,
                    source_url: None,
                    aliases: Vec::new(),
                },
            )?;
        }
    }
    for (tag_name, role) in [
        ("director", "director"),
        ("writer", "writer"),
        ("credits", "writer"),
        ("studio", "studio"),
    ] {
        for elem in root.children_named(tag_name) {
            let name = elem.text.trim();
            if !name.is_empty() {
                budget.push_author(
                    &mut out,
                    ParsedSidecarAuthor {
                        name: name.to_owned(),
                        role: role.into(),
                        external_id: None,
                        source_url: None,
                        aliases: Vec::new(),
                    },
                )?;
            }
        }
    }

    // Tags and genres.
    for elem in root.children_named("genre") {
        for part in elem.text.split(['/', ',']) {
            let trimmed = part.trim();
            if !trimmed.is_empty() {
                budget.push_tag(
                    &mut out,
                    ParsedSidecarTag {
                        name: trimmed.to_owned(),
                        namespace: Some("genre".into()),
                    },
                )?;
            }
        }
    }
    for elem in root.children_named("tag") {
        if let Some(parsed) = parse_namespaced_tag(&elem.text, None) {
            budget.push_tag(&mut out, parsed)?;
        }
    }

    // Collection (`<set><name>...</name></set>` or `<set>Name</set>`).
    if let Some(set_elem) = root.children_named("set").next() {
        let set_name = set_elem
            .first_child_text("name")
            .or_else(|| (!set_elem.text.trim().is_empty()).then_some(set_elem.text.trim()));
        if let Some(name) = set_name {
            out.collection = Some(name.to_owned());
        }
    }

    // Path-confined relative art references (and optional validated public URLs).
    let mut art_refs: Map<String, Value> = Map::new();
    collect_art_refs(&root, &mut art_refs)?;
    if !art_refs.is_empty() {
        out.ext.insert("art".into(), Value::Object(art_refs));
    }

    // Safe scalar extras into `ext`.
    for (tag_name, ext_key) in [
        ("mpaa", "mpaa"),
        ("runtime", "runtime"),
        ("country", "country"),
        ("tagline", "tagline"),
        ("premiered", "premiered"),
        ("year", "year"),
    ] {
        if let Some(val) = root.first_child_text(tag_name) {
            out.ext
                .insert(ext_key.into(), Value::String(val.to_owned()));
        }
    }
    out.ext.insert(
        "nfo_root".into(),
        Value::String(root.name.to_ascii_lowercase()),
    );

    out.validate_and_finalize()?;
    Ok(out)
}

fn collect_art_refs(
    root: &XmlElement,
    art_refs: &mut Map<String, Value>,
) -> Result<(), ConnectError> {
    let mut push_ref = |slot: &str, raw: &str| -> Result<(), ConnectError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(());
        }
        // Only relative library-confined paths or validated public http(s) URLs are allowed.
        let lower = trimmed.to_ascii_lowercase();
        if lower.starts_with("http://") || lower.starts_with("https://") {
            facts::validate_public_url(trimmed, "NFO art url")?;
        } else {
            facts::validate_public_relative_path(trimmed, false, "NFO art relative path")?;
        }
        let entry = art_refs
            .entry(slot.to_owned())
            .or_insert_with(|| Value::Array(Vec::new()));
        if let Value::Array(arr) = entry
            && !arr.iter().any(|v| v.as_str() == Some(trimmed))
        {
            arr.push(Value::String(trimmed.to_owned()));
        }
        Ok(())
    };

    for art_tag in ["thumb", "poster", "banner", "clearlogo", "landscape"] {
        for elem in root.children_named(art_tag) {
            let slot = elem
                .attr("aspect")
                .map(|a| a.trim().to_ascii_lowercase())
                .filter(|a| !a.is_empty())
                .unwrap_or_else(|| art_tag.to_owned());
            push_ref(&slot, &elem.text)?;
        }
    }
    for fanart in root.children_named("fanart") {
        if !fanart.text.trim().is_empty() {
            push_ref("fanart", &fanart.text)?;
        }
        for thumb in fanart.children_named("thumb") {
            push_ref("fanart", &thumb.text)?;
        }
    }
    if let Some(art_block) = root.children_named("art").next() {
        for child in &art_block.children {
            let slot = child.name.to_ascii_lowercase();
            push_ref(&slot, &child.text)?;
        }
    }
    Ok(())
}
