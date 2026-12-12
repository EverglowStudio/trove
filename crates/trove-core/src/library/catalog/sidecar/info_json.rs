//! Generic downloader `.info.json` sidecar parser (2 MiB cap).
//!
//! Supports three generic downloader schemas with zero hardcoded site names:
//! 1. `Downie4` (`__type == "com.charliemonroe.Downie.4.metadata"`)
//! 2. `yt-dlp` (`extractor_key`, `webpage_url`, `uploader`, `upload_date`/`timestamp`,
//!    `description`, `tags`, `categories`, `id`)
//! 3. `gallery-dl` (both object `{ns: [...]}` and array `["ns:val"]` tag forms,
//!    `artist`/`group`/`creator`, `date`, `source`/`url`)
//!
//! Transport-level downloader fields (`http_headers`, `cookies`, raw signed `formats`
//! or direct CDN download `url`s) are deliberately ignored; all emitted public
//! fields are enforced through `facts::validate_public_*`.

use super::{
    MAX_INFO_JSON_BYTES, ParsedSidecarAuthor, ParsedSidecarMetadata, ParsedSidecarTag,
    SidecarCollectionBudget, SidecarFormat, apply_summary_and_body, check_json_depth,
    epoch_number_to_ms, parse_flexible_timestamp, parse_namespaced_tag,
    validate_shared_tag_namespace,
};
use serde_json::{Map, Value};
use weft_core::ConnectError;

const MAX_INFO_JSON_PARSE_DEPTH: usize = 32;
const DOWNIE4_TYPE_MARKER: &str = "com.charliemonroe.Downie.4.metadata";

/// Parse a generic downloader `.info.json` sidecar from raw bytes.
pub fn parse_downloader_info_json(bytes: &[u8]) -> Result<ParsedSidecarMetadata, ConnectError> {
    if bytes.is_empty() {
        return Err(ConnectError::invalid_argument(
            "downloader info.json is empty",
        ));
    }
    if bytes.len() > MAX_INFO_JSON_BYTES {
        return Err(ConnectError::invalid_argument(format!(
            "downloader info.json exceeds maximum size of {MAX_INFO_JSON_BYTES} bytes"
        )));
    }
    check_json_depth(bytes, MAX_INFO_JSON_PARSE_DEPTH, "downloader info.json")?;

    let root: Value = serde_json::from_slice(bytes)
        .map_err(|_| ConnectError::invalid_argument("invalid downloader info.json"))?;
    let obj = root.as_object().ok_or_else(|| {
        ConnectError::invalid_argument("downloader info.json must be a JSON object")
    })?;

    let mut out = ParsedSidecarMetadata {
        format: Some(SidecarFormat::DownloaderInfoJson),
        ..ParsedSidecarMetadata::default()
    };
    let mut budget = SidecarCollectionBudget::default();

    if obj.get("__type").and_then(Value::as_str) == Some(DOWNIE4_TYPE_MARKER) {
        parse_downie4(obj, &mut out, &mut budget)?;
    } else if looks_like_yt_dlp(obj) {
        parse_yt_dlp(obj, &mut out, &mut budget)?;
    } else {
        parse_gallery_dl(obj, &mut out, &mut budget)?;
    }

    out.validate_and_finalize()?;
    Ok(out)
}

fn looks_like_yt_dlp(obj: &Map<String, Value>) -> bool {
    obj.contains_key("extractor_key")
        || obj.contains_key("webpage_url")
        || obj.contains_key("upload_date")
        || obj.contains_key("fulltitle")
        || obj.contains_key("uploader_id")
}

fn parse_downie4(
    obj: &Map<String, Value>,
    out: &mut ParsedSidecarMetadata,
    budget: &mut SidecarCollectionBudget,
) -> Result<(), ConnectError> {
    out.evidence.download_client = Some("downie4".into());
    budget.insert_ext(
        out,
        "downloader_schema".into(),
        Value::String("downie4".into()),
    )?;

    out.title = first_str(obj, &["title", "name", "pageTitle"]);
    if let Some(orig) = first_str(obj, &["originalFilename", "filename"]) {
        out.evidence.original_name = Some(orig);
    }
    if let Some(url) = first_str(obj, &["pageURL", "sourceURL", "webpage_url", "url"]) {
        out.source_url = Some(url);
    }

    let desc = first_str(obj, &["description", "comments", "summary"]);
    apply_summary_and_body(out, None, desc);

    if let Some(ts) = obj.get("date").or_else(|| obj.get("publishedDate")) {
        apply_json_timestamp(ts, &mut out.published_ms, &mut out.published_at);
    }
    if let Some(dl) = obj.get("downloadDate") {
        let mut ignored = None;
        apply_json_timestamp(dl, &mut out.downloaded_ms, &mut ignored);
    }

    if let Some(author) = first_str(obj, &["author", "uploader", "creator"]) {
        budget.push_author(
            out,
            ParsedSidecarAuthor {
                name: author,
                role: "creator".into(),
                external_id: None,
                source_url: None,
                aliases: Vec::new(),
            },
        )?;
    }
    if let Some(tags) = obj.get("tags") {
        collect_tags_value(tags, None, out, budget)?;
    }
    for (src_key, ext_key) in [
        ("id", "source_id"),
        ("mediaID", "media_id"),
        ("extractor", "extractor"),
    ] {
        if let Some(val) = scalar_string(obj.get(src_key)) {
            budget.insert_ext(out, ext_key.into(), Value::String(val))?;
        }
    }
    Ok(())
}

fn parse_yt_dlp(
    obj: &Map<String, Value>,
    out: &mut ParsedSidecarMetadata,
    budget: &mut SidecarCollectionBudget,
) -> Result<(), ConnectError> {
    out.evidence.download_client = Some("yt-dlp".into());
    budget.insert_ext(
        out,
        "downloader_schema".into(),
        Value::String("yt-dlp".into()),
    )?;

    out.title = first_str(obj, &["title", "fulltitle"]);
    if let Some(alt) = first_str(obj, &["alt_title", "fulltitle"])
        && out.title.as_deref() != Some(alt.as_str())
    {
        budget.push_alias(out, alt)?;
    }

    out.source_url = first_str(obj, &["webpage_url", "original_url"]);
    if let Some(orig) = first_str(obj, &["_filename", "filename"]) {
        // Keep only leaf basename to avoid leaking local directory paths.
        if let Some(leaf) = orig.rsplit(['/', '\\']).next()
            && !leaf.is_empty()
        {
            out.evidence.original_name = Some(leaf.to_owned());
        }
    }

    let description = first_str(obj, &["description"]);
    apply_summary_and_body(out, None, description);

    if let Some(ts) = obj
        .get("timestamp")
        .or_else(|| obj.get("release_timestamp"))
    {
        apply_json_timestamp(ts, &mut out.published_ms, &mut out.published_at);
    }
    if out.published_ms.is_none()
        && let Some(date_str) = first_str(obj, &["upload_date", "release_date"])
        && let Some((ms, norm)) = parse_flexible_timestamp(&date_str)
    {
        out.published_ms = ms;
        out.published_at = Some(norm);
    }

    // Authors (`uploader`, `channel`, `creator`, `artist`).
    let uploader_id = first_str(obj, &["uploader_id", "channel_id"]);
    let uploader_url = first_str(obj, &["uploader_url", "channel_url"]);
    if let Some(uploader) = first_str(obj, &["uploader", "channel"]) {
        budget.push_author(
            out,
            ParsedSidecarAuthor {
                name: uploader,
                role: "uploader".into(),
                external_id: uploader_id,
                source_url: uploader_url,
                aliases: Vec::new(),
            },
        )?;
    }
    for (field, role) in [("creator", "creator"), ("artist", "artist")] {
        if let Some(val) = obj.get(field) {
            collect_authors_value(val, role, out, budget)?;
        }
    }

    out.collection = first_str(obj, &["series", "playlist_title", "album"]);

    if let Some(tags) = obj.get("tags") {
        collect_tags_value(tags, None, out, budget)?;
    }
    if let Some(categories) = obj.get("categories") {
        collect_tags_value(categories, Some("category"), out, budget)?;
    }

    for (src_key, ext_key) in [
        ("id", "source_id"),
        ("extractor_key", "extractor_key"),
        ("extractor", "extractor"),
        ("language", "language"),
    ] {
        if let Some(val) = scalar_string(obj.get(src_key)) {
            budget.insert_ext(out, ext_key.into(), Value::String(val))?;
        }
    }
    for (src_key, ext_key) in [
        ("duration", "duration_sec"),
        ("width", "width"),
        ("height", "height"),
    ] {
        if let Some(num) = obj.get(src_key).and_then(Value::as_number) {
            budget.insert_ext(out, ext_key.into(), Value::Number(num.clone()))?;
        }
    }
    Ok(())
}

fn parse_gallery_dl(
    obj: &Map<String, Value>,
    out: &mut ParsedSidecarMetadata,
    budget: &mut SidecarCollectionBudget,
) -> Result<(), ConnectError> {
    out.evidence.download_client = Some("gallery-dl".into());
    budget.insert_ext(
        out,
        "downloader_schema".into(),
        Value::String("gallery-dl".into()),
    )?;

    out.title = first_str(obj, &["title", "title_en", "title_jpn", "gallery_title"]);
    for alt_key in ["title_jpn", "title_en", "original_title", "subtitle"] {
        if let Some(alt) = first_str(obj, &[alt_key])
            && out.title.as_deref() != Some(alt.as_str())
        {
            budget.push_alias(out, alt)?;
        }
    }

    out.source_url = first_str(
        obj,
        &["source", "post_url", "page_url", "gallery_url", "url"],
    );
    if let Some(fname) = first_str(obj, &["filename"]) {
        let leaf = fname.rsplit(['/', '\\']).next().unwrap_or(&fname);
        if !leaf.is_empty() {
            let full = match first_str(obj, &["extension"]) {
                Some(ext) if !leaf.contains('.') => format!("{leaf}.{ext}"),
                _ => leaf.to_owned(),
            };
            out.evidence.original_name = Some(full);
        }
    }

    let summary = first_str(obj, &["summary"]);
    let body = first_str(obj, &["description", "comment", "caption", "content"]);
    apply_summary_and_body(out, summary, body);

    if let Some(ts) = obj
        .get("date")
        .or_else(|| obj.get("created_at"))
        .or_else(|| obj.get("posted"))
        .or_else(|| obj.get("timestamp"))
    {
        apply_json_timestamp(ts, &mut out.published_ms, &mut out.published_at);
    }

    for (field, role) in [
        ("artist", "artist"),
        ("artists", "artist"),
        ("group", "group"),
        ("circle", "group"),
        ("creator", "creator"),
        ("author", "author"),
        ("uploader", "uploader"),
    ] {
        if let Some(val) = obj.get(field) {
            collect_authors_value(val, role, out, budget)?;
        }
    }

    out.collection = first_str(obj, &["collection", "series", "gallery_title"]);

    // `gallery-dl` tags may be either `{ "namespace": ["a", "b"] }` OR `["ns:val", "plain"]`.
    if let Some(tags) = obj.get("tags") {
        collect_tags_value(tags, None, out, budget)?;
    }

    for (src_key, ext_key) in [
        ("category", "category"),
        ("subcategory", "subcategory"),
        ("gallery_id", "gallery_id"),
        ("post_id", "post_id"),
        ("id", "source_id"),
        ("language", "language"),
        ("lang", "language"),
    ] {
        if let Some(val) = scalar_string(obj.get(src_key))
            && !out.ext.contains_key(ext_key)
        {
            budget.insert_ext(out, ext_key.into(), Value::String(val))?;
        }
    }
    for (src_key, ext_key) in [("width", "width"), ("height", "height"), ("count", "count")] {
        if let Some(num) = obj.get(src_key).and_then(Value::as_number) {
            budget.insert_ext(out, ext_key.into(), Value::Number(num.clone()))?;
        }
    }
    Ok(())
}

fn first_str(obj: &Map<String, Value>, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        obj.get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    })
}

fn scalar_string(val: Option<&Value>) -> Option<String> {
    match val? {
        Value::String(s) => {
            let trimmed = s.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_owned())
        }
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn apply_json_timestamp(value: &Value, ms_out: &mut Option<i64>, text_out: &mut Option<String>) {
    match value {
        Value::String(s) => {
            if let Some((ms, norm)) = parse_flexible_timestamp(s) {
                *ms_out = ms;
                *text_out = Some(norm);
            }
        }
        Value::Number(_) => {
            if let Some(ms) = epoch_number_to_ms(value) {
                *ms_out = Some(ms);
            }
        }
        _ => {}
    }
}

fn collect_authors_value(
    value: &Value,
    role: &str,
    out: &mut ParsedSidecarMetadata,
    budget: &mut SidecarCollectionBudget,
) -> Result<(), ConnectError> {
    match value {
        Value::String(s) => {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                budget.push_author(
                    out,
                    ParsedSidecarAuthor {
                        name: trimmed.to_owned(),
                        role: role.into(),
                        external_id: None,
                        source_url: None,
                        aliases: Vec::new(),
                    },
                )?;
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_authors_value(item, role, out, budget)?;
            }
        }
        Value::Object(map) => {
            if let Some(name) = first_str(map, &["name", "nick", "username", "title"]) {
                budget.push_author(
                    out,
                    ParsedSidecarAuthor {
                        name,
                        role: first_str(map, &["role"]).unwrap_or_else(|| role.into()),
                        external_id: scalar_string(map.get("id")),
                        source_url: first_str(map, &["url", "source_url"]),
                        aliases: Vec::new(),
                    },
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn collect_tags_value(
    value: &Value,
    default_ns: Option<&str>,
    out: &mut ParsedSidecarMetadata,
    budget: &mut SidecarCollectionBudget,
) -> Result<(), ConnectError> {
    let validated_default_ns = match default_ns {
        Some(ns) => validate_shared_tag_namespace(ns)?,
        None => None,
    };
    match value {
        Value::String(s) => {
            for piece in s.split(',') {
                if let Some(tag) = parse_namespaced_tag(piece, validated_default_ns.as_deref()) {
                    budget.push_tag(out, tag)?;
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                if let Some(s) = item.as_str()
                    && let Some(tag) = parse_namespaced_tag(s, validated_default_ns.as_deref())
                {
                    budget.push_tag(out, tag)?;
                }
            }
        }
        Value::Object(map) => {
            for (ns, entry) in map {
                // Validate shared namespace ONCE BEFORE expanding per-tag entries.
                let effective_ns = validate_shared_tag_namespace(ns)?;
                match entry {
                    Value::Array(vals) => {
                        for val in vals {
                            if let Some(name) = val.as_str() {
                                let name = name.trim();
                                if !name.is_empty() {
                                    budget.push_tag(
                                        out,
                                        ParsedSidecarTag {
                                            name: name.to_owned(),
                                            namespace: effective_ns.clone(),
                                        },
                                    )?;
                                }
                            }
                        }
                    }
                    Value::String(name) => {
                        for piece in name.split(',') {
                            let piece = piece.trim();
                            if !piece.is_empty() {
                                budget.push_tag(
                                    out,
                                    ParsedSidecarTag {
                                        name: piece.to_owned(),
                                        namespace: effective_ns.clone(),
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
