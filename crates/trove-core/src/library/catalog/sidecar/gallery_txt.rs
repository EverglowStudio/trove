//! Gallery `info.txt` sidecar parser (256 KiB cap, BOM-normalized).
//!
//! Supports BOTH:
//! 1. Sectioned gallery format: line 0 title, optional line 1 alt-title, optional
//!    line 2 public URL, header fields (`Category:`, `Posted:`, `Language:`,
//!    `Uploader:`, etc.), `Tags:` section with `> namespace: tag1, tag2` lines,
//!    and optional `Uploader Comments:` / `Description:` section.
//! 2. Flat `key: value` format (`Title:`, `Alt Title:`, `URL:`, `Artist:`,
//!    `Group:`, `Creator:`, `Posted:`/`Date:`, `Language:`, `Category:`,
//!    `Tags:`, `Summary:`/`Description:`).

use super::{
    MAX_GALLERY_TXT_BYTES, ParsedSidecarAuthor, ParsedSidecarMetadata, ParsedSidecarTag,
    SidecarCollectionBudget, SidecarFormat, apply_summary_and_body, parse_flexible_timestamp,
    parse_namespaced_tag, validate_shared_tag_namespace, xml::decode_text_bom_aware,
};
use serde_json::Value;
use weft_core::ConnectError;

const AUTHOR_TAG_NAMESPACES: &[&str] = &["artist", "group", "creator", "circle", "author"];

/// Parse a gallery `info.txt` sidecar (sectioned or flat `key: value`) from raw bytes.
pub fn parse_gallery_info_txt(bytes: &[u8]) -> Result<ParsedSidecarMetadata, ConnectError> {
    let text = decode_text_bom_aware(bytes, MAX_GALLERY_TXT_BYTES, "gallery info.txt")?;
    let lines: Vec<&str> = text.lines().collect();

    let first_nonempty_idx = lines
        .iter()
        .position(|line| !line.trim().is_empty())
        .ok_or_else(|| ConnectError::invalid_argument("gallery info.txt has no content"))?;

    let mut out = ParsedSidecarMetadata {
        format: Some(SidecarFormat::GalleryInfoTxt),
        ..ParsedSidecarMetadata::default()
    };
    let mut budget = SidecarCollectionBudget::default();

    let first_line = lines[first_nonempty_idx].trim();
    if is_known_header_line(first_line) {
        parse_headers_and_sections(&lines[first_nonempty_idx..], &mut out, &mut budget)?;
    } else {
        parse_sectioned(&lines[first_nonempty_idx..], &mut out, &mut budget)?;
    }

    out.validate_and_finalize()?;
    Ok(out)
}

fn parse_sectioned(
    lines: &[&str],
    out: &mut ParsedSidecarMetadata,
    budget: &mut SidecarCollectionBudget,
) -> Result<(), ConnectError> {
    let mut idx = 0;
    // Line 0: main title.
    out.title = Some(lines[idx].trim().to_owned());
    idx += 1;

    // Optional line 1: alt-title (if non-empty, not a URL, not a header key, not `>` tag).
    if let Some(&line) = lines.get(idx) {
        let trimmed = line.trim();
        if !trimmed.is_empty()
            && !looks_like_http_url(trimmed)
            && !trimmed.starts_with('>')
            && !is_known_header_line(trimmed)
        {
            budget.push_alias(out, trimmed.to_owned())?;
            idx += 1;
        }
    }

    // Optional URL line right after title / alt-title (skipping at most blank lines).
    while let Some(&line) = lines.get(idx) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            idx += 1;
            continue;
        }
        if looks_like_http_url(trimmed) {
            out.source_url = Some(trimmed.to_owned());
            idx += 1;
        }
        break;
    }

    if idx < lines.len() {
        parse_headers_and_sections(&lines[idx..], out, budget)?;
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ActiveSection {
    None,
    Tags,
    Comments,
}

fn parse_headers_and_sections(
    lines: &[&str],
    out: &mut ParsedSidecarMetadata,
    budget: &mut SidecarCollectionBudget,
) -> Result<(), ConnectError> {
    let mut section = ActiveSection::None;
    let mut comment_lines: Vec<String> = Vec::new();
    let mut short_summary: Option<String> = None;

    for &raw_line in lines {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            if section == ActiveSection::Comments && !comment_lines.is_empty() {
                comment_lines.push(String::new());
            }
            continue;
        }

        // `> namespace: tag1, tag2` lines inside or outside `Tags:` section.
        if let Some(tag_line) = trimmed.strip_prefix('>') {
            section = ActiveSection::Tags;
            parse_namespaced_tag_line(tag_line.trim(), out, budget)?;
            continue;
        }

        if let Some((key, value)) = split_known_header(trimmed) {
            section = ActiveSection::None;
            match key {
                "title" => {
                    if !value.is_empty() {
                        out.title = Some(value.to_owned());
                    }
                }
                "alt title" | "alternative title" | "original title" | "subtitle" => {
                    if !value.is_empty() {
                        budget.push_alias(out, value.to_owned())?;
                    }
                }
                "url" | "source" | "source url" => {
                    if !value.is_empty() {
                        out.source_url = Some(value.to_owned());
                    }
                }
                "category" => {
                    if !value.is_empty() {
                        budget.insert_ext(
                            out,
                            "category".into(),
                            Value::String(value.to_owned()),
                        )?;
                        budget.push_tag(
                            out,
                            ParsedSidecarTag {
                                name: value.to_owned(),
                                namespace: Some("category".into()),
                            },
                        )?;
                    }
                }
                "posted" | "date" | "published" => {
                    if let Some((ms, normalized)) = parse_flexible_timestamp(value) {
                        out.published_ms = ms;
                        out.published_at = Some(normalized);
                    } else if !value.is_empty() {
                        budget.insert_ext(
                            out,
                            "posted_raw".into(),
                            Value::String(value.to_owned()),
                        )?;
                    }
                }
                "language" => {
                    if !value.is_empty() {
                        budget.insert_ext(
                            out,
                            "language".into(),
                            Value::String(value.to_owned()),
                        )?;
                        budget.push_tag(
                            out,
                            ParsedSidecarTag {
                                name: value.to_owned(),
                                namespace: Some("language".into()),
                            },
                        )?;
                    }
                }
                "collection" | "series" => {
                    if !value.is_empty() {
                        out.collection = Some(value.to_owned());
                    }
                }
                "artist" | "group" | "creator" | "author" | "circle" | "uploader" => {
                    let role = if key == "circle" { "group" } else { key };
                    for name in value.split(',') {
                        let name = name.trim();
                        if !name.is_empty() {
                            budget.push_author(
                                out,
                                ParsedSidecarAuthor {
                                    name: name.to_owned(),
                                    role: role.into(),
                                    external_id: None,
                                    source_url: None,
                                    aliases: Vec::new(),
                                },
                            )?;
                            if AUTHOR_TAG_NAMESPACES.contains(&key) {
                                budget.push_tag(
                                    out,
                                    ParsedSidecarTag {
                                        name: name.to_owned(),
                                        namespace: Some(role.into()),
                                    },
                                )?;
                            }
                        }
                    }
                }
                "tags" => {
                    section = ActiveSection::Tags;
                    if !value.is_empty() {
                        for piece in value.split(',') {
                            if let Some(parsed) = parse_namespaced_tag(piece, None) {
                                maybe_emit_author_from_tag(&parsed, out, budget)?;
                                budget.push_tag(out, parsed)?;
                            }
                        }
                    }
                }
                "summary" => {
                    if !value.is_empty() {
                        short_summary = Some(value.to_owned());
                    }
                }
                "description" | "uploader comments" | "comments" => {
                    section = ActiveSection::Comments;
                    if !value.is_empty() {
                        comment_lines.push(value.to_owned());
                    }
                }
                "length" | "pages" => {
                    if !value.is_empty() {
                        budget.insert_ext(out, "length".into(), Value::String(value.to_owned()))?;
                    }
                }
                "file size" => {
                    if !value.is_empty() {
                        budget.insert_ext(
                            out,
                            "file_size".into(),
                            Value::String(value.to_owned()),
                        )?;
                    }
                }
                "rating" => {
                    if !value.is_empty() {
                        budget.insert_ext(out, "rating".into(), Value::String(value.to_owned()))?;
                    }
                }
                "favorited" if !value.is_empty() => {
                    budget.insert_ext(out, "favorited".into(), Value::String(value.to_owned()))?;
                }
                _ => {}
            }
            continue;
        }

        match section {
            ActiveSection::Tags => {
                if trimmed.contains(':') {
                    parse_namespaced_tag_line(trimmed, out, budget)?;
                } else {
                    for piece in trimmed.split(',') {
                        if let Some(parsed) = parse_namespaced_tag(piece, None) {
                            maybe_emit_author_from_tag(&parsed, out, budget)?;
                            budget.push_tag(out, parsed)?;
                        }
                    }
                }
            }
            ActiveSection::Comments => {
                comment_lines.push(trimmed.to_owned());
            }
            ActiveSection::None => {}
        }
    }

    let long_body = if comment_lines.is_empty() {
        None
    } else {
        Some(comment_lines.join("\n").trim().to_owned())
    };
    apply_summary_and_body(out, short_summary, long_body);
    Ok(())
}

fn parse_namespaced_tag_line(
    line: &str,
    out: &mut ParsedSidecarMetadata,
    budget: &mut SidecarCollectionBudget,
) -> Result<(), ConnectError> {
    if let Some((ns_raw, values_raw)) = line.split_once(':') {
        // Validate shared namespace ONCE BEFORE expanding per-tag entries.
        let Some(ns) = validate_shared_tag_namespace(ns_raw)? else {
            return Ok(());
        };
        for piece in values_raw.split(',') {
            let name = piece.trim();
            if name.is_empty() {
                continue;
            }
            let tag = ParsedSidecarTag {
                name: name.to_owned(),
                namespace: Some(ns.clone()),
            };
            maybe_emit_author_from_tag(&tag, out, budget)?;
            budget.push_tag(out, tag)?;
        }
    } else {
        for piece in line.split(',') {
            if let Some(parsed) = parse_namespaced_tag(piece, None) {
                maybe_emit_author_from_tag(&parsed, out, budget)?;
                budget.push_tag(out, parsed)?;
            }
        }
    }
    Ok(())
}

fn maybe_emit_author_from_tag(
    tag: &ParsedSidecarTag,
    out: &mut ParsedSidecarMetadata,
    budget: &mut SidecarCollectionBudget,
) -> Result<(), ConnectError> {
    let Some(ns) = tag.namespace.as_deref() else {
        return Ok(());
    };
    if AUTHOR_TAG_NAMESPACES.contains(&ns) {
        let role = if ns == "circle" { "group" } else { ns };
        budget.push_author(
            out,
            ParsedSidecarAuthor {
                name: tag.name.clone(),
                role: role.into(),
                external_id: None,
                source_url: None,
                aliases: Vec::new(),
            },
        )?;
    }
    Ok(())
}

fn looks_like_http_url(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

fn split_known_header(line: &str) -> Option<(&'static str, &str)> {
    let (raw_key, raw_val) = line.split_once(':')?;
    let key_norm = raw_key.trim().to_ascii_lowercase();
    let canonical = match key_norm.as_str() {
        "title" => "title",
        "alt title" | "alt_title" => "alt title",
        "alternative title" => "alternative title",
        "original title" | "original_title" => "original title",
        "subtitle" => "subtitle",
        "url" => "url",
        "source" => "source",
        "source url" | "source_url" => "source url",
        "category" => "category",
        "posted" => "posted",
        "date" => "date",
        "published" => "published",
        "language" => "language",
        "collection" => "collection",
        "series" => "series",
        "artist" => "artist",
        "group" => "group",
        "creator" => "creator",
        "author" => "author",
        "circle" => "circle",
        "uploader" => "uploader",
        "tags" => "tags",
        "summary" => "summary",
        "description" => "description",
        "uploader comments" | "uploader_comments" => "uploader comments",
        "comments" => "comments",
        "length" => "length",
        "pages" => "pages",
        "file size" | "file_size" => "file size",
        "rating" => "rating",
        "favorited" => "favorited",
        _ => return None,
    };
    Some((canonical, raw_val.trim()))
}

fn is_known_header_line(line: &str) -> bool {
    split_known_header(line).is_some()
}
