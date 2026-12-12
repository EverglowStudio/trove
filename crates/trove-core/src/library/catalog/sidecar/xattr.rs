//! Pure byte decoders for macOS extended-attribute provenance clues
//! (`kMDItemWhereFroms` and `com.apple.quarantine`).
//!
//! Zero OS syscalls, 100% WASM-safe. Supports both binary `bplist00` and XML
//! plist encodings for `kMDItemWhereFroms`, filters all URLs through
//! `facts::validate_public_url` (never exposing signed/credentialed/file URLs),
//! and decodes `com.apple.quarantine` agent name + hex UNIX timestamp while
//! dropping device-local quarantine event UUIDs.

use super::{
    MAX_XATTR_BYTES, ParsedSidecarMetadata, SidecarFormat,
    xml::{DoctypePolicy, XmlElement, parse_xml_document},
};
use crate::library::catalog::{facts, nonempty};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;
use weft_core::ConnectError;

const MAX_BPLIST_OBJECTS: usize = 4_096;
const MAX_BPLIST_DEPTH: usize = 16;
const MAX_BPLIST_NODE_VISITS: usize = 4_096;
const MAX_BPLIST_DECODED_BYTES: usize = 256 * 1024;

/// Decoded and privacy-filtered result of `com.apple.metadata:kMDItemWhereFroms`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WhereFromsClues {
    /// Public `http`/`https` URLs that passed `facts::validate_public_url`.
    pub public_urls: Vec<String>,
    /// Number of raw `WhereFroms` strings dropped because they were empty,
    /// non-http(s), credentialed, or carried expiring download signatures.
    pub filtered_unsafe_count: usize,
}

/// Decoded public fields of `com.apple.quarantine`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuarantineClue {
    pub flags_hex: String,
    pub downloaded_ms: i64,
    pub download_client: String,
}

/// Decode `com.apple.metadata:kMDItemWhereFroms` from either binary `bplist00`
/// or XML plist bytes and filter URLs through `facts::validate_public_url`.
pub fn parse_where_froms(bytes: &[u8]) -> Result<WhereFromsClues, ConnectError> {
    if bytes.is_empty() {
        return Err(ConnectError::invalid_argument(
            "kMDItemWhereFroms payload is empty",
        ));
    }
    if bytes.len() > MAX_XATTR_BYTES {
        return Err(ConnectError::invalid_argument(format!(
            "kMDItemWhereFroms payload exceeds maximum size of {MAX_XATTR_BYTES} bytes"
        )));
    }

    let raw_strings = if bytes.starts_with(b"bplist00") {
        decode_bplist00_strings(bytes)?
    } else {
        decode_xml_plist_strings(bytes)?
    };

    let mut public_urls = Vec::new();
    let mut seen = BTreeSet::new();
    let mut filtered_unsafe_count = 0usize;

    for raw in raw_strings {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            filtered_unsafe_count += 1;
            continue;
        }
        if facts::validate_public_url(trimmed, "kMDItemWhereFroms url").is_ok() {
            if seen.insert(trimmed.to_owned()) {
                public_urls.push(trimmed.to_owned());
            }
        } else {
            filtered_unsafe_count += 1;
        }
    }

    Ok(WhereFromsClues {
        public_urls,
        filtered_unsafe_count,
    })
}

/// Decode `com.apple.quarantine` (`<flags_hex>;<timestamp_hex>;<agent_name>[;<uuid>]`).
///
/// The device-local trailing quarantine event UUID is intentionally omitted.
pub fn parse_quarantine(bytes: &[u8]) -> Result<QuarantineClue, ConnectError> {
    if bytes.is_empty() {
        return Err(ConnectError::invalid_argument(
            "com.apple.quarantine payload is empty",
        ));
    }
    if bytes.len() > MAX_XATTR_BYTES {
        return Err(ConnectError::invalid_argument(format!(
            "com.apple.quarantine payload exceeds maximum size of {MAX_XATTR_BYTES} bytes"
        )));
    }
    if bytes.contains(&0) {
        return Err(ConnectError::invalid_argument(
            "com.apple.quarantine payload must not contain NUL bytes",
        ));
    }
    let text = std::str::from_utf8(bytes)
        .map_err(|_| ConnectError::invalid_argument("com.apple.quarantine is not valid UTF-8"))?
        .trim_end_matches(['\r', '\n']);
    let parts: Vec<&str> = text.split(';').collect();
    if parts.len() < 3 {
        return Err(ConnectError::invalid_argument(
            "com.apple.quarantine must contain flags, timestamp, and agent name",
        ));
    }

    let flags_hex = parts[0].trim();
    if flags_hex.is_empty()
        || flags_hex.len() > 16
        || !flags_hex.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(ConnectError::invalid_argument(
            "invalid com.apple.quarantine flags",
        ));
    }

    let ts_hex = parts[1].trim();
    if ts_hex.is_empty() || ts_hex.len() > 16 || !ts_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ConnectError::invalid_argument(
            "invalid com.apple.quarantine timestamp",
        ));
    }
    let unix_secs = u64::from_str_radix(ts_hex, 16).map_err(|_| {
        ConnectError::invalid_argument("invalid com.apple.quarantine hex timestamp")
    })?;
    let downloaded_ms = i64::try_from(unix_secs)
        .ok()
        .and_then(|s| s.checked_mul(1000))
        .ok_or_else(|| ConnectError::invalid_argument("com.apple.quarantine timestamp overflow"))?;

    let decoded_agent = percent_decode_utf8(parts[2].trim())?;
    nonempty(&decoded_agent, 128, "com.apple.quarantine download client")?;
    facts::validate_public_text(&decoded_agent, "com.apple.quarantine download client")?;

    Ok(QuarantineClue {
        flags_hex: flags_hex.to_ascii_lowercase(),
        downloaded_ms,
        download_client: decoded_agent,
    })
}

/// Combine optional `kMDItemWhereFroms` and `com.apple.quarantine` xattr byte
/// slices into a validated `ParsedSidecarMetadata` carrying `LocalPromotionEvidence`.
pub fn parse_xattr_clues(
    where_froms: Option<&[u8]>,
    quarantine: Option<&[u8]>,
) -> Result<ParsedSidecarMetadata, ConnectError> {
    if where_froms.is_none() && quarantine.is_none() {
        return Err(ConnectError::invalid_argument(
            "at least one xattr payload must be provided",
        ));
    }

    let mut out = ParsedSidecarMetadata {
        format: Some(SidecarFormat::MacOsXattr),
        ..ParsedSidecarMetadata::default()
    };

    if let Some(raw_wf) = where_froms {
        let wf = parse_where_froms(raw_wf)?;
        if let Some(first) = wf.public_urls.first() {
            out.source_url = Some(first.clone());
            out.evidence.source_url = Some(first.clone());
        }
        if wf.public_urls.len() > 1 {
            out.ext.insert(
                "where_froms".into(),
                Value::Array(wf.public_urls.into_iter().map(Value::String).collect()),
            );
        }
        if wf.filtered_unsafe_count > 0 {
            out.ext.insert(
                "filtered_unsafe_where_froms".into(),
                Value::from(wf.filtered_unsafe_count as u64),
            );
        }
    }

    if let Some(raw_q) = quarantine {
        let q = parse_quarantine(raw_q)?;
        out.downloaded_ms = Some(q.downloaded_ms);
        out.evidence.download_client = Some(q.download_client);
        out.ext
            .insert("quarantine_flags".into(), Value::String(q.flags_hex));
    }

    out.validate_and_finalize()?;
    Ok(out)
}

fn percent_decode_utf8(input: &str) -> Result<String, ConnectError> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            let decoded = (hi << 4) | lo;
            if decoded == 0 {
                return Err(ConnectError::invalid_argument(
                    "percent-encoded NUL byte is forbidden",
                ));
            }
            out.push(decoded);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out)
        .map_err(|_| ConnectError::invalid_argument("invalid UTF-8 in quarantine agent name"))
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn decode_xml_plist_strings(bytes: &[u8]) -> Result<Vec<String>, ConnectError> {
    let root = parse_xml_document(
        bytes,
        MAX_XATTR_BYTES,
        DoctypePolicy::AllowPlistOnly,
        "XML plist",
    )?;
    if !root.name.eq_ignore_ascii_case("plist") {
        return Err(ConnectError::invalid_argument(
            "XML plist root element must be <plist>",
        ));
    }
    let Some(body) = root.children.first() else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    let mut budget = PlistDecodeBudget::default();
    collect_xml_plist_strings(body, 0, &mut budget, &mut out)?;
    Ok(out)
}

#[derive(Default)]
struct PlistDecodeBudget {
    node_visits: usize,
    decoded_bytes: usize,
}

impl PlistDecodeBudget {
    fn visit_node(&mut self, label: &str) -> Result<(), ConnectError> {
        self.node_visits = self.node_visits.checked_add(1).ok_or_else(|| {
            ConnectError::invalid_argument(format!("{label} node visit counter overflow"))
        })?;
        if self.node_visits > MAX_BPLIST_NODE_VISITS {
            return Err(ConnectError::invalid_argument(format!(
                "{label} exceeds maximum node visits of {MAX_BPLIST_NODE_VISITS}"
            )));
        }
        Ok(())
    }

    fn reserve_bytes(&mut self, byte_len: usize, label: &str) -> Result<(), ConnectError> {
        let next = self.decoded_bytes.checked_add(byte_len).ok_or_else(|| {
            ConnectError::invalid_argument(format!("{label} decoded size overflow"))
        })?;
        if next > MAX_BPLIST_DECODED_BYTES {
            return Err(ConnectError::invalid_argument(format!(
                "{label} exceeds maximum decoded payload of {MAX_BPLIST_DECODED_BYTES} bytes"
            )));
        }
        self.decoded_bytes = next;
        Ok(())
    }
}

fn collect_xml_plist_strings(
    elem: &XmlElement,
    depth: usize,
    budget: &mut PlistDecodeBudget,
    out: &mut Vec<String>,
) -> Result<(), ConnectError> {
    budget.visit_node("XML plist")?;
    if depth >= MAX_BPLIST_DEPTH {
        return Err(ConnectError::invalid_argument(
            "XML plist exceeds maximum nesting depth",
        ));
    }
    match elem.name.as_str() {
        "string" => {
            budget.reserve_bytes(elem.text.len(), "XML plist")?;
            out.push(elem.text.clone());
        }
        "array" => {
            for child in &elem.children {
                collect_xml_plist_strings(child, depth + 1, budget, out)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Pure, bounded binary plist (`bplist00`) string/array decoder with cumulative
/// node-visit and decoded-byte budgets (defeating DAG expansion bombs) and
/// overflow-checked integer conversions safe on 32-bit `wasm32`.
fn decode_bplist00_strings(bytes: &[u8]) -> Result<Vec<String>, ConnectError> {
    if bytes.len() < 8 + 32 || !bytes.starts_with(b"bplist00") {
        return Err(ConnectError::invalid_argument("invalid bplist00 header"));
    }
    let trailer = &bytes[bytes.len() - 32..];
    let offset_int_size = usize::from(trailer[6]);
    let object_ref_size = usize::from(trailer[7]);
    let num_objects = u64::from_be_bytes(trailer[8..16].try_into().expect("8 bytes"));
    let top_object = u64::from_be_bytes(trailer[16..24].try_into().expect("8 bytes"));
    let offset_table_offset = u64::from_be_bytes(trailer[24..32].try_into().expect("8 bytes"));

    if !matches!(offset_int_size, 1 | 2 | 4 | 8) || !matches!(object_ref_size, 1 | 2 | 4 | 8) {
        return Err(ConnectError::invalid_argument(
            "invalid bplist00 integer widths",
        ));
    }
    let num_objects = usize::try_from(num_objects)
        .map_err(|_| ConnectError::invalid_argument("bplist00 object count overflow"))?;
    if num_objects == 0 || num_objects > MAX_BPLIST_OBJECTS {
        return Err(ConnectError::invalid_argument(
            "bplist00 object count out of bounds",
        ));
    }
    let top_object = usize::try_from(top_object)
        .map_err(|_| ConnectError::invalid_argument("bplist00 top object overflow"))?;
    if top_object >= num_objects {
        return Err(ConnectError::invalid_argument(
            "bplist00 top object index out of range",
        ));
    }
    let offset_table_offset = usize::try_from(offset_table_offset)
        .map_err(|_| ConnectError::invalid_argument("bplist00 offset table overflow"))?;
    let table_len = num_objects
        .checked_mul(offset_int_size)
        .ok_or_else(|| ConnectError::invalid_argument("bplist00 offset table size overflow"))?;
    let table_end = offset_table_offset
        .checked_add(table_len)
        .ok_or_else(|| ConnectError::invalid_argument("bplist00 offset table end overflow"))?;
    if offset_table_offset < 8 || table_end > bytes.len() - 32 {
        return Err(ConnectError::invalid_argument(
            "bplist00 offset table out of bounds",
        ));
    }

    let mut offsets = Vec::with_capacity(num_objects);
    for idx in 0..num_objects {
        let step = idx
            .checked_mul(offset_int_size)
            .ok_or_else(|| ConnectError::invalid_argument("bplist00 offset index overflow"))?;
        let start = offset_table_offset
            .checked_add(step)
            .ok_or_else(|| ConnectError::invalid_argument("bplist00 offset start overflow"))?;
        let end = start
            .checked_add(offset_int_size)
            .ok_or_else(|| ConnectError::invalid_argument("bplist00 offset end overflow"))?;
        let off = read_be_usize(&bytes[start..end])?;
        if off < 8 || off >= offset_table_offset {
            return Err(ConnectError::invalid_argument(
                "bplist00 object offset out of bounds",
            ));
        }
        offsets.push(off);
    }

    let reader = BplistReader {
        bytes,
        data_end: offset_table_offset,
        offsets: &offsets,
        object_ref_size,
    };
    let mut out = Vec::new();
    let mut stack = BTreeSet::new();
    let mut budget = PlistDecodeBudget::default();
    reader.collect_strings(top_object, 0, &mut stack, &mut budget, &mut out)?;
    Ok(out)
}

struct BplistReader<'a> {
    bytes: &'a [u8],
    data_end: usize,
    offsets: &'a [usize],
    object_ref_size: usize,
}

impl BplistReader<'_> {
    fn collect_strings(
        &self,
        obj_idx: usize,
        depth: usize,
        active_stack: &mut BTreeSet<usize>,
        budget: &mut PlistDecodeBudget,
        out: &mut Vec<String>,
    ) -> Result<(), ConnectError> {
        // Charge cumulative node-visit budget BEFORE descending to defeat DAG bombs.
        budget.visit_node("bplist00")?;
        if depth >= MAX_BPLIST_DEPTH {
            return Err(ConnectError::invalid_argument(
                "bplist00 exceeds maximum nesting depth",
            ));
        }
        if !active_stack.insert(obj_idx) {
            return Err(ConnectError::invalid_argument(
                "bplist00 contains cyclic object references",
            ));
        }
        let result = self.collect_strings_inner(obj_idx, depth, active_stack, budget, out);
        active_stack.remove(&obj_idx);
        result
    }

    fn collect_strings_inner(
        &self,
        obj_idx: usize,
        depth: usize,
        active_stack: &mut BTreeSet<usize>,
        budget: &mut PlistDecodeBudget,
        out: &mut Vec<String>,
    ) -> Result<(), ConnectError> {
        let off = *self.offsets.get(obj_idx).ok_or_else(|| {
            ConnectError::invalid_argument("bplist00 object reference out of bounds")
        })?;
        let marker = *self
            .bytes
            .get(off)
            .ok_or_else(|| ConnectError::invalid_argument("bplist00 truncated object marker"))?;
        let obj_type = marker >> 4;
        let obj_info = marker & 0x0F;
        let after_marker = off
            .checked_add(1)
            .ok_or_else(|| ConnectError::invalid_argument("bplist00 offset overflow"))?;

        match obj_type {
            // ASCII string (`0x5n`).
            0x5 => {
                let (len, payload_start) = self.read_length(after_marker, obj_info)?;
                let end = payload_start
                    .checked_add(len)
                    .ok_or_else(|| ConnectError::invalid_argument("bplist00 string overflow"))?;
                if end > self.data_end {
                    return Err(ConnectError::invalid_argument(
                        "bplist00 ASCII string out of bounds",
                    ));
                }
                budget.reserve_bytes(len, "bplist00")?;
                let raw = &self.bytes[payload_start..end];
                let s = std::str::from_utf8(raw).map_err(|_| {
                    ConnectError::invalid_argument("bplist00 ASCII string is not valid UTF-8")
                })?;
                out.push(s.to_owned());
            }
            // UTF-16BE string (`0x6n`).
            0x6 => {
                let (char_count, payload_start) = self.read_length(after_marker, obj_info)?;
                let byte_len = char_count.checked_mul(2).ok_or_else(|| {
                    ConnectError::invalid_argument("bplist00 UTF-16 length overflow")
                })?;
                let end = payload_start.checked_add(byte_len).ok_or_else(|| {
                    ConnectError::invalid_argument("bplist00 UTF-16 bounds overflow")
                })?;
                if end > self.data_end {
                    return Err(ConnectError::invalid_argument(
                        "bplist00 UTF-16 string out of bounds",
                    ));
                }
                // UTF-16BE units expand to at most 3 UTF-8 bytes per BMP code unit
                // (4 bytes per surrogate pair, i.e. 2 bytes per code unit).
                let worst_utf8 = char_count.checked_mul(3).ok_or_else(|| {
                    ConnectError::invalid_argument("bplist00 UTF-16 decoded size overflow")
                })?;
                budget.reserve_bytes(worst_utf8, "bplist00")?;
                let units = self.bytes[payload_start..end]
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|c| u16::from_be_bytes(*c));
                let s = char::decode_utf16(units)
                    .collect::<Result<String, _>>()
                    .map_err(|_| {
                        ConnectError::invalid_argument("bplist00 contains invalid UTF-16")
                    })?;
                out.push(s);
            }
            // Array (`0xAn`) or Set (`0xCn`).
            0xA | 0xC => {
                let (count, refs_start) = self.read_length(after_marker, obj_info)?;
                let byte_len = count.checked_mul(self.object_ref_size).ok_or_else(|| {
                    ConnectError::invalid_argument("bplist00 array length overflow")
                })?;
                let end = refs_start.checked_add(byte_len).ok_or_else(|| {
                    ConnectError::invalid_argument("bplist00 array bounds overflow")
                })?;
                if end > self.data_end {
                    return Err(ConnectError::invalid_argument(
                        "bplist00 array out of bounds",
                    ));
                }
                // Fail fast if even visiting every direct child would exhaust remaining budget.
                let remaining_visits = MAX_BPLIST_NODE_VISITS.saturating_sub(budget.node_visits);
                if count > remaining_visits {
                    return Err(ConnectError::invalid_argument(format!(
                        "bplist00 exceeds maximum node visits of {MAX_BPLIST_NODE_VISITS}"
                    )));
                }
                for i in 0..count {
                    let step = i.checked_mul(self.object_ref_size).ok_or_else(|| {
                        ConnectError::invalid_argument("bplist00 ref index overflow")
                    })?;
                    let pos = refs_start.checked_add(step).ok_or_else(|| {
                        ConnectError::invalid_argument("bplist00 ref start overflow")
                    })?;
                    let ref_end = pos.checked_add(self.object_ref_size).ok_or_else(|| {
                        ConnectError::invalid_argument("bplist00 ref end overflow")
                    })?;
                    let child_ref = read_be_usize(&self.bytes[pos..ref_end])?;
                    self.collect_strings(child_ref, depth + 1, active_stack, budget, out)?;
                }
            }
            // Other scalar plist types (null/bool/int/real/date/data/uid/dict) are skipped.
            0x0 | 0x1 | 0x2 | 0x3 | 0x4 | 0x8 | 0xD => {}
            _ => {
                return Err(ConnectError::invalid_argument(
                    "unsupported bplist00 object marker",
                ));
            }
        }
        Ok(())
    }

    fn read_length(&self, pos: usize, info: u8) -> Result<(usize, usize), ConnectError> {
        if info != 0x0F {
            return Ok((usize::from(info), pos));
        }
        let int_marker = *self
            .bytes
            .get(pos)
            .ok_or_else(|| ConnectError::invalid_argument("bplist00 truncated length marker"))?;
        if (int_marker >> 4) != 0x1 {
            return Err(ConnectError::invalid_argument(
                "bplist00 extended length must be an integer",
            ));
        }
        let exp = int_marker & 0x0F;
        if exp > 3 {
            return Err(ConnectError::invalid_argument(
                "bplist00 extended length width unsupported",
            ));
        }
        let width = 1usize << exp;
        let start = pos
            .checked_add(1)
            .ok_or_else(|| ConnectError::invalid_argument("bplist00 length start overflow"))?;
        let end = start
            .checked_add(width)
            .ok_or_else(|| ConnectError::invalid_argument("bplist00 length bounds overflow"))?;
        if end > self.data_end {
            return Err(ConnectError::invalid_argument(
                "bplist00 extended length out of bounds",
            ));
        }
        let len = read_be_usize(&self.bytes[start..end])?;
        Ok((len, end))
    }
}

fn read_be_usize(slice: &[u8]) -> Result<usize, ConnectError> {
    if slice.is_empty() || slice.len() > 8 {
        return Err(ConnectError::invalid_argument(
            "invalid bplist00 integer width",
        ));
    }
    let mut val = 0u64;
    for &b in slice {
        val = (val << 8) | u64::from(b);
    }
    usize::try_from(val).map_err(|_| {
        ConnectError::invalid_argument("bplist00 integer exceeds platform address width")
    })
}
