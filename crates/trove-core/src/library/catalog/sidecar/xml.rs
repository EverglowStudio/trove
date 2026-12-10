//! Hardened, zero-dependency, WASM-safe XML parser and BOM-aware text decoder.
//!
//! Security properties:
//! - Decodes UTF-8, UTF-16LE/BE, and UTF-32LE/BE BOM inputs before scanning.
//! - Rejects `<!DOCTYPE` and `<!ENTITY` BEFORE XML parsing to prevent XXE and
//!   entity-expansion bombs (with a narrow opt-in for external-less Apple XML
//!   plist declarations that still forbids `<!ENTITY` and any internal subset).
//! - Unescapes ONLY the 5 predefined XML entities (`&amp;`, `&lt;`, `&gt;`,
//!   `&quot;`, `&apos;`) and numeric character references in a single pass,
//!   rejecting unknown named entities and NUL characters.
//! - Enforces hard nesting depth and element count bounds.

use std::collections::BTreeMap;
use weft_core::ConnectError;

const MAX_XML_DEPTH: usize = 64;
const MAX_XML_NODES: usize = 65_536;

/// Policy for `<!DOCTYPE ...>` handling before XML tokenization.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DoctypePolicy {
    /// Reject every `<!DOCTYPE` and `<!ENTITY` declaration (`.nfo`, `ComicInfo.xml`).
    ForbidAll,
    /// Allow only a benign external-less `<!DOCTYPE plist ...>` declaration with no
    /// internal subset (`[`) and zero `<!ENTITY` declarations (XML plists).
    AllowPlistOnly,
}

/// Decoded XML element node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct XmlElement {
    pub name: String,
    pub attributes: BTreeMap<String, String>,
    pub children: Vec<XmlElement>,
    pub text: String,
}

impl XmlElement {
    pub fn first_child_text(&self, name: &str) -> Option<&str> {
        self.children
            .iter()
            .find(|child| child.name.eq_ignore_ascii_case(name))
            .map(|child| child.text.trim())
            .filter(|text| !text.is_empty())
    }

    pub fn children_named<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a XmlElement> {
        self.children
            .iter()
            .filter(move |child| child.name.eq_ignore_ascii_case(name))
    }

    pub fn attr(&self, name: &str) -> Option<&str> {
        self.attributes
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, val)| val.as_str())
    }
}

/// Decode UTF-8, UTF-16LE/BE, or UTF-32LE/BE (BOM-aware) into a normalized UTF-8 `String`,
/// enforcing `max_bytes` BEFORE decoding and rejecting embedded NUL code points.
pub(crate) fn decode_text_bom_aware(
    bytes: &[u8],
    max_bytes: usize,
    label: &str,
) -> Result<String, ConnectError> {
    if bytes.is_empty() {
        return Err(ConnectError::invalid_argument(format!("{label} is empty")));
    }
    if bytes.len() > max_bytes {
        return Err(ConnectError::invalid_argument(format!(
            "{label} exceeds maximum size of {max_bytes} bytes"
        )));
    }

    let decoded = if let Some(rest) = bytes.strip_prefix(&[0x00, 0x00, 0xFE, 0xFF]) {
        decode_utf32(rest, true, label)?
    } else if let Some(rest) = bytes.strip_prefix(&[0xFF, 0xFE, 0x00, 0x00]) {
        decode_utf32(rest, false, label)?
    } else if let Some(rest) = bytes.strip_prefix(&[0xFE, 0xFF]) {
        decode_utf16(rest, true, label)?
    } else if let Some(rest) = bytes.strip_prefix(&[0xFF, 0xFE]) {
        decode_utf16(rest, false, label)?
    } else if let Some(rest) = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]) {
        std::str::from_utf8(rest)
            .map_err(|_| ConnectError::invalid_argument(format!("{label} is not valid UTF-8")))?
            .to_owned()
    } else if looks_like_bomless_utf32_or_utf16(bytes) {
        decode_bomless_wide(bytes, label)?
    } else {
        std::str::from_utf8(bytes)
            .map_err(|_| ConnectError::invalid_argument(format!("{label} is not valid UTF-8")))?
            .to_owned()
    };

    if decoded.contains('\0') {
        return Err(ConnectError::invalid_argument(format!(
            "{label} must not contain NUL bytes"
        )));
    }
    Ok(decoded.replace("\r\n", "\n").replace('\r', "\n"))
}

fn looks_like_bomless_utf32_or_utf16(bytes: &[u8]) -> bool {
    if bytes.len() >= 4 {
        let prefix4 = &bytes[..4];
        // BOM-less UTF-32BE (`\0\0\0<`), UTF-32LE (`<\0\0\0`),
        // UTF-16BE (`\0<`), or UTF-16LE (`<\0`).
        if matches!(
            prefix4,
            [0x00, 0x00, 0x00, b'<']
                | [b'<', 0x00, 0x00, 0x00]
                | [0x00, b'<', 0x00, _]
                | [b'<', 0x00, _, 0x00]
        ) {
            return true;
        }
    }
    false
}

fn decode_bomless_wide(bytes: &[u8], label: &str) -> Result<String, ConnectError> {
    if bytes.starts_with(&[0x00, 0x00, 0x00, b'<']) {
        decode_utf32(bytes, true, label)
    } else if bytes.starts_with(&[b'<', 0x00, 0x00, 0x00]) {
        decode_utf32(bytes, false, label)
    } else if bytes.starts_with(&[0x00, b'<']) {
        decode_utf16(bytes, true, label)
    } else {
        decode_utf16(bytes, false, label)
    }
}

fn decode_utf16(bytes: &[u8], big_endian: bool, label: &str) -> Result<String, ConnectError> {
    if !bytes.len().is_multiple_of(2) {
        return Err(ConnectError::invalid_argument(format!(
            "{label} has truncated UTF-16 input"
        )));
    }
    let units = bytes.as_chunks::<2>().0.iter().map(|chunk| {
        if big_endian {
            u16::from_be_bytes(*chunk)
        } else {
            u16::from_le_bytes(*chunk)
        }
    });
    char::decode_utf16(units)
        .collect::<Result<String, _>>()
        .map_err(|_| ConnectError::invalid_argument(format!("{label} has invalid UTF-16 sequence")))
}

fn decode_utf32(bytes: &[u8], big_endian: bool, label: &str) -> Result<String, ConnectError> {
    if !bytes.len().is_multiple_of(4) {
        return Err(ConnectError::invalid_argument(format!(
            "{label} has truncated UTF-32 input"
        )));
    }
    let mut out = String::with_capacity(bytes.len() / 4);
    for chunk in bytes.as_chunks::<4>().0 {
        let code = if big_endian {
            u32::from_be_bytes(*chunk)
        } else {
            u32::from_le_bytes(*chunk)
        };
        let ch = char::from_u32(code).ok_or_else(|| {
            ConnectError::invalid_argument(format!("{label} has invalid UTF-32 scalar"))
        })?;
        out.push(ch);
    }
    Ok(out)
}

/// Reject forbidden DTD/ENTITY directives BEFORE invoking XML tokenization.
pub(crate) fn reject_unsafe_xml_declarations(
    text: &str,
    policy: DoctypePolicy,
    label: &str,
) -> Result<(), ConnectError> {
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        // Skip comments and CDATA when scanning for XML declarations?
        // Fail-closed: NEVER ignore `<!ENTITY` anywhere outside CDATA, and scan
        // `<!DOCTYPE` strictly before the root element!
        if bytes[i..].starts_with(b"<![CDATA[") {
            let Some(end) = find_bytes(&bytes[i + 9..], b"]]>") else {
                return Err(ConnectError::invalid_argument(format!(
                    "{label} has unterminated CDATA section"
                )));
            };
            i += 9 + end + 3;
            continue;
        }
        if bytes[i] == b'<' && i + 2 < bytes.len() && bytes[i + 1] == b'!' {
            let tail = &text[i..];
            if starts_with_ignore_ascii_case(tail, "<!entity") {
                return Err(ConnectError::invalid_argument(format!(
                    "{label} must not contain <!ENTITY declarations"
                )));
            }
            if starts_with_ignore_ascii_case(tail, "<!doctype") {
                match policy {
                    DoctypePolicy::ForbidAll => {
                        return Err(ConnectError::invalid_argument(format!(
                            "{label} must not contain <!DOCTYPE declarations"
                        )));
                    }
                    DoctypePolicy::AllowPlistOnly => {
                        let Some(close) = tail.find('>') else {
                            return Err(ConnectError::invalid_argument(format!(
                                "{label} has unterminated <!DOCTYPE declaration"
                            )));
                        };
                        let decl = &tail[..=close];
                        if decl.contains('[')
                            || decl.contains(']')
                            || contains_ignore_ascii_case(decl, "entity")
                            || !starts_with_ignore_ascii_case(
                                decl[9..].trim_start(),
                                "plist",
                            )
                        {
                            return Err(ConnectError::invalid_argument(format!(
                                "{label} contains disallowed <!DOCTYPE declaration"
                            )));
                        }
                        i += close + 1;
                        continue;
                    }
                }
            }
        }
        i += 1;
    }
    Ok(())
}

/// Decode bytes, enforce XXE/entity rejection, and parse a single XML document root.
pub(crate) fn parse_xml_document(
    bytes: &[u8],
    max_bytes: usize,
    policy: DoctypePolicy,
    label: &str,
) -> Result<XmlElement, ConnectError> {
    let text = decode_text_bom_aware(bytes, max_bytes, label)?;
    reject_unsafe_xml_declarations(&text, policy, label)?;
    let mut parser = XmlParser::new(&text, policy, label);
    parser.parse_root()
}

struct XmlParser<'a> {
    src: &'a str,
    pos: usize,
    policy: DoctypePolicy,
    label: &'a str,
    node_count: usize,
}

impl<'a> XmlParser<'a> {
    fn new(src: &'a str, policy: DoctypePolicy, label: &'a str) -> Self {
        Self {
            src,
            pos: 0,
            policy,
            label,
            node_count: 0,
        }
    }

    fn rest(&self) -> &'a str {
        &self.src[self.pos..]
    }

    fn err(&self, detail: &str) -> ConnectError {
        ConnectError::invalid_argument(format!("invalid {}: {detail}", self.label))
    }

    fn skip_ws(&mut self) {
        while let Some(ch) = self.rest().chars().next() {
            if ch.is_whitespace() {
                self.pos += ch.len_utf8();
            } else {
                break;
            }
        }
    }

    fn skip_misc(&mut self) -> Result<(), ConnectError> {
        loop {
            self.skip_ws();
            if self.rest().starts_with("<!--") {
                let Some(end) = self.rest()[4..].find("-->") else {
                    return Err(self.err("unterminated XML comment"));
                };
                self.pos += 4 + end + 3;
            } else if self.rest().starts_with("<?") {
                let Some(end) = self.rest()[2..].find("?>") else {
                    return Err(self.err("unterminated XML processing instruction"));
                };
                self.pos += 2 + end + 2;
            } else if self.policy == DoctypePolicy::AllowPlistOnly
                && starts_with_ignore_ascii_case(self.rest(), "<!doctype")
            {
                let Some(end) = self.rest().find('>') else {
                    return Err(self.err("unterminated DOCTYPE"));
                };
                self.pos += end + 1;
            } else {
                break;
            }
        }
        Ok(())
    }

    fn parse_root(&mut self) -> Result<XmlElement, ConnectError> {
        self.skip_misc()?;
        if !self.rest().starts_with('<') {
            return Err(self.err("expected root XML element"));
        }
        let root = self.parse_element(0)?;
        self.skip_misc()?;
        if !self.rest().is_empty() {
            return Err(self.err("trailing content after root XML element"));
        }
        Ok(root)
    }

    fn parse_element(&mut self, depth: usize) -> Result<XmlElement, ConnectError> {
        if depth >= MAX_XML_DEPTH {
            return Err(self.err("XML exceeds maximum nesting depth"));
        }
        self.node_count += 1;
        if self.node_count > MAX_XML_NODES {
            return Err(self.err("XML exceeds maximum element count"));
        }
        if !self.rest().starts_with('<') {
            return Err(self.err("expected '<'"));
        }
        self.pos += 1;
        let name = self.parse_name()?;
        let mut attributes = BTreeMap::new();
        loop {
            self.skip_ws();
            if self.rest().starts_with("/>") {
                self.pos += 2;
                return Ok(XmlElement {
                    name,
                    attributes,
                    children: Vec::new(),
                    text: String::new(),
                });
            }
            if self.rest().starts_with('>') {
                self.pos += 1;
                break;
            }
            if self.rest().is_empty() {
                return Err(self.err("unterminated XML start tag"));
            }
            let attr_name = self.parse_name()?;
            self.skip_ws();
            if !self.rest().starts_with('=') {
                return Err(self.err("expected '=' after XML attribute name"));
            }
            self.pos += 1;
            self.skip_ws();
            let attr_val = self.parse_attr_value()?;
            attributes.insert(attr_name, attr_val);
        }

        let mut children = Vec::new();
        let mut text = String::new();
        loop {
            if self.rest().is_empty() {
                return Err(self.err("unterminated XML element"));
            }
            if self.rest().starts_with("</") {
                self.pos += 2;
                let close_name = self.parse_name()?;
                self.skip_ws();
                if !self.rest().starts_with('>') {
                    return Err(self.err("expected '>' in closing tag"));
                }
                self.pos += 1;
                if close_name != name {
                    return Err(self.err("mismatched XML closing tag"));
                }
                break;
            } else if self.rest().starts_with("<!--") {
                let Some(end) = self.rest()[4..].find("-->") else {
                    return Err(self.err("unterminated XML comment"));
                };
                self.pos += 4 + end + 3;
            } else if self.rest().starts_with("<![CDATA[") {
                let Some(end) = self.rest()[9..].find("]]>") else {
                    return Err(self.err("unterminated CDATA section"));
                };
                text.push_str(&self.rest()[9..9 + end]);
                self.pos += 9 + end + 3;
            } else if self.rest().starts_with("<?") {
                let Some(end) = self.rest()[2..].find("?>") else {
                    return Err(self.err("unterminated processing instruction"));
                };
                self.pos += 2 + end + 2;
            } else if self.rest().starts_with("<!") {
                return Err(self.err("unexpected XML declaration inside element"));
            } else if self.rest().starts_with('<') {
                children.push(self.parse_element(depth + 1)?);
            } else {
                let next_lt = self.rest().find('<').unwrap_or(self.rest().len());
                let raw = &self.rest()[..next_lt];
                self.pos += next_lt;
                text.push_str(&unescape_xml_entities(raw, self.label)?);
            }
        }

        Ok(XmlElement {
            name,
            attributes,
            children,
            text,
        })
    }

    fn parse_name(&mut self) -> Result<String, ConnectError> {
        let start = self.pos;
        for (idx, ch) in self.rest().char_indices() {
            let valid = if idx == 0 {
                ch.is_alphabetic() || matches!(ch, '_' | ':')
            } else {
                ch.is_alphanumeric() || matches!(ch, '_' | '-' | '.' | ':')
            };
            if !valid {
                break;
            }
            self.pos = start + idx + ch.len_utf8();
        }
        if self.pos == start {
            return Err(self.err("expected XML identifier"));
        }
        Ok(self.src[start..self.pos].to_owned())
    }

    fn parse_attr_value(&mut self) -> Result<String, ConnectError> {
        let quote = match self.rest().bytes().next() {
            Some(b'"') => '"',
            Some(b'\'') => '\'',
            _ => return Err(self.err("expected quoted XML attribute value")),
        };
        self.pos += 1;
        let Some(end) = self.rest().find(quote) else {
            return Err(self.err("unterminated XML attribute value"));
        };
        let raw = &self.rest()[..end];
        self.pos += end + 1;
        unescape_xml_entities(raw, self.label)
    }
}

fn unescape_xml_entities(raw: &str, label: &str) -> Result<String, ConnectError> {
    if !raw.contains('&') {
        return Ok(raw.to_owned());
    }
    let mut out = String::with_capacity(raw.len());
    let mut cursor = 0;
    while let Some(rel) = raw[cursor..].find('&') {
        let amp = cursor + rel;
        out.push_str(&raw[cursor..amp]);
        let after = &raw[amp + 1..];
        let Some(semi) = after.find(';') else {
            return Err(ConnectError::invalid_argument(format!(
                "invalid {label}: unterminated XML entity"
            )));
        };
        let entity = &after[..semi];
        match entity {
            "amp" => out.push('&'),
            "lt" => out.push('<'),
            "gt" => out.push('>'),
            "quot" => out.push('"'),
            "apos" => out.push('\''),
            num if num.starts_with('#') => {
                let code = if let Some(hex) = num
                    .strip_prefix("#x")
                    .or_else(|| num.strip_prefix("#X"))
                {
                    u32::from_str_radix(hex, 16).ok()
                } else {
                    num[1..].parse::<u32>().ok()
                };
                let ch = code.and_then(char::from_u32).ok_or_else(|| {
                    ConnectError::invalid_argument(format!(
                        "invalid {label}: malformed numeric XML character reference"
                    ))
                })?;
                if ch == '\0' {
                    return Err(ConnectError::invalid_argument(format!(
                        "invalid {label}: NUL character reference is forbidden"
                    )));
                }
                out.push(ch);
            }
            _ => {
                return Err(ConnectError::invalid_argument(format!(
                    "invalid {label}: unsupported XML entity '&{entity};'"
                )));
            }
        }
        cursor = amp + 1 + semi + 1;
    }
    out.push_str(&raw[cursor..]);
    Ok(out)
}

fn starts_with_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    haystack
        .get(..needle.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(needle))
}

fn contains_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    let h = haystack.as_bytes();
    let n = needle.as_bytes();
    if n.is_empty() || h.len() < n.len() {
        return false;
    }
    h.windows(n.len()).any(|w| w.eq_ignore_ascii_case(n))
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}
