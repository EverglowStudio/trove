//! Reversible presentation labels and bounded, indexed title lookup candidates.

use std::collections::BTreeSet;

use super::names::{NameFacts, NameTemplate, NameToken};
use crate::library::ItemPredicate;
use unicode_normalization::is_nfc;
use weft_core::ConnectError;

pub(super) const BUCKET_LIMIT: u32 = 128;
pub(super) const BASE_BYTES: usize = 245;
const METADATA_BYTES: usize = 96;
const CANDIDATE_LIMIT: usize = 256;
const RESERVED: &str = ".weft-publish-";
pub(super) const ELLIPSIS: char = '\u{2026}';

/// Leaves room for the largest ordinal, ` (128)`, without an identity suffix.
pub(super) fn component(value: &str) -> Result<String, ConnectError> {
    Ok(match value {
        "" => "%_".into(),
        "." => "%2E".into(),
        ".." => "%2E%2E".into(),
        _ => encode(
            value,
            BASE_BYTES,
            !is_nfc(value),
            value.starts_with(RESERVED),
        ),
    })
}

/// Decodes a complete label or a retained prefix. Interior ellipses may mark
/// truncated metadata; only a trailing unescaped ellipsis marks a title prefix.
pub(super) fn decode(base: &str) -> Result<(String, bool), ConnectError> {
    if base.is_empty()
        || base.len() > BASE_BYTES
        || base.contains(['/', '\0', '~', '(', ')'])
        || !is_nfc(base)
    {
        return Err(invalid("invalid readable view component"));
    }
    if base == "%_" {
        return Ok((String::new(), false));
    }
    let prefix = base.ends_with(ELLIPSIS);
    let value = base.strip_suffix(ELLIPSIS).unwrap_or(base);
    Ok((unescape(value)?, prefix))
}

pub(super) fn parse(name: &str) -> Result<(String, usize), ConnectError> {
    if name.len() > 255 {
        return Err(invalid("readable view name exceeds component budget"));
    }
    let (base, index) = if let Some((base, suffix)) = name.rsplit_once(" (") {
        let (ordinal, extension) = suffix
            .split_once(')')
            .ok_or_else(|| invalid("invalid readable view ordinal"))?;
        if !extension.is_empty() && !extension.starts_with('.') {
            return Err(invalid("invalid readable view ordinal extension"));
        }
        let number = ordinal
            .parse::<u32>()
            .map_err(|_| invalid("invalid readable view ordinal"))?;
        if !(2..=BUCKET_LIMIT).contains(&number) || number.to_string() != ordinal {
            return Err(invalid("invalid readable view ordinal"));
        }
        (format!("{base}{extension}"), (number - 1) as usize)
    } else {
        (name.to_owned(), 0)
    };
    validate_base(&base)?;
    if numbered(&base, index)? != name {
        return Err(invalid("noncanonical readable view ordinal"));
    }
    Ok((base, index))
}

pub(super) fn numbered(base: &str, index: usize) -> Result<String, ConnectError> {
    if index >= BUCKET_LIMIT as usize {
        return Err(ConnectError::resource_exhausted(
            "readable view name bucket exceeds 128 entries",
        ));
    }
    validate_base(base)?;
    Ok(if index == 0 {
        base.to_owned()
    } else {
        let (stem, extension) = split_extension(base);
        format!("{stem} ({}){extension}", index + 1)
    })
}

/// A complete directory can assign ordinals beyond the stateless lookup budget.
/// Literal parentheses and tildes are escaped in every base.
#[cfg(any(test, not(target_arch = "wasm32")))]
pub(super) fn numbered_materialized(
    base: &str,
    rank: usize,
    used: &BTreeSet<String>,
) -> Result<String, ConnectError> {
    numbered_materialized_with(base, rank, used.len(), |candidate| {
        Ok(used.contains(candidate))
    })
}

pub(super) fn numbered_materialized_with(
    base: &str,
    rank: usize,
    used_len: usize,
    mut contains: impl FnMut(&str) -> Result<bool, ConnectError>,
) -> Result<String, ConnectError> {
    if rank < BUCKET_LIMIT as usize {
        return numbered(base, rank);
    }
    validate_base(base)?;
    let ordinal = rank
        .checked_add(1)
        .ok_or_else(super::executor::name_capacity)?;
    let suffix = format!(" ({ordinal})");
    let (stem, ext) = split_extension(base);
    let name = if base.len() + suffix.len() <= 255 {
        format!("{stem}{suffix}{ext}")
    } else {
        let (stem, ext) = if ext.len() <= 32 {
            (stem, ext)
        } else {
            (base, "")
        };
        let hash = blake3::hash(base.as_bytes()).to_hex();
        // Each attempt has a different tag even on a full hash collision. One
        // more candidate than the number of assigned names guarantees a slot.
        let mut chosen = None;
        for attempt in 0..=used_len {
            let tag = if attempt <= 12 {
                hash[..16 + 4 * attempt].to_owned()
            } else {
                format!("{hash}{attempt:x}")
            };
            let budget = 255 - 1 - tag.len() - suffix.len() - ext.len();
            let mut end = stem.floor_char_boundary(budget);
            // The base can also encode one Unicode scalar as several %XX bytes.
            while end > 0 && unescape(&stem[..end]).is_err() {
                end = stem.floor_char_boundary(end - 1);
            }
            let prefix = &stem[..end];
            let candidate = format!("{prefix}~{tag}{suffix}{ext}");
            if !contains(&candidate)? {
                chosen = Some(candidate);
                break;
            }
        }
        chosen.ok_or_else(super::executor::name_capacity)?
    };
    if name.len() > 255
        || name.is_empty()
        || matches!(name.as_str(), "." | "..")
        || name.starts_with(RESERVED)
        || name.contains(['/', '\0'])
        || !is_nfc(&name)
    {
        return Err(invalid("invalid materialized directory name"));
    }
    Ok(name)
}

/// The allocation rule is shared by files and directories: transparent nodes
/// occupy one namespace, including labels that happen to have an extension.
pub(super) fn split_extension(value: &str) -> (&str, &str) {
    match value.rsplit_once('.') {
        Some((stem, extension)) if !stem.is_empty() && !extension.is_empty() => {
            (stem, &value[stem.len()..])
        }
        _ => (value, ""),
    }
}

pub(super) fn validate_template(template: &NameTemplate) -> Result<(), ConnectError> {
    template.render(&NameFacts::default())?;
    if !matches!(
        template.tokens.last(),
        Some(NameToken::Title | NameToken::DateTitle)
    ) || template
        .tokens
        .iter()
        .filter(|token| matches!(token, NameToken::Title | NameToken::DateTitle))
        .count()
        != 1
        || (template.tokens.len() > 1 && template.separator.is_empty())
    {
        return Err(invalid(
            "directory names require one terminal title and a nonempty token separator",
        ));
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn render(template: &NameTemplate, facts: &NameFacts) -> Result<String, ConnectError> {
    render_with(template, facts, &[])
}

pub(super) fn render_with(
    template: &NameTemplate,
    facts: &NameFacts,
    providers: &[super::presets::ProviderViewSpec],
) -> Result<String, ConnectError> {
    validate_template(template)?;
    if super::date_layout::is_date_work_template(template) {
        return super::date_layout::render_date_work_folder(facts, providers);
    }
    let raw = template.render_with(facts, providers)?;
    let base = component(&raw)?;
    if !base.ends_with(ELLIPSIS) {
        return Ok(base);
    }

    // An empty token list is invalid to NameTemplate::render. A nonempty list
    // must use its normal rendering so absent metadata is omitted identically.
    let prefix_tokens = &template.tokens[..template.tokens.len() - 1];
    let metadata = if prefix_tokens.is_empty() {
        String::new()
    } else {
        NameTemplate {
            tokens: prefix_tokens.to_vec(),
            separator: template.separator.clone(),
        }
        .render_with(facts, providers)?
    };
    if metadata.is_empty() {
        return Ok(base);
    }

    // Use the complete label's normalization decision for every part. This
    // keeps NFC and NFD source strings distinct even across token boundaries.
    let non_ascii = !is_nfc(&raw);
    let metadata = encode(
        &metadata,
        METADATA_BYTES,
        non_ascii,
        raw.starts_with(RESERVED),
    );
    let separator = encode(&template.separator, BASE_BYTES, non_ascii, false);
    let title = if facts.title.is_empty() {
        "untitled"
    } else {
        &facts.title
    };
    // A separator is at most 16 raw / 48 encoded bytes, leaving at least 104
    // bytes for the title: enough for any first encoded scalar and an ellipsis.
    let title = encode(
        title,
        BASE_BYTES - metadata.len() - separator.len(),
        non_ascii,
        false,
    );
    Ok(format!("{metadata}{separator}{title}"))
}

/// Produces indexed candidates only. The caller still compares the rendered
/// name, since metadata and titles can themselves contain the separator.
pub(super) fn title_predicate(
    base: &str,
    template: &NameTemplate,
) -> Result<ItemPredicate, ConnectError> {
    validate_template(template)?;
    validate_base(base)?;
    let mut candidates = BTreeSet::new();
    let (value, prefix) = decode(base)?;
    insert_candidate(&mut candidates, value, prefix)?;

    if !template.separator.is_empty() {
        // A non-NFC value elsewhere in the rendered label also escapes a
        // Unicode separator. Both spellings can therefore delimit the title.
        let separators: BTreeSet<_> = [!is_nfc(&template.separator), true]
            .into_iter()
            .map(|non_ascii| encode(&template.separator, BASE_BYTES, non_ascii, false))
            .collect();
        for separator in separators {
            // Unlike match_indices, this also visits overlapping separators.
            for (start, _) in base.char_indices() {
                if let Some(suffix) = base[start..].strip_prefix(&separator)
                    && let Ok((value, prefix)) = decode(suffix)
                {
                    insert_candidate(&mut candidates, value, prefix)?;
                }
            }
        }
    }
    Ok(ItemPredicate::Or {
        predicates: candidates
            .into_iter()
            .map(|(value, prefix)| ItemPredicate::Title { value, prefix })
            .collect(),
    })
}

fn insert_candidate(
    candidates: &mut BTreeSet<(String, bool)>,
    value: String,
    prefix: bool,
) -> Result<(), ConnectError> {
    // Metadata may contain NUL, but stored titles and their indexed predicates
    // cannot. Such a suffix must not invalidate the other title candidates.
    if value.contains('\0') || (prefix && value.is_empty()) {
        return Ok(());
    }
    let untitled = !prefix && value == "untitled";
    candidates.insert((value, prefix));
    if untitled {
        candidates.insert((String::new(), false));
    }
    if candidates.len() > CANDIDATE_LIMIT {
        return Err(ConnectError::resource_exhausted(
            "readable view title candidate budget exceeded",
        ));
    }
    Ok(())
}

fn validate_base(base: &str) -> Result<(), ConnectError> {
    let (raw, _) = decode(base)?;
    let canonical = if base.contains(ELLIPSIS) {
        // Truncation may remove the non-NFC tail that required all non-ASCII
        // characters to be escaped. Preserve that valid prefix spelling too.
        canonical_prefix(base, !is_nfc(&raw))? == base || canonical_prefix(base, true)? == base
    } else {
        component(&raw)? == base
    };
    if !canonical {
        return Err(invalid("noncanonical readable view component"));
    }
    Ok(())
}

fn canonical_prefix(base: &str, non_ascii: bool) -> Result<String, ConnectError> {
    let mut result = String::new();
    for (index, part) in base.split(ELLIPSIS).enumerate() {
        if index > 0 {
            result.push(ELLIPSIS);
        }
        let raw = unescape(part)?;
        result.push_str(&encode(
            &raw,
            usize::MAX,
            non_ascii,
            index == 0 && raw.starts_with(RESERVED),
        ));
    }
    Ok(result)
}

/// Appends whole encoded Unicode scalars only. `retained` is the last boundary
/// with room for an ellipsis if the next scalar exceeds the full budget.
pub(super) fn encode(value: &str, limit: usize, non_ascii: bool, leading_dot: bool) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut result = String::with_capacity(value.len().min(limit));
    let mut retained = 0;
    for (offset, ch) in value.char_indices() {
        if matches!(ch, '%' | '~' | '/' | '\0' | '(' | ')' | ELLIPSIS)
            || (non_ascii && !ch.is_ascii())
            || (leading_dot && offset == 0 && ch == '.')
        {
            let mut bytes = [0; 4];
            for byte in ch.encode_utf8(&mut bytes).bytes() {
                result.push('%');
                result.push(char::from(HEX[usize::from(byte >> 4)]));
                result.push(char::from(HEX[usize::from(byte & 15)]));
            }
        } else {
            result.push(ch);
        }
        if result.len() > limit {
            result.truncate(retained);
            result.push(ELLIPSIS);
            return result;
        }
        if result.len() <= limit - ELLIPSIS.len_utf8() {
            retained = result.len();
        }
    }
    result
}

pub(super) fn unescape(value: &str) -> Result<String, ConnectError> {
    let mut raw = Vec::with_capacity(value.len());
    let mut bytes = value.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let high = bytes.next().and_then(hex);
            let low = bytes.next().and_then(hex);
            let (Some(high), Some(low)) = (high, low) else {
                return Err(invalid("malformed readable view escape"));
            };
            raw.push(high * 16 + low);
        } else {
            raw.push(byte);
        }
    }
    String::from_utf8(raw).map_err(|_| invalid("readable view escape is not UTF-8"))
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

fn invalid(message: &'static str) -> ConnectError {
    ConnectError::invalid_argument(message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn template(tokens: Vec<NameToken>, separator: &str) -> NameTemplate {
        NameTemplate {
            tokens,
            separator: separator.into(),
        }
    }

    fn title_template() -> NameTemplate {
        template(vec![NameToken::Title], "")
    }

    fn title_candidates(base: &str, template: &NameTemplate) -> BTreeSet<(String, bool)> {
        let ItemPredicate::Or { predicates } = title_predicate(base, template).unwrap() else {
            panic!("expected a title candidate disjunction");
        };
        let count = predicates.len();
        let candidates: BTreeSet<_> = predicates
            .into_iter()
            .map(|predicate| match predicate {
                ItemPredicate::Title { value, prefix } => (value, prefix),
                _ => panic!("expected indexed title predicates only"),
            })
            .collect();
        assert_eq!(count, candidates.len());
        assert!(count <= CANDIDATE_LIMIT);
        assert!(!candidates.contains(&(String::new(), true)));
        assert!(candidates.iter().all(|(value, _)| !value.contains('\0')));
        candidates
    }

    #[test]
    fn escaped_components_round_trip_without_identity_suffixes() {
        for (raw, escaped) in [
            ("", "%_"),
            (".", "%2E"),
            ("..", "%2E%2E"),
            (".weft-publish-draft", "%2Eweft-publish-draft"),
            ("x.weft-publish-draft", "x.weft-publish-draft"),
            ("100%/a\0~(2)…", "100%25%2Fa%00%7E%282%29%E2%80%A6"),
            ("name (128)", "name %28128%29"),
            ("%_", "%25_"),
            ("caf\u{e9} 世界", "caf\u{e9} 世界"),
            ("cafe\u{301} 世界", "cafe%CC%81 %E4%B8%96%E7%95%8C"),
        ] {
            let base = component(raw).unwrap();
            assert_eq!(base, escaped);
            assert!(is_nfc(&base));
            assert_eq!(decode(&base).unwrap(), (raw.into(), false));
            assert_eq!(parse(&base).unwrap(), (base.clone(), 0));
        }
        assert_ne!(component("é").unwrap(), component("e\u{301}").unwrap());
    }

    #[test]
    fn truncation_preserves_encoded_scalars_and_ordinal_budget() {
        for raw in [
            "a".repeat(BASE_BYTES),
            "a".repeat(BASE_BYTES + 1),
            "界".repeat(100),
            "😀".repeat(100),
            "…".repeat(40),
            "é".repeat(100) + "e\u{301}",
            "a".repeat(BASE_BYTES - 7) + "e\u{301}" + &"z".repeat(20),
        ] {
            let base = component(&raw).unwrap();
            assert!(base.len() <= BASE_BYTES);
            let (decoded, prefix) = decode(&base).unwrap();
            assert!(raw.starts_with(&decoded));
            assert!(!decoded.is_empty());
            assert_eq!(prefix, decoded != raw);
            for index in [0, 1, 9, 99, 127] {
                let name = numbered(&base, index).unwrap();
                assert!(name.len() <= 255);
                assert_eq!(parse(&name).unwrap(), (base.clone(), index));
            }
        }
        let base = component(&"a".repeat(BASE_BYTES)).unwrap();
        assert_eq!(numbered(&base, 127).unwrap().len(), BASE_BYTES + 6);
        assert_eq!(
            decode("literal%E2%80%A6").unwrap(),
            ("literal…".into(), false)
        );
        assert_eq!(decode("prefix…").unwrap(), ("prefix".into(), true));
    }

    #[test]
    fn materialized_ordinals_preserve_extensions_and_disambiguate_truncated_bases() {
        let common = "é".repeat(122);
        let bases = [
            format!("{common}A"),
            format!("{common}B"),
            format!("{}.vid", "x".repeat(BASE_BYTES - 4)),
            format!("s.{}", "x".repeat(BASE_BYTES - 2)),
            component(&format!("{}e\u{301}!", "😀".repeat(60))).unwrap(),
        ];
        let mut used = BTreeSet::new();
        for base in &bases {
            assert!(base.len() <= BASE_BYTES);
            assert!(base.len() >= BASE_BYTES - 3);
            for rank in 0..128 {
                assert_eq!(
                    numbered_materialized(base, rank, &used).unwrap(),
                    numbered(base, rank).unwrap(),
                );
            }
            for rank in 99_999_999..=100_000_005 {
                let name = numbered_materialized(base, rank, &used).unwrap();
                assert!(name.contains('~') || base.len() + format!(" ({})", rank + 1).len() <= 255);
                if let Some((prefix, _)) = name.split_once('~') {
                    assert!(unescape(prefix).is_ok());
                }
                assert!(is_nfc(&name) && name.len() <= 255);
                assert!(!name.is_empty() && !name.contains(['/', '\0']));
                assert!(!matches!(name.as_str(), "." | "..") && !name.starts_with(RESERVED));
                let ext = if base.ends_with(".vid") { ".vid" } else { "" };
                assert!(name.ends_with(&format!(" ({}){ext}", rank + 1)));
                let hashed = name.contains('~');
                assert!(used.insert(name));
                // Force the shortest hash spelling to collide with an existing name.
                if hashed {
                    let widened = numbered_materialized(base, rank, &used).unwrap();
                    assert!(used.insert(widened));
                }
            }
        }
    }

    #[test]
    fn malformed_and_noncanonical_names_are_rejected() {
        for base in [
            "", "%", "%2", "%GG", "%FF", "%C3", "%_x", "x%_", "%_…", "a/b", "a\0b", "e\u{301}",
            "a~b", "a(b)",
        ] {
            assert!(decode(base).is_err(), "{base:?}");
        }
        for name in [
            ".",
            "..",
            ".weft-publish-draft",
            "%41",
            "%2f",
            "%C3%A9",
            "%41…",
            "name (1)",
            "name (0)",
            "name (129)",
            "name (02)",
            "name (+2)",
            "name (-2)",
            "name (2 )",
            "name (2)tail",
            "name (2",
            "name(2)",
            " (2)",
            "name (2) (3)",
            "name (99999999999999999999)",
        ] {
            assert!(parse(name).is_err(), "{name:?}");
        }
        assert!(decode(&"a".repeat(BASE_BYTES + 1)).is_err());
        assert!(parse(&format!("{} (128)", "a".repeat(BASE_BYTES + 1))).is_err());
        assert!(numbered("valid", 128).is_err());
        assert!(numbered("valid", usize::MAX).is_err());
        assert!(numbered("already (2)", 1).is_err());
    }

    #[test]
    fn directory_templates_keep_exactly_one_terminal_title() {
        for invalid_template in [
            template(vec![], ""),
            template(vec![NameToken::Creator], " - "),
            template(vec![NameToken::Title, NameToken::Creator], " - "),
            template(vec![NameToken::Title, NameToken::Title], " - "),
            template(vec![NameToken::Creator, NameToken::Title], ""),
            template(vec![NameToken::Title], "/"),
            template(vec![NameToken::Title], "\0"),
            template(vec![NameToken::Title], &"s".repeat(17)),
            template(vec![NameToken::Title; 17], " - "),
            template(
                vec![
                    NameToken::Literal {
                        value: "x".repeat(1025),
                    },
                    NameToken::Title,
                ],
                " - ",
            ),
        ] {
            assert!(validate_template(&invalid_template).is_err());
            assert!(render(&invalid_template, &NameFacts::default()).is_err());
        }
        validate_template(&title_template()).unwrap();
        validate_template(&template(vec![NameToken::Creator, NameToken::Title], " - ")).unwrap();
    }

    #[test]
    fn compound_labels_preserve_metadata_and_separator_inside_titles() {
        let template = template(
            vec![
                NameToken::Literal {
                    value: "Collection (2)".into(),
                },
                NameToken::Creator,
                NameToken::SourceLabel,
                NameToken::Title,
            ],
            " - ",
        );
        let facts = NameFacts {
            title: "chapter - 2%/…".into(),
            creator: Some("A - B".into()),
            ..NameFacts::default()
        };
        let base = render(&template, &facts).unwrap();
        assert_eq!(
            base,
            "Collection %282%29 - A - B - chapter - 2%25%2F%E2%80%A6"
        );
        assert_eq!(
            decode(&base).unwrap(),
            (template.render(&facts).unwrap(), false)
        );
        assert_eq!(
            parse(&numbered(&base, 1).unwrap()).unwrap(),
            (base.clone(), 1)
        );
        let candidates = title_candidates(&base, &template);
        assert!(candidates.contains(&(facts.title, false)));
        assert!(candidates.contains(&("2%/…".into(), false)));
    }

    #[test]
    fn long_metadata_retains_a_bounded_queryable_title() {
        let template = template(vec![NameToken::Creator, NameToken::Title], " - ");
        for title in ["😀 chapter - ".repeat(40), "short".into(), String::new()] {
            let facts = NameFacts {
                title,
                creator: Some("界%".repeat(200)),
                ..NameFacts::default()
            };
            let base = render(&template, &facts).unwrap();
            let (metadata, title_part) = base.split_once(" - ").unwrap();
            assert!(metadata.len() <= METADATA_BYTES);
            assert!(metadata.ends_with(ELLIPSIS));
            let (retained, prefix) = decode(title_part).unwrap();
            assert!(!retained.is_empty());
            let raw_title = if facts.title.is_empty() {
                "untitled"
            } else {
                &facts.title
            };
            assert!(raw_title.starts_with(&retained));
            assert_eq!(prefix, retained != raw_title);
            assert!(title_candidates(&base, &template).contains(&(retained, prefix)));
            assert!(numbered(&base, 127).unwrap().len() <= 255);
        }
    }

    #[test]
    fn omitted_or_absent_metadata_keeps_the_title_at_the_start() {
        for template in [
            title_template(),
            template(
                vec![NameToken::Creator, NameToken::SourceLabel, NameToken::Title],
                " - ",
            ),
        ] {
            let facts = NameFacts {
                title: "title".repeat(100),
                ..NameFacts::default()
            };
            let base = render(&template, &facts).unwrap();
            assert_eq!(base, component(&facts.title).unwrap());
            assert!(title_candidates(&base, &template).contains(&decode(&base).unwrap()));
            let untitled = render(&template, &NameFacts::default()).unwrap();
            assert_eq!(untitled, "untitled");
            let candidates = title_candidates(&untitled, &template);
            assert!(candidates.contains(&("untitled".into(), false)));
            assert!(candidates.contains(&(String::new(), false)));
        }
    }

    #[test]
    fn unicode_and_overlapping_separators_keep_the_real_title_candidate() {
        for (metadata, separator, title) in [
            ("a", "aa", "abc"),
            ("café", "é", "e\u{301}échapter"),
            ("e\u{301}", "é", "café"),
            ("prefix", "%()…", "part%()…two"),
            ("prefix", ".", ".."),
            ("e", "\u{301}", "chapter"),
        ] {
            let template = template(vec![NameToken::Creator, NameToken::Title], separator);
            let facts = NameFacts {
                title: title.into(),
                creator: Some(metadata.into()),
                ..NameFacts::default()
            };
            let base = render(&template, &facts).unwrap();
            assert!(title_candidates(&base, &template).contains(&(title.into(), false)));
        }
    }

    #[test]
    fn nul_metadata_candidates_do_not_invalidate_the_real_title() {
        let template = template(
            vec![
                NameToken::Literal {
                    value: "prefix\0metadata".into(),
                },
                NameToken::Title,
            ],
            " - ",
        );
        for title in ["valid title".into(), "long title".repeat(50)] {
            let facts = NameFacts {
                title,
                ..NameFacts::default()
            };
            let base = render(&template, &facts).unwrap();
            let (_, title_part) = base.split_once(" - ").unwrap();
            let candidate = decode(title_part).unwrap();
            assert!(title_candidates(&base, &template).contains(&candidate));
        }
        let mut candidates = BTreeSet::new();
        insert_candidate(&mut candidates, "nul\0prefix".into(), true).unwrap();
        insert_candidate(&mut candidates, "nul\0exact".into(), false).unwrap();
        assert!(candidates.is_empty());
    }

    #[test]
    fn predicate_candidates_are_deduplicated_and_bounded() {
        assert!(title_candidates("…", &title_template()).is_empty());
        let template = template(vec![NameToken::Creator, NameToken::Title], "a");
        let candidates = title_candidates(&"a".repeat(BASE_BYTES), &template);
        assert_eq!(candidates.len(), BASE_BYTES);
        let mut candidates = BTreeSet::new();
        for index in 0..CANDIDATE_LIMIT {
            insert_candidate(&mut candidates, index.to_string(), false).unwrap();
        }
        insert_candidate(&mut candidates, "0".into(), false).unwrap();
        assert_eq!(candidates.len(), CANDIDATE_LIMIT);
        assert_eq!(
            insert_candidate(&mut candidates, "extra".into(), false)
                .unwrap_err()
                .code,
            ConnectError::resource_exhausted("").code,
        );
    }
}
