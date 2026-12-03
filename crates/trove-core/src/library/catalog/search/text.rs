use super::SearchMatch;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use unicode_normalization::{UnicodeNormalization, char::is_combining_mark};
use weft_core::ConnectError;

const MAX_QUERY_CHARS: usize = 128;
const MAX_QUERY_BYTES: usize = 1024;
const GRAM_WIDTH: usize = 3;
const MIN_LITERAL_LATIN: usize = 3;
const MAX_LITERAL_LATIN: usize = 12;

fn normalized(value: &str) -> String {
    let folded: String = value
        .nfkc()
        .flat_map(char::to_lowercase)
        .nfd()
        .filter(|ch| !is_combining_mark(*ch))
        .map(|ch| if ch.is_alphanumeric() { ch } else { ' ' })
        .collect();
    folded.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn is_han(ch: char) -> bool {
    matches!(ch as u32, 0x3400..=0x4dbf | 0x4e00..=0x9fff | 0x20000..=0x323af)
}

fn code(value: &str) -> Option<String> {
    let compact: String = value
        .nfkc()
        .filter(|ch| !ch.is_whitespace() && *ch != '-' && *ch != '_')
        .map(|ch| ch.to_ascii_lowercase())
        .collect();
    (compact.len() <= MAX_QUERY_CHARS
        && compact.bytes().all(|byte| byte.is_ascii_alphanumeric())
        && compact.bytes().any(|byte| byte.is_ascii_digit()))
    .then_some(compact)
}

fn codes(value: &str) -> BTreeSet<String> {
    let folded: String = value.nfkc().collect();
    let mut keys = BTreeSet::new();
    for part in folded.split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '-' && ch != '_') {
        keys.extend(code(part));
        keys.extend(part.split(['-', '_']).filter_map(code));
    }
    keys
}

/// Keys are a necessary condition for a match. Exact matching and ranking still
/// inspect the validated field, so short keys never imply partial number matches.
#[derive(Clone)]
pub(super) struct QueryText {
    folded: String,
    compact: String,
    identifier: Option<String>,
    has_digit: bool,
    fuzzy: Option<Vec<char>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum LiteralQuery<'a> {
    Han(&'a str),
    Latin(&'a str),
}

impl<'a> LiteralQuery<'a> {
    pub(super) fn term(self) -> &'a str {
        match self {
            Self::Han(term) | Self::Latin(term) => term,
        }
    }
}

impl QueryText {
    pub(super) fn new(value: &str) -> Result<Self, ConnectError> {
        if value.len() > MAX_QUERY_BYTES || value.contains('\0') {
            return Err(ConnectError::invalid_argument("invalid search text"));
        }
        let folded = normalized(value);
        let compact: String = folded.chars().filter(|ch| *ch != ' ').collect();
        let chars: Vec<_> = compact.chars().collect();
        if !(1..=MAX_QUERY_CHARS).contains(&chars.len()) {
            return Err(ConnectError::invalid_argument("invalid search text length"));
        }
        let has_digit = chars.iter().any(|ch| ch.is_numeric());
        let min_fuzzy_chars = if chars.iter().any(|ch| is_han(*ch)) {
            4
        } else {
            5
        };
        Ok(Self {
            folded,
            compact,
            identifier: code(value),
            has_digit,
            fuzzy: (!has_digit && chars.len() >= min_fuzzy_chars).then_some(chars),
        })
    }

    pub(super) fn keys(&self) -> BTreeSet<String> {
        self.keys_with_tail(None)
    }

    pub(super) fn literal(&self) -> Option<LiteralQuery<'_>> {
        if !self.has_digit
            && self.folded.chars().all(is_han)
            && self.folded.chars().count() <= GRAM_WIDTH
        {
            return Some(LiteralQuery::Han(&self.folded));
        }
        if (MIN_LITERAL_LATIN..=MAX_LITERAL_LATIN).contains(&self.folded.len())
            && self.folded.bytes().all(|byte| byte.is_ascii_alphabetic())
        {
            return Some(LiteralQuery::Latin(&self.folded));
        }
        None
    }

    pub(super) fn alternate_keys(&self) -> Option<BTreeSet<String>> {
        let chars = self.fuzzy.as_deref()?;
        if chars.iter().any(char::is_ascii_alphabetic) {
            let mut han = chars.iter().copied().filter(|ch| is_han(*ch));
            if let (Some(first), Some(second)) = (han.next(), han.next()) {
                // Literal and mixed readings preserve both Han characters.
                // A single edit still preserves at least one of them.
                return Some(
                    [first, second]
                        .map(|ch| gram_key(std::iter::once(ch)))
                        .into(),
                );
            }
        }
        if chars.len() > GRAM_WIDTH * 2 + 1 && chars.iter().all(char::is_ascii_alphabetic) {
            // Leave a gap between the anchors so even an adjacent swap
            // cannot change both.
            return Some(self.keys_with_tail(Some(GRAM_WIDTH + 1)));
        }
        None
    }

    fn keys_with_tail(&self, tail: Option<usize>) -> BTreeSet<String> {
        let mut keys = BTreeSet::new();
        if let Some(identifier) = &self.identifier {
            keys.insert(format!("n{identifier}"));
        }
        let chars: Vec<_> = self.compact.chars().collect();
        // A literal match can retain spaces. Its first contiguous word also exists
        // in the index independently of the other words.
        let first = self.folded.split_whitespace().next().unwrap_or_default();
        keys.insert(gram_key(first.chars().take(GRAM_WIDTH)));
        if self.fuzzy.is_some() {
            // One edit leaves one of these disjoint anchors. If a transposition
            // straddles adjacent anchors, admit the swapped prefix explicitly.
            let prefix = (chars.len() / 2).min(GRAM_WIDTH);
            let suffix =
                tail.unwrap_or_else(|| chars.len() - (chars.len() - prefix).min(GRAM_WIDTH));
            keys.insert(gram_key(chars[..prefix].iter().copied()));
            keys.insert(gram_key(chars[suffix..].iter().copied().take(GRAM_WIDTH)));
            if suffix == prefix {
                keys.insert(gram_key(
                    chars[..prefix - 1].iter().copied().chain([chars[suffix]]),
                ));
            }
        }
        if !self.has_digit {
            // In mixed input the Han run is invariant, even when Latin syllables
            // and initials are interleaved around it.
            if let Some(start) = chars.iter().position(|ch| is_han(*ch)) {
                keys.insert(gram_key(
                    chars[start..]
                        .iter()
                        .copied()
                        .take_while(|ch| is_han(*ch))
                        .take(GRAM_WIDTH),
                ));
            } else {
                keys.insert(gram_key(chars.iter().copied().take(GRAM_WIDTH)));
            }
        }
        keys
    }
}

fn gram_key(chars: impl Iterator<Item = char>) -> String {
    std::iter::once('g').chain(chars).collect()
}

fn grams(value: &str, keys: &mut BTreeSet<String>) {
    let chars: Vec<_> = value.chars().collect();
    for width in 1..=GRAM_WIDTH {
        for window in chars.windows(width) {
            keys.insert(gram_key(window.iter().copied()));
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Unit {
    literal: char,
    reading: String,
}

impl Unit {
    fn choices(&self) -> [(String, SearchMatch); 3] {
        [
            (self.literal.to_string(), SearchMatch::Original),
            (self.reading.clone(), SearchMatch::Pinyin),
            (
                self.reading.chars().take(1).collect(),
                SearchMatch::Initials,
            ),
        ]
    }
}

fn units(word: &str) -> Vec<Unit> {
    let literal = || {
        word.chars()
            .map(|literal| Unit {
                literal,
                reading: String::new(),
            })
            .collect()
    };
    if !word.chars().any(is_han) {
        return literal();
    }
    let pinyin = pinyin::Converter::new(word)
        .without_tone()
        .yu_to_u()
        .convert();
    let mut units = Vec::new();
    for (token, reading) in pinyin.words().iter().zip(pinyin.iter()) {
        let mut chars = token.text.chars();
        let Some(first) = chars.next() else {
            continue;
        };
        if chars.next().is_none()
            && is_han(first)
            && reading.bytes().all(|byte| byte.is_ascii_lowercase())
        {
            units.push(Unit {
                literal: first,
                reading,
            });
        } else {
            units.extend(token.text.chars().map(|literal| Unit {
                literal,
                reading: String::new(),
            }));
        }
    }
    if !units.iter().map(|unit| unit.literal).eq(word.chars()) {
        return literal();
    }
    units
}

/// Probe every short Latin sequence that starts on a letter or a syllable
/// boundary. A width-three key visits at most three adjacent units, regardless
/// of how many full syllables and initials the entire field can combine.
fn romanized_keys(units: &[Unit], mut value: String, keys: &mut BTreeSet<String>) {
    let left = GRAM_WIDTH - value.len();
    if left == 0 {
        return;
    }
    let Some((unit, rest)) = units.split_first() else {
        return;
    };
    if unit.reading.is_empty() {
        if unit.literal.is_ascii_alphanumeric() {
            value.push(unit.literal);
            keys.insert(gram_key(value.chars()));
            romanized_keys(rest, value, keys);
        }
        return;
    }
    value.push_str(&unit.reading[..1]);
    keys.insert(gram_key(value.chars()));
    romanized_keys(rest, value.clone(), keys);
    for letter in unit.reading.bytes().skip(1).take(left - 1) {
        value.push(char::from(letter));
        keys.insert(gram_key(value.chars()));
    }
    if unit.reading.len() <= left && unit.reading.len() > 1 {
        romanized_keys(rest, value, keys);
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct SearchText {
    folded: String,
    codes: BTreeSet<String>,
    /// One contextual reading per character, with no combinatorial expansion.
    units: Vec<Unit>,
    han: bool,
}

impl SearchText {
    pub(super) fn new(value: &str) -> Self {
        let folded = normalized(value);
        let han = folded.chars().any(is_han);
        let units = if han {
            folded.split_whitespace().flat_map(units).collect()
        } else {
            Vec::new()
        };
        Self {
            folded,
            codes: codes(value),
            units,
            han,
        }
    }

    pub(super) fn keys(&self, keys: &mut BTreeSet<String>) {
        let literal: String = self.folded.chars().filter(|ch| *ch != ' ').collect();
        grams(&literal, keys);
        keys.extend(self.codes.iter().map(|code| format!("n{code}")));
        if self.han {
            grams(&self.pinyin(), keys);
            for start in 0..self.units.len() {
                romanized_keys(&self.units[start..], String::new(), keys);
            }
        }
    }

    pub(super) fn literals(&self, include_latin: bool, mut visit: impl FnMut(&str, SearchMatch)) {
        let mut emit = |term: &str| {
            let matched = if term == self.folded {
                SearchMatch::Exact
            } else {
                SearchMatch::Original
            };
            visit(term, matched);
        };
        // Fields with Han also match the literal choices of the reading
        // units. That path joins normalized words before matching.
        let compact;
        let literal = if self.han {
            compact = self.folded.replace(' ', "");
            compact.as_str()
        } else {
            self.folded.as_str()
        };
        if self.han {
            for run in literal.split(|ch: char| !is_han(ch) || ch.is_numeric()) {
                for (start, _) in run.char_indices() {
                    let suffix = &run[start..];
                    for (end, ch) in suffix.char_indices().take(GRAM_WIDTH) {
                        emit(&suffix[..end + ch.len_utf8()]);
                    }
                }
            }
        }
        if include_latin {
            for word in literal.split(|ch: char| !ch.is_ascii_alphabetic()) {
                for width in MIN_LITERAL_LATIN..=MAX_LITERAL_LATIN.min(word.len()) {
                    emit(&word[..width]);
                }
            }
        }
    }

    pub(super) fn literal_match(&self, term: &str) -> Option<SearchMatch> {
        if term == self.folded {
            return Some(SearchMatch::Exact);
        }
        let characters = term.chars();
        (self.folded.contains(term)
            || (self.han
                && self
                    .units
                    .windows(characters.clone().count())
                    .any(|units| units.iter().map(|unit| unit.literal).eq(characters.clone()))))
        .then_some(SearchMatch::Original)
    }

    fn pinyin(&self) -> String {
        let mut value = String::new();
        for unit in &self.units {
            if unit.reading.is_empty() {
                value.push(unit.literal);
            } else {
                value.push_str(&unit.reading);
            }
        }
        value
    }

    pub(super) fn matches(&self, query: &QueryText) -> Option<SearchMatch> {
        if query
            .identifier
            .as_ref()
            .is_some_and(|number| self.codes.contains(number))
        {
            return Some(SearchMatch::Identifier);
        }
        if self.folded == query.folded {
            return Some(SearchMatch::Exact);
        }
        if self
            .folded
            .match_indices(&query.folded)
            .any(|(start, value)| {
                !query.has_digit || {
                    let end = start + value.len();
                    !self.folded[..start].ends_with(char::is_alphanumeric)
                        && !self.folded[end..].starts_with(char::is_alphanumeric)
                }
            })
        {
            return Some(SearchMatch::Original);
        }
        if query.has_digit {
            return None;
        }
        if let Some(rank) = self.romanized(&query.compact) {
            return Some(rank);
        }
        let needle = query.fuzzy.as_ref()?;
        let literal: Vec<_> = self.folded.chars().filter(|ch| *ch != ' ').collect();
        (near_one(&literal, needle)
            || (self.han && near_one(&self.pinyin().chars().collect::<Vec<_>>(), needle)))
        .then_some(SearchMatch::Typo)
    }

    fn romanized(&self, needle: &str) -> Option<SearchMatch> {
        let mut best = None;
        for start in 0..self.units.len() {
            let mut offsets = BTreeMap::from([(0, SearchMatch::Original)]);
            for unit in &self.units[start..] {
                let mut next = BTreeMap::new();
                for (offset, rank) in offsets {
                    let remainder = &needle[offset..];
                    for (choice, kind) in unit.choices() {
                        if choice.is_empty() || (kind == SearchMatch::Initials && needle.len() == 1)
                        {
                            continue;
                        }
                        let rank = rank.max(kind);
                        if choice.starts_with(remainder) {
                            best =
                                Some(best.map_or(rank, |previous: SearchMatch| previous.min(rank)));
                        } else if remainder.starts_with(&choice) {
                            next.entry(offset + choice.len())
                                .and_modify(|other: &mut SearchMatch| *other = (*other).min(rank))
                                .or_insert(rank);
                        }
                    }
                }
                if next.is_empty() {
                    break;
                }
                offsets = next;
            }
            if best == Some(SearchMatch::Original) {
                break;
            }
        }
        best
    }
}

fn near_one(text: &[char], needle: &[char]) -> bool {
    let width = needle.len();
    for size in width - 1..=width + 1 {
        for candidate in text.windows(size) {
            if !candidate.iter().any(|ch| ch.is_numeric()) && at_most_one_edit(candidate, needle) {
                return true;
            }
        }
    }
    false
}

fn at_most_one_edit(left: &[char], right: &[char]) -> bool {
    let common = left.iter().zip(right).take_while(|(a, b)| a == b).count();
    let left = &left[common..];
    let right = &right[common..];
    match left.len().cmp(&right.len()) {
        std::cmp::Ordering::Less => left == &right[1..],
        std::cmp::Ordering::Greater => &left[1..] == right,
        std::cmp::Ordering::Equal => {
            left.is_empty()
                || left[1..] == right[1..]
                || (left.len() > 1
                    && left[0] == right[1]
                    && left[1] == right[0]
                    && left[2..] == right[2..])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alternate_anchors_admit_single_edits_and_adjacent_swaps() {
        for (value, queries) in [
            (
                "重庆夜景",
                &[
                    "chxngqing",
                    "chongx ing",
                    "chongqign",
                    "chonqging",
                    "chongquing",
                ][..],
            ),
            ("重庆yj", &["重良yj", "良庆yj", "庆重yj", "重庆jy"][..]),
        ] {
            let field = SearchText::new(value);
            let mut tokens = BTreeSet::new();
            field.keys(&mut tokens);
            for needle in queries {
                let query = QueryText::new(needle).unwrap();
                assert_eq!(field.matches(&query), Some(SearchMatch::Typo), "{needle}");
                assert!(
                    !tokens.is_disjoint(&query.alternate_keys().unwrap()),
                    "{needle}"
                );
            }
        }
    }

    #[test]
    fn language_matches_are_recalled_by_the_same_keys() {
        use SearchMatch::*;
        let field = SearchText::new("旅行/重庆夜景-AB-012.mp4");
        let mut keys = BTreeSet::new();
        field.keys(&mut keys);
        for (needle, expected) in [
            ("夜", Original),
            ("重庆", Original),
            ("chongqing", Pinyin),
            ("cqyj", Initials),
            ("重庆yj", Initials),
            ("chongqyj", Initials),
            ("chóng qìng", Pinyin),
            ("chongqign", Typo),
            ("chongqng", Typo),
            ("重亲夜景", Typo),
            ("AB012", Identifier),
            ("ａｂ－０１２", Identifier),
        ] {
            let query = QueryText::new(needle).unwrap();
            assert_eq!(field.matches(&query), Some(expected), "{needle}");
            assert!(!keys.is_disjoint(&query.keys()), "{needle}");
            if let Some(alternate) = query.alternate_keys() {
                assert!(!keys.is_disjoint(&alternate), "{needle}");
            }
        }
        for needle in ["AB021", "AB0123", "AB12", "AB-01", "019"] {
            assert_eq!(
                field.matches(&QueryText::new(needle).unwrap()),
                None,
                "{needle}"
            );
        }
        let mass = SearchText::new("重量校准");
        assert_eq!(
            mass.matches(&QueryText::new("zhongliang").unwrap()),
            Some(Pinyin)
        );
        assert_eq!(
            field.matches(&QueryText::new("zhongqing").unwrap()),
            Some(Typo)
        );
        assert_eq!(
            mass.matches(&QueryText::new("chongliang").unwrap()),
            Some(Typo)
        );
    }
}
