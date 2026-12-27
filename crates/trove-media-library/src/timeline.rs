//! Clip-bound danmaku. Query the playback clock directly, including after a seek.
//! A track is parsed completely before it can replace any active source.

use serde::{Deserialize, Serialize};

pub const MAX_XML_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_COMMENTS: usize = 100_000;
pub const MAX_TEXT_BYTES: usize = 1024;
pub const MAX_TRACKS: usize = 16;
pub const MAX_OFFLINE_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TimelineError {
    #[error("invalid danmaku XML or fields")]
    Invalid,
    #[error("danmaku budget exceeded")]
    Budget,
    #[error("different media clip")]
    WrongClip,
    #[error("unknown danmaku source")]
    UnknownSource,
}

type Result<T> = std::result::Result<T, TimelineError>;

fn identifier(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 192
        || !value
            .chars()
            .all(|c| c.is_alphanumeric() || "-_.:".contains(c))
    {
        return Err(TimelineError::Invalid);
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Comment {
    time_us: u64,
    mode: u8,
    font_size: u16,
    color: u32,
    text: String,
}

/// A validated source with original timestamps. Use the library clip ID and
/// a stable public track ID, never a signed URL or a file name as identity.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Track {
    clip_id: String,
    source_id: String,
    comments: Vec<Comment>,
    offset_us: i64,
}

impl Track {
    pub fn parse_xml(clip_id: &str, source_id: &str, bytes: &[u8]) -> Result<Self> {
        identifier(clip_id)?;
        identifier(source_id)?;
        let comments = xml::parse(bytes)?;
        // A successful but empty response is not a request to clear an
        // existing track. Removing a selection is an explicit operation.
        if comments.is_empty() {
            return Err(TimelineError::Invalid);
        }
        Ok(Self {
            clip_id: clip_id.into(),
            source_id: source_id.into(),
            comments,
            offset_us: 0,
        })
    }
}

/// One display event. Equal events retain all contributing source IDs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Cue {
    pub clip_id: String,
    pub source_ids: Vec<String>,
    pub time_us: u64,
    pub mode: u8,
    pub font_size: u16,
    pub color: u32,
    pub text: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Filter {
    pub hidden_sources: Vec<String>,
    pub hidden_modes: Vec<u8>,
    pub blocked_words: Vec<String>,
}

impl Filter {
    fn validate(&self) -> Result<()> {
        if self.hidden_sources.len() > MAX_TRACKS
            || self.hidden_modes.len() > 6
            || self.blocked_words.len() > 128
        {
            return Err(TimelineError::Budget);
        }
        for id in &self.hidden_sources {
            identifier(id)?;
        }
        if self.hidden_modes.iter().any(|m| !(1..=6).contains(m))
            || self
                .blocked_words
                .iter()
                .any(|w| w.trim().is_empty() || w.len() > 128 || w.chars().any(char::is_control))
        {
            return Err(TimelineError::Invalid);
        }
        Ok(())
    }

    /// Literal, case-sensitive matching. Merged cues retain their full provenance.
    pub fn allows(&self, cue: &Cue) -> bool {
        !self.hidden_modes.contains(&cue.mode)
            && cue
                .source_ids
                .iter()
                .any(|id| !self.hidden_sources.contains(id))
            && !self
                .blocked_words
                .iter()
                .any(|word| cue.text.contains(word))
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    clip_id: String,
    tracks: Vec<Track>,
    filter: Filter,
}

#[derive(Debug)]
pub struct Timeline {
    saved: Saved,
    cues: Vec<Cue>,
}

impl Timeline {
    pub fn new(clip_id: &str) -> Result<Self> {
        identifier(clip_id)?;
        Ok(Self {
            saved: Saved {
                clip_id: clip_id.into(),
                tracks: Vec::new(),
                filter: Filter::default(),
            },
            cues: Vec::new(),
        })
    }

    pub fn clip_id(&self) -> &str {
        &self.saved.clip_id
    }

    pub fn filter(&self) -> &Filter {
        &self.saved.filter
    }

    pub fn set_filter(&mut self, filter: Filter) -> Result<()> {
        filter.validate()?;
        self.saved.filter = filter;
        Ok(())
    }

    /// A background match must not reset a user-selected track or its offset.
    pub fn add_match(&mut self, track: Track, offset_us: i64) -> Result<bool> {
        self.check_clip(&track.clip_id)?;
        if self
            .saved
            .tracks
            .iter()
            .any(|t| t.source_id == track.source_id)
        {
            return Ok(false);
        }
        self.set_track(track, offset_us)?;
        Ok(true)
    }

    /// Positive offsets delay comments. Negative targets are omitted rather
    /// than clamped into a burst at zero. Invalid updates leave old tracks intact.
    pub fn set_track(&mut self, mut track: Track, offset_us: i64) -> Result<()> {
        self.check_replacement(&track)?;
        track.offset_us = offset_us;
        self.saved.tracks.retain(|t| t.source_id != track.source_id);
        self.saved.tracks.push(track);
        self.rebuild();
        Ok(())
    }

    /// Validate under the timeline lock before storing a confirmed selection.
    pub fn check_replacement(&self, track: &Track) -> Result<()> {
        self.check_clip(&track.clip_id)?;
        Self::validate_tracks(
            self.saved
                .tracks
                .iter()
                .filter(|t| t.source_id != track.source_id)
                .chain([track]),
        )
    }

    fn validate_tracks<'a>(tracks: impl Iterator<Item = &'a Track>) -> Result<()> {
        let mut seen = std::collections::BTreeSet::new();
        let mut count = 0;
        let mut bytes = 0;
        for track in tracks {
            identifier(&track.source_id)?;
            if track.comments.is_empty() || !seen.insert(&track.source_id) {
                return Err(TimelineError::Invalid);
            }
            count += track.comments.len();
            if seen.len() > MAX_TRACKS || count > MAX_COMMENTS {
                return Err(TimelineError::Budget);
            }
            for c in &track.comments {
                bytes += c.text.len();
                if c.text.len() > MAX_TEXT_BYTES || bytes > 2 * MAX_XML_BYTES {
                    return Err(TimelineError::Budget);
                }
                if c.time_us > i64::MAX as u64
                    || !(1..=6).contains(&c.mode)
                    || !(1..=255).contains(&c.font_size)
                    || c.color > 0xffffff
                    || c.text.trim().is_empty()
                    || c.text != c.text.trim()
                    || !c.text.chars().all(xml::xml_char)
                {
                    return Err(TimelineError::Invalid);
                }
            }
        }
        Ok(())
    }

    /// Recompute from original timestamps so repeated edits never drift.
    pub fn set_offset(&mut self, source_id: &str, offset_us: i64) -> Result<()> {
        let track = self
            .saved
            .tracks
            .iter_mut()
            .find(|track| track.source_id == source_id)
            .ok_or(TimelineError::UnknownSource)?;
        track.offset_us = offset_us;
        self.rebuild();
        Ok(())
    }

    pub fn remove_track(&mut self, source_id: &str) -> Result<()> {
        let index = self
            .saved
            .tracks
            .iter()
            .position(|track| track.source_id == source_id)
            .ok_or(TimelineError::UnknownSource)?;
        self.saved.tracks.remove(index);
        self.rebuild();
        Ok(())
    }

    /// Save sanitized comments, per-source offsets and local filters. The
    /// host owns offline storage. Never retain raw XML, user IDs or URLs.
    pub fn to_json(&self) -> Result<Vec<u8>> {
        let data = serde_json::to_vec(&self.saved).map_err(|_| TimelineError::Invalid)?;
        if data.len() > MAX_OFFLINE_BYTES {
            return Err(TimelineError::Budget);
        }
        Ok(data)
    }

    pub fn from_json(clip_id: &str, bytes: &[u8]) -> Result<Self> {
        if bytes.len() > MAX_OFFLINE_BYTES {
            return Err(TimelineError::Budget);
        }
        let mut timeline = Self::new(clip_id)?;
        let saved: Saved = serde_json::from_slice(bytes).map_err(|_| TimelineError::Invalid)?;
        timeline.check_clip(&saved.clip_id)?;
        for track in &saved.tracks {
            timeline.check_clip(&track.clip_id)?;
        }
        saved.filter.validate()?;
        Self::validate_tracks(saved.tracks.iter())?;
        timeline.saved = saved;
        timeline.rebuild();
        Ok(timeline)
    }

    fn check_clip(&self, clip_id: &str) -> Result<()> {
        if clip_id != self.clip_id() {
            return Err(TimelineError::WrongClip);
        }
        Ok(())
    }

    /// Half-open playback window [start_us, end_us). No mutable read cursor.
    pub fn range(&self, clip_id: &str, start_us: u64, end_us: u64) -> Result<&[Cue]> {
        self.check_clip(clip_id)?;
        if end_us < start_us {
            return Err(TimelineError::Invalid);
        }
        let start = self.cues.partition_point(|cue| cue.time_us < start_us);
        let end = self.cues.partition_point(|cue| cue.time_us < end_us);
        Ok(&self.cues[start..end])
    }

    pub fn visible<'a>(
        &'a self,
        clip_id: &str,
        start_us: u64,
        end_us: u64,
    ) -> Result<impl Iterator<Item = &'a Cue> + use<'a>> {
        Ok(self
            .range(clip_id, start_us, end_us)?
            .iter()
            .filter(|cue| self.saved.filter.allows(cue)))
    }

    /// Materialize the filtered, time-adjusted timeline for a native renderer.
    pub fn to_xml(&self) -> Result<String> {
        use std::fmt::Write;
        let mut xml = String::from("<i>");
        for cue in self.visible(self.clip_id(), 0, u64::MAX)? {
            let time = cue.time_us;
            write!(
                xml,
                r#"<d p="{}.{:06},{},{},{},0,0,0,0">{}</d>"#,
                time / 1_000_000,
                time % 1_000_000,
                cue.mode,
                cue.font_size,
                cue.color,
                quick_xml::escape::escape(&cue.text)
            )
            .map_err(|_| TimelineError::Invalid)?;
            if xml.len() + 4 > MAX_XML_BYTES {
                return Err(TimelineError::Budget);
            }
        }
        xml.push_str("</i>");
        Ok(xml)
    }

    fn rebuild(&mut self) {
        self.cues.clear();
        let mut events = Vec::new();
        for track in &self.saved.tracks {
            for comment in &track.comments {
                if let Some(time) = comment.time_us.checked_add_signed(track.offset_us) {
                    events.push((
                        time,
                        comment.mode,
                        comment.font_size,
                        comment.color,
                        comment.text.as_str(),
                        &track.source_id,
                    ));
                }
            }
        }
        events.sort_unstable();
        events.dedup();
        for (time_us, mode, font_size, color, text, id) in events {
            if let Some(last) = self.cues.last_mut()
                && (
                    last.time_us,
                    last.mode,
                    last.font_size,
                    last.color,
                    last.text.as_str(),
                ) == (time_us, mode, font_size, color, text)
            {
                last.source_ids.push(id.clone());
            } else {
                self.cues.push(Cue {
                    clip_id: self.saved.clip_id.clone(),
                    source_ids: vec![id.clone()],
                    time_us,
                    mode,
                    font_size,
                    color,
                    text: text.into(),
                });
            }
        }
    }
}

mod xml {
    use super::{
        Comment, MAX_COMMENTS, MAX_TEXT_BYTES, MAX_XML_BYTES, Result,
        TimelineError::{Budget, Invalid},
    };
    use quick_xml::{
        Reader,
        escape::resolve_xml_entity,
        events::{BytesStart, Event},
    };

    fn seconds(value: &str) -> Result<u64> {
        // Decimal seconds, truncated to the playback clock's microsecond precision.
        let (whole, fraction) = match value.split_once('.') {
            Some((_, "")) => return Err(Invalid),
            Some(parts) => parts,
            None => (value, ""),
        };
        if !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
        {
            return Err(Invalid);
        }
        let whole = whole.parse::<u64>().map_err(|_| Invalid)?;
        let fraction = fraction
            .bytes()
            .chain(std::iter::repeat(b'0'))
            .take(6)
            .fold(0_u64, |n, digit| n * 10 + u64::from(digit - b'0'));
        whole
            .checked_mul(1_000_000)
            .and_then(|n| n.checked_add(fraction))
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or(Invalid)
    }

    fn comment(tag: &BytesStart<'_>) -> Result<Comment> {
        if tag.len() > 1024 {
            return Err(Budget);
        }
        let mut result = None;
        for attr in tag.attributes() {
            let attr = attr.map_err(|_| Invalid)?;
            let value = attr
                .decode_and_unescape_value(tag.decoder())
                .map_err(|_| Invalid)?;
            if attr.key.as_ref() != b"p" {
                continue;
            }
            // Remaining fields include provider-local user and row IDs. Drop them.
            let mut fields = value.split(',').map(str::trim);
            let time_us = seconds(fields.next().ok_or(Invalid)?)?;
            let mode = fields
                .next()
                .ok_or(Invalid)?
                .parse::<u8>()
                .map_err(|_| Invalid)?;
            let font_size = fields
                .next()
                .ok_or(Invalid)?
                .parse::<u16>()
                .map_err(|_| Invalid)?;
            let color = fields
                .next()
                .ok_or(Invalid)?
                .parse::<u32>()
                .map_err(|_| Invalid)?;
            if !(1..=9).contains(&mode) || !(1..=255).contains(&font_size) || color > 0xffffff {
                return Err(Invalid);
            }
            result = Some(Comment {
                time_us,
                mode,
                font_size,
                color,
                text: String::new(),
            });
        }
        result.ok_or(Invalid)
    }

    fn append(text: &mut String, part: &str) -> Result<()> {
        if text.len() + part.len() > MAX_TEXT_BYTES {
            return Err(Budget);
        }
        if !part.chars().all(xml_char) {
            return Err(Invalid);
        }
        text.push_str(part);
        Ok(())
    }

    pub(super) fn xml_char(c: char) -> bool {
        matches!(c, '\t' | '\n' | '\r' | '\u{20}'..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..='\u{10ffff}')
    }

    pub(super) fn parse(bytes: &[u8]) -> Result<Vec<Comment>> {
        if bytes.len() > MAX_XML_BYTES {
            return Err(Budget);
        }
        let input = std::str::from_utf8(bytes).map_err(|_| Invalid)?;
        if !input.chars().all(xml_char) {
            return Err(Invalid);
        }
        let mut reader = Reader::from_str(input);
        reader.config_mut().expand_empty_elements = true;
        reader.config_mut().check_comments = true;
        let mut comments = Vec::new();
        let mut count = 0;
        let mut root_seen = false;
        let mut depth = 0;
        let mut pending = None;
        loop {
            let first = reader.buffer_position() == 0;
            match reader.read_event().map_err(|_| Invalid)? {
                Event::Decl(decl) if first => {
                    if decl.version().map_err(|_| Invalid)?.as_ref() != b"1.0"
                        || decl
                            .encoding()
                            .transpose()
                            .map_err(|_| Invalid)?
                            .is_some_and(|s| !s.eq_ignore_ascii_case(b"utf-8"))
                    {
                        return Err(Invalid);
                    }
                }
                Event::Start(tag) => {
                    match (depth, tag.name().as_ref()) {
                        (0, b"i") if !root_seen && tag.attributes().next().is_none() => {
                            root_seen = true
                        }
                        (1, b"d") => {
                            count += 1;
                            if count > MAX_COMMENTS {
                                return Err(Budget);
                            }
                            pending = Some(comment(&tag)?);
                        }
                        // Ordinary XML sidecar headers have plain-text metadata.
                        (
                            1,
                            b"chatserver" | b"chatid" | b"mission" | b"maxlimit" | b"state"
                            | b"real_name" | b"source",
                        ) if tag.attributes().next().is_none() => {}
                        _ => return Err(Invalid),
                    }
                    depth += 1;
                }
                Event::End(_) => {
                    if let Some(mut item) = pending.take() {
                        if item.text.trim().is_empty() {
                            return Err(Invalid);
                        }
                        // Advanced, scripted and special modes are never executable text.
                        if item.mode <= 6 {
                            item.text = item.text.trim().to_owned();
                            comments.push(item);
                        }
                    }
                    depth -= 1;
                }
                Event::Text(part) => {
                    let part = part.decode().map_err(|_| Invalid)?;
                    if part.contains("]]>") || (depth != 2 && !part.trim().is_empty()) {
                        return Err(Invalid);
                    }
                    if let Some(item) = &mut pending {
                        append(&mut item.text, &part)?;
                    }
                }
                Event::CData(part) if depth == 2 => {
                    if let Some(item) = &mut pending {
                        append(&mut item.text, &part.decode().map_err(|_| Invalid)?)?;
                    }
                }
                Event::GeneralRef(entity) if depth == 2 => {
                    let mut buf = [0; 4];
                    let name = entity.decode().map_err(|_| Invalid)?;
                    let value = match entity.resolve_char_ref().map_err(|_| Invalid)? {
                        Some(c) if xml_char(c) => c.encode_utf8(&mut buf),
                        Some(_) => return Err(Invalid),
                        None => resolve_xml_entity(&name).ok_or(Invalid)?,
                    };
                    if let Some(item) = &mut pending {
                        append(&mut item.text, value)?;
                    }
                }
                Event::Comment(_) => {}
                Event::Eof if root_seen && depth == 0 => return Ok(comments),
                // DTDs, processing instructions, extra roots and truncation.
                _ => return Err(Invalid),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use TimelineError::*;

    fn parse(xml: &str) -> Result<Track> {
        Track::parse_xml("episode1", "sidecar", xml.as_bytes())
    }

    #[test]
    fn metadata_entities_modes_and_subsecond_precision() {
        let track = parse(
            "\u{feff}<?xml version='1.0' encoding='UTF-8'?>\n<i><chatid>42</chatid>
          <d p='1.0000129,5,24,65280,0,0,0,2'> 文 &amp; &#x4e2d;<![CDATA[<tag>]]></d>
          <d p='0,8,25,0'>unsupported</d></i>",
        )
        .unwrap();
        let mut tl = Timeline::new("episode1").unwrap();
        tl.set_track(track, 0).unwrap();
        let cues = tl.range("episode1", 0, u64::MAX).unwrap();
        assert_eq!(cues.len(), 1);
        let c = &cues[0];
        assert_eq!(
            (c.time_us, c.mode, c.font_size, c.color),
            (1_000_012, 5, 24, 65280)
        );
        assert_eq!(c.text, "文 & 中<tag>");
    }

    #[test]
    fn empty_updates_do_not_replace_valid_tracks_or_their_offsets() {
        let mut tl = Timeline::new("episode1").unwrap();
        tl.set_track(parse("<i><d p='1,1,25,0'>first</d></i>").unwrap(), 300_000)
            .unwrap();
        let saved = tl.to_json().unwrap();
        for xml in ["<i></i>", "<i><d p='2,8,25,0'>unsupported</d></i>"] {
            let result = parse(xml).and_then(|track| tl.set_track(track, 0));
            assert_eq!(result, Err(Invalid));
            assert_eq!(tl.to_json().unwrap(), saved);
            assert_eq!(
                tl.range("episode1", 0, u64::MAX).unwrap()[0].time_us,
                1_300_000
            );
        }
        tl.remove_track("sidecar").unwrap();
        assert!(tl.range("episode1", 0, u64::MAX).unwrap().is_empty());
    }

    #[test]
    fn invalid_documents_are_rejected_in_full() {
        assert_eq!(
            Track::parse_xml("episode1", "a", b"<i>\xff</i>").unwrap_err(),
            Invalid
        );
        for xml in [
            "",
            "<i>",
            "<i/><i/>",
            "<other/>",
            "<i><d/></i>",
            "<i><d>text</d></i>",
            "<?xml version='1.0' encoding='utf-16'?><i/>",
            "<!DOCTYPE i><i/>",
            "<i><d p='1,1,25,0'>ok</d><d/></i>",
            "<i><d p='1,1,25,0'>x</i>",
            "<i><d p='1,1,25,0'><a/></d></i>",
            "<i><d p='1,1,25,0' p='2,2,25,0'>x</d></i>",
            "<i><d p='1,1,25,0'>&unknown;</d></i>",
            "<i><d p='1,1,25,0'>&#1;</d></i>",
            "<i><d p='1,1,25,0'>  </d></i>",
        ] {
            assert_eq!(parse(xml).unwrap_err(), Invalid);
        }
        for fields in [
            "1",
            "-1,1,25,0",
            "NaN,1,25,0",
            "1e2,1,25,0",
            "1,0,25,0",
            "1,3,0,0",
            "1,1,25,16777216",
            "18446744073709551615,1,25,0",
        ] {
            assert_eq!(
                parse(&format!("<i><d p='{fields}'>x</d></i>")).unwrap_err(),
                Invalid
            );
        }
    }

    #[test]
    fn budgets_count_raw_events_before_dedup_and_preserve_installed_tracks() {
        assert_eq!(
            Track::parse_xml("c", "a", &vec![0; MAX_XML_BYTES + 1]).unwrap_err(),
            Budget
        );
        let text = "a".repeat(MAX_TEXT_BYTES + 1);
        assert_eq!(
            parse(&format!("<i><d p='1,1,25,0'>{text}</d></i>")).unwrap_err(),
            Budget
        );
        let rows = "<d p='1,1,25,0'>x</d>".repeat(MAX_COMMENTS + 1);
        assert_eq!(parse(&format!("<i>{rows}</i>")).unwrap_err(), Budget);
        let mut tl = Timeline::new("c").unwrap();
        for i in 0..=MAX_TRACKS {
            let track =
                Track::parse_xml("c", &format!("s{i}"), b"<i><d p='1,1,25,0'>x</d></i>").unwrap();
            let result = tl.set_track(track, 0);
            if i == MAX_TRACKS {
                assert_eq!(result, Err(Budget));
            } else {
                result.unwrap();
            }
        }
        assert_eq!(
            tl.range("c", 0, u64::MAX).unwrap()[0].source_ids.len(),
            MAX_TRACKS
        );
    }

    #[test]
    fn offsets_filters_and_provenance_survive_reopen_and_reverse_seek() {
        let mut tl = Timeline::new("episode1").unwrap();
        let a = parse("<i><d p='4,1,25,0,0,0,private,4'>end</d><d p='1,1,25,0'>one</d><d p='1,1,25,0'>one</d></i>").unwrap();
        let b = Track::parse_xml(
            "episode1",
            "other",
            b"<i><d p='0.5,1,25,0'>one</d><d p='1,5,25,0'>top</d></i>",
        )
        .unwrap();
        tl.set_track(a, 0).unwrap();
        tl.set_track(b, 500_000).unwrap();
        tl.set_filter(Filter {
            hidden_sources: vec!["other".into()],
            hidden_modes: vec![5],
            blocked_words: vec!["end".into()],
        })
        .unwrap();
        let saved = tl.to_json().unwrap();
        assert!(!std::str::from_utf8(&saved).unwrap().contains("private"));
        let mut tl = Timeline::from_json("episode1", &saved).unwrap();
        assert_eq!(
            tl.visible("episode1", 4_000_000, 5_000_000)
                .unwrap()
                .count(),
            0
        );
        assert_eq!(tl.range("episode1", 0, 1_000_000).unwrap(), &[]);
        let visible: Vec<_> = tl
            .visible("episode1", 1_000_000, 5_000_000)
            .unwrap()
            .collect();
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].source_ids, ["other", "sidecar"]);
        assert_eq!(visible[0].clip_id, "episode1");
        tl.set_offset("sidecar", -1_000_001).unwrap();
        assert_eq!(tl.visible("episode1", 0, u64::MAX).unwrap().count(), 0);
        tl.set_offset("sidecar", 0).unwrap();
        assert_eq!(
            tl.range("episode1", 1_000_000, 1_000_001).unwrap()[0].text,
            "one"
        );
        tl.remove_track("other").unwrap();
        assert_eq!(
            tl.range("episode1", 0, u64::MAX).unwrap()[0].source_ids,
            ["sidecar"]
        );
    }

    #[test]
    fn wrong_clip_and_corrupt_reopen_cannot_retarget_a_timeline() {
        let mut tl = Timeline::new("episode1").unwrap();
        tl.set_track(parse("<i><d p='1,1,25,0'>first</d></i>").unwrap(), 0)
            .unwrap();
        let other =
            Track::parse_xml("episode2", "sidecar", b"<i><d p='1,1,25,0'>second</d></i>").unwrap();
        assert_eq!(tl.set_track(other, 0), Err(WrongClip));
        assert_eq!(tl.range("episode2", 0, 2_000_000), Err(WrongClip));
        assert_eq!(tl.range("episode1", 3, 2), Err(Invalid));
        let data = tl.to_json().unwrap();
        assert_eq!(
            Timeline::from_json("episode2", &data).unwrap_err(),
            WrongClip
        );
        let mut json: serde_json::Value = serde_json::from_slice(&data).unwrap();
        json["tracks"][0]["clip_id"] = "episode2".into();
        assert_eq!(
            Timeline::from_json("episode1", &serde_json::to_vec(&json).unwrap()).unwrap_err(),
            WrongClip
        );
        json["tracks"][0]["clip_id"] = "episode1".into();
        json["tracks"][0]["comments"][0]["mode"] = 8.into();
        assert_eq!(
            Timeline::from_json("episode1", &serde_json::to_vec(&json).unwrap()).unwrap_err(),
            Invalid
        );
        assert_eq!(tl.range("episode1", 0, u64::MAX).unwrap()[0].text, "first");
    }
}
