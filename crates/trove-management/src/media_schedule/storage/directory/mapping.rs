//! Exact, local corrections to one listing. The name digest is a lookup key,
//! never a transferable file handle. A new revision needs fresh confirmation.
use super::*;
use crate::media_schedule::Target;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Part {
    Episode,
    Special,
    Upper,
    Lower,
}

impl Part {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Episode => "episode",
            Self::Special => "special",
            Self::Upper => "upper",
            Self::Lower => "lower",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Segment {
    season: u32,
    number: u32,
    edition: String,
    kind: Part,
    start_ms: u64,
    end_ms: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Correction {
    pub source_id: String,
    pub original_number: u32,
    pub release_order: u32,
    pub segments: Vec<Segment>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Annotation {
    pub original_number: u32,
    pub release_order: u32,
    pub part: Part,
    pub start_ms: u64,
    pub end_ms: Option<u64>,
}

impl Correction {
    fn validate(&self, season: Option<u32>) -> Result<()> {
        let invalid = Error::Invalid("invalid directory mapping");
        if self.original_number == 0 || self.release_order == 0 {
            return Err(invalid);
        }
        match &self.segments[..] {
            [_] => {}
            [a, b]
                if a.kind == Part::Episode
                    && b.kind == Part::Episode
                    && a.edition == b.edition
                    && a.end_ms.is_some_and(|end| end <= b.start_ms)
                    && b.end_ms.is_some()
                    && ((a.season == b.season && a.number.checked_add(1) == Some(b.number))
                        || (a.season.checked_add(1) == Some(b.season) && b.number == 1)) => {}
            _ => return Err(invalid),
        }
        for cut in &self.segments {
            if !(1..=999).contains(&cut.season)
                || !(1..=99_999).contains(&cut.number)
                || season.is_some_and(|s| s != cut.season)
                || !valid_edition(&cut.edition)
                || cut.start_ms > i64::MAX as u64
                || cut
                    .end_ms
                    .is_some_and(|end| end <= cut.start_ms || end > i64::MAX as u64)
            {
                return Err(invalid);
            }
        }
        Ok(())
    }

    fn hits(&self) -> impl Iterator<Item = DirectoryHit> + '_ {
        self.segments.iter().map(|cut| DirectoryHit {
            episode: Episode {
                season: cut.season,
                number: cut.number,
            },
            edition: cut.edition.clone(),
            source_id: self.source_id.clone(),
            annotation: Some(Annotation {
                original_number: self.original_number,
                release_order: self.release_order,
                part: cut.kind,
                start_ms: cut.start_ms,
                end_ms: cut.end_ms,
            }),
        })
    }
}

pub(super) fn name_key(leaf: &str) -> Result<String> {
    if leaf.is_empty()
        || leaf.len() > 1024
        || matches!(leaf, "." | "..")
        || leaf.contains(['/', '\\'])
        || leaf.chars().any(char::is_control)
    {
        return Err(Error::Invalid("expected a directory leaf"));
    }
    digest(&leaf)
}

#[derive(Serialize, Deserialize)]
struct Entry {
    source_id: String,
    inferred: Option<Target>,
    whole_mp4: Option<u64>,
}

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Scan {
    indexed_at_ms: i64,
    matched_at_ms: i64,
    scanned: u32,
    files: BTreeMap<String, Entry>,
}

impl Scan {
    pub(super) fn new(indexed_at_ms: i64, scanned: u32) -> Self {
        Self {
            indexed_at_ms,
            scanned,
            ..Default::default()
        }
    }

    pub(super) fn add(
        &mut self,
        subscription: &str,
        attempt: &str,
        title: &str,
        season: Option<u32>,
        file: DirectoryFile,
    ) -> Result<()> {
        let Some((stem, ext)) = file.leaf.rsplit_once('.') else {
            return Ok(());
        };
        if !matches!(
            ext.to_ascii_lowercase().as_str(),
            "mp4" | "mkv" | "m4v" | "mov" | "webm"
        ) || file.length == Some(0)
        {
            return Ok(());
        }
        let key = name_key(&file.leaf)?;
        // A weak or missing validator cannot carry a manual cut into the
        // next listing, even for a file of the same length at the same path.
        let strong = file
            .validator
            .as_deref()
            .is_some_and(trove_core::library::media::is_strong_media_etag);
        let source_id = digest(&(
            subscription,
            &key,
            file.length,
            file.validator,
            (!strong).then_some(attempt),
        ))?;
        let inferred = EpisodeMatch::from_release_name(title, season, stem).map(|m| m.target);
        if self
            .files
            .insert(
                key,
                Entry {
                    source_id,
                    inferred,
                    whole_mp4: file.length.filter(|&n| {
                        strong
                            && n > 0
                            && n <= weft_core::files::MAX_FILE_SIZE
                            && ext.eq_ignore_ascii_case("mp4")
                    }),
                },
            )
            .is_some()
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    pub(super) fn source(&self, key: &str) -> Result<&str> {
        self.files
            .get(key)
            .map(|file| file.source_id.as_str())
            .ok_or(Error::Disabled)
    }

    pub(super) fn whole_files(&self) -> BTreeMap<&str, u64> {
        self.files
            .values()
            .filter_map(|entry| Some((entry.source_id.as_str(), entry.whole_mp4?)))
            .collect()
    }

    pub(super) fn match_at(&mut self, now: i64) {
        self.matched_at_ms = now.max(self.indexed_at_ms);
    }

    pub(super) fn resolve(&self, rules: &BTreeMap<String, Correction>) -> Result<DirectoryIndex> {
        let mut hits = BTreeMap::new();
        for (key, file) in &self.files {
            if rules.contains_key(key) {
                continue;
            }
            if let Some(target) = &file.inferred {
                let id = (target.episode, target.edition.clone(), Part::Episode);
                hits.entry(id)
                    .and_modify(|hit| *hit = None)
                    .or_insert(Some(DirectoryHit {
                        episode: target.episode,
                        edition: target.edition.clone(),
                        source_id: file.source_id.clone(),
                        annotation: None,
                    }));
            }
        }
        let mut manual = BTreeMap::new();
        let mut ambiguous = std::collections::BTreeSet::new();
        for (key, rule) in rules {
            if !self
                .files
                .get(key)
                .is_some_and(|f| f.source_id == rule.source_id)
            {
                continue;
            }
            for hit in rule.hits() {
                let id = (
                    hit.episode,
                    hit.edition.clone(),
                    hit.annotation.as_ref().ok_or(Error::Schema)?.part,
                );
                // A previously absent file can return after another file
                // was confirmed for its slot. Quarantine both whole cuts,
                // including the other half of a double episode.
                if let Some(old) = manual.insert(id, hit) {
                    ambiguous.extend([old.source_id, rule.source_id.clone()]);
                }
            }
        }
        for (id, hit) in manual {
            hits.insert(id, (!ambiguous.contains(&hit.source_id)).then_some(hit));
        }
        Ok(DirectoryIndex {
            indexed_at_ms: self.indexed_at_ms,
            matched_at_ms: self.matched_at_ms,
            scanned: self.scanned,
            hits: hits.into_values().flatten().collect(),
        })
    }
}

impl MediaSchedule {
    pub(crate) async fn inspect_directory(
        &self,
        file: Option<&str>,
    ) -> Result<(Option<DirectoryIndex>, Option<String>)> {
        let key = file.map(name_key).transpose()?;
        self.change(|state, item, _| {
            self.local_executor(item)?;
            let grant = binding(state, item)?;
            grant.next_ms.ok_or(Error::Disabled)?;
            let Some(scan) = &grant.scan else {
                return if key.is_none() {
                    Ok((None, None))
                } else {
                    Err(Error::Disabled)
                };
            };
            let source = key
                .as_deref()
                .map(|name| scan.source(name).map(str::to_owned))
                .transpose()?;
            Ok((Some(scan.resolve(&grant.corrections)?), source))
        })
        .await
    }

    pub(crate) async fn edit_directory_mapping(
        &self,
        file: &str,
        expected: &str,
        mapping: Option<Correction>,
    ) -> Result<DirectoryIndex> {
        let key = name_key(file)?;
        let (index, revoked) = self
            .change(|state, item, now| {
                self.local_executor(item)?;
                binding(state, item)?;
                let grant = state.directory.as_mut().ok_or(Error::Disabled)?;
                grant.next_ms.ok_or(Error::Disabled)?;
                let scan = grant.scan.as_mut().ok_or(Error::Disabled)?;
                if scan.source(&key)? != expected {
                    return Err(Error::Conflict);
                }
                let confirming = mapping.is_some();
                if let Some(rule) = mapping {
                    if rule.source_id != expected {
                        return Err(Error::Conflict);
                    }
                    rule.validate(grant.source.season)?;
                    grant.corrections.insert(key, rule);
                    if grant.corrections.len() > 2048 {
                        return Err(Error::Capacity);
                    }
                } else if grant.corrections.remove(&key).is_none() {
                    return Err(Error::Conflict);
                }
                scan.match_at(now);
                let index = scan.resolve(&grant.corrections)?;
                if confirming && !index.hits.iter().any(|hit| hit.source_id == expected) {
                    return Err(Error::Conflict);
                }
                // A corrected mapping always needs fresh per-file consent.
                let revoked = grant.refresh_imports(&index, &state.slots, Some(expected))?;
                Ok((index, revoked))
            })
            .await?;
        self.store
            .directory_reads
            .drain_matching(&self.subscription, |ticket| {
                ticket.is_some_and(|ticket| revoked.contains(ticket))
            })
            .await;
        Ok(index)
    }
}

impl DirectoryIndex {
    // One double episode can produce two hits from one file.
    pub fn unmatched_files(&self) -> usize {
        let matched = self
            .hits
            .iter()
            .map(|h| &h.source_id)
            .collect::<std::collections::BTreeSet<_>>();
        (self.scanned as usize).saturating_sub(matched.len())
    }
}
