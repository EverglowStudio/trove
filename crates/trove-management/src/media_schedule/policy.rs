use super::*;
use std::collections::{BTreeMap, BTreeSet};

/// Canonical release labels emitted by the single-episode matcher.
pub fn valid_edition(edition: &str) -> bool {
    edition == "original"
        || edition.strip_prefix('v').is_some_and(|v| {
            !v.starts_with('0')
                && v.bytes().all(|b| b.is_ascii_digit())
                && matches!(v.parse::<u8>(), Ok(2..=99))
        })
}

/// A canonical season and installment after resolving aliases, parts and absolute numbering.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct Episode {
    pub season: u32,
    pub number: u32,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum Scope {
    All,
    New,
    #[default]
    Off,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Range {
    scope: Scope,
    through: BTreeMap<u32, u32>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Preferences {
    series: Range,
    seasons: BTreeMap<u32, Range>,
    pub(super) picks: BTreeSet<Episode>,
    pub subtitle_group: Option<String>,
    pub simplified_chinese: bool,
    pub height: Option<u16>,
    /// Namespaced provider instance keys in priority order.
    pub sources: Vec<String>,
    pub next_season: Option<u32>,
}

impl Preferences {
    pub fn online_only() -> Self {
        Self {
            series: Range::default(),
            seasons: BTreeMap::new(),
            picks: BTreeSet::new(),
            subtitle_group: None,
            simplified_chinese: false,
            height: None,
            sources: Vec::new(),
            next_season: None,
        }
    }

    pub fn animation() -> Self {
        Self {
            series: Range {
                scope: Scope::All,
                ..Range::default()
            },
            simplified_chinese: true,
            height: Some(1080),
            ..Self::online_only()
        }
    }

    /// Supply the entire known catalog at edit time, including online-only episodes.
    pub fn set_scope(&mut self, season: Option<u32>, scope: Scope, known: &[Episode]) {
        let mut range = Range {
            scope,
            ..Range::default()
        };
        if scope == Scope::New {
            for episode in known
                .iter()
                .filter(|e| season.is_none_or(|s| s == e.season))
            {
                let max = range.through.entry(episode.season).or_default();
                *max = (*max).max(episode.number);
            }
        }
        if let Some(season) = season {
            self.seasons.insert(season, range);
            self.picks.retain(|e| e.season != season);
        } else {
            self.series = range;
            self.seasons.clear();
            self.picks.clear();
        }
    }

    pub(super) fn series_scope(&self) -> Scope {
        self.series.scope
    }

    pub(super) fn season_scopes(&self) -> impl Iterator<Item = (u32, Scope)> + '_ {
        self.seasons.iter().map(|(&n, r)| (n, r.scope))
    }

    pub(super) fn can_check(&self) -> bool {
        self.next_season.is_some()
            || !self.picks.is_empty()
            || self.series.scope != Scope::Off
            || self.seasons.values().any(|s| s.scope != Scope::Off)
    }

    /// Freeze all new-only ranges in place. Never reset explicit picks or
    /// unrelated overrides when the first catalog arrives.
    pub(super) fn set_baselines(&mut self, highest: &BTreeMap<u32, u32>) {
        if self.series.scope == Scope::New {
            self.series.through.clone_from(highest);
        }
        for (&season, rule) in &mut self.seasons {
            if rule.scope == Scope::New
                && let Some(&n) = highest.get(&season)
            {
                rule.through.insert(season, n);
            }
        }
    }

    pub(super) fn inherit_season(&mut self, season: u32) {
        self.seasons.remove(&season);
        self.picks.retain(|e| e.season != season);
    }

    /// Repeating a range edit can clear other rules. Keep its original
    /// watermark instead of skipping episodes observed since it was set.
    pub(super) fn keep_watermarks(&mut self, old: &Self) {
        if self.series.scope == Scope::New && old.series.scope == Scope::New {
            self.series.through.clone_from(&old.series.through);
        }
        for (&season, rule) in &mut self.seasons {
            if rule.scope == Scope::New
                && let Some(previous) = old.seasons.get(&season)
                && previous.scope == Scope::New
            {
                rule.through.clone_from(&previous.through);
            }
        }
    }

    pub fn pick(&mut self, episodes: impl IntoIterator<Item = Episode>) {
        self.picks.extend(episodes);
    }

    pub fn includes(&self, episode: Episode) -> bool {
        let rule = self.seasons.get(&episode.season).unwrap_or(&self.series);
        episode.number > 0
            && (self.picks.contains(&episode)
                || match rule.scope {
                    Scope::All => true,
                    Scope::New => {
                        episode.number > rule.through.get(&episode.season).copied().unwrap_or(0)
                    }
                    Scope::Off => false,
                })
    }

    /// Called after a unique, verified series identity match in the calendar.
    pub fn accept_next(&mut self, current: u32, candidate: u32, same_series: bool) -> bool {
        if !same_series
            || current.checked_add(1) != Some(candidate)
            || self.next_season != Some(candidate)
        {
            return false;
        }
        self.next_season = None;
        self.set_scope(Some(candidate), Scope::All, &[]);
        true
    }

    pub(super) fn validate(&self) -> Result<()> {
        if self.height == Some(0) {
            return Err(Error::Invalid("zero video height"));
        }
        for key in self.sources.iter().chain(self.subtitle_group.iter()) {
            check_key(key)?;
        }
        Ok(())
    }

    pub(super) fn source_rank(&self, key: &str) -> Option<usize> {
        self.sources.iter().position(|source| source == key)
    }

    pub fn select<'a>(&self, candidates: &'a [Release]) -> Option<&'a Release> {
        candidates
            .iter()
            .filter(|r| {
                r.kind == ReleaseKind::Single
                    && (!self.simplified_chinese || r.simplified_chinese)
                    && self.height.is_none_or(|h| h == r.height)
                    && self
                        .subtitle_group
                        .as_ref()
                        .is_none_or(|g| Some(g) == r.subtitle_group.as_ref())
            })
            .min_by_key(|r| {
                (
                    self.source_rank(&r.source).unwrap_or(usize::MAX),
                    &r.source,
                    &r.object,
                    &r.revision,
                )
            })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ReleaseKind {
    Single,
    Pack,
    Trailer,
    Special,
    Ambiguous,
}

/// Only stable keys. Resolution, credentials and signed URLs stay in the reader.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Release {
    pub source: String,
    pub object: String,
    pub revision: String,
    pub length: u64,
    pub kind: ReleaseKind,
    pub height: u16,
    pub simplified_chinese: bool,
    pub subtitle_group: Option<String>,
}

pub(super) fn check_key(value: &str) -> Result<()> {
    store::text(value, 256)?;
    if value.contains(['?', '#', '@', '\n', '\r']) || value.contains("://") {
        return Err(Error::Invalid("expected stable media key"));
    }
    Ok(())
}

impl Release {
    pub(super) fn validate(&self) -> Result<()> {
        for key in [&self.source, &self.object, &self.revision]
            .into_iter()
            .chain(&self.subtitle_group)
        {
            check_key(key)?;
        }
        if self.length == 0 {
            return Err(Error::Invalid("missing release length"));
        }
        Ok(())
    }
}
