//! Conservative release-name matching for a single verified series identity.
use super::{
    MediaSchedule,
    http::{Download, EpisodeMatch, HttpFeed},
};
use crate::{
    Error, Result,
    media_schedule::{Episode, ReleaseKind, Target},
};
use regex::Regex;
use std::{collections::BTreeMap, sync::LazyLock, time::Duration};
use unicode_normalization::UnicodeNormalization;
use weft_core::CancellationToken;

static NAME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?i)^(?:\[([^\[\]]{1,80})\]\s*)?(.+?)\s+",
        r"(?:S([0-9]{1,3})E([0-9]{1,5})|-\s*([0-9]{1,5})|第([0-9]{1,5})集)",
        r"(?:v([1-9][0-9]?))?\s*",
        r"(?:\[(480|720|1080|2160)p\]|(480|720|1080|2160)p)",
        r"(?:\s*\[(简中|简体|簡中|CHS|简繁|繁中|CHT)\])?(?:\.mp4)?$"
    ))
    .expect("release pattern")
});

fn normalize(name: &str) -> String {
    name.nfkc()
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

impl EpisodeMatch {
    /// A seasonless release is accepted only inside a verified season feed.
    /// Unknown qualifiers, ranges, packs, previews and specials are not inferred.
    pub fn from_release_name(series: &str, season: Option<u32>, title: &str) -> Option<Self> {
        if title.len() > 1024 || series.len() > 256 {
            return None;
        }
        let title = normalize(title);
        let parts = NAME.captures(&title)?;
        if parts[2].to_lowercase() != normalize(series).to_lowercase() {
            return None;
        }
        let value = |idx| parts.get(idx).and_then(|v| v.as_str().parse::<u32>().ok());
        let resolved = value(3).or(season)?;
        if resolved == 0 || season.is_some_and(|s| s != resolved) {
            return None;
        }
        let number = value(4).or_else(|| value(5)).or_else(|| value(6))?;
        if number == 0 {
            return None;
        }
        let version = value(7).unwrap_or(1);
        Some(Self {
            target: Target {
                episode: Episode {
                    season: resolved,
                    number,
                },
                edition: if version == 1 {
                    "original".into()
                } else {
                    format!("v{version}")
                },
            },
            kind: ReleaseKind::Single,
            height: value(8).or_else(|| value(9))? as u16,
            simplified_chinese: parts.get(10).is_some_and(|s| {
                matches!(
                    s.as_str().to_ascii_lowercase().as_str(),
                    "简中" | "简体" | "簡中" | "chs" | "简繁"
                )
            }),
            subtitle_group: parts.get(1).map(|m| m.as_str().to_owned()),
        })
    }
}

#[derive(Debug, Default, Clone)]
pub struct RefreshReport {
    pub discovered: usize,
    pub unmatched: usize,
    pub skipped: usize,
    pub published: Vec<Download>,
    pub failed: Vec<Error>,
}

impl HttpFeed {
    /// Treat the catalog title as the approved series name. A caller can
    /// resolve more complex numbering explicitly via poll and download.
    pub async fn refresh(
        &self,
        s: &MediaSchedule,
        season: Option<u32>,
        stop: &CancellationToken,
    ) -> Result<RefreshReport> {
        let published = self.recover_rss(s, stop, None, None).await?;
        let entries = self.poll_releases(s, stop).await?;
        let series = s
            .change(|state, item, _| {
                self.authorized(s, state, item)?;
                Ok(item.subscription.title.clone())
            })
            .await?;
        let mut report = RefreshReport {
            discovered: entries.len(),
            published,
            ..Default::default()
        };
        let mut matched = Vec::new();
        for entry in entries {
            let Some(m) = EpisodeMatch::from_release_name(&series, season, &entry.title) else {
                report.unmatched += 1;
                continue;
            };
            matched.push((entry, m));
        }
        let (prefs, now) = s
            .change(|state, item, now| {
                self.authorized(s, state, item)?;
                super::publication::stopped(stop)?;
                if item.subscription.title != series {
                    return Err(Error::Conflict);
                }
                let considered = matched.len();
                Self::record_choices(state, &mut matched, now)?;
                report.skipped += considered - matched.len();
                Ok((state.preferences.clone().ok_or(Error::Disabled)?, now))
            })
            .await?;
        let mut selected = BTreeMap::new();
        for (entry, m) in matched {
            if entry.published_at_ms.is_some_and(|date| date > now)
                || !prefs.includes(m.target.episode)
                || prefs
                    .select(&[Self::candidate(&self.source, &entry, &m)])
                    .is_none()
            {
                report.skipped += 1;
                continue;
            }
            // A duplicate target with different enclosures needs a user choice.
            selected
                .entry(m.target.key()?)
                .and_modify(|v| *v = None)
                .or_insert(Some((entry, m)));
        }
        for candidate in selected.into_values() {
            let Some((entry, m)) = candidate else {
                report.failed.push(Error::Conflict);
                continue;
            };
            match self.download_selected(s, &entry, &m, stop).await {
                Ok(Download::Skipped) => report.skipped += 1,
                Ok(download) => report.published.push(download),
                Err(Error::Closed) => return Err(Error::Closed),
                Err(Error::Disabled) => return Err(Error::Disabled),
                Err(error) => report.failed.push(error),
            }
        }
        Ok(report)
    }

    /// Poll immediately on start or foreground resume. Never overlap two
    /// rounds. Keep the callback brief since it runs between rounds.
    /// The owner cancels and joins this future when leaving service.
    pub async fn run(
        &self,
        s: &MediaSchedule,
        season: Option<u32>,
        stop: &CancellationToken,
        mut on_refresh: impl FnMut(Result<RefreshReport>),
    ) -> Result<()> {
        let interval = s
            .change(|state, item, _| {
                self.authorized(s, state, item)?;
                if item.subscription.config.manual_only {
                    return Err(Error::Disabled);
                }
                Ok(Duration::from_secs(
                    item.subscription
                        .config
                        .interval_secs
                        .clamp(1, (super::rss::RSS_INTERVAL_MS / 1000) as u32)
                        as u64,
                ))
            })
            .await?;
        let mut timer = tokio::time::interval(interval);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {biased; _=stop.cancelled()=>return Ok(()),_=timer.tick()=>{}}
            let result = self.refresh(s, season, stop).await;
            if stop.is_cancelled() {
                return Ok(());
            }
            if matches!(result, Err(Error::Disabled | Error::Closed | Error::Fenced)) {
                return result.map(drop);
            }
            on_refresh(result);
        }
    }
}
