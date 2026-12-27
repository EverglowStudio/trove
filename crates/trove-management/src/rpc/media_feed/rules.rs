//! Local operator commands. An edit targets the exact rule snapshot
//! displayed by the previous read; it never authorizes a different work.
use super::*;
use crate::media_schedule::{RssEdit, RssScope, Scope};

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Change {
    Series {
        scope: Policy,
    },
    Season {
        season: u32,
        scope: Policy,
    },
    Add {
        season: u32,
        numbers: Vec<u32>,
    },
    Reserve {
        season: u32,
    },
    CancelReservation {},
    Filters {
        height: Option<u16>,
        subtitle_group: Option<String>,
        simplified_chinese: bool,
    },
    Automatic {
        enabled: bool,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Policy {
    All,
    New,
    Off,
    Inherit,
}

impl Change {
    pub(super) fn parse(self) -> Result<RssEdit> {
        Ok(match self {
            Self::Series { scope } => RssEdit::Reset(match scope {
                Policy::All => RssScope::All,
                Policy::New => RssScope::NewEpisodes,
                Policy::Off => RssScope::Paused,
                Policy::Inherit => return Err(Error::Invalid("series cannot inherit")),
            }),
            Self::Season { season, scope } => RssEdit::Season(
                season,
                match scope {
                    Policy::All => Some(Scope::All),
                    Policy::New => Some(Scope::New),
                    Policy::Off => Some(Scope::Off),
                    Policy::Inherit => None,
                },
            ),
            Self::Reserve { season } => RssEdit::Reserve(Some(season)),
            Self::CancelReservation {} => RssEdit::Reserve(None),
            Self::Add { season, numbers } => RssEdit::Add(season, numbers),
            Self::Filters {
                height,
                subtitle_group,
                simplified_chinese,
            } => RssEdit::Filters {
                height,
                group: subtitle_group,
                simplified: simplified_chinese,
            },
            Self::Automatic { enabled } => RssEdit::Automatic(enabled),
        })
    }
}

fn label(value: Scope) -> String {
    match value {
        Scope::All => "all",
        Scope::New => "new",
        Scope::Off => "off",
    }
    .into()
}

pub(super) fn snapshot(row: LocalRss) -> MediaRssSchedule {
    MediaRssSchedule {
        revision: row.rule_revision,
        series: label(row.series),
        automatic: row.next_poll_ms.is_some(),
        manual: row.manual_imports,
        can_check: row.can_check,
        height: row.height.map(u32::from).unwrap_or_default(),
        subtitle_group: row.subtitle_group.unwrap_or_default(),
        simplified_chinese: row.simplified_chinese,
        next_season: row.next_season.unwrap_or_default(),
        seasons: row
            .seasons
            .into_iter()
            .map(|(season, scope)| MediaRssSeason {
                season,
                scope: label(scope),
                ..Default::default()
            })
            .collect(),
        picks: row
            .selected
            .into_iter()
            .map(|ep| MediaRssPick {
                season: ep.season,
                number: ep.number,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}
