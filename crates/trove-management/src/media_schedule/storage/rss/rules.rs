//! Local rule changes share the same transaction for Apple and the NAS.
//! Changing the schedule revokes its current grant before another poll.
use super::*;

pub(crate) enum RssEdit {
    Reset(RssScope),
    Season(u32, Option<Scope>),
    Add(u32, Vec<u32>),
    Reserve(Option<u32>),
    Filters {
        height: Option<u16>,
        group: Option<String>,
        simplified: bool,
    },
    Automatic(bool),
}

pub(super) fn revision(
    item: &SubscriptionItem,
    grant: &Grant,
    prefs: &Preferences,
) -> Result<String> {
    // Bind the form to the work, source grant and actual rules. A poll that
    // activates a reservation or changes the new-only baseline invalidates it.
    let key = serde_json::to_vec(&(
        &item.item_id,
        item.revision,
        &grant.epoch,
        prefs,
        &grant.highest,
    ))
    .map_err(|_| Error::Schema)?;
    Ok(blake3::hash(&key).to_hex().to_string())
}

impl RssEdit {
    fn apply(self, prefs: &mut Preferences, grant: &mut Grant, now: i64) -> Result<()> {
        // A submitted import must settle before edits can retire its ticket.
        if grant.awaiting_receipt() {
            return Err(Error::Conflict);
        }
        let old = prefs.clone();
        let filter = matches!(self, Self::Filters { .. });
        match self {
            Self::Automatic(enable) => {
                if enable && !prefs.can_check() {
                    return Err(Error::Disabled);
                }
                if grant.next_poll_ms.is_some() != enable {
                    grant.reset_requests();
                    grant.next_poll_ms = enable.then_some(now);
                }
                return Ok(());
            }
            Self::Filters {
                height,
                group,
                simplified,
            } => {
                if !matches!(height, None | Some(480 | 720 | 1080 | 2160)) {
                    return Err(Error::Invalid("unsupported RSS height"));
                }
                prefs.height = height;
                prefs.subtitle_group = group.map(|g| g.trim().to_owned()).filter(|g| !g.is_empty());
                prefs.simplified_chinese = simplified;
            }
            Self::Reset(scope) => {
                scope.apply(prefs, &grant.known())?;
                prefs.next_season = None;
            }
            Self::Season(season, scope) => {
                if !(1..=999).contains(&season) {
                    return Err(Error::Invalid("invalid season"));
                }
                if prefs.next_season == Some(season) {
                    prefs.next_season = None;
                }
                match scope {
                    Some(scope) => prefs.set_scope(Some(season), scope, &grant.known()),
                    None => prefs.inherit_season(season),
                }
            }
            Self::Add(season, numbers) => {
                prefs.pick(RssScope::Episodes { season, numbers }.selected()?);
                if prefs.picks.len() > CALENDAR_LIMIT {
                    return Err(Error::Invalid("too many selected episodes"));
                }
            }
            Self::Reserve(season) => {
                if let Some(target) = season {
                    if !(2..=999).contains(&target) || !grant.highest.contains_key(&(target - 1)) {
                        return Err(Error::Invalid(
                            "expected the next season after a known release",
                        ));
                    }
                    if grant.highest.contains_key(&target) {
                        return Err(Error::Conflict);
                    }
                    // A confirmed reservation replaces a narrower rule for
                    // the same season, just like editing that season later.
                    prefs.inherit_season(target);
                }
                prefs.next_season = season;
            }
        }
        prefs.validate()?;
        prefs.keep_watermarks(&old);
        if *prefs != old {
            // A filter edit retains the original automatic deadline. It
            // invalidates outstanding reads and single-enclosure approvals.
            if filter {
                // Cached winners cannot tell which previously excluded
                // alternatives now rank above them. Rebuild from all feeds.
                grant.imports.clear();
            } else {
                grant.next_poll_ms = None;
            }
            grant.reset_requests();
        }
        Ok(())
    }
}

impl MediaSchedule {
    pub(crate) async fn rss_rules(&self, edit: Option<(String, RssEdit)>) -> Result<LocalRss> {
        self.change(|state, item, now| {
            self.local_executor(item)?;
            let grant = binding(state, item)?;
            if let Some((expected, edit)) = edit {
                if expected
                    != revision(
                        item,
                        grant,
                        state.preferences.as_ref().ok_or(Error::Schema)?,
                    )?
                {
                    return Err(Error::Conflict);
                }
                apply(state, edit, now)?;
            }
            LocalRss::snapshot(self, state, item, binding(state, item)?)
        })
        .await
    }

    async fn set_rss_rule(&self, edit: RssEdit) -> Result<()> {
        self.change(|state, item, now| {
            self.local_executor(item)?;
            binding(state, item)?;
            apply(state, edit, now)
        })
        .await
    }

    pub async fn set_rss_scope(&self, scope: RssScope) -> Result<()> {
        self.set_rss_rule(RssEdit::Reset(scope)).await
    }
    /// Set just this season, or clear its override to inherit the series.
    pub async fn set_rss_season(&self, season: u32, scope: Option<Scope>) -> Result<()> {
        self.set_rss_rule(RssEdit::Season(season, scope)).await
    }
    pub async fn add_rss_episodes(&self, season: u32, numbers: Vec<u32>) -> Result<()> {
        self.set_rss_rule(RssEdit::Add(season, numbers)).await
    }
    pub async fn reserve_rss_season(&self, season: Option<u32>) -> Result<()> {
        self.set_rss_rule(RssEdit::Reserve(season)).await
    }
    pub async fn set_rss_automatic(&self, enabled: bool) -> Result<()> {
        self.set_rss_rule(RssEdit::Automatic(enabled)).await
    }
    pub async fn set_rss_filters(
        &self,
        height: Option<u16>,
        subtitle_group: Option<String>,
        simplified_chinese: bool,
    ) -> Result<()> {
        self.set_rss_rule(RssEdit::Filters {
            height,
            group: subtitle_group,
            simplified: simplified_chinese,
        })
        .await
    }
}

fn apply(state: &mut State, edit: RssEdit, now: i64) -> Result<()> {
    let prefs = state.preferences.as_mut().ok_or(Error::Schema)?;
    let grant = state.rss.as_mut().ok_or(Error::Disabled)?;
    edit.apply(prefs, grant, now)
}
