//! NAS requests refer only to locally observed, unambiguous calendar entries.
use super::super::manual::{Order, Request};
use super::*;
use crate::media_schedule::{
    Claim, EpisodeMatch, FeedEntry, Release, Target, Transfer, VideoProbe,
};
use sea_orm::{
    ConnectionTrait,
    sea_query::{Expr, ExprTrait, Query},
};

const CHOICE_TTL_MS: i64 = 15 * 60 * 1000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImportState {
    Available,
    Pending,
    Published,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImportCandidate {
    pub subscription: String,
    pub title: String,
    pub season: u32,
    pub number: u32,
    pub edition: String,
    pub ticket: String,
    pub state: ImportState,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Choice {
    target: Target,
    feed_key: String,
    release: Release,
    fingerprint: String,
    order: Order,
    seen_ms: i64,
}

// A wake is only a hint. Each driver rechecks its own ticket under its
// store's subscription gate, after the editing transaction has finished.
static GRANTS_CHANGED: Notify = Notify::const_new();

impl Grant {
    pub(super) fn awaiting_receipt(&self) -> bool {
        self.imports
            .iter()
            .any(|choice| choice.order.publication.is_some())
    }

    pub(super) fn reset_requests(&mut self) {
        self.manual_imports = None;
        self.epoch = id();
        GRANTS_CHANGED.notify_waiters();
        for choice in &mut self.imports {
            // Revoke reads immediately. A submission marker is an obligation
            // to look up the original receipt, not consent to fetch again.
            if choice.order.publication.is_some() {
                continue;
            }
            choice.order = Order::new();
        }
    }

    pub(in crate::media_schedule::storage) fn acknowledge(&mut self, target: &Target) {
        for choice in &mut self.imports {
            if choice.target == *target {
                choice.order.acknowledge();
            }
        }
    }

    fn enabled(&self) -> bool {
        self.manual_imports.is_some() && self.next_poll_ms.is_none() && self.catalog_seen
    }

    fn current(&self, ticket: &str) -> Result<&Choice> {
        self.imports
            .iter()
            .find(|c| c.order.ticket == ticket)
            .ok_or(Error::Disabled)
    }
}

impl HttpFeed {
    pub(in crate::media_schedule::storage) fn record_choices(
        state: &mut State,
        matched: &mut Vec<(FeedEntry, EpisodeMatch)>,
        now: i64,
    ) -> Result<()> {
        record(
            state,
            matched
                .iter()
                .map(|(entry, m)| (m.target.episode, entry.published_at_ms)),
            now,
        )?;
        let Some(grant) = state.rss.as_mut() else {
            return Ok(());
        };
        sources::prefer_sources(
            state.preferences.as_ref().ok_or(Error::Disabled)?,
            matched,
            now,
        )?;
        let mut entries = BTreeMap::new();
        for (entry, m) in matched.iter() {
            // Calendar scope is per installment. A ticket names one edition
            // and one enclosure. Two enclosures for that edition are ambiguous.
            entries
                .entry(m.target.episode)
                .or_insert_with(BTreeMap::new)
                .entry(m.target.edition.as_str())
                .and_modify(|v| *v = None)
                .or_insert(Some((entry, m)));
        }
        // The title and feed were matched against this subscription. Only
        // a released, eligible and unique enclosure may activate the season.
        let prefs = state.preferences.as_mut().ok_or(Error::Schema)?;
        if let Some(next) = prefs.next_season
            && let Some(previous) = next.checked_sub(1)
            && grant.highest.contains_key(&previous)
            && entries
                .iter()
                .any(|(ep, editions)| ep.season == next && editions.values().any(Option::is_some))
        {
            prefs.accept_next(previous, next, true);
        }
        // Calendar discovery cannot supersede a submitted episode. Keep its
        // original ticket even if the enclosure disappears or becomes ambiguous.
        let mut choices = Vec::new();
        for choice in &grant.imports {
            if choice.order.publication.is_some() {
                if let Some(editions) = entries.get_mut(&choice.target.episode) {
                    editions.remove(choice.target.edition.as_str());
                }
                choices.push(choice.clone());
            }
        }
        for (entry, m) in grant
            .calendar
            .iter()
            .filter_map(|row| entries.remove(&row.episode))
            .flat_map(|editions| editions.into_values().flatten())
        {
            if entry.published_at_ms.is_some_and(|date| date > now) {
                continue;
            }
            let fingerprint = entry.fingerprint()?;
            let mut choice = grant
                .imports
                .iter()
                .find(|c| c.fingerprint == fingerprint && c.target == m.target)
                .cloned()
                .unwrap_or_else(|| Choice {
                    feed_key: entry.feed_key.clone(),
                    target: m.target.clone(),
                    release: Self::candidate(SOURCE, entry, m),
                    fingerprint,
                    order: Order::new(),
                    seen_ms: now,
                });
            if choice.order.request.is_none() && now.saturating_sub(choice.seen_ms) > CHOICE_TTL_MS
            {
                choice.order.ticket = id();
            }
            choice.seen_ms = now;
            if state
                .slots
                .get(&m.target.key()?)
                .is_some_and(|slot| slot.published.is_some())
            {
                choice.order.request = None;
            }
            choices.push(choice);
        }
        grant.imports = choices;
        Ok(())
    }
}

impl Choice {
    fn recovery<'a>(&self, state: &'a State) -> Result<Option<&'a Claim>> {
        let Some(command) = &self.order.publication else {
            return Ok(None);
        };
        let claim = state
            .slots
            .get(&self.target.key()?)
            .and_then(|slot| slot.pending.as_ref())
            .filter(|claim| {
                claim.command == *command
                    && claim.target == self.target
                    && claim.expected == Transfer::Missing
                    && claim.release.source == SOURCE
                    && claim.release.object == self.release.object
            })
            .ok_or(Error::Disabled)?;
        Ok(Some(claim))
    }

    fn candidate(
        &self,
        state: &State,
        item: &SubscriptionItem,
        now: i64,
    ) -> Result<ImportCandidate> {
        let grant = binding(state, item)?;
        let prefs = state.preferences.as_ref().ok_or(Error::Disabled)?;
        let episode = self.target.episode;
        if !grant.enabled()
            || !(1..=999).contains(&episode.season)
            || !(1..=99_999).contains(&episode.number)
            || (self.recovery(state)?.is_none()
                && !grant.calendar.iter().any(|r| r.episode == episode))
            || !prefs.includes(episode)
            || prefs.select(std::slice::from_ref(&self.release)).is_none()
        {
            return Err(Error::Disabled);
        }
        let slot = state.slots.get(&self.target.key()?);
        let status = if slot.is_some_and(|slot| slot.published.is_some()) {
            ImportState::Published
        } else if self.order.request == Some(Request::Pending) {
            ImportState::Pending
        } else if self.order.request == Some(Request::Failed) {
            ImportState::Failed
        } else if now < self.seen_ms || now.saturating_sub(self.seen_ms) > CHOICE_TTL_MS {
            return Err(Error::Disabled);
        } else {
            ImportState::Available
        };
        Ok(ImportCandidate {
            subscription: item.item_id.clone(),
            title: item.subscription.title.clone(),
            season: episode.season,
            number: episode.number,
            edition: self.target.edition.clone(),
            ticket: self.order.ticket.clone(),
            state: status,
        })
    }
}

impl MediaSchedule {
    pub async fn import_candidates(
        store: &ManagementStore,
        workspace: &str,
    ) -> Result<Vec<ImportCandidate>> {
        let mut result = Vec::new();
        LocalRss::visit(store, workspace, |_, state, item, grant, now| {
            for choice in &grant.imports {
                // Receipts outside the bounded calendar belong only to the driver.
                if choice.order.publication.is_some()
                    && !grant
                        .calendar
                        .iter()
                        .any(|r| r.episode == choice.target.episode)
                {
                    continue;
                }
                match choice.candidate(state, item, now) {
                    Err(Error::Disabled) => continue,
                    Err(error) => return Err(error),
                    Ok(candidate) => {
                        if result.len() == CALENDAR_LIMIT {
                            return Err(Error::Capacity);
                        }
                        result.push(candidate);
                    }
                }
            }
            Ok(())
        })
        .await?;
        directory::candidates(store, workspace, &mut result, CALENDAR_LIMIT).await?;
        Ok(result)
    }

    const PENDING_HINT: &str = r#"%"request":"Pending"%"#;

    // An unlocked hint only. Revalidate the grant and the exact ticket under
    // the subscription gate before admission and again before any network I/O.
    pub(super) async fn pending_imports(
        store: &ManagementStore,
        workspace: &str,
    ) -> Result<Vec<(String, NasRefresh)>> {
        let hint = store
            .poll_connection
            .query_one(
                Query::select()
                    .column("subscription")
                    .from(super::super::TABLE)
                    .and_where(Expr::col("workspace").eq(workspace))
                    .and_where(Expr::col("state").like(Self::PENDING_HINT))
                    .limit(1),
            )
            .await?;
        if hint.is_none() {
            return Ok(Vec::new());
        }
        Self::collect_pending(store, workspace).await
    }

    // Drain reads the primary after fencing admissions. Count the same live
    // tickets as the NAS driver, without the calendar response size limit.
    pub(crate) async fn queued_imports(store: &ManagementStore) -> Result<u64> {
        if !store.has_table(super::super::TABLE).await? {
            return Ok(0);
        }
        let workspaces = store
            .connection
            .query_all(
                Query::select()
                    .distinct()
                    .column("workspace")
                    .from(super::super::TABLE)
                    .and_where(Expr::col("state").like(Self::PENDING_HINT)),
            )
            .await?;
        let mut queued = 0;
        for row in workspaces {
            let workspace = row.try_get_by_index::<String>(0)?;
            queued += Self::collect_pending(store, &workspace).await?.len() as u64;
        }
        Ok(queued)
    }

    async fn collect_pending(
        store: &ManagementStore,
        workspace: &str,
    ) -> Result<Vec<(String, NasRefresh)>> {
        let mut pending = Vec::new();
        LocalRss::visit(store, workspace, |s, state, item, grant, now| {
            for choice in &grant.imports {
                if choice.order.request == Some(Request::Pending)
                    && (choice.recovery(state)?.is_some()
                        || choice
                            .candidate(state, item, now)
                            .is_ok_and(|c| c.state == ImportState::Pending))
                {
                    pending.push((
                        s.subscription.clone(),
                        NasRefresh::Import(choice.order.ticket.clone()),
                    ));
                }
            }
            Ok(())
        })
        .await?;
        directory::collect_pending(store, workspace, &mut pending).await?;
        Ok(pending)
    }
}

impl MediaSchedule {
    // Register the wake before checking durable consent. A disable/enable
    // round trip invalidates the previous epoch even with identical rules.
    pub(super) async fn run_granted<T>(
        &self,
        stop: &CancellationToken,
        transfer: &CancellationToken,
        run: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let revoked = async {
            loop {
                let changed = GRANTS_CHANGED.notified();
                if let Err(error) = self
                    .change(|state, item, _| {
                        self.local_executor(item)?;
                        // A submission marker forbids another transfer but
                        // still requires receipt reconciliation. Only the
                        // original grant generation controls the watcher.
                        authorized(self, state, item)
                    })
                    .await
                {
                    break error;
                }
                changed.await;
            }
        };
        tokio::pin!(run);
        tokio::select! {
            biased;
            _ = stop.cancelled() => {
                transfer.cancel();
                run.await
            }
            error = revoked => {
                transfer.cancel();
                // Preserve any completed publication. Never drop an admitted
                // write or resubmit an uncertain catalog operation.
                run.await.map_err(|_| error)
            }
            result = &mut run => result,
        }
    }

    /// Explicit local consent for individual requests without scheduling a
    /// whole-feed poll. Scope and filter edits revoke this consent.
    pub async fn set_rss_imports(&self, enabled: bool) -> Result<()> {
        self.change(|state, item, _| {
            self.local_executor(item)?;
            binding(state, item)?;
            let grant = state.rss.as_mut().ok_or(Error::Disabled)?;
            if enabled && grant.awaiting_receipt() && grant.manual_imports.is_none() {
                return Err(Error::Conflict);
            }
            if grant.next_poll_ms.is_some()
                || (enabled
                    && !state
                        .preferences
                        .as_ref()
                        .is_some_and(Preferences::can_check))
            {
                return Err(Error::Disabled);
            }
            if grant.manual_imports.is_some() != enabled {
                grant.reset_requests();
                grant.manual_imports = enabled.then(id);
            }
            Ok(())
        })
        .await
    }

    /// Explicit local discovery. Never claims a poll deadline, opens a
    /// partial, probes an enclosure or reconciles a publication.
    pub async fn refresh_rss_calendar(&self, stop: &CancellationToken) -> Result<()> {
        let approved = |state: &State, item: &SubscriptionItem| {
            self.authorize_source(SOURCE, state, item)?;
            super::super::publication::stopped(stop)?;
            let grant = binding(state, item)?;
            if grant.next_poll_ms.is_some() {
                return Err(Error::Disabled);
            }
            Ok((
                grant.ordered(state)?,
                item.subscription.title.clone(),
                grant.manual_imports.clone().ok_or(Error::Disabled)?,
                grant.epoch.clone(),
            ))
        };
        let snapshot = self.change(|state, item, _| approved(state, item)).await?;
        let client = HttpFeed::client()?;
        let instance = id();
        let mut check = self.clone();
        check.rss_epoch = Some(snapshot.3.clone());
        let transfer = CancellationToken::new();
        let entries = check
            .run_granted(
                stop,
                &transfer,
                HttpFeed::read_sources(
                    &client,
                    &snapshot.0,
                    &instance,
                    |n| n <= weft_core::files::MAX_FILE_SIZE,
                    &transfer,
                ),
            )
            .await?;
        let mut matched = entries
            .into_iter()
            .filter_map(|entry| {
                let m = EpisodeMatch::from_release_name(&snapshot.1, None, &entry.title)?;
                Some((entry, m))
            })
            .collect::<Vec<_>>();
        self.change(|state, item, now| {
            if approved(state, item)? != snapshot {
                return Err(Error::Disabled);
            }
            HttpFeed::record_choices(state, &mut matched, now)
        })
        .await
    }

    pub async fn request_episode(&self, ticket: &str) -> Result<ImportCandidate> {
        let candidate = self
            .change(|state, item, now| {
                if state.directory.is_some() {
                    self.local_executor(item)?;
                    return directory::request(state, item, ticket);
                }
                self.authorize_source(SOURCE, state, item)?;
                let mut candidate = binding(state, item)?
                    .current(ticket)?
                    .candidate(state, item, now)?;
                if candidate.state == ImportState::Available {
                    let grant = state.rss.as_mut().ok_or(Error::Disabled)?;
                    let choice = grant
                        .imports
                        .iter_mut()
                        .find(|c| c.order.ticket == ticket)
                        .ok_or(Error::Disabled)?;
                    choice.order.request = Some(Request::Pending);
                    candidate.state = ImportState::Pending;
                }
                Ok(candidate)
            })
            .await?;
        if candidate.state == ImportState::Pending {
            self.store.directory_reads.changed.notify_one();
        }
        Ok(candidate)
    }

    pub(in crate::media_schedule::storage) fn check_import(
        &self,
        state: &State,
        item: &SubscriptionItem,
        ticket: &str,
    ) -> Result<()> {
        let choice = binding(state, item)?.current(ticket)?;
        if choice.order.publication.is_some()
            || choice.candidate(state, item, self.store.now_ms())?.state != ImportState::Pending
        {
            return Err(Error::Disabled);
        }
        Ok(())
    }

    pub(in crate::media_schedule::storage) fn submitting_import(
        &self,
        state: &mut State,
        claim: &Claim,
    ) -> Result<()> {
        if let Some(ticket) = &self.import_ticket {
            if let Some(grant) = state.directory.as_mut() {
                return grant.mark_submitting(ticket, claim);
            }
            let choice = state
                .rss
                .as_mut()
                .and_then(|grant| grant.imports.iter_mut().find(|c| c.order.ticket == *ticket))
                .ok_or(Error::Disabled)?;
            if choice.target != claim.target || choice.release.object != claim.release.object {
                return Err(Error::Conflict);
            }
            choice.order.publication = Some(claim.command.clone());
        }
        Ok(())
    }

    async fn recover_import(
        &self,
        ticket: &str,
        claim: &Claim,
        path: &std::path::Path,
    ) -> Result<crate::media_schedule::Download> {
        // Serialize a negative receipt with the original apply_intent, even
        // across staging directories. A lookup error leaves the marker intact.
        let gate = self.store.subscription_gate.lock().await;
        if let Some(receipt) = self.publication_receipt(claim).await? {
            drop(gate);
            let done = self
                .complete_publication(claim, path, receipt, None)
                .await?;
            HttpFeed::retire(path)?;
            return Ok(done);
        }
        // A crash can leave a committed marker without a catalog command.
        // Retire only this exact request and claim, without resubmitting.
        self.change_locked(|state, item, _| {
            let choice = binding(state, item)?.current(ticket)?;
            if choice.order.request != Some(Request::Pending)
                || choice.recovery(state)? != Some(claim)
            {
                return Err(Error::Conflict);
            }
            let choice = state
                .rss
                .as_mut()
                .and_then(|grant| grant.imports.iter_mut().find(|c| c.order.ticket == ticket))
                .ok_or(Error::Disabled)?;
            choice.order.publication = None;
            choice.order.request = Some(Request::Failed);
            let slot = state
                .slots
                .get_mut(&claim.target.key()?)
                .ok_or(Error::Conflict)?;
            slot.pending = None;
            slot.aborted = Some(claim.command.clone());
            Ok(())
        })
        .await?;
        drop(gate);
        HttpFeed::retire(path)?;
        Err(Error::Conflict)
    }

    /// Called by the exclusive NAS driver after resource admission.
    pub async fn refresh_requested_rss(
        mut self,
        ticket: String,
        staging: PathBuf,
        probe: impl Into<VideoProbe>,
        stop: &CancellationToken,
    ) -> Result<RefreshReport> {
        let (url, series, choice, recovery, epoch, prefs) = self
            .change(|state, item, now| {
                self.authorize_source(SOURCE, state, item)?;
                super::super::publication::stopped(stop)?;
                let grant = binding(state, item)?;
                let choice = grant.current(&ticket)?;
                let recovery = choice.recovery(state)?.cloned();
                if choice.order.request != Some(Request::Pending)
                    || (recovery.is_none()
                        && choice.candidate(state, item, now)?.state != ImportState::Pending)
                {
                    return Err(Error::Disabled);
                }
                Ok((
                    grant.endpoint_for(&choice.feed_key)?,
                    item.subscription.title.clone(),
                    choice.clone(),
                    recovery,
                    grant.epoch.clone(),
                    state.preferences.clone().ok_or(Error::Disabled)?,
                ))
            })
            .await?;
        self.import_ticket = Some(ticket.clone());
        self.rss_epoch = Some(epoch);
        let feed = HttpFeed::new(&self, SOURCE, url, staging, probe)?;
        let transfer = CancellationToken::new();
        let run = async {
            let stop = &transfer;
            self.store
                .library(&self.workspace)?
                .media()
                .initialize()
                .await
                .map_err(catalog)?;
            if let Some(claim) = recovery {
                super::super::publication::stopped(stop)?;
                let (path, _lock) = feed.lock_partial(&claim)?;
                let done = Box::pin(self.recover_import(&ticket, &claim, &path)).await?;
                return Ok(RefreshReport {
                    published: vec![done],
                    ..Default::default()
                });
            }
            let published = feed
                .recover_rss(&self, stop, Some(&choice.target), None)
                .await?;
            if !published.is_empty() {
                return Ok(RefreshReport {
                    published,
                    ..Default::default()
                });
            }
            let entries = feed.poll(&self, stop).await?;
            let mut matched: Vec<_> = entries
                .into_iter()
                .filter_map(|entry| {
                    let m = EpisodeMatch::from_release_name(&series, None, &entry.title)?;
                    (m.target == choice.target).then_some((entry, m))
                })
                .collect();
            sources::prefer_sources(&prefs, &mut matched, self.store.now_ms())?;
            let mut matches = matched.into_iter();
            let (entry, m) = matches.next().ok_or(Error::Conflict)?;
            if matches.next().is_some()
                || entry.fingerprint()? != choice.fingerprint
                || entry
                    .published_at_ms
                    .is_some_and(|date| date > self.store.now_ms())
            {
                return Err(Error::Conflict);
            }
            let download = feed.download_selected(&self, &entry, &m, stop).await?;
            if download == crate::media_schedule::Download::Skipped {
                return Err(Error::Conflict);
            }
            Ok(RefreshReport {
                discovered: 1,
                published: vec![download],
                ..Default::default()
            })
        };
        let result = self.run_granted(stop, &transfer, run).await;
        if !stop.is_cancelled()
            && result.is_err()
            && !matches!(result, Err(Error::Closed | Error::Fenced))
        {
            self.change(|state, _, _| {
                if let Some(choice) = state
                    .rss
                    .as_mut()
                    .and_then(|g| g.imports.iter_mut().find(|c| c.order.ticket == ticket))
                    && choice.order.publication.is_none()
                    && choice.order.request == Some(Request::Pending)
                {
                    choice.order.request = Some(Request::Failed);
                }
                Ok(())
            })
            .await?;
        }
        result
    }
}
