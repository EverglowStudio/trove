//! Opportunistic admissions. Do not make a future regular check due to run a history slice.
use super::*;
use futures::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::collections::BTreeSet;

pub(super) const RESERVE_BYTES: u128 = 500 * 1024 * 1024 * 1024;
pub(super) const SCAN_MS: i64 = 8_000;
const LOOKAHEAD_MS: i64 = 2 * SCAN_MS;

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Check {
    at: i64,
    id: String,
    revision: u64,
}

struct Turn {
    admitted_at: i64,
    waiting: Option<Check>,
}

// Only a committed new history occurrence grants another turn. Missing entries
// cover both cold starts and spent turns, including after a failed probe.
#[derive(Default)]
pub(super) struct Turns(BTreeMap<String, Turn>);

impl Turns {
    pub fn admitted(&mut self, account: &str, now: i64) {
        if account.is_empty() {
            return;
        }
        // Bound idle entries even if accounts are repeatedly replaced.
        if self.0.len() >= store::MAX_PAGE as usize
            && !self.0.contains_key(account)
            && let Some((oldest, _)) = self
                .0
                .iter()
                .min_by_key(|(_, turn)| (turn.waiting.is_some(), turn.admitted_at))
        {
            self.0.remove(&oldest.clone());
        }
        self.0.insert(
            account.to_owned(),
            Turn {
                admitted_at: now,
                waiting: None,
            },
        );
    }

    pub fn lookahead(&mut self, now: i64, history: bool) -> i64 {
        self.0
            .retain(|_, turn| turn.waiting.as_ref().is_none_or(|check| check.at > now));
        if history && self.0.values().any(|turn| turn.waiting.is_none()) {
            LOOKAHEAD_MS
        } else {
            0
        }
    }
}

impl AdmissionScan<'_> {
    pub(super) async fn index_upcoming(
        &mut self,
        library: &Library,
        row: (i64, String),
    ) -> Result<()> {
        if let Some(item) = current_subscription(library, &row.1).await?
            && let Some(account) = item.subscription.config.account_ref
            && let Some(turn) = self.turns.0.get(&account)
            && turn.waiting.is_none()
        {
            self.upcoming.entry(account).or_default().push(row);
        }
        Ok(())
    }

    pub(super) fn has_upcoming(&self, account: &str) -> bool {
        self.upcoming.contains_key(account)
            || self
                .turns
                .0
                .get(account)
                .is_some_and(|turn| turn.waiting.is_some())
    }

    // Fresh Catalog and runtime checks under the same gate as history admission.
    // A later check cannot replace or extend an existing deadline.
    pub(super) async fn yield_history(
        &mut self,
        manager: &Management,
        library: &Library,
        workspace: &str,
        current: &SubscriptionItem,
        account: &str,
    ) -> Result<bool> {
        let Some(turn) = self.turns.0.get_mut(account) else {
            return Ok(false);
        };
        let through = turn.waiting.as_ref().map_or_else(
            || manager.store.now_ms().saturating_add(LOOKAHEAD_MS),
            |check| check.at,
        );
        let check = async |id: String, scanned_due: Option<i64>| -> Result<Option<Check>> {
            let peer;
            let item = if id == current.item_id {
                current
            } else {
                let Some(item) = current_subscription(library, &id).await? else {
                    return Ok(None);
                };
                peer = item;
                &peer
            };
            let draft = &item.subscription;
            let config = &draft.config;
            if !config.enabled
                || config.execution_node_id != manager.store.node_id
                || config.account_ref.as_deref() != Some(account)
            {
                return Ok(None);
            }
            let supported = manager
                .plugins
                .lock()
                .await
                .current
                .get(&draft.source_provider)
                .is_some_and(|plugin| {
                    plugin
                        .metadata
                        .validate_subscription_config(draft.kind, &draft.external_id.value, config)
                        .is_ok()
                });
            if !supported {
                return Ok(None);
            }
            let Some((at, pending_route)) = manager
                .store
                .upcoming_ordinary(workspace, item, scanned_due, through)
                .await?
            else {
                return Ok(None);
            };
            if let Some(route) = pending_route
                && !manager
                    .manual_route_ready(&draft.source_provider, Some(&route))
                    .await?
            {
                return Ok(None);
            }
            Ok(Some(Check {
                at,
                id,
                revision: item.revision,
            }))
        };
        let first = if let Some(bound) = &turn.waiting {
            // Scheduled may have repaired a raw due time since the scan. Re-read
            // only the original target, keeping the original effective deadline.
            check(bound.id.clone(), None).await?
        } else {
            let Some(mut rows) = self.upcoming.remove(account) else {
                return Ok(false);
            };
            rows.sort_unstable();
            let mut first: Option<Check> = None;
            for (due, id) in rows {
                // A provider floor can only push a row further back in this order.
                if first
                    .as_ref()
                    .is_some_and(|check| (due, &id) >= (check.at, &check.id))
                {
                    break;
                }
                if let Some(next) = check(id, Some(due)).await?
                    && first.as_ref().is_none_or(|other| next < *other)
                {
                    first = Some(next);
                }
            }
            first
        };
        if first
            .as_ref()
            .is_some_and(|check| check.at <= manager.store.now_ms())
        {
            // It became due after the regular scan. Rescan before taking its slot.
            self.turns.0.remove(account);
            manager.wake_subscription_scheduler();
        } else if turn.waiting.is_some() && turn.waiting != first {
            self.turns.0.remove(account);
            return Ok(false);
        } else if first.is_some() {
            turn.waiting = first;
        } else {
            return Ok(false);
        }
        self.deferred_accounts
            .insert(account.to_owned(), RunKind::History);
        Ok(true)
    }
}

#[derive(Default)]
pub(super) struct Candidates {
    waiting: BTreeMap<String, i64>,
    after_check: BTreeMap<String, (String, i64)>,
    busy: BTreeSet<String>,
    ready: Vec<(i64, String, String)>,
}

fn wake_at(waiting: &mut BTreeMap<String, i64>, provider: String, at: i64) {
    waiting
        .entry(provider)
        .and_modify(|t| *t = (*t).min(at))
        .or_insert(at);
}

impl Candidates {
    fn add(
        &mut self,
        now: i64,
        id: String,
        provider: String,
        due: i64,
        active: bool,
        windows: &[u8],
    ) -> Result<()> {
        if active {
            self.busy.insert(provider.clone());
        }
        self.index(now, id, provider, (!active).then_some(due), windows)
    }

    fn index(
        &mut self,
        now: i64,
        id: String,
        provider: String,
        ordinary_due: Option<i64>,
        windows: &[u8],
    ) -> Result<()> {
        match storage::history_priority(windows, now)? {
            Some(storage::HistoryPriority::Ready(previous))
                if ordinary_due.is_some_and(|due| due > now) =>
            {
                self.ready.push((previous, id, provider));
            }
            Some(storage::HistoryPriority::WaitUntil(at))
                if ordinary_due.is_some_and(|due| at < due) =>
            {
                wake_at(&mut self.waiting, provider, at);
            }
            // A check on this subscription goes first. Keep its short history
            // deadline dormant until that check leaves the dispatcher's active set.
            Some(storage::HistoryPriority::WaitUntil(at)) if at < now.saturating_add(SCAN_MS) => {
                self.after_check.insert(id, (provider, at));
            }
            _ => {}
        }
        Ok(())
    }

    fn available(mut self) -> Vec<(String, String)> {
        self.ready.sort_unstable();
        self.ready
            .into_iter()
            .filter_map(|(_, id, provider)| {
                (!self.busy.contains(&provider)).then_some((id, provider))
            })
            .collect()
    }
}

// An early wake for one idle provider must not grant another provider
// extra history turns. Keep all ready rows for validation of pending probes.
#[derive(Default)]
pub(super) struct Rounds {
    pub candidates: Vec<(String, String)>,
    scan_at: i64,
    next_turn: BTreeMap<String, i64>,
    waiting: BTreeMap<String, i64>,
    after_check: BTreeMap<String, (String, i64)>,
}

impl Rounds {
    pub fn update(&mut self, now: i64, mut rows: Candidates) {
        self.next_turn.retain(|_, at| *at > now);
        self.scan_at = now.saturating_add(SCAN_MS);
        self.waiting = std::mem::take(&mut rows.waiting);
        self.waiting.retain(|provider, at| {
            *at > now && !rows.busy.contains(provider) && !self.next_turn.contains_key(provider)
        });
        self.after_check = std::mem::take(&mut rows.after_check);
        self.candidates = rows.available();
    }

    pub fn settled(&mut self, id: &str) {
        if let Some((provider, at)) = self.after_check.remove(id)
            && self.fresh_for(&provider)
        {
            wake_at(&mut self.waiting, provider, at);
        }
    }

    // Only actual admission can spend the provider's turn. A ready row may
    // still be head-only or otherwise ineligible, or need a scratch probe.
    pub fn admitted(&mut self, providers: BTreeSet<String>, now: i64) {
        for provider in providers {
            self.waiting.remove(&provider);
            // A returned probe may have completed between scans. Align the
            // periodic scan with this turn, keeping all earlier peer deadlines.
            self.scan_at = now.saturating_add(SCAN_MS);
            self.next_turn.insert(provider, self.scan_at);
        }
    }

    pub fn due(&self) -> i64 {
        self.next_turn
            .values()
            .chain(self.waiting.values())
            .copied()
            .fold(self.scan_at, i64::min)
    }

    pub fn fresh_for(&self, provider: &str) -> bool {
        !self.next_turn.contains_key(provider)
    }
}

#[derive(PartialEq)]
pub(super) struct Request {
    pub id: String,
    pub revision: u64,
    pub provider: String,
    pub artifact: String,
    pub executor: String,
    pub demand: crate::scratch::ScratchDemand,
}

pub(super) type Reserved = (Request, ScratchReservation);

// A probe may outlive a scan that closed the CAS gate or found the provider busy.
pub(super) fn retain_candidate(
    reserved: Reserved,
    candidates: &[(String, String)],
) -> Option<Reserved> {
    let request = &reserved.0;
    candidates
        .iter()
        .any(|(id, provider)| id == &request.id && provider == &request.provider)
        .then_some(reserved)
}

// The scheduler owns at most one probe per provider, with a host-wide bound.
// A blocked filesystem cannot pin a subscription, an account or the dispatch loop.
#[derive(Default)]
pub(super) struct Probes {
    providers: BTreeSet<String>,
    tasks: FuturesUnordered<BoxFuture<'static, (Request, Option<ScratchReservation>)>>,
}

impl Probes {
    pub fn available(&self, provider: &str) -> bool {
        self.tasks.len() < 4 && !self.providers.contains(provider)
    }

    pub fn start(
        &mut self,
        request: Request,
        admission: Arc<ScratchAdmission>,
        stop: CancellationToken,
    ) {
        self.providers.insert(request.provider.clone());
        self.tasks.push(async move {
            let demand = request.demand.clone();
            let result = tokio::task::spawn_blocking(move || {
                admission.try_acquire_history(demand, &stop)
            }).await;
            let guard = match result {
                Ok(Ok(guard)) => guard,
                Ok(Err(ScratchWaitError::Closed)) => None,
                _ => {
                    tracing::warn!(target: "trove::management", event="subscription.history",
                        diagnostic_label="scheduler/scratch_probe_failed", "history scratch probe failed");
                    None
                }
            };
            (request, guard)
        }.boxed());
    }

    pub async fn next(&mut self) -> Option<Reserved> {
        while let Some((request, guard)) = self.tasks.next().await {
            self.providers.remove(&request.provider);
            if let Some(guard) = guard {
                return Some((request, guard));
            }
        }
        None
    }
}

impl Management {
    // Both a completed probe and a recovered page can predate an ordinary check.
    pub(super) async fn ordinary_due(
        &self,
        library: &Library,
        workspace: &str,
        current: &str,
        account: Option<&str>,
        process: Option<&PairProcess>,
        scratch: Option<&ScratchReservation>,
    ) -> Result<bool> {
        use states::Column as C;
        let blocks_ordinary = scratch.is_some_and(ScratchReservation::requires_first_job);
        let now = self.store.now_ms();
        let mut after = String::new();
        loop {
            let page = states::Entity::find()
                .select_only()
                .column(C::SubscriptionItemId)
                .filter(C::WorkspaceId.eq(workspace))
                .filter(C::NextCheckAtMs.lte(now))
                .filter(C::PausedReason.is_null())
                .filter(C::SubscriptionItemId.gt(&after))
                .order_by_asc(C::SubscriptionItemId)
                .limit(u64::from(store::MAX_PAGE))
                .into_tuple::<String>()
                .all(&self.store.connection)
                .await?;
            for id in &page {
                if id == current {
                    return Ok(true);
                }
                if account.is_none() {
                    continue;
                }
                let Some(item) = current_subscription(library, id).await? else {
                    continue;
                };
                let config = &item.subscription.config;
                if let Some(process) = process
                    && config.account_ref.as_deref() == account
                    && config.execution_node_id == self.store.node_id
                {
                    let Some(state) = states::Entity::find_by_id(id)
                        .one(&self.store.connection)
                        .await?
                    else {
                        continue;
                    };
                    if let Some(command) = &state.active_command_id {
                        let run = runs::Entity::find_by_id(command)
                            .one(&self.store.connection)
                            .await?
                            .ok_or(Error::Schema)?;
                        if run.state == "projecting" {
                            continue;
                        }
                        let kind = RunKind::stored(
                            &self.store.connection,
                            &state,
                            &run,
                            account.ok_or(Error::Schema)?,
                        )
                        .await?;
                        // A dispatched check keeps its due time, but its worker may
                        // not have reached scratch admission yet.
                        if blocks_ordinary && kind == RunKind::Ordinary {
                            return Ok(true);
                        }
                        if !RunKind::History.conflicts(kind)
                            && PairProcess::frozen(&self.store, &self.store.connection, &run)
                                .await?
                                .compatible_with(process)
                        {
                            continue;
                        }
                    } else if !blocks_ordinary
                        && !RunKind::History.conflicts(RunKind::scheduled(&state, config.enabled)?)
                    {
                        let provider = &item.subscription.source_provider;
                        let plugin = self.plugins.lock().await.current.get(provider).cloned();
                        if let Some(plugin) = plugin
                            && self.supports_pair(&plugin)
                            && PairProcess::selected(
                                &self.store,
                                provider,
                                &plugin.handle.manifest().artifact,
                            )
                            .await?
                            .compatible_with(process)
                        {
                            continue;
                        }
                    }
                }
                if config.execution_node_id == self.store.node_id
                    && config.account_ref.as_deref() == account
                    && self
                        .store
                        .subscription_route_in(&self.store.connection, workspace, &item)
                        .await?
                        .is_some()
                {
                    return Ok(true);
                }
            }
            if page.len() < store::MAX_PAGE as usize {
                return Ok(false);
            }
            after = page.into_iter().next_back().ok_or(Error::Schema)?;
        }
    }

    pub(super) async fn has_background_space(&self, reserve: u128) -> Result<bool> {
        let Some(paths) = &self.store.operations else {
            return Ok(false);
        };
        let path = paths.cas.clone();
        let space = tokio::task::spawn_blocking(move || {
            let fs = nix::sys::statvfs::statvfs(&path).map_err(std::io::Error::from)?;
            Ok::<_, Error>(u128::from(fs.fragment_size()) * u128::from(fs.blocks_available()))
        })
        .await??;
        Ok(space > reserve)
    }

    pub(super) async fn idle_history_candidates(
        &self,
        workspace: &str,
        reserve: u128,
    ) -> Result<Candidates> {
        let providers: BTreeMap<_, _> = self
            .plugins
            .lock()
            .await
            .current
            .iter()
            .filter(|(_, p)| {
                p.metadata
                    .subscriptions
                    .as_ref()
                    .is_some_and(|subs| subs.targets.iter().any(|t| t.continuous_history))
            })
            .map(|(id, plugin)| (id.clone(), self.supports_pair(plugin)))
            .collect();
        if providers.is_empty() {
            return Ok(Candidates::default());
        }
        if !self.has_background_space(reserve).await? {
            return Ok(Candidates::default());
        }
        let mut rows = Candidates::default();
        let mut after = String::new();
        let now = self.store.now_ms();
        loop {
            use states::Column as C;
            let page = states::Entity::find()
                .select_only()
                .columns([
                    C::SubscriptionItemId,
                    C::ProviderId,
                    C::NextCheckAtMs,
                    C::ActiveCommandId,
                    C::BackfillWindows,
                ])
                .filter(C::WorkspaceId.eq(workspace))
                .filter(C::ProviderId.is_in(providers.keys().cloned()))
                .filter(C::PausedReason.is_null())
                .filter(C::NextCheckAtMs.is_not_null())
                .filter(C::SubscriptionItemId.gt(&after))
                .order_by_asc(C::SubscriptionItemId)
                .limit(u64::from(store::MAX_PAGE))
                .into_tuple::<(String, String, i64, Option<String>, Vec<u8>)>()
                .all(&self.store.connection)
                .await?;
            let full = page.len() == store::MAX_PAGE as usize;
            // Keep one history occurrence per provider. A local, ordinary
            // occurrence is not itself a history lease. The account gate still
            // checks frozen restrictions when picking an individual candidate.
            let active: Vec<_> = page
                .iter()
                .filter(|(_, provider, _, _, _)| providers.get(provider) == Some(&true))
                .filter_map(|(_, _, _, command, _)| command.clone())
                .collect();
            let ordinary: BTreeSet<String> = if active.is_empty() {
                BTreeSet::new()
            } else {
                runs::Entity::find()
                    .select_only()
                    .column(runs::Column::CommandId)
                    .filter(runs::Column::CommandId.is_in(active))
                    .filter(runs::Column::ExecutionNodeId.eq(&self.store.node_id))
                    .filter(runs::Column::WindowId.is_null())
                    .filter(runs::Column::DryRequest.is_null())
                    .filter(runs::Column::FinishedAtMs.is_null())
                    .into_tuple::<String>()
                    .all(&self.store.connection)
                    .await?
                    .into_iter()
                    .collect()
            };
            for (id, provider, due, active, windows) in page {
                after.clone_from(&id);
                if active.as_ref().is_some_and(|id| ordinary.contains(id)) {
                    rows.index(now, id, provider, None, &windows)?;
                    continue;
                }
                rows.add(now, id, provider, due, active.is_some(), &windows)?;
            }
            if !full {
                break;
            }
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn late_history_probe_yields_only_when_it_blocks_a_dispatched_ordinary_run() {
        use crate::scratch::{ScratchPolicy, ScratchVolumeProbe, VolumeSpace};
        use crate::w2s_contracts::{TestHost, base_draft};

        const GIB: u64 = 1024 * 1024 * 1024;
        struct Resident(u64);
        impl ScratchVolumeProbe for Resident {
            fn probe(&self) -> std::io::Result<VolumeSpace> {
                Ok(VolumeSpace {
                    available_bytes: 100 * GIB,
                    total_bytes: 200 * GIB,
                    used_bytes: Some(self.0),
                })
            }
        }

        for (resident, should_yield) in [(9 * GIB, true), (8 * GIB, false)] {
            let now = 10_000;
            let host =
                TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
            let m = &host.management;
            let library = m.store.library("space").unwrap();
            library.catalog().initialize().await.unwrap();
            let account = ::uuid::Uuid::now_v7().to_string();
            let process = PairProcess::selected(&m.store, "fixture", "v1")
                .await
                .unwrap();
            let admission = ScratchAdmission::with_probe(
                Arc::new(Resident(resident)),
                ScratchPolicy::default(),
            );
            let demand = admission
                .subscription_demand(
                    8 * GIB,
                    2 * GIB,
                    &m.host,
                    "space",
                    "fixture",
                    Some(&account),
                )
                .unwrap();
            let stop = CancellationToken::new();
            let guard = admission
                .try_acquire_history(demand.clone(), &stop)
                .unwrap()
                .unwrap();
            let due = async |scratch: Option<&ScratchReservation>| {
                m.ordinary_due(
                    &library,
                    "space",
                    "history",
                    Some(&account),
                    Some(&process),
                    scratch,
                )
                .await
                .unwrap()
            };
            assert!(!due(Some(&guard)).await);

            // The regular scan runs before a returned probe. Persist the command
            // but do not poll its scratch acquisition until the priority check.
            let draft = base_draft(&m.store.node_id, "fixture", "peer", Some(account.clone()));
            let item = library
                .catalog()
                .ensure_subscription(::uuid::Uuid::now_v7().to_string(), draft)
                .await
                .unwrap();
            m.store
                .observe_subscription("space", &item, now)
                .await
                .unwrap();
            if should_yield {
                assert!(due(Some(&guard)).await);
            }
            m.store
                .admit_subscription("space", &item, "v1", None, None, now)
                .await
                .unwrap()
                .unwrap();
            assert!(
                !due(None).await,
                "recovery holds no speculative reservation"
            );
            let yield_history = due(Some(&guard)).await;
            assert_eq!(yield_history, should_yield);
            let history = (!yield_history).then_some(guard);
            let ordinary = tokio::time::timeout(
                Duration::from_secs(2),
                admission.acquire_demand(demand, &stop, &stop, &stop),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(admission.reserved_bytes(), 8 * GIB);
            assert_eq!(
                admission.active_reservations(),
                if should_yield { 1 } else { 2 }
            );
            drop((ordinary, history));
            assert_eq!(admission.reserved_bytes(), 0);
            drop(library);
            host.close().await;
        }
    }

    #[tokio::test]
    async fn late_probe_releases_scratch_when_the_latest_scan_excludes_it() {
        use crate::scratch::{ScratchLocation, ScratchPolicy};
        let dir = tempfile::tempdir().unwrap();
        let admission = ScratchAdmission::new(
            ScratchLocation::explicit(dir.path().to_owned()),
            ScratchPolicy {
                min_headroom_bytes: 0,
                safety_margin_bytes: 0,
                ..Default::default()
            },
        );
        let mut probes = Probes::default();
        probes.start(
            Request {
                id: "first".into(),
                provider: "provider".into(),
                artifact: "artifact".into(),
                revision: 1,
                executor: "local".into(),
                demand: 1.into(),
            },
            admission.clone(),
            CancellationToken::new(),
        );
        let reserved = probes.next().await.unwrap();
        let rows = [("first".into(), "provider".into())];
        let retained = retain_candidate(reserved, &rows).unwrap();
        assert_eq!(admission.reserved_bytes(), 1);
        assert!(retain_candidate(retained, &[]).is_none());
        assert_eq!(admission.active_reservations(), 0);
    }

    #[test]
    fn only_active_work_holds_the_provider_slot_across_pages() {
        let mut list = Candidates::default();
        let now = 75_000;
        for provider in ["due", "ready", "active"] {
            list.add(
                now,
                "first".into(),
                provider.into(),
                now + 60_000,
                false,
                b"[]",
            )
            .unwrap();
        }
        list.add(now, "second".into(), "due".into(), now - 1, false, b"[]")
            .unwrap();
        list.add(
            now,
            "third".into(),
            "active".into(),
            now + 120_000,
            true,
            b"[]",
        )
        .unwrap();
        list.add(now, "short".into(), "due".into(), now + 1_000, false, b"[]")
            .unwrap();
        assert_eq!(
            list.available(),
            vec![
                ("first".into(), "due".into()),
                ("first".into(), "ready".into()),
                ("short".into(), "due".into()),
            ]
        );
    }

    fn at(next_at_ms: i64) -> Vec<u8> {
        use crate::api::{SubscriptionBackfillWindow, SubscriptionHistoryProgress};
        storage::pack(&[SubscriptionBackfillWindow {
            history: Some(SubscriptionHistoryProgress {
                next_at_ms,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        }])
        .unwrap()
    }

    #[test]
    fn waiting_provider_wakes_early_without_giving_a_peer_an_extra_turn() {
        let mut rounds = Rounds::default();
        let now = 100_000;
        for (elapsed, deadline, first, second) in [
            (0, 1300, true, false),
            (1300, SCAN_MS, false, true),
            (SCAN_MS, SCAN_MS + 1300, true, false),
            (SCAN_MS + 1300, 2 * SCAN_MS, false, true),
        ] {
            let mut rows = Candidates::default();
            let t = now + elapsed;
            rows.add(t, "a".into(), "active".into(), t + 60_000, false, b"[]")
                .unwrap();
            for (id, after) in [("b", 3000), ("c", 1300)] {
                rows.add(
                    t,
                    id.into(),
                    "waiting".into(),
                    t + 60_000,
                    false,
                    &at(now + after),
                )
                .unwrap();
            }
            rounds.update(t, rows);
            let admitted: BTreeSet<_> = rounds
                .candidates
                .iter()
                .filter(|(_, provider)| rounds.fresh_for(provider))
                .map(|(_, provider)| provider.clone())
                .collect();
            assert_eq!(admitted.contains("active"), first);
            assert_eq!(admitted.contains("waiting"), second);
            rounds.admitted(admitted, t);
            assert_eq!(rounds.due(), now + deadline);
            // A still-valid probe does not lose its reservation on another provider's wake.
            assert!(rounds.candidates.contains(&("a".into(), "active".into())));
        }
    }

    #[test]
    fn unadmitted_candidate_keeps_its_peers_wake_until_a_probe_is_admitted() {
        let mut rounds = Rounds::default();
        let mut rows = Candidates::default();
        let now = 100_000;
        rows.add(
            now,
            "pending".into(),
            "same".into(),
            now + 60_000,
            false,
            b"[]",
        )
        .unwrap();
        rows.add(
            now,
            "waiting".into(),
            "same".into(),
            now + 60_000,
            false,
            &at(now + 1_300),
        )
        .unwrap();
        rounds.update(now, rows);
        assert_eq!(rounds.due(), now + 1_300);
        assert!(rounds.fresh_for("same"));
        rounds.admitted(BTreeSet::from(["same".into()]), now + 500);
        assert_eq!(rounds.due(), now + 500 + SCAN_MS);
        rounds.update(now + SCAN_MS, Candidates::default());
        assert!(!rounds.fresh_for("same"));
        assert_eq!(rounds.due(), now + 500 + SCAN_MS);
    }

    #[test]
    fn only_the_matching_settlement_arms_a_deferred_deadline() {
        let now = 100_000;
        for due in [None, Some(now), Some(now + 500)] {
            let mut rows = Candidates::default();
            rows.index(now, "head".into(), "provider".into(), due, &at(now + 3_000))
                .unwrap();
            let mut rounds = Rounds::default();
            rounds.update(now, rows);
            rounds.settled("other");
            assert_eq!(rounds.due(), now + SCAN_MS);
            rounds.settled("head");
            assert_eq!(rounds.due(), now + 3_000);
            rounds.update(now + 3_000, Candidates::default());
            rounds.settled("head");
            assert_eq!(rounds.due(), now + 3_000 + SCAN_MS);
        }
    }

    #[test]
    fn active_or_ordinary_first_rows_cannot_arm_the_history_alarm() {
        let mut rounds = Rounds::default();
        let mut rows = Candidates::default();
        let now = 100_000;
        for (id, provider, active, due, delay) in [
            ("a", "busy", false, 9000, 1),
            ("b", "busy", true, 9000, 2),
            ("c", "regular", false, 10, 10),
            ("d", "eligible", false, 9000, 1300),
            ("e", "eligible", false, 9000, 6500),
        ] {
            rows.add(
                now,
                id.into(),
                provider.into(),
                now + due,
                active,
                &at(now + delay),
            )
            .unwrap();
        }
        rounds.update(now, rows);
        assert_eq!(rounds.due(), now + 1300);
        assert!(rounds.candidates.is_empty());
        rounds.update(now + 1300, Candidates::default());
        assert_eq!(rounds.due(), now + 1300 + SCAN_MS);
        assert!(rounds.candidates.is_empty());
    }
}
