//! Host-local policy, bounded reconciliations and a credential-free progress snapshot.
use super::*;
use std::io::{BufRead, BufReader, Write};

#[derive(Default, Serialize)]
struct Totals {
    readable: u64,
    candidates: u64,
    satisfied: u64,
    local_choices: u64,
    local_pending: u64,
    verified: u64,
    unknown: u64,
    unlocated: u64,
    excluded: u64,
}

struct Pass {
    sample_evidence: bool,
    allowance_done: bool,
    allowance_error: bool,
    plan: Plan,
    totals: Totals,
    after: String,
    partial: bool,
    rescan: i64,
}

impl Config {
    pub(super) fn load(root: &std::path::Path) -> Result<Option<Self>> {
        let file = match std::fs::File::open(root.join("quality-backfill.json")) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        if file.metadata()?.len() > 16384 {
            return Err(Error::Capacity);
        }
        let config: Config =
            serde_json::from_reader(file).map_err(|_| Error::Invalid("invalid quality policy"))?;
        Ok(Some(config))
    }
}

impl Pass {
    fn open(root: PathBuf, workspace: &str, node: &str) -> Result<Option<Self>> {
        let Some(config) = Config::load(&root)? else {
            return Ok(None);
        };
        if config.workspace != workspace || config.execution_node_id != node {
            return Ok(None);
        }
        store::text(&config.provider, 128)?;
        config.validate_single()?;
        if let Some(check) = &config.allowance_check {
            check.validate(&config)?;
        }
        if config.mode != Mode::Preview || config.allowance_check.is_some() {
            config.selection()?;
            for account in config.accounts() {
                store::uuid(account)?;
            }
            if config.quota_account_ref.as_ref() == Some(&config.account_ref) {
                return Err(Error::Invalid("duplicate quality account"));
            }
        }
        let evidence = if let Some(path) = &config.evidence {
            if !path.is_absolute() {
                return Err(Error::Invalid("absolute quality evidence path required"));
            }
            BufReader::new(std::fs::File::open(path)?)
                .lines()
                .map(|line| {
                    let line = line?;
                    let row: EvidenceRow = serde_json::from_str(&line)
                        .map_err(|_| Error::Invalid("invalid quality evidence"))?;
                    if row.provider != config.provider {
                        return Err(Error::Conflict);
                    }
                    Ok(row)
                })
                .collect::<Result<Evidence>>()?
        } else {
            Evidence::default()
        };
        Ok(Some(Self {
            allowance_error: false,
            sample_evidence: config.mode == Mode::Single && config.evidence.is_some(),
            allowance_done: config.allowance_check.is_none(),
            plan: Plan {
                config,
                root,
                evidence,
            },
            after: String::new(),
            partial: false,
            totals: Totals::default(),
            rescan: 0,
        }))
    }

    async fn scan(&mut self, store: &ManagementStore, library: &Library) -> Result<()> {
        let config = &self.plan.config;
        let workspace = &config.workspace;
        let provider = &config.provider;
        if self.after.is_empty() {
            self.totals = Totals::default();
            if config.mode == Mode::Continuous {
                self.after = store
                    .quality_cursor(workspace, provider, SOURCE_VARIANT)
                    .await?;
            }
            self.partial = !self.after.is_empty();
        }
        // Probe approved direct evidence before walking an entire library. A
        // single request never advances the continuous cursor or changes other pages.
        if std::mem::take(&mut self.sample_evidence)
            && let Some(candidate) = self.plan.evidence.sample(library, store, provider).await?
        {
            store
                .quality_seed(workspace, provider, SOURCE_VARIANT, &[candidate], None)
                .await?;
            self.partial = true;
            self.totals.candidates = 1;
            self.totals.readable = 1;
            return Ok(());
        }
        let page = quality_index::scan(
            library,
            store,
            provider,
            &self.after,
            128,
            &self.plan.evidence,
        )
        .await?;
        let next = page.next.unwrap_or_default();
        self.totals.local_choices += page.local.len() as u64;
        if config.mode == Mode::Single {
            store
                .quality_seed(workspace, provider, SOURCE_VARIANT, &page.candidates, None)
                .await?;
        } else if config.mode == Mode::Continuous {
            for choice in &page.local {
                if quality_index::prefer_local(library, store, choice, &self.plan.evidence)
                    .await
                    .is_err()
                {
                    self.totals.local_pending += 1;
                }
            }
            store
                .quality_seed(
                    workspace,
                    provider,
                    SOURCE_VARIANT,
                    &page.candidates,
                    Some((&self.after, &next)),
                )
                .await?;
        }
        // Only count pages with established live bindings. Unknown and
        // suppressed pages are reported separately.
        self.totals.readable +=
            page.candidates.len() as u64 + page.satisfied + page.verified + page.unlocated;
        self.totals.candidates += page.candidates.len() as u64;
        self.totals.satisfied += page.satisfied;
        self.totals.verified += page.verified;
        self.totals.unknown += page.unknown;
        self.totals.unlocated += page.unlocated;
        self.totals.excluded += page.excluded;
        self.after = next;
        if self.after.is_empty() {
            self.rescan = store.now_ms().saturating_add(RECHECK_MS);
        }
        Ok(())
    }

    async fn tick(
        &mut self,
        manager: &Management,
        library: &Library,
        reserve: u128,
        stop: &CancellationToken,
    ) -> Result<bool> {
        let store = &manager.store;
        if !self.allowance_done {
            self.allowance_done =
                match Box::pin(self.plan.check_allowance(manager, library, reserve, stop)).await {
                    Ok(done) => done,
                    Err(_) => {
                        // The optional check must never delay the local inventory on I/O failure.
                        self.allowance_error = true;
                        true
                    }
                };
        }
        let mut consumed = self.plan.single_target().await?;
        if let Some(task) = &consumed
            && self.plan.refresh_spent(store, task).await?
        {
            consumed = self.plan.single_target().await?;
        }
        let may_send = consumed.is_none() && self.plan.may_send(store.now_ms());
        if self.plan.config.single_task_id.is_none()
            && self.rescan <= store.now_ms()
            && (may_send || self.plan.config.mode == Mode::Preview)
        {
            self.scan(store, library).await?;
        }
        let config = &self.plan.config;
        let workspace = &config.workspace;
        let provider = &config.provider;
        let paused = store
            .quality_paused_until(workspace, provider, SOURCE_VARIANT)
            .await?;
        let mut stats = store
            .quality_stats(workspace, provider, SOURCE_VARIANT)
            .await?;
        if paused.is_none()
            && ((may_send && stats.ready + stats.deferred + stats.leased > 0)
                || (consumed.is_some() && stats.pending + stats.leased > 0))
        {
            Box::pin(
                self.plan
                    .advance(manager, library, reserve, stop, consumed.as_deref()),
            )
            .await?;
            stats = store
                .quality_stats(workspace, provider, SOURCE_VARIANT)
                .await?;
        }
        let wait = store
            .quality_paused_until(workspace, provider, SOURCE_VARIANT)
            .await?;
        let consumed = consumed.is_some() || self.plan.single_target().await?.is_some();
        let status = serde_json::json!({
            "single_consumed": consumed,
            "mode": config.mode, "provider": provider, "observed_ms": store.now_ms(),
            "allowance_error": self.allowance_error,
            "inventory": self.totals, "partial": config.mode == Mode::Single || self.partial || !self.after.is_empty(),
            "queue": stats, "paused_until_ms": wait, "rescan_ms": self.rescan,
        });
        let root = self.plan.root.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let mut out = tempfile::NamedTempFile::new_in(&root)?;
            serde_json::to_writer(&mut out, &status).map_err(|_| Error::Schema)?;
            out.write_all(b"\n")?;
            out.persist(root.join("quality-status.json"))
                .map_err(|e| e.error)?;
            Ok(())
        })
        .await??;
        Ok(config.single_task_id.is_none()
            && !consumed
            && (may_send || config.mode == Mode::Preview)
            && (!self.after.is_empty() || (stats.ready > 0 && wait.is_none() && may_send)))
    }
}

// One worker per scheduler epoch. Its scan and network I/O never block regular checks.
#[derive(Default)]
pub(in crate::runtime::scheduler) struct Runner {
    active: JoinSet<(Option<Pass>, Result<bool>)>,
    pass: Option<Pass>,
    loaded: bool,
    next: i64,
}

impl Runner {
    pub(in crate::runtime::scheduler) fn schedule(
        &mut self,
        manager: &Arc<Management>,
        library: &Arc<Library>,
        reserve: u128,
        stop: &CancellationToken,
    ) -> Result<()> {
        let now = manager.store.now_ms();
        if let Some(joined) = self.active.try_join_next() {
            let (pass, result) = joined?;
            self.pass = pass;
            self.next = now.saturating_add(if matches!(result, Ok(true)) {
                0
            } else {
                30_000
            });
            result?;
        }
        if !self.active.is_empty()
            || stop.is_cancelled()
            || self.next > now
            || (self.loaded && self.pass.is_none())
        {
            return Ok(());
        }
        let Some(root) = manager
            .store
            .operations
            .as_ref()
            .and_then(|paths| paths.cas.parent())
            .map(PathBuf::from)
        else {
            return Ok(());
        };
        let work = manager.admit_work()?;
        let manager = manager.clone();
        let library = library.clone();
        let stop = stop.clone();
        let dispatch = manager.dispatch();
        self.loaded = true;
        let mut pass = self.pass.take();
        self.active.spawn(
            async move {
                let _work = work;
                let result = async {
                    if pass.is_none() {
                        let workspace = library.space().workspace_id;
                        let node = manager.store.node_id.clone();
                        pass = tokio::task::spawn_blocking(move || {
                            Pass::open(root, &workspace, &node)
                        })
                        .await??;
                    }
                    match &mut pass {
                        Some(pass) if !stop.is_cancelled() => {
                            Box::pin(pass.tick(&manager, &library, reserve, &stop)).await
                        }
                        _ => Ok(false),
                    }
                }
                .await;
                (pass, result)
            }
            .with_subscriber(dispatch),
        );
        Ok(())
    }

    pub(in crate::runtime::scheduler) async fn drain(mut self) -> Result<()> {
        if let Some(joined) = self.active.join_next().await {
            joined?.1?;
        }
        Ok(())
    }
}
