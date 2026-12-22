//! Local quality work, independent of subscription discovery and its receipts.
//! The management writer lock serializes each queue edit across database pools.
//! The primary key deduplicates the binding. The existing identity index orders
//! runnable tasks by target, deadline and registration order, including on retry.
use super::*;
use crate::quality_index::Candidate;
use records::{decode_ext, encode_ext, row_id};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use trove_core::library::catalog::facts;
use weft_core::items::ItemFile;
use weft_storage::items::publication::validate_publication_file;

pub(super) const QUEUE: &str = "quality-queue";
pub(super) const TASK: &str = "quality-task";
const BINDING_CHANGED: &str = "binding_changed";
const RECHECK: &str = "recheck:";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Pending {
    /// Replay the same file creation command to recover its assigned item ID.
    pub command_id: String,
    pub account_ref: String,
    pub quota_account_ref: Option<String>,
    pub sha256: String,
    pub file: ItemFile,
    pub metadata: serde_json::Value,
}

#[derive(Clone, Copy)]
pub(crate) enum Selection<'a> {
    /// A new explicit permit may only fetch this page, never adopt staged data.
    Fresh(&'a str),
    /// A spent permit may only finish publishing its previously staged bytes.
    Staged(&'a str),
}

#[derive(Debug)]
pub(crate) struct Claim {
    pub id: String,
    pub candidate: Candidate,
    pub pending: Option<Pending>,
    token: String,
}

pub(crate) enum Outcome {
    Succeeded,
    Blocked(String),
    /// The caller has a definite response. An ambiguous dispatch must use Unknown.
    Defer {
        not_before_ms: i64,
        reason: String,
    },
    /// The host confirmed no RPC was sent, even if dispatch was marked.
    Unsent,
    Cancelled,
    Unknown,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Stats {
    pub ready: u64,
    pub leased: u64,
    pub deferred: u64,
    pub blocked: u64,
    pub unknown: u64,
    pub succeeded: u64,
    /// A subset of unfinished tasks already holding bytes for publication.
    pub pending: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Lease {
    id: String,
    token: String,
    expires_at_ms: i64,
    dispatched: bool,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Queue {
    workspace: String,
    provider: String,
    target: String,
    cursor: String,
    paused_until_ms: i64,
    lease: Option<Lease>,
    stats: Stats,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Task {
    target: String,
    candidate: Candidate,
    position: u64,
    state: State,
    pending: Option<Pending>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
enum State {
    Ready(i64),
    Leased,
    Deferred { not_before_ms: i64, reason: String },
    Blocked(String),
    Unknown,
    Succeeded,
}

fn validate_scope(workspace: &str, provider: &str, target: &str) -> Result<()> {
    text(workspace, 256)?;
    text(provider, 128)?;
    text(target, 128)
}

fn validate_candidate(provider: &str, c: &Candidate) -> Result<()> {
    if provider != c.provider {
        return Err(Error::Invalid("quality provider mismatch"));
    }
    text(&c.work_key, 2048)?;
    text(&c.member_key, 2048)?;
    if let Some(revision) = &c.revision {
        text(revision, 4096)?;
    }
    uuid(&c.file_id)?;
    if let Some(id) = &c.subscription_id {
        uuid(id)?;
    }
    validate_publication_file(&c.file).map_err(|_| Error::Invalid("invalid quality binding"))?;
    facts::validate_public_url(&c.source_url, "quality source")
        .map_err(|_| Error::Invalid("invalid quality source"))
}

impl Pending {
    fn validate(&self) -> Result<()> {
        uuid(&self.command_id)?;
        uuid(&self.account_ref)?;
        if let Some(id) = &self.quota_account_ref {
            uuid(id)?;
        }
        binding_projection::check_hash(&self.sha256)
            .map_err(|_| Error::Invalid("invalid quality SHA-256"))?;
        validate_publication_file(&self.file)
            .map_err(|_| Error::Invalid("invalid quality file"))?;
        facts::validate_public_properties(&[("quality".into(), self.metadata.clone())].into())
            .map_err(|_| Error::Invalid("invalid quality metadata"))
    }
}

fn task_id(workspace: &str, target: &str, c: &Candidate) -> Result<String> {
    let key = encode_ext(&(
        target,
        &c.work_key,
        &c.member_key,
        &c.revision,
        &c.file.hash,
    ))?;
    Ok(row_id(
        TASK,
        workspace,
        &c.provider,
        &blake3::hash(&key).to_hex(),
    ))
}

fn due_key(target: &str, at_ms: i64, position: u64) -> String {
    format!(
        "{}{at_ms:019}{position:020}",
        blake3::hash(target.as_bytes())
    )
}

// Keep unchanged, rejected URLs out of the per-task reads on every scan.
fn source_recheck_prefix(candidate: &Candidate) -> String {
    format!(
        "{RECHECK}source:{}:",
        blake3::hash(candidate.source_url.as_bytes())
    )
}

impl Task {
    fn ready(&self, now: i64) -> State {
        State::Ready(if self.pending.is_some() { 0 } else { now })
    }

    fn remote_key(&self) -> String {
        let inactive_key = |prefix: &str| {
            format!(
                "{prefix}{}{:020}",
                blake3::hash(self.target.as_bytes()),
                self.position
            )
        };
        match &self.state {
            State::Ready(at) => due_key(&self.target, *at, self.position),
            State::Deferred { not_before_ms, .. } => {
                due_key(&self.target, *not_before_ms, self.position)
            }
            State::Blocked(reason) => match reason.as_str() {
                BINDING_CHANGED => inactive_key(RECHECK),
                "source_unavailable" | "revision_changed" => {
                    inactive_key(&source_recheck_prefix(&self.candidate))
                }
                _ => inactive_key("x"),
            },
            _ => inactive_key("x"),
        }
    }

    fn decode(row: &rows::Model) -> Result<Self> {
        let task: Self = decode_ext(&row.payload)?;
        validate_scope(&row.workspace, &row.provider, &task.target).map_err(|_| Error::Schema)?;
        validate_candidate(&row.provider, &task.candidate).map_err(|_| Error::Schema)?;
        if row.kind != TASK
            || row.revision <= 0
            || task.position == 0
            || row.id != task_id(&row.workspace, &task.target, &task.candidate)?
            || row.remote_key != task.remote_key()
        {
            return Err(Error::Schema);
        }
        if let Some(pending) = &task.pending {
            pending.validate().map_err(|_| Error::Schema)?;
            if matches!(task.state, State::Succeeded | State::Unknown) {
                return Err(Error::Schema);
            }
        }
        match &task.state {
            State::Ready(at) if *at < 0 => return Err(Error::Schema),
            State::Deferred { not_before_ms, .. } if *not_before_ms <= 0 => {
                return Err(Error::Schema);
            }
            State::Deferred { reason, .. } | State::Blocked(reason) => {
                text(reason, 256).map_err(|_| Error::Schema)?;
            }
            _ => {}
        }
        Ok(task)
    }

    async fn load(db: &impl ConnectionTrait, id: &str) -> Result<(rows::Model, Self)> {
        let row = rows::Entity::find_by_id(id)
            .one(db)
            .await?
            .ok_or(Error::Schema)?;
        let task = Self::decode(&row)?;
        Ok((row, task))
    }

    async fn save(&self, tx: &DatabaseTransaction, row: &rows::Model) -> Result<()> {
        let revision = row.revision.checked_add(1).ok_or(Error::Capacity)?;
        let changed = rows::Entity::update_many()
            .col_expr(rows::Column::Revision, Expr::val(revision))
            .col_expr(rows::Column::RemoteKey, Expr::val(self.remote_key()))
            .col_expr(rows::Column::Payload, Expr::val(encode_ext(self)?))
            .filter(rows::Column::Id.eq(&row.id))
            .filter(rows::Column::Revision.eq(row.revision))
            .exec(tx)
            .await?;
        if changed.rows_affected != 1 {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}

impl Stats {
    fn total(&self) -> Result<u64> {
        [
            self.ready,
            self.leased,
            self.deferred,
            self.blocked,
            self.unknown,
            self.succeeded,
        ]
        .into_iter()
        .try_fold(0_u64, u64::checked_add)
        .filter(|&total| total <= i64::MAX as u64)
        .ok_or(Error::Capacity)
    }

    fn count(&mut self, state: &State) -> &mut u64 {
        match state {
            State::Ready(_) => &mut self.ready,
            State::Deferred { .. } => &mut self.deferred,
            State::Leased => &mut self.leased,
            State::Blocked(_) => &mut self.blocked,
            State::Unknown => &mut self.unknown,
            State::Succeeded => &mut self.succeeded,
        }
    }

    fn transition(&mut self, task: &mut Task, next: State) -> Result<()> {
        let previous = self.count(&task.state);
        *previous = previous.checked_sub(1).ok_or(Error::Schema)?;
        *self.count(&next) += 1;
        task.state = next;
        Ok(())
    }
}

impl Queue {
    fn validate(&self, workspace: &str, provider: &str, target: &str) -> Result<()> {
        validate_scope(workspace, provider, target).map_err(|_| Error::Schema)?;
        if self.workspace != workspace
            || self.provider != provider
            || self.target != target
            || self.paused_until_ms < 0
            || self.cursor.len() > 4096
            || self.cursor.contains('\0')
            || self.stats.leased != u64::from(self.lease.is_some())
            || self.stats.pending > self.stats.total()? - self.stats.succeeded - self.stats.unknown
        {
            return Err(Error::Schema);
        }
        if let Some(lease) = &self.lease {
            uuid(&lease.token).map_err(|_| Error::Schema)?;
            if lease.expires_at_ms <= 0 || !lease.id.starts_with("ext:quality-task:") {
                return Err(Error::Schema);
            }
        }
        Ok(())
    }

    async fn load(
        db: &impl ConnectionTrait,
        workspace: &str,
        provider: &str,
        target: &str,
    ) -> Result<Self> {
        validate_scope(workspace, provider, target)?;
        let value = records::read_ext_in::<Self>(db, QUEUE, workspace, provider, target).await?;
        if let Some(queue) = value {
            queue.validate(workspace, provider, target)?;
            Ok(queue)
        } else {
            Ok(Self {
                workspace: workspace.into(),
                provider: provider.into(),
                target: target.into(),
                ..Self::default()
            })
        }
    }

    async fn save(&self, tx: &DatabaseTransaction) -> Result<()> {
        self.validate(&self.workspace, &self.provider, &self.target)?;
        records::upsert_ext_in(
            tx,
            QUEUE,
            &self.workspace,
            &self.provider,
            &self.target,
            self,
        )
        .await
    }

    fn lease_for(&self, row: &rows::Model, task: &Task) -> Result<&Lease> {
        self.lease
            .as_ref()
            .filter(|lease| {
                self.workspace == row.workspace
                    && self.provider == row.provider
                    && self.target == task.target
                    && lease.id == row.id
                    && matches!(task.state, State::Leased)
                    && !(task.pending.is_some() && lease.dispatched)
            })
            .ok_or(Error::Schema)
    }

    fn settle(&mut self, task: &mut Task, outcome: Outcome, now: i64) -> Result<()> {
        let lease = self.lease.take().ok_or(Error::Conflict)?;
        let next = match outcome {
            Outcome::Succeeded => {
                if task.pending.take().is_some() {
                    self.stats.pending = self.stats.pending.checked_sub(1).ok_or(Error::Schema)?;
                }
                State::Succeeded
            }
            Outcome::Blocked(reason) if reason == BINDING_CHANGED && lease.dispatched => {
                State::Unknown
            }
            Outcome::Blocked(reason) => {
                text(&reason, 256)?;
                State::Blocked(reason)
            }
            Outcome::Defer {
                not_before_ms,
                reason,
            } => {
                text(&reason, 256)?;
                if not_before_ms <= 0 {
                    return Err(Error::Invalid("positive quality deadline required"));
                }
                State::Deferred {
                    not_before_ms,
                    reason,
                }
            }
            Outcome::Unsent => task.ready(now),
            Outcome::Cancelled if !lease.dispatched => task.ready(now),
            Outcome::Unknown if task.pending.is_some() => return Err(Error::Conflict),
            Outcome::Cancelled | Outcome::Unknown => State::Unknown,
        };
        self.stats.transition(task, next)
    }

    async fn claim(
        &mut self,
        tx: &DatabaseTransaction,
        now: i64,
        lease_ms: i64,
        selection: Option<Selection<'_>>,
    ) -> Result<Option<Claim>> {
        if let Some(lease) = &self.lease {
            if lease.expires_at_ms > now {
                return Ok(None);
            }
            let (row, mut task) = Task::load(tx, &lease.id).await?;
            self.lease_for(&row, &task)?;
            self.settle(&mut task, Outcome::Cancelled, now)?;
            task.save(tx, &row).await?;
            self.save(tx).await?;
        }
        if self.paused_until_ms > now || self.stats.ready + self.stats.deferred == 0 {
            return Ok(None);
        }
        let mut query = rows::Entity::find()
            .filter(rows::Column::Kind.eq(TASK))
            .filter(rows::Column::Workspace.eq(&self.workspace))
            .filter(rows::Column::Provider.eq(&self.provider))
            .filter(rows::Column::RemoteKey.between(
                due_key(&self.target, 0, 0),
                due_key(&self.target, now, u64::MAX),
            ));
        if let Some(Selection::Fresh(id) | Selection::Staged(id)) = selection {
            query = query.filter(rows::Column::Id.eq(id));
        }
        let Some(row) = query.order_by_asc(rows::Column::RemoteKey).one(tx).await? else {
            return Ok(None);
        };
        let mut task = Task::decode(&row)?;
        if task.target != self.target
            || !matches!(task.state, State::Ready(_) | State::Deferred { .. })
        {
            return Err(Error::Schema);
        }
        if matches!(
            (selection, task.pending.is_some()),
            (Some(Selection::Staged(_)), false) | (Some(Selection::Fresh(_)), true)
        ) {
            return Ok(None);
        }
        self.stats.transition(&mut task, State::Leased)?;
        let token = ::uuid::Uuid::now_v7().to_string();
        self.lease = Some(Lease {
            id: row.id.clone(),
            token: token.clone(),
            expires_at_ms: now.checked_add(lease_ms).ok_or(Error::Capacity)?,
            dispatched: false,
        });
        task.save(tx, &row).await?;
        self.save(tx).await?;
        Ok(Some(Claim {
            id: row.id,
            candidate: task.candidate,
            pending: task.pending,
            token,
        }))
    }
}

pub(super) async fn validate_task(db: &impl ConnectionTrait, row: &rows::Model) -> Result<()> {
    let task = Task::decode(row)?;
    if matches!(task.state, State::Leased) {
        Queue::load(db, &row.workspace, &row.provider, &task.target)
            .await?
            .lease_for(row, &task)?;
    }
    Ok(())
}

pub(super) async fn validate_queue(db: &impl ConnectionTrait, row: &rows::Model) -> Result<()> {
    let queue: Queue = decode_ext(&row.payload)?;
    queue.validate(&row.workspace, &row.provider, &row.remote_key)?;
    if let Some(lease) = &queue.lease {
        let (row, task) = Task::load(db, &lease.id).await?;
        queue.lease_for(&row, &task)?;
    }
    Ok(())
}

impl ManagementStore {
    pub(crate) async fn quality_cursor(
        &self,
        workspace: &str,
        provider: &str,
        target: &str,
    ) -> Result<String> {
        Ok(Queue::load(&self.connection, workspace, provider, target)
            .await?
            .cursor)
    }

    /// A scan supplies (expected, next) to commit its page and cursor together.
    /// Publication can register the same binding without advancing that cursor.
    pub(crate) async fn quality_seed(
        &self,
        workspace: &str,
        provider: &str,
        target: &str,
        candidates: &[Candidate],
        cursor: Option<(&str, &str)>,
    ) -> Result<u64> {
        validate_scope(workspace, provider, target)?;
        if candidates.len() > MAX_PAGE as usize {
            return Err(Error::Invalid("quality seed page exceeds limit"));
        }
        if let Some((expected, next)) = cursor {
            for value in [expected, next] {
                if !value.is_empty() {
                    text(value, 4096)?;
                }
            }
        }
        let ids = candidates
            .iter()
            .map(|c| {
                validate_candidate(provider, c)?;
                task_id(workspace, target, c)
            })
            .collect::<Result<Vec<_>>>()?;

        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut queue = Queue::load(&tx, workspace, provider, target).await?;
            if let Some((expected, next)) = cursor {
                if queue.cursor != expected {
                    return Err(Error::Conflict);
                }
                queue.cursor = next.to_owned();
            }
            let now = std::cmp::max(self.now_ms(), 0);
            // A recheck may race a graph edit. Only a fresh indexed scan can
            // reopen that exact binding. Skip all other duplicates by key alone.
            let mut known: BTreeMap<_, _> = rows::Entity::find()
                .select_only()
                .columns([rows::Column::Id, rows::Column::RemoteKey])
                .filter(rows::Column::Id.is_in(&ids))
                .into_tuple::<(String, String)>()
                .all(&tx)
                .await?
                .into_iter()
                .collect();
            let mut insert = Vec::new();
            let mut reopened = false;
            for (candidate, id) in candidates.iter().zip(ids) {
                if let Some(key) = known.get_mut(&id) {
                    if cursor.is_some()
                        && key.starts_with(RECHECK)
                        && !key.starts_with(&source_recheck_prefix(candidate))
                    {
                        let (row, mut task) = Task::load(&tx, &id).await?;
                        // Losing a receipt to compaction never widens the original authorization.
                        let scope = task.candidate.subscription_id.take();
                        task.candidate = candidate.clone();
                        if scope.is_some() {
                            task.candidate.subscription_id = scope;
                        }
                        let ready = task.ready(now);
                        queue.stats.transition(&mut task, ready)?;
                        task.save(&tx, &row).await?;
                        key.clear();
                        reopened = true;
                    }
                    continue;
                }
                known.insert(id.clone(), String::new());
                queue.stats.ready += 1;
                let task = Task {
                    target: target.into(),
                    candidate: candidate.clone(),
                    position: queue.stats.total()?,
                    state: State::Ready(now),
                    pending: None,
                };
                insert.push(rows::ActiveModel {
                    id: Set(id),
                    kind: Set(TASK.into()),
                    workspace: Set(workspace.into()),
                    provider: Set(provider.into()),
                    remote_key: Set(task.remote_key()),
                    revision: Set(1),
                    payload: Set(encode_ext(&task)?),
                });
            }
            let added = rows::Entity::insert_many(insert)
                .exec_without_returning(&tx)
                .await?;
            if added > 0 || reopened || cursor.is_some_and(|(expected, next)| expected != next) {
                queue.save(&tx).await?;
            }
            Ok(added)
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn quality_stats(
        &self,
        workspace: &str,
        provider: &str,
        target: &str,
    ) -> Result<Stats> {
        let mut queue = Queue::load(&self.connection, workspace, provider, target).await?;
        if let Some(lease) = &queue.lease
            && lease.expires_at_ms <= self.now_ms()
        {
            queue.stats.leased = 0;
            if lease.dispatched {
                queue.stats.unknown += 1;
            } else {
                queue.stats.ready += 1;
            }
        }
        Ok(queue.stats)
    }

    pub(crate) async fn quality_paused_until(
        &self,
        workspace: &str,
        provider: &str,
        target: &str,
    ) -> Result<Option<i64>> {
        let deadline = Queue::load(&self.connection, workspace, provider, target)
            .await?
            .paused_until_ms;
        Ok((deadline > self.now_ms()).then_some(deadline))
    }

    /// A shorter response from another process must not shorten a known hold.
    pub(crate) async fn quality_pause(
        &self,
        workspace: &str,
        provider: &str,
        target: &str,
        until_ms: i64,
    ) -> Result<()> {
        if until_ms <= 0 {
            return Err(Error::Invalid("positive quality pause required"));
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut queue = Queue::load(&tx, workspace, provider, target).await?;
            if until_ms > queue.paused_until_ms {
                queue.paused_until_ms = until_ms;
                queue.save(&tx).await?;
            }
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    /// A consumed single request may recover its lease and resume publication
    /// of the exact staged task, but cannot take a new download off the queue.
    pub(crate) async fn quality_source_unavailable(
        &self,
        workspace: &str,
        provider: &str,
        target: &str,
        id: &str,
    ) -> Result<bool> {
        let (row, task) = Task::load(&self.connection, id).await?;
        Ok(row.workspace == workspace
            && row.provider == provider
            && task.target == target
            && task.pending.is_none()
            && matches!(task.state, State::Blocked(reason) if reason == "source_unavailable"))
    }

    pub(crate) async fn quality_claim(
        &self,
        workspace: &str,
        provider: &str,
        target: &str,
        lease_ms: i64,
        selection: Option<Selection<'_>>,
    ) -> Result<Option<Claim>> {
        if lease_ms <= 0 {
            return Err(Error::Invalid("positive quality lease required"));
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut queue = Queue::load(&tx, workspace, provider, target).await?;
            queue
                .claim(&tx, std::cmp::max(self.now_ms(), 0), lease_ms, selection)
                .await
        }
        .await;
        finish(tx, result).await
    }

    async fn update_quality(
        &self,
        claim: &Claim,
        change: impl FnOnce(&mut Queue, &mut Task, i64) -> Result<()>,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let (row, mut task) = Task::load(&tx, &claim.id).await?;
            let mut queue = Queue::load(&tx, &row.workspace, &row.provider, &task.target).await?;
            let now = std::cmp::max(self.now_ms(), 0);
            if queue
                .lease
                .as_ref()
                .is_none_or(|lease| lease.token != claim.token || lease.expires_at_ms <= now)
                || task.candidate != claim.candidate
            {
                return Err(Error::Conflict);
            }
            queue.lease_for(&row, &task)?;
            change(&mut queue, &mut task, now)?;
            task.save(&tx, &row).await?;
            queue.save(&tx).await
        }
        .await;
        finish(tx, result).await
    }

    /// Commit before crossing the charge boundary, including for a retry.
    pub(crate) async fn quality_mark_dispatched(&self, claim: &Claim) -> Result<()> {
        self.update_quality(claim, |queue, task, now| {
            let lease = queue.lease.as_mut().ok_or(Error::Conflict)?;
            if lease.dispatched || task.pending.is_some() || queue.paused_until_ms > now {
                return Err(Error::Conflict);
            }
            lease.dispatched = true;
            Ok(())
        })
        .await
    }

    /// Once staged, retries may only publish the same file, never dispatch again.
    pub(crate) async fn quality_stage(&self, claim: &Claim, pending: Pending) -> Result<()> {
        pending.validate()?;
        self.update_quality(claim, |queue, task, _| {
            if task.pending.is_some() {
                return Err(Error::Conflict);
            }
            queue.lease.as_mut().ok_or(Error::Conflict)?.dispatched = false;
            task.pending = Some(pending);
            queue.stats.pending += 1;
            Ok(())
        })
        .await
    }

    pub(crate) async fn quality_settle(&self, claim: &Claim, outcome: Outcome) -> Result<()> {
        self.update_quality(claim, |queue, task, now| queue.settle(task, outcome, now))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    };
    use weft_storage::Store;

    const SPACE: &str = "library";
    const PROVIDER: &str = "fixture";
    const TARGET: &str = "source";
    const NOW: i64 = 1_800_000_000_000;

    fn id() -> String {
        ::uuid::Uuid::now_v7().to_string()
    }

    fn file(bytes: &[u8]) -> ItemFile {
        ItemFile {
            hash: blake3::hash(bytes).to_hex().to_string(),
            size: bytes.len() as u64,
            media_type: "image/png".into(),
        }
    }

    fn pending() -> Pending {
        let bytes = b"verified";
        Pending {
            command_id: id(),
            account_ref: id(),
            quota_account_ref: Some(id()),
            sha256: format!("{:x}", Sha256::digest(bytes)),
            file: file(bytes),
            metadata: serde_json::json!({"width": 2100, "height": 3000}),
        }
    }

    fn page(member: &str) -> Candidate {
        Candidate {
            provider: PROVIDER.into(),
            work_key: "work-1".into(),
            member_key: member.into(),
            source_url: "https://catalog.example/work/1".into(),
            revision: Some("rev-a".into()),
            file_id: id(),
            file: file(b"readable"),
            subscription_id: Some(id()),
        }
    }

    async fn open(url: &str, clock: &Arc<AtomicI64>) -> (Store, ManagementStore) {
        let platform = Store::open(url).await.unwrap();
        let time = Arc::clone(clock);
        let store = ManagementStore::open(&platform)
            .await
            .unwrap()
            .with_clock(Arc::new(move || time.load(Ordering::SeqCst)));
        (platform, store)
    }

    async fn stats(store: &ManagementStore) -> Stats {
        store.quality_stats(SPACE, PROVIDER, TARGET).await.unwrap()
    }

    async fn claim(store: &ManagementStore) -> Option<Claim> {
        store
            .quality_claim(SPACE, PROVIDER, TARGET, 100, None)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn spent_single_can_only_lease_its_staged_task_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("single.db").display());
        let clock = Arc::new(AtomicI64::new(NOW));
        let (platform, store) = open(&url, &clock).await;
        let pages = [page("one"), page("two")];
        store
            .quality_seed(SPACE, PROVIDER, TARGET, &pages, None)
            .await
            .unwrap();
        let a = claim(&store).await.unwrap();
        let id = a.id.clone();
        store.quality_mark_dispatched(&a).await.unwrap();
        let staged = pending();
        store.quality_stage(&a, staged.clone()).await.unwrap();
        drop(store);
        drop(platform);
        clock.store(NOW + 1000, Ordering::SeqCst);
        let (_platform, store) = open(&url, &clock).await;
        let untouched = task_id(SPACE, TARGET, &pages[1]).unwrap();
        assert!(
            store
                .quality_claim(SPACE, PROVIDER, TARGET, 100, Some(Selection::Fresh(&id)))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .quality_claim(
                    SPACE,
                    PROVIDER,
                    TARGET,
                    100,
                    Some(Selection::Staged(&untouched))
                )
                .await
                .unwrap()
                .is_none()
        );
        let same = store
            .quality_claim(SPACE, PROVIDER, TARGET, 100, Some(Selection::Staged(&id)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(same.pending, Some(staged));
        assert!(store.quality_mark_dispatched(&same).await.is_err());
        store
            .quality_settle(&same, Outcome::Succeeded)
            .await
            .unwrap();
        assert!(
            store
                .quality_claim(SPACE, PROVIDER, TARGET, 100, Some(Selection::Staged(&id)))
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(stats(&store).await.ready, 1);
        assert_eq!(claim(&store).await.unwrap().id, untouched);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn one_binding_one_lease_and_publish_only_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("queue.db").display());
        exercise_reopen(url).await;
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires a fresh isolated PostgreSQL database"]
    async fn pg_quality_two_pools_and_publish_only_after_reopen() {
        let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
        weft_core::service::Owner::migrate(&url).await.unwrap();
        exercise_reopen(url).await;
    }

    async fn exercise_reopen(url: String) {
        let clock = Arc::new(AtomicI64::new(NOW));
        let (first, a) = open(&url, &clock).await;
        let (second, b) = open(&url, &clock).await;
        let candidate = page("member-1");
        let duplicate = Candidate {
            subscription_id: Some(id()),
            ..candidate.clone()
        };
        let batch = [candidate.clone(), duplicate];
        let (a_count, b_count) = tokio::join!(
            a.quality_seed(SPACE, PROVIDER, TARGET, &batch, None),
            b.quality_seed(SPACE, PROVIDER, TARGET, &batch, None)
        );
        assert_eq!(a_count.unwrap() + b_count.unwrap(), 1);
        let (left, right) = tokio::join!(claim(&a), claim(&b));
        assert_ne!(left.is_some(), right.is_some());
        let active = left.or(right).unwrap();
        assert_eq!(active.candidate, candidate);
        a.quality_mark_dispatched(&active).await.unwrap();
        assert!(matches!(
            b.quality_mark_dispatched(&active).await,
            Err(Error::Conflict)
        ));
        let pending = pending();
        a.quality_stage(&active, pending.clone()).await.unwrap();
        assert_eq!(
            stats(&b).await,
            Stats {
                leased: 1,
                pending: 1,
                ..Stats::default()
            }
        );
        schema::check_offline(&a.connection).await.unwrap();
        drop((a, b));
        first.close().await.unwrap();
        second.close().await.unwrap();

        let (platform, store) = open(&url, &clock).await;
        assert!(claim(&store).await.is_none());
        clock.store(NOW + 100, Ordering::SeqCst);
        let retry = claim(&store).await.unwrap();
        assert_eq!(retry.id, active.id);
        assert_eq!(retry.pending.as_ref(), Some(&pending));
        assert!(matches!(
            store.quality_mark_dispatched(&retry).await,
            Err(Error::Conflict)
        ));
        assert!(matches!(
            store.quality_settle(&active, Outcome::Succeeded).await,
            Err(Error::Conflict)
        ));
        store
            .quality_settle(&retry, Outcome::Succeeded)
            .await
            .unwrap();
        assert_eq!(
            store
                .quality_seed(SPACE, PROVIDER, TARGET, &batch, None)
                .await
                .unwrap(),
            0
        );
        assert!(claim(&store).await.is_none());
        assert_eq!(
            stats(&store).await,
            Stats {
                succeeded: 1,
                ..Stats::default()
            }
        );
        schema::check_offline(&store.connection).await.unwrap();
        drop(store);
        platform.close().await.unwrap();
    }

    #[tokio::test]
    async fn staging_requires_canonical_ids_and_lowercase_sha256() {
        let (_platform, store) = open("sqlite::memory:", &Arc::new(AtomicI64::new(NOW))).await;
        store
            .quality_seed(SPACE, PROVIDER, TARGET, &[page("1")], None)
            .await
            .unwrap();
        let active = claim(&store).await.unwrap();
        store.quality_mark_dispatched(&active).await.unwrap();
        let valid = pending();
        for invalid in [
            "",
            "00000000-0000-0000-0000-000000000000",
            "AAAAAAAA-BBBB-4CCC-8DDD-EEEEEEEEEEEE",
        ] {
            for bad in [
                Pending {
                    command_id: invalid.into(),
                    ..valid.clone()
                },
                Pending {
                    account_ref: invalid.into(),
                    ..valid.clone()
                },
                Pending {
                    quota_account_ref: Some(invalid.into()),
                    ..valid.clone()
                },
            ] {
                assert!(matches!(
                    store.quality_stage(&active, bad).await,
                    Err(Error::Invalid(_))
                ));
            }
        }
        for sha256 in [
            "0".repeat(63),
            "0".repeat(65),
            "A".repeat(64),
            "g".repeat(64),
        ] {
            let bad = Pending {
                sha256,
                ..valid.clone()
            };
            assert!(matches!(
                store.quality_stage(&active, bad).await,
                Err(Error::Invalid(_))
            ));
        }
        assert_eq!(stats(&store).await.pending, 0);
        let single_account = Pending {
            quota_account_ref: None,
            ..valid
        };
        store
            .quality_stage(&active, single_account.clone())
            .await
            .unwrap();
        store
            .quality_settle(&active, Outcome::Cancelled)
            .await
            .unwrap();
        let retry = claim(&store).await.unwrap();
        assert_eq!(retry.pending, Some(single_account));
        assert!(matches!(
            store.quality_mark_dispatched(&retry).await,
            Err(Error::Conflict)
        ));
    }

    #[tokio::test]
    async fn cursor_is_atomic_and_only_binding_identity_deduplicates() {
        let (_platform, store) = open("sqlite::memory:", &Arc::new(AtomicI64::new(NOW))).await;
        let mut batch: Vec<_> = (0..MAX_PAGE).map(|i| page(&format!("page-{i}"))).collect();
        assert_eq!(
            store
                .quality_seed(SPACE, PROVIDER, TARGET, &batch, Some(("", "next")))
                .await
                .unwrap(),
            128
        );
        let mut same = batch[0].clone();
        same.subscription_id = None;
        same.file_id = id();
        let revised = Candidate {
            revision: None,
            ..same.clone()
        };
        let new_file = Candidate {
            file: file(b"other"),
            ..same.clone()
        };
        let another = [same, revised, new_file];
        assert!(matches!(
            store
                .quality_seed(SPACE, PROVIDER, TARGET, &another, Some(("", "stale")))
                .await,
            Err(Error::Conflict)
        ));
        assert_eq!(stats(&store).await.ready, 128);
        assert_eq!(
            store
                .quality_seed(SPACE, PROVIDER, TARGET, &another, None)
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            store.quality_cursor(SPACE, PROVIDER, TARGET).await.unwrap(),
            "next"
        );
        assert_eq!(
            store
                .quality_seed(SPACE, PROVIDER, TARGET, &[], Some(("next", "")))
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            store.quality_cursor(SPACE, PROVIDER, TARGET).await.unwrap(),
            ""
        );
        for (ws, provider, target) in [
            ("second", PROVIDER, TARGET),
            (SPACE, "other", TARGET),
            (SPACE, PROVIDER, "new"),
        ] {
            let scoped = Candidate {
                provider: provider.into(),
                ..batch[0].clone()
            };
            assert_eq!(
                store
                    .quality_seed(ws, provider, target, &[scoped], None)
                    .await
                    .unwrap(),
                1
            );
            assert_eq!(
                store
                    .quality_stats(ws, provider, target)
                    .await
                    .unwrap()
                    .ready,
                1
            );
        }
        batch.push(page("too-many"));
        assert!(matches!(
            store
                .quality_seed(SPACE, PROVIDER, TARGET, &batch, None)
                .await,
            Err(Error::Invalid(_))
        ));
        let mut invalid = page("private");
        invalid.source_url = "https://catalog.example/page?token=private&expires=8888".into();
        assert!(
            store
                .quality_seed(
                    SPACE,
                    PROVIDER,
                    TARGET,
                    &[page("must-rollback"), invalid],
                    Some(("", "skipped"))
                )
                .await
                .is_err()
        );
        assert_eq!(
            store.quality_cursor(SPACE, PROVIDER, TARGET).await.unwrap(),
            ""
        );
        assert_eq!(stats(&store).await.ready, 130);
        for kind in [QUEUE, TASK] {
            assert!(matches!(
                store
                    .list(Page {
                        kind: kind.into(),
                        limit: 1,
                        ..Default::default()
                    })
                    .await,
                Err(Error::Invalid(_))
            ));
            assert!(matches!(
                store
                    .get(Key {
                        kind: kind.into(),
                        id: id(),
                        ..Default::default()
                    })
                    .await,
                Err(Error::Invalid(_))
            ));
        }
        let changes = store
            .changes(ChangesRequest {
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(changes.changes.is_empty());
        assert_eq!(changes.next, 0);
        ManagementStore::check_offline(&store.connection)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn deadlines_skip_one_page_and_account_holds_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("pause.db").display());
        let clock = Arc::new(AtomicI64::new(NOW));
        let (first, store) = open(&url, &clock).await;
        store
            .quality_seed(
                SPACE,
                PROVIDER,
                TARGET,
                &[page("1"), page("2"), page("3")],
                Some(("", "cursor")),
            )
            .await
            .unwrap();
        let first_claim = claim(&store).await.unwrap();
        store
            .quality_settle(
                &first_claim,
                Outcome::Defer {
                    not_before_ms: NOW + 500,
                    reason: "page".into(),
                },
            )
            .await
            .unwrap();
        let next = claim(&store).await.unwrap();
        assert_eq!(next.candidate.member_key, "2");
        store
            .quality_settle(&next, Outcome::Blocked("unavailable".into()))
            .await
            .unwrap();
        let third = claim(&store).await.unwrap();
        store
            .quality_pause(SPACE, PROVIDER, TARGET, NOW + 300)
            .await
            .unwrap();
        store
            .quality_pause(SPACE, PROVIDER, TARGET, NOW + 200)
            .await
            .unwrap();
        assert!(matches!(
            store.quality_mark_dispatched(&third).await,
            Err(Error::Conflict)
        ));
        store
            .quality_settle(&third, Outcome::Cancelled)
            .await
            .unwrap();
        drop(store);
        first.close().await.unwrap();

        let (second, store) = open(&url, &clock).await;
        assert_eq!(
            store.quality_cursor(SPACE, PROVIDER, TARGET).await.unwrap(),
            "cursor"
        );
        assert_eq!(
            store
                .quality_paused_until(SPACE, PROVIDER, TARGET)
                .await
                .unwrap(),
            Some(NOW + 300)
        );
        assert!(claim(&store).await.is_none());
        clock.store(NOW + 300, Ordering::SeqCst);
        assert_eq!(
            store
                .quality_paused_until(SPACE, PROVIDER, TARGET)
                .await
                .unwrap(),
            None
        );
        let resumed = claim(&store).await.unwrap();
        assert_eq!(resumed.id, third.id);
        store
            .quality_settle(&resumed, Outcome::Succeeded)
            .await
            .unwrap();
        assert!(claim(&store).await.is_none());
        assert_eq!(
            stats(&store).await,
            Stats {
                deferred: 1,
                blocked: 1,
                succeeded: 1,
                ..Stats::default()
            }
        );
        clock.store(NOW + 500, Ordering::SeqCst);
        let resumed = claim(&store).await.unwrap();
        assert_eq!(resumed.id, first_claim.id);
        store
            .quality_settle(&resumed, Outcome::Succeeded)
            .await
            .unwrap();
        assert!(claim(&store).await.is_none());
        assert_eq!(
            stats(&store).await,
            Stats {
                blocked: 1,
                succeeded: 2,
                ..Stats::default()
            }
        );
        drop(store);
        second.close().await.unwrap();
    }

    #[tokio::test]
    async fn only_a_fresh_scan_can_reopen_a_changed_binding_without_losing_staged_bytes() {
        let clock = Arc::new(AtomicI64::new(NOW));
        let (_platform, store) = open("sqlite::memory:", &clock).await;
        let mut batch = [page("1"), page("1"), page("1")];
        batch[1].work_key = "work-2".into();
        batch[2].work_key = "work-3".into();
        assert_eq!(
            store
                .quality_seed(SPACE, PROVIDER, TARGET, &batch, None)
                .await
                .unwrap(),
            3
        );
        let pending = pending();
        for (index, reason) in [BINDING_CHANGED, "denied", BINDING_CHANGED]
            .into_iter()
            .enumerate()
        {
            let item = claim(&store).await.unwrap();
            assert_eq!(item.candidate, batch[index]);
            if index != 1 {
                store.quality_mark_dispatched(&item).await.unwrap();
            }
            if index == 0 {
                store.quality_stage(&item, pending.clone()).await.unwrap();
            }
            store
                .quality_settle(&item, Outcome::Blocked(reason.into()))
                .await
                .unwrap();
        }
        batch[0].file_id = id();
        let original_scope = batch[0].subscription_id.take();
        assert_eq!(
            store
                .quality_seed(SPACE, PROVIDER, TARGET, &batch, None)
                .await
                .unwrap(),
            0
        );
        assert!(claim(&store).await.is_none());
        assert_eq!(
            store
                .quality_seed(SPACE, PROVIDER, TARGET, &batch, Some(("", "")))
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            stats(&store).await,
            Stats {
                ready: 1,
                pending: 1,
                blocked: 1,
                unknown: 1,
                ..Stats::default()
            }
        );
        let resumed = claim(&store).await.unwrap();
        batch[0].subscription_id = original_scope;
        assert_eq!(resumed.candidate, batch[0]);
        assert_eq!(resumed.pending.as_ref(), Some(&pending));
        store
            .quality_settle(
                &resumed,
                Outcome::Defer {
                    not_before_ms: NOW + 1,
                    reason: "publish".into(),
                },
            )
            .await
            .unwrap();
        assert!(claim(&store).await.is_none());
        clock.store(NOW + 1, Ordering::SeqCst);
        let resumed = claim(&store).await.unwrap();
        assert_eq!(resumed.pending, Some(pending));
        assert!(matches!(
            store.quality_mark_dispatched(&resumed).await,
            Err(Error::Conflict)
        ));
        store
            .quality_settle(&resumed, Outcome::Succeeded)
            .await
            .unwrap();
        assert!(claim(&store).await.is_none());
        schema::check_offline(&store.connection).await.unwrap();
    }

    #[tokio::test]
    async fn source_blocks_require_a_changed_url_in_a_fresh_scan() {
        let (_platform, store) = open("sqlite::memory:", &Arc::new(AtomicI64::new(NOW))).await;
        let mut batch = [page("1"), page("2"), page("3"), page("4")];
        store
            .quality_seed(SPACE, PROVIDER, TARGET, &batch, None)
            .await
            .unwrap();
        for outcome in [
            Outcome::Blocked("source_unavailable".into()),
            Outcome::Blocked("revision_changed".into()),
            Outcome::Blocked("source_invalid".into()),
            Outcome::Unknown,
        ] {
            let active = claim(&store).await.unwrap();
            store.quality_mark_dispatched(&active).await.unwrap();
            store.quality_settle(&active, outcome).await.unwrap();
        }
        let scopes = [
            batch[0].subscription_id.take(),
            batch[1].subscription_id.replace(id()),
        ];
        for candidate in &mut batch {
            candidate.file_id = id();
        }
        store
            .quality_seed(SPACE, PROVIDER, TARGET, &batch, Some(("", "next")))
            .await
            .unwrap();
        assert!(claim(&store).await.is_none());

        // A publication with the replacement URL cannot reopen a blocked page.
        let mut scan = vec![batch[0].clone()];
        for candidate in &mut batch {
            candidate.source_url = "https://catalog.example/work/new".into();
        }
        store
            .quality_seed(SPACE, PROVIDER, TARGET, &batch, None)
            .await
            .unwrap();
        assert!(claim(&store).await.is_none());
        // The first occurrence still has the old URL. Accept the fresh hit once.
        scan.extend_from_slice(&batch);
        scan.push(batch[0].clone());
        assert_eq!(
            store
                .quality_seed(SPACE, PROVIDER, TARGET, &scan, Some(("next", "")))
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            stats(&store).await,
            Stats {
                ready: 2,
                blocked: 1,
                unknown: 1,
                ..Stats::default()
            }
        );
        for (candidate, scope) in batch.iter_mut().zip(scopes) {
            candidate.subscription_id = scope;
            let retry = claim(&store).await.unwrap();
            assert_eq!(retry.candidate, *candidate);
            store
                .quality_settle(&retry, Outcome::Succeeded)
                .await
                .unwrap();
        }
        assert!(claim(&store).await.is_none());
        schema::check_offline(&store.connection).await.unwrap();
    }

    #[tokio::test]
    async fn confirmed_unsent_releases_a_marked_dispatch_only_for_its_lease() {
        let (_platform, store) = open("sqlite::memory:", &Arc::new(AtomicI64::new(NOW))).await;
        store
            .quality_seed(SPACE, PROVIDER, TARGET, &[page("1")], None)
            .await
            .unwrap();
        let active = claim(&store).await.unwrap();
        store.quality_mark_dispatched(&active).await.unwrap();
        store
            .quality_settle(&active, Outcome::Unsent)
            .await
            .unwrap();
        assert_eq!(
            stats(&store).await,
            Stats {
                ready: 1,
                ..Stats::default()
            }
        );

        let retry = claim(&store).await.unwrap();
        assert_eq!(retry.id, active.id);
        store.quality_mark_dispatched(&retry).await.unwrap();
        assert!(matches!(
            store.quality_settle(&active, Outcome::Unsent).await,
            Err(Error::Conflict)
        ));
        store
            .quality_settle(&retry, Outcome::Cancelled)
            .await
            .unwrap();
        assert!(claim(&store).await.is_none());
        assert_eq!(
            stats(&store).await,
            Stats {
                unknown: 1,
                ..Stats::default()
            }
        );
        schema::check_offline(&store.connection).await.unwrap();
    }

    #[tokio::test]
    async fn ambiguous_dispatch_is_never_replayed_on_expiry_cancel_or_reseed() {
        let clock = Arc::new(AtomicI64::new(NOW));
        let (_platform, store) = open("sqlite::memory:", &clock).await;
        let batch = [page("1"), page("2"), page("3"), page("4")];
        store
            .quality_seed(SPACE, PROVIDER, TARGET, &batch, None)
            .await
            .unwrap();
        let expired = claim(&store).await.unwrap();
        store.quality_mark_dispatched(&expired).await.unwrap();
        clock.store(NOW + 100, Ordering::SeqCst);
        assert_eq!(
            stats(&store).await,
            Stats {
                ready: 3,
                unknown: 1,
                ..Stats::default()
            }
        );
        assert!(matches!(
            store.quality_settle(&expired, Outcome::Succeeded).await,
            Err(Error::Conflict)
        ));
        for outcome in [Outcome::Cancelled, Outcome::Unknown] {
            let next = claim(&store).await.unwrap();
            assert_ne!(next.id, expired.id);
            store.quality_mark_dispatched(&next).await.unwrap();
            store.quality_settle(&next, outcome).await.unwrap();
        }
        let unpaid = claim(&store).await.unwrap();
        clock.store(NOW + 200, Ordering::SeqCst);
        let retry = claim(&store).await.unwrap();
        assert_eq!(retry.id, unpaid.id);
        assert!(matches!(
            store.quality_mark_dispatched(&unpaid).await,
            Err(Error::Conflict)
        ));
        store
            .quality_settle(&retry, Outcome::Succeeded)
            .await
            .unwrap();
        assert_eq!(
            store
                .quality_seed(SPACE, PROVIDER, TARGET, &batch, None)
                .await
                .unwrap(),
            0
        );
        assert!(claim(&store).await.is_none());
        assert_eq!(
            stats(&store).await,
            Stats {
                unknown: 3,
                succeeded: 1,
                ..Stats::default()
            }
        );
        schema::check_offline(&store.connection).await.unwrap();
    }
}
