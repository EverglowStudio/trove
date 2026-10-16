use super::{entities::*, *};
use crate::api::{Source, record::Value};
use uuid::Uuid;

impl ManagementStore {
    /// Accepting a command freezes its exact request before the first ScanStep.
    pub(crate) async fn begin_scan(
        &self,
        request: &PrepareScan,
        descriptor: &Descriptor,
        owner: &str,
    ) -> Result<Scan> {
        validate_request(request, descriptor)?;
        let command_id = request.command_id.to_string();
        let request_digest = digest(request)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if let Some(old) = run::Entity::find_by_id(&command_id).one(&tx).await? {
                if old.request_digest != request_digest {
                    return Err(Error::Conflict);
                }
                if old.state == "observing" && old.owner.as_deref() != Some(owner) {
                    return Err(Error::Conflict);
                }
                return snapshot(&old);
            }
            if run::Entity::find()
                .filter(run::Column::Details.ne("archived"))
                .count(&tx)
                .await?
                >= MAX_FULL_SCANS
            {
                return Err(Error::Capacity);
            }
            let (_, credentials) = guard_binding(self, &tx, &request.execution).await?;
            let identity = ScopeIdentity::from_execution(&request.execution);
            let identity_bytes = encode(&identity)?;
            let publication = publication_scope(&request.execution)?;
            ensure_scope(
                &tx,
                &request.scope_id.to_string(),
                &identity,
                &identity_bytes,
                &publication,
            )
            .await?;
            for pin in &request.heads {
                let scope_id = pin.scope_id.to_string();
                ensure_scope(&tx, &scope_id, &identity, &identity_bytes, &publication).await?;
                if head::Entity::find_by_id(&scope_id)
                    .one(&tx)
                    .await?
                    .is_none()
                {
                    if pin.old_revision != 0 {
                        return Err(Error::Conflict);
                    }
                    head::Entity::insert(head::ActiveModel {
                        scope_id: Set(scope_id.clone()),
                        revision: Set(0),
                        state_set_id: Set(None),
                        header: Set(None),
                        scan_id: Set(None),
                    })
                    .exec_without_returning(&tx)
                    .await?;
                }
                let old = head::Entity::find_by_id(&scope_id)
                    .one(&tx)
                    .await?
                    .ok_or(Error::Schema)?;
                if old.revision != number(pin.old_revision)? {
                    return Err(Error::Conflict);
                }
                let candidate = Uuid::new_v4().to_string();
                state_set::Entity::insert(state_set::ActiveModel {
                    id: Set(candidate.clone()),
                    scope_id: Set(scope_id.clone()),
                    scan_id: Set(command_id.clone()),
                    entries: Set(0),
                    sealed: Set(false),
                    digest: Set(String::new()),
                    fold: Set(encode(&CandidateDigest::new(pin.slot)?)?),
                })
                .exec_without_returning(&tx)
                .await?;
                run_head::Entity::insert(run_head::ActiveModel {
                    scan_id: Set(command_id.clone()),
                    slot: Set(i32::from(pin.slot)),
                    scope_id: Set(scope_id),
                    old_revision: Set(old.revision),
                    old_state_set_id: Set(old.state_set_id),
                    candidate_set_id: Set(candidate),
                    candidate_header: Set(None),
                    prepared: Set(false),
                    committed_revision: Set(None),
                })
                .exec_without_returning(&tx)
                .await?;
            }
            let binding = &request.execution.binding;
            let row = run::ActiveModel {
                command_id: Set(command_id),
                request_digest: Set(request_digest),
                scope_id: Set(request.scope_id.to_string()),
                node_id: Set(self.node_id.clone()),
                state: Set("observing".into()),
                details: Set("full".into()),
                revision: Set(1),
                owner: Set(Some(owner.to_owned())),
                cancel_requested: Set(false),
                publication_started: Set(false),
                source_revision: Set(number(binding.source.revision)?),
                account_revision: Set(number(binding.account.revision)?),
                credential_revision: Set(number(credentials.credential_revision)?),
                credential_digest: Set(blake3::hash(&credentials.payload).to_hex().to_string()),
                association_revision: Set(binding
                    .association
                    .as_ref()
                    .map(|v| number(v.revision))
                    .transpose()?),
                subscription_id: Set(binding.subscription.as_ref().map(|v| v.id.to_string())),
                subscription_revision: Set(binding
                    .subscription
                    .as_ref()
                    .map(|v| number(v.revision))
                    .transpose()?),
                step: Set(0),
                previous_digest: Set(hex(&Digest::default())),
                continuation: Set(None),
                pending_read: Set(None),
                pending_read_digest: Set(None),
                pages: Set(0),
                page_parts: Set(0),
                candidate_entries: Set(0),
                records: Set(0),
                outcomes: Set(0),
                request: Set(encode(request)?),
                binding: Set(encode(&request.execution)?),
                result: Set(None),
                descriptor: Set(encode(descriptor)?),
                prepared_seal: Set(None),
                prepared_digest: Set(None),
            }
            .insert(&tx)
            .await?;
            snapshot(&row)
        }
        .await;
        store::finish(tx, result).await
    }

    pub async fn scan(&self, command_id: Uuid) -> Result<Scan> {
        snapshot(&load_run(&self.connection, &command_id.to_string()).await?)
    }

    /// SELECT-only lookup of an original intent. Current source/credential
    /// revisions do not fence historical reads; no binding guard is called.
    pub async fn scan_publication(
        &self,
        command_id: Uuid,
        record_ordinal: u64,
    ) -> Result<ScanPublication> {
        use weft_storage::jobs::{JobError, JobRecord, JobStore, SubmitJob};
        let db = &self.connection;
        let run = load_run(db, &command_id.to_string()).await?;
        let scan = snapshot(&run)?;
        if scan.details != ScanDetails::Full {
            return Err(Error::Invalid("scan details are archiving or archived"));
        }
        let ordinal = i64::try_from(record_ordinal).map_err(|_| Error::NotFound)?;
        let row = record::Entity::find_by_id((run.command_id.clone(), ordinal))
            .one(db)
            .await?
            .ok_or(Error::NotFound)?;
        let mut result = ScanPublication {
            scan,
            record_ordinal,
            request: None,
            request_digest: None,
            submission_recorded: row.job_submitted,
            job: None,
            targets: None,
        };
        let Some(bytes) = &row.job_request else {
            if row.decision_kind.as_deref() == Some("publish")
                || row.job_command_id.is_some()
                || row.job_request_digest.is_some()
                || row.job_submitted
            {
                return Err(Error::Schema);
            }
            return Ok(result);
        };
        let request: SubmitJob = decode(bytes)?;
        let request_digest = request.digest().map_err(|_| Error::Schema)?;
        let command: PrepareScan = decode(&run.request)?;
        if row.decision_kind.as_deref() != Some("publish")
            || row.job_command_id.as_deref() != Some(request.key.command_id.as_str())
            || row.job_request_digest.as_deref() != Some(request_digest.as_str())
            || request.key.namespace != "trove"
            || request.target_node != run.node_id
            || request.publication_scope != publication_scope(&command.execution)?
            || request.plugin_id != command.execution.binding.provider.provider_id
            || request.artifact != command.execution.binding.provider.artifact
            || request.space.app_id != "trove"
            || request.space.workspace_id != command.execution.binding.workspace_id
        {
            return Err(Error::Schema);
        }
        result.job = match JobStore::query_connection(db, &request.key).await {
            Ok(job) => {
                if job.key() != &request.key
                    || job.request_digest() != request_digest
                    || matches!(&job, JobRecord::Full(full) if full.request != request)
                {
                    return Err(Error::Schema);
                }
                Some(job)
            }
            Err(JobError::NotFound) if !row.job_submitted => {
                // Absence is valid only before any original acceptance/proof.
                // Select keys only; no proof bodies or current objects are read.
                let outcome = outcome::Entity::find_by_id((run.command_id.clone(), ordinal))
                    .select_only()
                    .column(outcome::Column::Ordinal)
                    .into_tuple::<i64>()
                    .one(db)
                    .await?;
                let proof = target_proof::Entity::find()
                    .filter(target_proof::Column::ScanId.eq(&run.command_id))
                    .filter(target_proof::Column::Ordinal.eq(ordinal))
                    .select_only()
                    .column(target_proof::Column::TargetKey)
                    .into_tuple::<String>()
                    .one(db)
                    .await?;
                if outcome.is_some() || proof.is_some() {
                    return Err(Error::Schema);
                }
                None
            }
            Err(JobError::NotFound) => return Err(Error::Schema),
            Err(error) => return Err(error.into()),
        };
        result.request = Some(request);
        result.request_digest = Some(request_digest);
        Ok(result)
    }

    pub async fn scans(
        &self,
        scope_id: Uuid,
        after: Option<Uuid>,
        limit: u16,
    ) -> Result<Vec<Scan>> {
        let rows = run::Entity::find()
            .filter(run::Column::ScopeId.eq(scope_id.to_string()))
            .filter(run::Column::CommandId.gt(after.map(|v| v.to_string()).unwrap_or_default()))
            .order_by_asc(run::Column::CommandId)
            .limit(page_limit(limit)?)
            .all(&self.connection)
            .await?;
        bounded_rows(rows.iter().map(snapshot).collect::<Result<_>>()?)
    }

    pub async fn checkpoint(&self, scope_id: Uuid) -> Result<Checkpoint> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = head::Entity::find_by_id(scope_id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let entries = match row.state_set_id {
                Some(id) => {
                    state_set::Entity::find_by_id(id)
                        .one(&tx)
                        .await?
                        .ok_or(Error::Schema)?
                        .entries
                }
                None => 0,
            };
            Ok(Checkpoint {
                scope_id,
                revision: row.revision as u64,
                header: row.header.as_deref().map(decode).transpose()?,
                entry_count: entries as u64,
            })
        }
        .await;
        store::finish(tx, result).await
    }

    pub async fn source_objects(
        &self,
        source_id: Uuid,
        publication_scope: &str,
        after: &str,
        limit: u16,
    ) -> Result<Vec<SourceObject>> {
        let rows = object::Entity::find()
            .filter(object::Column::SourceId.eq(source_id.to_string()))
            .filter(object::Column::PublicationScope.eq(publication_scope))
            .filter(object::Column::Key.gt(after))
            .order_by_asc(object::Column::Key)
            .limit(page_limit(limit)?)
            .all(&self.connection)
            .await?;
        let objects = rows
            .into_iter()
            .map(|r| {
                Ok(SourceObject {
                    target_key: r.key,
                    publication_scope: r.publication_scope,
                    canonical_id: r.canonical_id,
                    source_id,
                    item_id: r.item_id,
                    object_revision: r.object_revision.map(|v| v as u64),
                    source_version: r.source_version,
                    publication_ref: r.publication_ref.as_deref().map(decode).transpose()?,
                })
            })
            .collect::<Result<_>>()?;
        bounded_rows(objects)
    }

    /// No automatic scan resumption occurs when opening a database.
    pub(crate) async fn release_scan(&self, id: &str, owner: &str, cancelled: bool) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = load_run(&tx, id).await?;
            if row.owner.as_deref() != Some(owner)
                && !(cancelled && row.owner.is_none() && row.state == "prepared")
            {
                return Ok(());
            }
            let mut active = row.clone().into_active_model();
            active.owner = Set(None);
            active.revision = Set(row.revision.checked_add(1).ok_or(Error::Capacity)?);
            active.state = Set(match row.state.as_str() {
                "observing" => {
                    if cancelled {
                        "cancelled"
                    } else {
                        "interrupted"
                    }
                }
                "publishing" | "prepared" => {
                    if cancelled {
                        "cancelled"
                    } else {
                        "prepared"
                    }
                }
                state => state,
            }
            .into());
            active.cancel_requested = Set(row.cancel_requested || cancelled);
            active.update(&tx).await?;
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }
}

pub(crate) async fn guard_binding(
    store: &ManagementStore,
    tx: &DatabaseTransaction,
    execution: &protocol::Execution,
) -> Result<(Source, crate::store::CredentialSnapshot)> {
    let b = &execution.binding;
    if b.node_id != store.node_id {
        return Err(Error::Conflict);
    }
    let value = store::read(tx, "source", &b.source.id.to_string()).await?;
    if value.revision != b.source.revision {
        return Err(Error::Conflict);
    }
    let Some(Value::Source(source)) = value.value else {
        return Err(Error::Schema);
    };
    if !source.enabled {
        return Err(Error::Disabled);
    }
    if source.execution_node_id != store.node_id
        || source.provider != b.provider.provider_id
        || source.workspace_id != b.workspace_id
        || source.remote_id.as_bytes() != execution.source.bytes
    {
        return Err(Error::Conflict);
    }
    let credentials = store
        .credential_snapshot_in(tx, &b.account.id.to_string(), &b.provider.provider_id)
        .await?;
    if credentials.account_revision != b.account.revision
        || credentials.credential_revision != b.credential_revision
    {
        return Err(Error::Conflict);
    }
    let account = store::read(tx, "account", &b.account.id.to_string()).await?;
    let Some(Value::Account(account)) = account.value else {
        return Err(Error::Schema);
    };
    if b.remote_account
        .as_ref()
        .is_some_and(|remote| remote.reference.key != account.remote_id)
    {
        return Err(Error::Conflict);
    }
    match (&b.association, &b.subscription) {
        (Some(association), Some(subscription)) => {
            let a = store::read(tx, "association", &association.id.to_string()).await?;
            let s = store::read(tx, "subscription", &subscription.id.to_string()).await?;
            if a.revision != association.revision || s.revision != subscription.revision {
                return Err(Error::Conflict);
            }
            let (Some(Value::Association(a)), Some(Value::Subscription(s))) = (a.value, s.value)
            else {
                return Err(Error::Schema);
            };
            if !a.enabled || !s.enabled {
                return Err(Error::Disabled);
            }
            if a.source_id != source.id
                || a.subscription_id != s.id
                || s.workspace_id != source.workspace_id
            {
                return Err(Error::Conflict);
            }
        }
        (None, None) => {}
        _ => {
            return Err(Error::Invalid(
                "association and subscription must be paired",
            ));
        }
    }
    Ok((*source, credentials))
}

pub(crate) async fn load_run(db: &impl ConnectionTrait, id: &str) -> Result<run::Model> {
    run::Entity::find_by_id(id)
        .one(db)
        .await?
        .ok_or(Error::NotFound)
}
pub(crate) async fn run_heads(db: &impl ConnectionTrait, id: &str) -> Result<Vec<run_head::Model>> {
    Ok(run_head::Entity::find()
        .filter(run_head::Column::ScanId.eq(id))
        .order_by_asc(run_head::Column::Slot)
        .limit(MAX_PAGE_ROWS as u64 + 1)
        .all(db)
        .await?)
}
pub(crate) async fn guard_heads(
    db: &impl ConnectionTrait,
    id: &str,
) -> Result<Vec<run_head::Model>> {
    let rows = run_heads(db, id).await?;
    if rows.len() > MAX_PAGE_ROWS {
        return Err(Error::Schema);
    }
    for row in &rows {
        let head = head::Entity::find_by_id(&row.scope_id)
            .one(db)
            .await?
            .ok_or(Error::Schema)?;
        if head.revision != row.old_revision || head.state_set_id != row.old_state_set_id {
            return Err(Error::Conflict);
        }
    }
    Ok(rows)
}
pub(crate) fn snapshot(row: &run::Model) -> Result<Scan> {
    if row.revision <= 0
        || row.step < 0
        || row.records < 0
        || row.pages < 0
        || row.outcomes < 0
        || row.page_parts < 0
        || row.candidate_entries < 0
    {
        return Err(Error::Schema);
    }
    Ok(Scan {
        command_id: Uuid::parse_str(&row.command_id).map_err(|_| Error::Schema)?,
        request_digest: row.request_digest.clone(),
        state: ScanState::parse(&row.state)?,
        details: ScanDetails::parse(&row.details)?,
        revision: row.revision as u64,
        step: row.step as u64,
        pages: row.pages as u64,
        records: row.records as u64,
        outcomes: row.outcomes as u64,
        cancel_requested: row.cancel_requested,
        committed_heads: row
            .result
            .as_deref()
            .map(decode)
            .transpose()?
            .unwrap_or_default(),
    })
}
pub(super) fn validate_request(request: &PrepareScan, descriptor: &Descriptor) -> Result<()> {
    if request.scope_id.is_nil()
        || request.command_id.is_nil()
        || request.heads.len() > MAX_PAGE_ROWS
        || request.max_file_bytes == 0
        || request.max_file_bytes > i64::MAX as u64
        || request.execution.binding.capability != Capability::Scan
    {
        return Err(Error::Invalid("scan scope or budget"));
    }
    let mut slots = std::collections::BTreeSet::new();
    let mut scopes = std::collections::BTreeSet::new();
    for h in &request.heads {
        number(h.old_revision)?;
        if !slots.insert(h.slot) || !scopes.insert(h.scope_id) {
            return Err(Error::Invalid("duplicate checkpoint head"));
        }
    }
    state_part(&request.execution.source)?;
    state_part(&request.execution.selection)?;
    let scope = binding_digest(&request.execution.binding)?;
    request.execution.source.validate(scope)?;
    request.execution.selection.validate(scope)?;
    if request.execution.selection.digest != request.execution.binding.selection_digest {
        return Err(Error::Conflict);
    }
    protocol::validate_execution(&request.execution, Capability::Scan, descriptor)?;
    protocol::validate_request(
        &Request::ScanStep(ScanStepRequest {
            execution: request.execution.clone(),
            run: RunPin {
                run_id: request.command_id,
                binding_digest: binding_digest(&request.execution.binding)?,
                heads: request.heads.clone(),
            },
            step: 0,
            previous_digest: Digest::default(),
            continuation: None,
            evidence: None,
            run_input: request.run_input.clone(),
        }),
        descriptor,
    )?;
    encode(request)?;
    Ok(())
}

async fn ensure_scope(
    tx: &DatabaseTransaction,
    id: &str,
    identity: &ScopeIdentity,
    bytes: &[u8],
    publication: &str,
) -> Result<()> {
    if let Some(old) = scope::Entity::find_by_id(id).one(tx).await? {
        if old.binding != bytes {
            return Err(Error::Conflict);
        }
    } else {
        scope::Entity::insert(scope::ActiveModel {
            id: Set(id.into()),
            publication_scope: Set(publication.into()),
            workspace_id: Set(identity.workspace_id.clone()),
            provider: Set(identity.provider.provider_id.clone()),
            source_id: Set(identity.source_id.to_string()),
            account_id: Set(identity.account_id.to_string()),
            association_id: Set(identity.association_id.map(|v| v.to_string())),
            artifact: Set(identity.provider.artifact.clone()),
            identity_format: Set(format_key(&identity.identity_format)?),
            state_format: Set(format_key(&identity.state_format)?),
            selection_digest: Set(hex(&identity.selection_digest)),
            binding: Set(bytes.to_vec()),
        })
        .exec_without_returning(tx)
        .await?;
    }
    Ok(())
}
