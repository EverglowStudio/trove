//! Management owns the logical projection. Weft owns the publication and job
//! receipts. Neither an offline version pin nor a pre-download reservation is
//! evidence of direct acquisition by itself.

use super::*;
use crate::{
    recently_deleted::schema::{file_owner, publication_owner},
    store::{
        entities::{binding, record, subscription_run, subscription_runtime},
        jobs::publication_scope,
    },
};
use sea_orm::{ColumnTrait, Condition, EntityTrait, QueryFilter, QueryOrder, QuerySelect};
use trove_core::library::{ItemSpaceKey, catalog::projection::PublicationMetadata};
use weft_ingest::jobs::{JobError, JobRecord, JobStore, PublicationObject, PublicationRef};

#[derive(Default)]
pub(super) struct Provenance {
    pub(super) subscription_id: Option<String>,
    pub(super) source_url: Option<String>,
    pub(super) excluded: bool,
}

pub(super) async fn lookup(
    library: &Library,
    store: &ManagementStore,
    member: &Member<'_>,
    edge: &ItemEdge,
    file: &ItemFile,
    local: Option<&EvidenceRow>,
) -> Result<Option<Provenance>> {
    let space = library.space();
    let owner = file_owner::Entity::find_by_id((space.workspace_id.clone(), edge.child.clone()))
        .one(&store.connection)
        .await?;
    let variant = edge_variant_key(edge);
    let Some(owner) = owner else {
        // Only explicit, byte-bound reconciliation can authorize an unmanaged
        // historical file. A resized marker cannot establish its scope.
        if variant == facts::DEFAULT_VARIANT_KEY
            && local.is_some()
            && publication_owner::Entity::find()
                .filter(publication_owner::Column::Workspace.eq(&space.workspace_id))
                .filter(publication_owner::Column::MemberKey.eq(&member.key))
                .filter(publication_owner::Column::VariantKey.eq(variant))
                .one(&store.connection)
                .await?
                .is_none()
        {
            return Ok(Some(Provenance::default()));
        }
        return Ok(None);
    };
    if owner.member_key != member.key
        || owner.variant_key != variant
        || owner.work_key
            != external(member.provider, member.work)?
                .key()
                .map_err(catalog)?
        || !identity::providers_equivalent(&owner.source_provider, member.provider)
    {
        return Ok(None);
    }
    let Some((object, provider)) = current_publication(store, &owner, file).await? else {
        return Ok(None);
    };
    let Some((source, subscription)) = scope_owner(
        store,
        &space.workspace_id,
        &provider,
        &object.reference.publication_scope,
    )
    .await?
    else {
        return Ok(None);
    };
    bound_receipt(store, &space, &owner, &object, &source, subscription).await
}

/// A member may have been attempted in many independent scopes. Follow only
/// its reserved slots and require the current File UUID and complete version.
async fn current_publication(
    store: &ManagementStore,
    owner: &file_owner::Model,
    file: &ItemFile,
) -> Result<Option<(PublicationObject, String)>> {
    use publication_owner::Column as C;
    let jobs = store.publication_jobs.as_ref().ok_or(Error::Closed)?;
    let mut scope = String::new();
    let mut target = String::new();
    let mut found = None;
    loop {
        let rows = publication_owner::Entity::find()
            .filter(C::Workspace.eq(&owner.workspace))
            .filter(C::MemberKey.eq(&owner.member_key))
            .filter(C::VariantKey.eq(&owner.variant_key))
            .filter(C::WorkKey.eq(&owner.work_key))
            .filter(C::Namespace.eq("trove"))
            .filter(
                Condition::any().add(C::PublicationScope.gt(&scope)).add(
                    Condition::all()
                        .add(C::PublicationScope.eq(&scope))
                        .add(C::TargetKey.gt(&target)),
                ),
            )
            .order_by_asc(C::PublicationScope)
            .order_by_asc(C::TargetKey)
            .limit(u64::from(store::MAX_PAGE))
            .all(&store.connection)
            .await?;
        let more = rows.len() == store::MAX_PAGE as usize;
        for row in rows {
            scope.clone_from(&row.publication_scope);
            target.clone_from(&row.target_key);
            let reference = PublicationRef {
                namespace: row.namespace,
                publication_scope: row.publication_scope,
                target_key: row.target_key,
            };
            let Some(object) = jobs.publication_object(&reference).await? else {
                continue;
            };
            if object.item_id != owner.file_item_id {
                continue;
            }
            if found.is_some()
                || object.reference != reference
                || object.kind != ItemContentKind::File
                || object.file.as_ref() != Some(file)
                || !identity::providers_equivalent(&row.source_provider, &owner.source_provider)
            {
                return Ok(None);
            }
            found = Some((object, row.source_provider));
        }
        if !more {
            return Ok(found);
        }
    }
}

/// Scope IDs are opaque digests. Recompute them from the provider's local
/// subscription and one-time source IDs before reading any command payloads.
async fn scope_owner(
    store: &ManagementStore,
    workspace: &str,
    provider: &str,
    scope: &str,
) -> Result<Option<(String, bool)>> {
    use record::Column as R;
    use subscription_runtime::Column as S;
    for subscription in [true, false] {
        let mut after = String::new();
        loop {
            let ids = if subscription {
                subscription_runtime::Entity::find()
                    .select_only()
                    .column(S::SubscriptionItemId)
                    .filter(S::WorkspaceId.eq(workspace))
                    .filter(S::ProviderId.eq(provider))
                    .filter(S::SubscriptionItemId.gt(&after))
                    .order_by_asc(S::SubscriptionItemId)
                    .limit(u64::from(store::MAX_PAGE))
                    .into_tuple::<String>()
                    .all(&store.connection)
                    .await?
            } else {
                record::Entity::find()
                    .select_only()
                    .column(R::Id)
                    .filter(R::Kind.eq("source"))
                    .filter(R::Workspace.eq(workspace))
                    .filter(R::Provider.eq(provider))
                    .filter(R::Id.gt(&after))
                    .order_by_asc(R::Id)
                    .limit(u64::from(store::MAX_PAGE))
                    .into_tuple::<String>()
                    .all(&store.connection)
                    .await?
            };
            let more = ids.len() == store::MAX_PAGE as usize;
            for id in ids {
                if publication_scope(&id, provider, workspace, &store.node_id)? == scope {
                    return Ok(Some((id, subscription)));
                }
                after = id;
            }
            if !more {
                break;
            }
        }
    }
    Ok(None)
}

async fn bound_receipt(
    store: &ManagementStore,
    space: &ItemSpaceKey,
    owner: &file_owner::Model,
    object: &PublicationObject,
    source: &str,
    subscription: bool,
) -> Result<Option<Provenance>> {
    use binding::Column as C;
    let mut before = None::<String>;
    loop {
        // Bindings can contain a full discovery request. Page IDs only and
        // decode the individual commands needed to establish this scope.
        let mut query = binding::Entity::find()
            .select_only()
            .column(C::CommandId)
            .filter(C::SourceId.eq(source));
        if let Some(cursor) = &before {
            query = query.filter(C::CommandId.lt(cursor));
        }
        let ids = query
            .order_by_desc(C::CommandId)
            .limit(u64::from(store::MAX_PAGE))
            .into_tuple::<String>()
            .all(&store.connection)
            .await?;
        let more = ids.len() == store::MAX_PAGE as usize;
        before = ids.last().cloned();
        for command in ids {
            let binding = match store.binding(&command).await {
                Ok(binding) => binding,
                Err(Error::NotFound | Error::Conflict) => continue,
                Err(e) => return Err(e),
            };
            let request = &binding.request;
            if binding.source_id != source
                || request.publication_scope != object.reference.publication_scope
                || request.key.namespace != object.reference.namespace
                || request.space != *space
                || request.target_node != store.node_id
                || !identity::providers_equivalent(&request.plugin_id, &owner.source_provider)
                || request.incremental.is_some() != subscription
            {
                continue;
            }
            if subscription {
                let run = subscription_run::Entity::find_by_id(&command)
                    .one(&store.connection)
                    .await?;
                if !run.is_some_and(|run| {
                    run.subscription_item_id == source
                        && run.execution_node_id == request.target_node
                        && run.dry_request.is_none()
                }) {
                    continue;
                }
            }
            let job = match JobStore::query_connection(&store.connection, &request.key).await {
                Ok(job) => job,
                Err(JobError::NotFound) => continue,
                Err(e) => return Err(e.into()),
            };
            if job.key() != &request.key || job.request_digest() != request.digest()? {
                return Ok(None);
            }
            let mut proof = Provenance {
                subscription_id: subscription.then(|| source.to_owned()),
                ..Default::default()
            };
            let key = &object.reference.target_key;
            match job {
                JobRecord::Full(_) => {
                    let target =
                        match JobStore::target_connection(&store.connection, &request.key, key)
                            .await
                        {
                            Ok(target) => target,
                            Err(JobError::NotFound) => continue,
                            Err(e) => return Err(e.into()),
                        };
                    if !target.publication.is_some_and(|r| r.object == *object) {
                        continue;
                    }
                    proof.excluded = target.excluded;
                    let bytes = &target.source.public_metadata;
                    let Ok(public) = PublicationMetadata::parse(bytes) else {
                        return Ok(None);
                    };
                    let member = public
                        .member_external_id(&request.plugin_id)
                        .and_then(|id| id.key());
                    if member.ok().as_deref() != Some(owner.member_key.as_str())
                        || public.variant_key() != owner.variant_key
                    {
                        return Ok(None);
                    }
                    if let Ok(envelope) = serde_json::from_slice::<Value>(bytes) {
                        proof.source_url = envelope
                            .pointer("/work/source_url")
                            .and_then(Value::as_str)
                            .map(str::to_owned);
                    }
                }
                // Compaction keeps the root receipt only. Child identity comes
                // from both durable owners and the exact current ledger object.
                JobRecord::Compacting(receipt) | JobRecord::Compacted(receipt) => {
                    if receipt.published_files == 0
                        || receipt.root.namespace != object.reference.namespace
                        || receipt.root.publication_scope != object.reference.publication_scope
                        || if receipt.root.target_key == *key {
                            receipt.root_item_id != object.item_id
                                || receipt.root_object_revision != object.revision
                        } else {
                            receipt.targets <= 1
                        }
                    {
                        continue;
                    }
                }
                JobRecord::CompactingUnsuccessful(receipt)
                | JobRecord::CompactedUnsuccessful(receipt) => {
                    if receipt.published_files == 0
                        || (receipt.targets <= 1 && receipt.root_target.as_ref() != Some(key))
                    {
                        continue;
                    }
                }
            }
            return Ok(Some(proof));
        }
        if !more {
            return Ok(None);
        }
    }
}
