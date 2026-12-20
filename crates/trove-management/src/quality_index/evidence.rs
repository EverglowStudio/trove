//! Public binding facts and exact current-byte provenance. An offline version
//! pin can seed the publication ledger, so a ledger object alone is insufficient.

use super::*;
use crate::store::{binding_projection, entities::binding, subscriptions};
use sea_orm::EntityTrait;
use std::collections::HashMap;
use trove_core::library::catalog::projection::PublicationMetadata;
use weft_ingest::jobs::{JobError, JobRecord, JobStore};

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Origin {
    Direct,
    Archive,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EvidenceRow {
    pub provider: String,
    pub work_key: String,
    pub member_key: String,
    pub blake3: String,
    pub origin: Origin,
    pub source_url: Option<String>,
    pub revision: Option<String>,
}

impl EvidenceRow {
    pub(super) fn archive(&self) -> bool {
        self.origin == Origin::Archive
    }
}

type Key = (String, String, String, String);

#[derive(Debug, Default, Clone)]
pub(crate) struct Evidence(HashMap<Key, Option<EvidenceRow>>);

impl FromIterator<EvidenceRow> for Evidence {
    fn from_iter<T: IntoIterator<Item = EvidenceRow>>(rows: T) -> Self {
        let mut result = Self::default();
        for row in rows {
            let Ok(slug) = identity::canonical_provider_slug(&row.provider) else {
                continue;
            };
            let key = (
                slug,
                row.work_key.clone(),
                row.member_key.clone(),
                row.blake3.clone(),
            );
            result
                .0
                .entry(key)
                .and_modify(|prior| {
                    if row.archive() {
                        *prior = Some(row.clone());
                    } else if prior.as_ref().is_some_and(|old| {
                        !old.archive()
                            && (old.source_url != row.source_url || old.revision != row.revision)
                    }) {
                        // Conflicting direct observations cannot pick a revision by input order.
                        *prior = None;
                    }
                })
                .or_insert(Some(row));
        }
        result
    }
}

impl Evidence {
    pub(super) fn lookup(&self, member: &Member<'_>, hash: &str) -> Option<&EvidenceRow> {
        let slug = identity::canonical_provider_slug(member.provider).ok()?;
        self.0
            .get(&(
                slug,
                member.work.to_owned(),
                member.media.to_owned(),
                hash.to_owned(),
            ))?
            .as_ref()
    }
}

#[derive(Default)]
struct Provenance {
    direct: bool,
    other: bool,
    subscription_id: Option<String>,
    source_url: Option<String>,
    excluded: bool,
}

/// A matching receipt must describe this very projection, not a different
/// member which happens to have the same bytes or an earlier File version.
async fn receipts(
    library: &Library,
    store: &ManagementStore,
    member: &Member<'_>,
    edge: &ItemEdge,
    file: &ItemFile,
) -> Result<Option<Provenance>> {
    let space = library.space();
    let tx = store.begin().await?;
    let result = async {
        let jobs = match JobStore::file_obligations_in_transaction(&tx, &file.hash, store::MAX_PAGE).await {
            Ok(jobs) => jobs,
            Err(JobError::Capacity) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let mut proof = Provenance::default();
        for publication in jobs.publications {
            let object = &publication.object;
            if publication.space != space || object.item_id != edge.child
                || object.file.as_ref() != Some(file)
            {
                continue;
            }
            if !identity::providers_equivalent(&publication.plugin_id, member.provider) {
                proof.other = true;
                continue;
            }
            for target in &jobs.targets {
                if target.space != space
                    || target.plugin_id != publication.plugin_id
                    || !target.target.publication.as_ref().is_some_and(|r| &r.object == object)
                {
                    continue;
                }
                proof.excluded |= target.target.excluded;
                let Ok(metadata) = PublicationMetadata::parse(&target.target.source.public_metadata) else {
                    continue;
                };
                if metadata.member_external_id(member.provider).ok().as_ref() != Some(&member.id)
                    || metadata.variant_key() != edge_variant_key(edge)
                {
                    continue;
                }
                proof.direct = true;
                if let Ok(envelope) = serde_json::from_slice::<Value>(&target.target.source.public_metadata) {
                    proof.source_url = envelope.pointer("/work/source_url").and_then(Value::as_str).map(str::to_owned);
                }
                let command = &target.job.key().command_id;
                let binding = binding::Entity::find_by_id(command.clone()).one(&tx).await?
                    .as_ref().map(binding_projection::decode).transpose()?;
                if let Some(binding) = binding.filter(|b| b.request.incremental.is_some()) {
                    if binding.request.key != *target.job.key()
                        || binding.request.publication_scope != target.publication_scope
                        || binding.request.space != space
                        || binding.request.plugin_id != target.plugin_id
                    {
                        return Ok(None);
                    }
                    proof.subscription_id = Some(binding.source_id);
                } else if matches!(&target.job, JobRecord::Full(job) if job.request.incremental.is_some()) {
                    // Never downgrade an orphaned subscription to an unscoped import.
                    proof.excluded = true;
                }
            }
        }
        Ok(Some(proof))
    }.await;
    store::finish(tx, result).await
}

pub(super) async fn allowed(
    library: &Library,
    store: &ManagementStore,
    member: &Member<'_>,
    id: &str,
) -> Result<bool> {
    let draft = match library.catalog().subscription(id.into()).await {
        Ok(item) => item.subscription,
        Err(e) if e.code == connectrpc::ErrorCode::NotFound => return Ok(false),
        Err(e) => return Err(catalog(e)),
    };
    if !draft.config.enabled
        || !identity::providers_equivalent(&draft.source_provider, member.provider)
    {
        return Ok(false);
    }
    let key = crate::api::SubscriptionKey {
        workspace_id: library.space().workspace_id,
        item_id: id.into(),
        ..Default::default()
    };
    let state = match subscriptions::state_in(&store.connection, &key).await {
        Ok(state) => state,
        Err(Error::NotFound) => return Ok(false),
        Err(e) => return Err(e),
    };
    Ok(state.provider_id == draft.source_provider
        && !subscriptions::runtime_wire(&state)?
            .skip_keys
            .iter()
            .any(|key| key == member.work || key == member.media))
}

pub(super) async fn classify_source(
    library: &Library,
    store: &ManagementStore,
    member: &Member<'_>,
    work: &Item,
    edge: &ItemEdge,
    file: ItemFile,
    local: Option<&EvidenceRow>,
) -> Result<Status> {
    let workspace = library.space().workspace_id;
    let variant = edge_variant_key(edge);
    for key in [variant, "source"] {
        if ManagementStore::recently_deleted_excludes_variant_in_transaction(
            &store.connection,
            &workspace,
            &member.key,
            key,
        )
        .await?
        {
            return Ok(Status::Excluded);
        }
    }
    let Some(proof) = receipts(library, store, member, edge, &file).await? else {
        return Ok(Status::Unknown);
    };
    if proof.other {
        return Ok(Status::Satisfied);
    }
    if proof.excluded {
        return Ok(Status::Excluded);
    }
    let ext = edge.properties.get(facts::EXT_PROPERTY);
    let direct = variant == "resized"
        && quality(edge, "quality") == Some("direct")
        && quality(edge, "quality_revision").is_some();
    let legacy = variant == facts::DEFAULT_VARIANT_KEY
        && ext.is_none_or(|e| e.get("quality").is_none() && e.get("quality_revision").is_none())
        && (proof.direct || local.is_some());
    if !(direct || legacy)
        || !text(&edge.properties, SOURCE_PROPERTY)
            .is_some_and(|p| identity::providers_equivalent(p, member.provider))
    {
        return Ok(Status::Unknown);
    }
    if let Some(id) = &proof.subscription_id
        && !allowed(library, store, member, id).await?
    {
        return Ok(Status::Excluded);
    }
    let ext_revision = quality(edge, "quality_revision");
    let local_revision = local.and_then(|e| e.revision.as_deref());
    let revision = ext_revision.or(local_revision);
    if ext_revision
        .zip(local_revision)
        .is_some_and(|(a, b)| a != b)
        || revision.is_some_and(|r| {
            r.trim().is_empty()
                || r.len() > 4096
                || facts::validate_replay_public_text(r, "quality revision").is_err()
        })
    {
        return Ok(Status::Unknown);
    }
    let Some(url) = text(&work.properties, facts::SOURCE_URL)
        .or(proof.source_url.as_deref())
        .or_else(|| local.and_then(|e| e.source_url.as_deref()))
        .filter(|url| facts::validate_replay_public_url(url, "quality source").is_ok())
    else {
        return Ok(Status::Unlocated);
    };
    Ok(Status::Upgrade(Box::new(Candidate {
        provider: member.provider.to_owned(),
        work_key: member.work.to_owned(),
        member_key: member.media.to_owned(),
        source_url: url.to_owned(),
        revision: revision.map(str::to_owned),
        file_id: edge.child.clone(),
        file,
        subscription_id: proof.subscription_id,
    })))
}
