//! Public binding facts and exact current-byte provenance. An offline version
//! pin can seed the publication ledger, so a ledger object alone is insufficient.

mod receipts;

use super::*;
use crate::store::subscriptions;
use std::collections::HashMap;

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
    /// Look up a bounded set of exact members for a first authorization. Hints
    /// never replace live provenance, exclusion or current-file checks.
    pub(crate) async fn sample(
        &self,
        library: &Library,
        store: &ManagementStore,
        provider: &str,
    ) -> Result<Option<Candidate>> {
        let mut hints = self
            .0
            .values()
            .flatten()
            .filter(|r| !r.archive() && identity::providers_equivalent(&r.provider, provider))
            .collect::<Vec<_>>();
        hints.sort_unstable_by_key(|r| (&r.work_key, &r.member_key, &r.blake3));
        for row in hints.into_iter().take(32) {
            let Ok(id) = member_id(provider, &row.work_key, &row.member_key) else {
                continue;
            };
            let entries = library
                .catalog()
                .lookup(Some(ARTIFACT_TYPE.into()), id, String::new(), 2)
                .await
                .map_err(catalog)?;
            let [entry] = entries.entries.as_slice() else {
                continue;
            };
            if let Status::Upgrade(c) =
                classify(library, store, provider, &entry.item.id, self).await?
                && c.work_key == row.work_key
                && c.member_key == row.member_key
                && c.file.hash == row.blake3
            {
                return Ok(Some(*c));
            }
        }
        Ok(None)
    }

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
        || draft.config.execution_node_id != store.node_id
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
    for key in [variant, SOURCE_VARIANT] {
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
    let Some(proof) = receipts::lookup(library, store, member, edge, &file, local).await? else {
        return Ok(Status::Unknown);
    };
    if proof.excluded {
        return Ok(Status::Excluded);
    }
    let ext = edge.properties.get(facts::EXT_PROPERTY);
    let direct = variant == RESIZED_VARIANT
        && quality(edge, QUALITY_KEY) == Some(QUALITY_DIRECT)
        && quality(edge, QUALITY_REVISION_KEY).is_some();
    let legacy = variant == facts::DEFAULT_VARIANT_KEY
        && ext
            .is_none_or(|e| e.get(QUALITY_KEY).is_none() && e.get(QUALITY_REVISION_KEY).is_none());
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
    let ext_revision = quality(edge, QUALITY_REVISION_KEY);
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
