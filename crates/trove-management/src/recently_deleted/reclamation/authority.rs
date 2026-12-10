use super::*;
use crate::placement::PlacementFileRole;
use std::collections::BTreeSet;
use trove_core::library::catalog::{
    ARTIFACT_FILE_RELATION, identity, projection::PublicationMetadata,
};
use weft_ingest::jobs::{JobError, JobStore, JobTargetFileRole, PublicationObject};
use weft_storage::{
    Store,
    items::{
        ItemContentKind, LocalFileStatus, MAX_ITEM_MUTATIONS,
        publication::{publication_edges_touching, publication_item},
    },
};

pub(super) struct Approval {
    pub members: Vec<Candidate>,
    pub local: Vec<(ItemSpaceKey, String)>,
    pub files: Vec<(ItemSpaceKey, replica::AuthorizedFile)>,
}

pub(super) enum Proof {
    Approve(Approval),
    Retain(RetainedBecause),
}

impl ManagementStore {
    /// Local exclusions apply to both authoritative and replica storage.
    pub(super) async fn node_retains(
        &self,
        tx: &DatabaseTransaction,
        manifest: &Manifest,
    ) -> Result<Option<RetainedBecause>> {
        use RetainedBecause as Keep;
        if self
            .recently_deleted_retains_file_in_transaction(tx, &manifest.hash)
            .await?
        {
            return Ok(Some(Keep::RecoverableMember));
        }
        if weft_mount_catalog::CatalogStore::derived_file_in_use(tx, &manifest.hash).await?
            || self
                .capture_retains_file_in_transaction(tx, &manifest.hash)
                .await?
            || self
                .first_retention_in_transaction(tx, &manifest.hash)
                .await?
                .is_some()
        {
            return Ok(Some(Keep::NodeRetention));
        }
        match weft_writeback::schema_state(tx).await {
            Ok(weft_writeback::SchemaState::Absent) => {}
            Ok(weft_writeback::SchemaState::Present) => {
                match weft_writeback::file_obligation(tx, manifest).await {
                    Ok(None) => {}
                    Ok(Some(_)) => return Ok(Some(Keep::UnfinishedWork)),
                    Err(_) => return Ok(Some(Keep::CoverageUnknown)),
                }
            }
            Err(_) => return Ok(Some(Keep::CoverageUnknown)),
        }
        for role in [PlacementFileRole::Original, PlacementFileRole::Output] {
            match self
                .placement_file_obligations_in_transaction(tx, &manifest.hash, role, BOUND)
                .await
            {
                Ok(values) if values.is_empty() => {}
                Ok(_) => return Ok(Some(Keep::NodeRetention)),
                Err(Error::Capacity) => return Ok(Some(Keep::CoverageUnknown)),
                Err(error) => return Err(error),
            }
        }
        Ok(None)
    }

    /// All obligations are read on the caller's lifecycle-fenced transaction.
    /// Physical release additionally holds the exact CAS gate before begin().
    pub(super) async fn prove_reclamation(
        &self,
        tx: &DatabaseTransaction,
        candidate: &Candidate,
        now: i64,
    ) -> Result<Proof> {
        use RetainedBecause as Keep;
        let manifest = candidate.manifest();
        if candidate.expires_at_ms > now {
            return Ok(Proof::Retain(Keep::RecoverableMember));
        }
        if let Some(reason) = self.node_retains(tx, &manifest).await? {
            return Ok(Proof::Retain(reason));
        }

        let rows = entry::Entity::find()
            .filter(entry::Column::FileHash.eq(&manifest.hash))
            .filter(entry::Column::State.eq(EXPIRED))
            .filter(entry::Column::ExpiresAtMs.lte(now))
            .order_by_asc(entry::Column::TrashId)
            .limit(u64::from(BOUND) + 1)
            .all(tx)
            .await?;
        if rows.len() > BOUND as usize {
            return Ok(Proof::Retain(Keep::CoverageUnknown));
        }
        let members: Vec<_> = rows
            .iter()
            .map(Candidate::from_row)
            .collect::<Result<_>>()?;
        if !members.iter().any(|row| {
            row.trash_id == candidate.trash_id
                && row.deletion_revision == candidate.deletion_revision
        }) || members
            .iter()
            .any(|member| member.file.size != manifest.size)
        {
            return Ok(Proof::Retain(Keep::CoverageUnknown));
        }
        let items =
            match Store::item_file_obligations_in_transaction(tx, &manifest.hash, BOUND).await {
                Ok(items) => items,
                Err(ItemError::Capacity) => return Ok(Proof::Retain(Keep::CoverageUnknown)),
                Err(error) => return Err(item_error(error)),
            };
        // Every known File must still denote the exact version covered by one
        // or more expired bindings. An unrelated tombstone is still a reference.
        let mut authorized = Vec::new();
        let mut transferred_source_keys: BTreeSet<(ItemSpaceKey, String, String)> = BTreeSet::new();
        for reference in &items.items {
            let recognized: Vec<_> = members
                .iter()
                .filter(|member| {
                    member.space == reference.space
                        && member.member.file_id == reference.item.summary.id
                        && reference.item.summary.file.as_ref() == Some(&member.file)
                })
                .collect();
            if recognized.is_empty()
                || !reference.item.summary.alive
                || reference.item.summary.kind != ItemContentKind::File
            {
                return Ok(Proof::Retain(Keep::OtherReference));
            }
            let edges = match publication_edges_touching(
                tx,
                &reference.space,
                &reference.item.summary.id,
                MAX_ITEM_MUTATIONS as u32,
            )
            .await
            {
                Ok(edges) => edges
                    .into_iter()
                    .filter(|edge| !is_derived_index_edge(edge, &reference.item.summary.id))
                    .collect::<Vec<_>>(),
                Err(ItemError::Capacity) => return Ok(Proof::Retain(Keep::CoverageUnknown)),
                Err(error) => return Err(item_error(error)),
            };
            let mut transferred = Vec::new();
            for member in &recognized {
                let bindings =
                    super::super::promotion::transferred_bindings_for_target_in_transaction(
                        tx,
                        &reference.space.workspace_id,
                        &member.member.artifact_id,
                        &member.member.file_id,
                        &member.file,
                    )
                    .await?;
                for binding in bindings {
                    if binding
                        .target_binding_id
                        .as_deref()
                        .is_none_or(|id| id == member.member.binding_id)
                    {
                        if let Some(old_key) = binding.old_source_member_key.as_ref() {
                            transferred_source_keys.insert((
                                reference.space.clone(),
                                member.member.file_id.clone(),
                                old_key.clone(),
                            ));
                        }
                        transferred.push(binding);
                    }
                }
            }
            let mut source_edges = BTreeSet::new();
            let mut source_identities = BTreeSet::new();
            for member in &recognized {
                if let Some(key) = member.source_member_key.as_deref() {
                    source_identities.extend(
                        ManagementStore::source_identities_for_member_in_transaction(
                            tx,
                            &reference.space.workspace_id,
                            key,
                            member.deleted_variant_key.as_deref(),
                        )
                        .await?,
                    );
                }
            }
            for binding in &transferred {
                if let Some(old_key) = binding.old_source_member_key.as_deref() {
                    source_identities.extend(
                        ManagementStore::source_identities_for_member_in_transaction(
                            tx,
                            &reference.space.workspace_id,
                            old_key,
                            Some(&binding.variant_key),
                        )
                        .await?,
                    );
                }
            }
            for key in source_identities {
                match JobStore::managed_source_edges_in_transaction(
                    tx,
                    &reference.space,
                    &reference.item.summary.id,
                    &recognized[0].file,
                    &key,
                    MAX_ITEM_MUTATIONS as u32,
                )
                .await
                {
                    Ok(owned) => source_edges.extend(owned.into_iter().map(|edge| edge.id)),
                    Err(JobError::Capacity) => return Ok(Proof::Retain(Keep::CoverageUnknown)),
                    Err(error) => return Err(error.into()),
                }
            }
            let mut dead_parents = std::collections::BTreeMap::new();
            for edge in &edges {
                let mut known_hidden = !edge.alive
                    && (source_edges.contains(&edge.id)
                        || recognized.iter().any(|member| {
                            edge.child == member.member.file_id
                                && edge.relation == ARTIFACT_FILE_RELATION
                                && edge.parent == member.member.artifact_id
                                && edge.id == member.member.binding_id
                        }));
                if !known_hidden && !edge.visible {
                    // Promoted Files carry retired local shell edges whose parent Artifact
                    // was deleted during promotion. Authorize only exact `trove:representation`
                    // bindings recorded on a durable promotion receipt when the retired parent
                    // is non-alive.
                    let matches_transferred = transferred.iter().any(|binding| {
                        edge.child == binding.file_id
                            && edge.relation == ARTIFACT_FILE_RELATION
                            && edge.parent == binding.old_artifact_id
                            && edge.id == binding.old_binding_id
                    });
                    if matches_transferred {
                        let parent_dead = if let Some(&dead) = dead_parents.get(&edge.parent) {
                            dead
                        } else {
                            let dead = publication_item(tx, &reference.space, &edge.parent)
                                .await
                                .map_err(item_error)?
                                .is_some_and(|item| !item.summary.alive);
                            dead_parents.insert(edge.parent.clone(), dead);
                            dead
                        };
                        known_hidden = !edge.alive || parent_dead;
                    }
                }
                if !known_hidden {
                    return Ok(Proof::Retain(Keep::OtherReference));
                }
            }
            if recognized
                .iter()
                .any(|member| !edges.iter().any(|edge| edge.id == member.member.binding_id))
            {
                return Ok(Proof::Retain(Keep::CoverageUnknown));
            }
            authorized.push((
                reference.space.clone(),
                replica::AuthorizedFile {
                    id: reference.item.summary.id.clone(),
                    file: recognized[0].file.clone(),
                    edges: edges
                        .into_iter()
                        .map(replica::edge_digest)
                        .collect::<Result<_>>()?,
                },
            ));
        }
        if !items.items.iter().any(|reference| {
            reference.space == candidate.space
                && reference.item.summary.id == candidate.member.file_id
                && reference.item.summary.file.as_ref() == Some(&candidate.file)
        }) {
            return Ok(Proof::Retain(Keep::CoverageUnknown));
        }

        let mut local = Vec::new();
        for reference in items.local {
            if reference.local.selected {
                return Ok(Proof::Retain(Keep::Selected));
            }
            if matches!(
                reference.local.status,
                LocalFileStatus::Downloading | LocalFileStatus::Failed
            ) {
                return Ok(Proof::Retain(Keep::UnfinishedWork));
            }
            if !items.items.iter().any(|item| {
                item.space == reference.space && item.item.summary.id == reference.local.item_id
            }) {
                return Ok(Proof::Retain(Keep::OtherReference));
            }
            if reference.local.status != LocalFileStatus::Missing {
                local.push((reference.space, reference.local.item_id));
            }
        }

        let jobs = match JobStore::file_obligations_in_transaction(tx, &manifest.hash, BOUND).await
        {
            Ok(jobs) => jobs,
            Err(JobError::Capacity) => return Ok(Proof::Retain(Keep::CoverageUnknown)),
            Err(error) => return Err(error.into()),
        };
        if !jobs.unresolved_jobs.is_empty() {
            return Ok(Proof::Retain(Keep::UnfinishedWork));
        }
        let mut history: Vec<(&ItemSpaceKey, &PublicationObject)> = Vec::new();
        for target in &jobs.targets {
            if target.role != JobTargetFileRole::CompletedSource {
                return Ok(Proof::Retain(Keep::UnfinishedWork));
            }
            let Some(publication) = target.target.publication.as_ref() else {
                return Ok(Proof::Retain(Keep::CoverageUnknown));
            };
            let object = &publication.object;
            if object.file.is_none() {
                return Ok(Proof::Retain(Keep::CoverageUnknown));
            }
            let source = &target.target.source;
            let delegated_owner = delegated_owner_for_job(tx, &target.job.key().command_id).await?;
            let key = match (delegated_owner.as_ref(), object.file.as_ref()) {
                (Some(owner), Some(file)) => {
                    crate::runtime::scheduler::publications::resolve_target_publication(
                        &target.plugin_id,
                        Some(owner),
                        source,
                        file,
                        None,
                    )
                    .ok()
                    .and_then(|(provider, public)| {
                        let scope = public
                            .effective_account_scope(
                                provider,
                                &trove_core::library::catalog::identity::AccountScope::Shared,
                            )
                            .ok()?;
                        public
                            .member_external_id_scoped(provider, &scope)
                            .and_then(|id| id.key())
                            .ok()
                    })
                }
                _ => {
                    let parsed = PublicationMetadata::target_member_external_id(
                        &target.plugin_id,
                        &source.id,
                        &source.public_metadata,
                    )
                    .and_then(|id| id.map(|id| id.key()).transpose())
                    .ok()
                    .flatten();
                    if parsed.is_some() {
                        parsed
                    } else if identity::is_local_provider(&target.plugin_id)
                        && crate::runtime::scheduler::publications::parse_local_public_metadata(
                            &source.public_metadata,
                        )
                        .is_ok()
                        && let Ok(slot_key) =
                            crate::runtime::scheduler::publications::local_member_slot_key(
                                &source.id,
                            )
                    {
                        crate::store::records::read_local_member_metadata_in(
                            tx,
                            &target.space.workspace_id,
                            &target.plugin_id,
                            &slot_key,
                        )
                        .await?
                        .and_then(|persisted| {
                            persisted
                                .metadata
                                .local_member
                                .external_id()
                                .and_then(|id| id.key())
                                .ok()
                        })
                    } else {
                        None
                    }
                }
            }
            .filter(|member_key| identity::is_member_external_id_key(member_key));
            if target.target_node != self.node_id
                || !target.target.sealed
                || !target.target.projected
                || target.target.item_id.as_deref() != Some(object.item_id.as_str())
                || !members.iter().any(|member| {
                    member.space == target.space
                        && member.member.file_id == object.item_id
                        && object.file.as_ref() == Some(&member.file)
                        && key.as_ref().is_some_and(|key| {
                            member.source_member_key.as_ref() == Some(key)
                                || transferred_source_keys.contains(&(
                                    target.space.clone(),
                                    object.item_id.clone(),
                                    key.clone(),
                                ))
                        })
                })
            {
                return Ok(Proof::Retain(Keep::OtherReference));
            }
            history.push((&target.space, object));
        }
        for row in &jobs.publications {
            if row.target_node != self.node_id {
                return Ok(Proof::Retain(Keep::OtherReference));
            }
            if history
                .iter()
                .any(|(space, old)| **space == row.space && **old == row.object)
            {
                continue;
            }
            // Job compaction can leave the unique exact File in the publication
            // ledger. The already verified Catalog binding then anchors ownership.
            let sole_ledger = jobs
                .publications
                .iter()
                .filter(|other| {
                    other.space == row.space && other.object.item_id == row.object.item_id
                })
                .count()
                == 1;
            let older_target_absent = !history
                .iter()
                .any(|(space, old)| **space == row.space && old.item_id == row.object.item_id);
            let owned = row.object.reference.namespace == "trove"
                && members.iter().any(|member| {
                    member.space == row.space
                        && member.member.file_id == row.object.item_id
                        && member.source_member_key.is_some()
                        && row.object.file.as_ref() == Some(&member.file)
                });
            if !(sole_ledger && older_target_absent && owned) {
                return Ok(Proof::Retain(Keep::OtherReference));
            }
        }
        Ok(Proof::Approve(Approval {
            members,
            local,
            files: authorized,
        }))
    }
}

async fn delegated_owner_for_job(
    tx: &DatabaseTransaction,
    command_id: &str,
) -> Result<Option<crate::external::DelegatedPublicationOwner>> {
    let Some(row) = crate::external::entities::command::Entity::find_by_id(command_id.to_owned())
        .one(tx)
        .await?
    else {
        return Ok(None);
    };
    let Some(bytes) = row.publication.as_deref() else {
        return Ok(None);
    };
    let plan: crate::external::OperationPublication = crate::external::codec::decode(bytes)?;
    Ok(plan.owner)
}
