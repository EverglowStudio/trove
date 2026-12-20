//! Only validated public metadata crosses the durable download / publication boundary.
use super::*;
use crate::recently_deleted::ownership::LogicalFileOwner;
use serde_json::Value;
use trove_core::library::{
    ItemContentKind, ItemMutation,
    catalog::{
        FILE_TYPE,
        identity::{self, AccountScope},
        projection::{
            PublicationMetadata, PublishedFile, QUALITY_KEY, QUALITY_REVISION_KEY, QUALITY_VERIFIED,
        },
    },
};
use weft_core::items::{LocalFileState, LocalFileStatus};

pub(super) fn proof<'a>(
    candidate: &Candidate,
    metadata: &'a Value,
) -> Result<(PublicationMetadata, &'a str, &'a str, &'a str)> {
    let public =
        PublicationMetadata::parse(&serde_json::to_vec(metadata).map_err(|_| Error::Schema)?)
            .map_err(catalog_error)?;
    public
        .validate_namespaces(&candidate.provider, &AccountScope::Shared)
        .map_err(catalog_error)?;
    let media = &metadata["media"];
    let ext = &media["ext"];
    let revision = ext[QUALITY_REVISION_KEY].as_str().ok_or(Error::Schema)?;
    let hash = ext["quality_hash"].as_str().ok_or(Error::Schema)?;
    let mime = media["mime"].as_str().ok_or(Error::Schema)?;
    if public.work_external_id().value != candidate.work_key
        || media["external_id"]["value"] != candidate.member_key
        || public.variant_key() != SOURCE_VARIANT
        || media["is_preferred"] != true
        || ext[QUALITY_KEY] != QUALITY_VERIFIED
        || revision.trim().is_empty()
        || candidate.revision.as_deref().is_some_and(|r| r != revision)
        || hash.len() != 64
        || !hash
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        || !mime.starts_with("image/")
        || mime.len() <= 6
    {
        return Err(Error::Evidence("invalid quality proof"));
    }
    Ok((public, revision, hash, mime))
}

impl PageRun<'_> {
    async fn materialize(&self, pending: &Pending) -> Result<String> {
        let file = &pending.file;
        let sealed = self
            .manager
            .ingest
            .seal_staged_file(&self.plan.staged_path(pending), file.size, &pending.sha256)
            .await?;
        if sealed.hash != file.hash || sealed.size != file.size {
            return Err(Error::Conflict);
        }
        let candidate = &self.claim.candidate;
        if candidate.file.hash == file.hash {
            return Ok(candidate.file_id.clone());
        }
        let title = pending.metadata["media"]["name"]
            .as_str()
            .ok_or(Error::Schema)?;
        let created = self
            .library
            .apply(
                pending.command_id.clone(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "source".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: title.into(),
                    properties: Default::default(),
                    file: Some(file.clone()),
                }],
            )
            .await
            .map_err(catalog_error)?;
        created
            .created_items
            .get("source")
            .cloned()
            .ok_or(Error::Schema)
    }

    // A previous lease may have published before its settlement was committed.
    // Recognize only the live exact result. Never create a File to test for replay.
    async fn replay(
        &self,
        pending: &Pending,
        public: &PublicationMetadata,
        revision: &str,
    ) -> Result<Outcome> {
        let candidate = &self.claim.candidate;
        let provider = &candidate.provider;
        let same = candidate.file.hash == pending.file.hash;
        let catalog = self.library.catalog();
        let file_id = if same {
            candidate.file_id.clone()
        } else {
            let member = public.member_external_id(provider).map_err(catalog_error)?;
            let id = identity::file_external_id(&member, SOURCE_VARIANT).map_err(catalog_error)?;
            let matches = catalog
                .lookup(Some(FILE_TYPE.into()), id, String::new(), 2)
                .await
                .map_err(catalog_error)?;
            let [entry] = matches.entries.as_slice() else {
                return Ok(Outcome::Blocked("binding_changed".into()));
            };
            entry.item.id.clone()
        };
        let file = PublishedFile {
            item_id: &file_id,
            file: Some(if same { &candidate.file } else { &pending.file }),
            ..Default::default()
        };
        let applied = catalog
            .plan_quality_upgrade(
                provider,
                file,
                public,
                &candidate.file_id,
                &candidate.file,
                revision,
            )
            .await
            .is_ok_and(|plan| plan.is_empty());
        Ok(if applied {
            Outcome::Succeeded
        } else {
            Outcome::Blocked("binding_changed".into())
        })
    }

    pub(super) async fn publish(&self, pending: &Pending) -> Result<Outcome> {
        let candidate = &self.claim.candidate;
        let (public, revision, hash, mime) = proof(candidate, &pending.metadata)?;
        let same = pending.file.hash == candidate.file.hash;
        if pending.file.hash != hash
            || pending.file.media_type != mime
            || (same && pending.file.size != candidate.file.size)
        {
            return Err(Error::Conflict);
        }
        self.authorize_publication(pending).await?;
        if !self.eligible().await? {
            return self.replay(pending, &public, revision).await;
        }
        if self.stop.is_cancelled() {
            return Ok(Outcome::Cancelled);
        }
        let file_id = self.materialize(pending).await?;
        let space = self.library.space();
        let provider = &candidate.provider;
        let member_key = public
            .member_external_id(provider)
            .and_then(|id| id.key())
            .map_err(catalog_error)?;
        let store = &self.manager.store;
        if !same {
            store
                .reserve_file_ownership(
                    &space,
                    None,
                    &file_id,
                    &LogicalFileOwner {
                        source_provider: provider.clone(),
                        work_key: public
                            .work_external_id_scoped(provider, &AccountScope::Shared)
                            .and_then(|id| id.key())
                            .map_err(catalog_error)?,
                        member_key: member_key.clone(),
                        variant_key: SOURCE_VARIANT.into(),
                    },
                )
                .await?;
            self.manager
                .platform
                .item_set_local_file(
                    &space,
                    &LocalFileState {
                        item_id: file_id.clone(),
                        hash: hash.to_owned(),
                        source_pairing_id: None,
                        selected: true,
                        status: LocalFileStatus::Ready,
                        verified_bytes: pending.file.size,
                    },
                )
                .await
                .map_err(weft_ingest::Error::Item)?;
        }
        // Snapshot before the final checks. Concurrent deletes and reimports must lose the CAS.
        let version = self
            .library
            .state()
            .await
            .map_err(catalog_error)?
            .applied_version;
        if ManagementStore::recently_deleted_excludes_variant_in_transaction(
            &store.connection,
            &space.workspace_id,
            &member_key,
            SOURCE_VARIANT,
        )
        .await?
        {
            return Ok(Outcome::Blocked("excluded".into()));
        }
        let catalog = self.library.catalog();
        let file = PublishedFile {
            item_id: &file_id,
            file: Some(if same { &candidate.file } else { &pending.file }),
            ..Default::default()
        };
        self.authorize_publication(pending).await?;
        if !self.eligible().await? {
            return self.replay(pending, &public, revision).await;
        }
        if self.stop.is_cancelled() {
            return Ok(Outcome::Cancelled);
        }
        catalog
            .project_quality_upgrade_at(
                provider,
                file,
                &public,
                &candidate.file_id,
                &candidate.file,
                revision,
                version,
            )
            .await
            .map_err(catalog_error)?;
        Ok(Outcome::Succeeded)
    }
}
