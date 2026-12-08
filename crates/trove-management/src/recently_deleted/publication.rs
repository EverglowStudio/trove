//! Publish a new page or zero-media work of a retained Work without restoring its deleted siblings.
use super::*;
use trove_core::library::{
    ItemEdge, ItemMutation, ItemRef, Library,
    catalog::{
        ROLE_PROPERTY, SOURCE_PROPERTY,
        identity::AccountScope,
        projection::{PublicationMetadata, PublishedFile, WORK_BODY_TEMP_ID},
    },
    views::ProviderViewSpec,
};
use weft_storage::items::publication::{publication_edges_between, publication_state};

fn catalog(error: connectrpc::ConnectError) -> Error {
    Error::Catalog(std::sync::Arc::new(error))
}

impl ManagementStore {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn project_subscribed_member(
        &self,
        platform: &weft_storage::Store,
        library: &Library,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
        variant_key: &str,
        reference: Option<&weft_ingest::jobs::PublicationRef>,
    ) -> Result<()> {
        let space = library.space();
        // A delete or restore that commits after these reads changes this graph version.
        let version = library.state().await.map_err(catalog)?.applied_version;
        let requested_scope = AccountScope::from_optional(file.account_scope).map_err(catalog)?;
        let scope = public
            .effective_account_scope(provider, &requested_scope)
            .map_err(catalog)?;
        let mut file = file;
        file.account_scope = scope.as_str();
        let work_key = public
            .work_external_id_scoped(provider, &scope)
            .and_then(|id| id.key())
            .map_err(catalog)?;
        let member = public
            .member_external_id_scoped(provider, &scope)
            .and_then(|id| id.key())
            .map_err(catalog)?;
        if ManagementStore::recently_deleted_excludes_variant_in_transaction(
            &self.connection,
            &space.workspace_id,
            &member,
            variant_key,
        )
        .await?
        {
            return Ok(());
        }
        if let Some(reference) = reference {
            let owner = ownership::LogicalFileOwner {
                source_provider: provider.to_owned(),
                work_key: work_key.clone(),
                member_key: member.clone(),
                variant_key: variant_key.to_owned(),
            };
            self.reserve_file_ownership(&space, Some(reference), file.item_id, &owner)
                .await?;
        }
        let retained = entry::Entity::find()
            .filter(entry::Column::Workspace.eq(&space.workspace_id))
            .filter(entry::Column::SourceWorkKey.eq(work_key))
            .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
            .order_by_asc(entry::Column::TrashId)
            .one(&self.connection)
            .await?;
        let Some(row) = retained else {
            return library
                .catalog()
                .project_metadata_at(provider, file, public, version)
                .await
                .map_err(catalog);
        };
        let work_id = decode_entry(&row)?
            .member
            .into_option()
            .ok_or(Error::Schema)?
            .work_id;
        let work = library.get(work_id.clone()).await.map_err(catalog)?;
        if work.summary.alive {
            // The retained Work is already live (e.g. a sibling artifact or secondary variant
            // was deleted), so standard projection updates it natively without touching hidden siblings.
            return library
                .catalog()
                .project_metadata_at(provider, file, public, version)
                .await
                .map_err(catalog);
        }
        let planned = library
            .catalog()
            .publication_mutations(provider, file, public, Some(&work))
            .await
            .map_err(catalog)?;
        let tx = self.begin().await?;
        let result = async {
            if publication_state(&tx, &space)
                .await
                .map_err(item_error)?
                .applied_version
                != version
            {
                return Err(Error::Conflict);
            }
            let mut changes = Vec::with_capacity(planned.len() + 1);
            if !work.summary.alive {
                changes.push(ItemMutation::SetManagedItemHidden {
                    item: ItemRef::Id(work_id.clone()),
                    tag: work_id.clone(),
                    hidden: false,
                });
            }
            for mutation in planned {
                if retained_assertion(&tx, &space, &work_id, &mutation)
                    .await?
                    .is_none()
                {
                    changes.push(mutation);
                }
            }
            if changes.is_empty() {
                return Ok(None);
            }
            let payload = serde_json::to_vec(&(&version, &changes)).map_err(|_| Error::Schema)?;
            let command = format!(
                "trove:catalog:member-publication:{}",
                blake3::hash(&payload)
            );
            let (applied, committed) = platform
                .item_mutate_for_publish(&tx, &space, &command, &version, &changes)
                .await
                .map_err(item_error)?;
            if !applied.receipt.applied || !applied.receipt.durable {
                return Err(Error::Schema);
            }
            Ok(Some((applied, committed)))
        }
        .await;
        let (created_work_body, post_apply_version) = match store::finish(tx, result).await? {
            Some((applied, committed)) => {
                platform.publish_committed_items(&space, committed);
                self.notify_storage_changed().await?;
                (
                    applied.created_items.get(WORK_BODY_TEMP_ID).cloned(),
                    applied.state.applied_version,
                )
            }
            None => (None, version),
        };
        library
            .catalog()
            .finalize_publication_body_scoped(
                provider,
                file.account_scope,
                public,
                Some(&work_id),
                created_work_body.as_deref(),
                &post_apply_version,
            )
            .await
            .map_err(catalog)?;
        Ok(())
    }

    /// Project a zero-media subscribed Work envelope (no File/Artifact bytes),
    /// reusing any retained Work UUID without restoring deleted sibling Artifacts.
    pub(crate) async fn project_subscribed_work(
        &self,
        platform: &weft_storage::Store,
        library: &Library,
        provider: &str,
        view: Option<&ProviderViewSpec>,
        account_scope: Option<&str>,
        public: &PublicationMetadata,
    ) -> Result<String> {
        let space = library.space();
        let version = library.state().await.map_err(catalog)?.applied_version;
        let requested_scope = AccountScope::from_optional(account_scope).map_err(catalog)?;
        let scope = public
            .effective_account_scope(provider, &requested_scope)
            .map_err(catalog)?;
        let account_scope = scope.as_str();
        let work_key = public
            .work_external_id_scoped(provider, &scope)
            .and_then(|id| id.key())
            .map_err(catalog)?;
        let retained = entry::Entity::find()
            .filter(entry::Column::Workspace.eq(&space.workspace_id))
            .filter(entry::Column::SourceWorkKey.eq(work_key))
            .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
            .order_by_asc(entry::Column::TrashId)
            .one(&self.connection)
            .await?;
        let Some(row) = retained else {
            return library
                .catalog()
                .project_work_metadata_at(provider, view, account_scope, public, version)
                .await
                .map_err(catalog);
        };
        let work_id = decode_entry(&row)?
            .member
            .into_option()
            .ok_or(Error::Schema)?
            .work_id;
        let work = library.get(work_id.clone()).await.map_err(catalog)?;
        if work.summary.alive {
            return library
                .catalog()
                .project_work_metadata_at(provider, view, account_scope, public, version)
                .await
                .map_err(catalog);
        }
        let (_, planned) = library
            .catalog()
            .work_publication_mutations(provider, view, account_scope, public, Some(&work))
            .await
            .map_err(catalog)?;
        let tx = self.begin().await?;
        let result = async {
            if publication_state(&tx, &space)
                .await
                .map_err(item_error)?
                .applied_version
                != version
            {
                return Err(Error::Conflict);
            }
            let mut changes = Vec::with_capacity(planned.len() + 1);
            changes.push(ItemMutation::SetManagedItemHidden {
                item: ItemRef::Id(work_id.clone()),
                tag: work_id.clone(),
                hidden: false,
            });
            for mutation in planned {
                if retained_assertion(&tx, &space, &work_id, &mutation)
                    .await?
                    .is_none()
                {
                    changes.push(mutation);
                }
            }
            let payload = serde_json::to_vec(&(&version, &changes)).map_err(|_| Error::Schema)?;
            let command = format!("trove:catalog:work-publication:{}", blake3::hash(&payload));
            let (applied, committed) = platform
                .item_mutate_for_publish(&tx, &space, &command, &version, &changes)
                .await
                .map_err(item_error)?;
            if !applied.receipt.applied || !applied.receipt.durable {
                return Err(Error::Schema);
            }
            Ok((applied, committed))
        }
        .await;
        let (applied, committed) = store::finish(tx, result).await?;
        platform.publish_committed_items(&space, committed);
        self.notify_storage_changed().await?;
        library
            .catalog()
            .finalize_publication_body_scoped(
                provider,
                account_scope,
                public,
                Some(&work_id),
                applied
                    .created_items
                    .get(WORK_BODY_TEMP_ID)
                    .map(String::as_str),
                &applied.state.applied_version,
            )
            .await
            .map_err(catalog)?;
        Ok(work_id)
    }
}

async fn retained_assertion(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    work: &str,
    mutation: &ItemMutation,
) -> Result<Option<ItemEdge>> {
    let ItemMutation::Link {
        parent: ItemRef::Id(parent),
        child: ItemRef::Id(child),
        relation,
        properties,
        ..
    } = mutation
    else {
        return Ok(None);
    };
    if parent != work && child != work {
        return Ok(None);
    }
    let mut found = None;
    let mut after = None;
    loop {
        let page = publication_edges_between(
            tx,
            space,
            parent,
            relation,
            child,
            after.as_deref(),
            store::MAX_PAGE,
        )
        .await
        .map_err(item_error)?;
        let full = page.len() == store::MAX_PAGE as usize;
        after = page.last().map(|edge| edge.id.clone());
        for edge in page {
            if edge.alive
                && edge.properties.get(SOURCE_PROPERTY) == properties.get(SOURCE_PROPERTY)
                && properties
                    .get(ROLE_PROPERTY)
                    .is_none_or(|role| edge.properties.get(ROLE_PROPERTY) == Some(role))
                && found.replace(edge).is_some()
            {
                return Err(Error::Conflict);
            }
        }
        if !full {
            return Ok(found);
        }
    }
}
