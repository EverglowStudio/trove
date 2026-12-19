//! Publish a new page or zero-media work of a retained Work without restoring its deleted siblings.
use super::*;
use trove_core::library::{
    Item, ItemEdge, ItemMutation, ItemRef, ItemVersion, Library,
    catalog::{
        HAS_BODY_RELATION, ROLE_PROPERTY, SOURCE_PROPERTY, WORK_BODY_TYPE,
        batch_budget::CatalogBatchProgress,
        identity::AccountScope,
        projection::{
            ObservedWorkBodyBaseline, ProjectedWorkCache, PublicationMetadata, PublicationPlan,
            PublishedFile, WORK_BODY_TEMP_ID, is_body_conflict_abort,
        },
    },
    views::ProviderViewSpec,
};
use weft_storage::items::publication::{
    publication_edges_between, publication_edges_from, publication_item, publication_state,
};

const MAX_SUBSCRIBED_PROJECTION_CAS_RETRIES: usize = 8;

async fn subscribed_projection_backoff(retry_index: usize) {
    if retry_index == 0 {
        return;
    }
    let delay_ms = (25u64 << (retry_index - 1).min(4)).min(400);
    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
}

fn is_retryable_graph_cas_abort(error: &Error) -> bool {
    matches!(
        error,
        Error::Catalog(connect)
            if connect.code == connectrpc::ErrorCode::Aborted && !is_body_conflict_abort(connect)
    )
}

fn catalog(error: connectrpc::ConnectError) -> Error {
    Error::Catalog(std::sync::Arc::new(error))
}

impl ManagementStore {
    #[cfg(test)]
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
        let mut work_cache = None;
        self.project_subscribed_member_cached(
            platform,
            library,
            provider,
            file,
            public,
            variant_key,
            reference,
            &mut work_cache,
        )
        .await
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn project_subscribed_member_cached(
        &self,
        platform: &weft_storage::Store,
        library: &Library,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
        variant_key: &str,
        reference: Option<&weft_ingest::jobs::PublicationRef>,
        work_cache: &mut Option<ProjectedWorkCache>,
    ) -> Result<()> {
        let mut baseline = None;
        self.project_subscribed_member_cached_with_baseline(
            platform,
            library,
            provider,
            file,
            public,
            variant_key,
            reference,
            work_cache,
            &mut baseline,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn project_subscribed_member_cached_with_baseline(
        &self,
        platform: &weft_storage::Store,
        library: &Library,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
        variant_key: &str,
        reference: Option<&weft_ingest::jobs::PublicationRef>,
        work_cache: &mut Option<ProjectedWorkCache>,
        baseline: &mut Option<ObservedWorkBodyBaseline>,
    ) -> Result<()> {
        self.project_subscribed_member_with_hook(
            platform,
            library,
            provider,
            file,
            public,
            variant_key,
            reference,
            work_cache,
            baseline,
            || async {},
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn project_subscribed_member_with_hook<F, Fut>(
        &self,
        platform: &weft_storage::Store,
        library: &Library,
        provider: &str,
        file: PublishedFile<'_>,
        public: &PublicationMetadata,
        variant_key: &str,
        reference: Option<&weft_ingest::jobs::PublicationRef>,
        work_cache: &mut Option<ProjectedWorkCache>,
        baseline: &mut Option<ObservedWorkBodyBaseline>,
        mut after_retained_graph_commit: F,
    ) -> Result<()>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let space = library.space();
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

        for retry in 0..=MAX_SUBSCRIBED_PROJECTION_CAS_RETRIES {
            // A delete or restore that commits after these reads changes this graph version.
            let version = library.state().await.map_err(catalog)?.applied_version;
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
                .filter(entry::Column::SourceWorkKey.eq(&work_key))
                .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
                .order_by_asc(entry::Column::TrashId)
                .one(&self.connection)
                .await?;
            let mut observed_version = version.clone();
            let attempt = Box::pin(async {
                let Some(row) = retained else {
                    return Box::pin(library.catalog().project_metadata_at_cached_with_baseline(
                        provider,
                        file,
                        public,
                        version.clone(),
                        work_cache,
                        baseline,
                    ))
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
                    return Box::pin(library.catalog().project_metadata_at_cached_with_baseline(
                        provider,
                        file,
                        public,
                        version.clone(),
                        work_cache,
                        baseline,
                    ))
                    .await
                    .map_err(catalog);
                }
                *work_cache = None;
                let retained_body = self
                    .find_retained_work_body_with_edge(&space, &work_id)
                    .await?;
                if public.replaces_body_text() {
                    let body_ref = retained_body.as_ref().map(|(_, item)| item);
                    if let Some(existing) = baseline.as_ref() {
                        library
                            .catalog()
                            .verify_work_body_baseline(
                                provider,
                                file.account_scope,
                                public,
                                existing,
                                Some(&work),
                                body_ref,
                            )
                            .await
                            .map_err(catalog)?;
                    } else {
                        *baseline = Some(
                            library
                                .catalog()
                                .capture_work_body_baseline(
                                    provider,
                                    file.account_scope,
                                    public,
                                    Some(&work),
                                    body_ref,
                                )
                                .await
                                .map_err(catalog)?,
                        );
                    }
                }
                let planned = Box::pin(
                    library.catalog().plan_publication_with_retained_body(
                        provider,
                        file,
                        public,
                        Some(&work),
                        retained_body
                            .as_ref()
                            .map(|(edge_id, body)| (edge_id.as_str(), body)),
                    ),
                )
                .await
                .map_err(catalog)?;
                let progress = Box::pin(self.apply_retained_publication(
                    platform,
                    &space,
                    &work_id,
                    version.clone(),
                    planned,
                    "member-publication",
                ))
                .await?;
                observed_version = progress.version.clone();
                let created_body_id = progress
                    .created_items
                    .get(WORK_BODY_TEMP_ID)
                    .map(String::as_str);
                if let Some(b) = baseline.as_mut() {
                    if b.work_id.is_none() {
                        b.work_id = Some(work_id.clone());
                    }
                    if let Some(created) = created_body_id {
                        b.created_body_item_id = Some(created.to_owned());
                    }
                }
                after_retained_graph_commit().await;
                Box::pin(library.catalog().finalize_publication_body_with_baseline(
                    provider,
                    file.account_scope,
                    public,
                    Some(&work_id),
                    created_body_id,
                    &progress.version,
                    baseline.as_ref(),
                ))
                .await
                .map_err(catalog)?;
                Ok(())
            })
            .await;
            match attempt {
                Ok(()) => return Ok(()),
                Err(error)
                    if is_retryable_graph_cas_abort(&error)
                        && retry < MAX_SUBSCRIBED_PROJECTION_CAS_RETRIES =>
                {
                    *work_cache = None;
                    let current = library.state().await.map_err(catalog)?.applied_version;
                    if current == observed_version {
                        return Err(error);
                    }
                    subscribed_projection_backoff(retry).await;
                }
                Err(error) => {
                    *work_cache = None;
                    return Err(error);
                }
            }
        }
        unreachable!("bounded loop always returns")
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn project_subscribed_work_with_baseline(
        &self,
        platform: &weft_storage::Store,
        library: &Library,
        provider: &str,
        view: Option<&ProviderViewSpec>,
        account_scope: Option<&str>,
        public: &PublicationMetadata,
        baseline: &mut Option<ObservedWorkBodyBaseline>,
    ) -> Result<String> {
        let space = library.space();
        let requested_scope = AccountScope::from_optional(account_scope).map_err(catalog)?;
        let scope = public
            .effective_account_scope(provider, &requested_scope)
            .map_err(catalog)?;
        let account_scope = scope.as_str();
        let work_key = public
            .work_external_id_scoped(provider, &scope)
            .and_then(|id| id.key())
            .map_err(catalog)?;

        for retry in 0..=MAX_SUBSCRIBED_PROJECTION_CAS_RETRIES {
            let version = library.state().await.map_err(catalog)?.applied_version;
            let retained = entry::Entity::find()
                .filter(entry::Column::Workspace.eq(&space.workspace_id))
                .filter(entry::Column::SourceWorkKey.eq(&work_key))
                .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
                .order_by_asc(entry::Column::TrashId)
                .one(&self.connection)
                .await?;
            let mut observed_version = version.clone();
            let attempt = Box::pin(async {
                let Some(row) = retained else {
                    return Box::pin(library.catalog().project_work_metadata_at_with_baseline(
                        provider,
                        view,
                        account_scope,
                        public,
                        version.clone(),
                        baseline,
                    ))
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
                    return Box::pin(library.catalog().project_work_metadata_at_with_baseline(
                        provider,
                        view,
                        account_scope,
                        public,
                        version.clone(),
                        baseline,
                    ))
                    .await
                    .map_err(catalog);
                }
                let retained_body = self
                    .find_retained_work_body_with_edge(&space, &work_id)
                    .await?;
                if public.replaces_body_text() {
                    let body_ref = retained_body.as_ref().map(|(_, item)| item);
                    if let Some(existing) = baseline.as_ref() {
                        library
                            .catalog()
                            .verify_work_body_baseline(
                                provider,
                                account_scope,
                                public,
                                existing,
                                Some(&work),
                                body_ref,
                            )
                            .await
                            .map_err(catalog)?;
                    } else {
                        *baseline = Some(
                            library
                                .catalog()
                                .capture_work_body_baseline(
                                    provider,
                                    account_scope,
                                    public,
                                    Some(&work),
                                    body_ref,
                                )
                                .await
                                .map_err(catalog)?,
                        );
                    }
                }
                let (_, planned) = Box::pin(
                    library.catalog().plan_work_publication_with_retained_body(
                        provider,
                        view,
                        account_scope,
                        public,
                        Some(&work),
                        retained_body
                            .as_ref()
                            .map(|(edge_id, body)| (edge_id.as_str(), body)),
                    ),
                )
                .await
                .map_err(catalog)?;
                let progress = Box::pin(self.apply_retained_publication(
                    platform,
                    &space,
                    &work_id,
                    version.clone(),
                    planned,
                    "work-publication",
                ))
                .await?;
                observed_version = progress.version.clone();
                let created_body_id = progress
                    .created_items
                    .get(WORK_BODY_TEMP_ID)
                    .map(String::as_str);
                if let Some(b) = baseline.as_mut() {
                    if b.work_id.is_none() {
                        b.work_id = Some(work_id.clone());
                    }
                    if let Some(created) = created_body_id {
                        b.created_body_item_id = Some(created.to_owned());
                    }
                }
                Box::pin(library.catalog().finalize_publication_body_with_baseline(
                    provider,
                    account_scope,
                    public,
                    Some(&work_id),
                    created_body_id,
                    &progress.version,
                    baseline.as_ref(),
                ))
                .await
                .map_err(catalog)?;
                Ok(work_id)
            })
            .await;
            match attempt {
                Ok(work_id) => return Ok(work_id),
                Err(error)
                    if is_retryable_graph_cas_abort(&error)
                        && retry < MAX_SUBSCRIBED_PROJECTION_CAS_RETRIES =>
                {
                    let current = library.state().await.map_err(catalog)?.applied_version;
                    if current == observed_version {
                        return Err(error);
                    }
                    subscribed_projection_backoff(retry).await;
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("bounded loop always returns")
    }

    /// Capture the first-observed work body/summary baseline for either a live Work
    /// or a hidden retained Work so it can be persisted durably before the first
    /// graph mutation of a target.
    pub(crate) async fn capture_target_body_baseline(
        &self,
        library: &Library,
        provider: &str,
        account_scope: Option<&str>,
        public: &PublicationMetadata,
        allow_retained: bool,
    ) -> Result<ObservedWorkBodyBaseline> {
        let space = library.space();
        let requested_scope = AccountScope::from_optional(account_scope).map_err(catalog)?;
        let scope = public
            .effective_account_scope(provider, &requested_scope)
            .map_err(catalog)?;
        let scope_str = scope.as_str();
        if allow_retained {
            let work_key = public
                .work_external_id_scoped(provider, &scope)
                .and_then(|id| id.key())
                .map_err(catalog)?;
            if let Some(row) = entry::Entity::find()
                .filter(entry::Column::Workspace.eq(&space.workspace_id))
                .filter(entry::Column::SourceWorkKey.eq(&work_key))
                .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
                .order_by_asc(entry::Column::TrashId)
                .one(&self.connection)
                .await?
            {
                let work_id = decode_entry(&row)?
                    .member
                    .into_option()
                    .ok_or(Error::Schema)?
                    .work_id;
                let work = library.get(work_id.clone()).await.map_err(catalog)?;
                if !work.summary.alive {
                    let retained_body = self
                        .find_retained_work_body_with_edge(&space, &work_id)
                        .await?;
                    return library
                        .catalog()
                        .capture_work_body_baseline(
                            provider,
                            scope_str,
                            public,
                            Some(&work),
                            retained_body.as_ref().map(|(_, item)| item),
                        )
                        .await
                        .map_err(catalog);
                }
            }
        }
        library
            .catalog()
            .capture_work_body_baseline(provider, scope_str, public, None, None)
            .await
            .map_err(catalog)
    }

    async fn find_retained_work_body_with_edge(
        &self,
        space: &ItemSpaceKey,
        work_id: &str,
    ) -> Result<Option<(String, Item)>> {
        let tx = self.begin().await?;
        let result = async {
            let mut found: Option<(String, Item)> = None;
            let mut after: Option<String> = None;
            loop {
                let page = publication_edges_from(
                    &tx,
                    space,
                    work_id,
                    HAS_BODY_RELATION,
                    after.as_deref(),
                    store::MAX_PAGE,
                )
                .await
                .map_err(item_error)?;
                let full = page.len() == store::MAX_PAGE as usize;
                after = page.last().map(|edge| edge.id.clone());
                for edge in page {
                    if !edge.alive {
                        continue;
                    }
                    let Some(body) = publication_item(&tx, space, &edge.child)
                        .await
                        .map_err(item_error)?
                    else {
                        continue;
                    };
                    if !body.summary.alive
                        || !body.summary.types.iter().any(|ty| ty == WORK_BODY_TYPE)
                    {
                        continue;
                    }
                    if found.replace((edge.id, body)).is_some() {
                        return Err(catalog(connectrpc::ConnectError::failed_precondition(
                            "work has multiple trove:work_body items",
                        )));
                    }
                }
                if !full {
                    return Ok(found);
                }
            }
        }
        .await;
        store::finish(tx, result).await
    }

    async fn apply_retained_publication(
        &self,
        platform: &weft_storage::Store,
        space: &ItemSpaceKey,
        work_id: &str,
        version: ItemVersion,
        plan: PublicationPlan,
        prefix: &str,
    ) -> Result<CatalogBatchProgress> {
        let batches = plan.into_batches(Some(work_id)).map_err(catalog)?;
        let tx = self.begin().await?;
        let result = async {
            if publication_state(&tx, space)
                .await
                .map_err(item_error)?
                .applied_version
                != version
            {
                return Err(catalog(connectrpc::ConnectError::aborted(
                    "catalog changed before retained publication",
                )));
            }
            let mut progress = CatalogBatchProgress::new(version);
            for batch in batches {
                let mut changes = Vec::new();
                for (_, unit) in batch.units {
                    for mutation in unit {
                        if retained_assertion(&tx, space, work_id, &mutation)
                            .await?
                            .is_none()
                        {
                            changes.push(mutation);
                        }
                    }
                }
                if changes.is_empty() {
                    continue;
                }
                let command = progress.command(prefix, &mut changes).map_err(catalog)?;
                // Avoid retaining each batch's candidate shards until COMMIT.
                let applied = platform
                    .item_mutate_in_transaction(
                        &tx,
                        space,
                        &command,
                        Some(&progress.version),
                        &changes,
                    )
                    .await
                    .map_err(item_error)?;
                progress.advance(applied).map_err(catalog)?;
            }
            Ok(progress)
        }
        .await;
        // No restored Work, sibling claims or cache updates escape a failed suffix.
        let progress = store::finish(tx, result).await?;
        self.notify_storage_changed().await?;
        Ok(progress)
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

#[cfg(test)]
#[tokio::test]
async fn retained_publication_rolls_back_every_batch_before_replaying() {
    use serde_json::json;
    use trove_core::library::{ItemQuery, ItemQueryScope, catalog::WORK_TAG_RELATION};
    use weft_core::{items::ItemReadVersion, service::Owner};

    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("catalog.sqlite").display());
    let owner = Owner::open(&url).await.unwrap();
    let platform = weft_storage::Store::open(&url).await.unwrap();
    let mut store = ManagementStore::open(&platform).await.unwrap();
    store.attach_owner(&owner);
    let library = Library::local(owner.clone(), "retained-budget");
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let space = library.space();
    let mut data = json!({
        "work": {
            "external_id": {"namespace": "fixture", "value": "article"},
            "title": "Retained"
        },
        "tags": ["tag-00"]
    });
    let work_id = catalog
        .project_work_publication("fixture", &serde_json::to_vec(&data).unwrap())
        .await
        .unwrap();
    let tx = store.begin().await.unwrap();
    platform
        .item_mutate_in_transaction(
            &tx,
            &space,
            "hide",
            None,
            &[ItemMutation::SetManagedItemHidden {
                item: ItemRef::Id(work_id.clone()),
                tag: work_id.clone(),
                hidden: true,
            }],
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let retained = library.get(work_id.clone()).await.unwrap();
    assert!(!retained.summary.alive);
    let before = library.state().await.unwrap();

    let mut tags: Vec<_> = (0..70).map(|n| json!(format!("tag-{n:02}"))).collect();
    // All summary budgets fit, but the final tag exceeds the storage limit
    // for properties. Earlier graph commands must roll back with it.
    let aliases: Vec<_> = (0..20)
        .map(|n| format!("{n}-{}", "a".repeat(940)))
        .collect();
    tags.push(json!({"name": "zz", "aliases": aliases}));
    for invalid in [true, false] {
        data["tags"] = json!(tags);
        let metadata = PublicationMetadata::parse(&serde_json::to_vec(&data).unwrap()).unwrap();
        let (_, plan) = catalog
            .plan_work_publication("fixture", None, None, &metadata, Some(&retained))
            .await
            .unwrap();
        let result = store
            .apply_retained_publication(
                &platform,
                &space,
                &work_id,
                before.applied_version.clone(),
                plan,
                "work-publication",
            )
            .await;
        if invalid {
            assert!(matches!(result, Err(Error::Capacity)));
            assert_eq!(library.state().await.unwrap(), before);
            assert!(!library.get(work_id.clone()).await.unwrap().summary.alive);
            tags.pop();
        } else {
            assert_eq!(
                result.unwrap().version,
                library.state().await.unwrap().applied_version
            );
        }
    }
    let after = library.state().await.unwrap();
    assert!(after.change_head > before.change_head + 1);
    let mut from = ItemReadVersion::from(&before);
    let end = ItemReadVersion::from(&after);
    while from != end {
        let next = from.change_head + 1;
        let page = platform
            .item_change_summary_page_through(&space, &from, &end, next)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(page.through.change_head, next);
        from = page.through;
    }
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work_id.clone(),
                    relation: WORK_TAG_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert_eq!(page.entries.len(), tags.len());
    for (entry, expected) in page.entries.iter().zip(tags) {
        assert_eq!(entry.item.title, expected.as_str().unwrap());
    }
    drop(store);
    owner.close().await.unwrap();
    platform.close().await.unwrap();
}
