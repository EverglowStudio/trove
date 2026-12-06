use super::{ProjectionFailure, Result, storage, store};
use crate::{Error, JobProgressStream, external::DelegatedPublicationOwner};
use std::{collections::BTreeMap, collections::BTreeSet, time::Duration};
use trove_core::library::{
    ItemFile, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, EXTERNAL_ID_PROPERTY, ExternalId,
        normalize::normalize_mime,
        projection::{PublicationMetadata, PublishedFile},
    },
    views::ProviderViewSpec,
};
use weft_ingest::jobs::{
    JobRecord, JobSnapshot, JobState, JobStore, SourceTarget, SubmitJob, TargetCheckpoint,
};
use weft_storage::items::{
    ItemError, ItemSpaceKey,
    publication::{publication_edges_to, publication_item},
};

pub(in crate::runtime) struct Publications {
    management: crate::ManagementStore,
    platform: std::sync::Arc<weft_storage::Store>,
    view: Option<ProviderViewSpec>,
    delegated_owner: Option<DelegatedPublicationOwner>,
    local_collection: Option<String>,
    initialized: bool,
    // An immutable invalid envelope cannot prevent later, valid siblings being projected.
    invalid: BTreeMap<String, Error>,
}

impl Publications {
    pub(in crate::runtime) fn new(
        store: &crate::ManagementStore,
        platform: &std::sync::Arc<weft_storage::Store>,
        view: Option<ProviderViewSpec>,
    ) -> Self {
        Self::with_delegated_owner(store, platform, view, None)
    }

    pub(in crate::runtime) fn with_delegated_owner(
        store: &crate::ManagementStore,
        platform: &std::sync::Arc<weft_storage::Store>,
        view: Option<ProviderViewSpec>,
        delegated_owner: Option<DelegatedPublicationOwner>,
    ) -> Self {
        Self {
            management: store.clone(),
            platform: platform.clone(),
            view,
            delegated_owner,
            local_collection: None,
            initialized: false,
            invalid: BTreeMap::new(),
        }
    }

    pub(in crate::runtime) async fn observe<T>(
        &mut self,
        mut progress: JobProgressStream,
        complete: impl Future<Output = T>,
        library: &Library,
        jobs: &JobStore,
        request: &SubmitJob,
    ) -> T {
        tokio::pin!(complete);
        let mut published = 0;
        let mut retry = false;
        let mut timer = tokio::time::interval(Duration::from_secs(2));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! { biased;
                result = &mut complete => return result,
                _ = timer.tick(), if retry => {},
                value = progress.message() => {
                    let Some(value) = value else { return complete.await };
                    if value.targets_done == published { continue }
                    published = value.targets_done;
                }
            }
            // Drive `self.drain` concurrently with `complete` so `complete` is
            // never starved while holding a SQLite connection (max_connections = 1)
            // when `self.drain` waits on the same pool. Dropping an in-flight
            // `drain` when `complete` finishes is safe because callers always run
            // a final authoritative `drain` after `observe` returns, and catalog
            // projections + `mark_projected` are idempotent.
            tokio::select! { biased;
                result = &mut complete => return result,
                outcome = self.drain(library, jobs, request) => {
                    retry = matches!(outcome, Err(ProjectionFailure::Retry(_)));
                }
            }
            timer.reset();
        }
    }

    pub(in crate::runtime) async fn drain(
        &mut self,
        library: &Library,
        jobs: &JobStore,
        request: &SubmitJob,
    ) -> std::result::Result<(), ProjectionFailure> {
        let key = &request.key;
        let catalog = library.catalog();
        let mut after = String::new();
        let mut retry = None;
        loop {
            let page = jobs
                .pending_projections(key, &after, store::MAX_PAGE)
                .await?;
            if !page.is_empty() && !self.initialized {
                if request.plugin_id == "weft.local-import" {
                    let JobRecord::Full(job) = jobs.query(key).await? else {
                        return Err(Error::Schema.into());
                    };
                    let root = jobs
                        .target(key, job.root_target.as_deref().ok_or(Error::Schema)?)
                        .await?;
                    self.local_collection = root.source.directory.then_some(root.source.name);
                }
                catalog
                    .initialize()
                    .await
                    .map_err(super::super::subscriptions::catalog_error)?;
                self.initialized = true;
            }
            let full = page.len() == store::MAX_PAGE as usize;
            for target in page {
                after = target.key;
                if self.invalid.contains_key(&after) {
                    continue;
                }
                tracing::trace!(target:"trove_management::runtime::scheduler",job_id=%key.command_id,target_key=%after,"checking pending publication");
                let receipt = target.publication.ok_or(Error::Schema)?;
                let file = receipt.object.file.as_ref().ok_or(Error::Schema)?;
                let (effective_provider, public) = match resolve_target_publication(
                    &request.plugin_id,
                    self.delegated_owner.as_ref(),
                    &target.source,
                    file,
                    self.local_collection.as_deref(),
                ) {
                    Ok(resolved) => resolved,
                    Err(error) => {
                        self.invalid.insert(after.clone(), error);
                        continue;
                    }
                };
                let member_key = match public
                    .member_external_id(effective_provider)
                    .and_then(|id| id.key())
                {
                    Ok(key) => key,
                    Err(error) => {
                        self.invalid.insert(
                            after.clone(),
                            super::super::subscriptions::catalog_error(error),
                        );
                        continue;
                    }
                };
                if let Err(error) = ensure_isolated_file_ownership(
                    &self.management,
                    &library.space(),
                    &receipt.object.item_id,
                    &member_key,
                )
                .await
                {
                    if matches!(error, Error::Conflict) {
                        self.invalid.insert(after.clone(), error);
                    } else {
                        retry.get_or_insert(error);
                    }
                    continue;
                }
                let published = PublishedFile {
                    item_id: &receipt.object.item_id,
                    file: Some(file),
                    first_published_at_ms: receipt.first_published_at_ms,
                    reimported_at_ms: if request.incremental.is_none() {
                        receipt.replaced_at_ms
                    } else {
                        None
                    },
                    view: self.view.as_ref(),
                };
                let result = if request.incremental.is_some() {
                    self.management
                        .project_subscribed_member(
                            &self.platform,
                            library,
                            effective_provider,
                            published,
                            &public,
                        )
                        .await
                } else {
                    catalog
                        .project_metadata(effective_provider, published, &public)
                        .await
                        .map_err(super::super::subscriptions::catalog_error)
                };
                if let Err(error) = result {
                    let superseded = error.code() == connectrpc::ErrorCode::Aborted
                        && jobs
                            .publication_object(&receipt.object.reference)
                            .await?
                            .is_some_and(|current| {
                                current.item_id == receipt.object.item_id
                                    && current.revision > receipt.object.revision
                            });
                    if !superseded {
                        retry.get_or_insert(error);
                        continue;
                    }
                }
                if let Err(error) = jobs.mark_projected(key, &after).await {
                    retry.get_or_insert_with(|| error.into());
                }
            }
            if !full {
                break;
            }
        }
        if let Some(error) = retry {
            return Err(ProjectionFailure::Retry(error));
        }
        if let Some(error) = self.invalid.values().next() {
            return Err(ProjectionFailure::InvalidEnvelope(error.clone()));
        }
        Ok(())
    }
}

pub(super) async fn settle(
    jobs: &JobStore,
    job: &JobSnapshot,
    retry: &BTreeSet<String>,
    ordinary: bool,
) -> Result<storage::FileSettlement> {
    let mut result = storage::FileSettlement::default();
    let completed = job.state == JobState::Completed;
    if completed {
        result.checkpoint = job.candidate_checkpoint.clone();
    }
    let key = &job.request.key;
    let pending_empty = completed && jobs.pending_projections(key, "", 1).await?.is_empty();
    let mut all_expected_published_and_projected = pending_empty;
    // A cursor only resumes discovery. Only the provider's root boundary can cover a hole.
    let root_file_parent = if !completed
        && ordinary
        && job.placements == 0
        && job
            .candidate_checkpoint
            .as_ref()
            .is_some_and(|v| !v.is_empty())
        && let Some(root) = &job.root_target
    {
        let root = jobs.target(key, root).await?;
        root.item_id
            .filter(|_| root.source.directory && root.enumerated)
    } else {
        None
    };
    let mut covered = root_file_parent.is_some();
    let mut earliest: Option<TargetCheckpoint> = None;
    let mut after = String::new();
    loop {
        let page = jobs.targets(key, &after, store::MAX_PAGE).await?;
        let full = page.len() == store::MAX_PAGE as usize;
        for target in page {
            after = target.key;
            if target.source.directory {
                covered &= Some(&after) == job.root_target.as_ref();
                continue;
            }
            covered &= target.parent_item_id == root_file_parent;
            if target.excluded || (target.projected && target.publication.is_some()) {
                if target.failure.is_some() {
                    all_expected_published_and_projected = false;
                }
                if retry.contains(&target.source.id) {
                    result.fulfilled.insert(target.source.id);
                }
                continue;
            }
            all_expected_published_and_projected = false;
            if target.failure.is_some() {
                result.failed.insert(target.source.id);
            }
            if covered {
                match target.checkpoint_before {
                    None => covered = false,
                    Some(boundary)
                        if earliest
                            .as_ref()
                            .is_none_or(|first| boundary.position < first.position) =>
                    {
                        earliest = Some(boundary);
                    }
                    Some(boundary)
                        if earliest.as_ref().is_some_and(|first| {
                            first.position == boundary.position
                                && first.checkpoint != boundary.checkpoint
                        }) =>
                    {
                        covered = false;
                    }
                    Some(_) => {}
                }
            }
        }
        if !full {
            break;
        }
    }
    result.all_expected_published_and_projected = all_expected_published_and_projected;
    if covered {
        result.checkpoint = earliest.map(|first| first.checkpoint);
    }
    Ok(result)
}

#[derive(serde::Deserialize)]
struct ExternalIdProbe {
    external_id: ExternalId,
}

#[derive(serde::Deserialize)]
struct PublicMetadataNamespaces {
    #[serde(default)]
    author: Option<ExternalIdProbe>,
    work: ExternalIdProbe,
    media: ExternalIdProbe,
}

fn namespace_matches_provider(namespace: &str, provider: &str) -> bool {
    namespace == provider
        || namespace
            .strip_prefix(provider)
            .is_some_and(|rest| rest.starts_with(':'))
}

fn is_scoped_platform_namespace(namespace: &str) -> bool {
    namespace.starts_with("trove.")
        || namespace.starts_with("trove:")
        || namespace.starts_with("weft.")
}

fn validate_public_metadata_namespaces(
    public_metadata: &[u8],
    effective_provider: &str,
    delegated_owner: Option<&DelegatedPublicationOwner>,
) -> Result<()> {
    let parsed: PublicMetadataNamespaces = serde_json::from_slice(public_metadata)
        .map_err(|_| Error::Invalid("invalid public publication metadata"))?;
    let namespaces = [
        parsed
            .author
            .as_ref()
            .map(|author| author.external_id.namespace.as_str()),
        Some(parsed.work.external_id.namespace.as_str()),
        Some(parsed.media.external_id.namespace.as_str()),
    ];
    if let Some(owner) = delegated_owner {
        for ns in namespaces.into_iter().flatten() {
            if ns.starts_with("trove:") || !namespace_matches_provider(ns, &owner.provider) {
                return Err(Error::Invalid(
                    "delegated publication namespace is not authorized for verified owner",
                ));
            }
        }
        if let Some(expected_work_key) = owner.source_key.as_deref()
            && parsed.work.external_id.value != expected_work_key
        {
            return Err(Error::Invalid(
                "delegated publication work identity does not match verified selection owner",
            ));
        }
    } else {
        for ns in namespaces.into_iter().flatten() {
            if ns.starts_with("trove:") {
                return Err(Error::Invalid("reserved catalog namespace is not allowed"));
            }
            if is_scoped_platform_namespace(ns)
                && !namespace_matches_provider(ns, effective_provider)
            {
                return Err(Error::Invalid(
                    "publication namespace does not belong to executing provider",
                ));
            }
        }
    }
    Ok(())
}

fn media_kind_str(name: &str, media_type: &str) -> &'static str {
    let normalized = normalize_mime(media_type);
    if let Some(mime) = normalized.as_deref() {
        if mime.starts_with("video/") {
            return "video";
        }
        if mime.starts_with("image/") {
            return "image";
        }
        if mime.starts_with("audio/") {
            return "audio";
        }
        if matches!(
            mime,
            "application/zip" | "application/x-7z-compressed" | "application/x-tar"
        ) {
            return "archive";
        }
        if matches!(mime, "application/pdf" | "text/plain") {
            return "document";
        }
    }
    let ext = std::path::Path::new(name)
        .extension()
        .and_then(|value| value.to_str())
        .map(str::to_ascii_lowercase);
    match ext.as_deref() {
        Some(
            "mp4" | "m4v" | "mkv" | "webm" | "mov" | "avi" | "mpeg" | "mpg" | "ts" | "wmv" | "flv",
        ) => "video",
        Some(
            "jpg" | "jpeg" | "png" | "gif" | "webp" | "tif" | "tiff" | "heic" | "avif" | "bmp",
        ) => "image",
        Some("mp3" | "m4a" | "wav" | "flac" | "ogg" | "opus" | "aac") => "audio",
        Some("zip" | "7z" | "rar" | "tar" | "gz") => "archive",
        Some("pdf" | "txt" | "rtf" | "doc" | "docx") => "document",
        _ => "file",
    }
}

fn synthesize_delegated_metadata(
    owner: &DelegatedPublicationOwner,
    work_key: &str,
    source: &SourceTarget,
    file: &ItemFile,
) -> Result<PublicationMetadata> {
    let media_key = owner.media_key.as_deref().unwrap_or(&source.id);
    let mime = normalize_mime(&file.media_type);
    let kind = media_kind_str(&source.name, &file.media_type);
    let mut media = serde_json::json!({
        "external_id": {
            "namespace": owner.provider,
            "value": media_key,
        },
        "name": source.name,
        "kind": kind,
    });
    if let Some(mime) = mime {
        media["mime"] = serde_json::Value::String(mime);
    }
    let envelope = serde_json::json!({
        "work": {
            "external_id": {
                "namespace": owner.provider,
                "value": work_key,
            },
            "title": source.name,
        },
        "media": media,
    });
    let bytes = serde_json::to_vec(&envelope).map_err(|_| Error::Schema)?;
    PublicationMetadata::parse(&bytes).map_err(super::super::subscriptions::catalog_error)
}

pub(crate) fn resolve_target_publication<'a>(
    request_plugin_id: &'a str,
    delegated_owner: Option<&'a DelegatedPublicationOwner>,
    source: &SourceTarget,
    file: &ItemFile,
    local_collection: Option<&str>,
) -> Result<(&'a str, PublicationMetadata)> {
    let effective_provider = match delegated_owner {
        Some(owner) => {
            crate::external::codec::valid_delegated_provider_id(&owner.provider)?;
            owner.provider.as_str()
        }
        None => request_plugin_id,
    };
    if source.public_metadata.is_empty() {
        if let Some(owner) = delegated_owner
            && let Some(work_key) = owner.source_key.as_deref()
        {
            let metadata = synthesize_delegated_metadata(owner, work_key, source, file)?;
            return Ok((effective_provider, metadata));
        }
        let metadata = PublicationMetadata::from_target(
            effective_provider,
            &source.id,
            &source.name,
            file,
            local_collection,
            &[],
        )
        .map_err(super::super::subscriptions::catalog_error)?;
        return Ok((effective_provider, metadata));
    }
    let metadata = PublicationMetadata::from_target(
        effective_provider,
        &source.id,
        &source.name,
        file,
        local_collection,
        &source.public_metadata,
    )
    .map_err(super::super::subscriptions::catalog_error)?;
    if effective_provider != "weft.local-import" {
        validate_public_metadata_namespaces(
            &source.public_metadata,
            effective_provider,
            delegated_owner,
        )?;
    }
    Ok((effective_provider, metadata))
}

fn storage_item_error(error: ItemError) -> Error {
    match error {
        ItemError::NotFound => Error::NotFound,
        ItemError::Conflict | ItemError::StaleVersion => Error::Conflict,
        ItemError::InvalidKey | ItemError::InvalidMutation => Error::Invalid("catalog member"),
        ItemError::Capacity => Error::Capacity,
        ItemError::Database(cause) => Error::Database(cause),
        _ => Error::Schema,
    }
}

/// Enforce write-ownership isolation on `trove:file` items: unrelated logical
/// members must never share one writable `File` item (CAS deduplicates bytes).
async fn ensure_isolated_file_ownership(
    management: &crate::ManagementStore,
    space: &ItemSpaceKey,
    file_item_id: &str,
    member_external_key: &str,
) -> Result<()> {
    let tx = management.begin().await?;
    let result = async {
        let mut after: Option<String> = None;
        loop {
            let page = publication_edges_to(
                &tx,
                space,
                file_item_id,
                ARTIFACT_FILE_RELATION,
                after.as_deref(),
                store::MAX_PAGE,
            )
            .await
            .map_err(storage_item_error)?;
            let full = page.len() == store::MAX_PAGE as usize;
            after = page.last().map(|edge| edge.id.clone());
            for edge in page {
                let parent = publication_item(&tx, space, &edge.parent)
                    .await
                    .map_err(storage_item_error)?;
                let parent_key = parent
                    .as_ref()
                    .and_then(|item| item.properties.get(EXTERNAL_ID_PROPERTY))
                    .and_then(serde_json::Value::as_str);
                if parent_key == Some(member_external_key) {
                    continue;
                }
                if edge.visible {
                    return Err(Error::Conflict);
                }
                if !edge.alive
                    && let Some(other_key) = parent_key
                    && crate::ManagementStore::recently_deleted_excludes_publication_in_transaction(
                        &tx,
                        &space.workspace_id,
                        other_key,
                    )
                    .await?
                {
                    return Err(Error::Conflict);
                }
            }
            if !full {
                return Ok(());
            }
        }
    }
    .await;
    store::finish(tx, result).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use trove_core::library::{
        ItemQuery, ItemQueryScope,
        catalog::{
            ARTIFACT_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
            facts::{IS_PREFERRED, SOURCE_PROVIDER, VARIANT_KEY},
        },
    };
    use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
    use weft_ingest::jobs::{JobKey, publish_job_target};

    fn id() -> String {
        uuid::Uuid::now_v7().to_string()
    }

    struct PublishHarness<'a> {
        root: &'a std::path::Path,
        platform: &'a Arc<weft_storage::Store>,
        files: &'a ManagedFiles,
        jobs: &'a JobStore,
        space: &'a ItemSpaceKey,
    }

    impl PublishHarness<'_> {
        async fn publish(
            &self,
            plugin_id: &str,
            target_id: &str,
            name: &str,
            bytes: &[u8],
            public_metadata: Vec<u8>,
        ) -> (SubmitJob, String) {
            let path = self.root.join(format!("{}-{name}", id()));
            std::fs::write(&path, bytes).unwrap();
            let manifest = self.files.import_file(&path).await.unwrap();
            let file = ItemFile {
                hash: manifest.hash,
                size: manifest.size,
                media_type: "video/mp4".into(),
            };
            let request = SubmitJob {
                key: JobKey {
                    namespace: "trove".into(),
                    command_id: id(),
                },
                publication_scope: format!("scope-{}", id()),
                target_node: self.platform.identity().await.unwrap(),
                plugin_id: plugin_id.into(),
                artifact: "v1".into(),
                space: self.space.clone(),
                parent_item_id: None,
                source: target_id.into(),
                incremental: None,
                expected_root: None,
                name: name.into(),
                max_file_bytes: 1024 * 1024,
            };
            self.jobs.submit(request.clone()).await.unwrap();
            let claim = self
                .jobs
                .claim(&request.key, &request.target_node, "test-worker", 60_000)
                .await
                .unwrap();
            let target = self
                .jobs
                .record_root(
                    &claim,
                    SourceTarget {
                        id: target_id.into(),
                        name: name.into(),
                        version: "v1".into(),
                        size: Some(file.size),
                        directory: false,
                        public_metadata,
                    },
                )
                .await
                .unwrap();
            let stage = format!("{}.part", id());
            self.jobs
                .pin_publication(&claim, &target.key)
                .await
                .unwrap();
            self.jobs
                .start_staging(&claim, &target.key, &stage)
                .await
                .unwrap();
            self.jobs
                .progress(&claim, &target.key, &stage, file.size)
                .await
                .unwrap();
            self.jobs
                .prepare(&claim, &target.key, Some(file.clone()))
                .await
                .unwrap();
            self.jobs
                .sealed(&claim, &target.key, &file.hash, file.size)
                .await
                .unwrap();
            let receipt = publish_job_target(self.platform, &claim, &target.key)
                .await
                .unwrap();
            self.jobs.complete(&claim).await.unwrap();
            (request, receipt.object.item_id)
        }
    }

    #[tokio::test]
    async fn delegated_owner_attributes_catalog_supports_multi_variant_and_blocks_spoofing() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("pub.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let library = Library::local(owner.clone(), "delegation-ws");
        let space = library.space();
        library.catalog().initialize().await.unwrap();

        let alpha_view: ProviderViewSpec = serde_json::from_value(serde_json::json!({
            "id": "alpha",
            "short_code": "al",
            "layout": "creator_flat"
        }))
        .unwrap();
        let delegated = DelegatedPublicationOwner {
            provider: "trove.alpha".into(),
            source_key: Some("alpha:post:42".into()),
            media_key: Some("share:abc123def456".into()),
        };

        let harness = PublishHarness {
            root: dir.path(),
            platform: &platform,
            files: &files,
            jobs: &jobs,
            space: &space,
        };

        // 1. Relay publishes with empty public_metadata -> host attributes Work/Artifact
        //    to verified delegated owner ("trove.alpha" / view "alpha"), NOT "trove.relay".
        let (job1, file1) = harness
            .publish(
                "trove.relay",
                "file:task-1",
                "clip.mp4",
                b"original-video-bytes",
                Vec::new(),
            )
            .await;
        Publications::with_delegated_owner(
            &store,
            &platform,
            Some(alpha_view.clone()),
            Some(delegated.clone()),
        )
        .drain(&library, &jobs, &job1)
        .await
        .unwrap();

        let works = library
            .catalog()
            .lookup(
                Some(WORK_TYPE.into()),
                ExternalId {
                    namespace: "trove.alpha".into(),
                    value: "alpha:post:42".into(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(works.entries.len(), 1);
        let work = library
            .catalog()
            .get(works.entries[0].item.id.clone())
            .await
            .unwrap();
        assert_eq!(work.properties[SOURCE_PROVIDER], "alpha");
        assert_eq!(work.properties["trove:publication_provider"], "trove.alpha");

        let artifacts = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work.summary.id.clone(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(artifacts.entries.len(), 1);
        let artifact_id = artifacts.entries[0].item.id.clone();
        let artifact = library.catalog().get(artifact_id.clone()).await.unwrap();
        assert!(artifact.summary.types.iter().any(|t| t == ARTIFACT_TYPE));
        assert_eq!(artifact.properties[SOURCE_PROVIDER], "alpha");

        // 2. Relay publishes a second variant ("4k", is_preferred = true) with rich
        //    metadata matching the verified delegated owner -> same Artifact gains
        //    a second representation with a distinct isolated File item.
        let variant_meta = serde_json::to_vec(&serde_json::json!({
            "work": {
                "external_id": { "namespace": "trove.alpha", "value": "alpha:post:42" },
                "title": "Alpha Video"
            },
            "media": {
                "external_id": { "namespace": "trove.alpha", "value": "share:abc123def456" },
                "name": "clip-4k.mp4",
                "kind": "video",
                "mime": "video/mp4",
                "variant_key": "4k",
                "is_preferred": true
            }
        }))
        .unwrap();
        let (job2, file2) = harness
            .publish(
                "trove.relay",
                "file:task-2",
                "clip-4k.mp4",
                b"4k-video-bytes-distinct",
                variant_meta,
            )
            .await;
        assert_ne!(file1, file2);
        Publications::with_delegated_owner(
            &store,
            &platform,
            Some(alpha_view.clone()),
            Some(delegated.clone()),
        )
        .drain(&library, &jobs, &job2)
        .await
        .unwrap();

        let reps = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: artifact_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                8,
            )
            .await
            .unwrap();
        assert_eq!(reps.entries.len(), 2);
        assert!(reps.entries.iter().any(|entry| {
            entry.item.id == file1
                && entry.edge.as_ref().unwrap().properties[VARIANT_KEY] == "original"
                && entry.edge.as_ref().unwrap().properties[IS_PREFERRED] == false
        }));
        assert!(reps.entries.iter().any(|entry| {
            entry.item.id == file2
                && entry.edge.as_ref().unwrap().properties[VARIANT_KEY] == "4k"
                && entry.edge.as_ref().unwrap().properties[IS_PREFERRED] == true
        }));

        // 3. Anti-spoofing: delegated relay metadata claiming wrong namespace or wrong
        //    work source_key must fail as InvalidEnvelope without creating records.
        for bad_meta in [
            serde_json::json!({
                "work": { "external_id": { "namespace": "trove.victim", "value": "alpha:post:42" }, "title": "Spoof" },
                "media": { "external_id": { "namespace": "trove.alpha", "value": "share:abc123def456" }, "name": "s.mp4", "kind": "video" }
            }),
            serde_json::json!({
                "work": { "external_id": { "namespace": "trove.alpha", "value": "alpha:post:999" }, "title": "Wrong Work" },
                "media": { "external_id": { "namespace": "trove.alpha", "value": "share:abc123def456" }, "name": "s.mp4", "kind": "video" }
            }),
        ] {
            let (bad_job, _) = harness
                .publish(
                    "trove.relay",
                    "file:spoof",
                    "s.mp4",
                    b"spoof-bytes",
                    serde_json::to_vec(&bad_meta).unwrap(),
                )
                .await;
            assert!(matches!(
                Publications::with_delegated_owner(
                    &store,
                    &platform,
                    Some(alpha_view.clone()),
                    Some(delegated.clone()),
                )
                .drain(&library, &jobs, &bad_job)
                .await,
                Err(ProjectionFailure::InvalidEnvelope(_))
            ));
        }

        // 4. Anti-spoofing: non-delegated plugin claiming another `trove.*` namespace
        //    or reserved `trove:*` namespace is rejected.
        for bad_ns in ["trove.victim", "trove:concept"] {
            let rogue_meta = serde_json::to_vec(&serde_json::json!({
                "work": { "external_id": { "namespace": bad_ns, "value": "post:1" }, "title": "Rogue" },
                "media": { "external_id": { "namespace": "trove.rogue", "value": "m:1" }, "name": "r.mp4", "kind": "video" }
            }))
            .unwrap();
            let (rogue_job, _) = harness
                .publish(
                    "trove.rogue",
                    "file:rogue",
                    "r.mp4",
                    b"rogue-bytes",
                    rogue_meta,
                )
                .await;
            assert!(matches!(
                Publications::new(&store, &platform, None)
                    .drain(&library, &jobs, &rogue_job)
                    .await,
                Err(ProjectionFailure::InvalidEnvelope(_))
            ));
        }

        // 5. Write-ownership isolation: two unrelated works with identical bytes get
        //    separate File items (CAS dedup underneath), while reusing one File item
        //    for an unrelated catalog member is rejected.
        let identical = b"identical-cas-dedup-bytes";
        let meta_w1 = serde_json::to_vec(&serde_json::json!({
            "work": { "external_id": { "namespace": "trove.alpha", "value": "alpha:post:101" }, "title": "W1" },
            "media": { "external_id": { "namespace": "trove.alpha", "value": "m:101" }, "name": "w1.mp4", "kind": "video" }
        }))
        .unwrap();
        let meta_w2 = serde_json::to_vec(&serde_json::json!({
            "work": { "external_id": { "namespace": "trove.alpha", "value": "alpha:post:102" }, "title": "W2" },
            "media": { "external_id": { "namespace": "trove.alpha", "value": "m:102" }, "name": "w2.mp4", "kind": "video" }
        }))
        .unwrap();
        let (job_w1, file_w1) = harness
            .publish("trove.alpha", "t101", "w1.mp4", identical, meta_w1.clone())
            .await;
        let (job_w2, file_w2) = harness
            .publish("trove.alpha", "t102", "w2.mp4", identical, meta_w2.clone())
            .await;
        assert_ne!(file_w1, file_w2);
        Publications::new(&store, &platform, Some(alpha_view.clone()))
            .drain(&library, &jobs, &job_w1)
            .await
            .unwrap();
        Publications::new(&store, &platform, Some(alpha_view))
            .drain(&library, &jobs, &job_w2)
            .await
            .unwrap();

        let key_w1 = PublicationMetadata::parse(&meta_w1)
            .unwrap()
            .member_external_id("trove.alpha")
            .unwrap()
            .key()
            .unwrap();
        let key_w2 = PublicationMetadata::parse(&meta_w2)
            .unwrap()
            .member_external_id("trove.alpha")
            .unwrap()
            .key()
            .unwrap();
        assert!(
            ensure_isolated_file_ownership(&store, &space, &file_w1, &key_w1)
                .await
                .is_ok()
        );
        assert!(matches!(
            ensure_isolated_file_ownership(&store, &space, &file_w1, &key_w2).await,
            Err(Error::Conflict)
        ));

        drop((library, jobs, store));
        files.close().await.unwrap();
        owner.close().await.unwrap();
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}
