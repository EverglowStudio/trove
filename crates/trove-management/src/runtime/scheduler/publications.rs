use super::{ProjectionFailure, Result, storage, store};
use crate::{
    Error, JobProgressStream,
    external::DelegatedPublicationOwner,
    recently_deleted::ownership::{LogicalFileOwner, target_variant_key},
};
use std::{collections::BTreeMap, collections::BTreeSet, time::Duration};
use trove_core::library::{
    ItemFile, Library,
    catalog::{
        ExternalId,
        normalize::normalize_mime,
        projection::{PublicationMetadata, PublishedFile},
    },
    views::ProviderViewSpec,
};
use weft_ingest::jobs::{
    JobRecord, JobSnapshot, JobState, JobStore, SourceTarget, SubmitJob, TargetCheckpoint,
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
                let (work_key, member_key) = match (
                    public.work_external_id().key(),
                    public
                        .member_external_id(effective_provider)
                        .and_then(|id| id.key()),
                ) {
                    (Ok(work_key), Ok(member_key)) => (work_key, member_key),
                    (Err(error), _) | (_, Err(error)) => {
                        self.invalid.insert(
                            after.clone(),
                            super::super::subscriptions::catalog_error(error),
                        );
                        continue;
                    }
                };
                let variant_key = target_variant_key(&target.source.public_metadata);
                let logical_owner = LogicalFileOwner {
                    source_provider: effective_provider.to_owned(),
                    work_key,
                    member_key,
                    variant_key: variant_key.clone(),
                };
                if let Err(error) = self
                    .management
                    .reserve_file_ownership(
                        &library.space(),
                        Some(&receipt.object.reference),
                        &receipt.object.item_id,
                        &logical_owner,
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
                            &variant_key,
                            None,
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
        if let Some(expected_media_key) = owner.media_key.as_deref()
            && parsed.media.external_id.value != expected_media_key
        {
            return Err(Error::Invalid(
                "delegated publication media identity does not match verified selection owner",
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
        let target_id = delegated_owner
            .and_then(|owner| owner.media_key.as_deref())
            .unwrap_or(&source.id);
        let metadata = PublicationMetadata::from_target(
            effective_provider,
            target_id,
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

/// Resolve and validate the canonical logical owner `(source_provider, work_key, member_key, variant_key)`
/// BEFORE bytes are staged or committed to Weft's publication ledger.
pub(crate) fn resolve_target_owner(
    request_plugin_id: &str,
    delegated_owner: Option<&DelegatedPublicationOwner>,
    source: &SourceTarget,
) -> Result<LogicalFileOwner> {
    let placeholder = ItemFile {
        hash: String::new(),
        size: source.size.unwrap_or(0),
        media_type: String::new(),
    };
    let (effective_provider, public) = resolve_target_publication(
        request_plugin_id,
        delegated_owner,
        source,
        &placeholder,
        None,
    )?;
    let work_key = public
        .work_external_id()
        .key()
        .map_err(super::super::subscriptions::catalog_error)?;
    let member_key = public
        .member_external_id(effective_provider)
        .and_then(|id| id.key())
        .map_err(super::super::subscriptions::catalog_error)?;
    let variant_key = target_variant_key(&source.public_metadata);
    Ok(LogicalFileOwner {
        source_provider: effective_provider.to_owned(),
        work_key,
        member_key,
        variant_key,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        api::{PublicationFile, TrashMember, TrashMemberRequest, TrashOrigin},
        recently_deleted::{SUBSCRIBED_MEMBER_EXCLUSION, TrashScope},
    };
    use std::sync::Arc;
    use trove_core::library::{
        ItemContentKind, ItemMutation, ItemQuery, ItemQueryScope,
        catalog::{
            ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
            facts::{IS_PREFERRED, SOURCE_PROVIDER, VARIANT_KEY},
        },
        views::{DirectoryKey, presets::DATE_TYPE_VIEW},
    };
    use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
    use weft_ingest::jobs::{
        DiscoveryPage, IncrementalDiscovery, JobError, JobKey, publish_job_target,
    };
    use weft_storage::items::ItemSpaceKey;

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

        // 3. Anti-spoofing: delegated relay metadata claiming wrong namespace, wrong
        //    work source_key, or wrong media_key within the same Work (cross-artifact
        //    hijacking) must fail as InvalidEnvelope without creating records.
        for bad_meta in [
            serde_json::json!({
                "work": { "external_id": { "namespace": "trove.victim", "value": "alpha:post:42" }, "title": "Spoof" },
                "media": { "external_id": { "namespace": "trove.alpha", "value": "share:abc123def456" }, "name": "s.mp4", "kind": "video" }
            }),
            serde_json::json!({
                "work": { "external_id": { "namespace": "trove.alpha", "value": "alpha:post:999" }, "title": "Wrong Work" },
                "media": { "external_id": { "namespace": "trove.alpha", "value": "share:abc123def456" }, "name": "s.mp4", "kind": "video" }
            }),
            serde_json::json!({
                "work": { "external_id": { "namespace": "trove.alpha", "value": "alpha:post:42" }, "title": "Same Work Hijack" },
                "media": {
                    "external_id": { "namespace": "trove.alpha", "value": "share:different-artifact" },
                    "name": "hijack.mp4",
                    "kind": "video",
                    "is_preferred": true
                }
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
        // Confirm the cross-artifact hijack attempt created no second Artifact on Work 42.
        let post_hijack_artifacts = library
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
                8,
            )
            .await
            .unwrap();
        assert_eq!(post_hijack_artifacts.entries.len(), 1);
        assert_eq!(post_hijack_artifacts.entries[0].item.id, artifact_id);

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

        let parsed_w1 = PublicationMetadata::parse(&meta_w1).unwrap();
        let owner_w1 = LogicalFileOwner {
            source_provider: "trove.alpha".into(),
            work_key: parsed_w1.work_external_id().key().unwrap(),
            member_key: parsed_w1
                .member_external_id("trove.alpha")
                .unwrap()
                .key()
                .unwrap(),
            variant_key: "original".into(),
        };
        let parsed_w2 = PublicationMetadata::parse(&meta_w2).unwrap();
        let owner_w2 = LogicalFileOwner {
            source_provider: "trove.alpha".into(),
            work_key: parsed_w2.work_external_id().key().unwrap(),
            member_key: parsed_w2
                .member_external_id("trove.alpha")
                .unwrap()
                .key()
                .unwrap(),
            variant_key: "original".into(),
        };
        assert!(
            store
                .reserve_file_ownership(&space, None, &file_w1, &owner_w1)
                .await
                .is_ok()
        );
        assert!(matches!(
            store
                .reserve_file_ownership(&space, None, &file_w1, &owner_w2)
                .await,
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

    #[tokio::test]
    async fn pre_set_file_ownership_guard_blocks_cross_member_byte_overwrite_and_concurrent_unbound_race()
     {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("ownership.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let library = Library::local(owner.clone(), "ownership-ws");
        let space = library.space();
        library.catalog().initialize().await.unwrap();

        let shared_scope = format!("shared-scope-{}", id());
        let meta_a = serde_json::to_vec(&serde_json::json!({
            "work": { "external_id": { "namespace": "trove.alpha", "value": "post:a" }, "title": "Work A" },
            "media": { "external_id": { "namespace": "trove.alpha", "value": "media:a" }, "name": "a.mp4", "kind": "video" }
        }))
        .unwrap();
        let meta_b = serde_json::to_vec(&serde_json::json!({
            "work": { "external_id": { "namespace": "trove.alpha", "value": "post:b" }, "title": "Work B" },
            "media": { "external_id": { "namespace": "trove.alpha", "value": "media:b" }, "name": "b.mp4", "kind": "video" }
        }))
        .unwrap();

        // 1. Publish Member A into `(shared_scope, target_id = "slot-1")` via incremental job.
        let path_a = dir.path().join("a.mp4");
        std::fs::write(&path_a, b"member-a-original-bytes").unwrap();
        let man_a = files.import_file(&path_a).await.unwrap();
        let file_a = ItemFile {
            hash: man_a.hash.clone(),
            size: man_a.size,
            media_type: "video/mp4".into(),
        };
        let req_a = SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
            publication_scope: shared_scope.clone(),
            target_node: platform.identity().await.unwrap(),
            plugin_id: "trove.alpha".into(),
            artifact: "v1".into(),
            space: space.clone(),
            parent_item_id: None,
            source: "sub-root".into(),
            incremental: Some(IncrementalDiscovery::Initial),
            expected_root: None,
            name: "sub".into(),
            max_file_bytes: 1024 * 1024,
        };
        jobs.submit(req_a.clone()).await.unwrap();
        let claim_a = jobs
            .claim(&req_a.key, &req_a.target_node, "w", 60_000)
            .await
            .unwrap()
            .with_target_exclusion(SUBSCRIBED_MEMBER_EXCLUSION);
        let root_a = jobs
            .record_root(
                &claim_a,
                SourceTarget {
                    id: "sub-root".into(),
                    name: "sub".into(),
                    version: "v1".into(),
                    size: None,
                    directory: true,
                    public_metadata: Vec::new(),
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim_a, &root_a.key).await.unwrap();
        jobs.prepare(&claim_a, &root_a.key, None).await.unwrap();
        publish_job_target(&platform, &claim_a, &root_a.key)
            .await
            .unwrap();
        let target_a = &jobs
            .record_page(
                &claim_a,
                &root_a.key,
                &[],
                DiscoveryPage {
                    targets: &[SourceTarget {
                        id: "slot-1".into(),
                        name: "a.mp4".into(),
                        version: "v1".into(),
                        size: Some(file_a.size),
                        directory: false,
                        public_metadata: meta_a.clone(),
                    }],
                    ..Default::default()
                },
            )
            .await
            .unwrap()[0];
        let stage_a = format!("{}.part", id());
        jobs.pin_publication(&claim_a, &target_a.key).await.unwrap();
        jobs.start_staging(&claim_a, &target_a.key, &stage_a)
            .await
            .unwrap();
        jobs.progress(&claim_a, &target_a.key, &stage_a, file_a.size)
            .await
            .unwrap();
        jobs.prepare(&claim_a, &target_a.key, Some(file_a.clone()))
            .await
            .unwrap();
        jobs.sealed(&claim_a, &target_a.key, &file_a.hash, file_a.size)
            .await
            .unwrap();
        let receipt_a = publish_job_target(&platform, &claim_a, &target_a.key)
            .await
            .unwrap();
        jobs.complete(&claim_a).await.unwrap();
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req_a)
            .await
            .unwrap();

        // 2. A second job reusing `(shared_scope, target_id = "slot-1")` with different bytes
        //    for Member B MUST fail closed BEFORE `SetFile` replaces Member A's File bytes.
        let path_b = dir.path().join("b.mp4");
        std::fs::write(&path_b, b"member-b-hijack-replacement-bytes").unwrap();
        let man_b = files.import_file(&path_b).await.unwrap();
        let file_b = ItemFile {
            hash: man_b.hash.clone(),
            size: man_b.size,
            media_type: "video/mp4".into(),
        };
        let hijack_source = SourceTarget {
            id: "slot-1".into(),
            // Keep the exact same filename so `weft-ingest`'s placement baseline matches;
            // ONLY our pre-`SetFile` ownership guard can prevent cross-member byte replacement.
            name: "a.mp4".into(),
            version: "v2".into(),
            size: Some(file_b.size),
            directory: false,
            public_metadata: meta_b.clone(),
        };
        let req_b = SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
            publication_scope: shared_scope.clone(),
            target_node: platform.identity().await.unwrap(),
            plugin_id: "trove.alpha".into(),
            artifact: "v1".into(),
            space: space.clone(),
            parent_item_id: None,
            source: "sub-root".into(),
            incremental: Some(IncrementalDiscovery::Initial),
            expected_root: None,
            name: "sub".into(),
            max_file_bytes: 1024 * 1024,
        };
        // Pre-ingest `reserve_publication_owner` gate (used by external/expected_root paths) fails closed.
        assert!(matches!(
            store
                .reserve_publication_owner(&jobs, &req_b, None, &hijack_source)
                .await,
            Err(Error::Conflict)
        ));
        // Incremental `SUBSCRIBED_MEMBER_EXCLUSION` gate inside `publish_job_target` ALSO fails
        // closed with `JobError::Conflict` before `SetFile` executes.
        jobs.submit(req_b.clone()).await.unwrap();
        let claim_b = jobs
            .claim(&req_b.key, &req_b.target_node, "w", 60_000)
            .await
            .unwrap()
            .with_target_exclusion(SUBSCRIBED_MEMBER_EXCLUSION);
        let root_b = jobs
            .record_root(
                &claim_b,
                SourceTarget {
                    id: "sub-root".into(),
                    name: "sub".into(),
                    version: "v2".into(),
                    size: None,
                    directory: true,
                    public_metadata: Vec::new(),
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim_b, &root_b.key).await.unwrap();
        jobs.prepare(&claim_b, &root_b.key, None).await.unwrap();
        publish_job_target(&platform, &claim_b, &root_b.key)
            .await
            .unwrap();
        let target_b = &jobs
            .record_page(
                &claim_b,
                &root_b.key,
                &[],
                DiscoveryPage {
                    targets: &[hijack_source],
                    ..Default::default()
                },
            )
            .await
            .unwrap()[0];
        let stage_b = format!("{}.part", id());
        jobs.pin_publication(&claim_b, &target_b.key).await.unwrap();
        jobs.start_staging(&claim_b, &target_b.key, &stage_b)
            .await
            .unwrap();
        jobs.progress(&claim_b, &target_b.key, &stage_b, file_b.size)
            .await
            .unwrap();
        jobs.prepare(&claim_b, &target_b.key, Some(file_b.clone()))
            .await
            .unwrap();
        jobs.sealed(&claim_b, &target_b.key, &file_b.hash, file_b.size)
            .await
            .unwrap();
        assert!(matches!(
            publish_job_target(&platform, &claim_b, &target_b.key).await,
            Err(JobError::Conflict)
        ));
        // Member A's File item MUST still hold Member A's original bytes untouched.
        let file_a_after = library.get(receipt_a.object.item_id.clone()).await.unwrap();
        assert_eq!(file_a_after.summary.file.as_ref(), Some(&file_a));

        // 3. Concurrent reservation race on an unbound File item: strictly ONE logical owner wins.
        let unbound_id = library
            .apply(
                id(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "u".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "unbound.mp4".into(),
                    properties: Default::default(),
                    file: Some(file_b),
                }],
            )
            .await
            .unwrap()
            .created_items["u"]
            .clone();
        let parsed_a = PublicationMetadata::parse(&meta_a).unwrap();
        let parsed_b = PublicationMetadata::parse(&meta_b).unwrap();
        let owner_a = LogicalFileOwner {
            source_provider: "trove.alpha".into(),
            work_key: parsed_a.work_external_id().key().unwrap(),
            member_key: parsed_a
                .member_external_id("trove.alpha")
                .unwrap()
                .key()
                .unwrap(),
            variant_key: "original".into(),
        };
        let owner_b = LogicalFileOwner {
            source_provider: "trove.alpha".into(),
            work_key: parsed_b.work_external_id().key().unwrap(),
            member_key: parsed_b
                .member_external_id("trove.alpha")
                .unwrap()
                .key()
                .unwrap(),
            variant_key: "original".into(),
        };
        let (r1, r2) = tokio::join!(
            store.reserve_file_ownership(&space, None, &unbound_id, &owner_a),
            store.reserve_file_ownership(&space, None, &unbound_id, &owner_b),
        );
        assert_eq!(
            [r1.is_ok(), r2.is_ok()]
                .into_iter()
                .filter(|ok| *ok)
                .count(),
            1
        );
        assert_eq!(
            [
                matches!(r1, Err(Error::Conflict)),
                matches!(r2, Err(Error::Conflict))
            ]
            .into_iter()
            .filter(|c| *c)
            .count(),
            1
        );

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

    #[tokio::test]
    async fn secondary_variant_deletion_suppresses_only_deleted_variant_while_original_continues_updating()
     {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            dir.path().join("variant-suppression.db").display()
        );
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = crate::ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let jobs = JobStore::new(&platform);
        let workspace = "variant-suppression-ws";
        let library = Library::local(owner.clone(), workspace);
        let space = library.space();
        let scope = TrashScope::library_owner(workspace).unwrap();
        library.catalog().initialize().await.unwrap();

        let sub_scope = format!("sub-scope-{}", id());
        let meta_variant = |title: &str, variant: &str, name: &str| {
            serde_json::to_vec(&serde_json::json!({
                "work": { "external_id": { "namespace": "trove.alpha", "value": "post:mv1" }, "title": title },
                "media": {
                    "external_id": { "namespace": "trove.alpha", "value": "media:mv1" },
                    "name": name,
                    "kind": "video",
                    "mime": "video/mp4",
                    "variant_key": variant,
                    "is_preferred": variant == "original"
                }
            }))
            .unwrap()
        };

        let import = |name: &str, bytes: &[u8]| {
            let p = dir.path().join(format!("{}-{name}", id()));
            std::fs::write(&p, bytes).unwrap();
            p
        };

        // Helper to publish one incremental target under `sub_scope` with `SUBSCRIBED_MEMBER_EXCLUSION`.
        let publish_sub =
            |target_id: &str, version: &str, name: &str, bytes: &[u8], meta: Vec<u8>| {
                let p = import(name, bytes);
                let sub_scope = sub_scope.clone();
                let space = space.clone();
                let target_id = target_id.to_owned();
                let version = version.to_owned();
                let name = name.to_owned();
                let platform = platform.clone();
                let files = &files;
                let jobs = &jobs;
                async move {
                    let man = files.import_file(&p).await.unwrap();
                    let f = ItemFile {
                        hash: man.hash,
                        size: man.size,
                        media_type: "video/mp4".into(),
                    };
                    let req = SubmitJob {
                        key: JobKey {
                            namespace: "trove".into(),
                            command_id: id(),
                        },
                        publication_scope: sub_scope,
                        target_node: platform.identity().await.unwrap(),
                        plugin_id: "trove.alpha".into(),
                        artifact: "v1".into(),
                        space,
                        parent_item_id: None,
                        source: "root".into(),
                        incremental: Some(IncrementalDiscovery::Initial),
                        expected_root: None,
                        name: "sub".into(),
                        max_file_bytes: 1024 * 1024,
                    };
                    jobs.submit(req.clone()).await.unwrap();
                    let claim = jobs
                        .claim(&req.key, &req.target_node, "w", 60_000)
                        .await
                        .unwrap()
                        .with_target_exclusion(SUBSCRIBED_MEMBER_EXCLUSION);
                    let root = jobs
                        .record_root(
                            &claim,
                            SourceTarget {
                                id: "root".into(),
                                name: "sub".into(),
                                version: version.clone(),
                                size: None,
                                directory: true,
                                public_metadata: Vec::new(),
                            },
                        )
                        .await
                        .unwrap();
                    jobs.pin_publication(&claim, &root.key).await.unwrap();
                    jobs.prepare(&claim, &root.key, None).await.unwrap();
                    publish_job_target(&platform, &claim, &root.key)
                        .await
                        .unwrap();
                    let target = &jobs
                        .record_page(
                            &claim,
                            &root.key,
                            &[],
                            DiscoveryPage {
                                targets: &[SourceTarget {
                                    id: target_id,
                                    name: name.clone(),
                                    version,
                                    size: Some(f.size),
                                    directory: false,
                                    public_metadata: meta,
                                }],
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap()[0];
                    if jobs.exclude_if_needed(&claim, target).await.unwrap() {
                        jobs.complete(&claim).await.unwrap();
                        return (req, f, None);
                    }
                    let stage = format!("{}.part", id());
                    jobs.pin_publication(&claim, &target.key).await.unwrap();
                    jobs.start_staging(&claim, &target.key, &stage)
                        .await
                        .unwrap();
                    jobs.progress(&claim, &target.key, &stage, f.size)
                        .await
                        .unwrap();
                    jobs.prepare(&claim, &target.key, Some(f.clone()))
                        .await
                        .unwrap();
                    jobs.sealed(&claim, &target.key, &f.hash, f.size)
                        .await
                        .unwrap();
                    let receipt = publish_job_target(&platform, &claim, &target.key)
                        .await
                        .unwrap();
                    jobs.complete(&claim).await.unwrap();
                    (req, f, Some(receipt.object.item_id))
                }
            };

        // 1. Publish both "original" and "1080p" onto the same Artifact.
        let (req_orig, file_orig, orig_id) = publish_sub(
            "t-orig",
            "v1",
            "clip.mp4",
            b"orig-v1-bytes",
            meta_variant("Clip V1", "original", "clip.mp4"),
        )
        .await;
        let orig_id = orig_id.unwrap();
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req_orig)
            .await
            .unwrap();
        let (req_1080, file_1080, id_1080) = publish_sub(
            "t-1080",
            "v1",
            "clip-1080p.mp4",
            b"1080p-v1-bytes",
            meta_variant("Clip V1", "1080p", "clip-1080p.mp4"),
        )
        .await;
        let id_1080 = id_1080.unwrap();
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req_1080)
            .await
            .unwrap();

        let work_id = library
            .catalog()
            .lookup(
                Some(WORK_TYPE.into()),
                ExternalId {
                    namespace: "trove.alpha".into(),
                    value: "post:mv1".into(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        let art_id = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.clone(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap()
            .entries[0]
            .item
            .id
            .clone();
        let reps = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: art_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                8,
            )
            .await
            .unwrap()
            .entries;
        assert_eq!(reps.len(), 2);
        let binding_1080 = reps
            .iter()
            .find(|e| e.item.id == id_1080)
            .unwrap()
            .edge
            .as_ref()
            .unwrap()
            .id
            .clone();
        let binding_orig = reps
            .iter()
            .find(|e| e.item.id == orig_id)
            .unwrap()
            .edge
            .as_ref()
            .unwrap()
            .id
            .clone();

        // 2. Delete ONLY the secondary "1080p" representation (non-last binding).
        let now = 1_796_227_200_000_i64;
        let trash_1080 = store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: id(),
                    member: Some(TrashMember {
                        work_id: work_id.clone(),
                        artifact_id: art_id.clone(),
                        binding_id: binding_1080,
                        file_id: id_1080,
                        file: Some(PublicationFile {
                            hash: file_1080.hash.clone(),
                            size: file_1080.size,
                            media_type: file_1080.media_type.clone(),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "clip-1080p.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: space.clone(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(now),
            )
            .await
            .unwrap();
        assert!(library.get(art_id.clone()).await.unwrap().summary.alive);

        // 3. Secondary "1080p" IS suppressed by SUBSCRIBED_MEMBER_EXCLUSION.
        let (_, _, skipped_1080) = publish_sub(
            "t-1080",
            "v2",
            "clip-1080p.mp4",
            b"1080p-v2-bytes",
            meta_variant("Clip V2", "1080p", "clip-1080p.mp4"),
        )
        .await;
        assert!(skipped_1080.is_none());

        // 4. Original variant CONTINUES updating cleanly (both while 1080p is RECOVERABLE and after EXPIRED).
        let (req_orig_v2, file_orig_v2, orig_v2_id) = publish_sub(
            "t-orig",
            "v2",
            "clip.mp4",
            b"orig-v2-updated-bytes",
            meta_variant("Clip V2 Updated", "original", "clip.mp4"),
        )
        .await;
        assert_eq!(orig_v2_id.as_deref(), Some(orig_id.as_str()));
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req_orig_v2)
            .await
            .unwrap();
        assert_eq!(
            library.get(work_id.clone()).await.unwrap().summary.title,
            "Clip V2 Updated"
        );
        assert_eq!(
            library
                .get(orig_id.clone())
                .await
                .unwrap()
                .summary
                .file
                .as_ref(),
            Some(&file_orig_v2)
        );

        // Expire the deleted 1080p entry; original MUST still update while 1080p remains suppressed.
        let past_expiry = trash_1080.expires_at_ms + 1;
        store
            .expire_recently_deleted_at_for_test(past_expiry)
            .await
            .unwrap();
        let (_, _, still_skipped_1080) = publish_sub(
            "t-1080",
            "v3",
            "clip-1080p.mp4",
            b"1080p-v3-bytes",
            meta_variant("Clip V3", "1080p", "clip-1080p.mp4"),
        )
        .await;
        assert!(still_skipped_1080.is_none());
        let (req_orig_v3, file_orig_v3, orig_v3_id) = publish_sub(
            "t-orig",
            "v3",
            "clip.mp4",
            b"orig-v3-after-expiry-bytes",
            meta_variant("Clip V3 After Expiry", "original", "clip.mp4"),
        )
        .await;
        assert_eq!(orig_v3_id.as_deref(), Some(orig_id.as_str()));
        Publications::new(&store, &platform, None)
            .drain(&library, &jobs, &req_orig_v3)
            .await
            .unwrap();
        assert_eq!(
            library.get(work_id.clone()).await.unwrap().summary.title,
            "Clip V3 After Expiry"
        );
        assert_ne!(file_orig.hash, file_orig_v3.hash);

        // 5. Deleting the LAST remaining binding ("original") engages whole-member wildcard suppression,
        //    suppressing "original", "1080p", AND any new variant ("4k").
        store
            .delete_member(
                &platform,
                &scope,
                TrashMemberRequest {
                    workspace_id: workspace.into(),
                    command_id: id(),
                    member: Some(TrashMember {
                        work_id: work_id.clone(),
                        artifact_id: art_id.clone(),
                        binding_id: binding_orig,
                        file_id: orig_id,
                        file: Some(PublicationFile {
                            hash: file_orig_v3.hash.clone(),
                            size: file_orig_v3.size,
                            media_type: file_orig_v3.media_type.clone(),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: 1,
                        name: "clip.mp4".into(),
                        parent_json: serde_json::to_vec(&DirectoryKey {
                            library: space.clone(),
                            view: DATE_TYPE_VIEW.into(),
                            node: "fixture".into(),
                            groups: Vec::new(),
                        })
                        .unwrap(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                || Ok(past_expiry + 10),
            )
            .await
            .unwrap();
        assert!(!library.get(art_id).await.unwrap().summary.alive);
        let (_, _, skipped_4k) = publish_sub(
            "t-4k",
            "v1",
            "clip-4k.mp4",
            b"4k-blocked-bytes",
            meta_variant("Clip V4", "4k", "clip-4k.mp4"),
        )
        .await;
        assert!(skipped_4k.is_none());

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
