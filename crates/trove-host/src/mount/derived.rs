//! Product saved-plan adapter over the mount host's exact retained input.
//! Acquisition, retirement, native publication and refresh belong to MountHost.
use serde::{Serialize, de::DeserializeOwned};
use std::{
    error::Error as _,
    sync::{Arc, Mutex},
};
use trove_core::library::views::{
    DirectoryKey, RetainedView, RetainedViewPlan, ViewEntry, ViewLookupRequest, ViewPageRequest,
    ViewPlan, ViewTarget,
};
use weft_core::{ConnectError, ErrorCode, service::Owner};
use weft_mount_catalog::{
    CatalogError, CatalogResult, DerivedBinding, DerivedDirectory, DerivedEntry, DerivedFuture,
    DerivedMount, DerivedNamespace, DerivedPage, DerivedPlan, DerivedTarget, EntryStamp,
    GenerationPublication, MAX_DERIVED_KEY_BYTES, MAX_DERIVED_PAGE_BYTES, MAX_DERIVED_PLAN_BYTES,
    OccurrenceId,
};
use weft_storage::items::{ItemError, ItemPropertyReadRequest, ItemReadPoint, RetainedItemInput};

mod cache;
#[cfg(test)]
mod tests;

pub const FORMAT: u32 = 1;

/// The caller already owns this Owner. No Store, task, token or registry is opened.
pub struct Namespace {
    owner: Arc<Owner>,
    pages: Mutex<cache::Pages>,
    #[cfg(test)]
    page_hits: std::sync::atomic::AtomicUsize,
}

impl Namespace {
    pub fn new(owner: Arc<Owner>) -> Self {
        Self {
            owner,
            pages: Mutex::new(cache::Pages::default()),
            #[cfg(test)]
            page_hits: Default::default(),
        }
    }

    fn reader(&self, binding: &DerivedBinding) -> CatalogResult<RetainedView> {
        canonical_uuid(&binding.generation_id)?;
        let plan = decode_plan(&binding.plan)?;
        // A page never rebinds to another head, even when the current library changed.
        let saved = RetainedViewPlan::new(plan, binding.input.clone()).map_err(catalog_error)?;
        RetainedView::new(self.owner.clone(), saved).map_err(catalog_error)
    }

    // Same empty retained property read as RetainedViewRead::read_state.
    // Its transaction checks the database, space, epoch, head and durable
    // retention row. A cached result does not own or extend that retention.
    async fn check_retained(&self, input: &RetainedItemInput) -> CatalogResult<()> {
        let space = input.space.clone();
        let request = ItemPropertyReadRequest {
            owners: Vec::new(),
            paths: Vec::new(),
            expected: input.version.clone(),
        };
        let point = ItemReadPoint::Retained(input.clone());
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    let page = store
                        .item_properties_at(&space, &point, &request)
                        .await
                        .map_err(|e| {
                            ConnectError::failed_precondition("retained page input").with_source(e)
                        })?;
                    if page.version != request.expected {
                        return Err(ConnectError::aborted("stale retained page"));
                    }
                    Ok(())
                })
            })
            .await
            .map_err(catalog_error)
    }
}

/// Encode the exact compiled definition, including all QueryRef expansions.
/// `root` may select an affected child group; its key stays stable across inputs.
pub fn saved_plan(plan: &ViewPlan, root: &DirectoryKey) -> CatalogResult<DerivedPlan> {
    plan.node(root).map_err(catalog_error)?;
    let encoded = DerivedPlan {
        format: FORMAT,
        bytes: encode(plan, MAX_DERIVED_PLAN_BYTES)?,
        digest: plan.generation.plan.clone(),
        root: DerivedDirectory {
            key: encode(root, MAX_DERIVED_KEY_BYTES)?,
        },
    };
    decode_plan(&encoded)?;
    Ok(encoded)
}

impl DerivedNamespace for Namespace {
    fn prepare<'a>(
        &'a self,
        encoded: &'a DerivedPlan,
        input: &'a RetainedItemInput,
    ) -> DerivedFuture<'a, DerivedPlan> {
        Box::pin(async move {
            let plan = decode_plan(encoded)?
                .with_input_version(&input.space, &input.version)
                .map_err(catalog_error)?;
            let root: DirectoryKey = decode(&encoded.root.key, MAX_DERIVED_KEY_BYTES)?;
            let reader = RetainedView::new(
                self.owner.clone(),
                RetainedViewPlan::new(plan, input.clone()).map_err(catalog_error)?,
            )
            .map_err(catalog_error)?;
            reader
                .views()
                .map_err(catalog_error)?
                .validate_directory(&reader.saved().plan.definition.identity, &root)
                .await
                .map_err(catalog_error)?;
            let prepared = saved_plan(&reader.saved().plan, &root)?;
            if prepared.digest != encoded.digest || prepared.root != encoded.root {
                return Err(CatalogError::Conflict);
            }
            Ok(prepared)
        })
    }

    fn page<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        after: &'a str,
        limit: u32,
    ) -> DerivedFuture<'a, DerivedPage> {
        Box::pin(async move {
            if !(1..=128).contains(&limit) || after.len() > 4096 {
                return Err(CatalogError::Invalid);
            }
            let cache_key = cache::key(binding, directory, after, limit);
            let cached = cache_key
                .as_deref()
                .and_then(|key| self.pages.lock().ok()?.get(key));
            if let Some(bytes) = cached {
                // Only this adapter's successful, validated pages can get in.
                // The lock is released before decoding and before Owner I/O.
                let result = serde_json::from_slice(&bytes).map_err(|_| CatalogError::Conflict)?;
                self.check_retained(&binding.input).await?;
                #[cfg(test)]
                self.page_hits
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Ok(result);
            }
            let reader = self.reader(binding)?;
            let key = directory_key(&binding.plan, directory)?;
            let plan = &reader.saved().plan;
            let page = reader
                .views()
                .map_err(catalog_error)?
                .page(ViewPageRequest {
                    view: plan.definition.identity.clone(),
                    directory: key,
                    generation: Some(plan.generation.clone()),
                    after: after.into(),
                    limit,
                })
                .await
                .map_err(catalog_error)?;
            let result = DerivedPage {
                entries: page
                    .entries
                    .into_iter()
                    .map(entry)
                    .collect::<CatalogResult<_>>()?,
                through: page.through,
                has_more: page.has_more,
            };
            if result.entries.len() > limit as usize
                || (result.has_more && (result.through.is_empty() || result.through == after))
            {
                return Err(CatalogError::Conflict);
            }
            let bytes = encode(&result, MAX_DERIVED_PAGE_BYTES)?;
            if let Some(key) = cache_key
                && let Ok(mut pages) = self.pages.lock()
            {
                pages.insert(key, bytes, result.entries.len());
            }
            Ok(result)
        })
    }

    fn lookup<'a>(
        &'a self,
        binding: &'a DerivedBinding,
        directory: &'a DerivedDirectory,
        name: &'a str,
    ) -> DerivedFuture<'a, Option<DerivedEntry>> {
        Box::pin(async move {
            if name.is_empty() || name.len() > 255 || name.contains(['/', '\0']) {
                return Err(CatalogError::Invalid);
            }
            let reader = self.reader(binding)?;
            let key = directory_key(&binding.plan, directory)?;
            let plan = &reader.saved().plan;
            reader
                .views()
                .map_err(catalog_error)?
                .lookup(ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: key,
                    generation: plan.generation.clone(),
                    name: name.into(),
                })
                .await
                .map_err(catalog_error)?
                .entry
                .map(entry)
                .transpose()
        })
    }
}

/// Product publication uses the shared host's acquisition, immutable generation
/// and single-link publisher. This does not implement an alternative OS protocol.
pub async fn publish(
    mount: &weft_file_host::mount::MountHost,
    request: Publication,
) -> weft_file_host::Result<GenerationPublication> {
    mount
        .publish_derived(
            request.operation_id,
            DerivedMount {
                boundary_id: request.boundary_id,
                parent: request.parent,
                name: request.name,
                plan: saved_plan(&request.plan, &request.directory)?,
            },
            request.expected,
        )
        .await
}

pub struct Publication {
    pub operation_id: String,
    pub boundary_id: String,
    pub parent: OccurrenceId,
    pub name: String,
    pub plan: ViewPlan,
    pub directory: DirectoryKey,
    pub expected: Option<EntryStamp>,
}

fn decode_plan(encoded: &DerivedPlan) -> CatalogResult<ViewPlan> {
    encoded.validate()?;
    if encoded.format != FORMAT {
        return Err(CatalogError::Unsupported);
    }
    let plan: ViewPlan = decode(&encoded.bytes, MAX_DERIVED_PLAN_BYTES)?;
    // Pure validation; with_input_version never reads the current library.
    plan.with_input_version(
        &plan.root.library,
        &weft_storage::items::ItemReadVersion {
            epoch: plan.generation.epoch.clone(),
            change_head: plan.generation.change_head,
        },
    )
    .map_err(catalog_error)?;
    if encoded.digest != plan.generation.plan {
        return Err(CatalogError::Conflict);
    }
    let root: DirectoryKey = decode(&encoded.root.key, MAX_DERIVED_KEY_BYTES)?;
    plan.node(&root).map_err(catalog_error)?;
    Ok(plan)
}

fn directory_key(plan: &DerivedPlan, encoded: &DerivedDirectory) -> CatalogResult<DirectoryKey> {
    let root: DirectoryKey = decode(&plan.root.key, MAX_DERIVED_KEY_BYTES)?;
    let key: DirectoryKey = decode(&encoded.key, MAX_DERIVED_KEY_BYTES)?;
    decode_plan(plan)?
        .validate_descendant(&root, &key)
        .map_err(catalog_error)?;
    Ok(key)
}

fn entry(value: ViewEntry) -> CatalogResult<DerivedEntry> {
    let target = match value.target {
        ViewTarget::Directory { key } => DerivedTarget::Directory(DerivedDirectory {
            key: encode(&key, MAX_DERIVED_KEY_BYTES)?,
        }),
        ViewTarget::File { item } => {
            canonical_uuid(&item.id)?;
            DerivedTarget::File {
                canonical_item_id: item.id,
                file: item.file.ok_or(CatalogError::NotFile)?,
            }
        }
    };
    Ok(DerivedEntry {
        identity: encode(&value.identity, MAX_DERIVED_KEY_BYTES)?,
        name: value.name,
        target,
    })
}

fn encode(value: &impl Serialize, max: usize) -> CatalogResult<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| CatalogError::Invalid)?;
    if bytes.len() > max {
        return Err(CatalogError::Capacity);
    }
    Ok(bytes)
}

fn decode<T: DeserializeOwned + Serialize>(bytes: &[u8], max: usize) -> CatalogResult<T> {
    if bytes.is_empty() {
        return Err(CatalogError::Invalid);
    }
    if bytes.len() > max {
        return Err(CatalogError::Capacity);
    }
    let value: T = serde_json::from_slice(bytes).map_err(|_| CatalogError::Invalid)?;
    if encode(&value, max)? != bytes {
        return Err(CatalogError::Invalid);
    }
    Ok(value)
}

fn canonical_uuid(id: &str) -> CatalogResult<()> {
    if uuid::Uuid::parse_str(id).is_ok_and(|value| value.to_string() == id) {
        Ok(())
    } else {
        Err(CatalogError::Invalid)
    }
}

fn catalog_error(error: ConnectError) -> CatalogError {
    let mut source = error.source();
    while let Some(cause) = source {
        if let Some(item) = cause.downcast_ref::<ItemError>() {
            return CatalogError::Item(item.clone());
        }
        source = cause.source();
    }
    match error.code {
        ErrorCode::InvalidArgument => CatalogError::Invalid,
        ErrorCode::NotFound => CatalogError::NotFound,
        ErrorCode::ResourceExhausted => CatalogError::Capacity,
        ErrorCode::Unimplemented => CatalogError::Unsupported,
        ErrorCode::Aborted => CatalogError::StaleDirectory,
        ErrorCode::Unavailable | ErrorCode::Canceled => CatalogError::Closed,
        _ => CatalogError::Conflict,
    }
}
