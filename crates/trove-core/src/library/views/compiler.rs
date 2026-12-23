//! Checked reads from the live Owner or a pinned Item projection.
use super::{backend::QueryRead, read::ViewReadState, *};
use crate::library::{ItemList, ItemQuery, ItemSpaceKey};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use weft_core::{
    ConnectError,
    items::*,
    service::{Owner, StorageFuture},
};
use weft_storage::{ItemReadSnapshot, Store};

// Work and Artifact fields used by name_facts, creator selection and
// collision ordering. Binding witnesses carry their own edge properties.
const REPRESENTATION_PATHS: [&str; 10] = {
    use crate::library::catalog::facts::*;
    [
        SOURCE_REL_PATH,
        SOURCE_PROVIDER,
        SOURCE_HOST,
        MEDIA_MIME,
        MEDIA_ROLE,
        PAGE_ORDINAL,
        VARIANT_KEY,
        PRESENTATION_FACTS,
        DATE_FACTS,
        TimeField::FirstImport.property(),
    ]
};

const MAX_PINNED_COUNTS: usize = 512;
const MAX_PINNED_HYDRATION: usize = 4096;

type SummaryCacheKey = (String, String, String);
type PropertyCacheKey = ([u8; 32], bool, String);
type RelatedCacheKey = ([u8; 32], String);

#[derive(Default)]
struct HydrationCache {
    summaries: Mutex<HashMap<SummaryCacheKey, ItemSummary>>,
    properties: Mutex<HashMap<PropertyCacheKey, Vec<ItemPropertyReadValue>>>,
    related: Mutex<HashMap<RelatedCacheKey, ItemFirstRelated>>,
}

/// Reusable per-generation count and hydration cache shared across directory
/// pages compiled for one `(space, ItemReadVersion)` input.
#[derive(Default)]
pub struct ViewCompilationCache {
    counts: Mutex<HashMap<[u8; 32], DateCount>>,
    hydration: HydrationCache,
}

/// Adaptive parent counts and repeated work/creator hydration reads are shared
/// across descendants compiled from one immutable pinned Item snapshot.
pub struct ViewReadSnapshot {
    reads: Arc<ItemReadSnapshot>,
    cache: ViewCompilationCache,
}

impl ViewReadSnapshot {
    pub fn new(reads: ItemReadSnapshot) -> Self {
        Self {
            reads: Arc::new(reads),
            cache: ViewCompilationCache::default(),
        }
    }

    pub fn items(&self) -> &ItemReadSnapshot {
        &self.reads
    }
}

pub struct ViewCompiler<'a> {
    source: ReadFrom<'a>,
    state: ViewReadState,
    counts: Option<&'a Mutex<HashMap<[u8; 32], DateCount>>>,
    hydration: Option<&'a HydrationCache>,
}

enum ReadFrom<'a> {
    Owner(Arc<Owner>),
    Snapshot(&'a ItemReadSnapshot),
    Pinned(Arc<ItemReadSnapshot>),
}

impl<'a> ViewCompiler<'a> {
    pub fn new(owner: Arc<Owner>, space: ItemSpaceKey, version: ItemReadVersion) -> Self {
        Self {
            source: ReadFrom::Owner(owner),
            state: ViewReadState { space, version },
            counts: None,
            hydration: None,
        }
    }

    /// Compile against live `Owner` reads (no pinned SQLite read transaction)
    /// while sharing in-memory parent-count and work/author hydration caches
    /// across directories of one `(space, version)` generation.
    pub fn with_cache(
        owner: Arc<Owner>,
        space: ItemSpaceKey,
        version: ItemReadVersion,
        cache: &'a ViewCompilationCache,
    ) -> Self {
        Self {
            counts: Some(&cache.counts),
            hydration: Some(&cache.hydration),
            ..Self::new(owner, space, version)
        }
    }

    pub fn pinned(reads: &'a ItemReadSnapshot, space: ItemSpaceKey) -> Self {
        Self {
            source: ReadFrom::Snapshot(reads),
            state: ViewReadState {
                space,
                version: reads.version().clone(),
            },
            counts: None,
            hydration: None,
        }
    }

    pub fn pinned_for_compilation(snapshot: &'a ViewReadSnapshot, space: ItemSpaceKey) -> Self {
        Self {
            source: ReadFrom::Pinned(Arc::clone(&snapshot.reads)),
            state: ViewReadState {
                space,
                version: snapshot.reads.version().clone(),
            },
            counts: Some(&snapshot.cache.counts),
            hydration: Some(&snapshot.cache.hydration),
        }
    }

    pub fn views(&self, plan: &ViewPlan) -> Result<Views<'_, Self>, ConnectError> {
        plan.check_read_state(&self.state)?;
        let mut views = Views::from_saved(self, plan.clone())?;
        views.representation_properties = Some(|reader, owners, generation| {
            Box::pin(read::read_properties(
                reader,
                owners,
                generation,
                &REPRESENTATION_PATHS,
            ))
        });
        Ok(views)
    }

    async fn read<T, F>(&self, operation: F) -> Result<T, ConnectError>
    where
        T: Send + 'static,
        F: for<'s> FnOnce(&'s Store) -> StorageFuture<'s, Result<T, ConnectError>> + Send + 'static,
    {
        match &self.source {
            ReadFrom::Owner(owner) => owner.storage(operation).await,
            ReadFrom::Snapshot(reads) => {
                reads.read(async move |store| operation(store).await).await
            }
            ReadFrom::Pinned(reads) => {
                // Run pinned SQLite planning on a fresh task stack (matching `Owner::storage`)
                // so deep derived-catalog compilation stacks never overflow 2 MiB debug stacks.
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let reads = Arc::clone(reads);
                    handle
                        .spawn(async move {
                            reads.read(async move |store| operation(store).await).await
                        })
                        .await
                        .map_err(|_| ConnectError::internal("pinned view read task failed"))?
                } else {
                    reads.read(async move |store| operation(store).await).await
                }
            }
        }
    }
}

macro_rules! versioned_read {
    ($name:ident, $method:ident, $request:ty, $response:ty, $kind:ident) => {
        async fn $name(&self, request: $request) -> Result<$response, ConnectError> {
            if request.space != self.state.space {
                return Err(plan::invalid("view request belongs to another space"));
            }
            let expected = self.state.version.clone();
            self.read(move |store| {
                    Box::pin(async move {
                        versioned_read!(@$kind store, request, expected, $method)
                    })
                })
                .await
        }
    };
    (@stamped $store:ident, $request:ident, $expected:ident, $method:ident) => {{
        let page = $store
            .$method(&$request.space, &$request.request)
            .await
            .map_err(item_error)?;
        if page.version != $expected {
            return Err(item_error(ItemError::StaleVersion));
        }
        Ok(page)
    }};
    (@checked $store:ident, $request:ident, $expected:ident, $method:ident) => {
        $store
            .$method(&$request.space, &$expected, &$request.request)
            .await
            .map_err(item_error)
    };
    (@assertion_count $store:ident, $request:ident, $expected:ident, $method:ident) => {{
        if $request.request.selection.expected != $expected {
            return Err(item_error(ItemError::StaleVersion));
        }
        $store
            .$method(&$request.space, &$request.request)
            .await
            .map_err(item_error)
    }};
}

impl QueryRead for ViewCompiler<'_> {
    fn space(&self) -> ItemSpaceKey {
        self.state.space.clone()
    }

    async fn read_state(&self) -> Result<ViewReadState, ConnectError> {
        self.properties_raw(ReadItemProperties {
            space: self.space(),
            request: ItemPropertyReadRequest {
                owners: Vec::new(),
                paths: Vec::new(),
                expected: self.state.version.clone(),
            },
        })
        .await?;
        Ok(self.state.clone())
    }

    async fn query_items(
        &self,
        query: ItemQuery,
        after: String,
        limit: u32,
    ) -> Result<ItemList, ConnectError> {
        let space = self.space();
        let version = self.state.version.clone();
        if let Some(cache) = self.hydration
            && after.is_empty()
            && query.scope == ItemQueryScope::All
            && query.order.is_empty()
            && let ItemPredicate::Ids { ids } = &query.predicate
            && ids.len() <= limit as usize
        {
            let mut found = Vec::new();
            let mut missing = Vec::new();
            {
                let map = cache
                    .summaries
                    .lock()
                    .map_err(|_| ConnectError::internal("view summary cache"))?;
                for id in ids {
                    let key = (space.app_id.clone(), space.workspace_id.clone(), id.clone());
                    if let Some(item) = map.get(&key) {
                        found.push(ItemEntry {
                            item: item.clone(),
                            edge: None,
                        });
                    } else {
                        missing.push(id.clone());
                    }
                }
            }
            if !missing.is_empty() {
                let fetch_space = space.clone();
                let fetch_query = ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::Ids { ids: missing },
                    order: Vec::new(),
                };
                let fetched = self
                    .read(move |store| {
                        Box::pin(async move {
                            store
                                .item_query_checked(&fetch_space, &version, &fetch_query, "", limit)
                                .await
                                .map_err(item_error)
                        })
                    })
                    .await?;
                let mut map = cache
                    .summaries
                    .lock()
                    .map_err(|_| ConnectError::internal("view summary cache"))?;
                if map.len() + fetched.entries.len() > MAX_PINNED_HYDRATION {
                    map.clear();
                }
                for entry in fetched.entries {
                    let key = (
                        space.app_id.clone(),
                        space.workspace_id.clone(),
                        entry.item.id.clone(),
                    );
                    map.insert(key, entry.item.clone());
                    found.push(entry);
                }
            }
            found.sort_by(|a, b| a.item.id.cmp(&b.item.id));
            found.dedup_by(|a, b| a.item.id == b.item.id);
            return Ok(ItemList {
                entries: found,
                through: String::new(),
                has_more: false,
            });
        }
        self.read(move |store| {
            Box::pin(async move {
                store
                    .item_query_checked(&space, &version, &query, &after, limit)
                    .await
                    .map_err(item_error)
            })
        })
        .await
    }
    versioned_read!(
        source_children_raw,
        item_source_children,
        SourceChildren,
        ItemSourceChildrenPage,
        stamped
    );
    versioned_read!(
        assertion_count_raw,
        item_selection_assertion_count,
        CountSelectionAssertions,
        DateCount,
        assertion_count
    );
    versioned_read!(
        assertion_groups_raw,
        item_assertion_groups,
        AssertionGroups,
        ItemGroupPage,
        stamped
    );
    versioned_read!(
        assertion_lookup_raw,
        item_assertion_group_lookup,
        LookupAssertionGroup,
        ItemGroupLookupResult,
        stamped
    );
    versioned_read!(
        assertion_calendar_raw,
        item_assertion_date_groups,
        AssertionDateGroups,
        ItemSelectionDateGroupPage,
        stamped
    );
    versioned_read!(
        groups_raw,
        item_selection_groups_checked,
        SelectionGroups,
        ItemGroupPage,
        checked
    );
    versioned_read!(
        calendar_groups_raw,
        item_selection_date_groups,
        SelectionDateGroups,
        ItemSelectionDateGroupPage,
        stamped
    );
    versioned_read!(
        members_raw,
        item_selection_members_checked,
        SelectionMembers,
        ItemSelectionMemberPage,
        checked
    );
    versioned_read!(
        date_members_raw,
        item_date_members_checked,
        DateMembers,
        DateMemberPage,
        checked
    );
    async fn count_raw(&self, request: CountSelectionMembers) -> Result<DateCount, ConnectError> {
        if request.space != self.state.space {
            return Err(plan::invalid("view request belongs to another space"));
        }
        let cache = self
            .counts
            .map(|counts| {
                let input =
                    serde_json::to_vec(&(&request.space, &self.state.version, &request.request))
                        .map_err(|_| plan::invalid("count request encoding"))?;
                Ok::<_, ConnectError>((counts, *blake3::hash(&input).as_bytes()))
            })
            .transpose()?;
        if let Some((counts, key)) = &cache {
            let entries = counts
                .lock()
                .map_err(|_| ConnectError::internal("view count cache"))?;
            if let Some(value) = entries.get(key) {
                return Ok(value.clone());
            }
        }
        let expected = self.state.version.clone();
        let count = self
            .read(move |store| {
                Box::pin(async move {
                    versioned_read!(@checked store, request, expected, item_selection_count_checked)
                })
            })
            .await?;
        if let Some((counts, key)) = cache {
            let mut entries = counts
                .lock()
                .map_err(|_| ConnectError::internal("view count cache"))?;
            if entries.len() >= MAX_PINNED_COUNTS {
                entries.clear();
            }
            entries.insert(key, count.clone());
        }
        Ok(count)
    }
    async fn properties_raw(
        &self,
        request: ReadItemProperties,
    ) -> Result<ItemPropertiesPage, ConnectError> {
        if request.space != self.state.space {
            return Err(plan::invalid("view request belongs to another space"));
        }
        let expected = self.state.version.clone();
        if let Some(cache) = self.hydration
            && !request.request.owners.is_empty()
            && request.request.expected == expected
        {
            let path_key = *blake3::hash(
                &serde_json::to_vec(&(&request.space, &request.request.paths))
                    .map_err(|_| plan::invalid("property cache encoding"))?,
            )
            .as_bytes();
            let owner_key = |owner: &ItemPropertyOwner| match owner {
                ItemPropertyOwner::Item { id } => (path_key, false, id.clone()),
                ItemPropertyOwner::Edge { id } => (path_key, true, id.clone()),
            };
            let mut cached = Vec::with_capacity(request.request.owners.len());
            let mut missing = Vec::new();
            {
                let map = cache
                    .properties
                    .lock()
                    .map_err(|_| ConnectError::internal("view property cache"))?;
                for owner in &request.request.owners {
                    if let Some(values) = map.get(&owner_key(owner)) {
                        cached.push(Some(ItemPropertyEntry {
                            owner: owner.clone(),
                            values: values.clone(),
                        }));
                    } else {
                        cached.push(None);
                        missing.push(owner.clone());
                    }
                }
            }
            if !missing.is_empty() {
                let fetch = ReadItemProperties {
                    space: request.space.clone(),
                    request: ItemPropertyReadRequest {
                        owners: missing,
                        paths: request.request.paths.clone(),
                        expected: expected.clone(),
                    },
                };
                let fetched = self
                    .read(move |store| {
                        Box::pin(async move {
                            versioned_read!(@stamped store, fetch, expected, item_properties)
                        })
                    })
                    .await?;
                let mut map = cache
                    .properties
                    .lock()
                    .map_err(|_| ConnectError::internal("view property cache"))?;
                if map.len() + fetched.entries.len() > MAX_PINNED_HYDRATION {
                    map.clear();
                }
                let mut fetched_iter = fetched.entries.into_iter();
                for slot in &mut cached {
                    if slot.is_none()
                        && let Some(entry) = fetched_iter.next()
                    {
                        map.insert(owner_key(&entry.owner), entry.values.clone());
                        *slot = Some(entry);
                    }
                }
            }
            return Ok(ItemPropertiesPage {
                version: self.state.version.clone(),
                entries: cached.into_iter().flatten().collect(),
            });
        }
        self.read(move |store| {
            Box::pin(
                async move { versioned_read!(@stamped store, request, expected, item_properties) },
            )
        })
        .await
    }
    versioned_read!(
        assertions_raw,
        item_selection_assertions,
        SelectionAssertions,
        ItemAssertionPage,
        stamped
    );
    async fn first_related_raw(
        &self,
        request: FirstRelated,
    ) -> Result<ItemFirstRelatedPage, ConnectError> {
        if request.space != self.state.space {
            return Err(plan::invalid("view request belongs to another space"));
        }
        let expected = self.state.version.clone();
        if let Some(cache) = self.hydration
            && !request.request.unit_ids.is_empty()
            && request.request.expected == expected
        {
            let step_key = *blake3::hash(
                &serde_json::to_vec(&(&request.space, &request.request.steps))
                    .map_err(|_| plan::invalid("related cache encoding"))?,
            )
            .as_bytes();
            let mut cached = Vec::with_capacity(request.request.unit_ids.len());
            let mut missing = Vec::new();
            {
                let map = cache
                    .related
                    .lock()
                    .map_err(|_| ConnectError::internal("view related cache"))?;
                for unit_id in &request.request.unit_ids {
                    if let Some(entry) = map.get(&(step_key, unit_id.clone())) {
                        cached.push(Some(entry.clone()));
                    } else {
                        cached.push(None);
                        missing.push(unit_id.clone());
                    }
                }
            }
            if !missing.is_empty() {
                let fetch = FirstRelated {
                    space: request.space.clone(),
                    request: ItemFirstRelatedRequest {
                        unit_ids: missing,
                        steps: request.request.steps.clone(),
                        expected: expected.clone(),
                    },
                };
                let fetched = self
                    .read(move |store| {
                        Box::pin(async move {
                            versioned_read!(@stamped store, fetch, expected, item_first_related)
                        })
                    })
                    .await?;
                let mut map = cache
                    .related
                    .lock()
                    .map_err(|_| ConnectError::internal("view related cache"))?;
                if map.len() + fetched.entries.len() > MAX_PINNED_HYDRATION {
                    map.clear();
                }
                let mut fetched_iter = fetched.entries.into_iter();
                for slot in &mut cached {
                    if slot.is_none()
                        && let Some(entry) = fetched_iter.next()
                    {
                        map.insert((step_key, entry.unit_id.clone()), entry.clone());
                        *slot = Some(entry);
                    }
                }
            }
            return Ok(ItemFirstRelatedPage {
                version: self.state.version.clone(),
                entries: cached.into_iter().flatten().collect(),
            });
        }
        self.read(move |store| {
            Box::pin(async move {
                versioned_read!(@stamped store, request, expected, item_first_related)
            })
        })
        .await
    }
    versioned_read!(
        lookup_group_raw,
        item_selection_group_lookup,
        LookupSelectionGroup,
        ItemGroupLookupResult,
        stamped
    );
}

// Owner::storage exposes Store errors locally; preserve the same typed categories
// as the shared Item service without exposing database diagnostics in messages.
pub(super) fn item_error(value: ItemError) -> ConnectError {
    use ItemError::*;
    let mapped = match value {
        InvalidKey | InvalidMutation | InvalidVersion | InvalidBatch | InvalidPage
        | SchemaViolation => ConnectError::invalid_argument(value.to_string()),
        NotFound => ConnectError::not_found(value.to_string()),
        Conflict | StaleVersion => ConnectError::aborted(value.to_string()),
        Capacity => ConnectError::resource_exhausted(value.to_string()),
        Schema | Crdt | BodyNotReady | PropertyNotIndexed { .. } | RebuildRequired | Fenced => {
            ConnectError::failed_precondition(value.to_string())
        }
        Database(_) => ConnectError::unavailable("item database operation failed"),
    };
    mapped.with_source(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::library::Library;
    use weft_core::ErrorCode;

    async fn check_representation_projection(count: usize, rounds: usize) {
        use crate::library::catalog::facts::*;
        use read::{PropertyOwner, ViewRead};
        use std::time::Instant;

        let temp = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", temp.path().join("projection.sqlite").display());
        let owner = Owner::open(&url).await.unwrap();
        let library = Library::local(owner.clone(), "projection");
        library.catalog().initialize().await.unwrap();
        let mutations = (0..count)
            .map(|index| ItemMutation::Create {
                temp_id: format!("item-{index}"),
                title: format!("video-{index}"),
                kind: ItemContentKind::Metadata,
                types: vec![],
                properties: if index == 0 {
                    Default::default()
                } else {
                    [
                        (SOURCE_REL_PATH.into(), "folder/clip.mp4".into()),
                        (SOURCE_PROVIDER.into(), "fixture".into()),
                        (SOURCE_HOST.into(), "example.invalid".into()),
                        (MEDIA_MIME.into(), "video/mp4".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (PAGE_ORDINAL.into(), (index as i64).into()),
                        (VARIANT_KEY.into(), "default".into()),
                        (
                            PRESENTATION_FACTS.into(),
                            serde_json::json!({"original_name":"clip.mp4","mime_observations":[]}),
                        ),
                        (DATE_FACTS.into(), serde_json::json!({})),
                        (
                            TimeField::FirstImport.property().into(),
                            1_782_921_600_000i64.into(),
                        ),
                        (MEDIA_KIND.into(), "video".into()),
                        (
                            TimeField::LatestImport.property().into(),
                            1_783_008_000_000i64.into(),
                        ),
                    ]
                    .into()
                },
                file: None,
            })
            .collect();
        let created = library.apply("seed".into(), None, mutations).await.unwrap();
        let owners: Vec<_> = created
            .created_items
            .into_values()
            .map(|id| PropertyOwner::Item { id })
            .collect();
        let plan = library
            .views()
            .unwrap()
            .open(&presets::date_type().identity)
            .await
            .unwrap();
        let mut timings = [Vec::new(), Vec::new()];
        for round in 0..rounds {
            let cache = ViewCompilationCache::default();
            let reader = ViewCompiler::with_cache(
                owner.clone(),
                library.space(),
                (&created.state).into(),
                &cache,
            );
            let compiled = reader.views(&plan).unwrap();
            let narrow = compiled.representation_properties.unwrap();
            let mut results = [vec![], vec![]];
            // Alternate the first projection on the same committed input.
            for mode in [round % 2, 1 - round % 2] {
                let start = Instant::now();
                results[mode] = if mode == 0 {
                    reader
                        .properties(owners.clone(), &plan.generation)
                        .await
                        .unwrap()
                } else {
                    narrow(&reader, owners.clone(), &plan.generation)
                        .await
                        .unwrap()
                };
                timings[mode].push(start.elapsed());
            }
            let [mut full, projected] = results;
            assert!(projected[0].properties.is_empty());
            assert_eq!(projected[1].properties.len(), 10);
            assert_eq!(full[1].properties[MEDIA_KIND], "video");
            for row in &mut full {
                row.properties
                    .retain(|key, _| REPRESENTATION_PATHS.contains(&key.as_str()));
            }
            assert_eq!(projected, full);
            assert_eq!(
                narrow(&reader, owners.clone(), &plan.generation)
                    .await
                    .unwrap(),
                projected
            );
            let retained: usize = cache
                .hydration
                .properties
                .lock()
                .unwrap()
                .values()
                .map(Vec::len)
                .sum();
            assert_eq!(
                retained,
                count * (read::HYDRATION_PATHS.len() + REPRESENTATION_PATHS.len())
            );
            if round == 0 {
                let mut stale = plan.generation.clone();
                stale.change_head += 1;
                assert_eq!(
                    narrow(&reader, owners.clone(), &stale)
                        .await
                        .unwrap_err()
                        .code,
                    ErrorCode::Aborted
                );
                assert_eq!(
                    narrow(&reader, vec![owners[0].clone(); 129], &plan.generation)
                        .await
                        .unwrap_err()
                        .code,
                    ErrorCode::InvalidArgument
                );
            }
        }
        for (paths, mut samples) in [read::HYDRATION_PATHS.len(), REPRESENTATION_PATHS.len()]
            .into_iter()
            .zip(timings)
        {
            samples.sort_unstable();
            eprintln!(
                "representation owners={count} pairs={rounds} paths={paths} p50={:?} p95={:?} max={:?}",
                samples[rounds.div_ceil(2) - 1],
                samples[(rounds * 95).div_ceil(100) - 1],
                samples[rounds - 1],
            );
        }
        owner.close().await.unwrap();
    }

    #[tokio::test]
    async fn representation_projection_keeps_cache_scope_missing_fields_and_version_checks() {
        Box::pin(check_representation_projection(2, 2)).await;
    }

    #[tokio::test]
    #[ignore = "offline same-input property hydration measurement"]
    async fn representation_projection_scale() {
        Box::pin(check_representation_projection(128, 30)).await;
    }

    #[tokio::test]
    async fn compiler_checks_the_input_head_on_generic_queries() {
        let temp = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", temp.path().join("view.sqlite").display());
        let owner = Owner::open(&url).await.unwrap();
        let library = Library::local(owner.clone(), "compiler");
        let made = library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "work".into(),
                    title: "original".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![],
                    properties: Default::default(),
                    file: None,
                }],
            )
            .await
            .unwrap();
        let id = &made.created_items["work"];
        let compiler = ViewCompiler::new(
            owner.clone(),
            library.space(),
            (&library.state().await.unwrap()).into(),
        );
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::Ids {
                ids: vec![id.clone()],
            },
            order: Vec::new(),
        };
        let page = compiler
            .query_items(query.clone(), String::new(), 1)
            .await
            .unwrap();
        assert_eq!(page.entries[0].item.title, "original");
        library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::SetTitle {
                    item: ItemRef::Id(id.clone()),
                    title: "changed".into(),
                }],
            )
            .await
            .unwrap();
        for scope in [
            ItemQueryScope::All,
            ItemQueryScope::Roots {
                relation: DIRECTORY_RELATION.into(),
            },
        ] {
            let result = compiler
                .query_items(
                    ItemQuery {
                        scope,
                        ..query.clone()
                    },
                    String::new(),
                    1,
                )
                .await;
            assert_eq!(result.unwrap_err().code, ErrorCode::Aborted);
        }
        owner.close().await.unwrap();
    }

    #[tokio::test]
    async fn with_cache_serves_repeated_id_queries_and_rejects_stale_uncached_version_checks() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("library.sqlite").display());
        let owner = Owner::open(&url).await.unwrap();
        let library = Library::local(owner.clone(), "ws");
        let made = library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "work".into(),
                    title: "cached-title".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![],
                    properties: Default::default(),
                    file: None,
                }],
            )
            .await
            .unwrap();
        let id = made.created_items["work"].clone();
        let version: ItemReadVersion = (&library.state().await.unwrap()).into();
        let cache = ViewCompilationCache::default();
        let compiler = ViewCompiler::with_cache(owner.clone(), library.space(), version, &cache);
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::Ids {
                ids: vec![id.clone()],
            },
            order: Vec::new(),
        };
        let first = compiler
            .query_items(query.clone(), String::new(), 4)
            .await
            .unwrap();
        assert_eq!(first.entries[0].item.title, "cached-title");
        let second = compiler.query_items(query, String::new(), 4).await.unwrap();
        assert_eq!(second.entries[0].item.title, "cached-title");

        library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::SetTitle {
                    item: ItemRef::Id(id),
                    title: "updated-title".into(),
                }],
            )
            .await
            .unwrap();
        let err = compiler.read_state().await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Aborted);
        owner.close().await.unwrap();
    }
}
