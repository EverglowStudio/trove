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

const MAX_PINNED_COUNTS: usize = 512;

/// Adaptive parent counts are repeated while compiling their descendants.
/// Keep the checked results with the immutable Item reads that produced them.
pub struct ViewReadSnapshot {
    reads: ItemReadSnapshot,
    counts: Mutex<HashMap<[u8; 32], DateCount>>,
}

impl ViewReadSnapshot {
    pub fn new(reads: ItemReadSnapshot) -> Self {
        Self {
            reads,
            counts: Mutex::default(),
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
}

enum ReadFrom<'a> {
    Owner(Arc<Owner>),
    Snapshot(&'a ItemReadSnapshot),
}

impl<'a> ViewCompiler<'a> {
    pub fn new(owner: Arc<Owner>, space: ItemSpaceKey, version: ItemReadVersion) -> Self {
        Self {
            source: ReadFrom::Owner(owner),
            state: ViewReadState { space, version },
            counts: None,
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
        }
    }

    pub fn pinned_for_compilation(snapshot: &'a ViewReadSnapshot, space: ItemSpaceKey) -> Self {
        Self {
            counts: Some(&snapshot.counts),
            ..Self::pinned(snapshot.items(), space)
        }
    }

    pub fn views(&self, plan: &ViewPlan) -> Result<Views<'_, Self>, ConnectError> {
        plan.check_read_state(&self.state)?;
        Views::from_saved(self, plan.clone())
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
    versioned_read!(
        properties_raw,
        item_properties,
        ReadItemProperties,
        ItemPropertiesPage,
        stamped
    );
    versioned_read!(
        assertions_raw,
        item_selection_assertions,
        SelectionAssertions,
        ItemAssertionPage,
        stamped
    );
    versioned_read!(
        first_related_raw,
        item_first_related,
        FirstRelated,
        ItemFirstRelatedPage,
        stamped
    );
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
fn item_error(value: ItemError) -> ConnectError {
    use ItemError::*;
    let mapped = match value {
        InvalidKey | InvalidMutation | InvalidVersion | InvalidBatch | InvalidPage
        | SchemaViolation => ConnectError::invalid_argument(value.to_string()),
        NotFound => ConnectError::not_found(value.to_string()),
        Conflict | StaleVersion => ConnectError::aborted(value.to_string()),
        Capacity => ConnectError::resource_exhausted(value.to_string()),
        Schema | Crdt | BodyNotReady | PropertyNotIndexed { .. } | RebuildRequired => {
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
}
