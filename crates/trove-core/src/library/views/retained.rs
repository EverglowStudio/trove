//! Local retained input adapter. The mount/catalog owner acquires and releases
//! the durable token after its accepted readers drain; this module never does.
use super::{backend::QueryRead, read::ViewReadState, *};
use crate::library::{ItemList, ItemQuery, ItemSpaceKey};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use weft_core::{ConnectError, items::*, service::Owner};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetainedViewPlan {
    pub plan: ViewPlan,
    pub input: RetainedItemInput,
}

impl RetainedViewPlan {
    pub fn new(plan: ViewPlan, input: RetainedItemInput) -> Result<Self, ConnectError> {
        let saved = Self { plan, input };
        saved.validate()?;
        Ok(saved)
    }

    pub fn from_json(bytes: &[u8]) -> Result<Self, ConnectError> {
        if bytes.len() > 4 * 1024 * 1024 {
            return Err(plan::invalid("retained plan exceeds 4 MiB"));
        }
        let saved: Self = serde_json::from_slice(bytes)
            .map_err(|_| plan::invalid("invalid retained plan JSON"))?;
        saved.validate()?;
        Ok(saved)
    }

    fn validate(&self) -> Result<(), ConnectError> {
        self.plan.validate_saved()?;
        self.plan.check_read_state(&ViewReadState {
            space: self.input.space.clone(),
            version: self.input.version.clone(),
        })?;
        self.input.version.validate().map_err(item_error)?;
        if serde_json::to_vec(self)
            .map_err(|_| plan::invalid("retained plan encoding"))?
            .len()
            > 4 * 1024 * 1024
        {
            return Err(plan::invalid("retained plan exceeds 4 MiB"));
        }
        Ok(())
    }
}

/// Keeps one immutable plan and the host-owned token for every lazy descendant.
/// Cloning a saved token never acquires another retainer, and dropping this
/// reader never releases the host's publication/input obligation.
pub struct RetainedView {
    saved: RetainedViewPlan,
    reader: RetainedViewRead,
}

impl RetainedView {
    pub fn new(owner: Arc<Owner>, saved: RetainedViewPlan) -> Result<Self, ConnectError> {
        saved.validate()?;
        let reader = RetainedViewRead {
            owner,
            input: saved.input.clone(),
        };
        Ok(Self { saved, reader })
    }

    pub fn saved(&self) -> &RetainedViewPlan {
        &self.saved
    }

    /// Does not open the live view registry or read the current change head.
    pub fn views(&self) -> Result<Views<'_, RetainedViewRead>, ConnectError> {
        Views::from_saved(&self.reader, self.saved.plan.clone())
    }
}

pub struct RetainedViewRead {
    owner: Arc<Owner>,
    input: RetainedItemInput,
}

macro_rules! retained {
    ($name:ident, $method:ident, $request:ty, $response:ty) => {
        async fn $name(&self, request: $request) -> Result<$response, ConnectError> {
            if request.space != self.input.space {
                return Err(plan::invalid("retained input belongs to another space"));
            }
            let point = ItemReadPoint::Retained(self.input.clone());
            self.owner
                .storage(move |store| {
                    Box::pin(async move {
                        store
                            .$method(&request.space, &point, &request.request)
                            .await
                            .map_err(item_error)
                    })
                })
                .await
        }
    };
}

impl QueryRead for RetainedViewRead {
    retained!(
        source_children_raw,
        item_source_children_at,
        SourceChildren,
        ItemSourceChildrenPage
    );
    retained!(
        assertion_count_raw,
        item_selection_assertion_count_at,
        CountSelectionAssertions,
        DateCount
    );
    retained!(
        assertion_groups_raw,
        item_assertion_groups_at,
        AssertionGroups,
        ItemGroupPage
    );
    retained!(
        assertion_lookup_raw,
        item_assertion_group_lookup_at,
        LookupAssertionGroup,
        ItemGroupLookupResult
    );
    retained!(
        assertion_calendar_raw,
        item_assertion_date_groups_at,
        AssertionDateGroups,
        ItemSelectionDateGroupPage
    );
    fn space(&self) -> ItemSpaceKey {
        self.input.space.clone()
    }

    async fn read_state(&self) -> Result<ViewReadState, ConnectError> {
        // Empty hydration validates the retained owner/database/epoch in its
        // own short snapshot. It reads no current state or candidate properties.
        let page = self
            .properties_raw(ReadItemProperties {
                space: self.space(),
                request: ItemPropertyReadRequest {
                    owners: Vec::new(),
                    paths: Vec::new(),
                    expected: self.input.version.clone(),
                },
            })
            .await?;
        Ok(ViewReadState {
            space: self.space(),
            version: page.version,
        })
    }

    async fn query_items(
        &self,
        query: ItemQuery,
        after: String,
        limit: u32,
    ) -> Result<ItemList, ConnectError> {
        let space = self.space();
        let point = ItemReadPoint::Retained(self.input.clone());
        self.owner
            .storage(move |store| {
                Box::pin(async move {
                    store
                        .item_query_at(&space, &point, &query, &after, limit)
                        .await
                        .map_err(item_error)
                })
            })
            .await
    }

    retained!(
        groups_raw,
        item_selection_groups_at,
        SelectionGroups,
        ItemGroupPage
    );
    retained!(
        calendar_groups_raw,
        item_selection_date_groups_at,
        SelectionDateGroups,
        ItemSelectionDateGroupPage
    );
    retained!(
        members_raw,
        item_selection_members_at,
        SelectionMembers,
        ItemSelectionMemberPage
    );
    retained!(
        date_members_raw,
        item_date_members_at,
        DateMembers,
        DateMemberPage
    );
    retained!(
        count_raw,
        item_selection_count_at,
        CountSelectionMembers,
        DateCount
    );
    retained!(
        properties_raw,
        item_properties_at,
        ReadItemProperties,
        ItemPropertiesPage
    );
    retained!(
        assertions_raw,
        item_selection_assertions_at,
        SelectionAssertions,
        ItemAssertionPage
    );

    retained!(
        first_related_raw,
        item_first_related_at,
        FirstRelated,
        ItemFirstRelatedPage
    );
    retained!(
        lookup_group_raw,
        item_selection_group_lookup_at,
        LookupSelectionGroup,
        ItemGroupLookupResult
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
