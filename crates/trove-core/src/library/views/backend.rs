//! One read source for every query and hydration in a view callback.
use super::read::ViewReadState;
use crate::library::{ItemList, ItemQuery, ItemSpaceKey, Library};
use weft_core::{ConnectError, items::*};

#[allow(async_fn_in_trait)]
pub(crate) trait QueryRead {
    fn space(&self) -> ItemSpaceKey;
    async fn read_state(&self) -> Result<ViewReadState, ConnectError>;
    async fn query_items(
        &self,
        query: ItemQuery,
        after: String,
        limit: u32,
    ) -> Result<ItemList, ConnectError>;
    async fn groups_raw(&self, request: SelectionGroups) -> Result<ItemGroupPage, ConnectError>;
    async fn calendar_groups_raw(
        &self,
        request: SelectionDateGroups,
    ) -> Result<ItemSelectionDateGroupPage, ConnectError>;
    async fn members_raw(
        &self,
        request: SelectionMembers,
    ) -> Result<ItemSelectionMemberPage, ConnectError>;
    async fn date_members_raw(&self, request: DateMembers) -> Result<DateMemberPage, ConnectError>;
    async fn count_raw(&self, request: CountSelectionMembers) -> Result<DateCount, ConnectError>;
    async fn properties_raw(
        &self,
        request: ReadItemProperties,
    ) -> Result<ItemPropertiesPage, ConnectError>;
    async fn first_related_raw(
        &self,
        request: FirstRelated,
    ) -> Result<ItemFirstRelatedPage, ConnectError>;
    async fn lookup_group_raw(
        &self,
        request: LookupSelectionGroup,
    ) -> Result<ItemGroupLookupResult, ConnectError>;
    async fn assertions_raw(
        &self,
        request: SelectionAssertions,
    ) -> Result<ItemAssertionPage, ConnectError>;
    async fn assertion_count_raw(
        &self,
        request: CountSelectionAssertions,
    ) -> Result<DateCount, ConnectError>;
    async fn assertion_groups_raw(
        &self,
        request: AssertionGroups,
    ) -> Result<ItemGroupPage, ConnectError>;
    async fn assertion_lookup_raw(
        &self,
        request: LookupAssertionGroup,
    ) -> Result<ItemGroupLookupResult, ConnectError>;
    async fn assertion_calendar_raw(
        &self,
        request: AssertionDateGroups,
    ) -> Result<ItemSelectionDateGroupPage, ConnectError>;
    async fn source_children_raw(
        &self,
        request: SourceChildren,
    ) -> Result<ItemSourceChildrenPage, ConnectError>;
}

macro_rules! current {
    ($name:ident, $method:ident, $request:ty, $response:ty) => {
        async fn $name(&self, request: $request) -> Result<$response, ConnectError> {
            self.client.$method(request).await
        }
    };
}

impl QueryRead for Library {
    current!(
        source_children_raw,
        item_source_children,
        SourceChildren,
        ItemSourceChildrenPage
    );
    current!(
        assertion_count_raw,
        item_selection_assertion_count,
        CountSelectionAssertions,
        DateCount
    );
    current!(
        assertion_groups_raw,
        item_assertion_groups,
        AssertionGroups,
        ItemGroupPage
    );
    current!(
        assertion_lookup_raw,
        item_assertion_group_lookup,
        LookupAssertionGroup,
        ItemGroupLookupResult
    );
    current!(
        assertion_calendar_raw,
        item_assertion_date_groups,
        AssertionDateGroups,
        ItemSelectionDateGroupPage
    );
    fn space(&self) -> ItemSpaceKey {
        Library::space(self)
    }
    async fn read_state(&self) -> Result<ViewReadState, ConnectError> {
        let state = Library::state(self).await?;
        Ok(ViewReadState {
            space: state.key.clone(),
            version: ItemReadVersion::from(&state),
        })
    }
    async fn query_items(
        &self,
        query: ItemQuery,
        after: String,
        limit: u32,
    ) -> Result<ItemList, ConnectError> {
        self.query(query, after, limit).await
    }
    current!(
        groups_raw,
        item_selection_groups,
        SelectionGroups,
        ItemGroupPage
    );
    current!(
        calendar_groups_raw,
        item_selection_date_groups,
        SelectionDateGroups,
        ItemSelectionDateGroupPage
    );
    current!(
        members_raw,
        item_selection_members,
        SelectionMembers,
        ItemSelectionMemberPage
    );
    current!(
        date_members_raw,
        item_date_members,
        DateMembers,
        DateMemberPage
    );
    current!(
        count_raw,
        item_selection_count,
        CountSelectionMembers,
        DateCount
    );
    current!(
        properties_raw,
        item_properties,
        ReadItemProperties,
        ItemPropertiesPage
    );
    current!(
        first_related_raw,
        item_first_related,
        FirstRelated,
        ItemFirstRelatedPage
    );
    current!(
        lookup_group_raw,
        item_selection_group_lookup,
        LookupSelectionGroup,
        ItemGroupLookupResult
    );
    current!(
        assertions_raw,
        item_selection_assertions,
        SelectionAssertions,
        ItemAssertionPage
    );
}
