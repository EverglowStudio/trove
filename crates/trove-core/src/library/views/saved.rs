//! User-saved view programs in ordinary Metadata Items. Only the definition,
//! expanded matching and enabled flag replicate; read versions remain local.
mod codec;
pub mod published_works;
mod schema;

pub use codec::SavedPresetKind;
pub use schema::schema;

use super::{read::ViewReadState, *};
use crate::library::{
    Item, ItemContentKind, ItemFilter, ItemMutation, ItemMutationResult, ItemProperties, ItemQuery,
    ItemQueryScope, ItemRef, ItemVersion, Library,
};
use serde::{Deserialize, Serialize};
use weft_core::{
    ConnectError,
    items::{ItemPropertyMutation, ItemPropertyValue},
};

pub const SAVED_VIEW_TYPE: &str = "trove:saved_view";
pub const PROGRAM_PROPERTY: &str = "trove:saved_view:program";
pub const ENABLED_PROPERTY: &str = "trove:saved_view:enabled";
/// The stable Item UUID is returned under this key in the shared Create receipt.
pub const CREATED_VIEW: &str = "view";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SavedView {
    pub item_id: String,
    pub definition: ViewDefinition,
    pub matching: CompiledQuery,
    pub enabled: bool,
}

impl SavedView {
    /// Identify whether this saved view uses a built-in provider-driven preset
    /// template (`native` or `date_type`). Inline views return `None`.
    pub fn preset_kind(&self) -> Option<SavedPresetKind> {
        plan::detect_preset_kind(&self.definition)
    }

    /// Re-expand a saved preset view against the current runtime plugin
    /// manifest specs in canonical provider-id order while preserving persisted
    /// user overrides (`identity`, `query`, `dates`, `minimum_date`, `order`,
    /// `matching`). Inline views are returned unchanged. Performs zero CRDT
    /// writes.
    pub fn with_runtime_providers(
        &self,
        runtime_providers: &[ProviderViewSpec],
    ) -> Result<Self, ConnectError> {
        let definition = codec::apply_runtime_providers(&self.definition, runtime_providers)?;
        ViewPlan::compiled_hash(&definition, &self.matching)?;
        Ok(Self {
            item_id: self.item_id.clone(),
            definition,
            matching: self.matching.clone(),
            enabled: self.enabled,
        })
    }

    /// Compile this saved view against runtime plugin manifest specs and one
    /// local read version with zero CRDT writes.
    pub fn compile_with_runtime_providers(
        &self,
        runtime_providers: &[ProviderViewSpec],
        state: &ViewReadState,
    ) -> Result<ViewPlan, ConnectError> {
        let resolved = self.with_runtime_providers(runtime_providers)?;
        ViewPlan::from_compiled(resolved.definition, resolved.matching, state)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SavedViewList {
    pub entries: Vec<SavedView>,
    pub through: String,
    pub has_more: bool,
}

/// Borrows the Library; no database, registry, task, or projection owner is added.
pub struct SavedViews<'a> {
    library: &'a Library,
}

impl<'a> SavedViews<'a> {
    pub(crate) fn new(library: &'a Library) -> Self {
        Self { library }
    }

    /// Install this feature's schema separately from Catalog/import schemas.
    pub async fn initialize(&self) -> Result<ItemMutationResult, ConnectError> {
        self.library
            .client
            .item_apply(schema().command(self.library.space())?)
            .await
    }

    /// Compile references with QueryRegistry::compile before saving. Retrying
    /// the same command, expected version, and payload returns the original UUID.
    pub async fn create(
        &self,
        command_id: String,
        expected_version: Option<ItemVersion>,
        definition: ViewDefinition,
        matching: CompiledQuery,
        enabled: bool,
    ) -> Result<ItemMutationResult, ConnectError> {
        let program = codec::encode(definition, matching)?;
        let properties = codec::properties(&program, enabled);
        codec::check_size(&properties)?;
        self.library
            .apply(
                command_id,
                expected_version,
                vec![
                    ItemMutation::Create {
                        temp_id: CREATED_VIEW.into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![SAVED_VIEW_TYPE.into()],
                        title: program.title,
                        properties: [(ENABLED_PROPERTY.into(), enabled.into())].into(),
                        file: None,
                    },
                    program_mutation(ItemRef::Temp(CREATED_VIEW.into()), program.value),
                ],
            )
            .await
    }

    /// Replace the exact program and enabled flag, preserving the Item UUID,
    /// title, other types, and unrelated properties. Can repair a malformed program.
    pub async fn replace(
        &self,
        command_id: String,
        expected_version: Option<ItemVersion>,
        view: SavedView,
    ) -> Result<ItemMutationResult, ConnectError> {
        let SavedView {
            item_id,
            definition,
            matching,
            enabled,
        } = view;
        let program = codec::encode(definition, matching)?;
        let mut item = self.item(item_id.clone()).await?;
        item.properties.extend(codec::properties(&program, enabled));
        codec::check_size(&item.properties)?;
        self.library
            .apply(
                command_id,
                expected_version,
                vec![
                    program_mutation(ItemRef::Id(item_id.clone()), program.value),
                    enabled_mutation(item_id, enabled),
                ],
            )
            .await
    }

    pub async fn get(&self, item_id: String) -> Result<SavedView, ConnectError> {
        let item = self.item(item_id).await?;
        if !item.summary.alive {
            return Err(ConnectError::not_found("saved view was removed"));
        }
        codec::decode(item)
    }

    /// Decode a saved view using live runtime plugin manifests for preset views
    /// while leaving inline views untouched and performing zero CRDT writes.
    pub async fn get_with_runtime_providers(
        &self,
        item_id: String,
        runtime_providers: &[ProviderViewSpec],
    ) -> Result<SavedView, ConnectError> {
        let item = self.item(item_id).await?;
        if !item.summary.alive {
            return Err(ConnectError::not_found("saved view was removed"));
        }
        codec::decode_with_runtime_providers(item, Some(runtime_providers))
    }

    /// At most 128 complete, validated records. Restart live keyset pagination
    /// after a library change; a change during hydration aborts the whole page.
    pub async fn list(&self, after: String, limit: u32) -> Result<SavedViewList, ConnectError> {
        plan::page_limit(&after, limit)?;
        let before = self.library.state().await?;
        let page = self
            .library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![SAVED_VIEW_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after,
                limit,
            )
            .await?;
        let mut entries = Vec::with_capacity(page.entries.len());
        for entry in page.entries {
            entries.push(self.get(entry.item.id).await?);
        }
        let after = self.library.state().await?;
        if before.key != after.key
            || before.epoch != after.epoch
            || before.change_head != after.change_head
        {
            return Err(plan::stale());
        }
        Ok(SavedViewList {
            entries,
            through: page.through,
            has_more: page.has_more,
        })
    }

    /// Change only the flag, without rewriting a concurrently edited program or
    /// any other property. Disabled views remain readable by the exact engine.
    pub async fn set_enabled(
        &self,
        command_id: String,
        expected_version: Option<ItemVersion>,
        item_id: String,
        enabled: bool,
    ) -> Result<ItemMutationResult, ConnectError> {
        let mut item = self.item(item_id.clone()).await?;
        codec::decode(item.clone())?;
        item.properties
            .insert(ENABLED_PROPERTY.into(), enabled.into());
        codec::check_size(&item.properties)?;
        self.library
            .apply(
                command_id,
                expected_version,
                vec![enabled_mutation(item_id, enabled)],
            )
            .await
    }

    /// The normal Item tombstone/receipt is authoritative, including retries.
    /// Malformed programs can still be removed without decoding them.
    pub async fn remove(
        &self,
        command_id: String,
        expected_version: Option<ItemVersion>,
        item_id: String,
    ) -> Result<ItemMutationResult, ConnectError> {
        self.item(item_id.clone()).await?;
        self.library
            .apply(
                command_id,
                expected_version,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(item_id),
                }],
            )
            .await
    }

    /// Read the saved program and bind it to the same current read version.
    /// The stored program contains no head/epoch, and no live registry is opened.
    pub async fn open(&self, item_id: String) -> Result<ViewPlan, ConnectError> {
        let state = self.library.state().await?;
        let saved = self.get(item_id).await?;
        let plan = ViewPlan::from_compiled(
            saved.definition,
            saved.matching,
            &ViewReadState {
                space: state.key.clone(),
                version: (&state).into(),
            },
        )?;
        plan.check_generation(&self.library.state().await?)?;
        Ok(plan)
    }

    /// Read the saved program, hot-switch preset provider rules to the live
    /// runtime plugin manifests in canonical provider-id order, and bind to the
    /// current local read version with zero CRDT writes.
    pub async fn open_with_runtime_providers(
        &self,
        item_id: String,
        runtime_providers: &[ProviderViewSpec],
    ) -> Result<ViewPlan, ConnectError> {
        let state = self.library.state().await?;
        let saved = self
            .get_with_runtime_providers(item_id, runtime_providers)
            .await?;
        let plan = ViewPlan::from_compiled(
            saved.definition,
            saved.matching,
            &ViewReadState {
                space: state.key.clone(),
                version: (&state).into(),
            },
        )?;
        plan.check_generation(&self.library.state().await?)?;
        Ok(plan)
    }

    pub async fn page(
        &self,
        item_id: String,
        request: ViewPageRequest,
    ) -> Result<ViewPage, ConnectError> {
        plan::page_limit(&request.after, request.limit)?;
        let plan = Box::pin(self.open(item_id)).await?;
        let views = Views::from_saved(self.library, plan)?;
        Box::pin(views.page(request)).await
    }

    pub async fn page_with_runtime_providers(
        &self,
        item_id: String,
        runtime_providers: &[ProviderViewSpec],
        request: ViewPageRequest,
    ) -> Result<ViewPage, ConnectError> {
        plan::page_limit(&request.after, request.limit)?;
        let plan = Box::pin(self.open_with_runtime_providers(item_id, runtime_providers)).await?;
        let views = Views::from_saved(self.library, plan)?;
        Box::pin(views.page(request)).await
    }

    pub async fn lookup(
        &self,
        item_id: String,
        request: ViewLookupRequest,
    ) -> Result<ViewLookup, ConnectError> {
        let plan = Box::pin(self.open(item_id)).await?;
        let views = Views::from_saved(self.library, plan)?;
        Box::pin(views.lookup(request)).await
    }

    pub async fn lookup_with_runtime_providers(
        &self,
        item_id: String,
        runtime_providers: &[ProviderViewSpec],
        request: ViewLookupRequest,
    ) -> Result<ViewLookup, ConnectError> {
        let plan = Box::pin(self.open_with_runtime_providers(item_id, runtime_providers)).await?;
        let views = Views::from_saved(self.library, plan)?;
        Box::pin(views.lookup(request)).await
    }

    async fn item(&self, item_id: String) -> Result<Item, ConnectError> {
        let item = self.library.get(item_id).await?;
        if !item.summary.types.iter().any(|ty| ty == SAVED_VIEW_TYPE) {
            return Err(ConnectError::not_found("item is not a saved view"));
        }
        if item.summary.kind != ItemContentKind::Metadata {
            return Err(plan::invalid("saved view requires Metadata content"));
        }
        Ok(item)
    }
}

fn program_mutation(item: ItemRef, value: serde_json::Value) -> ItemMutation {
    ItemMutation::EditProperties {
        item,
        mutations: vec![ItemPropertyMutation::MapSet {
            path: Vec::new(),
            key: PROGRAM_PROPERTY.into(),
            // One register keeps definition and its expanded references together.
            value: ItemPropertyValue::Atomic(value),
        }],
    }
}

fn enabled_mutation(item_id: String, enabled: bool) -> ItemMutation {
    ItemMutation::SetProperty {
        item: ItemRef::Id(item_id),
        key: ENABLED_PROPERTY.into(),
        value: Some(enabled.into()),
    }
}
