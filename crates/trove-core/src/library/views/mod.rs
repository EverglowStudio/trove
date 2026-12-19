//! Derived views over canonical metadata. Persisted `trove:view` definitions are ordinary
//! Metadata Items; their optional directory namespaces remain read-only for CLI/UI and mount consumers.

mod backend;
mod calendar;
pub mod codec;
#[cfg(not(target_arch = "wasm32"))]
mod compiler;
pub mod date_layout;
pub mod engine;
mod executor;
mod file_names;
mod footprint;
pub use footprint::{
    MAX_MERGED_OBJECTS_TRACKING_IDS, NativePartitionedRefresh, NativeRefreshPlan,
    NativeWorkOwnership, ObjectsChangeCandidates, ObjectsRefreshPlan, ObjectsViewSpec,
    SimilarMediaPartitionedRefresh, SimilarMediaRefreshPlan, ViewFootprint,
};
#[cfg(not(target_arch = "wasm32"))]
pub use footprint::{
    localize_native_refresh, localize_objects_refresh, localize_objects_refresh_candidates,
    localize_similar_media_refresh, read_native_work_ownership,
};
mod lower;
pub mod migration_tool;
pub mod model;
pub mod names;
mod plan;
pub mod presets;
pub mod published_works;
mod query;
pub mod read;
mod readable_names;
pub mod registry;
pub mod schema;
pub mod service;
pub mod store;
mod types;

#[cfg(not(target_arch = "wasm32"))]
pub use compiler::{ViewCompilationCache, ViewCompiler, ViewReadSnapshot};

pub use engine::{
    AggregatedWork, AggregatedWorkMember, AppViewEngine, CursorSortKey,
    DEFAULT_VIEW_INDEX_CACHE_MAX_TOTAL_ROWS, PageDirection, ResolvedSimilarClusterMembers,
    ResolvedWorkMembers, SimilarClusterInfo, SimilarMemberRow, SimilarWorkBinding, SortAtom,
    VIEW_CURSOR_VERSION, ViewAnchor, ViewCursor, ViewIndexCacheStats, ViewProjectionStats,
    ViewQueryPage, ViewQueryRequest, ViewResultRow, ViewRowPayload, ViewSectionHeader,
    WorkRepresentation, canonical_random_key, canonical_random_key_hex, canonicalize_scope,
    compare_random_siblings, cursor_binding_digest, generate_random_seed, is_work_auxiliary_role,
    is_work_non_content_role, order_work_artifacts, resolve_similar_cluster_members_at_version,
    resolve_work_members_at_version, scope_binding_digest, select_primary_work_member,
    work_member_sort_key, work_representation_rank,
};
pub use executor::{
    DEFAULT_MATERIALIZE_MAX_ENTRIES, DEFAULT_MATERIALIZE_MEMORY_BUDGET_BYTES, ImportDayPartitions,
    MaterializeBudget, MaterializeStats, MaterializedDirectory, PartitionedViewRefresh, Views,
    validate_components,
};
pub use model::{
    ActionScope, AllPredicate, AnyPredicate, AppPredicate, AppViewQuery, CREATED_VIEW,
    DEFAULT_PAGE_SIZE, FieldFormat, FieldOp, FieldPredicate, MountPresetKind, NotPredicate,
    OrderDirection, OrderKind, RANDOM_ORDER_VERSION, ScopedOrder, SidebarPinState, TimeBound,
    TimeRangePredicate, VIEW_DEFINITION_PROPERTY, VIEW_ENABLED_PROPERTY, VIEW_SCHEMA_ID,
    VIEW_SPEC_VERSION, VIEW_TYPE, ViewActionSpec, ViewFieldDisplay, ViewLayout, ViewMountSpec,
    ViewPresentation, ViewRecord, ViewRecordList, ViewSource, ViewSourceKind, ViewSpec,
    WrappedTimeRange,
};
pub use plan::{
    MAX_CLUSTER_BUCKET_SIZE, PlanDigestInputs, RENDERER_VERSION, SIMILAR_MEDIA_BUCKET_SIZE,
    ViewPlan, cluster_bucket_label, parse_cluster_bucket_bounds, parse_cluster_key_num,
    renderer_version_tag, split_group,
};
pub use presets::{
    AppBuiltinMountRefs, AppBuiltinViewPreset, DateSourceLabel, NativeViewLayout,
    ProviderDiagnosticRule, ProviderManifestMetadata, ProviderSubscriptionCapabilities,
    ProviderViewSpec, SubscriptionTargetCapabilities, app_builtin_views,
    app_builtin_views_with_refs,
};
pub use query::{CompiledQuery, Match, OccurrenceMatch, QueryRef, QueryRegistry, QuerySpec};
pub use registry::{
    ActionCategory, ActionDescriptor, ActionRegistry, FieldCapabilities, FieldDescriptor,
    FieldOrigin, FieldRegistry, FieldValueType, validate_view_spec,
};
pub use schema::view_schema;
pub use service::{
    LOCATE_VIEW_ANCHOR_PATH, LocateViewAnchorPayload, QUERY_VIEW_PAGE_PATH, QueryViewPagePayload,
    RESOLVE_WORK_MEMBERS_PATH, ResolveMembersTarget, ResolveWorkMembersPayload,
    ResolvedMediaSequence, VIEW_QUERY_PATHS, ViewQueryClient, ViewQueryService, ViewQueryTarget,
    WorkspaceAuthorizer as ViewQueryWorkspaceAuthorizer,
};
pub use store::{MountDiffPreview, SaveAsResult, ViewStore};
pub use types::*;

impl super::Library {
    /// Unified `trove:view` persistence, reference validation, mount compilation, and Save-As.
    pub fn view_store(&self) -> ViewStore<'_> {
        ViewStore::new(self)
    }

    /// Execute scoped app view queries (`Works`, `Similar`) with keyset pagination and anchor relocation.
    pub fn view_engine(&self) -> AppViewEngine<'_> {
        AppViewEngine::new(self)
    }

    /// Borrow the existing Client. No pool, background owner, or persistent view
    /// table is created; the caller retains shutdown ownership.
    pub fn views(&self) -> Result<Views<'_, Self>, weft_core::ConnectError> {
        self.views_with_providers(&[])
    }

    /// Build views with manifest-declared provider branches and short codes.
    pub fn views_with_providers(
        &self,
        providers: &[ProviderViewSpec],
    ) -> Result<Views<'_, Self>, weft_core::ConnectError> {
        Views::new(
            self,
            presets::registry()?,
            presets::builtins_with_providers(providers),
        )
    }
}
