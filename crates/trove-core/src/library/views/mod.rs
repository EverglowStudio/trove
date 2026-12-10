//! Derived views over canonical metadata. Saved definitions are ordinary Items;
//! their directory namespaces remain read-only for CLI/UI and mount consumers.
mod backend;
mod calendar;
#[cfg(not(target_arch = "wasm32"))]
mod compiler;
pub mod date_layout;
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
pub mod names;
mod plan;
pub mod presets;
mod query;
pub mod read;
mod readable_names;
pub mod saved;
mod types;
#[cfg(not(target_arch = "wasm32"))]
pub use compiler::{ViewCompilationCache, ViewCompiler, ViewReadSnapshot};

pub use executor::{
    DEFAULT_MATERIALIZE_MAX_ENTRIES, DEFAULT_MATERIALIZE_MEMORY_BUDGET_BYTES, ImportDayPartitions,
    MaterializeBudget, MaterializeStats, MaterializedDirectory, PartitionedViewRefresh, Views,
    validate_components,
};
pub use plan::{
    MAX_CLUSTER_BUCKET_SIZE, PlanDigestInputs, RENDERER_VERSION, SIMILAR_MEDIA_BUCKET_SIZE,
    ViewPlan, cluster_bucket_label, parse_cluster_bucket_bounds, parse_cluster_key_num,
    renderer_version_tag, split_group,
};
pub use presets::{
    DateSourceLabel, NativeViewLayout, ProviderDiagnosticRule, ProviderManifestMetadata,
    ProviderSubscriptionCapabilities, ProviderViewSpec, SubscriptionTargetCapabilities,
};
pub use query::{CompiledQuery, Match, OccurrenceMatch, QueryRef, QueryRegistry, QuerySpec};
pub use saved::{SavedPresetKind, SavedView, SavedViewList, SavedViews};
pub use types::*;

impl super::Library {
    /// Saved definitions use the existing Item transport and mutation receipts.
    pub fn saved_views(&self) -> SavedViews<'_> {
        SavedViews::new(self)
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
