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
pub use footprint::ViewFootprint;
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
pub use compiler::{ViewCompiler, ViewReadSnapshot};

pub use executor::{ImportDayPartitions, PartitionedViewRefresh, Views, validate_components};
pub use plan::{RENDERER_VERSION, ViewPlan, split_group};
pub use presets::{
    DateSourceLabel, NativeViewLayout, ProviderDiagnosticRule, ProviderManifestMetadata,
    ProviderSubscriptionCapabilities, ProviderViewSpec, SubscriptionTargetCapabilities,
};
pub use query::{CompiledQuery, Match, OccurrenceMatch, QueryRef, QueryRegistry, QuerySpec};
pub use saved::{SavedView, SavedViewList, SavedViews};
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
