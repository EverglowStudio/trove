//! Read-only derived views over canonical metadata. Definitions, directory
//! identities and generations are shared by CLI/UI and the mount producer.
mod backend;
mod calendar;
mod executor;
mod lower;
pub mod names;
mod plan;
pub mod presets;
mod query;
pub mod read;
#[cfg(not(target_arch = "wasm32"))]
mod retained;
mod types;
#[cfg(not(target_arch = "wasm32"))]
pub use retained::{RetainedView, RetainedViewPlan, RetainedViewRead};

pub use executor::{Views, validate_components};
pub use plan::{ViewPlan, split_group};
pub use query::{CompiledQuery, Match, OccurrenceMatch, QueryRef, QueryRegistry, QuerySpec};
pub use types::*;

impl super::Library {
    /// Borrow the existing Client. No pool, background owner, or persistent view
    /// table is created; the caller retains shutdown ownership.
    pub fn views(&self) -> Result<Views<'_, Self>, weft_core::ConnectError> {
        Views::new(self, presets::registry()?, presets::builtins())
    }
}
