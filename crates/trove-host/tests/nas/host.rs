// Keep the host's test hooks, but leave its unit suites to the trove-nas binary.
macro_rules! nas_unit_tests {
    ($($tokens:tt)*) => {};
}

#[path = "../../src/bin/trove-nas/config.rs"]
mod config;
#[path = "../../src/bin/host_support/mod.rs"]
mod host_support;
#[path = "../../src/bin/trove-nas/layout.rs"]
mod layout;
#[path = "../../src/bin/trove-nas-mount/pair.rs"]
mod pair;
#[path = "../../src/bin/trove-nas/retention.rs"]
mod retention;
#[path = "../../src/bin/trove-nas/runtime.rs"]
pub mod runtime;
#[path = "../../src/bin/trove-nas/schema.rs"]
mod schema;
#[path = "../../src/bin/trove-nas/transport.rs"]
mod transport;
#[path = "../../src/bin/writeback/mod.rs"]
pub mod writeback;
