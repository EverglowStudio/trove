//! Live async session runtime drivers bridging `rust-state` features to
//! `trove_core::library::Library` (all targets including `wasm32`) and
//! `trove_management` (native targets only).

pub mod library;
#[cfg(not(target_arch = "wasm32"))]
pub mod management;

pub use library::{
    ActionSnapshot, LiveActionCenter, LiveInspectorSession, LiveViewEditorSession, LiveViewSession,
    build_media_sequence_from_page, collect_requested_display_fields, execute_action_work,
    execute_action_work_with_store, execute_inspector_work, execute_view_editor_work,
    execute_view_work, project_directory_page_to_rows, project_query_page_to_resident,
    project_query_page_to_resident_with_fields, project_search_page_to_resident,
    read_consistent_view_record,
};
#[cfg(not(target_arch = "wasm32"))]
pub use management::{
    ManagementBackend, ManagementOpsDriver, execute_route_work, execute_subscription_work,
    resolve_authoritative_node_id,
};
