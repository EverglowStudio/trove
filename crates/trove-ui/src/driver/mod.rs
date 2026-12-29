//! Live async session runtime drivers bridging `rust-state` features to
//! `trove_core::library::Library` and `trove_management` across native and `wasm32` targets.

pub mod library;
pub mod management;
pub mod management_fetch;
mod projection;
pub use projection::RowProjection;

pub use library::{
    ActionSnapshot, CANONICAL_BUILTIN_SIMILAR_SEED, CommitSettlementCheck, LiveActionCenter,
    LiveConnectionSession, LiveInspectorSession, LiveViewEditorSession, LiveViewSession,
    ResolvedMediaSequenceAnchor, ResolvedViewReference, SequenceBoundaryPage,
    SyncWatermarkSnapshot, build_media_sequence_from_page, builtin_view_external_id,
    check_commit_settled, classify_reconcile_connect_error, collect_requested_display_fields,
    confirm_remote_watermark_snapshot, connection_intent_for_action_receipt,
    connection_intent_for_view_save, execute_action_work, execute_action_work_with_store,
    execute_connection_work, execute_inspector_work, execute_view_editor_work, execute_view_work,
    fetch_media_sequence_boundary, fulfill_media_stage_boundary_request,
    hydrate_search_page_to_resident, item_version_dominates, list_persisted_views,
    persist_builtin_view, prepare_editor_intent, prepare_view_intent,
    prepare_view_row_action_intent, project_directory_page_to_rows, project_query_page_to_resident,
    project_query_page_to_resident_with_context,
    project_query_page_to_resident_with_context_and_version,
    project_query_page_to_resident_with_fields, project_search_page_to_resident,
    propagate_rerandomize_to_sibling_views, propagate_rerandomize_to_sibling_views_with_version,
    propagate_work_rating_to_views, propagate_work_rating_with_version_to_views,
    query_library_sync_watermark, query_remote_watermark_confirmation,
    query_view_page_prefer_store, read_consistent_view_record, resolve_media_sequence_for_source,
    resolve_similar_cluster_members_prefer_store, resolve_view_reference,
    resolve_work_members_prefer_store, try_hydrate_search_page_to_resident,
};
pub use management::{
    ClockFn, ManagementBackend, ManagementOpsDriver, execute_activity_work, execute_route_work,
    execute_subscription_work, resolve_authoritative_node_id,
};
pub use management_fetch::{
    MANAGEMENT_HEADER_NAME, MANAGEMENT_SERVICE_PREFIX, MAX_MANAGEMENT_ELEMENT_MEMORY_BYTES,
    MAX_MANAGEMENT_MESSAGE_BYTES, ManagementAuthHandle, RestrictedManagementFetchConfig,
    RestrictedManagementTransport, RevocableRedactedBody, redact_management_connect_error,
    redact_management_error, static_connect_error_message, validate_management_endpoint,
};
#[cfg(target_arch = "wasm32")]
pub use management_fetch::{RestrictedManagementFetchTransport, WasmFetchBody, WasmFetchTransport};
