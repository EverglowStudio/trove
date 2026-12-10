//! SeaORM entity definitions for the independent `<data_root>/enrichment.sqlite` store.
//!
//! Strictly isolated from `ManagementStore` (schema v19) and `library.sqlite` so
//! existing production PostgreSQL and Mac SQLite databases open with zero migration.

pub mod metadata {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_enrich_metadata")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub schema_version: i32,
        pub created_at_ms: i64,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

pub mod run {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_enrich_run")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub run_id: String,
        pub library_id: String,
        pub state: String,
        pub mode: String,
        pub route_policy_json: String,
        pub options_json: String,
        pub active_auth_scopes_json: String,
        pub preview_generation: i64,
        pub cursor_json: Option<String>,
        pub scanned_count: i64,
        pub fetched_count: i64,
        pub cache_hit_count: i64,
        pub cache_miss_count: i64,
        pub negative_cache_hit_count: i64,
        pub candidate_count: i64,
        pub applied_count: i64,
        pub skipped_locked_count: i64,
        pub conflict_count: i64,
        pub last_error: Option<String>,
        pub created_at_ms: i64,
        pub updated_at_ms: i64,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

pub mod target {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_enrich_target")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub target_id: String,
        pub run_id: String,
        pub work_item_id: String,
        pub base_version_json: String,
        pub base_body_clock_json: String,
        pub target_fingerprint: String,
        pub status: String,
        pub derived_keys_json: String,
        pub updated_at_ms: i64,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

pub mod fetch_cache {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_enrich_fetch_cache")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub cache_key: String,
        pub provider_id: String,
        pub capability_version: i32,
        pub rule_version: String,
        pub auth_scope: String,
        pub canonical_key: String,
        pub covered_fields_json: String,
        pub lossy: bool,
        pub status: String,
        pub payload_json: String,
        pub fetched_at_ms: i64,
        pub expires_at_ms: i64,
        pub retry_after_ms: Option<i64>,
        pub diagnostic: Option<String>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

pub mod candidate {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_enrich_candidate")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub candidate_id: String,
        pub run_id: String,
        pub target_id: String,
        pub work_item_id: String,
        pub source_kind: String,
        pub source_id: String,
        pub auth_scope: String,
        pub source_tier: String,
        pub matched_key_kind: String,
        pub canonical_external_id: Option<String>,
        pub raw_confidence_bps: i32,
        pub distance_bps: i32,
        pub confidence_bps: i32,
        pub lossy: bool,
        pub recommendation: String,
        pub penalty_breakdown_json: String,
        pub patch_json: String,
        pub candidate_digest: String,
        pub created_at_ms: i64,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

pub mod decision {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_enrich_decision")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub decision_id: String,
        pub run_id: String,
        pub preview_generation: i64,
        pub work_item_id: String,
        pub field_path: String,
        pub auth_scope: String,
        pub action: String,
        pub chosen_candidate_id: Option<String>,
        pub chosen_candidate_digest: Option<String>,
        pub proposed_value_json: String,
        pub base_value_json: String,
        pub overruled_json: String,
        pub decided_by: String,
        pub applied_run_id: Option<String>,
        pub updated_at_ms: i64,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

pub mod rejected_digest {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_enrich_rejected_digest")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub work_item_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub field_path: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub candidate_digest: String,
        pub run_id: String,
        pub rejected_at_ms: i64,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

pub mod field_owner {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_enrich_field_owner")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub work_item_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub field_path: String,
        pub owner: String,
        pub source_tier: String,
        pub confidence_bps: i32,
        pub updated_at_ms: i64,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

pub mod apply_intent {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_enrich_apply_intent")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub intent_id: String,
        pub run_id: String,
        pub work_item_id: String,
        pub intent_kind: String,
        pub command_id: String,
        pub expected_graph_version_json: String,
        pub expected_body_version_json: String,
        pub decision_metas_json: String,
        pub plan_json: Option<String>,
        pub body_payload_blake3: Option<String>,
        pub body_text: Option<String>,
        pub target_body_item_id: Option<String>,
        pub phase: String,
        pub last_error: Option<String>,
        pub created_at_ms: i64,
        pub updated_at_ms: i64,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}
