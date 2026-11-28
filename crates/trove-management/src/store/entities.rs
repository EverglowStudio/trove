// Four fixed business variants share the same indexed identity and revision
// envelope. There are no arbitrary attributes or EAV query semantics.
pub mod record {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_record")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub kind: String,
        pub workspace: String,
        pub provider: String,
        pub remote_key: Option<String>,
        pub subscription_id: String,
        pub next_check_at_ms: Option<i64>,
        pub source_id: String,
        pub revision: i64,
        pub payload: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
pub mod metadata {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_metadata")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub schema_version: i32,
        pub sequence: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
/// Non-secret local configuration only; no captured material or rule snapshot.
pub mod browser_watch {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_browser_watch")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub binding_id: String,
        pub account_id: String,
        pub browser_id: String,
        pub tab_id: i64,
        pub page_url: String,
        pub extension_origin: String,
        pub enabled: bool,
        pub revision: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
pub mod receipt {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_receipt")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub command_id: String,
        pub digest: String,
        pub sequence: i64,
        pub mutation: Vec<u8>,
        pub result: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
pub mod binding {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_binding")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub command_id: String,
        pub digest: String,
        pub source_id: String,
        pub payload: Vec<u8>,
        pub original_hash: Option<String>,
        pub original_size: Option<i64>,
        pub output_hash: Option<String>,
        pub output_size: Option<i64>,
        pub release_phase: Option<String>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod named_uuid {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_named_uuid")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub key: Vec<u8>,
        pub id: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod subscription_runtime {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_subscription_runtime")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub subscription_item_id: String,
        pub workspace_id: String,
        pub provider_id: String,
        pub checkpoint_bytes: Vec<u8>,
        pub backfill_windows: Vec<u8>,
        pub retry_keys: Vec<u8>,
        pub skip_keys: Vec<u8>,
        pub seeded: bool,
        pub next_check_at_ms: Option<i64>,
        pub active_command_id: Option<String>,
        pub paused_reason: Option<String>,
        pub paused_credential_revision: Option<i64>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod subscription_run {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_subscription_run_history")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub command_id: String,
        pub subscription_item_id: String,
        pub execution_node_id: String,
        pub window_id: Option<String>,
        pub dry_request: Option<Vec<u8>>,
        pub start_selectors: Vec<u8>,
        pub started_at_ms: i64,
        pub finished_at_ms: Option<i64>,
        pub state: String,
        pub discovered: i64,
        pub skipped: i64,
        pub published: i64,
        pub failed: i64,
        pub error: Option<i32>,
        pub previous_checkpoint: Vec<u8>,
        pub committed_checkpoint: Vec<u8>,
        pub compact_pending: bool,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
