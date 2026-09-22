//! Node-owned external effects. SQL facts are independent of provider payloads.

pub mod operation {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_external_operation")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub node_id: String,
        pub workspace_id: String,
        pub source_id: String,
        pub source_revision: i64,
        pub account_id: String,
        pub account_revision: i64,
        pub credential_revision: i64,
        pub remote_account_id: String,
        pub credential_digest: String,
        pub provider: String,
        pub artifact: String,
        pub capability: String,
        pub identity_format: String,
        pub identity_version: i32,
        pub source_key: String,
        pub guard_key: String,
        pub selection_format: String,
        pub selection_version: i32,
        pub selection_digest: String,
        pub selection: Vec<u8>,
        pub execution: Vec<u8>,
        pub descriptor: Vec<u8>,
        pub revision: i64,
        pub phase: String,
        pub quote_revision: Option<i64>,
        pub quote_digest: Option<String>,
        pub request_digest: Option<String>,
        pub quote: Option<Vec<u8>>,
        pub confirmation_id: Option<String>,
        pub consent: Option<Vec<u8>>,
        pub consent_source: Option<String>,
        pub confirmed_at_ms: Option<i64>,
        pub parent_dispatch: Option<String>,
        pub last_dispatch: Option<String>,
        pub reference: Option<Vec<u8>>,
        pub observation: Option<Vec<u8>>,
        pub publication: Option<Vec<u8>>,
        pub cancel_requested: bool,
        pub locally_drained: bool,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod command {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_external_command")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub node_id: String,
        pub operation_id: String,
        pub kind: String,
        pub digest: String,
        pub publication: Option<Vec<u8>>,
        pub result: Option<Vec<u8>>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod dispatch {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_external_dispatch")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub node_id: String,
        pub operation_id: String,
        pub parent_id: Option<String>,
        pub operation_revision: i64,
        pub confirmation_id: String,
        pub quote_digest: String,
        pub request_digest: String,
        pub quote: Vec<u8>,
        pub request: Vec<u8>,
        pub consent_source: String,
        pub confirmed_at_ms: i64,
        pub phase: String,
        pub outcome: Option<Vec<u8>>,
        /// Host-observed uncertainty has no fabricated provider response.
        pub uncertainty: Option<String>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod source_guard {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_external_source_guard")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub key: String,
        pub node_id: String,
        pub workspace_id: String,
        pub source_id: String,
        pub account_id: String,
        pub provider: String,
        pub capability: String,
        pub identity_format: String,
        pub identity_version: i32,
        pub source_key: String,
        pub operation_id: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod account_gate {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_account_gate")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub node_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub account_id: String,
        pub credential_revision: i64,
        pub next_request_ms: i64,
        pub retry_at_ms: i64,
        pub auth_paused: bool,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
