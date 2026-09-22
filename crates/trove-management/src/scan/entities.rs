//! Explicit query keys and transaction fences for provider-independent scans.
//! Opaque values carry a format, byte length and digest; none is an SQL query.

pub mod scope {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_scan_scope")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub publication_scope: String,
        pub workspace_id: String,
        pub provider: String,
        pub source_id: String,
        pub account_id: String,
        pub association_id: Option<String>,
        pub artifact: String,
        pub identity_format: String,
        pub state_format: String,
        pub selection_digest: String,
        pub binding: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod head {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_scan_head")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub scope_id: String,
        pub revision: i64,
        pub state_set_id: Option<String>,
        pub header: Option<Vec<u8>>,
        pub scan_id: Option<String>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod state_set {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_scan_state_set")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub scope_id: String,
        pub scan_id: String,
        pub entries: i64,
        pub sealed: bool,
        pub digest: String,
        pub fold: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod state_entry {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_scan_state_entry")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub set_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub ordinal: i64,
        pub set: String,
        pub key: String,
        pub set_digest: String,
        pub key_digest: String,
        pub format: String,
        pub length: i64,
        pub digest: String,
        pub payload: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod run {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_scan")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub command_id: String,
        pub request_digest: String,
        pub scope_id: String,
        pub node_id: String,
        pub state: String,
        pub details: String,
        pub revision: i64,
        pub owner: Option<String>,
        pub cancel_requested: bool,
        pub publication_started: bool,
        pub source_revision: i64,
        pub account_revision: i64,
        pub credential_digest: String,
        pub credential_revision: i64,
        pub association_revision: Option<i64>,
        pub subscription_id: Option<String>,
        pub subscription_revision: Option<i64>,
        pub step: i64,
        pub previous_digest: String,
        pub continuation: Option<Vec<u8>>,
        pub pending_read: Option<Vec<u8>>,
        pub pending_read_digest: Option<String>,
        pub pages: i64,
        pub page_parts: i64,
        pub candidate_entries: i64,
        pub records: i64,
        pub outcomes: i64,
        pub request: Vec<u8>,
        pub binding: Vec<u8>,
        pub result: Option<Vec<u8>>,
        pub descriptor: Vec<u8>,
        pub prepared_seal: Option<Vec<u8>>,
        pub prepared_digest: Option<String>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod run_head {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_scan_run_head")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub scan_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub slot: i32,
        pub scope_id: String,
        pub old_revision: i64,
        pub old_state_set_id: Option<String>,
        pub candidate_set_id: String,
        pub candidate_header: Option<Vec<u8>>,
        pub prepared: bool,
        pub committed_revision: Option<i64>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod step {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_scan_step")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub scan_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub number: i64,
        pub request_digest: String,
        pub response_digest: String,
        pub previous_digest: String,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod page {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_scan_page")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub scan_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub key: String,
        pub lane: String,
        pub number: i64,
        pub parts: i64,
        pub first_record: i64,
        pub records: i64,
        pub digest: String,
        pub sealed: bool,
        pub seal: Option<Vec<u8>>,
        pub fold: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod page_part {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_scan_page_part")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub scan_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub page_key: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub index: i64,
        pub format: String,
        pub length: i64,
        pub digest: String,
        pub payload: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod record {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_scan_record")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub scan_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub ordinal: i64,
        pub page_key: String,
        pub position: i64,
        pub object_key: String,
        pub source_version: String,
        pub format: String,
        pub length: i64,
        pub digest: String,
        pub observation: Vec<u8>,
        pub decision: Option<Vec<u8>>,
        pub decision_digest: Option<String>,
        pub decision_kind: Option<String>,
        pub job_command_id: Option<String>,
        pub job_request_digest: Option<String>,
        pub job_request: Option<Vec<u8>>,
        pub job_submitted: bool,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod outcome {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_scan_outcome")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub scan_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub ordinal: i64,
        pub kind: String,
        pub job_command_id: Option<String>,
        pub request_digest: Option<String>,
        pub target_key: Option<String>,
        pub digest: String,
        pub proof: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod object {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_source_object")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub publication_scope: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub key: String,
        pub source_id: String,
        pub canonical_id: String,
        pub item_id: Option<String>,
        pub object_revision: Option<i64>,
        pub source_version: String,
        pub publication_ref: Option<Vec<u8>>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod target_proof {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_scan_target_proof")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub scan_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub ordinal: i64,
        #[sea_orm(primary_key, auto_increment = false)]
        pub target_key: String,
        pub job_command_id: String,
        pub digest: String,
        pub proof: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}
