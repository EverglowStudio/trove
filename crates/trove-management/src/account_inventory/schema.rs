pub(crate) const TABLES: [&str; 5] = [
    "trove_management_inventory_scope",
    "trove_management_inventory_observation",
    "trove_management_inventory_batch",
    "trove_management_inventory_staged",
    "trove_management_inventory_cancel",
];

pub(super) mod scope {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_inventory_scope")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub account_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub collection: String,
        pub revision: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod observation {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_inventory_observation")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub account_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub collection: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub identity: String,
        pub target: String,
        pub present: bool,
        pub observed_at_ms: i64,
        pub renews_at_ms: Option<i64>,
        pub expires_at_ms: Option<i64>,
        pub payload: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod batch {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_inventory_batch")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub digest: String,
        pub provider_id: String,
        pub account_revision: i64,
        pub credential_revision: i64,
        pub observed_at_ms: i64,
        pub receipt: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod staged {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_inventory_staged")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub batch_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub identity: String,
        pub payload: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod cancellation {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_inventory_cancel")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub member: String,
        pub fenced: bool,
        pub preview_digest: String,
        pub confirm_command: Option<String>,
        pub payload: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) fn register(
    schema: weft_storage::schema::ProductSchema,
) -> weft_storage::schema::ProductSchema {
    schema
        .table(scope::Entity)
        .table(observation::Entity)
        .table(batch::Entity)
        .table(staged::Entity)
        .table(cancellation::Entity)
        .index(
            "trove_inventory_target",
            TABLES[1],
            &["account_id", "collection", "target"],
            false,
        )
        .index(
            "trove_inventory_renewal",
            TABLES[1],
            &["account_id", "renews_at_ms"],
            false,
        )
        .index(
            "trove_inventory_expiry",
            TABLES[1],
            &["account_id", "expires_at_ms"],
            false,
        )
        .index(
            "trove_billing_member",
            TABLES[4],
            &["member", "fenced"],
            false,
        )
        .index(
            "trove_billing_confirm_command",
            TABLES[4],
            &["confirm_command"],
            true,
        )
}
