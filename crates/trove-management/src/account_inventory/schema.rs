pub(crate) const TABLES: [&str; 9] = [
    "trove_management_inventory_scope",
    "trove_management_inventory_observation",
    "trove_management_inventory_batch",
    "trove_management_inventory_staged",
    "trove_management_inventory_cancel",
    "trove_management_inventory_attribute",
    "trove_management_inventory_rule",
    "trove_management_inventory_association",
    "trove_management_inventory_publication",
];

pub(crate) mod rule {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_inventory_rule")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub account_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub collection: String,
        pub revision: i64,
        pub next_pull_at_ms: Option<i64>,
        pub pull_command: Option<String>,
        pub last_pull: Option<String>,
        pub payload: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod association {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_inventory_association")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub account_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub collection: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub target: String,
        pub workspace_id: String,
        pub item_id: String,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod publication {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_inventory_publication")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub batch_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub target: String,
        pub account_id: String,
        pub collection: String,
        pub workspace_id: String,
        pub draft: Vec<u8>,
        pub finished: bool,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod scope {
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

pub(crate) mod observation {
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
        pub subject: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod attribute {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_inventory_attribute")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub account_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub collection: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub identity: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub name: String,
        pub text_value: Option<String>,
        pub bool_value: Option<bool>,
        pub integer_value: Option<i64>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) mod batch {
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
        pub applied: bool,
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

pub(crate) mod cancellation {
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
        .table(attribute::Entity)
        .table(rule::Entity)
        .table(association::Entity)
        .table(publication::Entity)
        .index(
            "trove_inventory_rule_due",
            TABLES[6],
            &["next_pull_at_ms"],
            false,
        )
        .index(
            "trove_inventory_batch_applied",
            TABLES[2],
            &["applied"],
            false,
        )
        .index(
            "trove_inventory_target",
            TABLES[1],
            &["account_id", "collection", "target"],
            false,
        )
        .index(
            "trove_inventory_attribute_date",
            TABLES[5],
            &["account_id", "name", "integer_value"],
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
