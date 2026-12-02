use weft_storage::schema::ProductSchema;

pub(crate) const TABLES: [&str; 3] = [
    "trove_management_maintenance_plan",
    "trove_management_maintenance_run",
    "trove_management_maintenance_finding",
];

pub(super) mod plan {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_maintenance_plan")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub enabled: bool,
        pub revision: i64,
        pub next_slot: i64,
        pub payload: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod run {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_maintenance_run")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        pub plan_id: String,
        pub plan_revision: i64,
        pub slot: i64,
        pub generation: i64,
        pub report_head: i64,
        pub terminal: bool,
        pub cancel_requested: bool,
        pub plan: Vec<u8>,
        pub payload: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod finding {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_maintenance_finding")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub run_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub key: String,
        pub sequence: i64,
        pub payload: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) fn register(schema: ProductSchema) -> ProductSchema {
    schema
        .table(plan::Entity)
        .table(run::Entity)
        .table(finding::Entity)
        .index(
            "trove_maintenance_due",
            TABLES[0],
            &["enabled", "next_slot"],
            false,
        )
        .index(
            "trove_maintenance_active",
            TABLES[1],
            &["terminal", "id"],
            false,
        )
        .index(
            "trove_maintenance_slot",
            TABLES[1],
            &["plan_id", "plan_revision", "slot"],
            true,
        )
        .index(
            "trove_maintenance_finding_sequence",
            TABLES[2],
            &["run_id", "sequence"],
            true,
        )
}
