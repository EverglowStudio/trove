pub(crate) const TABLES: [&str; 3] = [
    "trove_management_recently_deleted",
    "trove_management_recently_deleted_command",
    "trove_management_recently_deleted_revision",
];

pub(super) mod entry {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_recently_deleted")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub trash_id: String,
        pub workspace: String,
        pub operator: String,
        pub deletion_revision: i64,
        pub expires_at_ms: i64,
        pub state: i32,
        pub file_hash: String,
        pub source_member_key: Option<String>,
        pub source_work_key: Option<String>,
        pub entry: Vec<u8>,
        pub origin: Option<Vec<u8>>,
        pub display_name: Option<String>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod revision {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_recently_deleted_revision")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub operator: String,
        pub value: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod command {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_recently_deleted_command")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub operator: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub command_id: String,
        pub digest: String,
        pub receipt: Vec<u8>,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) fn register(
    schema: weft_storage::schema::ProductSchema,
) -> weft_storage::schema::ProductSchema {
    schema
        .table(entry::Entity)
        .table(command::Entity)
        .table(revision::Entity)
        .index(
            "trove_recently_deleted_name",
            TABLES[0],
            &["workspace", "operator", "display_name"],
            true,
        )
        .index(
            "trove_recently_deleted_next_expiry",
            TABLES[0],
            &["workspace", "operator", "state", "expires_at_ms"],
            false,
        )
        .index(
            "trove_recently_deleted_page",
            TABLES[0],
            &["workspace", "operator", "state", "trash_id"],
            false,
        )
        .index(
            "trove_recently_deleted_expiry",
            TABLES[0],
            &["state", "expires_at_ms"],
            false,
        )
        .index(
            "trove_recently_deleted_file",
            TABLES[0],
            &["file_hash", "state"],
            false,
        )
        .index(
            "trove_recently_deleted_source",
            TABLES[0],
            &["workspace", "source_member_key", "state"],
            false,
        )
        .index(
            "trove_recently_deleted_work",
            TABLES[0],
            &["workspace", "source_work_key", "state"],
            false,
        )
}
