pub(crate) const TABLES: [&str; 6] = [
    "trove_management_recently_deleted",
    "trove_management_recently_deleted_command",
    "trove_management_recently_deleted_revision",
    "trove_management_promotion_receipt",
    "trove_management_file_owner",
    "trove_management_publication_owner",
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
        pub source_variant_key: Option<String>,
        pub deleted_variant_key: Option<String>,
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

pub(super) mod promotion_receipt {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_promotion_receipt")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub source_artifact_id: String,
        pub provider: String,
        pub target_work_key: String,
        pub target_member_key: String,
        pub target_work_id: String,
        pub target_artifact_id: String,
        pub retired_work_id: Option<String>,
        pub transferred_bindings_json: String,
        pub intent_json: String,
        pub command_digest: String,
        pub status: String,
        pub created_at_ms: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod file_owner {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_file_owner")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub workspace: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub file_item_id: String,
        pub source_provider: String,
        pub work_key: String,
        pub member_key: String,
        pub variant_key: String,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub(super) mod publication_owner {
    use sea_orm::entity::prelude::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "trove_management_publication_owner")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub namespace: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub publication_scope: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub target_key: String,
        pub workspace: String,
        pub source_provider: String,
        pub work_key: String,
        pub member_key: String,
        pub variant_key: String,
        pub source_identity: Option<String>,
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
        .table(promotion_receipt::Entity)
        .table(file_owner::Entity)
        .table(publication_owner::Entity)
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
            &[
                "workspace",
                "source_member_key",
                "source_variant_key",
                "state",
            ],
            false,
        )
        .index(
            "trove_recently_deleted_work",
            TABLES[0],
            &["workspace", "source_work_key", "state"],
            false,
        )
        .index(
            "trove_promotion_receipt_target_artifact",
            TABLES[3],
            &["workspace", "target_artifact_id"],
            false,
        )
        .index(
            "trove_promotion_receipt_target_member",
            TABLES[3],
            &["workspace", "target_member_key"],
            false,
        )
        .index(
            "trove_file_owner_member",
            TABLES[4],
            &["workspace", "member_key", "variant_key"],
            false,
        )
        .index(
            "trove_publication_owner_member",
            TABLES[5],
            &["workspace", "member_key", "variant_key"],
            false,
        )
}
