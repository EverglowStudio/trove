#![cfg(unix)]
#![forbid(unsafe_code)]

use sea_orm::{
    ConnectOptions, ConnectionTrait, Database,
    sea_query::{Alias, ColumnDef, Expr, ExprTrait, Query, Table},
};
use std::{collections::BTreeMap, fs, path::Path};
use trove_management::ManagementStore;

const CURRENT_MANAGEMENT_VERSION: i32 = 19;
const PREVIOUS_RELEASE_MANAGEMENT_VERSION: i32 = 11;

fn snapshot(root: &Path) -> BTreeMap<String, (String, std::time::SystemTime)> {
    fs::read_dir(root)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().to_str().unwrap().to_owned(),
                (
                    blake3::hash(&fs::read(entry.path()).unwrap())
                        .to_hex()
                        .to_string(),
                    entry.metadata().unwrap().modified().unwrap(),
                ),
            )
        })
        .collect()
}

async fn unchanged_check(root: &Path) -> trove_management::Result<()> {
    let before = snapshot(root);
    let mut options =
        ConnectOptions::new(format!("sqlite:{}?mode=ro", root.join("data.db").display()));
    options
        .max_connections(1)
        .min_connections(1)
        .sqlx_logging(false)
        .map_sqlx_sqlite_opts(|options| {
            options
                .read_only(true)
                .create_if_missing(false)
                .immutable(true)
                .pragma("query_only", "ON")
        });
    let connection = Database::connect(options).await.unwrap();
    let result = ManagementStore::check_offline(&connection).await;
    // A valid schema must still reject writes on the borrowed connection.
    let update = Query::update()
        .table(Alias::new("trove_management_metadata"))
        .value(Alias::new("sequence"), Expr::val(0))
        .to_owned();
    assert!(connection.execute(&update).await.is_err());
    connection.close().await.unwrap();
    assert_eq!(snapshot(root), before, "borrowed check changed DB/WAL/SHM");
    result
}

#[tokio::test]
async fn current_schema_can_reopen_and_pass_the_read_only_check() {
    let temporary = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temporary.path().join("data.db").display());
    for _ in 0..2 {
        let platform = weft_storage::Store::open(&url).await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let tables = Query::select()
            .column(Alias::new("name"))
            .from(Alias::new("sqlite_schema"))
            .and_where(Expr::col(Alias::new("type")).eq("table"))
            .to_owned();
        for row in platform.connection().query_all(&tables).await.unwrap() {
            let name: String = row.try_get("", "name").unwrap();
            assert!(
                !name.starts_with("trove_management_scan")
                    && name != "trove_management_source_object",
                "retired table {name}"
            );
        }
        drop(store);
        platform.close().await.unwrap();
        unchanged_check(temporary.path()).await.unwrap();
    }
}

async fn assert_schema_version_boundary(url: &str) {
    let platform = weft_storage::Store::open(url).await.unwrap();
    drop(ManagementStore::open(&platform).await.unwrap());
    let db = platform.connection();
    let table = Alias::new("trove_management_metadata");
    let column = Alias::new("schema_version");
    let query = Query::select()
        .column(column.clone())
        .from(table.clone())
        .to_owned();
    let version = || async {
        db.query_one(&query)
            .await
            .unwrap()
            .unwrap()
            .try_get::<i32>("", "schema_version")
            .unwrap()
    };
    assert_eq!(version().await, CURRENT_MANAGEMENT_VERSION);
    for unsupported in [
        PREVIOUS_RELEASE_MANAGEMENT_VERSION,
        CURRENT_MANAGEMENT_VERSION - 1,
        CURRENT_MANAGEMENT_VERSION + 1,
    ] {
        let update = Query::update()
            .table(table.clone())
            .value(column.clone(), unsupported)
            .to_owned();
        assert_eq!(db.execute(&update).await.unwrap().rows_affected(), 1);
        assert!(matches!(
            ManagementStore::open(&platform).await,
            Err(trove_management::Error::Schema)
        ));
        assert!(matches!(
            ManagementStore::check_offline(db).await,
            Err(trove_management::Error::Schema)
        ));
        assert!(matches!(
            ManagementStore::recover_offline(db).await,
            Err(trove_management::Error::Schema)
        ));
        assert_eq!(version().await, unsupported);
    }
    let restore = Query::update()
        .table(table)
        .value(column, CURRENT_MANAGEMENT_VERSION)
        .to_owned();
    db.execute(&restore).await.unwrap();
    drop(ManagementStore::open(&platform).await.unwrap());
    ManagementStore::check_offline(db).await.unwrap();
    let retired = Table::alter()
        .table(Alias::new("trove_management_record"))
        .add_column(ColumnDef::new(Alias::new("subscription_id")).string())
        .to_owned();
    db.execute(&retired).await.unwrap();
    assert!(matches!(
        ManagementStore::open(&platform).await,
        Err(trove_management::Error::Schema)
    ));
    assert!(matches!(
        ManagementStore::check_offline(db).await,
        Err(trove_management::Error::Schema)
    ));
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_rejects_previous_and_future_management_versions() {
    let root = tempfile::tempdir().unwrap();
    assert_schema_version_boundary(&format!(
        "sqlite:{}",
        root.path().join("version.db").display()
    ))
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh, isolated PostgreSQL database"]
async fn postgres_rejects_previous_and_future_management_versions() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    weft_storage::Store::migrate(&url).await.unwrap();
    assert_schema_version_boundary(&url).await;
}

#[tokio::test]
async fn shared_only_schema_is_rejected_without_initializing_product_tables() {
    let temporary = tempfile::tempdir().unwrap();
    let platform = weft_storage::Store::open(&format!(
        "sqlite:{}",
        temporary.path().join("data.db").display()
    ))
    .await
    .unwrap();
    platform.close().await.unwrap();
    assert!(unchanged_check(temporary.path()).await.is_err());
}
