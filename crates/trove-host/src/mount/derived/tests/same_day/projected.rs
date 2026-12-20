//! Read-only benchmark input. The first 128 bindings go through the real
//! projector. Clone those row shapes in one transaction for the remainder.
//! This is a disposable view projection, never a writable library or a CRDT
//! fixture. Only the date-type read path is measured.
use super::*;
use std::{env, fs, path::Path};
use weft_storage::{
    Store,
    sea_orm::{
        ConnectionTrait, DatabaseTransaction, DbBackend, TransactionTrait,
        sea_query::{ColumnDef, Expr, ExprTrait, Query, Table},
    },
};

const REAL: usize = 128;
const STAGE: &str = "day_inputs";
const ITEM: &str = "weft_item";
const EDGE: &str = "weft_item_edge";
const IDS: [&str; 5] = ["work", "artifact", "body", "link", "binding"];
const ITEM_COLUMNS: &[&str] = &[
    "local_id",
    "space_id",
    "item_id",
    "shuffle_key",
    "doc_id",
    "created_by",
    "kind",
    "types",
    "alive",
    "file_hash",
    "file_size",
    "media_type",
    "projected_bytes",
    "valid_from",
    "title",
    "title_sort",
    "properties",
    "body_ref",
];
const EDGE_COLUMNS: &[&str] = &[
    "local_id",
    "space_id",
    "edge_id",
    "doc_id",
    "created_by",
    "parent_id",
    "child_id",
    "parent_key",
    "child_key",
    "relation_id",
    "types",
    "position",
    "alive",
    "projected_bytes",
    "valid_from",
    "name",
    "properties",
];

fn ids(n: usize) -> [Uuid; 5] {
    std::array::from_fn(|slot| Uuid::from_u128((5 * n + slot) as u128))
}

fn address(value: i64) -> i64 {
    let key = format!("{:017x}", i128::from(value) + (1_i128 << 63));
    i64::from_be_bytes(
        blake3::hash(key.as_bytes()).as_bytes()[..8]
            .try_into()
            .unwrap(),
    )
}

async fn inputs(tx: &DatabaseTransaction, count: usize) {
    const INTS: [&str; 4] = ["ordinal", "imported", "ordinal_address", "imported_address"];
    const TEXT: [&str; 6] = [
        "work_title",
        "artifact_title",
        "body_title",
        "hash",
        "art_props",
        "binding_props",
    ];
    let mut table = Table::create();
    table.table(STAGE).temporary();
    for name in IDS {
        table.col(ColumnDef::new(name).blob().not_null());
    }
    for name in INTS {
        table.col(ColumnDef::new(name).big_integer().not_null());
    }
    for name in TEXT {
        table.col(ColumnDef::new(name).text().not_null());
    }
    tx.execute(&table).await.unwrap();
    for start in (REAL + 1..=count).step_by(512) {
        let mut insert = Query::insert();
        insert
            .into_table(STAGE)
            .columns(IDS.into_iter().chain(INTS).chain(TEXT));
        for n in start..=(start + 511).min(count) {
            let ordinal = n as i64;
            let imported = DAY + (count - n) as i64;
            let artifact = serde_json::json!({
                (MEDIA_KIND): "video", (TimeField::FirstImport.property()): imported,
            });
            let binding = serde_json::json!({(MEDIA_ROLE): "primary", (PAGE_ORDINAL): ordinal});
            insert
                .values(
                    ids(n)
                        .into_iter()
                        .map(|id| Expr::val(id.as_bytes().to_vec()))
                        .chain([
                            Expr::val(ordinal),
                            Expr::val(imported),
                            Expr::val(address(ordinal)),
                            Expr::val(address(imported)),
                            Expr::val(title(n, count)),
                            Expr::val(format!("a{n}")),
                            Expr::val(format!("video-{n:05}.mp4")),
                            Expr::val(file(n).hash),
                            Expr::val(artifact.to_string()),
                            Expr::val(binding.to_string()),
                        ]),
                )
                .unwrap();
        }
        tx.execute(&insert).await.unwrap();
    }
}

fn input(name: &'static str) -> Expr {
    Expr::col((STAGE, name))
}

// Each source row is a real, space-scoped template. In particular, never
// assume the dictionary's IDs for types, relations or property paths.
async fn copy_rows(
    tx: &DatabaseTransaction,
    table: &'static str,
    columns: &[&'static str],
    filter: Expr,
    changes: &[(&str, Expr)],
) -> u64 {
    let mut source = Query::select();
    source.from(table).cross_join(STAGE).and_where(filter);
    for &column in columns {
        let value = changes
            .iter()
            .find(|(key, _)| *key == column)
            .map(|(_, value)| value.clone())
            .unwrap_or_else(|| Expr::col((table, column)));
        source.expr(value);
    }
    let mut insert = Query::insert();
    insert
        .into_table(table)
        .columns(columns.iter().copied())
        .select_from(source)
        .unwrap();
    tx.execute(&insert).await.unwrap().rows_affected()
}

async fn extend(store: &Store, template: [Uuid; 5], count: usize) {
    let tx = store.connection().begin().await.unwrap();
    assert_eq!(tx.get_database_backend(), DbBackend::Sqlite);
    inputs(&tx, count).await;
    let extra = (count - REAL) as u64;
    // Only this fresh database's 128 graphs and their schema precede the
    // generated rows. Use separate, deterministic local keys for the copies.
    let local = |slot: usize| input("ordinal").mul(5_i64).add(1_000_000_i64 + slot as i64);
    for (slot, id) in template.into_iter().enumerate() {
        let (table, uuid, columns, kind) = if slot < 3 {
            (ITEM, "item_id", ITEM_COLUMNS, 0_i64)
        } else {
            (EDGE, "edge_id", EDGE_COLUMNS, 1_i64)
        };
        let lookup = Query::select()
            .column("local_id")
            .from(table)
            .and_where(Expr::col(uuid).eq(id.as_bytes().to_vec()))
            .to_owned();
        let key: i64 = tx
            .query_one(&lookup)
            .await
            .unwrap()
            .unwrap()
            .try_get("", "local_id")
            .unwrap();
        let mut changes = vec![("local_id", local(slot)), (uuid, input(IDS[slot]))];
        if slot < 3 {
            let label = input(["work_title", "artifact_title", "body_title"][slot]);
            changes.extend([
                ("title", label.clone()),
                ("title_sort", label.cast_as("blob")),
            ]);
            if slot == 1 {
                changes.push(("properties", input("art_props")));
            } else if slot == 2 {
                changes.push(("file_hash", input("hash")));
            }
        } else {
            let parent = slot - 3;
            changes.extend([
                ("parent_key", local(parent)),
                ("child_key", local(parent + 1)),
                ("parent_id", input(IDS[parent])),
                ("child_id", input(IDS[parent + 1])),
            ]);
            if slot == 4 {
                changes.push(("properties", input("binding_props")));
            }
        }
        assert_eq!(
            copy_rows(&tx, table, columns, Expr::col("local_id").eq(key), &changes).await,
            extra,
        );

        let filter = Expr::col("owner_key")
            .eq(key)
            .and(Expr::col("owner_kind").eq(kind));
        for (table, fields) in [
            ("weft_item_type", &["type_id"][..]),
            ("weft_item_presence", &["property_id"][..]),
            (
                "weft_item_eav_str",
                &["path_id", "value_key", "slot", "value_rest"][..],
            ),
        ] {
            let mut columns = vec!["space_id", "owner_kind", "owner_key"];
            columns.extend_from_slice(fields);
            copy_rows(
                &tx,
                table,
                &columns,
                filter.clone(),
                &[("owner_key", local(slot))],
            )
            .await;
        }
        // Each of these two templates has exactly one indexed integer. Keep
        // the raw JSON, ordered value and auxiliary time key in lockstep.
        let (number, digest) = match slot {
            1 => ("imported", "imported_address"),
            4 => ("ordinal", "ordinal_address"),
            _ => continue,
        };
        for (table, fields, value) in [
            (
                "weft_item_eav_int",
                &["value_hi", "value_int", "address"][..],
                "value_int",
            ),
            ("weft_item_eav_date", &["time_key"][..], "time_key"),
        ] {
            let mut columns = vec!["space_id", "owner_kind", "owner_key", "path_id"];
            columns.extend_from_slice(fields);
            assert_eq!(
                copy_rows(
                    &tx,
                    table,
                    &columns,
                    filter.clone(),
                    &[
                        ("owner_key", local(slot)),
                        (value, input(number)),
                        ("address", input(digest)),
                    ]
                )
                .await,
                extra
            );
        }
    }
    tx.execute(Table::drop().table(STAGE)).await.unwrap();
    tx.commit().await.unwrap();
}

const DB: &str = "day.db";
const RECEIPTS: &str = "receipts.json";

fn url(dir: &Path) -> String {
    format!("sqlite:{}", dir.join(DB).display())
}

fn digest(path: &Path) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update_reader(fs::File::open(path).unwrap()).unwrap();
    hash.finalize().to_hex().to_string()
}

async fn generate(dir: &Path, count: usize) {
    let owner = Owner::open(&url(dir)).await.unwrap();
    let library = Library::local(owner.clone(), "same-day");
    library.catalog().initialize().await.unwrap();
    let (expected, template) = seed(&library, count, REAL).await;
    owner
        .storage(move |store| {
            Box::pin(async move {
                extend(store, template, count).await;
                Ok(())
            })
        })
        .await
        .unwrap();
    drop(library);
    owner.close().await.unwrap();
    drop(owner);
    // Publish only a self-contained, closed SQLite file.
    match fs::metadata(dir.join("day.db-wal")) {
        Ok(meta) => assert_eq!(meta.len(), 0),
        Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::NotFound),
    }
    serde_json::to_writer(
        fs::File::create_new(dir.join(RECEIPTS)).unwrap(),
        &(count, digest(&dir.join(DB)), expected),
    )
    .unwrap();
}

// Set TROVE_DAY_EXPORT=1 once, then give both binaries the printed
// TROVE_DAY_IMPORT token. The input stays closed, every run opens a private
// copy. TROVE_DAY_ROUNDS=30 takes fresh pins with cold host caches.
async fn projected_day(total: usize) {
    let start = Instant::now();
    let count = total - 1;
    let rounds = env::var("TROVE_DAY_ROUNDS").map_or(1, |v| v.parse::<usize>().unwrap());
    let export = env::var("TROVE_DAY_EXPORT").as_deref() == Ok("1");
    assert!(rounds <= 30 && (rounds > 0 || export));
    let prefix = format!("trove-pinned-day-{total}-");
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path();
    let source = if let Ok(token) = env::var("TROVE_DAY_IMPORT") {
        assert!(!export && token.len() == 12 && token.bytes().all(|b| b.is_ascii_alphanumeric()));
        Some(env::temp_dir().join(format!("{prefix}{token}")))
    } else if export {
        let source = tempfile::Builder::new()
            .prefix(&prefix)
            .rand_bytes(12)
            .tempdir()
            .unwrap();
        generate(source.path(), count).await;
        let source = source.keep();
        let token = source
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .strip_prefix(&prefix)
            .unwrap();
        eprintln!(
            "date-type rows={total} TROVE_DAY_IMPORT={token} setup={:?}",
            start.elapsed()
        );
        if rounds == 0 {
            return;
        }
        Some(source)
    } else {
        generate(dir, count).await;
        None
    };
    if let Some(source) = source {
        for file in [DB, RECEIPTS] {
            fs::copy(source.join(file), dir.join(file)).unwrap();
        }
    }
    let (recorded, hash, mut expected): (usize, String, Vec<DerivedEntry>) =
        serde_json::from_reader(fs::File::open(dir.join(RECEIPTS)).unwrap()).unwrap();
    assert_eq!(recorded, count);
    assert_eq!(expected.len(), REAL);
    assert_eq!(digest(&dir.join(DB)), hash);
    expected.extend((REAL + 1..=count).map(|n| expected_file(n, count, ids(n))));
    let owner = Owner::open(&url(dir)).await.unwrap();
    let library = Library::local(owner.clone(), "same-day");
    eprintln!(
        "date-type projected rows={total} real_bindings={REAL} input={hash} setup={:?}",
        start.elapsed()
    );
    run(&owner, &library, &expected, rounds).await;
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "offline projection seed and receipt check"]
async fn projected_day_259() {
    Box::pin(projected_day(259)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "offline same-day projection with pinned reads"]
async fn projected_day_10000() {
    Box::pin(projected_day(10_000)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "offline same-day projection with pinned reads"]
async fn projected_day_41651() {
    Box::pin(projected_day(41_651)).await;
}
