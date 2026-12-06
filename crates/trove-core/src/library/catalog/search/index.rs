use super::{
    HIT_BATCH, Rank, item_error,
    projection::{self, Document, INPUT_BATCH},
};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::{ConnectError, items::*};
use weft_storage::{
    Store, db,
    sea_orm::{
        ConnectionTrait, DatabaseTransaction, DbBackend, DbErr, QueryResult, SqliteTransactionMode,
        TransactionOptions, TransactionTrait,
        sea_query::{
            ColumnDef, Cond, Expr, ExprTrait, Func, Index, OnConflict, Order, Query,
            SelectStatement, Table, UnionType, Value,
        },
    },
};

pub(super) const FORMAT: i32 = 6;
const STATE: &str = "trove_search_watermark";
const DOCUMENT: &str = "trove_search_document";
const POSTING: &str = "trove_search_posting";
const DEPENDENCY: &str = "trove_search_dependency";
const LITERAL: &str = "trove_search_literal";
const LITERAL_BY_ITEM: &str = "trove_search_literal_item";
const BY_ITEM: [(&str, &str); 2] = [
    (POSTING, "trove_search_posting_item"),
    (DEPENDENCY, "trove_search_dependency_item"),
];
const SQL_WRITE_BATCH: usize = 200;
const BUILD_PAGES_PER_TURN: usize = 8;
const FINISHED_SCAN: &str = "-";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct State {
    format: i32,
    incarnation: String,
    pub version: ItemReadVersion,
    pub body_cursor: Option<ItemBodyChangeCursor>,
    /// A durable scan cursor or the finished-scan marker during catch-up.
    /// None is a complete, visible generation.
    building_after: Option<String>,
}

impl State {
    pub fn ready(&self) -> bool {
        self.building_after.is_none()
    }

    pub fn rebuild_id(&self) -> &str {
        &self.incarnation
    }
}

fn database_error(error: DbErr) -> ConnectError {
    item_error(ItemError::from(error))
}

fn schema_error() -> ConnectError {
    ConnectError::internal("invalid catalog search index")
}

pub(super) async fn provision(store: &Store) -> Result<(), ConnectError> {
    let conn = store.connection();
    let tx = db!(conn.begin_with_options(TransactionOptions {
        sqlite_transaction_mode: (conn.get_database_backend() == DbBackend::Sqlite)
            .then_some(SqliteTransactionMode::Immediate),
        ..Default::default()
    }))
    .map_err(database_error)?;
    let result = create_layout(&tx).await;
    finish(tx, result).await
}

async fn create_layout(db: &DatabaseTransaction) -> Result<(), ConnectError> {
    let postgres = db.get_database_backend() == DbBackend::Postgres;
    if postgres {
        let lock = Query::select()
            .expr(Func::cust("pg_advisory_xact_lock").arg(Func::cust("hashtext").arg(STATE)))
            .to_owned();
        db!(db.query_one(&lock)).map_err(database_error)?;
    }
    let byte_order = if postgres {
        "COLLATE \"C\""
    } else {
        "COLLATE BINARY"
    };
    let mut literal = Table::create();
    literal
        .table(LITERAL)
        .if_not_exists()
        .col(ColumnDef::new("workspace").string().not_null())
        .col(ColumnDef::new("term").string().not_null().extra(byte_order))
        .col(ColumnDef::new("priority").integer().not_null())
        .col(
            ColumnDef::new("item_id")
                .string()
                .not_null()
                .extra(byte_order),
        )
        .primary_key(
            Index::create()
                .col("workspace")
                .col("term")
                .col("priority")
                .col("item_id"),
        );
    if !postgres {
        literal.extra("WITHOUT ROWID");
    }
    for table in [
        Table::create()
            .table(STATE)
            .if_not_exists()
            .col(
                ColumnDef::new("workspace")
                    .string()
                    .not_null()
                    .primary_key(),
            )
            .col(ColumnDef::new("format").integer().not_null())
            .col(ColumnDef::new("incarnation").string().not_null())
            .col(ColumnDef::new("epoch").string().not_null())
            .col(ColumnDef::new("change_head").big_integer().not_null())
            .col(ColumnDef::new("body_epoch").text())
            .col(ColumnDef::new("body_position").big_integer())
            .col(ColumnDef::new("building_after").text())
            .to_owned(),
        Table::create()
            .table(DOCUMENT)
            .if_not_exists()
            .col(ColumnDef::new("workspace").string().not_null())
            .col(ColumnDef::new("item_id").string().not_null())
            .col(ColumnDef::new("body").binary().not_null())
            .primary_key(Index::create().col("workspace").col("item_id"))
            .to_owned(),
        Table::create()
            .table(POSTING)
            .if_not_exists()
            .col(ColumnDef::new("workspace").string().not_null())
            .col(ColumnDef::new("token").string().not_null())
            .col(ColumnDef::new("item_id").string().not_null())
            .primary_key(Index::create().col("workspace").col("token").col("item_id"))
            .to_owned(),
        literal,
        Table::create()
            .table(DEPENDENCY)
            .if_not_exists()
            .col(ColumnDef::new("workspace").string().not_null())
            .col(ColumnDef::new("source_id").string().not_null())
            .col(ColumnDef::new("item_id").string().not_null())
            .primary_key(
                Index::create()
                    .col("workspace")
                    .col("source_id")
                    .col("item_id"),
            )
            .to_owned(),
    ] {
        db!(db.execute(&table)).map_err(database_error)?;
    }
    for (table, name) in BY_ITEM {
        let index = Index::create()
            .name(name)
            .if_not_exists()
            .table(table)
            .col("workspace")
            .col("item_id")
            .to_owned();
        db!(db.execute(&index)).map_err(database_error)?;
    }
    // One best priority per Item and term. This same index serves deletion
    // by Item and membership checks for residual candidates.
    let by_item = Index::create()
        .name(LITERAL_BY_ITEM)
        .if_not_exists()
        .table(LITERAL)
        .unique()
        .col("workspace")
        .col("item_id")
        .col("term")
        .to_owned();
    db!(db.execute(&by_item)).map_err(database_error)?;
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) async fn validate_layout(store: &Store) -> Result<(), ConnectError> {
    let missing =
        || ConnectError::failed_precondition("catalog search layout must be provisioned offline");
    let db = store.connection();
    for (table, columns) in [
        (
            STATE,
            &[
                "workspace",
                "format",
                "incarnation",
                "epoch",
                "change_head",
                "body_epoch",
                "body_position",
                "building_after",
            ][..],
        ),
        (DOCUMENT, &["workspace", "item_id", "body"][..]),
        (POSTING, &["workspace", "token", "item_id"][..]),
        (LITERAL, &["workspace", "term", "item_id", "priority"][..]),
        (DEPENDENCY, &["workspace", "source_id", "item_id"][..]),
    ] {
        let shape = Query::select()
            .columns(columns.iter().copied())
            .from(table)
            .limit(0)
            .to_owned();
        db!(db.query_all(&shape)).map_err(|_| missing())?;
    }
    let names: Vec<_> = BY_ITEM
        .into_iter()
        .map(|(_, name)| name)
        .chain([LITERAL_BY_ITEM])
        .collect();
    let expected = names.len();
    let indexes = if db.get_database_backend() == DbBackend::Postgres {
        Query::select()
            .column("indexname")
            .from("pg_indexes")
            .and_where(Expr::col("schemaname").eq(Func::cust("current_schema")))
            .and_where(Expr::col("indexname").is_in(names))
            .to_owned()
    } else {
        Query::select()
            .column("name")
            .from("sqlite_schema")
            .and_where(Expr::col("type").eq("index"))
            .and_where(Expr::col("name").is_in(names))
            .to_owned()
    };
    if db!(db.query_all(&indexes)).map_err(database_error)?.len() != expected {
        return Err(missing());
    }
    Ok(())
}

async fn ensure_local_layout(store: &Store) -> Result<(), ConnectError> {
    let conn = store.connection();
    if conn.get_database_backend() == DbBackend::Sqlite {
        let shape = Query::select()
            .columns([
                "workspace",
                "format",
                "incarnation",
                "epoch",
                "change_head",
                "body_epoch",
                "body_position",
                "building_after",
            ])
            .from(STATE)
            .limit(0)
            .to_owned();
        let stmt = Query::select()
            .expr(1)
            .from("sqlite_schema")
            .cond_where(
                Cond::any()
                    .add(
                        Cond::all()
                            .add(Expr::col("type").eq("table"))
                            .add(Expr::col("name").is_in([STATE, LITERAL])),
                    )
                    .add(
                        Cond::all()
                            .add(Expr::col("type").eq("index"))
                            .add(Expr::col("name").eq(LITERAL_BY_ITEM)),
                    ),
            )
            .to_owned();
        let tables_ok = db!(conn.query_all(&stmt)).map_err(database_error)?.len() == 3;
        let shape_ok = tables_ok && db!(conn.query_all(&shape)).is_ok();
        if !shape_ok {
            if tables_ok {
                for table in [LITERAL, POSTING, DEPENDENCY, DOCUMENT, STATE] {
                    let drop = Table::drop().table(table).if_exists().to_owned();
                    db!(conn.execute(&drop)).map_err(database_error)?;
                }
            }
            provision(store).await?;
        }
    }
    Ok(())
}

pub(super) async fn version(
    store: &Store,
    space: &ItemSpaceKey,
) -> Result<ItemReadVersion, ConnectError> {
    let state = store.item_state(space).await.map_err(item_error)?;
    Ok(ItemReadVersion::from(&state))
}

fn state_from_row(row: QueryResult) -> Result<State, ConnectError> {
    let head = row
        .try_get::<i64>("", "change_head")
        .map_err(database_error)?;
    let body_epoch: Option<String> = row.try_get("", "body_epoch").map_err(database_error)?;
    let body_position: Option<i64> = row.try_get("", "body_position").map_err(database_error)?;
    let body_cursor = match (body_epoch, body_position) {
        (Some(epoch), Some(pos)) => Some(ItemBodyChangeCursor {
            epoch,
            position: pos.try_into().map_err(|_| schema_error())?,
        }),
        (None, None) => None,
        _ => return Err(schema_error()),
    };
    Ok(State {
        format: row.try_get("", "format").map_err(database_error)?,
        incarnation: row.try_get("", "incarnation").map_err(database_error)?,
        version: ItemReadVersion {
            epoch: row.try_get("", "epoch").map_err(database_error)?,
            change_head: head.try_into().map_err(|_| schema_error())?,
        },
        body_cursor,
        building_after: row.try_get("", "building_after").map_err(database_error)?,
    })
}

pub(super) async fn state(
    store: &Store,
    space: &ItemSpaceKey,
) -> Result<Option<State>, ConnectError> {
    let select = Query::select()
        .columns([
            "format",
            "incarnation",
            "epoch",
            "change_head",
            "body_epoch",
            "body_position",
            "building_after",
        ])
        .from(STATE)
        .and_where(Expr::col("workspace").eq(&space.workspace_id))
        .to_owned();
    db!(store.connection().query_one(&select))
        .map_err(database_error)?
        .map(state_from_row)
        .transpose()
}

fn conditional(space: &ItemSpaceKey, state: &State) -> Cond {
    let mut cond = Cond::all()
        .add(Expr::col("workspace").eq(&space.workspace_id))
        .add(Expr::col("incarnation").eq(&state.incarnation))
        .add(Expr::col("change_head").eq(state.version.change_head as i64))
        .add(match &state.building_after {
            Some(after) => Expr::col("building_after").eq(after),
            None => Expr::col("building_after").is_null(),
        });
    cond = match &state.body_cursor {
        Some(cursor) => cond
            .add(Expr::col("body_epoch").eq(&cursor.epoch))
            .add(Expr::col("body_position").eq(cursor.position as i64)),
        None => cond
            .add(Expr::col("body_epoch").is_null())
            .add(Expr::col("body_position").is_null()),
    };
    cond
}

async fn update_state(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    current: Option<&State>,
    next: &State,
) -> Result<(), ConnectError> {
    let body_epoch = next.body_cursor.as_ref().map(|c| c.epoch.clone());
    let body_position = next.body_cursor.as_ref().map(|c| c.position as i64);
    let values = [
        ("format", Value::from(next.format)),
        ("incarnation", Value::from(next.incarnation.clone())),
        ("epoch", Value::from(next.version.epoch.clone())),
        ("change_head", Value::from(next.version.change_head as i64)),
        ("body_epoch", Value::from(body_epoch)),
        ("body_position", Value::from(body_position)),
        ("building_after", Value::from(next.building_after.clone())),
    ];
    let affected = if let Some(current) = current {
        let stmt = Query::update()
            .table(STATE)
            .values(values.map(|(column, value)| (column, Expr::val(value))))
            .cond_where(conditional(space, current))
            .to_owned();
        db!(tx.execute(&stmt))
            .map_err(database_error)?
            .rows_affected()
    } else {
        let mut stmt = Query::insert();
        stmt.into_table(STATE)
            .columns(std::iter::once("workspace").chain(values.iter().map(|entry| entry.0)))
            .on_conflict(OnConflict::column("workspace").do_nothing().to_owned());
        stmt.values(
            std::iter::once(Value::from(space.workspace_id.clone()))
                .chain(values.into_iter().map(|entry| entry.1))
                .map(Expr::val),
        )
        .map_err(|_| schema_error())?;
        db!(tx.execute(&stmt))
            .map_err(database_error)?
            .rows_affected()
    };
    if affected != 1 {
        return Err(item_error(ItemError::StaleVersion));
    }
    Ok(())
}

async fn remove(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    ids: Option<&[String]>,
) -> Result<(), ConnectError> {
    for table in [LITERAL, POSTING, DEPENDENCY, DOCUMENT] {
        let mut stmt = Query::delete();
        stmt.from_table(table)
            .and_where(Expr::col("workspace").eq(&space.workspace_id));
        if let Some(ids) = ids {
            stmt.and_where(Expr::col("item_id").is_in(ids));
        }
        db!(tx.execute(&stmt)).map_err(database_error)?;
    }
    Ok(())
}

async fn insert_rows<const N: usize>(
    tx: &DatabaseTransaction,
    table: &'static str,
    cols: [&'static str; N],
    rows: Vec<[Value; N]>,
) -> Result<(), ConnectError> {
    let mut rows = rows.into_iter().peekable();
    while rows.peek().is_some() {
        let mut stmt = Query::insert();
        stmt.into_table(table).columns(cols);
        for row in rows.by_ref().take(SQL_WRITE_BATCH) {
            stmt.values(row.map(Expr::val))
                .map_err(|_| schema_error())?;
        }
        db!(tx.execute(&stmt)).map_err(database_error)?;
    }
    Ok(())
}

async fn insert(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    documents: Vec<Document>,
) -> Result<(), ConnectError> {
    let mut rows = Vec::new();
    let mut posts = Vec::new();
    let mut literals = Vec::new();
    let mut dependencies = Vec::new();
    for document in documents {
        let owner = || Value::from(document.item_id.clone());
        let workspace = || Value::from(space.workspace_id.clone());
        for key in document.keys() {
            posts.push([workspace(), key.into(), owner()]);
        }
        for (term, priority) in document.literal_priorities() {
            literals.push([workspace(), term.into(), owner(), priority.into()]);
        }
        for id in document.index_dependencies().collect::<BTreeSet<_>>() {
            dependencies.push([workspace(), id.clone().into(), owner()]);
        }
        let body = serde_json::to_vec(&document).map_err(|_| schema_error())?;
        rows.push([workspace(), owner(), body.into()]);
    }
    insert_rows(tx, DOCUMENT, ["workspace", "item_id", "body"], rows).await?;
    insert_rows(tx, POSTING, ["workspace", "token", "item_id"], posts).await?;
    insert_rows(
        tx,
        LITERAL,
        ["workspace", "term", "item_id", "priority"],
        literals,
    )
    .await?;
    insert_rows(
        tx,
        DEPENDENCY,
        ["workspace", "source_id", "item_id"],
        dependencies,
    )
    .await?;
    Ok(())
}

async fn write(
    store: &Store,
    space: &ItemSpaceKey,
    before: Option<&State>,
    after: &State,
    removed: Option<&[String]>,
    documents: Vec<Document>,
) -> Result<(), ConnectError> {
    let tx = db!(store.connection().begin()).map_err(database_error)?;
    let result = async {
        update_state(&tx, space, before, after).await?;
        // Only bootstrapping clears the entire index. A rebuild writes new
        // documents while its cursor marks that generation as unavailable.
        if let Some(ids) = removed {
            for chunk in ids.chunks(SQL_WRITE_BATCH) {
                remove(&tx, space, Some(chunk)).await?;
            }
        } else {
            remove(&tx, space, None).await?;
        }
        insert(&tx, space, documents).await
    }
    .await;
    finish(tx, result).await
}

async fn finish(
    tx: DatabaseTransaction,
    result: Result<(), ConnectError>,
) -> Result<(), ConnectError> {
    match result {
        Ok(()) => db!(tx.commit()).map_err(database_error),
        Err(error) => {
            db!(tx.rollback()).map_err(database_error)?;
            Err(error)
        }
    }
}

async fn dependents(
    store: &Store,
    space: &ItemSpaceKey,
    touched: &BTreeSet<String>,
) -> Result<BTreeSet<String>, ConnectError> {
    let ids: Vec<_> = touched.iter().collect();
    let mut affected = touched.clone();
    for chunk in ids.chunks(INPUT_BATCH) {
        let select = Query::select()
            .column("item_id")
            .distinct()
            .from(DEPENDENCY)
            .and_where(Expr::col("workspace").eq(&space.workspace_id))
            .and_where(Expr::col("source_id").is_in(chunk.iter().copied()))
            .to_owned();
        for row in db!(store.connection().query_all(&select)).map_err(database_error)? {
            affected.insert(row.try_get("", "item_id").map_err(database_error)?);
        }
    }
    Ok(affected)
}

async fn begin_rebuild(
    store: &Store,
    space: &ItemSpaceKey,
    latest: ItemReadVersion,
    prior: Option<&State>,
) -> Result<State, ConnectError> {
    let state = State {
        format: FORMAT,
        incarnation: uuid::Uuid::now_v7().to_string(),
        version: latest,
        body_cursor: None,
        building_after: Some(String::new()),
    };
    write(store, space, prior, &state, None, Vec::new()).await?;
    Ok(state)
}

async fn continue_rebuild(
    store: &Store,
    space: &ItemSpaceKey,
    latest: &ItemReadVersion,
    mut current: State,
) -> Result<State, ConnectError> {
    let before = current.clone();
    let mut documents = Vec::new();
    for _ in 0..BUILD_PAGES_PER_TURN {
        let Some(after) = current
            .building_after
            .as_deref()
            .filter(|after| *after != FINISHED_SCAN)
        else {
            break;
        };
        let page = store
            .item_query_checked(
                space,
                latest,
                &ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::default(),
                    order: Vec::new(),
                },
                after,
                INPUT_BATCH as u32,
            )
            .await
            .map_err(item_error)?;
        documents.extend(
            projection::documents(
                store,
                space,
                latest,
                page.entries.into_iter().map(|row| row.item).collect(),
            )
            .await?,
        );
        current.building_after = Some(if page.has_more {
            page.through
        } else {
            FINISHED_SCAN.into()
        });
    }
    if current != before {
        write(store, space, Some(&before), &current, Some(&[]), documents).await?;
    }
    Ok(current)
}

pub(super) async fn synchronize(
    store: &Store,
    space: &ItemSpaceKey,
    force: bool,
) -> Result<State, ConnectError> {
    let latest = version(store, space).await?;
    if latest.epoch.is_empty() {
        return Ok(State {
            format: FORMAT,
            version: latest,
            incarnation: String::new(),
            body_cursor: None,
            building_after: None,
        });
    }
    ensure_local_layout(store).await?;
    let prior = state(store, space).await?;
    let prior = match prior {
        Some(prior) if !force && prior.format == FORMAT && prior.version.epoch == latest.epoch => {
            prior
        }
        prior => begin_rebuild(store, space, latest.clone(), prior.as_ref()).await?,
    };
    if prior
        .building_after
        .as_deref()
        .is_some_and(|after| after != FINISHED_SCAN)
    {
        return continue_rebuild(store, space, &latest, prior).await;
    }
    if prior.version == latest {
        let body_changes = store
            .item_body_changes(space, prior.body_cursor.as_ref(), INPUT_BATCH as u32)
            .await
            .map_err(item_error)?;
        if body_changes.reset && prior.body_cursor.is_some() {
            return begin_rebuild(store, space, latest, Some(&prior)).await;
        }
        if body_changes.entries.is_empty() && !body_changes.has_more {
            if prior.ready() && prior.body_cursor.as_ref() == Some(&body_changes.through) {
                return Ok(prior);
            }
            let next = State {
                body_cursor: Some(body_changes.through),
                building_after: None,
                ..prior.clone()
            };
            write(store, space, Some(&prior), &next, Some(&[]), Vec::new()).await?;
            return Ok(next);
        }
        let touched_bodies: BTreeSet<String> = body_changes
            .entries
            .into_iter()
            .map(|entry| entry.key.item_id)
            .collect();
        let mut affected = dependents(store, space, &touched_bodies).await?;
        affected
            .extend(projection::affected_by_edges(store, space, &latest, &touched_bodies).await?);
        let affected: Vec<_> = affected.into_iter().collect();
        let mut documents = Vec::new();
        for ids in affected.chunks(INPUT_BATCH) {
            let query = ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemPredicate::Ids { ids: ids.to_vec() },
                order: Vec::new(),
            };
            let page = store
                .item_query_checked(space, &latest, &query, "", INPUT_BATCH as u32)
                .await
                .map_err(item_error)?;
            documents.extend(
                projection::documents(
                    store,
                    space,
                    &latest,
                    page.entries.into_iter().map(|row| row.item).collect(),
                )
                .await?,
            );
        }
        let next = State {
            body_cursor: Some(body_changes.through),
            building_after: body_changes.has_more.then(|| FINISHED_SCAN.to_owned()),
            ..prior.clone()
        };
        write(
            store,
            space,
            Some(&prior),
            &next,
            Some(&affected),
            documents,
        )
        .await?;
        return Ok(next);
    }
    let Some(changes) = store
        .item_change_summary_page(space, &prior.version, &latest)
        .await
        .map_err(item_error)?
    else {
        return begin_rebuild(store, space, latest, Some(&prior)).await;
    };
    let delta = changes.summary;
    if delta.definitions_changed {
        return begin_rebuild(store, space, latest, Some(&prior)).await;
    }
    let mut touched = delta.touched_item_ids;
    touched.extend(delta.edge_endpoint_ids);
    let mut next_body_cursor = prior.body_cursor.clone();
    let mut body_has_more = false;
    if changes.through == latest {
        let body_changes = store
            .item_body_changes(space, prior.body_cursor.as_ref(), INPUT_BATCH as u32)
            .await
            .map_err(item_error)?;
        if body_changes.reset && prior.body_cursor.is_some() {
            return begin_rebuild(store, space, latest, Some(&prior)).await;
        }
        touched.extend(body_changes.entries.into_iter().map(|e| e.key.item_id));
        next_body_cursor = Some(body_changes.through);
        body_has_more = body_changes.has_more;
    }
    let mut affected = dependents(store, space, &touched).await?;
    affected.extend(projection::affected_by_edges(store, space, &latest, &touched).await?);
    let affected: Vec<_> = affected.into_iter().collect();
    let mut documents = Vec::new();
    for ids in affected.chunks(INPUT_BATCH) {
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::Ids { ids: ids.to_vec() },
            order: Vec::new(),
        };
        let page = store
            .item_query_checked(space, &latest, &query, "", INPUT_BATCH as u32)
            .await
            .map_err(item_error)?;
        documents.extend(
            projection::documents(
                store,
                space,
                &latest,
                page.entries.into_iter().map(|row| row.item).collect(),
            )
            .await?,
        );
    }
    // Documents come from the checked live graph. Publish the generation only
    // after every change through that graph version and body cursor has been covered.
    let next = State {
        building_after: (changes.through != latest || body_has_more)
            .then(|| FINISHED_SCAN.to_owned()),
        version: changes.through,
        body_cursor: next_body_cursor,
        ..prior.clone()
    };
    write(
        store,
        space,
        Some(&prior),
        &next,
        Some(&affected),
        documents,
    )
    .await?;
    Ok(next)
}

pub(super) async fn posting_cost<'a>(
    store: &Store,
    space: &ItemSpaceKey,
    keys: impl Iterator<Item = &'a String>,
) -> Result<i64, ConnectError> {
    let mut cost = 0;
    for key in keys {
        // A capped seek distinguishes rare keys without counting a common
        // posting run on every request.
        cost += posting_count(store, space, key, 64).await?;
    }
    Ok(cost)
}

async fn read_count(store: &Store, query: &SelectStatement) -> Result<i64, ConnectError> {
    let row = db!(store.connection().query_one(query))
        .map_err(database_error)?
        .ok_or_else(schema_error)?;
    row.try_get("", "hits").map_err(database_error)
}

async fn posting_count(
    store: &Store,
    space: &ItemSpaceKey,
    key: &str,
    limit: u64,
) -> Result<i64, ConnectError> {
    let run = Query::select()
        .expr(1)
        .from(POSTING)
        .and_where(Expr::col("workspace").eq(&space.workspace_id))
        .and_where(Expr::col("token").eq(key))
        .limit(limit)
        .to_owned();
    let count = Query::select()
        .expr_as(Func::count(Expr::val(1)), "hits")
        .from_subquery(run, "posting_run")
        .to_owned();
    read_count(store, &count).await
}

fn ready_state(space: &ItemSpaceKey, state: &State) -> SelectStatement {
    Query::select()
        .expr(1)
        .from(STATE)
        .cond_where(conditional(space, state))
        .to_owned()
}

pub(super) struct LiteralPage {
    pub count: u64,
    pub documents: Vec<(Document, i32)>,
}

pub(super) async fn literal_page(
    store: &Store,
    space: &ItemSpaceKey,
    state: &State,
    term: &str,
    after: Option<&Rank>,
    limit: usize,
) -> Result<LiteralPage, ConnectError> {
    let mut select = Query::select()
        .from(LITERAL)
        .and_where(Expr::col("workspace").eq(&space.workspace_id))
        .and_where(Expr::col("term").eq(term))
        .and_where(Expr::exists(ready_state(space, state)))
        .to_owned();
    // One extra row establishes whether a count is needed. Most queries
    // match fewer Items than one page and can use the row count directly.
    let mut candidates = select.clone();
    candidates
        .columns(["item_id", "priority"])
        .order_by("priority", Order::Asc)
        .order_by("item_id", Order::Asc)
        .limit(limit as u64);
    if let Some(after) = after {
        candidates.and_where(
            Expr::tuple([Expr::col("priority"), Expr::col("item_id")]).gt(Expr::tuple([
                Expr::val(Rank::priority(after.matched_as, after.field)),
                Expr::val(&after.id),
            ])),
        );
    }
    let priorities = db!(store.connection().query_all(&candidates))
        .map_err(database_error)?
        .into_iter()
        .map(|row| {
            Ok((
                row.try_get::<String>("", "item_id")
                    .map_err(database_error)?,
                row.try_get::<i32>("", "priority").map_err(database_error)?,
            ))
        })
        .collect::<Result<BTreeMap<_, _>, ConnectError>>()?;
    let count = if after.is_none() && priorities.len() < limit {
        priorities.len() as u64
    } else {
        let count = select.expr_as(Func::count(Expr::val(1)), "hits").to_owned();
        read_count(store, &count)
            .await?
            .try_into()
            .map_err(|_| schema_error())?
    };
    if priorities.is_empty() {
        return Ok(LiteralPage {
            count,
            documents: Vec::new(),
        });
    }
    // Look up the bounded page separately. PostgreSQL can plan a join between
    // differently collated Item ID columns as a full document scan.
    let page = Query::select()
        .column("body")
        .from(DOCUMENT)
        .and_where(Expr::col("workspace").eq(&space.workspace_id))
        .and_where(Expr::col("item_id").is_in(priorities.keys()))
        .and_where(Expr::exists(ready_state(space, state)))
        .to_owned();
    let rows = db!(store.connection().query_all(&page)).map_err(database_error)?;
    if rows.len() != priorities.len() {
        return Err(item_error(ItemError::StaleVersion));
    }
    let documents = rows
        .iter()
        .map(|row| {
            let document = read_document(row)?;
            let priority = *priorities.get(&document.item_id).ok_or_else(schema_error)?;
            Ok((document, priority))
        })
        .collect::<Result<_, ConnectError>>()?;
    Ok(LiteralPage { count, documents })
}

pub(super) async fn remove_covered_keys(
    store: &Store,
    space: &ItemSpaceKey,
    keys: &mut BTreeSet<String>,
    term: &str,
    literal_count: u64,
) -> Result<(), ConnectError> {
    for key in keys.clone() {
        // Every indexed word-prefix hit contains each unmodified gram of this
        // term. Equal cardinality proves this entire run is already counted.
        if key
            .strip_prefix('g')
            .is_some_and(|gram| term.contains(gram))
            && posting_count(store, space, &key, literal_count.saturating_add(1)).await?
                == literal_count as i64
        {
            keys.remove(&key);
        }
    }
    Ok(())
}

fn read_document(row: &QueryResult) -> Result<Document, ConnectError> {
    let body = row.try_get::<Vec<u8>>("", "body").map_err(database_error)?;
    serde_json::from_slice(&body).map_err(|_| schema_error())
}

pub(super) async fn candidates(
    store: &Store,
    space: &ItemSpaceKey,
    state: &State,
    keys: &BTreeSet<String>,
    authorized: Option<&BTreeSet<String>>,
    counted_literal: Option<&str>,
    after: &str,
) -> Result<Vec<Document>, ConnectError> {
    if authorized.is_some_and(BTreeSet::is_empty) {
        return Ok(Vec::new());
    }
    // The smallest N IDs in the union must be in the smallest N of at
    // least one posting run. Bound each index seek before deduplication.
    let mut runs = keys.iter().map(|key| {
        let mut seek = Query::select();
        seek.column("item_id")
            .from(POSTING)
            .and_where(Expr::col("workspace").eq(&space.workspace_id))
            .and_where(Expr::col("token").eq(key))
            .and_where(Expr::col("item_id").gt(after))
            .order_by("item_id", Order::Asc)
            .limit(HIT_BATCH as u64);
        if let Some(ids) = authorized {
            seek.and_where(Expr::col("item_id").is_in(ids));
        }
        if let Some(term) = counted_literal {
            let counted = Query::select()
                .expr(1)
                .from(LITERAL)
                .and_where(Expr::col((LITERAL, "workspace")).eq(&space.workspace_id))
                .and_where(Expr::col((LITERAL, "term")).eq(term))
                .and_where(Expr::col((LITERAL, "item_id")).equals((POSTING, "item_id")))
                .to_owned();
            seek.and_where(Expr::exists(counted).not());
        }
        Query::select()
            .column("item_id")
            .from_subquery(seek, "posting")
            .to_owned()
    });
    let Some(mut postings) = runs.next() else {
        return Ok(Vec::new());
    };
    for run in runs {
        postings.union(UnionType::All, run);
    }
    let hits = Query::select()
        .column("item_id")
        .distinct()
        .from_subquery(postings, "posting_runs")
        .order_by("item_id", Order::Asc)
        .limit(HIT_BATCH as u64)
        .to_owned();
    let stmt = Query::select()
        .column("body")
        .from(DOCUMENT)
        .and_where(Expr::col("workspace").eq(&space.workspace_id))
        .and_where(Expr::col("item_id").in_subquery(hits))
        .and_where(Expr::exists(ready_state(space, state)))
        .order_by("item_id", Order::Asc)
        .to_owned();
    let rows = db!(store.connection().query_all(&stmt)).map_err(database_error)?;
    rows.iter().map(read_document).collect()
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::library::{
        Library,
        catalog::{
            Record, WORK_TYPE,
            search::{SearchPage, SearchRequest},
        },
    };
    use std::sync::Arc;
    use weft_core::{ErrorCode, service::Owner};

    async fn advance(owner: &Owner, library: &Library) -> State {
        let space = library.space();
        owner
            .storage(move |store| Box::pin(async move { synchronize(store, &space, false).await }))
            .await
            .unwrap()
    }

    fn work(id: impl Into<String>, title: impl Into<String>) -> ItemMutation {
        crate::library::catalog::record_mutation(
            id.into(),
            Record {
                title: title.into(),
                type_id: WORK_TYPE.into(),
                external_id: None,
                properties: Default::default(),
            },
        )
        .unwrap()
    }

    #[tokio::test]
    async fn an_interrupted_build_repairs_rows_behind_the_cursor_after_reopen() {
        if let Ok(database) = std::env::var("TROVE_SEARCH_REOPEN_DATABASE") {
            assert_reopened_build(
                &database,
                &std::env::var("TROVE_SEARCH_REOPEN_INCARNATION").unwrap(),
                &std::env::var("TROVE_SEARCH_REOPEN_ITEM").unwrap(),
            )
            .await;
            println!("search rebuild resumed in a new process");
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let database = format!("sqlite:{}", temp.path().join("search.sqlite").display());
        let owner = Owner::open(&database).await.unwrap();
        let library = Library::local(owner.clone(), "search-rebuild-checkpoint");
        library.catalog().initialize().await.unwrap();
        let mutations = (0..(INPUT_BATCH * BUILD_PAGES_PER_TURN + 32))
            .map(|i| work(format!("work-{i}"), format!("索引样本作业 {i}")))
            .collect();
        let result = library
            .apply("search-build-input".into(), None, mutations)
            .await
            .unwrap();
        let touched = result.created_items.values().min().unwrap().clone();
        let first = advance(&owner, &library).await;
        assert!(!first.ready());
        assert!(
            first
                .building_after
                .as_ref()
                .is_some_and(|after| !after.is_empty() && after != FINISHED_SCAN)
        );
        for number in 0..258 {
            library
                .apply(
                    format!("search-mid-build-edit-{number}"),
                    None,
                    vec![ItemMutation::SetTitle {
                        item: ItemRef::Id(touched.clone()),
                        title: format!("断点后的唯一名称 {number}"),
                    }],
                )
                .await
                .unwrap();
        }
        owner.close().await.unwrap();
        let owner = Owner::open(&database).await.unwrap();
        let library = Library::local(Arc::clone(&owner), "search-rebuild-checkpoint");
        let scanned = advance(&owner, &library).await;
        assert_eq!(scanned.building_after.as_deref(), Some(FINISHED_SCAN));
        assert_eq!(scanned.incarnation, first.incarnation);
        let catching_up = advance(&owner, &library).await;
        assert_eq!(
            catching_up.version.change_head,
            first.version.change_head + 256
        );
        assert_eq!(catching_up.building_after.as_deref(), Some(FINISHED_SCAN));
        assert_eq!(catching_up.incarnation, first.incarnation);
        owner.close().await.unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--nocapture",
                "an_interrupted_build_repairs_rows_behind_the_cursor_after_reopen",
            ])
            .env("TROVE_SEARCH_REOPEN_DATABASE", &database)
            .env("TROVE_SEARCH_REOPEN_INCARNATION", &catching_up.incarnation)
            .env("TROVE_SEARCH_REOPEN_ITEM", &touched)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("search rebuild resumed in a new process"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    async fn assert_reopened_build(database: &str, incarnation: &str, touched: &str) {
        let owner = Owner::open(database).await.unwrap();
        let library = Library::local(Arc::clone(&owner), "search-rebuild-checkpoint");
        let space = library.space();
        let checkpoint = owner
            .storage(move |store| Box::pin(async move { state(store, &space).await }))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(checkpoint.rebuild_id(), incarnation);
        assert_eq!(checkpoint.building_after.as_deref(), Some(FINISHED_SCAN));
        let query = SearchRequest {
            text: "断点后的唯一名称 257".into(),
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::default(),
            after: String::new(),
            limit: 20,
        };
        let result: SearchPage = library.catalog().search(query.clone()).await.unwrap();
        assert_eq!(result.total, 1);
        assert_eq!(result.hits[0].item_id, touched);
        let final_state = advance(&owner, &library).await;
        assert!(final_state.ready());
        assert_eq!(final_state.rebuild_id(), incarnation);
        assert_eq!(
            final_state.version.change_head,
            checkpoint.version.change_head + 2
        );
        library.catalog().rebuild_search().await.unwrap();
        assert_eq!(library.catalog().search(query).await.unwrap(), result);
        owner.close().await.unwrap();
    }

    async fn a_large_gap_keeps_the_index_and_invalidates_the_old_cursor(database: &str) {
        let owner = Owner::open(database).await.unwrap();
        let library = Library::local(Arc::clone(&owner), "search-catchup-ready");
        library.catalog().initialize().await.unwrap();
        let directory_member = |id: &str| ItemMutation::Link {
            temp_id: format!("scope-{id}"),
            parent: ItemRef::Temp("scope".into()),
            child: ItemRef::Temp(id.into()),
            relation: DIRECTORY_RELATION.into(),
            name: id.into(),
            types: Vec::new(),
            order: ItemOrderTarget::End,
            properties: Default::default(),
        };
        let seeded = library
            .apply(
                "search-catchup-ready-seed".into(),
                None,
                vec![
                    work("first", "巡航材料 甲"),
                    work("second", "巡航材料 乙"),
                    ItemMutation::Create {
                        temp_id: "scope".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![DIRECTORY_TYPE.into()],
                        title: "授权目录".into(),
                        properties: Default::default(),
                        file: None,
                    },
                    directory_member("first"),
                    directory_member("second"),
                ],
            )
            .await
            .unwrap();
        let first = seeded.created_items["first"].clone();
        let second = seeded.created_items["second"].clone();
        let request = SearchRequest {
            text: "巡航材料".into(),
            scope: ItemQueryScope::Reachable {
                root: seeded.created_items["scope"].clone(),
                relation: DIRECTORY_RELATION.into(),
                direction: ItemRelationDirection::Outgoing,
                depth: ItemQueryDepth::All,
                include_self: false,
            },
            predicate: Default::default(),
            after: String::new(),
            limit: 1,
        };
        let old_page = library.catalog().search(request.clone()).await.unwrap();
        assert_eq!(old_page.total, 2);
        let old_cursor = old_page.next.unwrap();
        let original = advance(&owner, &library).await;
        assert!(original.ready());
        for number in 0..258 {
            let item = if number < 256 { &first } else { &second };
            let mut mutations = vec![ItemMutation::SetTitle {
                item: ItemRef::Id(item.clone()),
                title: format!("巡航材料 {number}"),
            }];
            if number == 257 {
                mutations.push(ItemMutation::Unlink {
                    edge_id: seeded.created_edges["scope-first"].clone(),
                });
            }
            library
                .apply(format!("search-ready-edit-{number}"), None, mutations)
                .await
                .unwrap();
        }
        let partial = advance(&owner, &library).await;
        assert_eq!(
            partial.version.change_head,
            original.version.change_head + 256
        );
        assert_eq!(partial.building_after.as_deref(), Some(FINISHED_SCAN));
        assert_eq!(partial.incarnation, original.incarnation);
        library
            .apply(
                "search-ready-edit-during-catchup".into(),
                None,
                vec![ItemMutation::SetTitle {
                    item: ItemRef::Id(second.clone()),
                    title: "巡航材料 重开".into(),
                }],
            )
            .await
            .unwrap();
        owner.close().await.unwrap();

        let owner = Owner::open(database).await.unwrap();
        let library = Library::local(Arc::clone(&owner), "search-catchup-ready");
        let error = library
            .catalog()
            .search(SearchRequest {
                after: old_cursor,
                ..request.clone()
            })
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Aborted);
        let restricted = library.catalog().search(request).await.unwrap();
        assert_eq!(restricted.total, 1);
        assert_eq!(restricted.hits[0].item_id, second);
        assert_eq!(restricted.hits[0].title, "巡航材料 重开");
        let complete = advance(&owner, &library).await;
        assert!(complete.ready());
        assert_eq!(
            complete.version.change_head,
            original.version.change_head + 259
        );
        assert_eq!(complete.incarnation, original.incarnation);

        let temporary_works = MAX_CHANGE_SUMMARY_IDS + 1;
        for start in (0..temporary_works).step_by(32) {
            library
                .apply(
                    format!("search-catchup-work-window-{start}"),
                    None,
                    (start..temporary_works.min(start + 32))
                        .map(|number| work(format!("sample-{number}"), "条目分批"))
                        .collect(),
                )
                .await
                .unwrap();
        }
        let partial = advance(&owner, &library).await;
        assert_eq!(partial.building_after.as_deref(), Some(FINISHED_SCAN));
        assert_eq!(partial.incarnation, original.incarnation);
        let split_request = SearchRequest {
            text: "条目分批".into(),
            scope: ItemQueryScope::All,
            predicate: Default::default(),
            after: String::new(),
            limit: 20,
        };
        let page = library
            .catalog()
            .search(split_request.clone())
            .await
            .unwrap();
        assert_eq!(page.total, temporary_works as u64);
        assert_eq!(
            advance(&owner, &library).await.incarnation,
            original.incarnation
        );

        library
            .apply(
                "search-catchup-oversized-summary".into(),
                None,
                (0..temporary_works)
                    .map(|number| work(format!("bulk-{number}"), "单批新增"))
                    .collect(),
            )
            .await
            .unwrap();
        let rebuilt = advance(&owner, &library).await;
        assert_ne!(rebuilt.incarnation, original.incarnation);
        assert_eq!(rebuilt.building_after.as_deref(), Some(""));
        assert_eq!(
            library
                .catalog()
                .search(split_request.clone())
                .await
                .unwrap()
                .total,
            temporary_works as u64
        );

        library
            .apply(
                "search-catchup-definition-change".into(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "catchup-property-definition".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![PROPERTY_SCHEMA_TYPE.into()],
                    title: "catchup property definition".into(),
                    properties: ItemProperties::from([(
                        SCHEMA_DEFINITION_PROPERTY.into(),
                        serde_json::to_value(ItemPropertyDefinition {
                            name: "test:search-catchup".into(),
                            value_index: true,
                            value_type: ItemSchemaValueType::Any,
                            cardinality: ItemSchemaCardinality::One,
                            ref_types: Vec::new(),
                        })
                        .unwrap(),
                    )]),
                    file: None,
                }],
            )
            .await
            .unwrap();
        let redefined = advance(&owner, &library).await;
        assert_ne!(redefined.incarnation, rebuilt.incarnation);
        assert_eq!(redefined.building_after.as_deref(), Some(""));
        assert_eq!(
            library.catalog().search(split_request).await.unwrap().total,
            temporary_works as u64
        );

        let prior = advance(&owner, &library).await;
        for number in 0..3 {
            library
                .apply(
                    format!("search-catchup-missing-summary-{number}"),
                    None,
                    vec![ItemMutation::SetTitle {
                        item: ItemRef::Id(second.clone()),
                        title: format!("缺失摘要测试 {number}"),
                    }],
                )
                .await
                .unwrap();
        }
        let space = library.space();
        let missing_head = prior.version.change_head as i64 + 2;
        owner
            .storage(move |store| {
                Box::pin(async move {
                    let erase = Query::update()
                        .table("weft_item_operation")
                        .value("change_summary", Expr::val(Option::<Vec<u8>>::None))
                        .and_where(Expr::col("app_id").eq(&space.app_id))
                        .and_where(Expr::col("workspace_id").eq(&space.workspace_id))
                        .and_where(Expr::col("change_sequence").eq(missing_head))
                        .to_owned();
                    let affected = db!(store.connection().execute(&erase))
                        .map_err(database_error)?
                        .rows_affected();
                    assert_eq!(affected, 1);
                    Ok(())
                })
            })
            .await
            .unwrap();
        let prefix = advance(&owner, &library).await;
        assert_eq!(prefix.version.change_head, prior.version.change_head + 1);
        assert_eq!(prefix.building_after.as_deref(), Some(FINISHED_SCAN));
        assert_eq!(prefix.incarnation, prior.incarnation);
        let rebuilt = advance(&owner, &library).await;
        assert_ne!(rebuilt.incarnation, prior.incarnation);
        assert_eq!(rebuilt.building_after.as_deref(), Some(""));
        let result = library
            .catalog()
            .search(SearchRequest {
                text: "缺失摘要测试 2".into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                after: String::new(),
                limit: 20,
            })
            .await
            .unwrap();
        assert_eq!(result.total, 1);
        assert_eq!(result.hits[0].item_id, second);
        owner.close().await.unwrap();
    }

    #[tokio::test]
    async fn sqlite_search_pages_a_large_gap_without_changing_incarnation() {
        let temp = tempfile::tempdir().unwrap();
        let database = format!("sqlite:{}", temp.path().join("search.sqlite").display());
        a_large_gap_keeps_the_index_and_invalidates_the_old_cursor(&database).await;
    }

    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires an isolated TROVE_SEARCH_TEST_DATABASE_URL PostgreSQL database"]
    async fn postgres_search_pages_a_large_gap_without_changing_incarnation() {
        let database = std::env::var("TROVE_SEARCH_TEST_DATABASE_URL").unwrap();
        Store::migrate(&database).await.unwrap();
        let store = Store::open_existing(&database).await.unwrap();
        provision(&store).await.unwrap();
        store.close().await.unwrap();
        a_large_gap_keeps_the_index_and_invalidates_the_old_cursor(&database).await;
    }
}
