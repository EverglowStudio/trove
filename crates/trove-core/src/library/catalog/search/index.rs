use super::{
    item_error,
    projection::{self, Document, INPUT_BATCH},
};
use std::collections::BTreeSet;
use weft_core::{ConnectError, items::*};
use weft_storage::{
    Store, db,
    sea_orm::{
        ConnectionTrait, DatabaseTransaction, DbErr, QueryResult, TransactionTrait,
        sea_query::{
            ColumnDef, Cond, Expr, ExprTrait, Index, OnConflict, Order, Query, Table, Value,
        },
    },
};

const FORMAT: i32 = 1;
const STATE: &str = "trove_search_watermark";
const DOCUMENT: &str = "trove_search_document";
const POSTING: &str = "trove_search_posting";
const DEPENDENCY: &str = "trove_search_dependency";
const SQL_WRITE_BATCH: usize = 200;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct State {
    format: i32,
    incarnation: String,
    pub version: ItemReadVersion,
    /// A durable rebuild cursor. None is a complete, visible generation.
    building_after: Option<String>,
}

fn database_error(error: DbErr) -> ConnectError {
    item_error(ItemError::from(error))
}

fn schema_error() -> ConnectError {
    ConnectError::internal("invalid catalog search index")
}

async fn bootstrap(store: &Store) -> Result<(), ConnectError> {
    let db = store.connection();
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
    for (table, name) in [
        (POSTING, "trove_search_posting_item"),
        (DEPENDENCY, "trove_search_dependency_item"),
    ] {
        let index = Index::create()
            .name(name)
            .if_not_exists()
            .table(table)
            .col("workspace")
            .col("item_id")
            .to_owned();
        db!(db.execute(&index)).map_err(database_error)?;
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
    Ok(State {
        format: row.try_get("", "format").map_err(database_error)?,
        incarnation: row.try_get("", "incarnation").map_err(database_error)?,
        version: ItemReadVersion {
            epoch: row.try_get("", "epoch").map_err(database_error)?,
            change_head: head.try_into().map_err(|_| schema_error())?,
        },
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
    Cond::all()
        .add(Expr::col("workspace").eq(&space.workspace_id))
        .add(Expr::col("incarnation").eq(&state.incarnation))
        .add(Expr::col("change_head").eq(state.version.change_head as i64))
        .add(match &state.building_after {
            Some(after) => Expr::col("building_after").eq(after),
            None => Expr::col("building_after").is_null(),
        })
}

async fn update_state(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    current: Option<&State>,
    next: &State,
) -> Result<(), ConnectError> {
    let values = [
        ("format", Value::from(next.format)),
        ("incarnation", Value::from(next.incarnation.clone())),
        ("epoch", Value::from(next.version.epoch.clone())),
        ("change_head", Value::from(next.version.change_head as i64)),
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
    for table in [POSTING, DEPENDENCY, DOCUMENT] {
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

async fn insert_rows(
    tx: &DatabaseTransaction,
    table: &'static str,
    cols: [&'static str; 3],
    rows: Vec<[Value; 3]>,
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
    let mut dependencies = Vec::new();
    for document in documents {
        let owner = || Value::from(document.item_id.clone());
        let workspace = || Value::from(space.workspace_id.clone());
        for key in document.keys() {
            posts.push([workspace(), key.into(), owner()]);
        }
        for id in document.dependencies().collect::<BTreeSet<_>>() {
            dependencies.push([workspace(), id.clone().into(), owner()]);
        }
        let body = serde_json::to_vec(&document).map_err(|_| schema_error())?;
        rows.push([workspace(), owner(), body.into()]);
    }
    insert_rows(tx, DOCUMENT, ["workspace", "item_id", "body"], rows).await?;
    insert_rows(tx, POSTING, ["workspace", "token", "item_id"], posts).await?;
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

async fn rebuild(
    store: &Store,
    space: &ItemSpaceKey,
    latest: ItemReadVersion,
    prior: Option<State>,
    resume: bool,
) -> Result<State, ConnectError> {
    let mut current = match (resume, prior) {
        (true, Some(prior)) => prior,
        (_, prior) => {
            let state = State {
                format: FORMAT,
                incarnation: uuid::Uuid::now_v7().to_string(),
                version: latest,
                building_after: Some(String::new()),
            };
            write(store, space, prior.as_ref(), &state, None, Vec::new()).await?;
            state
        }
    };
    while let Some(after) = current.building_after.as_deref() {
        let page = store
            .item_query_checked(
                space,
                &current.version,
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
        let documents = projection::documents(
            store,
            space,
            &current.version,
            page.entries.into_iter().map(|row| row.item).collect(),
        )
        .await?;
        let next = State {
            building_after: page.has_more.then_some(page.through),
            ..current.clone()
        };
        write(store, space, Some(&current), &next, Some(&[]), documents).await?;
        current = next;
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
            building_after: None,
        });
    }
    bootstrap(store).await?;
    let prior = state(store, space).await?;
    let Some(prior) = prior else {
        return rebuild(store, space, latest, None, false).await;
    };
    if force || prior.format != FORMAT {
        return rebuild(store, space, latest, Some(prior), false).await;
    }
    if prior.building_after.is_some() {
        let resume = prior.version == latest;
        return rebuild(store, space, latest, Some(prior), resume).await;
    }
    if prior.version == latest {
        return Ok(prior);
    }
    let delta = store
        .item_change_summary(space, &prior.version, &latest)
        .await
        .map_err(item_error)?;
    let ItemChangeDelta::Summary(delta) = delta else {
        return rebuild(store, space, latest, Some(prior), false).await;
    };
    if delta.definitions_changed {
        return rebuild(store, space, latest, Some(prior), false).await;
    }
    let mut touched = delta.touched_item_ids;
    touched.extend(delta.edge_endpoint_ids);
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
    let next = State {
        version: latest,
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

pub(super) async fn candidates(
    store: &Store,
    space: &ItemSpaceKey,
    state: &State,
    keys: &BTreeSet<String>,
    after: &str,
    limit: usize,
) -> Result<Vec<Document>, ConnectError> {
    let hits = Query::select()
        .column("item_id")
        .distinct()
        .from(POSTING)
        .and_where(Expr::col("workspace").eq(&space.workspace_id))
        .and_where(Expr::col("token").is_in(keys))
        .and_where(Expr::col("item_id").gt(after))
        .order_by("item_id", Order::Asc)
        .limit(limit as u64)
        .to_owned();
    let ready = Query::select()
        .expr(1)
        .from(STATE)
        .cond_where(conditional(space, state))
        .to_owned();
    let stmt = Query::select()
        .column("body")
        .from(DOCUMENT)
        .and_where(Expr::col("workspace").eq(&space.workspace_id))
        .and_where(Expr::col("item_id").in_subquery(hits))
        .and_where(Expr::exists(ready))
        .order_by("item_id", Order::Asc)
        .to_owned();
    let rows = db!(store.connection().query_all(&stmt)).map_err(database_error)?;
    rows.into_iter()
        .map(|row| {
            let body = row.try_get::<Vec<u8>>("", "body").map_err(database_error)?;
            serde_json::from_slice(&body).map_err(|_| schema_error())
        })
        .collect()
}
