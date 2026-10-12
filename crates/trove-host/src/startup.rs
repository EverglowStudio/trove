//! Product admission over the already selected Store and CAS, before any Owner.
//! This check never establishes release coverage for other metadata roots.
#[cfg(test)]
mod contracts;

use std::sync::Arc;
use trove_management::ManagementStore;
use weft_core::{ConnectError, files::FileStore};
use weft_storage::{
    Store,
    sea_orm::{
        ConnectionTrait, DbBackend,
        sea_query::{Alias, Expr, ExprTrait, Func, Query},
    },
};

/// Called only under the original host/root and source lifetime gates. Fresh
/// initialization has already passed the host's new-root/empty-schema checks.
/// Existing libraries must have the exact current product schema; open never
/// repairs a missing or old product layout. This function starts no services.
pub async fn check(
    platform: Arc<Store>,
    files: FileStore,
    initialize: bool,
) -> Result<(), ConnectError> {
    let schema_files = files.clone();
    let file_use = tokio::task::spawn_blocking(move || schema_files.acquire_use())
        .await
        .map_err(|error| ConnectError::internal("startup CAS worker failed").with_source(error))?
        .map_err(|error| {
            ConnectError::unavailable("startup CAS admission failed").with_source(error)
        })?;
    if !initialize {
        existing_management(&platform).await.map_err(management)?;
    }
    // This is a view of the same connection, not a second pool. On an existing
    // layout its original strict schema branch runs before the Prepared query.
    let store = ManagementStore::open(&platform).await.map_err(management)?;
    // Recovery enumerates under its own shared use, then needs live EX. Do not
    // hold this schema guard across that call or manufacture a self-Busy result.
    drop(file_use);
    crate::execution_placement::recover_prepared(platform, &store, files)
        .await
        .map_err(management)?;
    // A successful recovery, including an empty page, is not CAS coverage or
    // permission to release. Prepared remains governed by the recovery contract.
    Ok(())
}

fn management(error: trove_management::Error) -> ConnectError {
    ConnectError::failed_precondition("managed library startup admission failed").with_source(error)
}

async fn existing_management(store: &Store) -> trove_management::Result<()> {
    // Only an exact table-existence guard. Management owns all format checking.
    let mut query = Query::select();
    match store.connection().get_database_backend() {
        DbBackend::Sqlite => {
            query
                .column(Alias::new("name"))
                .from(Alias::new("sqlite_schema"))
                .and_where(Expr::col(Alias::new("type")).eq("table"))
                .and_where(Expr::col(Alias::new("name")).eq("trove_management_metadata"));
        }
        DbBackend::Postgres => {
            query
                .column(Alias::new("table_name"))
                .from((Alias::new("information_schema"), Alias::new("tables")))
                .and_where(
                    Expr::col(Alias::new("table_schema"))
                        .eq(Func::cust(Alias::new("current_schema"))),
                )
                .and_where(Expr::col(Alias::new("table_name")).eq("trove_management_metadata"));
        }
        _ => return Err(trove_management::Error::Schema),
    }
    if store.connection().query_one(&query).await?.is_none() {
        return Err(trove_management::Error::Schema);
    }
    Ok(())
}
