//! Schema creation and fail-closed version validation for `<data_root>/enrichment.sqlite`.

use super::entities::{
    apply_intent, candidate, decision, fetch_cache, field_owner, metadata, rejected_digest, run,
    target,
};
use crate::{Error, Result};
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbBackend, EntityTrait, QuerySelect, Schema, Set,
    TransactionTrait,
    sea_query::{Alias, Expr, ExprTrait, Index, Query},
};
use std::collections::BTreeSet;

/// Current schema version for the independent local `enrichment.sqlite` database.
pub const ENRICHMENT_SCHEMA_VERSION: i32 = 1;

/// Filename placed under `<data_root>` for local enrichment state.
pub const ENRICHMENT_DB_FILENAME: &str = "enrichment.sqlite";

const ALL_TABLES: [&str; 9] = [
    "trove_enrich_metadata",
    "trove_enrich_run",
    "trove_enrich_target",
    "trove_enrich_fetch_cache",
    "trove_enrich_candidate",
    "trove_enrich_decision",
    "trove_enrich_rejected_digest",
    "trove_enrich_field_owner",
    "trove_enrich_apply_intent",
];

async fn existing_tables(conn: &impl ConnectionTrait) -> Result<BTreeSet<String>> {
    let query = Query::select()
        .column(Alias::new("name"))
        .from(Alias::new("sqlite_schema"))
        .and_where(Expr::col(Alias::new("type")).eq("table"))
        .to_owned();
    let rows = conn.query_all(&query).await?;
    let mut out = BTreeSet::new();
    for row in rows {
        let name: String = row.try_get("", "name")?;
        if name.starts_with("trove_enrich_") {
            out.insert(name);
        }
    }
    Ok(out)
}

/// Initialize a fresh `enrichment.sqlite` database or strictly validate an existing one.
pub(crate) async fn open_and_validate(conn: &DatabaseConnection, now_ms: i64) -> Result<()> {
    if conn.get_database_backend() != DbBackend::Sqlite {
        return Err(Error::Schema);
    }
    let tx = conn.begin().await?;
    let res = async {
        let existing = existing_tables(&tx).await?;
        if existing.is_empty() {
            let schema = Schema::new(DbBackend::Sqlite);
            for stmt in [
                schema.create_table_from_entity(metadata::Entity),
                schema.create_table_from_entity(run::Entity),
                schema.create_table_from_entity(target::Entity),
                schema.create_table_from_entity(fetch_cache::Entity),
                schema.create_table_from_entity(candidate::Entity),
                schema.create_table_from_entity(decision::Entity),
                schema.create_table_from_entity(rejected_digest::Entity),
                schema.create_table_from_entity(field_owner::Entity),
                schema.create_table_from_entity(apply_intent::Entity),
            ] {
                tx.execute(&stmt).await?;
            }

            // Indexes, including `(run_id, canonical_external_id)` for O(log N)
            // reverse-index collision detection.
            tx.execute(
                Index::create()
                    .name("trove_enrich_run_library_idx")
                    .table(run::Entity)
                    .col(run::Column::LibraryId)
                    .col(run::Column::CreatedAtMs),
            )
            .await?;

            tx.execute(
                Index::create()
                    .name("trove_enrich_target_run_work_uq")
                    .table(target::Entity)
                    .col(target::Column::RunId)
                    .col(target::Column::WorkItemId)
                    .unique(),
            )
            .await?;

            tx.execute(
                Index::create()
                    .name("trove_enrich_target_run_status_idx")
                    .table(target::Entity)
                    .col(target::Column::RunId)
                    .col(target::Column::Status),
            )
            .await?;

            tx.execute(
                Index::create()
                    .name("trove_enrich_fetch_cache_scope_idx")
                    .table(fetch_cache::Entity)
                    .col(fetch_cache::Column::ProviderId)
                    .col(fetch_cache::Column::AuthScope)
                    .col(fetch_cache::Column::ExpiresAtMs),
            )
            .await?;

            tx.execute(
                Index::create()
                    .name("trove_enrich_candidate_reverse_idx")
                    .table(candidate::Entity)
                    .col(candidate::Column::RunId)
                    .col(candidate::Column::CanonicalExternalId),
            )
            .await?;

            tx.execute(
                Index::create()
                    .name("trove_enrich_candidate_run_work_idx")
                    .table(candidate::Entity)
                    .col(candidate::Column::RunId)
                    .col(candidate::Column::WorkItemId)
                    .col(candidate::Column::AuthScope),
            )
            .await?;

            tx.execute(
                Index::create()
                    .name("trove_enrich_decision_run_work_field_uq")
                    .table(decision::Entity)
                    .col(decision::Column::RunId)
                    .col(decision::Column::WorkItemId)
                    .col(decision::Column::FieldPath)
                    .unique(),
            )
            .await?;

            tx.execute(
                Index::create()
                    .name("trove_enrich_decision_gen_idx")
                    .table(decision::Entity)
                    .col(decision::Column::RunId)
                    .col(decision::Column::PreviewGeneration),
            )
            .await?;

            tx.execute(
                Index::create()
                    .name("trove_enrich_decision_reject_mem_idx")
                    .table(decision::Entity)
                    .col(decision::Column::WorkItemId)
                    .col(decision::Column::FieldPath)
                    .col(decision::Column::ChosenCandidateDigest),
            )
            .await?;

            tx.execute(
                Index::create()
                    .name("trove_enrich_apply_intent_run_phase_idx")
                    .table(apply_intent::Entity)
                    .col(apply_intent::Column::RunId)
                    .col(apply_intent::Column::Phase),
            )
            .await?;

            tx.execute(
                Index::create()
                    .name("trove_enrich_apply_intent_run_work_idx")
                    .table(apply_intent::Entity)
                    .col(apply_intent::Column::RunId)
                    .col(apply_intent::Column::WorkItemId),
            )
            .await?;

            metadata::Entity::insert(metadata::ActiveModel {
                id: Set(1),
                schema_version: Set(ENRICHMENT_SCHEMA_VERSION),
                created_at_ms: Set(now_ms),
            })
            .exec(&tx)
            .await?;
            return Ok(());
        }

        let expected: BTreeSet<String> = ALL_TABLES.iter().map(|s| (*s).to_owned()).collect();
        if existing != expected {
            return Err(Error::Schema);
        }
        let rows = metadata::Entity::find().all(&tx).await?;
        let [meta] = rows.as_slice() else {
            return Err(Error::Schema);
        };
        if meta.id != 1 || meta.schema_version != ENRICHMENT_SCHEMA_VERSION {
            return Err(Error::Schema);
        }
        // Smoke-check every table's expected columns without repairing anything.
        run::Entity::find().limit(0).all(&tx).await?;
        target::Entity::find().limit(0).all(&tx).await?;
        fetch_cache::Entity::find().limit(0).all(&tx).await?;
        candidate::Entity::find().limit(0).all(&tx).await?;
        decision::Entity::find().limit(0).all(&tx).await?;
        rejected_digest::Entity::find().limit(0).all(&tx).await?;
        field_owner::Entity::find().limit(0).all(&tx).await?;
        apply_intent::Entity::find().limit(0).all(&tx).await?;
        Ok(())
    }
    .await;
    match res {
        Ok(()) => {
            tx.commit().await?;
            Ok(())
        }
        Err(err) => {
            let _ = tx.rollback().await;
            Err(err)
        }
    }
}
