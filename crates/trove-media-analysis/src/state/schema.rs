//! This rebuildable cache has a single on-disk format. Only an empty database
//! may acquire the format marker and tables, together in one transaction.
use super::StateError;
use rusqlite::Connection;
use sea_query::{
    ColumnDef, Expr, ExprTrait, ForeignKey, ForeignKeyAction, Index, Query, SqliteQueryBuilder,
    Table,
};
use trove_core::library::catalog::facts::SIM_SAVINGS_UNDER_50MB;

const STATE_FORMAT: i64 = 3;

pub(super) fn initialize(conn: &mut Connection) -> Result<(), StateError> {
    let version: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    let tables = [
        Table::create()
            .table("meta")
            .col(ColumnDef::new("key").text().primary_key())
            .col(ColumnDef::new("value").text().not_null())
            .to_owned(),
        Table::create()
            .table("discovered_files")
            .col(ColumnDef::new("file_item_id").text().primary_key())
            .col(ColumnDef::new("cas_hash").text().not_null())
            .col(ColumnDef::new("file_size").integer().not_null())
            .col(ColumnDef::new("media_kind").text().not_null())
            .col(ColumnDef::new("title").text().not_null())
            .col(
                ColumnDef::new("synced_analysis_version")
                    .integer()
                    .not_null()
                    .default(0),
            )
            .col(ColumnDef::new("synced_hash").text())
            .col(ColumnDef::new("synced_digest").text())
            .col(
                ColumnDef::new("sync_revision")
                    .integer()
                    .not_null()
                    .default(1),
            )
            .col(ColumnDef::new("alive").integer().not_null().default(1))
            .to_owned(),
        Table::create()
            .table("cas_analysis")
            .col(ColumnDef::new("cas_hash").text().primary_key())
            .col(ColumnDef::new("analysis_version").integer().not_null())
            .col(ColumnDef::new("media_kind").text().not_null())
            .col(ColumnDef::new("status").text().not_null())
            .col(
                ColumnDef::new("duration_ms")
                    .integer()
                    .not_null()
                    .default(0),
            )
            .col(ColumnDef::new("width").integer().not_null().default(0))
            .col(ColumnDef::new("height").integer().not_null().default(0))
            .col(ColumnDef::new("eff_height").integer().not_null().default(0))
            .col(ColumnDef::new("codec").text().not_null().default("unknown"))
            .col(
                ColumnDef::new("bitrate_bps")
                    .integer()
                    .not_null()
                    .default(0),
            )
            .col(ColumnDef::new("fps_milli").integer().not_null().default(0))
            .col(
                ColumnDef::new("clarity_score")
                    .integer()
                    .not_null()
                    .default(0),
            )
            .col(
                ColumnDef::new("clarity_grade")
                    .text()
                    .not_null()
                    .default("D"),
            )
            .col(
                ColumnDef::new("clarity_flags")
                    .integer()
                    .not_null()
                    .default(0),
            )
            .col(ColumnDef::new("pdq_hex").text().not_null().default(""))
            .col(ColumnDef::new("fp_digest").text().not_null().default(""))
            .col(ColumnDef::new("vpdq_blob").blob())
            .col(
                ColumnDef::new("vpdq_summary_json")
                    .text()
                    .not_null()
                    .default("{}"),
            )
            .col(
                ColumnDef::new("analysis_digest")
                    .text()
                    .not_null()
                    .default(""),
            )
            .col(
                ColumnDef::new("retry_count")
                    .integer()
                    .not_null()
                    .default(0),
            )
            .col(
                ColumnDef::new("next_retry_at_ms")
                    .integer()
                    .not_null()
                    .default(0),
            )
            .col(ColumnDef::new("error").text())
            .to_owned(),
        Table::create()
            .table("clusters")
            .col(
                ColumnDef::new("cluster_num")
                    .integer()
                    .primary_key()
                    .auto_increment(),
            )
            .col(ColumnDef::new("cluster_key").text().not_null().unique_key())
            .col(ColumnDef::new("tier").text().not_null())
            .col(ColumnDef::new("media_kind").text().not_null())
            .col(ColumnDef::new("signature").text().not_null())
            .col(
                ColumnDef::new("reclaimable_bytes")
                    .integer()
                    .not_null()
                    .default(0),
            )
            .col(
                ColumnDef::new("savings_band")
                    .text()
                    .not_null()
                    .default(SIM_SAVINGS_UNDER_50MB),
            )
            .col(ColumnDef::new("dirty").integer().not_null().default(1))
            .col(ColumnDef::new("synced_digest").text())
            .col(ColumnDef::new("dirty_digest").text())
            .col(
                ColumnDef::new("sync_revision")
                    .integer()
                    .not_null()
                    .default(1),
            )
            .col(ColumnDef::new("active").integer().not_null().default(1))
            .col(ColumnDef::new("crdt_item_id").text())
            .to_owned(),
        Table::create()
            .table("cluster_members")
            .col(ColumnDef::new("cluster_num").integer().not_null())
            .col(ColumnDef::new("file_item_id").text().not_null())
            .col(ColumnDef::new("rank").integer().not_null())
            .col(ColumnDef::new("sort_ordinal").integer().not_null())
            .col(ColumnDef::new("clarity_score").integer().not_null())
            .col(ColumnDef::new("clarity_grade").text().not_null())
            .col(ColumnDef::new("eff_res").integer().not_null())
            .col(ColumnDef::new("similarity_bps").integer().not_null())
            .col(ColumnDef::new("overlap_ms").integer())
            .col(ColumnDef::new("match_note").text())
            .primary_key(Index::create().col("cluster_num").col("file_item_id"))
            .foreign_key(
                ForeignKey::create()
                    .from("cluster_members", "cluster_num")
                    .to("clusters", "cluster_num")
                    .on_delete(ForeignKeyAction::Cascade),
            )
            .to_owned(),
        Table::create()
            .table("pair_matches")
            .col(ColumnDef::new("media_kind").text().not_null())
            .col(ColumnDef::new("cas_a").text().not_null())
            .col(ColumnDef::new("cas_b").text().not_null())
            .col(ColumnDef::new("tier").text().not_null())
            .col(ColumnDef::new("similarity_bps").integer().not_null())
            .col(ColumnDef::new("overlap_ms").integer())
            .col(ColumnDef::new("match_note").text())
            .col(ColumnDef::new("a_is_longer_hub").integer().not_null())
            .col(ColumnDef::new("flipped").integer().not_null())
            .col(ColumnDef::new("mean_hamming_x10").integer().not_null())
            .primary_key(Index::create().col("media_kind").col("cas_a").col("cas_b"))
            .to_owned(),
        Table::create()
            .table("pair_cache_cas")
            .col(ColumnDef::new("media_kind").text().not_null())
            .col(ColumnDef::new("cas_hash").text().not_null())
            .col(ColumnDef::new("analysis_digest").text().not_null())
            .primary_key(Index::create().col("media_kind").col("cas_hash"))
            .to_owned(),
    ];
    let indexes = [
        ("idx_discovered_cas", "discovered_files", &["cas_hash"][..]),
        (
            "idx_discovered_alive_kind",
            "discovered_files",
            &["alive", "media_kind"],
        ),
        ("idx_clusters_dirty", "clusters", &["dirty"]),
        (
            "idx_clusters_active",
            "clusters",
            &["active", "tier", "media_kind"],
        ),
        (
            "idx_cluster_members_ordinal",
            "cluster_members",
            &["sort_ordinal"],
        ),
        (
            "idx_pair_matches_cas_a",
            "pair_matches",
            &["media_kind", "cas_a"],
        ),
        (
            "idx_pair_matches_cas_b",
            "pair_matches",
            &["media_kind", "cas_b"],
        ),
    ];
    let mut statements: Vec<_> = tables
        .iter()
        .map(|t| t.to_string(SqliteQueryBuilder))
        .collect();
    for (name, table, columns) in indexes {
        let mut index = Index::create();
        index.name(name).table(table);
        for &col in columns {
            index.col(col);
        }
        statements.push(index.to_string(SqliteQueryBuilder));
    }

    let objects = conn
        .prepare(
            &Query::select()
                .column("sql")
                .from("sqlite_schema")
                .and_where(Expr::col("name").not_like("sqlite_%"))
                .to_string(SqliteQueryBuilder),
        )?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    if version == STATE_FORMAT
        && objects.len() == statements.len()
        && statements.iter().all(|sql| objects.contains(sql))
    {
        return Ok(());
    }
    if version != 0 || !objects.is_empty() {
        return Err(StateError::InvalidData(format!(
            "incompatible media analysis cache (format {version}); rebuild the state database"
        )));
    }
    let tx = conn.transaction()?;
    for sql in statements {
        tx.execute(&sql, [])?;
    }
    tx.pragma_update(None, "user_version", STATE_FORMAT)?;
    tx.commit()?;
    Ok(())
}
