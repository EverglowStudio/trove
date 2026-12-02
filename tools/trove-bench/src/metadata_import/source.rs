//! Read-only, single-snapshot access to an explicit content-metadata allowlist.
use super::{Failure, Result, digest, frozen::Frozen, historical};
use serde::Serialize;
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
use weft_storage::sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DatabaseTransaction, DbBackend,
    QueryResult, TransactionTrait,
    sea_query::{
        Alias, Asterisk, CommonTableExpression, Condition, Expr, ExprTrait, Func, Order, Query,
        SelectStatement, TableRef, Values,
    },
};

#[derive(Clone, Copy)]
pub struct Table {
    pub name: &'static str,
    phases: Phases,
    fields: &'static str,
    keys: &'static str,
}

#[derive(Clone, Copy)]
enum Phases {
    Entities,
    Links,
    Both,
}

// No arbitrary provider JSON, locators, body, credentials or management tables.
// Selected JSON scalars are stored as a pointer-keyed map, not the source package.
pub const METADATA_POINTERS_KEY: &str = "metadata_json_pointers";
const LOCAL_DATE_POINTERS: &[(&str, &str)] = &[
    (
        "/local_import/first_imported_at",
        "$.local_import.first_imported_at",
    ),
    (
        "/local_import/last_imported_at",
        "$.local_import.last_imported_at",
    ),
    (
        "/local_import/filesystem/source_created_time_ns",
        "$.local_import.filesystem.source_created_time_ns",
    ),
    (
        "/local_import/filesystem/source_modified_time_ns",
        "$.local_import.filesystem.source_modified_time_ns",
    ),
];

// The source writer stores media/index as a zero-based index. Import timestamps
// and names are selected directly from the Artifact's recorded public facts.
const ARTIFACT_POINTERS: &[(&str, &str)] = &[
    ("/local_import/imported_at", "$.local_import.imported_at"),
    (
        "/local_import/first_imported_at",
        "$.local_import.first_imported_at",
    ),
    (
        "/local_import/last_imported_at",
        "$.local_import.last_imported_at",
    ),
    (
        "/local_import/filesystem/source_created_time_ns",
        "$.local_import.filesystem.source_created_time_ns",
    ),
    (
        "/local_import/filesystem/source_modified_time_ns",
        "$.local_import.filesystem.source_modified_time_ns",
    ),
    ("/external_media/provider", "$.external_media.provider"),
    (
        "/external_media/download/imported_at",
        "$.external_media.download.imported_at",
    ),
    ("/download/imported_at", "$.download.imported_at"),
    (
        "/external_media/identity/provider_item_id",
        "$.external_media.identity.provider_item_id",
    ),
    (
        "/external_media/identity/provider_file_id",
        "$.external_media.identity.provider_file_id",
    ),
    (
        "/external_media/media/index",
        "$.external_media.media.index",
    ),
    (
        "/external_media/media/local_filename",
        "$.external_media.media.local_filename",
    ),
];

// Nullable unique-index components use the source schema's exact COALESCE values.
pub const TABLES: &[Table] = &[
    Table {
        name: "persons",
        phases: Phases::Entities,
        fields: "id:i preferred_name:t created_at:t updated_at:t",
        keys: "id",
    },
    Table {
        name: "actor_accounts",
        phases: Phases::Both,
        fields: "id:i provider_id:t account_kind:t account_key:t identity_state:t merged_into_actor_account_id:i provider_account_id:t username:t display_name:t created_at:t updated_at:t",
        keys: "id",
    },
    Table {
        name: "resources",
        phases: Phases::Entities,
        fields: "id:i provider_id:t kind:t stable_key:t title:t published_at:t remote_created_at:t remote_updated_at:t created_at:t updated_at:t",
        keys: "id",
    },
    Table {
        name: "tag_concepts",
        phases: Phases::Entities,
        fields: "id:i kind:t slug:t label:t",
        keys: "id",
    },
    Table {
        name: "provider_tags",
        phases: Phases::Entities,
        fields: "id:i provider_id:t namespace:t raw_name:t normalized_name:t display_name:t language:t translated_name:t provider_tag_id:t",
        keys: "id",
    },
    Table {
        name: "tag_aliases",
        phases: Phases::Both,
        fields: "concept_id:i alias:t language:t provider_id:t namespace:t source:t confidence:r",
        keys: "concept_id alias ?provider_id ?namespace",
    },
    Table {
        name: "blobs",
        phases: Phases::Entities,
        fields: "hash:b size_bytes:i created_at:t",
        keys: "hash",
    },
    Table {
        name: "artifacts",
        phases: Phases::Both,
        fields: "id:i resource_id:i kind:t asset_key:t ordinal:i original_filename:t mime_type:t size_bytes:i width:i height:i duration_ms:i review_state:t created_at:t updated_at:t",
        keys: "id",
    },
    Table {
        name: "artifact_variants",
        phases: Phases::Both,
        fields: "id:i artifact_id:i variant_key:t quality:t provider_file_id:t mime_type:t size_bytes:i width:i height:i duration_ms:i",
        keys: "id",
    },
    Table {
        name: "views",
        phases: Phases::Entities,
        fields: "id:i name:t kind:t created_at:t updated_at:t",
        keys: "id",
    },
    Table {
        name: "view_nodes",
        phases: Phases::Both,
        fields: "id:i view_id:i node_kind:t target_type:t target_id:i default_name:t",
        keys: "id",
    },
    Table {
        name: "artifact_sources",
        phases: Phases::Both,
        fields: "id:i artifact_id:i source_view_id:i source_view:t rel_path:t rel_path_hash:b owner_kind:t owner_key:t cardinality:t created_at:t updated_at:t",
        keys: "id",
    },
    Table {
        name: "artifact_blobs",
        phases: Phases::Links,
        fields: "id:i artifact_id:i variant_id:i blob_hash:b role:t imported_at:t verified_state:t",
        keys: "id",
    },
    Table {
        name: "artifact_links",
        phases: Phases::Links,
        fields: "left_artifact_id:i right_artifact_id:i relation:t confidence:r source:t",
        keys: "left_artifact_id right_artifact_id relation",
    },
    Table {
        name: "resource_edges",
        phases: Phases::Links,
        fields: "parent_resource_id:i child_resource_id:i edge_kind:t position:i",
        keys: "parent_resource_id child_resource_id edge_kind",
    },
    Table {
        name: "person_actor_links",
        phases: Phases::Links,
        fields: "person_id:i actor_account_id:i relation:t confidence:r source:t",
        keys: "person_id actor_account_id relation",
    },
    Table {
        name: "resource_actor_roles",
        phases: Phases::Links,
        fields: "resource_id:i actor_account_id:i role:t confidence:r source:t provider_tag_id:i",
        keys: "resource_id actor_account_id role",
    },
    Table {
        name: "provider_tag_mappings",
        phases: Phases::Both,
        fields: "provider_tag_id:i concept_id:i scope_concept_id:i status:t confidence:r source:t",
        keys: "provider_tag_id ?concept_id ?scope_concept_id",
    },
    Table {
        name: "tag_edges",
        phases: Phases::Links,
        fields: "parent_concept_id:i child_concept_id:i relation:t",
        keys: "parent_concept_id child_concept_id relation",
    },
    Table {
        name: "taggings",
        phases: Phases::Links,
        fields: "id:i target_type:t target_id:i concept_id:i scope_concept_id:i provider_tag_id:i confidence:r source:t observed_at:t",
        keys: "id",
    },
    Table {
        name: "view_edges",
        phases: Phases::Links,
        fields: "id:i view_id:i parent_node_id:i child_node_id:i name:t edge_kind:t sort_order:i",
        keys: "id",
    },
    Table {
        name: "view_edge_sources",
        phases: Phases::Links,
        fields: "edge_id:i source_id:i",
        keys: "edge_id source_id",
    },
    Table {
        name: "view_paths",
        phases: Phases::Both,
        fields: "id:i view_id:i node_id:i parent_path_id:i edge_id:i rel_path:t rel_path_hash:b artifact_id:i blob_hash:b materialize_role:t",
        keys: "id",
    },
];

#[derive(Clone)]
pub struct Row {
    pub table: Table,
    pub fields: Map<String, Value>,
    pub key: String,
    pub fingerprint: String,
    // Derived from edges in the same frozen transaction, outside the source row fingerprint.
    pub has_view_children: bool,
    pub date_properties: trove_core::library::ItemProperties,
}

impl Row {
    pub fn metadata(&self, pointer: &str) -> Option<&Value> {
        self.fields.get(METADATA_POINTERS_KEY)?.get(pointer)
    }

    pub fn text(&self, name: &str) -> Option<&str> {
        self.fields.get(name).and_then(Value::as_str)
    }

    pub fn integer(&self, name: &str) -> Option<i64> {
        self.fields.get(name).and_then(Value::as_i64)
    }

    pub fn required_text(&self, name: &str) -> Result<&str> {
        self.text(name).ok_or(Failure("source_value"))
    }

    pub fn required_integer(&self, name: &str) -> Result<i64> {
        self.integer(name).ok_or(Failure("source_value"))
    }
}

#[derive(Serialize)]
pub struct Column {
    pub name: String,
    pub data_type: String,
    pub primary_key: i64,
}

pub struct Source {
    pub connection: DatabaseConnection,
    pub transaction: Option<DatabaseTransaction>,
    pub source_id: String,
    evidence: Result<String>,
    frozen: Result<Frozen>,
    pub schema: BTreeMap<String, Vec<Column>>,
    pub counts: BTreeMap<String, u64>,
}

pub fn sqlite_url(path: &Path, mode: &str) -> Result<String> {
    let mut url = url::Url::from_file_path(path).map_err(|_| Failure("path"))?;
    url.set_query(Some(&format!("mode={mode}")));
    Ok(format!("sqlite:{}", &url.as_str()["file:".len()..]))
}

pub async fn connect(path: &Path, read_only: bool) -> Result<DatabaseConnection> {
    let mut options = ConnectOptions::new(sqlite_url(path, if read_only { "ro" } else { "rw" })?);
    options
        .max_connections(1)
        .min_connections(1)
        .sqlx_logging(false)
        .record_stmt_in_spans(false)
        .map_sqlx_sqlite_opts(move |options| {
            let options = options
                .read_only(read_only)
                .create_if_missing(false)
                .pragma("query_only", if read_only { "ON" } else { "OFF" })
                .pragma("cache_size", "-32768");
            if read_only {
                options
            } else {
                // Writable connections belong only to the import journal. Every
                // pending payload must reach durable storage before Library::apply.
                options
                    .pragma("synchronous", "FULL")
                    .pragma("fullfsync", "ON")
            }
        });
    Database::connect(options)
        .await
        .map_err(|_| Failure("database_open"))
}

impl Source {
    // Pin the actual files before SQLite opens its own handle. Keep anchor errors
    // for inspection so an owned destination can still settle its original pending.
    // The caller owns connection and transaction cleanup, even when inspect fails.
    pub async fn open(path: &Path) -> Result<Self> {
        let frozen = Frozen::open(path);
        let connection = connect(path, true).await?;
        Ok(Self {
            connection,
            transaction: None,
            source_id: String::new(),
            evidence: Err(Failure("source_evidence")),
            frozen,
            schema: BTreeMap::new(),
            counts: BTreeMap::new(),
        })
    }

    pub async fn inspect(&mut self, path: &Path) -> Result<()> {
        let result = self.inspect_opened(path).await;
        if let Err(error) = result {
            self.evidence = Err(error);
        }
        result
    }

    async fn inspect_opened(&mut self, path: &Path) -> Result<()> {
        self.transaction = Some(
            self.connection
                .begin()
                .await
                .map_err(|_| Failure("source_begin"))?,
        );
        self.frozen.as_ref().map_err(|error| *error)?.check()?;
        let tx = self.tx()?;
        let mut schema = BTreeMap::new();
        let mut counts = BTreeMap::new();
        for table in TABLES {
            // PRAGMA has no SeaQuery statement form. The identifier is a static allowlist member.
            let columns = tx
                .query_all_raw(weft_storage::sea_orm::Statement::from_string(
                    DbBackend::Sqlite,
                    format!("PRAGMA table_info(\"{}\")", table.name),
                ))
                .await
                .map_err(|_| Failure("source_schema"))?;
            let columns = columns
                .iter()
                .map(|row| {
                    Ok(Column {
                        name: row
                            .try_get("", "name")
                            .map_err(|_| Failure("source_schema"))?,
                        data_type: row
                            .try_get("", "type")
                            .map_err(|_| Failure("source_schema"))?,
                        primary_key: row
                            .try_get("", "pk")
                            .map_err(|_| Failure("source_schema"))?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            if table.columns().iter().any(|(name, kind)| {
                let expected = match *kind {
                    "i" => "INTEGER",
                    "r" => "REAL",
                    "t" => "TEXT",
                    "b" => "BLOB",
                    _ => "",
                };
                !columns
                    .iter()
                    .any(|column| column.name == *name && column.data_type == expected)
            }) {
                return Err(Failure("source_schema"));
            }
            if table.needs_metadata()
                && !columns
                    .iter()
                    .any(|column| column.name == "metadata_json" && column.data_type == "TEXT")
            {
                return Err(Failure("source_schema"));
            }
            let query = Query::select()
                .expr_as(Expr::col(Asterisk).count(), Alias::new("count"))
                .from(Alias::new(table.name))
                .to_owned();
            let count = tx
                .query_one(&query)
                .await
                .map_err(|_| Failure("source_count"))?
                .ok_or(Failure("source_count"))?
                .try_get::<i64>("", "count")
                .map_err(|_| Failure("source_count"))?;
            counts.insert(
                table.name.to_owned(),
                u64::try_from(count).map_err(|_| Failure("source_count"))?,
            );
            schema.insert(table.name.to_owned(), columns);
        }
        for (table, expected) in historical::MANAGED_TABLES {
            let columns = tx
                .query_all_raw(weft_storage::sea_orm::Statement::from_string(
                    DbBackend::Sqlite,
                    format!("PRAGMA table_info(\"{table}\")"),
                ))
                .await
                .map_err(|_| Failure("source_schema"))?;
            for (name, data_type) in *expected {
                if !columns.iter().any(|column| {
                    column.try_get::<String>("", "name").ok().as_deref() == Some(name)
                        && column.try_get::<String>("", "type").ok().as_deref() == Some(data_type)
                }) {
                    return Err(Failure("source_schema"));
                }
            }
        }
        let identity = Query::select()
            .columns([
                Alias::new("schema_name"),
                Alias::new("schema_version"),
                Alias::new("schema_fingerprint"),
                Alias::new("created_at"),
            ])
            .from(Alias::new("filemgr_identity"))
            .and_where(Expr::col(Alias::new("singleton")).eq(1))
            .to_owned();
        let identity = tx
            .query_one(&identity)
            .await
            .map_err(|_| Failure("source_identity"))?
            .ok_or(Failure("source_identity"))?;
        let identity = json!([
            path.to_str().ok_or(Failure("path"))?,
            identity
                .try_get::<String>("", "schema_name")
                .map_err(|_| Failure("source_identity"))?,
            identity
                .try_get::<i64>("", "schema_version")
                .map_err(|_| Failure("source_identity"))?,
            identity
                .try_get::<String>("", "schema_fingerprint")
                .map_err(|_| Failure("source_identity"))?,
            identity
                .try_get::<String>("", "created_at")
                .map_err(|_| Failure("source_identity"))?,
        ]);
        self.source_id = format!("file-store:{}", digest(&identity)?);
        self.schema = schema;
        self.counts = counts;
        // Retain an evidence failure until after recovery has replayed original commands.
        let mut frozen = std::mem::replace(&mut self.frozen, Err(Failure("source_evidence")))?;
        let (frozen, evidence) = tokio::task::spawn_blocking(move || {
            let evidence = frozen.evidence();
            (frozen, evidence)
        })
        .await
        .map_err(|_| Failure("source_evidence"))?;
        self.frozen = Ok(frozen);
        self.evidence = evidence;
        self.evidence().map(|_| ())
    }

    pub fn evidence(&self) -> Result<String> {
        let evidence = self.evidence.clone()?;
        self.frozen.as_ref().map_err(|error| *error)?.check()?;
        Ok(evidence)
    }

    fn tx(&self) -> Result<&DatabaseTransaction> {
        self.transaction
            .as_ref()
            .ok_or(Failure("source_transaction"))
    }

    #[cfg(test)]
    pub async fn page(&self, table: Table, after: Option<&Row>, limit: u32) -> Result<Vec<Row>> {
        self.page_after(table, after.map(|row| row.key.as_str()), limit)
            .await
    }

    pub async fn page_after(
        &self,
        table: Table,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Row>> {
        if !(1..=128).contains(&limit) {
            return Err(Failure("source_page"));
        }
        let keys = table.keys();
        let mut query = Query::select();
        query.from(Alias::new(table.name)).limit(u64::from(limit));
        table.select_columns(&mut query);
        for key in &keys {
            query.order_by_expr(table.key_expr(key)?, Order::Asc);
        }
        if let Some(after) = after {
            let cursor = table.key_values(after)?;
            let columns = keys
                .iter()
                .map(|key| table.key_expr(key))
                .collect::<Result<Vec<_>>>()?;
            // Keep strict lexicographic after and the same nullable-key expressions.
            query
                .and_where(Expr::tuple(columns).gt(Expr::tuple(cursor.into_iter().map(Expr::val))));
        }
        let tx = self.tx()?;
        let mut rows = tx
            .query_all(&query)
            .await
            .map_err(|_| Failure("source_page"))?
            .iter()
            .map(|row| table.decode(row))
            .collect::<Result<Vec<_>>>()?;
        historical::attach(tx, &mut rows).await?;
        Ok(rows)
    }

    /// The selected prefix of an output-free phase needs only its durable end key.
    pub async fn last_selected_key(&self, table: Table, selected: u64) -> Result<Option<String>> {
        if selected == 0 {
            return Ok(None);
        }
        let full = self.counts.get(table.name) == Some(&selected);
        let mut query = Query::select();
        query.from(Alias::new(table.name)).limit(1);
        if !full {
            query.offset(selected - 1);
        }
        table.select_columns(&mut query);
        for key in table.keys() {
            query.order_by_expr(
                table.key_expr(key)?,
                if full { Order::Desc } else { Order::Asc },
            );
        }
        let row = self
            .tx()?
            .query_one(&query)
            .await
            .map_err(|_| Failure("source_page"))?
            .ok_or(Failure("source_pagination"))?;
        Ok(Some(table.decode(&row)?.key))
    }

    pub async fn by_ids(&self, table_name: &str, ids: &[i64]) -> Result<BTreeMap<i64, Row>> {
        if ids.len() > 128 {
            return Err(Failure("source_capacity"));
        }
        if ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        let table = *TABLES
            .iter()
            .find(|table| table.name == table_name)
            .ok_or(Failure("source_schema"))?;
        let mut query = Query::select()
            .from(Alias::new(table.name))
            .and_where(Expr::col(Alias::new("id")).is_in(ids.iter().copied()))
            .to_owned();
        table.select_columns(&mut query);
        let mut rows = BTreeMap::new();
        for result in self
            .tx()?
            .query_all(&query)
            .await
            .map_err(|_| Failure("source_reference"))?
        {
            let row = table.decode(&result)?;
            if rows.insert(row.required_integer("id")?, row).is_some() {
                return Err(Failure("source_key"));
            }
        }
        Ok(rows)
    }

    /// Resolve only source-owned paths for one already bounded assertion page.
    /// A shared node, artifact or blob is insufficient evidence of ownership.
    pub async fn exact_source_paths(&self, page: &[Row]) -> Result<BTreeMap<(i64, i64), i64>> {
        if page.len() > 128 {
            return Err(Failure("source_capacity"));
        }
        let mut requested = BTreeSet::new();
        let mut count = 0_u64;
        for row in page
            .iter()
            .filter(|row| row.table.name == "view_edge_sources")
        {
            // OR treated repeated request pairs as a set; retain its row-count limit.
            requested.insert((
                row.required_integer("edge_id")?,
                row.required_integer("source_id")?,
            ));
            count += 1;
        }
        if count == 0 {
            return Ok(BTreeMap::new());
        }
        let requested = CommonTableExpression::new()
            .table_name(Alias::new("requested"))
            .columns([Alias::new("edge_id"), Alias::new("source_id")])
            .values(
                requested
                    .into_iter()
                    .map(|(edge, source)| Values(vec![edge.into(), source.into()]))
                    .collect(),
            )
            .to_owned();
        let col = |table: &str, field: &str| Expr::col((Alias::new(table), Alias::new(field)));
        // SQLite keeps the bounded request relation outermost for CROSS JOIN.
        // SeaQuery drops CROSS JOIN ON clauses, so every proof predicate is in WHERE.
        let query = Query::select()
            .with_cte(requested)
            .from_as(Alias::new("requested"), Alias::new("r"))
            .cross_join(TableRef::from(Alias::new("view_edge_sources")).alias(Alias::new("w")))
            .cross_join(TableRef::from(Alias::new("artifact_sources")).alias(Alias::new("s")))
            .cross_join(TableRef::from(Alias::new("views")).alias(Alias::new("v")))
            .cross_join(TableRef::from(Alias::new("view_paths")).alias(Alias::new("p")))
            .cond_where(
                Condition::all()
                    .add(col("w", "edge_id").eq(col("r", "edge_id")))
                    .add(col("w", "source_id").eq(col("r", "source_id")))
                    .add(col("s", "id").eq(col("w", "source_id")))
                    .add(col("v", "id").eq(col("s", "source_view_id")))
                    .add(col("v", "name").eq(col("s", "source_view")))
                    .add(col("p", "edge_id").eq(col("w", "edge_id")))
                    .add(col("p", "artifact_id").eq(col("s", "artifact_id")))
                    .add(col("p", "view_id").eq(col("s", "source_view_id")))
                    .add(col("p", "rel_path").eq(col("s", "rel_path"))),
            )
            .expr_as(col("w", "edge_id"), Alias::new("edge_id"))
            .expr_as(col("w", "source_id"), Alias::new("source_id"))
            .expr_as(col("p", "id"), Alias::new("path_id"))
            .limit(count + 1)
            .to_owned();
        let rows = self
            .tx()?
            .query_all(&query)
            .await
            .map_err(|_| Failure("source_reference"))?;
        if rows.len() as u64 > count {
            return Err(Failure("source_path_ambiguous"));
        }
        let mut paths = BTreeMap::new();
        for row in rows {
            let get = |name| {
                row.try_get::<i64>("", name)
                    .map_err(|_| Failure("source_value"))
            };
            let key = (get("edge_id")?, get("source_id")?);
            if paths.insert(key, get("path_id")?).is_some() {
                return Err(Failure("source_path_ambiguous"));
            }
        }
        Ok(paths)
    }

    #[cfg(test)]
    pub async fn by_id(&self, table_name: &str, id: i64) -> Result<Row> {
        let table = *TABLES
            .iter()
            .find(|table| table.name == table_name)
            .ok_or(Failure("source_schema"))?;
        let mut query = Query::select()
            .from(Alias::new(table.name))
            .and_where(Expr::col(Alias::new("id")).eq(id))
            .to_owned();
        table.select_columns(&mut query);
        let row = self
            .tx()?
            .query_one(&query)
            .await
            .map_err(|_| Failure("source_reference"))?
            .ok_or(Failure("source_reference"))?;
        let mut decoded = table.decode(&row)?;
        historical::attach(self.tx()?, std::slice::from_mut(&mut decoded)).await?;
        Ok(decoded)
    }

    /// Resolve a persisted source identity without walking the current page range.
    /// None also detects deleted rows during pending-command recovery.
    pub async fn by_key(&self, table_name: &str, key: &str) -> Result<Option<Row>> {
        let table = *TABLES
            .iter()
            .find(|table| table.name == table_name)
            .ok_or(Failure("source_schema"))?;
        let mut query = Query::select();
        query.from(Alias::new(table.name)).limit(2);
        table.select_columns(&mut query);
        for (component, value) in table.keys().iter().zip(table.key_values(key)?) {
            query.and_where(table.key_expr(component)?.eq(value));
        }
        let rows = self
            .tx()?
            .query_all(&query)
            .await
            .map_err(|_| Failure("source_reference"))?;
        if rows.len() > 1 {
            return Err(Failure("source_key"));
        }
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let mut row = table.decode(row)?;
        historical::attach(self.tx()?, std::slice::from_mut(&mut row)).await?;
        Ok(Some(row))
    }
}

impl Table {
    pub(super) fn produces(self, links: bool) -> bool {
        match self.phases {
            Phases::Entities => !links,
            Phases::Links => links,
            Phases::Both => true,
        }
    }

    pub(super) fn needs_metadata(self) -> bool {
        self.name == "view_edges" || !self.metadata_pointers().is_empty()
    }

    pub(super) fn metadata_pointers(self) -> &'static [(&'static str, &'static str)] {
        match self.name {
            "artifacts" => ARTIFACT_POINTERS,
            "view_nodes" => LOCAL_DATE_POINTERS,
            _ => &[],
        }
    }

    fn select_columns(self, query: &mut SelectStatement) {
        query.columns(self.columns().iter().map(|(name, _)| Alias::new(*name)));
        if self.name == "view_nodes" {
            // Each page query probes the (view_id, parent_node_id) index and
            // stops at the first child for each node.
            let node = |field| Expr::col((Alias::new("view_nodes"), Alias::new(field)));
            let children = Query::select()
                .expr(Expr::val(1))
                .from(Alias::new("view_edges"))
                .and_where(Expr::col(Alias::new("view_id")).eq(node("view_id")))
                .and_where(Expr::col(Alias::new("parent_node_id")).eq(node("id")))
                .to_owned();
            query.expr_as(Expr::exists(children), Alias::new("has_view_children"));
        }
        for (pointer, path) in self.metadata_pointers() {
            // SQLite -> returns JSON text, preserving exact i64s, booleans and
            // explicit null versus an absent pointer. Bind paths with SeaQuery;
            // neither the complete metadata_json nor unlisted siblings are returned.
            query.expr_as(
                Expr::cust_with_values("\"metadata_json\" -> ?", [*path]),
                Alias::new(*pointer),
            );
        }
    }

    pub(super) fn columns(self) -> Vec<(&'static str, &'static str)> {
        self.fields
            .split_whitespace()
            .filter_map(|field| field.split_once(':'))
            .collect()
    }

    fn keys(self) -> Vec<&'static str> {
        self.keys.split_whitespace().collect()
    }

    pub fn key_values(self, key: &str) -> Result<Vec<weft_storage::sea_orm::Value>> {
        let values: Vec<Value> = serde_json::from_str(key).map_err(|_| Failure("source_key"))?;
        let keys = self.keys();
        if values.len() != keys.len() {
            return Err(Failure("source_key"));
        }
        let columns = self.columns();
        keys.iter()
            .zip(values)
            .map(|(component, value)| {
                let name = component.trim_start_matches('?');
                let kind = columns
                    .iter()
                    .find(|(column, _)| *column == name)
                    .ok_or(Failure("source_key"))?
                    .1;
                Ok(match kind {
                    "i" => value.as_i64().ok_or(Failure("source_key"))?.into(),
                    "t" => value.as_str().ok_or(Failure("source_key"))?.into(),
                    "b" => {
                        let hex = value.as_str().ok_or(Failure("source_key"))?;
                        if !hex.len().is_multiple_of(2)
                            || !hex.bytes().all(|b| b.is_ascii_hexdigit())
                        {
                            return Err(Failure("source_key"));
                        }
                        (0..hex.len())
                            .step_by(2)
                            .map(|index| {
                                u8::from_str_radix(&hex[index..index + 2], 16)
                                    .map_err(|_| Failure("source_key"))
                            })
                            .collect::<Result<Vec<_>>>()?
                            .into()
                    }
                    _ => return Err(Failure("source_key")),
                })
            })
            .collect()
    }

    fn key_expr(self, key: &str) -> Result<Expr> {
        let name = key.trim_start_matches('?');
        let expression = Expr::col(Alias::new(name));
        if key.starts_with('?') {
            let fallback = match self.columns().iter().find(|(column, _)| *column == name) {
                Some((_, "i")) => Expr::val(-1_i64),
                Some((_, "t")) => Expr::val(""),
                _ => return Err(Failure("source_key")),
            };
            Ok(Func::coalesce([expression, fallback]).into())
        } else {
            Ok(expression)
        }
    }

    pub(super) fn field_key(self, fields: &Map<String, Value>) -> Result<String> {
        let mut key = Vec::new();
        for component in self.keys() {
            let name = component.trim_start_matches('?');
            let value = fields.get(name).ok_or(Failure("source_key"))?;
            if value.is_null() {
                if !component.starts_with('?') {
                    return Err(Failure("source_key"));
                }
                let integer = self
                    .columns()
                    .iter()
                    .any(|(column, kind)| *column == name && *kind == "i");
                key.push(if integer { json!(-1) } else { json!("") });
            } else {
                key.push(value.clone());
            }
        }
        serde_json::to_string(&key).map_err(|_| Failure("encoding"))
    }

    fn decode(self, result: &QueryResult) -> Result<Row> {
        let mut fields = Map::new();
        for (name, kind) in self.columns() {
            let value = match kind {
                "i" => {
                    let value: Option<i64> = result
                        .try_get("", name)
                        .map_err(|_| Failure("source_value"))?;
                    json!(value)
                }
                "r" => {
                    let value: Option<f64> = result
                        .try_get("", name)
                        .map_err(|_| Failure("source_value"))?;
                    if value.is_some_and(|v| !v.is_finite()) {
                        return Err(Failure("source_value"));
                    }
                    json!(value)
                }
                "t" => {
                    let value: Option<String> = result
                        .try_get("", name)
                        .map_err(|_| Failure("source_value"))?;
                    if value
                        .as_ref()
                        .is_some_and(|v| v.len() > 16 * 1024 || v.contains('\0'))
                    {
                        return Err(Failure("source_capacity"));
                    }
                    json!(value)
                }
                "b" => {
                    let value: Option<Vec<u8>> = result
                        .try_get("", name)
                        .map_err(|_| Failure("source_value"))?;
                    json!(value.as_ref().map(|v| hex(v)))
                }
                _ => return Err(Failure("source_schema")),
            };
            fields.insert(name.into(), value);
        }
        if !self.metadata_pointers().is_empty() {
            let mut pointers = Map::new();
            for (pointer, _) in self.metadata_pointers() {
                let raw: Option<String> = result
                    .try_get("", pointer)
                    .map_err(|_| Failure("source_value"))?;
                if let Some(raw) = raw {
                    if raw.len() > 16 * 1024 {
                        return Err(Failure("source_capacity"));
                    }
                    let value: Value =
                        serde_json::from_str(&raw).map_err(|_| Failure("source_value"))?;
                    if value.is_array()
                        || value.is_object()
                        || value.as_str().is_some_and(|value| value.contains('\0'))
                    {
                        return Err(Failure("source_value"));
                    }
                    pointers.insert((*pointer).into(), value);
                }
            }
            fields.insert(METADATA_POINTERS_KEY.into(), Value::Object(pointers));
        }
        Ok(Row {
            table: self,
            key: self.field_key(&fields)?,
            fingerprint: digest(&fields)?,
            date_properties: Default::default(),
            has_view_children: self.name == "view_nodes"
                && result
                    .try_get("", "has_view_children")
                    .map_err(|_| Failure("source_value"))?,
            fields,
        })
    }
}

pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(output, "{byte:02x}");
    }
    output
}

pub fn reference_key(value: impl Into<Value>) -> Result<String> {
    serde_json::to_string(&[value.into()]).map_err(|_| Failure("encoding"))
}
