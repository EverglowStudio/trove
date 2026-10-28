//! Read-only, single-snapshot access to an explicit content-metadata allowlist.
use super::{Failure, Result, digest, frozen::Frozen};
use serde::Serialize;
use serde_json::{Map, Value, json};
use std::{collections::BTreeMap, path::Path};
use weft_storage::sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DatabaseTransaction, DbBackend,
    QueryResult, TransactionTrait,
    sea_query::{Alias, Asterisk, Condition, Expr, ExprTrait, Func, Order, Query},
};

#[derive(Clone, Copy)]
pub struct Table {
    pub name: &'static str,
    fields: &'static str,
    keys: &'static str,
}

// No arbitrary provider JSON, locators, body, credentials or management tables.
// Nullable unique-index components use the source schema's exact COALESCE values.
pub const TABLES: &[Table] = &[
    Table {
        name: "persons",
        fields: "id:i preferred_name:t created_at:t updated_at:t",
        keys: "id",
    },
    Table {
        name: "actor_accounts",
        fields: "id:i provider_id:t account_kind:t account_key:t identity_state:t merged_into_actor_account_id:i provider_account_id:t username:t display_name:t created_at:t updated_at:t",
        keys: "id",
    },
    Table {
        name: "resources",
        fields: "id:i provider_id:t kind:t stable_key:t title:t published_at:t remote_created_at:t remote_updated_at:t created_at:t updated_at:t",
        keys: "id",
    },
    Table {
        name: "tag_concepts",
        fields: "id:i kind:t slug:t label:t",
        keys: "id",
    },
    Table {
        name: "provider_tags",
        fields: "id:i provider_id:t namespace:t raw_name:t normalized_name:t display_name:t language:t translated_name:t provider_tag_id:t",
        keys: "id",
    },
    Table {
        name: "tag_aliases",
        fields: "concept_id:i alias:t language:t provider_id:t namespace:t source:t confidence:r",
        keys: "concept_id alias ?provider_id ?namespace",
    },
    Table {
        name: "blobs",
        fields: "hash:b size_bytes:i created_at:t",
        keys: "hash",
    },
    Table {
        name: "artifacts",
        fields: "id:i resource_id:i kind:t asset_key:t ordinal:i original_filename:t mime_type:t size_bytes:i width:i height:i duration_ms:i review_state:t created_at:t updated_at:t",
        keys: "id",
    },
    Table {
        name: "artifact_variants",
        fields: "id:i artifact_id:i variant_key:t quality:t provider_file_id:t mime_type:t size_bytes:i width:i height:i duration_ms:i",
        keys: "id",
    },
    Table {
        name: "views",
        fields: "id:i name:t kind:t created_at:t updated_at:t",
        keys: "id",
    },
    Table {
        name: "view_nodes",
        fields: "id:i view_id:i node_kind:t target_type:t target_id:i default_name:t",
        keys: "id",
    },
    Table {
        name: "artifact_sources",
        fields: "id:i artifact_id:i source_view_id:i source_view:t rel_path:t rel_path_hash:b owner_kind:t owner_key:t cardinality:t created_at:t updated_at:t",
        keys: "id",
    },
    Table {
        name: "artifact_blobs",
        fields: "id:i artifact_id:i variant_id:i blob_hash:b role:t imported_at:t verified_state:t",
        keys: "id",
    },
    Table {
        name: "artifact_links",
        fields: "left_artifact_id:i right_artifact_id:i relation:t confidence:r source:t",
        keys: "left_artifact_id right_artifact_id relation",
    },
    Table {
        name: "resource_edges",
        fields: "parent_resource_id:i child_resource_id:i edge_kind:t position:i",
        keys: "parent_resource_id child_resource_id edge_kind",
    },
    Table {
        name: "person_actor_links",
        fields: "person_id:i actor_account_id:i relation:t confidence:r source:t",
        keys: "person_id actor_account_id relation",
    },
    Table {
        name: "resource_actor_roles",
        fields: "resource_id:i actor_account_id:i role:t confidence:r source:t provider_tag_id:i",
        keys: "resource_id actor_account_id role",
    },
    Table {
        name: "provider_tag_mappings",
        fields: "provider_tag_id:i concept_id:i scope_concept_id:i status:t confidence:r source:t",
        keys: "provider_tag_id ?concept_id ?scope_concept_id",
    },
    Table {
        name: "tag_edges",
        fields: "parent_concept_id:i child_concept_id:i relation:t",
        keys: "parent_concept_id child_concept_id relation",
    },
    Table {
        name: "taggings",
        fields: "id:i target_type:t target_id:i concept_id:i scope_concept_id:i provider_tag_id:i confidence:r source:t observed_at:t",
        keys: "id",
    },
    Table {
        name: "view_edges",
        fields: "id:i view_id:i parent_node_id:i child_node_id:i name:t edge_kind:t sort_order:i",
        keys: "id",
    },
    Table {
        name: "view_edge_sources",
        fields: "edge_id:i source_id:i",
        keys: "edge_id source_id",
    },
    Table {
        name: "view_paths",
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
}

impl Row {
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
                .pragma("query_only", if read_only { "ON" } else { "OFF" });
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
        let columns = table.columns();
        let keys = table.keys();
        let mut query = Query::select();
        query
            .from(Alias::new(table.name))
            .columns(columns.iter().map(|(name, _)| Alias::new(*name)))
            .limit(u64::from(limit));
        for key in &keys {
            query.order_by_expr(table.key_expr(key)?, Order::Asc);
        }
        if let Some(after) = after {
            let cursor = table.key_values(after)?;
            let mut any = Condition::any();
            for index in 0..keys.len() {
                let mut all = Condition::all();
                for prefix in 0..index {
                    all = all.add(table.key_expr(&keys[prefix])?.eq(cursor[prefix].clone()));
                }
                any = any.add(all.add(table.key_expr(&keys[index])?.gt(cursor[index].clone())));
            }
            query.cond_where(any);
        }
        self.tx()?
            .query_all(&query)
            .await
            .map_err(|_| Failure("source_page"))?
            .iter()
            .map(|row| table.decode(row))
            .collect()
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
        let query = Query::select()
            .from(Alias::new(table.name))
            .columns(table.columns().iter().map(|(name, _)| Alias::new(*name)))
            .and_where(Expr::col(Alias::new("id")).is_in(ids.iter().copied()))
            .to_owned();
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

    pub async fn by_id(&self, table_name: &str, id: i64) -> Result<Row> {
        let table = *TABLES
            .iter()
            .find(|table| table.name == table_name)
            .ok_or(Failure("source_schema"))?;
        let query = Query::select()
            .from(Alias::new(table.name))
            .columns(table.columns().iter().map(|(name, _)| Alias::new(*name)))
            .and_where(Expr::col(Alias::new("id")).eq(id))
            .to_owned();
        let row = self
            .tx()?
            .query_one(&query)
            .await
            .map_err(|_| Failure("source_reference"))?
            .ok_or(Failure("source_reference"))?;
        table.decode(&row)
    }

    /// Resolve a persisted source identity without walking the current page range.
    /// None also detects deleted rows during pending-command recovery.
    pub async fn by_key(&self, table_name: &str, key: &str) -> Result<Option<Row>> {
        let table = *TABLES
            .iter()
            .find(|table| table.name == table_name)
            .ok_or(Failure("source_schema"))?;
        let mut query = Query::select();
        query
            .from(Alias::new(table.name))
            .columns(table.columns().iter().map(|(name, _)| Alias::new(*name)))
            .limit(2);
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
        rows.first().map(|row| table.decode(row)).transpose()
    }
}

impl Table {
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
        Ok(Row {
            table: self,
            key: self.field_key(&fields)?,
            fingerprint: digest(&fields)?,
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
