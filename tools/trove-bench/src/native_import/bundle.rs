//! Read-only reader for the normalized SQLite bundle in clustered shard-locality order.
use sea_orm::{
    ConnectionTrait, Database, DatabaseConnection, DbBackend, QueryResult, Statement, Value,
};
use std::{collections::BTreeMap, path::Path};
use trove_core::library::views::ProviderViewSpec;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Clone, Debug)]
pub struct AuthorRow {
    pub id: i64,
    pub source_provider: String,
    pub external_ns: String,
    pub external_val: String,
    pub title: String,
    pub aliases_json: Option<String>,
    pub source_url: Option<String>,
    pub ext_json: Option<String>,
}

#[derive(Clone, Debug)]
pub struct CollectionRow {
    pub id: i64,
    pub source_provider: String,
    pub external_ns: String,
    pub external_val: String,
    pub title: String,
    pub source_url: Option<String>,
    pub ext_json: Option<String>,
}

#[derive(Clone, Debug)]
pub struct TagRow {
    pub id: i64,
    pub source_provider: String,
    pub external_ns: String,
    pub external_val: String,
    pub title: String,
    pub translated_name: Option<String>,
    pub ext_json: Option<String>,
}

#[derive(Clone, Debug)]
pub struct WorkRow {
    pub id: i64,
    pub source_provider: String,
    #[allow(dead_code)]
    pub primary_author_key: Option<String>,
    pub external_ns: String,
    pub external_val: String,
    pub title: String,
    pub summary: Option<String>,
    pub published_ms: Option<i64>,
    pub published_local: Option<String>,
    pub published_granularity: Option<String>,
    pub source_url: Option<String>,
    pub source_host: Option<String>,
    pub ext_json: Option<String>,
}

#[derive(Clone, Debug)]
pub struct WorkBodyRow {
    pub work_id: i64,
    pub body_text: String,
    pub content_kind: String,
}

#[derive(Clone, Debug)]
pub struct ArtifactRow {
    pub id: i64,
    pub work_id: Option<i64>,
    pub source_provider: String,
    pub import_day: Option<String>,
    pub external_ns: String,
    pub external_val: String,
    pub title: String,
    pub original_name: Option<String>,
    pub media_kind: String,
    pub media_mime: Option<String>,
    pub media_role: String,
    pub page_ordinal: Option<i64>,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub duration_ms: Option<i64>,
    pub first_import_ms: Option<i64>,
    pub latest_import_ms: Option<i64>,
    pub source_url: Option<String>,
    pub source_host: Option<String>,
    pub rating100: Option<i64>,
    pub collection_name: Option<String>,
    pub ext_json: Option<String>,
}

#[derive(Clone, Debug)]
pub struct FileRow {
    pub id: i64,
    pub artifact_id: i64,
    pub variant_key: String,
    pub is_preferred: bool,
    pub media_role: String,
    pub media_mime: Option<String>,
    pub original_name: Option<String>,
    pub size_bytes: i64,
    pub blake3_hex: String,
    pub sha256_hex: Option<String>,
    pub source_hashes_json: Option<String>,
    pub width: Option<i64>,
    pub height: Option<i64>,
    pub duration_ms: Option<i64>,
    pub ext_json: Option<String>,
}

#[derive(Clone, Debug)]
pub struct SourceLocationRow {
    pub id: i64,
    pub artifact_id: i64,
    pub source_provider: String,
    pub root_id: String,
    #[allow(dead_code)]
    pub parent_dir: String,
    pub rel_path: String,
    pub external_ns: String,
    pub external_val: String,
}

#[derive(Clone, Debug)]
pub struct EdgeRow {
    pub id: i64,
    pub relation: String,
    pub from_table: String,
    pub from_id: i64,
    pub to_table: String,
    pub to_id: i64,
    pub role: Option<String>,
    pub props_json: Option<String>,
}

#[derive(Clone, Debug)]
#[allow(dead_code)]
pub struct IngestLedgerRow {
    pub id: i64,
    pub provider_id: String,
    pub account_scope: String,
    pub target_key: String,
    pub version_pin: Option<String>,
    pub blake3_hex: String,
    pub size_bytes: i64,
    pub external_ns: Option<String>,
    pub external_val: Option<String>,
}

pub struct Bundle {
    db: DatabaseConnection,
}

fn sqlite_ro_url(path: &Path) -> Result<String, BoxError> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let url = url::Url::from_file_path(&abs)
        .map_err(|()| format!("invalid bundle path: {}", abs.display()))?;
    Ok(format!("sqlite://{}?mode=ro", url.path()))
}

fn req_i64(row: &QueryResult, col: &str) -> Result<i64, BoxError> {
    Ok(row.try_get("", col)?)
}

fn opt_i64(row: &QueryResult, col: &str) -> Result<Option<i64>, BoxError> {
    Ok(row.try_get("", col)?)
}

fn req_str(row: &QueryResult, col: &str) -> Result<String, BoxError> {
    Ok(row.try_get("", col)?)
}

fn opt_str(row: &QueryResult, col: &str) -> Result<Option<String>, BoxError> {
    Ok(row.try_get("", col)?)
}

impl Bundle {
    pub async fn open(path: &Path) -> Result<Self, BoxError> {
        let url = sqlite_ro_url(path)?;
        let db = Database::connect(url).await?;
        Ok(Self { db })
    }

    pub async fn close(self) -> Result<(), BoxError> {
        self.db.close().await?;
        Ok(())
    }

    async fn query_rows(
        &self,
        sql: &str,
        values: Vec<Value>,
    ) -> Result<Vec<QueryResult>, BoxError> {
        let stmt = Statement::from_sql_and_values(DbBackend::Sqlite, sql, values);
        Ok(self.db.query_all_raw(stmt).await?)
    }

    async fn has_table(&self, name: &str) -> Result<bool, BoxError> {
        let rows = self
            .query_rows(
                "SELECT 1 AS present FROM sqlite_master WHERE type = 'table' AND name = ?",
                vec![Value::from(name)],
            )
            .await?;
        Ok(!rows.is_empty())
    }

    pub async fn provider_specs(&self) -> Result<Vec<ProviderViewSpec>, BoxError> {
        if !self.has_table("provider_specs").await? {
            return Ok(Vec::new());
        }
        let rows = self
            .query_rows(
                "SELECT provider_id, spec_json FROM provider_specs ORDER BY provider_id ASC",
                Vec::new(),
            )
            .await?;
        let mut specs = Vec::with_capacity(rows.len());
        for row in rows {
            let provider_id = req_str(&row, "provider_id")?;
            let spec_json = req_str(&row, "spec_json")?;
            let spec: ProviderViewSpec = serde_json::from_str(&spec_json).map_err(|err| {
                format!("invalid provider_specs.spec_json for provider_id={provider_id}: {err}")
            })?;
            spec.validate().map_err(|err| {
                format!("invalid ProviderViewSpec for provider_id={provider_id}: {err}")
            })?;
            specs.push(spec);
        }
        Ok(specs)
    }

    pub async fn authors(&self) -> Result<Vec<AuthorRow>, BoxError> {
        let rows = self
            .query_rows(
                "SELECT id, source_provider, external_ns, external_val, title, aliases_json, source_url, ext_json \
                 FROM authors \
                 ORDER BY source_provider ASC, external_val ASC, id ASC",
                Vec::new(),
            )
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(AuthorRow {
                id: req_i64(&row, "id")?,
                source_provider: req_str(&row, "source_provider")?,
                external_ns: req_str(&row, "external_ns")?,
                external_val: req_str(&row, "external_val")?,
                title: req_str(&row, "title")?,
                aliases_json: opt_str(&row, "aliases_json")?,
                source_url: opt_str(&row, "source_url")?,
                ext_json: opt_str(&row, "ext_json")?,
            });
        }
        Ok(out)
    }

    pub async fn collections(&self) -> Result<Vec<CollectionRow>, BoxError> {
        let rows = self
            .query_rows(
                "SELECT id, source_provider, external_ns, external_val, title, source_url, ext_json \
                 FROM collections \
                 ORDER BY source_provider ASC, external_val ASC, id ASC",
                Vec::new(),
            )
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(CollectionRow {
                id: req_i64(&row, "id")?,
                source_provider: req_str(&row, "source_provider")?,
                external_ns: req_str(&row, "external_ns")?,
                external_val: req_str(&row, "external_val")?,
                title: req_str(&row, "title")?,
                source_url: opt_str(&row, "source_url")?,
                ext_json: opt_str(&row, "ext_json")?,
            });
        }
        Ok(out)
    }

    pub async fn tags(&self) -> Result<Vec<TagRow>, BoxError> {
        let rows = self
            .query_rows(
                "SELECT id, source_provider, external_ns, external_val, title, translated_name, ext_json \
                 FROM tags \
                 ORDER BY source_provider ASC, external_val ASC, id ASC",
                Vec::new(),
            )
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(TagRow {
                id: req_i64(&row, "id")?,
                source_provider: req_str(&row, "source_provider")?,
                external_ns: req_str(&row, "external_ns")?,
                external_val: req_str(&row, "external_val")?,
                title: req_str(&row, "title")?,
                translated_name: opt_str(&row, "translated_name")?,
                ext_json: opt_str(&row, "ext_json")?,
            });
        }
        Ok(out)
    }

    pub async fn works(&self) -> Result<Vec<WorkRow>, BoxError> {
        let rows = self
            .query_rows(
                "SELECT id, source_provider, primary_author_key, external_ns, external_val, title, \
                        summary, published_ms, published_local, published_granularity, source_url, \
                        source_host, ext_json \
                 FROM works \
                 ORDER BY source_provider ASC, COALESCE(primary_author_key, '') ASC, external_val ASC, id ASC",
                Vec::new(),
            )
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(WorkRow {
                id: req_i64(&row, "id")?,
                source_provider: req_str(&row, "source_provider")?,
                primary_author_key: opt_str(&row, "primary_author_key")?,
                external_ns: req_str(&row, "external_ns")?,
                external_val: req_str(&row, "external_val")?,
                title: req_str(&row, "title")?,
                summary: opt_str(&row, "summary")?,
                published_ms: opt_i64(&row, "published_ms")?,
                published_local: opt_str(&row, "published_local")?,
                published_granularity: opt_str(&row, "published_granularity")?,
                source_url: opt_str(&row, "source_url")?,
                source_host: opt_str(&row, "source_host")?,
                ext_json: opt_str(&row, "ext_json")?,
            });
        }
        Ok(out)
    }

    pub async fn work_bodies(&self) -> Result<Vec<WorkBodyRow>, BoxError> {
        let rows = self
            .query_rows(
                "SELECT work_id, body_text, content_kind \
                 FROM work_bodies \
                 ORDER BY work_id ASC",
                Vec::new(),
            )
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(WorkBodyRow {
                work_id: req_i64(&row, "work_id")?,
                body_text: req_str(&row, "body_text")?,
                content_kind: req_str(&row, "content_kind")?,
            });
        }
        Ok(out)
    }

    pub async fn work_max_ratings(&self) -> Result<BTreeMap<i64, i64>, BoxError> {
        let rows = self
            .query_rows(
                "SELECT work_id, MAX(rating100) AS max_rating \
                 FROM artifacts \
                 WHERE work_id IS NOT NULL AND rating100 IS NOT NULL \
                 GROUP BY work_id",
                Vec::new(),
            )
            .await?;
        let mut out = BTreeMap::new();
        for row in rows {
            out.insert(req_i64(&row, "work_id")?, req_i64(&row, "max_rating")?);
        }
        Ok(out)
    }

    pub async fn primary_location_by_artifact(&self) -> Result<BTreeMap<i64, String>, BoxError> {
        let rows = self
            .query_rows(
                "SELECT artifact_id, rel_path \
                 FROM source_locations \
                 ORDER BY artifact_id ASC, id ASC",
                Vec::new(),
            )
            .await?;
        let mut out = BTreeMap::new();
        for row in rows {
            let artifact_id = req_i64(&row, "artifact_id")?;
            let rel_path = req_str(&row, "rel_path")?;
            out.entry(artifact_id).or_insert(rel_path);
        }
        Ok(out)
    }

    pub async fn artifacts(&self) -> Result<Vec<ArtifactRow>, BoxError> {
        let rows = self
            .query_rows(
                "SELECT id, work_id, source_provider, import_day, external_ns, external_val, title, \
                        original_name, media_kind, media_mime, media_role, page_ordinal, width, height, \
                        duration_ms, first_import_ms, latest_import_ms, source_url, source_host, \
                        rating100, collection_name, ext_json \
                 FROM artifacts \
                 ORDER BY source_provider ASC, COALESCE(import_day, '') ASC, external_val ASC, id ASC",
                Vec::new(),
            )
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(ArtifactRow {
                id: req_i64(&row, "id")?,
                work_id: opt_i64(&row, "work_id")?,
                source_provider: req_str(&row, "source_provider")?,
                import_day: opt_str(&row, "import_day")?,
                external_ns: req_str(&row, "external_ns")?,
                external_val: req_str(&row, "external_val")?,
                title: req_str(&row, "title")?,
                original_name: opt_str(&row, "original_name")?,
                media_kind: req_str(&row, "media_kind")?,
                media_mime: opt_str(&row, "media_mime")?,
                media_role: req_str(&row, "media_role")?,
                page_ordinal: opt_i64(&row, "page_ordinal")?,
                width: opt_i64(&row, "width")?,
                height: opt_i64(&row, "height")?,
                duration_ms: opt_i64(&row, "duration_ms")?,
                first_import_ms: opt_i64(&row, "first_import_ms")?,
                latest_import_ms: opt_i64(&row, "latest_import_ms")?,
                source_url: opt_str(&row, "source_url")?,
                source_host: opt_str(&row, "source_host")?,
                rating100: opt_i64(&row, "rating100")?,
                collection_name: opt_str(&row, "collection_name")?,
                ext_json: opt_str(&row, "ext_json")?,
            });
        }
        Ok(out)
    }

    pub async fn files(&self) -> Result<Vec<FileRow>, BoxError> {
        let rows = self
            .query_rows(
                "SELECT id, artifact_id, variant_key, is_preferred, media_role, media_mime, \
                        original_name, size_bytes, blake3_hex, sha256_hex, source_hashes_json, \
                        width, height, duration_ms, ext_json \
                 FROM files \
                 ORDER BY artifact_id ASC, variant_key ASC, id ASC",
                Vec::new(),
            )
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(FileRow {
                id: req_i64(&row, "id")?,
                artifact_id: req_i64(&row, "artifact_id")?,
                variant_key: req_str(&row, "variant_key")?,
                is_preferred: req_i64(&row, "is_preferred")? != 0,
                media_role: req_str(&row, "media_role")?,
                media_mime: opt_str(&row, "media_mime")?,
                original_name: opt_str(&row, "original_name")?,
                size_bytes: req_i64(&row, "size_bytes")?,
                blake3_hex: req_str(&row, "blake3_hex")?,
                sha256_hex: opt_str(&row, "sha256_hex")?,
                source_hashes_json: opt_str(&row, "source_hashes_json")?,
                width: opt_i64(&row, "width")?,
                height: opt_i64(&row, "height")?,
                duration_ms: opt_i64(&row, "duration_ms")?,
                ext_json: opt_str(&row, "ext_json")?,
            });
        }
        Ok(out)
    }

    pub async fn source_locations(&self) -> Result<Vec<SourceLocationRow>, BoxError> {
        let rows = self
            .query_rows(
                "SELECT id, artifact_id, source_provider, root_id, parent_dir, rel_path, \
                        external_ns, external_val \
                 FROM source_locations \
                 ORDER BY source_provider ASC, root_id ASC, parent_dir ASC, rel_path ASC, id ASC",
                Vec::new(),
            )
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(SourceLocationRow {
                id: req_i64(&row, "id")?,
                artifact_id: req_i64(&row, "artifact_id")?,
                source_provider: req_str(&row, "source_provider")?,
                root_id: req_str(&row, "root_id")?,
                parent_dir: req_str(&row, "parent_dir")?,
                rel_path: req_str(&row, "rel_path")?,
                external_ns: req_str(&row, "external_ns")?,
                external_val: req_str(&row, "external_val")?,
            });
        }
        Ok(out)
    }

    pub async fn edges(&self) -> Result<Vec<EdgeRow>, BoxError> {
        let rows = self
            .query_rows(
                "SELECT id, relation, from_table, from_id, to_table, to_id, role, props_json \
                 FROM edges \
                 ORDER BY from_table ASC, from_id ASC, relation ASC, to_table ASC, to_id ASC, id ASC",
                Vec::new(),
            )
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(EdgeRow {
                id: req_i64(&row, "id")?,
                relation: req_str(&row, "relation")?,
                from_table: req_str(&row, "from_table")?,
                from_id: req_i64(&row, "from_id")?,
                to_table: req_str(&row, "to_table")?,
                to_id: req_i64(&row, "to_id")?,
                role: opt_str(&row, "role")?,
                props_json: opt_str(&row, "props_json")?,
            });
        }
        Ok(out)
    }

    pub async fn ingest_ledger(&self) -> Result<Vec<IngestLedgerRow>, BoxError> {
        if !self.has_table("ingest_ledger").await? {
            return Ok(Vec::new());
        }
        let rows = self
            .query_rows(
                "SELECT id, provider_id, account_scope, target_key, version_pin, \
                        blake3_hex, size_bytes, external_ns, external_val \
                 FROM ingest_ledger \
                 ORDER BY id ASC",
                Vec::new(),
            )
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(IngestLedgerRow {
                id: req_i64(&row, "id")?,
                provider_id: req_str(&row, "provider_id")?,
                account_scope: req_str(&row, "account_scope")?,
                target_key: req_str(&row, "target_key")?,
                version_pin: opt_str(&row, "version_pin")?,
                blake3_hex: req_str(&row, "blake3_hex")?,
                size_bytes: req_i64(&row, "size_bytes")?,
                external_ns: opt_str(&row, "external_ns")?,
                external_val: opt_str(&row, "external_val")?,
            });
        }
        Ok(out)
    }
}
