//! Read-only reader for the normalized SQLite bundle in clustered shard-locality order.
use sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseConnection, QueryResult,
    sea_query::{Alias, Expr, ExprTrait, Func, Order, Query},
};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, Metadata},
    io::Read,
    path::{Path, PathBuf},
    time::SystemTime,
};
use trove_core::library::views::ProviderViewSpec;

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Clone, Debug)]
pub struct AuthorRow {
    pub id: i64,
    pub source_provider: String,
    pub account_scope: Option<String>,
    pub external_ns: String,
    pub external_val: String,
    pub canonical_external_val: Option<String>,
    pub title: String,
    pub aliases_json: Option<String>,
    pub source_url: Option<String>,
    pub ext_json: Option<String>,
}

#[derive(Clone, Debug)]
pub struct CollectionRow {
    pub id: i64,
    pub source_provider: String,
    pub account_scope: Option<String>,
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
    pub account_scope: Option<String>,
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
    pub account_scope: Option<String>,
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
    pub account_scope: Option<String>,
    pub member_class: Option<String>,
    pub single_file_target: Option<String>,
    pub local_member_uuid: Option<String>,
    pub local_target_metadata_json: Option<String>,
    pub promotion_evidence_json: Option<String>,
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
    pub account_scope: Option<String>,
    pub root_id: String,
    #[allow(dead_code)]
    pub parent_dir: String,
    pub rel_path: String,
    pub external_ns: String,
    #[allow(dead_code)]
    pub external_val: String,
    pub is_current_occupant: Option<bool>,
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
pub struct IngestLedgerRow {
    #[allow(dead_code)]
    pub id: i64,
    pub provider_id: String,
    pub account_scope: String,
    pub target_key: String,
    pub version_pin: Option<String>,
    pub blake3_hex: String,
    pub size_bytes: i64,
    pub external_ns: Option<String>,
    pub external_val: Option<String>,
    pub source_id: Option<String>,
    pub subscription_id: Option<String>,
    pub canonical_id: Option<String>,
    pub file_id: Option<i64>,
    pub artifact_id: Option<i64>,
    pub variant_key: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FileStamp {
    len: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
}

impl FileStamp {
    fn of(meta: &Metadata) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Self {
                len: meta.len(),
                modified: meta.modified().ok(),
                dev: meta.dev(),
                ino: meta.ino(),
            }
        }
        #[cfg(not(unix))]
        {
            Self {
                len: meta.len(),
                modified: meta.modified().ok(),
            }
        }
    }
}

pub struct Bundle {
    db: DatabaseConnection,
    path: PathBuf,
    anchor: File,
    stamp: FileStamp,
    sha256: String,
}

fn ensure_bundle_sealed(path: &Path) -> Result<(), BoxError> {
    let base = path.as_os_str();
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sidecar = base.to_os_string();
        sidecar.push(suffix);
        match fs::symlink_metadata(Path::new(&sidecar)) {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Ok(_) => {
                return Err(format!(
                    "unsealed bundle: SQLite sidecar '{suffix}' is present; checkpoint and close the bundle before importing"
                )
                .into());
            }
            Err(err) => {
                return Err(format!(
                    "failed to inspect SQLite sidecar '{suffix}' for bundle: {err}"
                )
                .into());
            }
        }
    }
    Ok(())
}

fn regular_metadata(path: &Path) -> Result<Metadata, BoxError> {
    let meta = fs::metadata(path)?;
    if !meta.is_file() {
        return Err(format!("bundle path is not a regular file: {}", path.display()).into());
    }
    Ok(meta)
}

fn hash_sealed_bundle(path: &Path) -> Result<(File, FileStamp, String), BoxError> {
    ensure_bundle_sealed(path)?;
    let stamp = FileStamp::of(&regular_metadata(path)?);
    let mut anchor = File::open(path)?;
    if FileStamp::of(&anchor.metadata()?) != stamp {
        return Err("bundle file changed while opening".into());
    }
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = anchor.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    if FileStamp::of(&regular_metadata(path)?) != stamp {
        return Err("bundle file changed while hashing".into());
    }
    ensure_bundle_sealed(path)?;
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    Ok((anchor, stamp, hex))
}

fn sqlite_immutable_options(abs: &Path) -> Result<ConnectOptions, BoxError> {
    let mut url = url::Url::from_file_path(abs)
        .map_err(|()| format!("invalid bundle path: {}", abs.display()))?;
    url.set_query(Some("mode=ro&immutable=1"));
    let mut options = ConnectOptions::new(format!("sqlite:{}", &url.as_str()[5..]));
    options
        .max_connections(1)
        .min_connections(1)
        .sqlx_logging(false)
        .record_stmt_in_spans(false)
        .map_sqlx_sqlite_opts(|opts| {
            opts.read_only(true)
                .create_if_missing(false)
                .immutable(true)
                .pragma("query_only", "ON")
        });
    Ok(options)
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

fn opt_col_str(
    row: &QueryResult,
    present_cols: &BTreeSet<String>,
    col: &str,
) -> Result<Option<String>, BoxError> {
    if present_cols.contains(col) {
        opt_str(row, col)
    } else {
        Ok(None)
    }
}

fn opt_col_i64(
    row: &QueryResult,
    present_cols: &BTreeSet<String>,
    col: &str,
) -> Result<Option<i64>, BoxError> {
    if present_cols.contains(col) {
        opt_i64(row, col)
    } else {
        Ok(None)
    }
}

fn opt_col_bool(
    row: &QueryResult,
    present_cols: &BTreeSet<String>,
    col: &str,
) -> Result<Option<bool>, BoxError> {
    if present_cols.contains(col) {
        Ok(opt_i64(row, col)?.map(|v| v != 0))
    } else {
        Ok(None)
    }
}

impl Bundle {
    /// Validate that the SQLite bundle is sealed (no `-wal`/`-shm`/`-journal` sidecars),
    /// stream-hash the exact file descriptor, and open it strictly `mode=ro&immutable=1`
    /// so SQLite reads the exact hashed bytes with zero WAL divergence.
    pub async fn open(path: &Path) -> Result<Self, BoxError> {
        let abs = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()?.join(path)
        };
        let hash_path = abs.clone();
        let (anchor, stamp, sha256) =
            tokio::task::spawn_blocking(move || hash_sealed_bundle(&hash_path))
                .await
                .map_err(|err| format!("bundle sha256 join error: {err}"))??;
        let options = sqlite_immutable_options(&abs)?;
        let db = Database::connect(options).await?;
        let bundle = Self {
            db,
            path: abs,
            anchor,
            stamp,
            sha256,
        };
        bundle.verify_unchanged()?;
        Ok(bundle)
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }

    pub fn verify_unchanged(&self) -> Result<(), BoxError> {
        ensure_bundle_sealed(&self.path)?;
        if FileStamp::of(&regular_metadata(&self.path)?) != self.stamp
            || FileStamp::of(&self.anchor.metadata()?) != self.stamp
        {
            return Err("bundle file changed while import was in progress".into());
        }
        Ok(())
    }

    pub async fn close(self) -> Result<(), BoxError> {
        self.verify_unchanged()?;
        self.db.close().await?;
        Ok(())
    }

    async fn has_table(&self, name: &str) -> Result<bool, BoxError> {
        let query = Query::select()
            .expr_as(Expr::val(1_i64), Alias::new("present"))
            .from(Alias::new("sqlite_master"))
            .and_where(Expr::col(Alias::new("type")).eq("table"))
            .and_where(Expr::col(Alias::new("name")).eq(name))
            .to_owned();
        let rows = self.db.query_all(&query).await?;
        Ok(!rows.is_empty())
    }

    async fn table_columns(&self, table: &str) -> Result<BTreeSet<String>, BoxError> {
        let query = Query::select()
            .column(Alias::new("name"))
            .from_function(
                Func::cust(Alias::new("pragma_table_info")).arg(table),
                Alias::new("ti"),
            )
            .to_owned();
        let rows = self.db.query_all(&query).await?;
        let mut cols = BTreeSet::new();
        for row in rows {
            cols.insert(req_str(&row, "name")?);
        }
        Ok(cols)
    }

    pub async fn provider_specs(&self) -> Result<Vec<ProviderViewSpec>, BoxError> {
        if !self.has_table("provider_specs").await? {
            return Ok(Vec::new());
        }
        let query = Query::select()
            .columns([Alias::new("provider_id"), Alias::new("spec_json")])
            .from(Alias::new("provider_specs"))
            .order_by(Alias::new("provider_id"), Order::Asc)
            .to_owned();
        let rows = self.db.query_all(&query).await?;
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
        let cols = self.table_columns("authors").await?;
        let mut query = Query::select();
        query
            .columns([
                Alias::new("id"),
                Alias::new("source_provider"),
                Alias::new("external_ns"),
                Alias::new("external_val"),
                Alias::new("title"),
                Alias::new("aliases_json"),
                Alias::new("source_url"),
                Alias::new("ext_json"),
            ])
            .from(Alias::new("authors"))
            .order_by(Alias::new("source_provider"), Order::Asc)
            .order_by(Alias::new("external_val"), Order::Asc)
            .order_by(Alias::new("id"), Order::Asc);
        for optional_col in ["account_scope", "canonical_external_val"] {
            if cols.contains(optional_col) {
                query.column(Alias::new(optional_col));
            }
        }
        let rows = self.db.query_all(&query).await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(AuthorRow {
                id: req_i64(&row, "id")?,
                source_provider: req_str(&row, "source_provider")?,
                account_scope: opt_col_str(&row, &cols, "account_scope")?,
                external_ns: req_str(&row, "external_ns")?,
                external_val: req_str(&row, "external_val")?,
                canonical_external_val: opt_col_str(&row, &cols, "canonical_external_val")?,
                title: req_str(&row, "title")?,
                aliases_json: opt_str(&row, "aliases_json")?,
                source_url: opt_str(&row, "source_url")?,
                ext_json: opt_str(&row, "ext_json")?,
            });
        }
        Ok(out)
    }

    pub async fn collections(&self) -> Result<Vec<CollectionRow>, BoxError> {
        let cols = self.table_columns("collections").await?;
        let mut query = Query::select();
        query
            .columns([
                Alias::new("id"),
                Alias::new("source_provider"),
                Alias::new("external_ns"),
                Alias::new("external_val"),
                Alias::new("title"),
                Alias::new("source_url"),
                Alias::new("ext_json"),
            ])
            .from(Alias::new("collections"))
            .order_by(Alias::new("source_provider"), Order::Asc)
            .order_by(Alias::new("external_val"), Order::Asc)
            .order_by(Alias::new("id"), Order::Asc);
        if cols.contains("account_scope") {
            query.column(Alias::new("account_scope"));
        }
        let rows = self.db.query_all(&query).await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(CollectionRow {
                id: req_i64(&row, "id")?,
                source_provider: req_str(&row, "source_provider")?,
                account_scope: opt_col_str(&row, &cols, "account_scope")?,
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
        let cols = self.table_columns("tags").await?;
        let mut query = Query::select();
        query
            .columns([
                Alias::new("id"),
                Alias::new("source_provider"),
                Alias::new("external_ns"),
                Alias::new("external_val"),
                Alias::new("title"),
                Alias::new("translated_name"),
                Alias::new("ext_json"),
            ])
            .from(Alias::new("tags"))
            .order_by(Alias::new("source_provider"), Order::Asc)
            .order_by(Alias::new("external_val"), Order::Asc)
            .order_by(Alias::new("id"), Order::Asc);
        if cols.contains("account_scope") {
            query.column(Alias::new("account_scope"));
        }
        let rows = self.db.query_all(&query).await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(TagRow {
                id: req_i64(&row, "id")?,
                source_provider: req_str(&row, "source_provider")?,
                account_scope: opt_col_str(&row, &cols, "account_scope")?,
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
        let cols = self.table_columns("works").await?;
        let mut query = Query::select();
        query
            .columns([
                Alias::new("id"),
                Alias::new("source_provider"),
                Alias::new("primary_author_key"),
                Alias::new("external_ns"),
                Alias::new("external_val"),
                Alias::new("title"),
                Alias::new("summary"),
                Alias::new("published_ms"),
                Alias::new("published_local"),
                Alias::new("published_granularity"),
                Alias::new("source_url"),
                Alias::new("source_host"),
                Alias::new("ext_json"),
            ])
            .from(Alias::new("works"))
            .order_by(Alias::new("source_provider"), Order::Asc)
            .order_by_expr(
                Func::coalesce([Expr::col(Alias::new("primary_author_key")), Expr::val("")]).into(),
                Order::Asc,
            )
            .order_by(Alias::new("external_val"), Order::Asc)
            .order_by(Alias::new("id"), Order::Asc);
        if cols.contains("account_scope") {
            query.column(Alias::new("account_scope"));
        }
        let rows = self.db.query_all(&query).await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(WorkRow {
                id: req_i64(&row, "id")?,
                source_provider: req_str(&row, "source_provider")?,
                account_scope: opt_col_str(&row, &cols, "account_scope")?,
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
        let query = Query::select()
            .columns([
                Alias::new("work_id"),
                Alias::new("body_text"),
                Alias::new("content_kind"),
            ])
            .from(Alias::new("work_bodies"))
            .order_by(Alias::new("work_id"), Order::Asc)
            .to_owned();
        let rows = self.db.query_all(&query).await?;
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
        let query = Query::select()
            .column(Alias::new("work_id"))
            .expr_as(
                Expr::col(Alias::new("rating100")).max(),
                Alias::new("max_rating"),
            )
            .from(Alias::new("artifacts"))
            .and_where(Expr::col(Alias::new("work_id")).is_not_null())
            .and_where(Expr::col(Alias::new("rating100")).is_not_null())
            .group_by_col(Alias::new("work_id"))
            .to_owned();
        let rows = self.db.query_all(&query).await?;
        let mut out = BTreeMap::new();
        for row in rows {
            out.insert(req_i64(&row, "work_id")?, req_i64(&row, "max_rating")?);
        }
        Ok(out)
    }

    pub async fn primary_location_by_artifact(&self) -> Result<BTreeMap<i64, String>, BoxError> {
        let cols = self.table_columns("source_locations").await?;
        let mut query = Query::select();
        query
            .columns([Alias::new("artifact_id"), Alias::new("rel_path")])
            .from(Alias::new("source_locations"))
            .order_by(Alias::new("artifact_id"), Order::Asc)
            .order_by(Alias::new("id"), Order::Asc);
        if cols.contains("is_current_occupant") {
            query.column(Alias::new("is_current_occupant"));
        }
        let rows = self.db.query_all(&query).await?;
        let mut out = BTreeMap::new();
        for row in rows {
            if opt_col_bool(&row, &cols, "is_current_occupant")? == Some(false) {
                continue;
            }
            let artifact_id = req_i64(&row, "artifact_id")?;
            let rel_path = req_str(&row, "rel_path")?;
            out.entry(artifact_id).or_insert(rel_path);
        }
        Ok(out)
    }

    pub async fn artifacts(&self) -> Result<Vec<ArtifactRow>, BoxError> {
        let cols = self.table_columns("artifacts").await?;
        let mut query = Query::select();
        query
            .columns([
                Alias::new("id"),
                Alias::new("work_id"),
                Alias::new("source_provider"),
                Alias::new("import_day"),
                Alias::new("external_ns"),
                Alias::new("external_val"),
                Alias::new("title"),
                Alias::new("original_name"),
                Alias::new("media_kind"),
                Alias::new("media_mime"),
                Alias::new("media_role"),
                Alias::new("page_ordinal"),
                Alias::new("width"),
                Alias::new("height"),
                Alias::new("duration_ms"),
                Alias::new("first_import_ms"),
                Alias::new("latest_import_ms"),
                Alias::new("source_url"),
                Alias::new("source_host"),
                Alias::new("rating100"),
                Alias::new("collection_name"),
                Alias::new("ext_json"),
            ])
            .from(Alias::new("artifacts"))
            .order_by(Alias::new("source_provider"), Order::Asc)
            .order_by_expr(
                Func::coalesce([Expr::col(Alias::new("import_day")), Expr::val("")]).into(),
                Order::Asc,
            )
            .order_by(Alias::new("external_val"), Order::Asc)
            .order_by(Alias::new("id"), Order::Asc);
        for optional_col in [
            "account_scope",
            "member_class",
            "single_file_target",
            "local_member_uuid",
            "local_target_metadata_json",
            "promotion_evidence_json",
        ] {
            if cols.contains(optional_col) {
                query.column(Alias::new(optional_col));
            }
        }
        let rows = self.db.query_all(&query).await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(ArtifactRow {
                id: req_i64(&row, "id")?,
                work_id: opt_i64(&row, "work_id")?,
                source_provider: req_str(&row, "source_provider")?,
                account_scope: opt_col_str(&row, &cols, "account_scope")?,
                member_class: opt_col_str(&row, &cols, "member_class")?,
                single_file_target: opt_col_str(&row, &cols, "single_file_target")?,
                local_member_uuid: opt_col_str(&row, &cols, "local_member_uuid")?,
                local_target_metadata_json: opt_col_str(&row, &cols, "local_target_metadata_json")?,
                promotion_evidence_json: opt_col_str(&row, &cols, "promotion_evidence_json")?,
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
        let query = Query::select()
            .columns([
                Alias::new("id"),
                Alias::new("artifact_id"),
                Alias::new("variant_key"),
                Alias::new("is_preferred"),
                Alias::new("media_role"),
                Alias::new("media_mime"),
                Alias::new("original_name"),
                Alias::new("size_bytes"),
                Alias::new("blake3_hex"),
                Alias::new("sha256_hex"),
                Alias::new("source_hashes_json"),
                Alias::new("width"),
                Alias::new("height"),
                Alias::new("duration_ms"),
                Alias::new("ext_json"),
            ])
            .from(Alias::new("files"))
            .order_by(Alias::new("artifact_id"), Order::Asc)
            .order_by(Alias::new("variant_key"), Order::Asc)
            .order_by(Alias::new("id"), Order::Asc)
            .to_owned();
        let rows = self.db.query_all(&query).await?;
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
        let cols = self.table_columns("source_locations").await?;
        let mut query = Query::select();
        query
            .columns([
                Alias::new("id"),
                Alias::new("artifact_id"),
                Alias::new("source_provider"),
                Alias::new("root_id"),
                Alias::new("parent_dir"),
                Alias::new("rel_path"),
                Alias::new("external_ns"),
                Alias::new("external_val"),
            ])
            .from(Alias::new("source_locations"))
            .order_by(Alias::new("source_provider"), Order::Asc)
            .order_by(Alias::new("root_id"), Order::Asc)
            .order_by(Alias::new("parent_dir"), Order::Asc)
            .order_by(Alias::new("rel_path"), Order::Asc)
            .order_by(Alias::new("id"), Order::Asc);
        for optional_col in ["account_scope", "is_current_occupant"] {
            if cols.contains(optional_col) {
                query.column(Alias::new(optional_col));
            }
        }
        let rows = self.db.query_all(&query).await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(SourceLocationRow {
                id: req_i64(&row, "id")?,
                artifact_id: req_i64(&row, "artifact_id")?,
                source_provider: req_str(&row, "source_provider")?,
                account_scope: opt_col_str(&row, &cols, "account_scope")?,
                root_id: req_str(&row, "root_id")?,
                parent_dir: req_str(&row, "parent_dir")?,
                rel_path: req_str(&row, "rel_path")?,
                external_ns: req_str(&row, "external_ns")?,
                external_val: req_str(&row, "external_val")?,
                is_current_occupant: opt_col_bool(&row, &cols, "is_current_occupant")?,
            });
        }
        Ok(out)
    }

    pub async fn edges(&self) -> Result<Vec<EdgeRow>, BoxError> {
        let query = Query::select()
            .columns([
                Alias::new("id"),
                Alias::new("relation"),
                Alias::new("from_table"),
                Alias::new("from_id"),
                Alias::new("to_table"),
                Alias::new("to_id"),
                Alias::new("role"),
                Alias::new("props_json"),
            ])
            .from(Alias::new("edges"))
            .order_by(Alias::new("from_table"), Order::Asc)
            .order_by(Alias::new("from_id"), Order::Asc)
            .order_by(Alias::new("relation"), Order::Asc)
            .order_by(Alias::new("to_table"), Order::Asc)
            .order_by(Alias::new("to_id"), Order::Asc)
            .order_by(Alias::new("id"), Order::Asc)
            .to_owned();
        let rows = self.db.query_all(&query).await?;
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
        let cols = self.table_columns("ingest_ledger").await?;
        let mut query = Query::select();
        query
            .columns([
                Alias::new("id"),
                Alias::new("provider_id"),
                Alias::new("account_scope"),
                Alias::new("target_key"),
                Alias::new("version_pin"),
                Alias::new("blake3_hex"),
                Alias::new("size_bytes"),
                Alias::new("external_ns"),
                Alias::new("external_val"),
            ])
            .from(Alias::new("ingest_ledger"))
            .order_by(Alias::new("id"), Order::Asc);
        for optional_col in [
            "source_id",
            "subscription_id",
            "canonical_id",
            "file_id",
            "artifact_id",
            "variant_key",
        ] {
            if cols.contains(optional_col) {
                query.column(Alias::new(optional_col));
            }
        }
        let rows = self.db.query_all(&query).await?;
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
                source_id: opt_col_str(&row, &cols, "source_id")?,
                subscription_id: opt_col_str(&row, &cols, "subscription_id")?,
                canonical_id: opt_col_str(&row, &cols, "canonical_id")?,
                file_id: opt_col_i64(&row, &cols, "file_id")?,
                artifact_id: opt_col_i64(&row, &cols, "artifact_id")?,
                variant_key: opt_col_str(&row, &cols, "variant_key")?,
            });
        }
        Ok(out)
    }
}
