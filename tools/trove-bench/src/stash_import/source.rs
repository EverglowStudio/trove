//! Read only the selected schema45 fields from one immutable, offline snapshot.
use super::{Failure, Result, hex};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File, Metadata},
    io::Read,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};
use weft_storage::sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DatabaseTransaction, DbBackend,
    QueryResult, Statement, TransactionTrait,
    sea_query::{Alias, Asterisk, Expr, ExprTrait, JoinType, Order, Query},
};

#[path = "gallery_source.rs"]
mod gallery_source;
pub use gallery_source::GalleryMember;

pub const IMPORT_PAGE: u32 = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Entity {
    Scene,
    Gallery,
    Image,
}
impl Entity {
    pub const ALL: [Self; 3] = [Self::Scene, Self::Gallery, Self::Image];
    pub fn table(self) -> &'static str {
        match self {
            Self::Scene => "scenes",
            Self::Gallery => "galleries",
            Self::Image => "images",
        }
    }
    pub fn media_kind(self) -> &'static str {
        match self {
            Self::Scene => "video",
            Self::Gallery => "gallery",
            Self::Image => "image",
        }
    }
    pub fn key(self, id: i64) -> String {
        format!("{}:{id}", self.table())
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileOrigin {
    pub file_id: i64,
    pub path: String,
    pub size: u64,
    pub primary: bool,
    pub zip_file_id: Option<i64>,
    pub folder_zip_file_id: Option<i64>,
    pub duration: Option<f64>,
    pub format: Option<String>,
    pub md5: Option<String>,
    pub oshash: Option<String>,
}

#[derive(Clone)]
pub struct Record {
    pub entity: Entity,
    pub id: i64,
    pub title: Option<String>,
    pub rating: Option<i64>,
    pub files: Vec<FileOrigin>,
}
impl Record {
    pub fn key(&self) -> String {
        self.entity.key(self.id)
    }
}

#[derive(Clone, Default, PartialEq, Eq, Serialize)]
pub struct Counts {
    pub total: u64,
    pub selected: u64,
    pub rated: u64,
    pub at_least_60: u64,
}
#[derive(Clone, Default, PartialEq, Eq, Serialize)]
pub struct Stats {
    pub entities: BTreeMap<&'static str, Counts>,
    pub scene_file_links: u64,
    pub gallery_file_links: u64,
}

#[derive(PartialEq, Eq)]
pub struct Stamp {
    device: u64,
    inode: u64,
    length: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}
impl Stamp {
    pub fn of(metadata: &Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            length: metadata.len(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        }
    }
}

pub struct Source {
    path: PathBuf,
    anchor: File,
    stamp: Stamp,
    snapshot: String,
    connection: DatabaseConnection,
    transaction: Option<DatabaseTransaction>,
}

pub fn regular(path: &Path) -> Result<Metadata> {
    let metadata = fs::symlink_metadata(path).map_err(|_| Failure("source_file"))?;
    if !metadata.is_file() || metadata.file_type().is_symlink() {
        return Err(Failure("source_file"));
    }
    Ok(metadata)
}

fn offline(path: &Path) -> Result<()> {
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sidecar = path.as_os_str().to_owned();
        sidecar.push(suffix);
        match fs::symlink_metadata(PathBuf::from(sidecar)) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            _ => return Err(Failure("source_not_offline")),
        }
    }
    Ok(())
}

impl Source {
    pub async fn open(path: &Path) -> Result<Self> {
        if !path.is_absolute() {
            return Err(Failure("absolute_source_required"));
        }
        offline(path)?;
        let stamp = Stamp::of(&regular(path)?);
        let mut anchor = File::open(path).map_err(|_| Failure("source_file"))?;
        if Stamp::of(&anchor.metadata().map_err(|_| Failure("source_file"))?) != stamp {
            return Err(Failure("source_changed"));
        }
        let mut hash = Sha256::new();
        let mut buffer = vec![0; 1024 * 1024];
        loop {
            let n = anchor
                .read(&mut buffer)
                .map_err(|_| Failure("source_hash"))?;
            if n == 0 {
                break;
            }
            hash.update(&buffer[..n]);
        }
        if Stamp::of(&regular(path)?) != stamp {
            return Err(Failure("source_changed"));
        }
        offline(path)?;
        let mut url = url::Url::from_file_path(path).map_err(|_| Failure("source_path"))?;
        url.set_query(Some("mode=ro&immutable=1"));
        let mut options = ConnectOptions::new(format!("sqlite:{}", &url.as_str()[5..]));
        options
            .max_connections(1)
            .min_connections(1)
            .sqlx_logging(false)
            .record_stmt_in_spans(false)
            .map_sqlx_sqlite_opts(|options| {
                options
                    .read_only(true)
                    .create_if_missing(false)
                    .immutable(true)
                    .pragma("query_only", "ON")
            });
        let connection = Database::connect(options)
            .await
            .map_err(|_| Failure("source_open"))?;
        Ok(Self {
            path: path.to_owned(),
            anchor,
            stamp,
            snapshot: hex(&hash.finalize()),
            connection,
            transaction: None,
        })
    }
    pub fn snapshot(&self) -> &str {
        &self.snapshot
    }
    pub fn check(&self) -> Result<()> {
        offline(&self.path)?;
        if Stamp::of(&regular(&self.path)?) != self.stamp
            || Stamp::of(&self.anchor.metadata().map_err(|_| Failure("source_file"))?) != self.stamp
        {
            return Err(Failure("source_changed"));
        }
        Ok(())
    }
    fn tx(&self) -> Result<&DatabaseTransaction> {
        self.transaction
            .as_ref()
            .ok_or(Failure("source_transaction"))
    }
    pub async fn inspect(&mut self) -> Result<Stats> {
        self.check()?;
        self.transaction = Some(
            self.connection
                .begin()
                .await
                .map_err(|_| Failure("source_begin"))?,
        );
        let tx = self.tx()?;
        // PRAGMA has no SeaQuery statement form. Names come only from this allowlist.
        for (table, columns) in [
            ("schema_migrations", vec!["version", "dirty"]),
            ("scenes", vec!["id", "title", "rating"]),
            ("galleries", vec!["id", "title", "rating"]),
            ("images", vec!["id", "title", "rating"]),
            ("scenes_files", vec!["scene_id", "file_id", "primary"]),
            ("galleries_files", vec!["gallery_id", "file_id", "primary"]),
            (
                "files",
                vec!["id", "basename", "parent_folder_id", "size", "zip_file_id"],
            ),
            ("folders", vec!["id", "path", "zip_file_id"]),
            ("video_files", vec!["file_id", "duration", "format"]),
            ("files_fingerprints", vec!["file_id", "type", "fingerprint"]),
        ] {
            let rows = tx
                .query_all_raw(Statement::from_string(
                    DbBackend::Sqlite,
                    format!("PRAGMA table_info(\"{table}\")"),
                ))
                .await
                .map_err(|_| Failure("source_schema"))?;
            let names = rows
                .iter()
                .map(|row| get::<String>(row, "name"))
                .collect::<Result<Vec<_>>>()?;
            if columns
                .iter()
                .any(|column| !names.iter().any(|name| name == column))
            {
                return Err(Failure("source_schema"));
            }
        }
        let query = Query::select()
            .columns([Alias::new("version"), Alias::new("dirty")])
            .from(Alias::new("schema_migrations"))
            .limit(2)
            .to_owned();
        let rows = tx
            .query_all(&query)
            .await
            .map_err(|_| Failure("source_schema"))?;
        if rows.len() != 1
            || get::<i64>(&rows[0], "version")? != 45
            || get::<bool>(&rows[0], "dirty")?
        {
            return Err(Failure("source_schema45_required"));
        }
        let mut stats = Stats::default();
        for entity in Entity::ALL {
            let total = self.count(entity.table(), None).await?;
            let rated = self
                .count(
                    entity.table(),
                    Some(Expr::col(Alias::new("rating")).is_not_null()),
                )
                .await?;
            let at_least_60 = self
                .count(
                    entity.table(),
                    Some(Expr::col(Alias::new("rating")).gte(60)),
                )
                .await?;
            let invalid = self
                .count(
                    entity.table(),
                    Some(
                        Expr::col(Alias::new("rating"))
                            .lt(0)
                            .or(Expr::col(Alias::new("rating")).gt(100)),
                    ),
                )
                .await?;
            if invalid != 0 {
                return Err(Failure("source_rating_range"));
            }
            stats.entities.insert(
                entity.table(),
                Counts {
                    total,
                    rated,
                    at_least_60,
                    selected: if entity == Entity::Scene {
                        total
                    } else {
                        rated
                    },
                },
            );
        }
        stats.scene_file_links = self.count("scenes_files", None).await?;
        stats.gallery_file_links = self.count("galleries_files", None).await?;
        self.check()?;
        Ok(stats)
    }
    async fn count(
        &self,
        table: &str,
        condition: Option<weft_storage::sea_orm::sea_query::SimpleExpr>,
    ) -> Result<u64> {
        let mut query = Query::select();
        query
            .expr_as(Expr::col(Asterisk).count(), Alias::new("n"))
            .from(Alias::new(table));
        if let Some(condition) = condition {
            query.and_where(condition);
        }
        let row = self
            .tx()?
            .query_one(&query)
            .await
            .map_err(|_| Failure("source_count"))?
            .ok_or(Failure("source_count"))?;
        u64::try_from(get::<i64>(&row, "n")?).map_err(|_| Failure("source_count"))
    }
    pub async fn page(&self, entity: Entity, after: i64, limit: u32) -> Result<Vec<Record>> {
        self.check()?;
        if !(1..=128).contains(&limit) {
            return Err(Failure("source_page_limit"));
        }
        let mut query = Query::select();
        query
            .columns([Alias::new("id"), Alias::new("title"), Alias::new("rating")])
            .from(Alias::new(entity.table()))
            .and_where(Expr::col(Alias::new("id")).gt(after))
            .order_by(Alias::new("id"), Order::Asc)
            .limit(u64::from(limit));
        if entity != Entity::Scene {
            query.and_where(Expr::col(Alias::new("rating")).is_not_null());
        }
        let rows = self
            .tx()?
            .query_all(&query)
            .await
            .map_err(|_| Failure("source_page"))?;
        let mut records = rows
            .iter()
            .map(|row| {
                let id = get(row, "id")?;
                let rating = get::<Option<i64>>(row, "rating")?;
                if id <= 0 || rating.is_some_and(|value| !(0..=100).contains(&value)) {
                    return Err(Failure("source_value"));
                }
                Ok(Record {
                    entity,
                    id,
                    rating,
                    title: get(row, "title")?,
                    files: Vec::new(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if matches!(entity, Entity::Scene | Entity::Gallery) && !records.is_empty() {
            let mut files = self
                .files_for_records(
                    entity,
                    &records.iter().map(|record| record.id).collect::<Vec<_>>(),
                )
                .await?;
            for record in &mut records {
                record.files = files.remove(&record.id).unwrap_or_default();
            }
        }
        self.check()?;
        Ok(records)
    }
    async fn files_for_records(
        &self,
        entity: Entity,
        ids: &[i64],
    ) -> Result<BTreeMap<i64, Vec<FileOrigin>>> {
        let (relation, owner_column) = match entity {
            Entity::Scene => ("scenes_files", "scene_id"),
            Entity::Gallery => ("galleries_files", "gallery_id"),
            Entity::Image => return Err(Failure("source_file_entity")),
        };
        let mut query = Query::select();
        for (table, column, alias) in [
            ("sf", owner_column, "owner_id"),
            ("sf", "primary", "primary"),
            ("f", "id", "file_id"),
            ("f", "basename", "basename"),
            ("f", "size", "size"),
            ("f", "zip_file_id", "zip_file_id"),
            ("d", "path", "folder"),
            ("d", "zip_file_id", "folder_zip_file_id"),
        ] {
            query.expr_as(
                Expr::col((Alias::new(table), Alias::new(column))),
                Alias::new(alias),
            );
        }
        query
            .from_as(Alias::new(relation), Alias::new("sf"))
            .join_as(
                JoinType::LeftJoin,
                Alias::new("files"),
                Alias::new("f"),
                Expr::col((Alias::new("sf"), Alias::new("file_id")))
                    .equals((Alias::new("f"), Alias::new("id"))),
            )
            .join_as(
                JoinType::LeftJoin,
                Alias::new("folders"),
                Alias::new("d"),
                Expr::col((Alias::new("f"), Alias::new("parent_folder_id")))
                    .equals((Alias::new("d"), Alias::new("id"))),
            )
            .and_where(
                Expr::col((Alias::new("sf"), Alias::new(owner_column))).is_in(ids.iter().copied()),
            )
            .order_by((Alias::new("sf"), Alias::new(owner_column)), Order::Asc)
            .order_by((Alias::new("f"), Alias::new("id")), Order::Asc)
            .limit(4097);
        if entity == Entity::Scene {
            for column in ["file_id", "duration", "format"] {
                query.expr_as(
                    Expr::col((Alias::new("v"), Alias::new(column))),
                    Alias::new(if column == "file_id" {
                        "video_file_id"
                    } else {
                        column
                    }),
                );
            }
            query.join_as(
                JoinType::LeftJoin,
                Alias::new("video_files"),
                Alias::new("v"),
                Expr::col((Alias::new("f"), Alias::new("id")))
                    .equals((Alias::new("v"), Alias::new("file_id"))),
            );
        }
        let rows = self
            .tx()?
            .query_all(&query)
            .await
            .map_err(|_| Failure("source_files"))?;
        if rows.len() > 4096 {
            return Err(Failure("source_files_capacity"));
        }
        let mut out: BTreeMap<i64, Vec<FileOrigin>> = BTreeMap::new();
        for row in rows {
            let owner = get::<i64>(&row, "owner_id")?;
            let file_id = get::<i64>(&row, "file_id")?;
            if entity == Entity::Scene && get::<i64>(&row, "video_file_id")? != file_id {
                return Err(Failure("source_video_file"));
            }
            let basename = get::<String>(&row, "basename")?;
            let folder = get::<String>(&row, "folder")?;
            if basename.is_empty() || basename.contains('/') || basename == "." || basename == ".."
            {
                return Err(Failure("source_basename"));
            }
            let path = Path::new(&folder)
                .join(&basename)
                .to_str()
                .ok_or(Failure("source_path"))?
                .to_owned();
            let (duration, format) = if entity == Entity::Scene {
                let duration = get::<f64>(&row, "duration")?;
                if !duration.is_finite() || duration < 0.0 {
                    return Err(Failure("source_duration"));
                }
                (Some(duration), Some(get::<String>(&row, "format")?))
            } else {
                (None, None)
            };
            out.entry(owner).or_default().push(FileOrigin {
                file_id,
                path,
                size: u64::try_from(get::<i64>(&row, "size")?)
                    .map_err(|_| Failure("source_size"))?,
                primary: get(&row, "primary")?,
                zip_file_id: get(&row, "zip_file_id")?,
                folder_zip_file_id: get(&row, "folder_zip_file_id")?,
                duration,
                format,
                md5: None,
                oshash: None,
            });
        }
        let file_ids = out
            .values()
            .flatten()
            .map(|file| file.file_id)
            .collect::<std::collections::BTreeSet<_>>();
        if !file_ids.is_empty() {
            let query = Query::select()
                .columns([
                    Alias::new("file_id"),
                    Alias::new("type"),
                    Alias::new("fingerprint"),
                ])
                .from(Alias::new("files_fingerprints"))
                .and_where(Expr::col(Alias::new("file_id")).is_in(file_ids))
                .and_where(Expr::col(Alias::new("type")).is_in(["md5", "oshash"]))
                .order_by(Alias::new("file_id"), Order::Asc)
                .order_by(Alias::new("type"), Order::Asc)
                .limit(8193)
                .to_owned();
            let rows = self
                .tx()?
                .query_all(&query)
                .await
                .map_err(|_| Failure("source_fingerprints"))?;
            if rows.len() > 8192 {
                return Err(Failure("source_fingerprints_capacity"));
            }
            let mut hashes = BTreeMap::new();
            for row in rows {
                let id = get::<i64>(&row, "file_id")?;
                let kind = get::<String>(&row, "type")?;
                let value = get::<String>(&row, "fingerprint")?.to_ascii_lowercase();
                let length = if kind == "md5" { 32 } else { 16 };
                if value.len() != length
                    || !value.bytes().all(|byte| byte.is_ascii_hexdigit())
                    || hashes.insert((id, kind), value).is_some()
                {
                    return Err(Failure("source_fingerprint_ambiguous"));
                }
            }
            for file in out.values_mut().flatten() {
                file.md5 = hashes.get(&(file.file_id, "md5".into())).cloned();
                file.oshash = hashes.get(&(file.file_id, "oshash".into())).cloned();
            }
        }
        Ok(out)
    }
    pub async fn close(mut self) -> Vec<(&'static str, Result<()>)> {
        let unchanged = self.check();
        let transaction = match self.transaction.take() {
            Some(tx) => tx
                .rollback()
                .await
                .map_err(|_| Failure("source_transaction_close")),
            None => Ok(()),
        };
        let connection = self
            .connection
            .close()
            .await
            .map_err(|_| Failure("source_close"));
        vec![
            ("source_unchanged", unchanged),
            ("source_transaction", transaction),
            ("source_connection", connection),
        ]
    }
}

fn get<T: weft_storage::sea_orm::TryGetable>(row: &QueryResult, column: &str) -> Result<T> {
    row.try_get("", column).map_err(|_| Failure("source_field"))
}
