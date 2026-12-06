//! Sidecar resumable state store mapping normalized bundle rows to canonical Trove Item/Edge UUIDs.
use super::bundle::BoxError;
use sea_orm::{ConnectionTrait, Database, DatabaseConnection, DbBackend, Statement, Value};
use std::{collections::BTreeMap, path::Path};

pub struct ImportState {
    db: DatabaseConnection,
    items: BTreeMap<(String, i64), String>,
    edges: BTreeMap<i64, String>,
    bodies_written: BTreeMap<i64, String>,
}

fn sqlite_rwc_url(path: &Path) -> Result<String, BoxError> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    if let Some(parent) = abs.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let url = url::Url::from_file_path(&abs)
        .map_err(|()| format!("invalid state db path: {}", abs.display()))?;
    Ok(format!("sqlite://{}?mode=rwc", url.path()))
}

impl ImportState {
    pub async fn open(path: Option<&Path>, space_id: &str) -> Result<Self, BoxError> {
        let url = match path {
            Some(p) if p.to_str() == Some(":memory:") => "sqlite::memory:".to_owned(),
            Some(p) => sqlite_rwc_url(p)?,
            None => "sqlite::memory:".to_owned(),
        };
        let db = Database::connect(url).await?;
        for ddl in [
            "PRAGMA journal_mode=WAL;",
            "PRAGMA synchronous=NORMAL;",
            "CREATE TABLE IF NOT EXISTS import_meta (\
                k TEXT PRIMARY KEY, \
                v TEXT NOT NULL\
            );",
            "CREATE TABLE IF NOT EXISTS item_map (\
                tbl TEXT NOT NULL, \
                row_id INTEGER NOT NULL, \
                item_id TEXT NOT NULL, \
                PRIMARY KEY (tbl, row_id)\
            );",
            "CREATE TABLE IF NOT EXISTS edge_map (\
                edge_row_id INTEGER PRIMARY KEY, \
                edge_id TEXT NOT NULL\
            );",
            "CREATE TABLE IF NOT EXISTS body_map (\
                work_id INTEGER PRIMARY KEY, \
                content_hash TEXT NOT NULL\
            );",
        ] {
            db.execute_raw(Statement::from_string(DbBackend::Sqlite, ddl))
                .await?;
        }

        // Verify space binding on resume so a stale sidecar cannot mix libraries.
        let existing_space = db
            .query_one_raw(Statement::from_sql_and_values(
                DbBackend::Sqlite,
                "SELECT v FROM import_meta WHERE k = 'space_id'",
                Vec::new(),
            ))
            .await?;
        if let Some(row) = existing_space {
            let stored: String = row.try_get("", "v")?;
            if stored != space_id {
                return Err(format!(
                    "state db belongs to space_id={stored}, refusing to resume into space_id={space_id}"
                )
                .into());
            }
        } else {
            db.execute_raw(Statement::from_sql_and_values(
                DbBackend::Sqlite,
                "INSERT INTO import_meta (k, v) VALUES ('space_id', ?)",
                vec![Value::from(space_id)],
            ))
            .await?;
        }

        let mut items = BTreeMap::new();
        for row in db
            .query_all_raw(Statement::from_string(
                DbBackend::Sqlite,
                "SELECT tbl, row_id, item_id FROM item_map",
            ))
            .await?
        {
            let tbl: String = row.try_get("", "tbl")?;
            let row_id: i64 = row.try_get("", "row_id")?;
            let item_id: String = row.try_get("", "item_id")?;
            items.insert((tbl, row_id), item_id);
        }

        let mut edges = BTreeMap::new();
        for row in db
            .query_all_raw(Statement::from_string(
                DbBackend::Sqlite,
                "SELECT edge_row_id, edge_id FROM edge_map",
            ))
            .await?
        {
            let edge_row_id: i64 = row.try_get("", "edge_row_id")?;
            let edge_id: String = row.try_get("", "edge_id")?;
            edges.insert(edge_row_id, edge_id);
        }

        let mut bodies_written = BTreeMap::new();
        for row in db
            .query_all_raw(Statement::from_string(
                DbBackend::Sqlite,
                "SELECT work_id, content_hash FROM body_map",
            ))
            .await?
        {
            let work_id: i64 = row.try_get("", "work_id")?;
            let content_hash: String = row.try_get("", "content_hash")?;
            bodies_written.insert(work_id, content_hash);
        }

        Ok(Self {
            db,
            items,
            edges,
            bodies_written,
        })
    }

    pub fn get_item(&self, table: &str, row_id: i64) -> Option<&str> {
        self.items
            .get(&(table.to_owned(), row_id))
            .map(String::as_str)
    }

    pub fn get_edge(&self, edge_row_id: i64) -> Option<&str> {
        self.edges.get(&edge_row_id).map(String::as_str)
    }

    pub fn body_hash(&self, work_id: i64) -> Option<&str> {
        self.bodies_written.get(&work_id).map(String::as_str)
    }

    pub async fn record_items(
        &mut self,
        entries: &[(String, i64, String)],
    ) -> Result<(), BoxError> {
        if entries.is_empty() {
            return Ok(());
        }
        self.db
            .execute_raw(Statement::from_string(DbBackend::Sqlite, "BEGIN IMMEDIATE"))
            .await?;
        let res = async {
            for (table, row_id, item_id) in entries {
                self.db
                    .execute_raw(Statement::from_sql_and_values(
                        DbBackend::Sqlite,
                        "INSERT OR REPLACE INTO item_map (tbl, row_id, item_id) VALUES (?, ?, ?)",
                        vec![
                            Value::from(table.as_str()),
                            Value::from(*row_id),
                            Value::from(item_id.as_str()),
                        ],
                    ))
                    .await?;
            }
            Ok::<_, BoxError>(())
        }
        .await;
        match res {
            Ok(()) => {
                self.db
                    .execute_raw(Statement::from_string(DbBackend::Sqlite, "COMMIT"))
                    .await?;
                for (table, row_id, item_id) in entries {
                    self.items.insert((table.clone(), *row_id), item_id.clone());
                }
                Ok(())
            }
            Err(err) => {
                let _ = self
                    .db
                    .execute_raw(Statement::from_string(DbBackend::Sqlite, "ROLLBACK"))
                    .await;
                Err(err)
            }
        }
    }

    pub async fn record_edges(&mut self, entries: &[(i64, String)]) -> Result<(), BoxError> {
        if entries.is_empty() {
            return Ok(());
        }
        self.db
            .execute_raw(Statement::from_string(DbBackend::Sqlite, "BEGIN IMMEDIATE"))
            .await?;
        let res = async {
            for (edge_row_id, edge_id) in entries {
                self.db
                    .execute_raw(Statement::from_sql_and_values(
                        DbBackend::Sqlite,
                        "INSERT OR REPLACE INTO edge_map (edge_row_id, edge_id) VALUES (?, ?)",
                        vec![Value::from(*edge_row_id), Value::from(edge_id.as_str())],
                    ))
                    .await?;
            }
            Ok::<_, BoxError>(())
        }
        .await;
        match res {
            Ok(()) => {
                self.db
                    .execute_raw(Statement::from_string(DbBackend::Sqlite, "COMMIT"))
                    .await?;
                for (edge_row_id, edge_id) in entries {
                    self.edges.insert(*edge_row_id, edge_id.clone());
                }
                Ok(())
            }
            Err(err) => {
                let _ = self
                    .db
                    .execute_raw(Statement::from_string(DbBackend::Sqlite, "ROLLBACK"))
                    .await;
                Err(err)
            }
        }
    }

    pub async fn record_body(&mut self, work_id: i64, content_hash: &str) -> Result<(), BoxError> {
        self.db
            .execute_raw(Statement::from_sql_and_values(
                DbBackend::Sqlite,
                "INSERT OR REPLACE INTO body_map (work_id, content_hash) VALUES (?, ?)",
                vec![Value::from(work_id), Value::from(content_hash)],
            ))
            .await?;
        self.bodies_written.insert(work_id, content_hash.to_owned());
        Ok(())
    }

    pub async fn close(self) -> Result<(), BoxError> {
        self.db.close().await?;
        Ok(())
    }
}
