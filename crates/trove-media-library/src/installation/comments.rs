//! Device-local, explicitly confirmed comment choices. No catalog payloads.
use super::*;
use rusqlite::OptionalExtension;
use sea_query::Index;

const COMMENTS: &str = "media_comment_choices";

pub(super) fn create_table(db: &Connection) -> Result<()> {
    let sql = Table::create()
        .table(COMMENTS)
        .if_not_exists()
        .col(ColumnDef::new("key").text().not_null())
        .col(ColumnDef::new("clip").text().not_null())
        .col(ColumnDef::new("approval").text().not_null())
        .col(ColumnDef::new("episode").text().not_null())
        .col(ColumnDef::new("offset_us").big_integer().not_null())
        .primary_key(Index::create().col("key").col("clip"))
        .to_string(SqliteQueryBuilder);
    db.execute(&sql, []).map_err(storage)?;
    Ok(())
}

// Called inside the same transaction as receipt replacement or revocation.
// Switching back to a previous approval must not revive old choices.
pub(super) fn forget(tx: &rusqlite::Transaction<'_>, key: &str, keep: Option<&str>) -> Result<()> {
    let mut query = Query::delete();
    query
        .from_table(COMMENTS)
        .and_where(Expr::col("key").eq(key.to_owned()));
    if let Some(approval) = keep {
        query.and_where(Expr::col("approval").ne(approval.to_owned()));
    }
    tx.execute(&query.to_string(SqliteQueryBuilder), [])
        .map_err(storage)?;
    Ok(())
}

impl Installations {
    /// Local, opaque identity. A source may reuse its work/episode/cut after
    /// replacing the file. Never use a title or bare episode key as evidence.
    pub fn comment_scope(clip: &str, identity: &weft_media::SourceIdentity) -> String {
        let mut state = blake3::Hasher::new();
        let mut field = |v: &str| {
            state.update(&(v.len() as u64).to_le_bytes());
            state.update(v.as_bytes());
        };
        field(clip);
        match identity {
            weft_media::SourceIdentity::Cas { hash } => {
                field("cas");
                field(hash);
            }
            weft_media::SourceIdentity::Versioned { source_id, version } => {
                field("versioned");
                field(source_id);
                field(version);
            }
        }
        state.finalize().to_hex().to_string()
    }

    // The owned lane follows the blocking operation even if its caller goes
    // away. Never take a source lease or await a plugin while holding the DB.
    async fn with_comments<T: Send + 'static>(
        &self,
        source: &Arc<Source>,
        clip: &str,
        operation: impl FnOnce(&Connection, &str, &str, &str) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        if blake3::Hash::from_hex(clip).is_err() {
            return Err(Error::Invalid);
        }
        let lane = self.0.lane(&source.instance)?.lock_owned().await;
        if !lane
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(active, source))
        {
            return Err(Error::Disabled);
        }
        if !source
            .package
            .capabilities
            .iter()
            .any(|cap| cap == "lookupDanmaku")
        {
            return Err(Error::Unsupported);
        }
        let store = self.0.clone();
        let clip = clip.to_owned();
        blocking(move || {
            let active = lane.as_ref().ok_or(Error::Disabled)?;
            let key = &active.instance;
            let receipt = store.select(Some(key))?.pop().ok_or(Error::Disabled)?;
            if receipt.digest != active.package.preview().digest {
                return Err(Error::Denied);
            }
            let db = store.db.lock().map_err(storage)?;
            active.check()?;
            operation(&db, key, &receipt.approval_digest()?, &clip)
        })
        .await
    }

    /// Remember only a confirmed public episode key. As in Timeline::set_track,
    /// the offset is a signed microsecond count, with no unit conversion.
    pub async fn remember_comments(
        &self,
        source: &Arc<Source>,
        clip: &str,
        episode_key: &str,
        offset_us: i64,
    ) -> Result<()> {
        Source::check_comment_key(episode_key)?;
        let episode = episode_key.to_owned();
        self.with_comments(source, clip, move |db, key, approval, clip| {
            let sql = Query::insert()
                .into_table(COMMENTS)
                .columns(["key", "clip", "approval", "episode", "offset_us"])
                .values_panic([(); 5].map(|_| Expr::cust("?")))
                .on_conflict(
                    OnConflict::columns(["key", "clip"])
                        .update_columns(["approval", "episode", "offset_us"])
                        .to_owned(),
                )
                .to_string(SqliteQueryBuilder);
            db.execute(&sql, params![key, clip, approval, episode, offset_us])
                .map_err(storage)?;
            Ok(())
        })
        .await
    }

    pub async fn remembered_comments(
        &self,
        source: &Arc<Source>,
        clip: &str,
    ) -> Result<Option<(String, i64)>> {
        self.with_comments(source, clip, |db, key, approval, clip| {
            let sql = Query::select()
                .columns(["episode", "offset_us"])
                .from(COMMENTS)
                .and_where(Expr::col("key").eq(key.to_owned()))
                .and_where(Expr::col("clip").eq(clip.to_owned()))
                .and_where(Expr::col("approval").eq(approval.to_owned()))
                .to_string(SqliteQueryBuilder);
            let choice: Option<(String, i64)> = db
                .query_row(&sql, [], |row| Ok((row.get(0)?, row.get(1)?)))
                .optional()
                .map_err(storage)?;
            if let Some((episode, _)) = &choice {
                Source::check_comment_key(episode)?;
            }
            Ok(choice)
        })
        .await
    }
}
