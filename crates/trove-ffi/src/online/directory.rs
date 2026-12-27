//! A read-only, explicitly requested watch on the current directory. The
//! stream owns the scan. Dropping it cannot commit an unfinished listing.
use super::*;
use host::CancellationToken;
use std::collections::BTreeSet;
use tokio::time::{Duration, Instant, sleep, sleep_until};
use weft_core::task::Owned;

const PERIOD: Duration = Duration::from_secs(178 * 60);
const SCAN_LIMIT: Duration = Duration::from_secs(60);
const MAX_PAGES: usize = 32;
const MAX_ITEMS: usize = 4096;

struct Folder {
    source: Arc<host::Source>,
    dav_path: Option<String>,
    collection: Option<Arc<Entry>>,
    query: String,
}

impl Browser {
    pub(super) fn can_watch_directory(&self) -> bool {
        !self.closed
            && self
                .selected
                .as_ref()
                .and_then(|id| self.installed.get(id))
                .is_some_and(|installed| {
                    installed.source.is_directory() && installed.source.is_active()
                })
    }

    fn current_folder(&self, revision: u64, ticket: u64) -> Result<Folder, LibraryError> {
        self.check(ticket)?;
        if self.revision != revision {
            return Err(LibraryError::Cancelled);
        }
        if !self.can_watch_directory() {
            return Err(LibraryError::Unsupported);
        }
        let id = self.selected.as_ref().ok_or(LibraryError::NotFound)?;
        let plugin = self.installed.get(id).ok_or(LibraryError::NotFound)?;
        Ok(Folder {
            source: plugin.source.clone(),
            dav_path: plugin
                .info
                .capabilities
                .iter()
                .any(|c| c == "webdav")
                .then(|| self.directory.clone()),
            collection: self.collection.clone(),
            query: self.title.clone(),
        })
    }
}

impl Folder {
    async fn scan(self, stop: &CancellationToken) -> Result<Vec<Arc<Entry>>, LibraryError> {
        if let Some(path) = self.dav_path {
            let rows = tokio::select! {biased;
                _=stop.cancelled()=>return Err(LibraryError::Cancelled),
                rows=self.source.dav_list(&path)=>rows?,
            };
            if rows.len() > MAX_ITEMS {
                return Err(LibraryError::Busy);
            }
            let needle = self.query.trim().to_lowercase();
            return Ok(rows
                .into_iter()
                .filter(|e| e.name.to_lowercase().contains(&needle))
                .map(|e| Arc::new(Entry::File(e)))
                .collect());
        }
        let mut out = Vec::new();
        let mut cursor = None;
        let mut cursors = BTreeSet::new();
        let mut keys = BTreeSet::new();
        for _ in 0..MAX_PAGES {
            let page = match self.collection.as_deref() {
                None => {
                    self.source
                        .browse_until(&self.query, cursor.as_deref(), None, stop)
                        .await?
                }
                Some(Entry::Collection(row)) => row.chapters_until(cursor.as_deref(), stop).await?,
                Some(_) => return Err(LibraryError::InvalidInput),
            };
            if out.len() + page.items.len() > MAX_ITEMS {
                return Err(LibraryError::Busy);
            }
            if page.items.iter().any(|row| !keys.insert(row.key.clone())) {
                return Err(LibraryError::Integrity);
            }
            let (entries, next) = Entry::from_page(page, false);
            out.extend(entries);
            let Some(next) = next else { return Ok(out) };
            if !cursors.insert(next.clone()) {
                return Err(LibraryError::Integrity);
            }
            cursor = Some(next);
        }
        Err(LibraryError::Busy)
    }
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveMediaBrowser {
    /// Emits only committed revisions. Existing states() carries the listing.
    pub fn directory_updates(
        &self,
        revision: u64,
    ) -> BoxStream<'static, Result<u64, LibraryError>> {
        let owner = self.clone();
        // Playback advances the command ticket without replacing the directory.
        // Rechecks must still reject navigation started after this request.
        let (ticket, session) = {
            let b = self.lock();
            (b.next, b.directory_stop.child_token())
        };
        Box::pin(futures::stream::unfold(
            Some((revision, ticket, None)),
            move |state| {
                let owner = owner.clone();
                let session = session.clone();
                async move {
                    let (revision, ticket, due) = state?;
                    let result = owner.rescan(revision, ticket, due, session).await;
                    match result {
                        Ok((revision, next)) => {
                            Some((Ok(revision), Some((revision, revision, Some(next)))))
                        }
                        Err(LibraryError::Closed | LibraryError::Cancelled) => None,
                        Err(err) => Some((Err(err), None)),
                    }
                }
            },
        ))
    }
    /// Revoke even streams whose next poll has not started. Wait for commands
    /// admitted before revocation, including per-call script cancellation.
    pub async fn stop_directory_updates(&self) {
        let reads = {
            let mut state = self.lock();
            std::mem::take(&mut state.directory_stop).cancel();
            state.directory_reads.clone()
        };
        drop(reads.write().await);
    }
}

impl TroveMediaBrowser {
    async fn rescan(
        &self,
        revision: u64,
        ticket: u64,
        due: Option<Instant>,
        session: CancellationToken,
    ) -> Result<(u64, Instant), LibraryError> {
        let stop = session.child_token();
        let _cancel = stop.clone().drop_guard();
        let owner = self.clone();
        let task = Owned::observe(
            async move { owner.gather(revision, ticket, due, stop).await },
            || Err(LibraryError::Worker),
        );
        let (rows, next) = task.wait().await?;
        let mut b = self.lock();
        if session.is_cancelled() {
            return Err(LibraryError::Cancelled);
        }
        b.current_folder(revision, ticket)?;
        let new = b.begin()?;
        b.entries = rows;
        b.cursor = None;
        b.publish(&self.tx);
        Ok((new, next))
    }

    async fn gather(
        &self,
        revision: u64,
        ticket: u64,
        due: Option<Instant>,
        stop: CancellationToken,
    ) -> Result<(Vec<Arc<Entry>>, Instant), LibraryError> {
        let mut changes = self.tx.subscribe();
        if changes.borrow().revision != revision {
            return Err(LibraryError::Cancelled);
        }
        if let Some(deadline) = due {
            tokio::select! {biased;
                _=stop.cancelled()=>return Err(LibraryError::Cancelled),
                _=changes.changed()=>return Err(LibraryError::Cancelled),
                _=sleep_until(deadline)=>{},
            }
        }
        let reads = self.lock().directory_reads.clone();
        let _reading = reads.read().await;
        if stop.is_cancelled() {
            return Err(LibraryError::Cancelled);
        }
        let folder = self.lock().current_folder(revision, ticket)?;
        let next = Instant::now() + PERIOD;
        let work = folder.scan(&stop);
        tokio::pin!(work);
        let error = tokio::select! {biased;
            _=stop.cancelled()=>LibraryError::Cancelled,
            _=changes.changed()=>LibraryError::Cancelled,
            _=sleep(SCAN_LIMIT)=>LibraryError::Unavailable,
            rows=&mut work=>return Ok((rows?,next)),
        };
        stop.cancel();
        let _ = work.await;
        Err(error)
    }
}
