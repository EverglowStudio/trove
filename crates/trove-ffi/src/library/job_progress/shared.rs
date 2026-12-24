//! The owning Library runtime fixes workspace, backing, pairing and connection
//! generation. Keep the remaining Management grant private and only while in use.
//! A caller without the identical grant can never join a pending or open RPC.
use super::{JobProgress, LibraryError, Update};
use futures::stream;
use rust_runtime::BoxStream;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;
use weft_core::CancellationToken;

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct Scope {
    pub namespace: String,
    pub command: String,
    pub token: Option<Arc<str>>,
}

type Raw = Result<Arc<JobProgress>, LibraryError>;
pub(super) struct Updates {
    pub progress: watch::Sender<Option<Update>>,
    pub activity: watch::Sender<Option<Raw>>,
}

#[derive(Clone)]
struct Cursors {
    progress: watch::Receiver<Option<Update>>,
    activity: watch::Receiver<Option<Raw>>,
}

struct Entry {
    generation: Arc<()>,
    node: Option<String>,
    cursors: Cursors,
    readers: usize,
}

impl Entry {
    fn open(&self) -> bool {
        self.cursors.activity.has_changed().is_ok()
            && !matches!(self.cursors.activity.borrow().as_ref(), Some(Err(_)))
    }

    fn can_bind(&self, node: &str) -> bool {
        if self.node.is_some() {
            return false;
        }
        // Library's JobKey has no node parameter. When it opened first, use
        // the executor of an already received snapshot before binding a label.
        let current = self.cursors.activity.borrow();
        match current.as_ref() {
            Some(Ok(job)) => job.execution_node_id.is_empty() || job.execution_node_id == node,
            Some(Err(_)) => false,
            None => true,
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct Sources(Arc<Mutex<BTreeMap<Scope, Vec<Entry>>>>);

pub(super) struct Reader {
    sources: Sources,
    scope: Scope,
    generation: Arc<()>,
    cursors: Cursors,
}

impl Sources {
    pub fn join(
        &self,
        scope: Scope,
        node: Option<String>,
        start: impl FnOnce(Updates) -> Result<(), LibraryError>,
    ) -> Result<Reader, LibraryError> {
        // Enqueue exactly once, including while the RPC is still opening. No
        // network await, user callbacks or reader destruction under this lock.
        let mut sources = self.0.lock().unwrap_or_else(|err| err.into_inner());
        let entry = sources.get_mut(&scope).and_then(|entries| {
            let mut open = entries.iter().enumerate().filter(|(_, e)| e.open());
            let exact = open.clone().find(|(_, e)| e.node == node);
            let (i, _) = exact.or_else(|| match node.as_deref() {
                Some(node) => open.find(|(_, e)| e.can_bind(node)),
                None => {
                    // With multiple explicit executors, a Library request
                    // without a node must start a separate unbound source.
                    let only = open.next()?;
                    open.next().is_none().then_some(only)
                }
            })?;
            entries.get_mut(i)
        });
        let entry = match entry {
            Some(entry) => {
                if entry.node.is_none() {
                    entry.node = node;
                }
                entry
            }
            None => {
                let (progress, view) = watch::channel(None);
                let (activity, raw) = watch::channel(None);
                start(Updates { progress, activity })?;
                let entries = sources.entry(scope.clone()).or_default();
                entries.push(Entry {
                    generation: Arc::new(()),
                    node,
                    cursors: Cursors {
                        progress: view,
                        activity: raw,
                    },
                    readers: 0,
                });
                entries.last_mut().unwrap()
            }
        };
        entry.readers += 1;
        // The templates are never polled. A clone starts with its own unseen
        // version and a single latest snapshot, also for a late joiner.
        Ok(Reader {
            sources: self.clone(),
            scope,
            generation: entry.generation.clone(),
            cursors: entry.cursors.clone(),
        })
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        let mut sources = self.sources.0.lock().unwrap_or_else(|err| err.into_inner());
        let Some(entries) = sources.get_mut(&self.scope) else {
            return;
        };
        let Some(i) = entries
            .iter()
            .position(|e| Arc::ptr_eq(&e.generation, &self.generation))
        else {
            return;
        };
        entries[i].readers -= 1;
        if entries[i].readers == 0 {
            let removed = entries.swap_remove(i);
            if entries.is_empty() {
                sources.remove(&self.scope);
            }
            drop(sources);
            // Drop the last receivers outside the lock. Sender::closed stops
            // either the pending open or the live read, never the actual job.
            drop(removed);
        }
    }
}

impl Reader {
    pub fn progress(self, stop: CancellationToken) -> BoxStream<'static, Update> {
        self.read(stop, |c| &mut c.progress)
    }

    pub fn activity(self, stop: CancellationToken) -> BoxStream<'static, Raw> {
        self.read(stop, |c| &mut c.activity)
    }

    fn read<T: Clone + Send + Sync + 'static>(
        self,
        stop: CancellationToken,
        select: fn(&mut Cursors) -> &mut watch::Receiver<Option<T>>,
    ) -> BoxStream<'static, T> {
        Box::pin(stream::unfold(
            (self, stop),
            move |(mut reader, stop)| async move {
                let receiver = select(&mut reader.cursors);
                tokio::select! { biased;
                    _ = stop.cancelled() => return None,
                    changed = receiver.changed() => changed.ok()?,
                }
                let value = receiver.borrow_and_update().clone()?;
                Some((value, (reader, stop)))
            },
        ))
    }
}
