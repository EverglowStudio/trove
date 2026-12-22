//! One directory, one live cursor and one outstanding read. No storage handles live here.
use super::{
    LIBRARY_PAGE_SIZE, LibraryEntry, LibraryError, LibraryFile, LibraryMetric,
    LibraryThumbnailsView, LibraryView,
};
use rust_state::{Context, Feature, Input, Step, TaskId};
use weft_core::items::ItemSpaceState;

type Result<T> = std::result::Result<T, LibraryError>;
type Decisions<'a> = Context<'a, Query, Fact>;
pub(super) type Rows = Vec<(u64, Result<LibraryEntry>)>;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Page {
    pub revision: u64,
    pub parent_item_id: Option<String>,
    pub entries: Vec<LibraryEntry>,
    pub through: String,
    pub has_more: bool,
    pub loading: bool,
    pub closing: bool,
    pub closed: bool,
    pub error: Option<LibraryError>,
}

impl Page {
    pub fn with_thumbnails(self, thumbnails: LibraryThumbnailsView) -> LibraryView {
        LibraryView {
            revision: self.revision,
            thumbnails,
            parent_item_id: self.parent_item_id,
            entries: self.entries,
            through: self.through,
            has_more: self.has_more,
            loading: self.loading,
            closing: self.closing,
            closed: self.closed,
            error: self.error,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Directory {
    pub page: Page,
    pub navigation_epoch: u64,
    pub selection_id: u64,
    pub generation: u64,
    pub validate: bool,
    pub pending: bool,
    stamp: Option<ItemSpaceState>,
    observed: Option<ItemSpaceState>,
    read: Option<TaskId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Navigation {
    Show(Option<String>),
    Refresh,
    Next,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Target {
    Item { id: String, hash: String, size: u64 },
    Entry(LibraryEntry),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Original {
    pub revision: u64,
    pub item: String,
    pub entry: Option<String>,
    pub file: LibraryFile,
    pub owned_original: bool,
    pub closed: bool,
    pub registered: bool,
    pub previous_drained: bool,
    /// True when opened directly via `open_media_target` (independent of legacy directory page).
    pub target_validated: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Intent {
    Navigate(Navigation),
    Changed(ItemSpaceState),
    Conflict(u64),
    Validate,
    Select(Original),
    Close(Option<LibraryError>),
    Closed(Option<LibraryError>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    First,
    Next,
    Proof,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Query {
    Children {
        parent: Option<String>,
        after: String,
        expected: Option<ItemSpaceState>,
    },
    Window {
        parent: Option<String>,
        anchor: Option<LibraryEntry>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Cursor {
    First {
        parent: Option<String>,
    },
    Next {
        parent: Option<String>,
        after: String,
    },
    Window {
        parent: Option<String>,
        anchor: Option<(String, Option<String>)>,
    },
}

impl Cursor {
    fn kind(&self) -> Kind {
        match self {
            Self::Window { .. } => Kind::Proof,
            Self::First { .. } => Kind::First,
            Self::Next { .. } => Kind::Next,
        }
    }
}

impl Query {
    pub fn cursor(&self) -> Cursor {
        match self {
            Self::Children {
                parent,
                expected: None,
                ..
            } => Cursor::First {
                parent: parent.clone(),
            },
            Self::Children {
                parent,
                after,
                expected: Some(_),
            } => Cursor::Next {
                parent: parent.clone(),
                after: after.clone(),
            },
            Self::Window { parent, anchor } => Cursor::Window {
                parent: parent.clone(),
                anchor: anchor
                    .as_ref()
                    .map(|row| (row.item_id.clone(), row.entry_id.clone())),
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Read {
    pub cursor: Cursor,
    pub result: Result<Loaded>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Loaded {
    pub entries: Vec<LibraryEntry>,
    pub through: String,
    pub has_more: bool,
    pub stamp: ItemSpaceState,
    pub rows: Rows,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Fact {
    Invalidate(Option<LibraryError>),
    SourceChanged,
    Rows(Result<Rows>),
    Selected,
    Loaded,
    Rejected(LibraryError),
}

pub(super) fn same_stamp(a: &ItemSpaceState, b: &ItemSpaceState) -> bool {
    a.epoch == b.epoch && a.change_head == b.change_head && a.applied_version == b.applied_version
}

impl Directory {
    pub fn ensure_open(&self) -> Result<()> {
        if self.page.closing {
            Err(LibraryError::Closed)
        } else {
            Ok(())
        }
    }

    pub fn ready(&self) -> Result<()> {
        self.ensure_open()?;
        if self.pending || self.page.loading {
            Err(LibraryError::NotReady)
        } else {
            Ok(())
        }
    }

    pub fn current(&self, revision: u64) -> Result<()> {
        self.ensure_open()?;
        if self.page.revision != revision {
            Err(LibraryError::Cancelled)
        } else {
            Ok(())
        }
    }

    pub fn visible(&self, revision: u64, entries: &[LibraryEntry]) -> Result<()> {
        self.ready()?;
        if self.page.revision != revision
            || entries.iter().any(|row| !self.page.entries.contains(row))
        {
            return Err(LibraryError::VersionChanged);
        }
        Ok(())
    }

    pub fn resolve(&self, target: &Target) -> Result<LibraryEntry> {
        self.ready()?;
        let mut rows = self.page.entries.iter().filter(|row| match target {
            Target::Entry(entry) => *row == entry,
            Target::Item { id, hash, size } => {
                row.item_id == *id
                    && row
                        .file
                        .as_ref()
                        .is_some_and(|file| file.hash == *hash && file.size == *size)
            }
        });
        let entry = rows.next().ok_or(LibraryError::VersionChanged)?;
        // An Item may name multiple distinct aliases on this page.
        if rows.next().is_some() || entry.file.is_none() {
            return Err(LibraryError::InvalidInput);
        }
        Ok(entry.clone())
    }

    fn select(&mut self, original: &Original) -> Result<()> {
        if original.target_validated {
            self.ensure_open()?;
        } else {
            self.ready()?;
        }
        if !original.owned_original {
            return Err(LibraryError::InvalidInput);
        }
        if original.closed {
            return Err(LibraryError::Closed);
        }
        if !original.target_validated {
            self.current(original.revision)?;
        }
        if !original.registered {
            return Err(LibraryError::Cancelled);
        }
        if !original.target_validated
            && !self.page.entries.iter().any(|row| {
                row.item_id == original.item
                    && row.entry_id == original.entry
                    && row.file.as_ref() == Some(&original.file)
            })
        {
            return Err(LibraryError::VersionChanged);
        }
        if !original.previous_drained {
            return Err(LibraryError::Busy);
        }
        self.selection_id = self
            .selection_id
            .checked_add(1)
            .ok_or(LibraryError::Worker)?;
        Ok(())
    }

    fn cancel(&mut self, cx: &mut Decisions<'_>) {
        cx.cancel_slot(&mut self.read);
    }

    pub fn admit(&self, navigation: &Navigation) -> Result<()> {
        if let Navigation::Show(Some(id)) = navigation
            && (id.is_empty() || id.len() > 128)
        {
            return Err(LibraryError::InvalidInput);
        }
        if navigation == &Navigation::Next {
            self.ready()?;
            if !self.page.has_more {
                return Err(LibraryError::Busy);
            }
            Ok(())
        } else {
            self.ensure_open()
        }
    }

    fn navigate(&mut self, navigation: &Navigation, cx: &mut Decisions<'_>) -> Result<()> {
        self.admit(navigation)?;
        let next = navigation == &Navigation::Next;
        let revision = self
            .page
            .revision
            .checked_add(1)
            .ok_or(LibraryError::Worker)?;
        let epoch = self
            .navigation_epoch
            .checked_add(1)
            .ok_or(LibraryError::Worker)?;
        self.cancel(cx);
        // Next retains the current page, anchor and selection until its namespace proof succeeds.
        if !next {
            self.navigation_epoch = epoch;
            self.generation = self.generation.saturating_add(1);
            if let Navigation::Show(parent) = navigation {
                self.page.parent_item_id.clone_from(parent);
            }
            self.page.revision = revision;
            self.page.entries.clear();
            self.page.through.clear();
            self.page.has_more = false;
            self.page.error = None;
            cx.fact(Fact::Invalidate(Some(LibraryError::Cancelled)));
        }
        self.page.loading = true;
        self.pending = true;
        self.validate = false;
        cx.run_latest(
            &mut self.read,
            Query::Children {
                parent: self.page.parent_item_id.clone(),
                after: self.page.through.clone(),
                expected: if next { self.stamp.clone() } else { None },
            },
        );
        Ok(())
    }

    fn mark_pending(&mut self, cx: &mut Decisions<'_>) {
        self.cancel(cx);
        self.generation = self.generation.saturating_add(1);
        self.validate = true;
        self.pending = true;
        self.page.loading = true;
        self.page.through.clear();
        self.page.has_more = false;
        self.page.error = None;
    }

    fn loaded(&mut self, reply: &Read, cx: &mut Decisions<'_>) -> Result<()> {
        self.read = None;
        let kind = reply.cursor.kind();
        let page = reply.result.as_ref().map_err(|e| *e).and_then(|page| {
            if page.entries.len() > LIBRARY_PAGE_SIZE as usize {
                Err(LibraryError::Integrity)
            } else if kind != Kind::First && self.page.revision == u64::MAX {
                Err(LibraryError::Worker)
            } else {
                Ok(page)
            }
        });
        let loaded = match page {
            Ok(page) => page,
            Err(error) => {
                self.page.loading = error == LibraryError::NotReady;
                self.validate = self.page.loading;
                self.page.through.clear();
                self.page.has_more = false;
                if kind != Kind::Proof || !self.validate {
                    self.page.error = Some(error);
                }
                if kind == Kind::Proof && !self.validate {
                    cx.fact(Fact::Rows(Err(error)));
                }
                return Err(error);
            }
        };
        if kind == Kind::Next {
            self.navigation_epoch += 1;
            cx.fact(Fact::Invalidate(Some(LibraryError::Cancelled)));
        }
        if kind != Kind::First {
            self.page.revision += 1;
        }
        self.page.entries.clone_from(&loaded.entries);
        self.page.through.clone_from(&loaded.through);
        self.page.has_more = loaded.has_more;
        self.page.loading = false;
        self.page.error = None;
        self.pending = false;
        self.stamp = Some(loaded.stamp.clone());
        if kind == Kind::Proof {
            cx.fact(Fact::Rows(Ok(loaded.rows.clone())));
        }
        cx.fact(Fact::Loaded);
        Ok(())
    }
}

impl Feature for Directory {
    type Intent = Intent;
    type Reply = Read;
    type ExpectedReply = Cursor;

    fn expected(work: &Query) -> Cursor {
        work.cursor()
    }

    fn accepts(&self, id: TaskId, expected: &Cursor, reply: &Read) -> bool {
        self.read == Some(id)
            && expected == &reply.cursor
            && (expected.kind() != Kind::Next
                || reply.result.as_ref().ok().is_none_or(|loaded| {
                    self.stamp
                        .as_ref()
                        .is_some_and(|stamp| same_stamp(stamp, &loaded.stamp))
                }))
    }
    type Work = Query;
    type Fact = Fact;
    type View = Page;
    type Metric = LibraryMetric;
    const SCHEMA: &'static str = "trove.library.directory.v2";

    fn view(&self) -> Page {
        self.page.clone()
    }

    fn metrics(
        &self,
        _: &Input<Intent, Self::Reply>,
        step: &Step<Query, Fact>,
    ) -> Vec<LibraryMetric> {
        step.facts
            .iter()
            .filter_map(|fact| match fact {
                Fact::Loaded => Some(LibraryMetric::PageLoaded),
                Fact::Selected => Some(LibraryMetric::ImageSelected),
                _ => None,
            })
            .collect()
    }

    fn reduce(&mut self, input: &Input<Intent, Self::Reply>, cx: &mut Decisions<'_>) {
        use Input::{Receive, Send};
        let result = match input {
            Receive { reply, .. } => self.loaded(reply, cx),
            Send(Intent::Navigate(nav)) => self.navigate(nav, cx),
            Send(Intent::Select(original)) => {
                self.select(original).map(|()| cx.fact(Fact::Selected))
            }
            Send(Intent::Changed(stamp)) => {
                if !self.page.closing && self.observed.as_ref() != Some(stamp) {
                    let refresh = self.observed.replace(stamp.clone()).is_some();
                    if refresh
                        && self.stamp.as_ref().is_none_or(|old| {
                            old.epoch != stamp.epoch
                                || old.change_head < stamp.change_head
                                || old.change_head == stamp.change_head && !same_stamp(old, stamp)
                        })
                    {
                        self.mark_pending(cx);
                        cx.fact(Fact::SourceChanged);
                    }
                }
                Ok(())
            }
            Send(Intent::Conflict(revision)) => {
                if self.current(*revision).is_ok() {
                    self.mark_pending(cx);
                }
                Ok(())
            }
            Send(Intent::Validate) => {
                if !self.page.closing && self.validate {
                    self.validate = false;
                    cx.run_latest(
                        &mut self.read,
                        Query::Window {
                            parent: self.page.parent_item_id.clone(),
                            anchor: self.page.entries.first().cloned(),
                        },
                    );
                }
                Ok(())
            }
            Send(Intent::Close(error) | Intent::Closed(error)) => {
                if !self.page.closing {
                    self.cancel(cx);
                    self.navigation_epoch = self.navigation_epoch.saturating_add(1);
                    self.page.closing = true;
                    self.page.loading = false;
                    self.validate = false;
                    cx.fact(Fact::Invalidate(*error));
                }
                if matches!(input, Send(Intent::Closed(_))) {
                    self.page.closed = true;
                    self.page.error = *error;
                } else if error.is_some() {
                    self.page.error = *error;
                }
                Ok(())
            }
        };
        if let Err(error) = result {
            cx.fact(Fact::Rejected(error));
        }
    }
}

#[cfg(test)]
mod tests;
