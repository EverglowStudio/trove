//! The selected-file strip has platform File/URL capabilities, independent of
//! Library entries, publication proofs and the Library's shared media slots.
//! Only visible positions and platform image hints enter the rule.

use rust_state::{Context, Effect, Feature, Input, Store, TaskId};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

const PAGE_SIZE: u32 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Record)]
pub struct FileThumbnailPage {
    pub index: u32,
    pub page_count: u32,
    pub start: u32,
    pub end: u32,
}

/// A half-open range into the platform's selection, clamped after replacement.
#[uniffi::export]
pub fn file_thumbnail_page(total: u32, page: u32) -> FileThumbnailPage {
    let page_count = total.div_ceil(PAGE_SIZE).max(1);
    let index = page.min(page_count - 1);
    let start = index * PAGE_SIZE;
    FileThumbnailPage {
        index,
        page_count,
        start,
        end: start.saturating_add(PAGE_SIZE).min(total),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Enum)]
pub enum FileThumbnailAction {
    Drain,
    Open { slot: u32 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, uniffi::Record)]
pub struct FileThumbnailTask {
    pub id: u64,
    pub action: FileThumbnailAction,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Intent {
    Show(Vec<bool>),
    Close,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Window {
    slots: VecDeque<u32>,
    opening: Option<TaskId>,
    draining: bool,
    closed: bool,
}

impl Feature for Window {
    const SCHEMA: &'static str = "trove.file-thumbnails.v1";
    type Intent = Intent;
    type Work = FileThumbnailAction;
    type Reply = ();
    type View = ();
    type Fact = ();
    type Metric = ();

    fn view(&self) {}

    fn reduce(&mut self, input: &Input<Intent, ()>, cx: &mut Context<Self::Work, ()>) {
        match input {
            Input::Send(_) if self.closed => {}
            Input::Send(intent) => {
                self.slots.clear();
                match intent {
                    Intent::Show(images) => {
                        // A movie occupies a visible row too. Never pull in the next page.
                        self.slots.extend(
                            images
                                .iter()
                                .take(PAGE_SIZE as usize)
                                .enumerate()
                                .filter_map(|(slot, image)| image.then_some(slot as u32)),
                        );
                    }
                    Intent::Close => self.closed = true,
                }
                cx.cancel_slot(&mut self.opening);
                // Replacements during a drain coalesce. Never cancel a real cleanup.
                if !self.draining {
                    self.draining = true;
                    cx.run(FileThumbnailAction::Drain);
                }
            }
            Input::Receive { .. } => {
                self.draining = false;
                self.opening = self
                    .slots
                    .pop_front()
                    .map(|slot| cx.run(FileThumbnailAction::Open { slot }));
            }
        }
    }
}

struct Handoff {
    store: Store<Window>,
    issued: Option<TaskId>,
    deferred: Option<FileThumbnailTask>,
}

impl Handoff {
    fn dispatch(&mut self, input: Input<Intent, ()>) -> Option<FileThumbnailTask> {
        if let Input::Receive { id, .. } = input {
            if self.issued != Some(id) {
                return None;
            }
            self.issued = None;
        }
        for effect in self.store.dispatch(input).step.effects {
            match effect {
                Effect::Run { id, work } => {
                    self.deferred = Some(FileThumbnailTask { id, action: work });
                }
                Effect::Cancel { id } => {
                    // A cancelled file open can still return a live source. Its owner
                    // must close it before the pending drain can start.
                    debug_assert_eq!(self.issued, Some(id));
                }
            }
        }
        if self.issued.is_some() {
            return None;
        }
        let task = self.deferred.take()?;
        self.issued = Some(task.id);
        Some(task)
    }
}

/// One serial executor per strip. Every returned task must be finished on this
/// owner, including failed or cancelled opens. None leaves an existing task alone.
#[derive(uniffi::Object)]
pub struct TroveFileThumbnails {
    handoff: Mutex<Handoff>,
}

#[uniffi::export]
impl TroveFileThumbnails {
    #[uniffi::constructor]
    pub fn open() -> Arc<Self> {
        Arc::new(Self {
            handoff: Mutex::new(Handoff {
                store: Store::new(Window::default()),
                issued: None,
                deferred: None,
            }),
        })
    }

    /// Invalidate old opens synchronously. Empty input withdraws a reusable page.
    pub fn show(&self, images: Vec<bool>) -> Option<FileThumbnailTask> {
        self.handoff
            .lock()
            .unwrap()
            .dispatch(Input::Send(Intent::Show(images)))
    }

    /// Check immediately before attaching a platform surface, after any await.
    pub fn is_current(&self, id: u64) -> bool {
        self.handoff.lock().unwrap().store.state().opening == Some(id)
    }

    /// Acknowledge the actual platform handoff, after releasing stale resources.
    pub fn finish(&self, id: u64) -> Option<FileThumbnailTask> {
        self.handoff
            .lock()
            .unwrap()
            .dispatch(Input::Receive { id, reply: () })
    }

    /// Retire permanently. The executor joins its outstanding task and final drain.
    pub fn begin_close(&self) -> Option<FileThumbnailTask> {
        self.handoff
            .lock()
            .unwrap()
            .dispatch(Input::Send(Intent::Close))
    }
}

#[cfg(test)]
mod tests;
