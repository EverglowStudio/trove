//! The selected-file strip has platform File/URL capabilities, independent of
//! Library entries, publication proofs and the Library's shared media slots.
//! Only visible positions and platform image hints enter the rule.

use rust_state::{Context, Effect, Feature, Hub, Input, TaskId};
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
    ReleaseCancelledOpen { id: TaskId, slot: u32 },
    Close,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Completion {
    OpenFinished { slot: u32 },
    Drained,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Window {
    slots: VecDeque<u32>,
    retired: Option<(TaskId, u32)>,
    current: Option<FileThumbnailTask>,
    closed: bool,
}

impl Window {
    fn drain(&mut self, cx: &mut Context<FileThumbnailAction, ()>) {
        let action = FileThumbnailAction::Drain;
        self.current = Some(FileThumbnailTask {
            id: cx.run(action),
            action,
        });
    }
}

impl Feature for Window {
    const SCHEMA: &'static str = "trove.file-thumbnails.v2";
    type Intent = Intent;
    type Work = FileThumbnailAction;
    type Reply = Completion;
    type ExpectedReply = Completion;
    type View = Option<FileThumbnailTask>;
    type Fact = ();
    type Metric = ();

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        match *work {
            FileThumbnailAction::Open { slot } => Completion::OpenFinished { slot },
            FileThumbnailAction::Drain => Completion::Drained,
        }
    }

    fn accepts(&self, id: TaskId, expected: &Completion, reply: &Completion) -> bool {
        expected == reply && self.current.is_some_and(|task| task.id == id)
    }

    fn view(&self) -> Self::View {
        self.current
    }

    fn reduce(&mut self, input: &Input<Intent, Completion>, cx: &mut Context<Self::Work, ()>) {
        match input {
            Input::Send(Intent::ReleaseCancelledOpen { id, slot }) => {
                if self.retired == Some((*id, *slot)) && cx.drained(*id) {
                    self.retired = None;
                    self.drain(cx);
                }
            }
            Input::Send(_) if self.closed => {}
            Input::Send(intent) => {
                self.slots.clear();
                if let Intent::Show(images) = intent {
                    // Non-images occupy visible positions too.
                    self.slots.extend(
                        images
                            .iter()
                            .take(PAGE_SIZE as usize)
                            .enumerate()
                            .filter_map(|(slot, image)| image.then_some(slot as u32)),
                    );
                } else {
                    self.closed = true;
                }
                if let Some(FileThumbnailTask {
                    id,
                    action: FileThumbnailAction::Open { slot },
                }) = self.current
                {
                    // The platform must dispose a late source before the next drain can run.
                    self.current = None;
                    self.retired = Some((id, slot));
                    cx.drain(id);
                } else if self.current.is_none() && self.retired.is_none() {
                    self.drain(cx);
                }
            }
            Input::Receive { .. } => {
                self.current = self.slots.pop_front().map(|slot| {
                    let action = FileThumbnailAction::Open { slot };
                    FileThumbnailTask {
                        id: cx.run(action),
                        action,
                    }
                });
            }
        }
    }
}

/// A strip has a single serial platform executor. Every returned task must
/// finish after its platform resources have been transferred or released.
#[derive(uniffi::Object)]
pub struct TroveFileThumbnails {
    hub: Mutex<Hub<Window>>,
}

fn advance(hub: &mut Hub<Window>, input: Input<Intent, Completion>) -> Option<FileThumbnailTask> {
    let batch = hub.apply(input, 0);
    batch
        .step
        .effects
        .into_iter()
        .find_map(|effect| match effect {
            Effect::Run { id, work } => Some(FileThumbnailTask { id, action: work }),
            Effect::Cancel { .. } | Effect::Notify { .. } => None,
        })
}

#[uniffi::export]
impl TroveFileThumbnails {
    #[uniffi::constructor]
    pub fn open() -> Arc<Self> {
        Arc::new(Self {
            hub: Mutex::new(Hub::new(Window::default())),
        })
    }

    pub fn show(&self, images: Vec<bool>) -> Option<FileThumbnailTask> {
        advance(
            &mut self.hub.lock().unwrap(),
            Input::Send(Intent::Show(images)),
        )
    }

    pub fn is_current(&self, id: u64) -> bool {
        matches!(self.hub.lock().unwrap().view(), Some(FileThumbnailTask { id: current, action: FileThumbnailAction::Open { .. } }) if *current == id)
    }

    /// Called after an open completes, including failures and cancelled opens.
    pub fn finish_open(&self, id: u64, slot: u32) -> Option<FileThumbnailTask> {
        let mut hub = self.hub.lock().unwrap();
        let input = if hub.draining().contains(&id) {
            Input::Send(Intent::ReleaseCancelledOpen { id, slot })
        } else {
            Input::Receive {
                id,
                reply: Completion::OpenFinished { slot },
            }
        };
        advance(&mut hub, input)
    }

    pub fn finish_drain(&self, id: u64) -> Option<FileThumbnailTask> {
        advance(
            &mut self.hub.lock().unwrap(),
            Input::Receive {
                id,
                reply: Completion::Drained,
            },
        )
    }

    pub fn begin_close(&self) -> Option<FileThumbnailTask> {
        advance(&mut self.hub.lock().unwrap(), Input::Send(Intent::Close))
    }
}

#[cfg(test)]
mod tests;
