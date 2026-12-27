//! A single stage-owned handoff of charged Weft read buffers. The foreground
//! always opens its own fixed target and probes it through the authorized source.
use super::*;
use crate::{Representation, SourceIdentity, TroveImageSession, TroveMediaBuffer, WorkPriority};

const CHUNK: u64 = weft_media::READ_BLOCK_BYTES as u64;

#[derive(uniffi::Record, Debug)]
pub struct AdjacentImageInput {
    pub receipt: ImageInputReceipt,
    pub bytes: Vec<u8>,
}

#[derive(uniffi::Record, Debug)]
pub struct ImageInputReceipt {
    pub media_generation: u64,
    pub item_id: String,
    pub hash: String,
    pub prefetched_bytes: u64,
}

#[derive(Clone)]
struct Plan {
    generation: u64,
    target: MediaOpenTarget,
}

impl Plan {
    fn matches(&self, generation: u64, target: Option<&MediaOpenTarget>) -> bool {
        self.generation.checked_add(1) == Some(generation) && target == Some(&self.target)
    }
}

pub(super) fn open_target(target: &MediaOpenTarget) -> LibraryMediaOpenTarget {
    LibraryMediaOpenTarget {
        item_id: target.file_id.clone(),
        entry_id: target
            .binding_id
            .clone()
            .unwrap_or_else(|| target.row_id.clone()),
        display_name: target.title.clone(),
        expected_hash: target.expected_hash.clone(),
        expected_size: target.expected_size,
        media_type: default_mime_for_kind(target.media_kind).into(),
    }
}

type Buffers = Vec<Arc<TroveMediaBuffer>>;

async fn read(media: &TroveLibraryMedia, target: &MediaOpenTarget) -> Result<Buffers, MediaError> {
    let session = media.media();
    let state = session.snapshot();
    if state.source.representation != Representation::Original
        || state.source.identity
            != (SourceIdentity::Cas {
                hash: target.expected_hash.clone(),
            })
        || state.source.size != target.expected_size
    {
        return Err(MediaError::SourceChanged);
    }
    let mut buffers = Vec::new();
    let mut offset = 0;
    while offset < state.source.size {
        let length = CHUNK.min(state.source.size - offset) as u32;
        let task = session.read_at(
            state.generation,
            offset,
            length,
            WorkPriority::AdjacentPrefetch,
        )?;
        let buffer = task.wait().await?;
        if buffer.length() != length {
            return Err(MediaError::Integrity);
        }
        buffers.push(buffer);
        offset += u64::from(length);
    }
    Ok(buffers)
}

pub(super) struct Slot {
    generation: u64,
    plan: watch::Sender<Option<Plan>>,
    ready: Option<Buffers>,
    closed: bool,
    suppressed: bool,
}

impl Slot {
    fn clear(&mut self) {
        self.ready = None;
        self.plan.send_replace(None);
    }

    pub(super) fn observe(&mut self, view: &MediaStageSnapshot) {
        if view.close_phase != MediaStageClosePhase::Idle {
            self.seal();
        } else if matches!(view.playback_state, PlaybackState::Error { .. }) {
            self.clear();
        } else if self.generation != view.media_generation {
            // Freeze eligibility at navigation, before native retirement or open.
            let hit = self.ready.is_some()
                && self.plan.borrow().as_ref().is_some_and(|p| {
                    p.matches(view.media_generation, view.current_target.as_ref())
                });
            if !hit {
                self.clear();
            }
            self.generation = view.media_generation;
            self.suppressed = false;
        } else {
            let superseded = self.plan.borrow().as_ref().is_some_and(|plan| {
                plan.generation == self.generation && view.next_image.as_ref() != Some(&plan.target)
            });
            if superseded {
                self.clear();
            }
        }
    }

    pub(super) fn seal(&mut self) {
        self.closed = true;
        self.clear();
    }

    fn has_candidate(&self, view: &MediaStageSnapshot) -> Result<bool, MediaError> {
        if self.closed || self.generation != view.media_generation {
            return Err(MediaError::Stale);
        }
        let hit = self.ready.is_some()
            && self
                .plan
                .borrow()
                .as_ref()
                .is_some_and(|p| p.matches(self.generation, view.current_target.as_ref()));
        Ok(hit)
    }

    fn consume(
        &mut self,
        view: &MediaStageSnapshot,
        bytes: Vec<u8>,
    ) -> Result<AdjacentImageInput, MediaError> {
        let current = view.current_target.as_ref().ok_or(MediaError::Stale)?;
        let hit = !bytes.is_empty();
        if self.has_candidate(view)? != hit {
            return Err(MediaError::Stale);
        }
        if hit && bytes.len() as u64 != current.expected_size {
            return Err(MediaError::Integrity);
        }
        self.clear();
        if let Some(target) = &view.next_image
            && !self.suppressed
            && target.expected_size > 0
            && !matches!(view.playback_state, PlaybackState::Error { .. })
        {
            self.plan.send_replace(Some(Plan {
                generation: self.generation,
                target: target.clone(),
            }));
        }
        Ok(AdjacentImageInput {
            receipt: ImageInputReceipt {
                media_generation: self.generation,
                item_id: current.file_id.clone(),
                hash: current.expected_hash.clone(),
                prefetched_bytes: bytes.len() as u64,
            },
            bytes,
        })
    }
}

pub(super) fn start(
    library: Arc<TroveLibrary>,
) -> (Arc<Mutex<Slot>>, TaskHandle<Result<(), LibraryError>>) {
    let (plan, mut rx) = watch::channel(None);
    let slot = Arc::new(Mutex::new(Slot {
        generation: 0,
        plan,
        ready: None,
        closed: false,
        suppressed: false,
    }));
    let weak = Arc::downgrade(&slot);
    let stop = library.media_stop();
    let handle = rust_runtime::spawn(async move {
        let mut result = Ok(());
        loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                changed = rx.changed() => if changed.is_err() { break; },
            }
            let plan = rx.borrow_and_update().clone();
            let Some(plan) = plan else {
                if weak.upgrade().is_none_or(|s| s.lock().unwrap().closed) {
                    break;
                }
                continue;
            };
            // Dropping the waiter cancels preflight. Library owns late resources.
            let media = tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                _ = rx.changed() => { rx.mark_changed(); continue; },
                opened = library.open_adjacent(open_target(&plan.target)) => match opened {
                    Ok(media) => media,
                    Err(_) => continue,
                },
            };
            let admission = rx.clone();
            let fill = async {
                let Ok(buffers) = read(&media, &plan.target).await else {
                    return;
                };
                {
                    let Some(slot) = weak.upgrade() else { return };
                    let mut slot = slot.lock().unwrap();
                    if !matches!(admission.has_changed(), Ok(false)) {
                        return;
                    }
                    slot.ready = Some(buffers);
                }
                std::future::pending::<()>().await;
            };
            tokio::select! {
                biased;
                _ = stop.cancelled() => {},
                _ = rx.changed() => rx.mark_changed(),
                _ = fill => {},
            }
            if let Some(slot) = weak.upgrade() {
                slot.lock().unwrap().ready = None;
            }
            if let Err(error) = media.close().await {
                result = Err(error);
            }
        }
        result
    });
    (slot, handle)
}

pub(super) fn discard_slot(slot: &Arc<Mutex<Slot>>) {
    let mut slot = slot.lock().unwrap_or_else(|e| e.into_inner());
    slot.suppressed = true;
    slot.clear();
}

pub(super) fn slot_ready(slot: &Arc<Mutex<Slot>>) -> bool {
    slot.lock().unwrap_or_else(|e| e.into_inner()).ready.is_some()
}

pub(super) fn image_input_target_for_stage(
    view: MediaStageSnapshot,
    active_media: &ActiveStageMedia,
    library_closed: bool,
    image: &TroveImageSession,
) -> Result<(MediaStageSnapshot, Arc<TroveLibraryMedia>), MediaError> {
    let media = active_media
        .lock()
        .map_err(|_| MediaError::Worker)?
        .as_ref()
        .filter(|(generation, _)| *generation == view.media_generation)
        .map(|(_, media)| media.clone())
        .ok_or(MediaError::Stale)?;
    let state = image.snapshot();
    let target = view.current_target.as_ref().ok_or(MediaError::Stale)?;
    let info = media.info();
    if !Arc::ptr_eq(&media.media(), &image.media)
        || info.item_id != target.file_id
        || info.file.hash != target.expected_hash
        || info.file.size != target.expected_size
        || state.phase != crate::ImagePhase::AwaitingMetadata
        || state.header.is_none()
        || state.error.is_some()
        || state.source.representation != Representation::Original
        || state.source_generation != image.media.snapshot().generation
        || library_closed
    {
        return Err(MediaError::Stale);
    }
    Ok((view, media))
}

pub(super) async fn take_adjacent_for_stage(
    current_view: impl Fn() -> Result<MediaStageSnapshot, MediaError>,
    active_media: &ActiveStageMedia,
    adjacent: &Arc<Mutex<Slot>>,
    library_closed: impl Fn() -> bool,
    image: Arc<TroveImageSession>,
) -> Result<AdjacentImageInput, MediaError> {
    let (view, media) =
        image_input_target_for_stage(current_view()?, active_media, library_closed(), &image)?;
    let lease = image.claim_adjacent_input()?;
    lease.ensure_current()?;
    let admission = {
        let mut slot = adjacent.lock().map_err(|_| MediaError::Worker)?;
        if !slot.has_candidate(&view)? {
            return slot.consume(&view, Vec::new());
        }
        slot.plan.subscribe()
    };
    let target = view.current_target.as_ref().ok_or(MediaError::Stale)?;
    let cancel = lease.cancellation()?;
    let generation = lease.generation()?;
    let mut changed = admission.clone();
    let size = usize::try_from(target.expected_size).map_err(|_| MediaError::InvalidInput)?;
    let mut bytes = Vec::with_capacity(size);
    for offset in (0..size).step_by(CHUNK as usize) {
        let outcome = tokio::select! {
            biased;
            _ = changed.changed() => break,
            result = media.authorize_image_block(generation, offset as u64, &cancel.inner) => result,
        };
        let mut slot = adjacent.lock().map_err(|_| MediaError::Worker)?;
        if let Err(error) = outcome {
            if matches!(admission.has_changed(), Ok(false)) {
                slot.clear();
            }
            return Err(error);
        }
        if !matches!(admission.has_changed(), Ok(false)) {
            break;
        }
        let buffer = slot
            .ready
            .as_ref()
            .and_then(|buffers| buffers.get(offset / CHUNK as usize))
            .ok_or(MediaError::Stale)?;
        bytes.resize(size.min(offset + CHUNK as usize), 0);
        buffer.copy_into(&mut bytes[offset..])?;
    }
    let (current, active) =
        image_input_target_for_stage(current_view()?, active_media, library_closed(), &image)?;
    let mut slot = adjacent.lock().map_err(|_| MediaError::Worker)?;
    if !Arc::ptr_eq(&media, &active) {
        return Err(MediaError::Stale);
    }
    lease.ensure_current()?;
    if !matches!(admission.has_changed(), Ok(false)) {
        if slot.suppressed {
            return slot.consume(&current, Vec::new());
        }
        return Err(MediaError::Stale);
    }
    slot.consume(&current, bytes)
}

#[uniffi::export]
impl TroveUiMediaStage {
    pub fn discard_adjacent_image(&self) {
        discard_slot(&self.adjacent);
    }
}

#[cfg_attr(not(feature = "owned-byte-bindings"), uniffi::export)]
impl TroveUiMediaStage {
    /// Only return a complete authorized input. The caller retains the input
    /// lease through decoding, including the transient FFI copy.
    pub async fn take_adjacent_image(
        &self,
        image: Arc<TroveImageSession>,
    ) -> Result<AdjacentImageInput, MediaError> {
        take_adjacent_for_stage(
            || {
                self.session
                    .current_view()
                    .map_err(|_| MediaError::Closed)
            },
            &self.active_media,
            &self.adjacent,
            || self.coordinator.library.is_closed(),
            image,
        )
        .await
    }
}

impl TroveUiMediaStage {
    /// Diagnostic only. Readiness is never evidence of input consumption.
    pub fn adjacent_image_ready(&self) -> bool {
        slot_ready(&self.adjacent)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use trove_ui::{MediaSequence, WorkMediaGroup};

    fn image(id: &str) -> MediaOpenTarget {
        MediaOpenTarget {
            session_id: "view".into(),
            query_generation: 4,
            row_id: id.into(),
            title: id.into(),
            work_id: None,
            artifact_id: None,
            binding_id: None,
            file_id: id.into(),
            expected_hash: id.repeat(64),
            expected_size: 10,
            alias_occurrence: None,
            media_kind: MediaItemKind::Image,
        }
    }

    #[test]
    fn next_image_follows_navigation_across_empty_groups_without_skipping_video() {
        let group = |id: &str, members| WorkMediaGroup {
            work_id: id.into(),
            title: id.into(),
            rating100: None,
            members,
        };
        let mut video = image("c");
        video.media_kind = MediaItemKind::Video;
        let mut store = Store::new(MediaStageSession::new("images"));
        let first = store
            .send(MediaStageIntent::OpenSequence {
                sequence: MediaSequence::Works {
                    groups: vec![
                        group("one", vec![image("a")]),
                        group("empty", vec![]),
                        group("two", vec![image("b"), video, image("d")]),
                    ],
                },
                group_index: 0,
                member_index: 0,
            })
            .view;
        assert_eq!(first.next_image, Some(image("b")));
        let second = store.send(MediaStageIntent::NavigateNextItem).view;
        assert_eq!(second.current_target, first.next_image);
        assert!(second.next_image.is_none());
    }

    #[test]
    fn adjacent_receipt_requires_exact_version_occurrence_and_generation() {
        let plan = Plan {
            generation: 5,
            target: image("b"),
        };
        assert!(plan.matches(6, Some(&plan.target)));
        assert!(!plan.matches(7, Some(&plan.target)));
        for changed in [
            MediaOpenTarget {
                expected_hash: "c".repeat(64),
                ..image("b")
            },
            MediaOpenTarget {
                expected_size: 11,
                ..image("b")
            },
            MediaOpenTarget {
                query_generation: 5,
                ..image("b")
            },
            MediaOpenTarget {
                alias_occurrence: Some("other".into()),
                ..image("b")
            },
            MediaOpenTarget {
                file_id: "other".into(),
                ..image("b")
            },
        ] {
            assert!(!plan.matches(6, Some(&changed)));
        }
    }
}
