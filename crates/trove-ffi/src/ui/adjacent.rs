//! Stage-owned handoffs of charged Weft read buffers. The foreground
//! always opens its own fixed target and probes it through the authorized source.
use super::*;
use crate::library::runtime::Prefetch;
use crate::{Representation, SourceIdentity, TroveImageSession, TroveMediaBuffer, WorkPriority};
use futures::StreamExt;
use weft_media::images::MAX_IMAGE_INPUT_BYTES;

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
    signal: watch::Sender<Prefetch>,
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

async fn read(
    session: &crate::TroveMediaSession,
    target: &MediaOpenTarget,
) -> Result<Option<Buffers>, MediaError> {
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
    // Warm the shared file cache for range previews. Never transfer a
    // partial input or keep its session pinned for a future viewport.
    let end = state.source.size.min(MAX_IMAGE_INPUT_BYTES);
    let mut buffers = (end == state.source.size).then(Vec::new);
    let mut reads = futures::stream::iter((0..end).step_by(CHUNK as usize))
        .map(|offset| async move {
            let length = CHUNK.min(end - offset) as u32;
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
            Ok(buffer)
        })
        .buffered(weft_media::MAX_PREFETCH_IN_FLIGHT);
    while let Some(result) = reads.next().await {
        let buffer = result?;
        if let Some(all) = &mut buffers {
            all.push(buffer);
        }
    }
    Ok(buffers)
}

struct Candidate {
    plan: watch::Sender<Option<Plan>>,
    ready: Option<Buffers>,
}

impl Candidate {
    fn clear(&mut self) {
        self.ready = None;
        self.plan.send_replace(None);
    }

    fn matching(&self, view: &MediaStageSnapshot) -> Option<watch::Sender<Prefetch>> {
        self.ready.as_ref()?;
        self.plan
            .borrow()
            .as_ref()
            .filter(|plan| plan.matches(view.media_generation, view.current_target.as_ref()))
            .map(|plan| plan.signal.clone())
    }
}

pub(super) struct Slot {
    generation: u64,
    candidates: [Candidate; 2],
    closed: bool,
    suppressed: bool,
    consumed: bool,
}

impl Slot {
    fn new() -> Self {
        Self {
            generation: 0,
            candidates: std::array::from_fn(|_| Candidate {
                plan: watch::channel(None).0,
                ready: None,
            }),
            closed: false,
            suppressed: false,
            consumed: false,
        }
    }

    fn clear(&mut self) {
        for candidate in &mut self.candidates {
            candidate.clear();
        }
    }

    fn schedule(&mut self, view: &MediaStageSnapshot) {
        if self.closed
            || self.suppressed
            || matches!(view.playback_state, PlaybackState::Error { .. })
        {
            return;
        }
        let targets = [view.next_image.as_ref(), view.previous_image.as_ref()];
        for (candidate, target) in self.candidates.iter_mut().zip(targets) {
            let target = target.filter(|t| t.expected_size > 0);
            let unchanged = match (&*candidate.plan.borrow(), target) {
                (Some(plan), Some(target)) => {
                    plan.generation == self.generation && &plan.target == target
                }
                (None, None) => true,
                _ => false,
            };
            if !unchanged {
                candidate.ready = None;
                candidate.plan.send_replace(target.map(|target| Plan {
                    signal: watch::channel(Prefetch::Pending).0,
                    generation: self.generation,
                    target: target.clone(),
                }));
            }
        }
    }

    pub(super) fn observe(&mut self, view: &MediaStageSnapshot) {
        if view.close_phase != MediaStageClosePhase::Idle {
            self.seal();
        } else if matches!(view.playback_state, PlaybackState::Error { .. }) {
            self.clear();
        } else if self.generation != view.media_generation {
            // Freeze one completed handoff before retiring the old foreground.
            let mut retained = false;
            for candidate in &mut self.candidates {
                if !retained
                    && candidate.matching(view).is_some_and(|signal| {
                        signal.send_if_modified(|phase| phase.transition(Prefetch::Claimed))
                    })
                {
                    retained = true;
                } else {
                    candidate.clear();
                }
            }
            self.generation = view.media_generation;
            self.suppressed = false;
            self.consumed = false;
        } else if self.consumed {
            // Direct opens can acquire their sequence after the foreground input.
            self.schedule(view);
        }
    }

    pub(super) fn seal(&mut self) {
        self.closed = true;
        self.clear();
    }

    fn candidate(&self, view: &MediaStageSnapshot) -> Result<Option<usize>, MediaError> {
        if self.closed || self.generation != view.media_generation {
            return Err(MediaError::Stale);
        }
        Ok(self
            .candidates
            .iter()
            .position(|candidate| candidate.matching(view).is_some()))
    }

    fn consume(
        &mut self,
        view: &MediaStageSnapshot,
        bytes: Vec<u8>,
    ) -> Result<AdjacentImageInput, MediaError> {
        let current = view.current_target.as_ref().ok_or(MediaError::Stale)?;
        let hit = !bytes.is_empty();
        if self.candidate(view)?.is_some() != hit {
            return Err(MediaError::Stale);
        }
        if hit && bytes.len() as u64 != current.expected_size {
            return Err(MediaError::Integrity);
        }
        self.consumed = true;
        self.schedule(view);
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
    let slot = Arc::new(Mutex::new(Slot::new()));
    let [next, previous] = slot
        .lock()
        .unwrap()
        .candidates
        .each_ref()
        .map(|c| c.plan.subscribe());
    let weak = Arc::downgrade(&slot);
    let handle = rust_runtime::spawn(async move {
        // Always drain both workers, even when one media close fails.
        let (next, previous) = tokio::join!(
            run(&library, &weak, 0, next),
            run(&library, &weak, 1, previous),
        );
        next.and(previous)
    });
    (slot, handle)
}

async fn run(
    library: &TroveLibrary,
    weak: &std::sync::Weak<Mutex<Slot>>,
    index: usize,
    mut rx: watch::Receiver<Option<Plan>>,
) -> Result<(), LibraryError> {
    let stop = library.media_stop();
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
            opened = library.open_adjacent(open_target(&plan.target), plan.signal.clone()) => match opened {
                Ok(media) => media,
                Err(_) => continue,
            },
        };
        let mut pressure = plan.signal.subscribe();
        let admission = rx.clone();
        let fill = async {
            let Ok(Some(buffers)) = read(&media.media(), &plan.target).await else {
                return;
            };
            {
                let Some(slot) = weak.upgrade() else { return };
                let mut slot = slot.lock().unwrap();
                if !matches!(admission.has_changed(), Ok(false)) {
                    return;
                }
                slot.candidates[index].ready = Some(buffers);
            }
            std::future::pending::<()>().await;
        };
        tokio::select! {
            biased;
            _ = stop.cancelled() => {},
            _ = rx.changed() => rx.mark_changed(),
            _ = pressure.wait_for(|phase| *phase == Prefetch::Yielding) => {},
            _ = fill => {},
        }
        if let Some(slot) = weak.upgrade() {
            slot.lock().unwrap().candidates[index].ready = None;
        }
        if let Err(error) = media.close().await {
            result = Err(error);
        }
    }
    result
}

pub(super) fn discard_slot(slot: &Arc<Mutex<Slot>>) {
    let mut slot = slot.lock().unwrap_or_else(|e| e.into_inner());
    slot.suppressed = true;
    slot.clear();
}

pub(super) fn slot_ready(slot: &Arc<Mutex<Slot>>) -> bool {
    slot.lock()
        .unwrap_or_else(|e| e.into_inner())
        .candidates
        .iter()
        .any(|c| c.ready.is_some())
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
        .filter(|(generation, _)| {
            *generation == view.media_generation
                && view.active_media_generation == Some(*generation)
        })
        .map(|(_, media)| media.clone())
        .ok_or(MediaError::Stale)?;
    let state = image.snapshot();
    let target = view.current_target.as_ref().ok_or(MediaError::Stale)?;
    let info = media.info();
    if !Arc::ptr_eq(&media.media(), &image.media)
        || info.item_id != target.file_id
        || info.file.hash != target.expected_hash
        || info.file.size != target.expected_size
        || !matches!(
            state.phase,
            crate::ImagePhase::AwaitingMetadata | crate::ImagePhase::DerivativeRequired
        )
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
    let target = view.current_target.as_ref().ok_or(MediaError::Stale)?;
    if target.expected_size > MAX_IMAGE_INPUT_BYTES {
        // Range previews always read through the current authorized source.
        return adjacent
            .lock()
            .map_err(|_| MediaError::Worker)?
            .consume(&view, Vec::new());
    }
    let lease = image.claim_adjacent_input()?;
    lease.ensure_current()?;
    let (index, admission) = {
        let mut slot = adjacent.lock().map_err(|_| MediaError::Worker)?;
        let Some(index) = slot.candidate(&view)? else {
            return slot.consume(&view, Vec::new());
        };
        (index, slot.candidates[index].plan.subscribe())
    };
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
        let buffer = slot.candidates[index]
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

#[cfg(test)]
pub(crate) mod tests {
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

    #[cfg(all(unix, not(target_os = "ios")))]
    pub(crate) async fn cover_pressure(library: &TroveLibrary, target: LibraryMediaOpenTarget) {
        use std::task::Poll;

        let first = library.open_media_target(target.clone()).await.unwrap();
        let slot = Arc::new(Mutex::new(Slot::new()));
        let weak = Arc::downgrade(&slot);
        let [next, previous] = slot.lock().unwrap().candidates.each_ref().map(|c| {
            let rx = c.plan.subscribe();
            c.plan.send_replace(Some(Plan {
                signal: watch::channel(Prefetch::Pending).0,
                generation: 1,
                target: MediaOpenTarget {
                    file_id: target.item_id.clone(),
                    expected_hash: target.expected_hash.clone(),
                    expected_size: target.expected_size,
                    ..image("a")
                },
            }));
            rx
        });
        // Keep control of the owners so the test can delay their actual drain.
        let mut workers = Box::pin(async {
            tokio::join!(
                run(library, &weak, 0, next),
                run(library, &weak, 1, previous)
            )
        });
        std::future::poll_fn(|cx| {
            assert!(workers.as_mut().poll(cx).is_pending());
            if slot
                .lock()
                .unwrap()
                .candidates
                .iter()
                .all(|c| c.ready.is_some())
            {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        let second = library.open_media_target(target.clone()).await.unwrap();
        let [a, b] = slot
            .lock()
            .unwrap()
            .candidates
            .each_ref()
            .map(|c| c.plan.borrow().as_ref().unwrap().signal.clone());
        let mut cover = Box::pin(library.open_thumbnail_target(target.clone()));
        let mut waiting = Box::pin(library.open_thumbnail_target(target.clone()));
        assert!(futures::poll!(&mut cover).is_pending());
        assert!(futures::poll!(&mut waiting).is_pending());
        let retained = usize::from(*a.borrow() == Prefetch::Yielding);
        let signals = [a, b];
        assert!(*signals[1 - retained].borrow() == Prefetch::Yielding);
        assert!(signals[retained].send_if_modified(|phase| phase.transition(Prefetch::Claimed)));
        let last = library.open_media_target(target).await.unwrap();
        assert!(futures::poll!(&mut cover).is_pending());
        last.close().await.unwrap();
        assert!(futures::poll!(&mut cover).is_pending());
        let cover = tokio::select! {
            _ = &mut workers => panic!("adjacent owners ended before close"),
            opened = cover => opened.unwrap(),
        };
        assert!(futures::poll!(&mut waiting).is_pending());
        drop(waiting);
        assert!(*signals[retained].borrow() == Prefetch::Claimed);
        assert!(slot.lock().unwrap().candidates[retained].ready.is_some());
        slot.lock().unwrap().seal();
        let (next, previous) = workers.await;
        next.unwrap();
        previous.unwrap();
        cover.close().await.unwrap();
        second.close().await.unwrap();
        first.close().await.unwrap();
    }

    #[test]
    fn adjacent_images_follow_navigation_across_empty_groups_without_skipping_video() {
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
                        group("one", vec![image("e"), image("a")]),
                        group("empty", vec![]),
                        group("two", vec![image("b"), video, image("d")]),
                    ],
                },
                group_index: 0,
                member_index: 1,
            })
            .view;
        assert_eq!(first.next_image, Some(image("b")));
        let second = store
            .send(MediaStageIntent::NavigateNextItem {
                expected_open_id: first.open_id.clone(),
            })
            .view;
        assert_eq!(second.current_target, first.next_image);
        assert!(second.next_image.is_none());
        assert_eq!(second.previous_image, Some(image("a")));
        let back = store
            .send(MediaStageIntent::NavigatePrevItem {
                expected_open_id: first.open_id.clone(),
            })
            .view;
        assert_eq!(back.current_target, second.previous_image);
        let start = store
            .send(MediaStageIntent::NavigatePrevItem {
                expected_open_id: first.open_id.clone(),
            })
            .view;
        assert_eq!(start.current_target, first.previous_image);
        assert!(start.previous_image.is_none());
    }

    #[test]
    fn late_neighbors_freeze_only_the_completed_navigation_target_and_drain_on_close() {
        for forward in [false, true] {
            let mut store = Store::new(MediaStageSession::new("images"));
            let mut slot = Slot::new();
            let direct = store
                .send(MediaStageIntent::OpenTarget { target: image("b") })
                .view;
            slot.observe(&direct);
            slot.consume(&direct, Vec::new()).unwrap();
            let middle = store
                .send(MediaStageIntent::AttachSequenceWindow {
                    media_generation: direct.media_generation,
                    window: Box::new(trove_ui::MediaSequenceWindow::from_sequence(
                        MediaSequence::Flat {
                            items: vec![image("a"), image("b"), image("c")],
                        },
                    )),
                })
                .view;
            slot.observe(&middle);
            let signals = slot.candidates.each_ref().map(|c| c.plan.subscribe());
            for (candidate, expected) in slot.candidates.iter_mut().zip(["c", "a"]) {
                assert_eq!(
                    candidate.plan.borrow().as_ref().unwrap().target,
                    image(expected)
                );
                candidate.ready = Some(Vec::new());
            }
            let edge = store
                .send(if forward {
                    MediaStageIntent::NavigateNextItem {
                        expected_open_id: middle.open_id.clone(),
                    }
                } else {
                    MediaStageIntent::NavigatePrevItem {
                        expected_open_id: middle.open_id.clone(),
                    }
                })
                .view;
            slot.observe(&edge);
            let index = usize::from(!forward);
            assert_eq!(slot.candidate(&edge).unwrap(), Some(index));
            assert!(!signals[index].has_changed().unwrap());
            assert!(signals[1 - index].has_changed().unwrap());
            assert!(slot.candidate(&middle).is_err());
            let input = slot.consume(&edge, vec![1; 10]).unwrap();
            assert_eq!(input.receipt.prefetched_bytes, 10);
            assert!(signals[index].has_changed().unwrap());
            assert_eq!(
                slot.candidates
                    .iter()
                    .filter(|c| c.plan.borrow().is_some())
                    .count(),
                1
            );
            let close = slot.candidates.each_ref().map(|c| c.plan.subscribe());
            slot.seal();
            assert!(
                close
                    .iter()
                    .all(|rx| rx.has_changed().unwrap() && rx.borrow().is_none())
            );
            assert!(slot.consume(&edge, Vec::new()).is_err());
        }
    }

    struct PrefetchSource {
        size: u64,
        entered: tokio::sync::Barrier,
        bytes: std::sync::atomic::AtomicU64,
    }

    impl weft_media::MediaSource for PrefetchSource {
        fn descriptor(&self) -> weft_media::SourceDescriptor {
            weft_media::SourceDescriptor {
                identity: weft_media::SourceIdentity::Cas {
                    hash: "a".repeat(64),
                },
                size: self.size,
                representation: weft_media::Representation::Original,
                channel: weft_media::ReadChannel::Pinned,
            }
        }

        fn read_at(
            &self,
            offset: u64,
            length: usize,
            _cancel: weft_media::CancellationToken,
        ) -> weft_media::BoxFuture<'_, weft_media::MediaResult<weft_media::SourceRead>> {
            Box::pin(async move {
                self.bytes
                    .fetch_add(length as u64, std::sync::atomic::Ordering::Relaxed);
                if offset < CHUNK * 2 {
                    self.entered.wait().await;
                }
                Ok(weft_media::SourceRead {
                    source: self.descriptor(),
                    bytes: vec![(offset / CHUNK) as u8; length].into(),
                })
            })
        }

        fn close(&self) -> weft_media::BoxFuture<'_, weft_media::MediaResult<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn adjacent_reads_overlap_but_only_whole_inputs_are_handed_off() {
        for size in [CHUNK + 13, MAX_IMAGE_INPUT_BYTES + 17] {
            let source = Arc::new(PrefetchSource {
                size,
                entered: tokio::sync::Barrier::new(2),
                bytes: std::sync::atomic::AtomicU64::new(0),
            });
            let session = crate::TroveMediaSession {
                inner: weft_media::MediaSession::open(source.clone()).unwrap(),
            };
            let target = MediaOpenTarget {
                expected_size: size,
                ..image("a")
            };
            let result =
                tokio::time::timeout(std::time::Duration::from_secs(5), read(&session, &target))
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(
                source.bytes.load(std::sync::atomic::Ordering::Relaxed),
                size.min(MAX_IMAGE_INPUT_BYTES)
            );
            if size > MAX_IMAGE_INPUT_BYTES {
                assert!(result.is_none());
            } else {
                let chunks = result.unwrap();
                assert_eq!(chunks.len(), 2);
                assert_eq!(chunks[0].length(), CHUNK as u32);
                let mut last = [0; 13];
                chunks[1].copy_into(&mut last).unwrap();
                assert_eq!(last, [1; 13]);
            }
            assert_eq!(session.snapshot().budget.compressed_bytes, 0);
            assert_eq!(
                session.inner.close().await.unwrap(),
                weft_media::MediaCloseResult::default()
            );
        }
    }

    #[test]
    fn pressure_stops_whole_input_and_range_prefetch_in_both_directions() {
        let mut store = Store::new(MediaStageSession::new("images"));
        for reverse in [false, true] {
            let mut items = vec![
                MediaOpenTarget {
                    expected_size: MAX_IMAGE_INPUT_BYTES,
                    ..image("a")
                },
                image("b"),
                MediaOpenTarget {
                    expected_size: MAX_IMAGE_INPUT_BYTES + 1,
                    ..image("c")
                },
            ];
            if reverse {
                items.reverse();
            }
            let view = store
                .send(MediaStageIntent::OpenSequence {
                    sequence: MediaSequence::Flat { items },
                    group_index: 0,
                    member_index: 1,
                })
                .view;
            let mut slot = Slot::new();
            slot.observe(&view);
            slot.consume(&view, Vec::new()).unwrap();
            assert!(slot.candidates.iter().all(|c| c.plan.borrow().is_some()));
            let shared = Arc::new(Mutex::new(slot));
            discard_slot(&shared);
            let mut slot = shared.lock().unwrap();
            slot.observe(&view);
            assert!(slot.candidates.iter().all(|c| c.plan.borrow().is_none()));
        }
    }

    #[test]
    fn adjacent_receipt_requires_exact_version_occurrence_and_generation() {
        let plan = Plan {
            signal: watch::channel(Prefetch::Pending).0,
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
