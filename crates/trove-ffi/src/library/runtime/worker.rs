//! The bounded owner overlaps foreground I/O, watch proofs and thumbnail cleanup.
//! Pending resource work remains polled through cancellation and shutdown.
use super::*;
use crate::library::LibraryLocation;

pub(super) async fn run(
    shared: Arc<Shared>,
    library: Library,
    client: Client,
    backing: Arc<Backing>,
    mut rx: mpsc::Receiver<Command>,
    mut opens: mpsc::Receiver<ForegroundOpen>,
    capture: Arc<crate::library::capture::Registry>,
) -> LibraryCloseReport {
    let library = Arc::new(library);
    let mut changes = library.watch();
    let daemon_location = backing.daemon_location();
    let start = |value| -> BoxFuture<'static, ()> {
        Box::pin(dispatch(
            shared.clone(),
            library.clone(),
            client.clone(),
            backing.clone(),
            value,
        ))
    };
    let mut directory: Option<BoxFuture<'static, ()>> = None;
    let mut command: Option<BoxFuture<'static, ()>> = None;
    let mut thumbnail: Option<BoxFuture<'static, ()>> = None;
    let mut stopping = false;
    loop {
        thumbnail_control::reap(&shared);
        if !stopping {
            // S1 keeps its admitted revision until its owned command settles.
            // Watch still seals guards immediately and coalesces the latest proof.
            if command.is_none() && directory.is_none() {
                directory = reconcile::start(&shared, &library, &client, &backing);
            }
            if thumbnail.is_none() {
                thumbnail = thumbnail_control::start(&shared, &client, &library.space(), &backing);
            }
        }
        if stopping && command.is_none() && directory.is_none() && thumbnail.is_none() {
            break;
        }
        let media = shared
            .lock()
            .media
            .iter()
            .map(|slot| slot.media.clone())
            .collect();
        tokio::select! { biased;
            _ = shared.stop.cancelled(), if !stopping => {
                stopping = true;
                #[cfg(unix)]
                shared.jobs.owner.cancel();
                opens.close();
                rx.close();
                let session = capture.lock().as_ref().and_then(crate::library::capture::Slot::session);
                if let Some(session) = session { session.begin_close(); }
            },
            event = changes.next(), if !stopping => {
                match event {
                    Some(Ok(value)) => {
                        if let Err(error) = backing.verify_pairing_live(&library.space()).await {
                            shared.fail(error);
                        } else {
                            let _ = shared.dispatch(&mut shared.lock(), Input::Send(Intent::Changed(value)));
                        }
                    }
                    Some(Err(error)) => shared.fail_watch(daemon_location, Some(error)),
                    None => shared.fail_watch(daemon_location, None),
                }
            },
            _ = poll(&mut command), if command.is_some() => { command = None; },
            // Only fixed foreground targets are independent of the current page.
            // They still serialize with every other resource-owning command.
            open = opens.recv(), if !stopping && command.is_none() => {
                if let Some(ForegroundOpen { permit, entry, reply }) = open {
                    drop(permit);
                    command = Some(start(Command::OpenTarget {
                        entry,
                        reply,
                        admission: TargetAdmission::Foreground,
                    }));
                } else {
                    shared.fail(LibraryError::Closed);
                }
            },
            _ = poll(&mut directory), if directory.is_some() => { directory = None; },
            value = rx.recv(), if !stopping && command.is_none() && directory.is_none() => {
                if let Some(value) = value {
                    if matches!(value, Command::Page { .. }) {
                        directory = Some(start(value));
                    } else {
                        command = Some(start(value));
                    }
                } else {
                    shared.fail(LibraryError::Closed);
                }
            },
            _ = poll(&mut thumbnail), if thumbnail.is_some() => { thumbnail = None; },
            _ = shared.wake.notified() => {},
            _ = thumbnail_control::media_changed(media) => {},
        }
    }
    drop(changes);
    // Return every reserved slot before waiting for the closed receiver to drain.
    while let Some(open) = opens.recv().await {
        let _ = open.reply.send(Err(LibraryError::Closed));
    }
    while let Some(command) = rx.recv().await {
        match command {
            #[cfg(unix)]
            Command::Capture {
                reply, registry, ..
            } => {
                // The queued input never entered Host admission; dropping it releases authorization.
                *registry.lock() = Some(crate::library::capture::Slot::Settled(
                    crate::library::CaptureCloseReport::settled(None, true),
                ));
                let _ = reply.send(Err(crate::library::CaptureError::kind(
                    crate::library::CaptureErrorKind::Closed,
                )));
            }
            Command::Page { reply, .. } => {
                let _ = reply.send(Err(LibraryError::Closed));
            }
            Command::Open { reply, .. }
            | Command::OpenTarget { reply, .. }
            | Command::Preview { reply, .. }
            | Command::RemoteRemux { reply, .. } => {
                let _ = reply.send(Err(LibraryError::Closed));
            }
            Command::ProbeVideo { reply, .. } => {
                let _ = reply.send(Err(LibraryError::Closed));
            }
            #[cfg(unix)]
            Command::Ready { reply, .. } | Command::Derive { reply, .. } => {
                let _ = reply.send(Err(LibraryError::Closed));
            }
        }
    }
    // Start is an owned command, so this slot cannot be replaced while close awaits it.
    // Drain Capture before any borrowed Client or Host close, also for embedded Libraries.
    #[cfg(unix)]
    if shared.jobs.owner.close().await.is_err() {
        shared.lock().record(LibraryError::Worker);
    }
    let capture = capture.close().await;
    let selection = shared.lock().selection.clone();
    if let Some(selection) = selection {
        selection.begin_close();
        selection.wait().await;
    }
    let mut media = std::mem::take(&mut shared.lock().media);
    for slot in &media {
        slot.media.begin_close();
    }
    let results = join_all(media.iter().map(|slot| slot.media.close())).await;
    {
        let mut state = shared.lock();
        for (slot, result) in media.iter_mut().zip(results) {
            if let Some(failure) = slot.claim(result) {
                state.record_media(failure);
            }
        }
    }
    drop(media);
    thumbnail_control::reap(&shared);
    let report = {
        let mut state = shared.lock();
        LibraryCloseReport {
            interrupted_cover_reads_only: capture.is_none() && state.interrupted_cover_reads_only(),
            capture,
            first_error: state.failure,
            cleanup_errors: std::mem::take(&mut state.cleanup_failures),
            media_drained: !state.media_close_failed,
            cache_closed: false,
            client_local_drained: false,
            client_cleanup_acknowledged: false,
            host_closed: None,
        }
    };
    // Backing cleanup records each independent error, clearing the candidate.
    let mut report = backing.close(&client, report).await;
    report.interrupted_cover_reads_only &= report.cache_closed && report.client_local_drained;
    report
}

async fn poll<F: Future + Unpin>(future: &mut Option<F>) -> F::Output {
    match future {
        Some(future) => future.await,
        None => pending().await,
    }
}

async fn dispatch(
    shared: Arc<Shared>,
    library: Arc<Library>,
    client: Client,
    backing: Arc<Backing>,
    command: Command,
) {
    match command {
        #[cfg(unix)]
        Command::Capture {
            config,
            registry,
            reply,
        } => {
            let result = match backing.as_ref() {
                Backing::Native(native) => native.enable_capture(&client, config).await,
                Backing::Daemon(_) | Backing::Web(_) => Err(crate::library::CaptureError::kind(
                    crate::library::CaptureErrorKind::Unsupported,
                )),
            };
            match result {
                Ok(session) => {
                    let closing = {
                        let state = shared.lock();
                        *registry.lock() =
                            Some(crate::library::capture::Slot::Active(session.clone()));
                        state.directory().page.closing
                    };
                    if closing || reply.is_closed() {
                        let report = session.close().await;
                        let mut cleanup_errors =
                            report.first_error.iter().cloned().collect::<Vec<_>>();
                        cleanup_errors.extend(report.cleanup_errors.iter().cloned());
                        *registry.lock() = Some(crate::library::capture::Slot::Settled(report));
                        let _ = reply.send(Err(crate::library::CaptureError::Failed {
                            first_error: crate::library::CaptureFailure {
                                kind: crate::library::CaptureErrorKind::Closed,
                                error_id: None,
                            },
                            cleanup_errors,
                        }));
                    } else if reply.send(Ok(session.clone())).is_err() {
                        let report = session.close().await;
                        *registry.lock() = Some(crate::library::capture::Slot::Settled(report));
                    }
                }
                Err(error) => {
                    // Both Host enable methods await failed-start cleanup before returning.
                    // A worker failure does not prove its local resource teardown completed.
                    let crate::library::CaptureError::Failed {
                        first_error,
                        cleanup_errors,
                    } = &error;
                    let drained = first_error.kind != crate::library::CaptureErrorKind::Worker
                        && cleanup_errors.iter().all(|failure| {
                            failure.kind != crate::library::CaptureErrorKind::Worker
                        });
                    *registry.lock() = Some(crate::library::capture::Slot::Settled(
                        crate::library::CaptureCloseReport::settled(Some(error.clone()), drained),
                    ));
                    let _ = reply.send(Err(error));
                }
            }
        }
        Command::Page { id, query, reply } => {
            let result = load_page(&shared, &library, &backing, id, query).await;
            let _ = reply.send(result);
        }
        Command::Open {
            revision,
            entry,
            reply,
        } => {
            let result = async {
                shared.current(revision)?;
                let _foreground = shared.foreground(&shared.stop).await?;
                let reservation = shared.reserve_foreground().await?;
                let media = backing
                    .open_item(&client, library.space(), entry, OpenOptions::default())
                    .await?;
                Ok(reservation.register(media, revision, None))
            }
            .await;
            if matches!(result, Err(LibraryError::VersionChanged)) {
                refresh_after_conflict(&shared, revision);
            }
            #[cfg(unix)]
            if matches!(result, Err(LibraryError::PermissionDenied)) {
                confirm_workspace_denial(&shared, &library, &backing).await;
            }
            deliver(&shared, revision, result, reply).await;
        }
        Command::OpenTarget {
            entry,
            admission,
            reply,
        } => {
            let result = async {
                shared.lock().ensure_open()?;
                if reply.is_closed() {
                    return Err(LibraryError::Cancelled);
                }
                // Speculation cannot evict thumbnails or take the last foreground slot.
                let _foreground;
                let cover = matches!(admission, TargetAdmission::Cover(..));
                let (reservation, adjacent, preflight) = match admission {
                    TargetAdmission::Adjacent(signal, cancel) => {
                        (shared.reserve_with_headroom(1)?, Some(signal), Some(cancel))
                    }
                    TargetAdmission::Cover(queued, cancel) => {
                        let reservation = queued.take().ok_or(LibraryError::Cancelled)?;
                        (reservation, None, Some(cancel))
                    }
                    TargetAdmission::Foreground => {
                        _foreground = shared.foreground(&shared.stop).await?;
                        (shared.reserve_foreground().await?, None, None)
                    }
                };
                let options = OpenOptions {
                    adjacent: adjacent.is_some(),
                    preflight: preflight.as_ref(),
                };
                let open = backing.open_item(&client, library.space(), entry, options);
                tokio::pin!(open);
                // Only preflight can stop. Never drop an in-flight cache open.
                let mut media = match &preflight {
                    Some(cancel) => tokio::select! {
                        biased;
                        _ = shared.stop.cancelled() => {
                            cancel.cancel();
                            open.await?
                        }
                        result = &mut open => result?,
                    },
                    None => open.await?,
                };
                media.target_validated = true;
                let revision = shared.lock().directory().page.revision;
                Ok(reservation.register_source(media, revision, None, adjacent, cover))
            }
            .await;
            #[cfg(unix)]
            if matches!(result, Err(LibraryError::PermissionDenied)) {
                confirm_workspace_denial(&shared, &library, &backing).await;
            }
            deliver_target(&shared, result, reply).await;
        }
        Command::Preview {
            revision,
            original,
            mut reply,
        } => {
            let target_validated = original.inner.target_validated;
            let result = async {
                let _foreground = shared.foreground(&shared.stop).await?;
                crate::library::preview::prepare(
                    &shared,
                    &backing,
                    &client,
                    library.space(),
                    revision,
                    original,
                    &mut reply,
                )
                .await
            }
            .await;
            if matches!(result, Err(LibraryError::VersionChanged)) && !target_validated {
                refresh_after_conflict(&shared, revision);
            }
            if target_validated {
                deliver_target(&shared, result, reply).await;
            } else {
                deliver(&shared, revision, result, reply).await;
            }
        }
        Command::ProbeVideo {
            revision,
            original,
            mut reply,
        } => {
            let result = async {
                backing.verify_pairing_live(&library.space()).await?;
                crate::library::remux::prepare_probe(
                    &shared,
                    &backing,
                    &client,
                    library.space(),
                    revision,
                    original,
                    &mut reply,
                )
                .await
            }
            .await;
            if matches!(result, Err(LibraryError::VersionChanged)) {
                refresh_after_conflict(&shared, revision);
            }
            if let Err(error) = &result {
                shared.observe_access_error(*error);
            }
            crate::library::remux::deliver_probe(&shared, revision, result, reply);
        }
        Command::RemoteRemux {
            revision,
            work,
            mut reply,
        } => {
            let result = async {
                backing.verify_pairing_live(&library.space()).await?;
                crate::library::remux::prepare_remux(
                    &shared,
                    &backing,
                    &client,
                    library.space(),
                    revision,
                    *work,
                    &mut reply,
                )
                .await
            }
            .await;
            if matches!(result, Err(LibraryError::VersionChanged)) {
                refresh_after_conflict(&shared, revision);
            }
            deliver(&shared, revision, result, reply).await;
        }
        #[cfg(unix)]
        Command::Ready {
            revision,
            original,
            ready,
            reply,
        } => {
            let result = async {
                shared.current(revision)?;
                let _foreground = shared.foreground(&shared.stop).await?;
                crate::library::ready::prepare(
                    &shared,
                    backing.native()?,
                    &client,
                    library.space(),
                    original,
                    *ready,
                )
                .await
            }
            .await;
            deliver(&shared, revision, result, reply).await;
        }
        #[cfg(unix)]
        Command::Derive {
            revision,
            work,
            mut reply,
        } => {
            let result = async {
                shared.current(revision)?;
                let _foreground = shared.foreground(&shared.stop).await?;
                crate::library::ready::derive(
                    &shared,
                    backing.native()?,
                    &client,
                    library.space(),
                    work,
                    &mut reply,
                )
                .await
            }
            .await;
            deliver(&shared, revision, result, reply).await;
        }
    }
}

// State has no file or parent selector. On the local daemon it checks this
// Library's workspace grant, unlike Manifest which can deny a single blob.
async fn workspace_state(
    shared: &Shared,
    library: &Library,
    backing: &Backing,
) -> Result<weft_core::items::ItemSpaceState> {
    let result = library.state().await.map_err(LibraryError::from);
    if matches!(backing.daemon_location(), Some(LibraryLocation::Local))
        && matches!(result, Err(LibraryError::PermissionDenied))
    {
        let mut state = shared.lock();
        state.workspace_denied = true;
        state.only_cover_failures = false;
    }
    result
}

#[cfg(unix)]
async fn confirm_workspace_denial(shared: &Shared, library: &Library, backing: &Backing) {
    if matches!(backing.daemon_location(), Some(LibraryLocation::Local))
        && !shared.lock().workspace_denied
    {
        // A missing or failed proof never replaces the original operation error.
        // No reader is owned by this probe and shutdown need not wait for it.
        tokio::select! {
            biased;
            _ = shared.stop.cancelled() => {}
            _ = tokio::time::timeout(
                crate::library::authorized::LIVE_AUTH_TIMEOUT,
                workspace_state(shared, library, backing),
            ) => {}
        }
    }
}

async fn load_page(
    shared: &Shared,
    library: &Library,
    backing: &Backing,
    id: TaskId,
    query: Query,
) -> Result<()> {
    {
        let state = shared.lock();
        state.ensure_open()?;
        if !state.directory.pending().contains(&id) {
            return Err(LibraryError::Cancelled);
        }
    }
    let cursor = query.cursor();
    let Query::Children {
        parent,
        after,
        expected,
    } = query
    else {
        return Err(LibraryError::Worker);
    };
    let result = async {
        backing.verify_pairing_live(&library.space()).await?;
        let before = workspace_state(shared, library, backing).await?;
        if expected
            .as_ref()
            .is_some_and(|stamp| !directory::same_stamp(stamp, &before))
        {
            return Err(LibraryError::NotReady);
        }
        backing.verify_pairing_live(&library.space()).await?;
        let page = library.children(parent, after, LIBRARY_PAGE_SIZE).await?;
        backing.verify_pairing_live(&library.space()).await?;
        let stamp = workspace_state(shared, library, backing).await?;
        if !directory::same_stamp(&before, &stamp) {
            return Err(LibraryError::NotReady);
        }
        Ok(Loaded {
            entries: page.entries.into_iter().map(entry).collect(),
            through: page.through,
            has_more: page.has_more,
            stamp,
            rows: Vec::new(),
        })
    }
    .await;
    #[cfg(unix)]
    if matches!(result, Err(LibraryError::PermissionDenied)) {
        confirm_workspace_denial(shared, library, backing).await;
    }
    shared
        .dispatch(
            &mut shared.lock(),
            Input::Receive {
                id,
                reply: directory::Read { cursor, result },
            },
        )
        .map(|_| ())
}

async fn deliver(
    shared: &Arc<Shared>,
    revision: u64,
    result: Result<Arc<Media>>,
    reply: oneshot::Sender<Result<Arc<TroveLibraryMedia>>>,
) {
    let media = match result {
        Ok(media) => media,
        Err(error) => {
            shared.observe_access_error(error);
            let _ = reply.send(Err(error));
            return;
        }
    };
    let admission = {
        let state = shared.lock();
        if state.directory().page.closing {
            Err(LibraryError::Closed)
        } else if state.directory().page.revision != revision || reply.is_closed() {
            Err(LibraryError::Cancelled)
        } else {
            Ok(())
        }
    };
    if let Err(error) = admission {
        let closed = media.close().await;
        shared.media_failure(&media, closed);
        let _ = reply.send(Err(error));
        return;
    }
    if let Err(Ok(value)) = reply.send(Ok(Arc::new(TroveLibraryMedia { inner: media }))) {
        // Receiver disappeared after admission: the product retains and drains this source.
        let closed = value.inner.close().await;
        shared.media_failure(&value.inner, closed);
    }
}

async fn deliver_target(
    shared: &Arc<Shared>,
    result: Result<Arc<Media>>,
    reply: oneshot::Sender<Result<Arc<TroveLibraryMedia>>>,
) {
    let media = match result {
        Ok(media) => media,
        Err(error) => {
            shared.observe_access_error(error);
            let _ = reply.send(Err(error));
            return;
        }
    };
    let admission = {
        let state = shared.lock();
        if state.directory().page.closing {
            Err(LibraryError::Closed)
        } else if reply.is_closed() {
            Err(LibraryError::Cancelled)
        } else {
            Ok(())
        }
    };
    if let Err(error) = admission {
        let closed = media.close().await;
        shared.media_failure(&media, closed);
        let _ = reply.send(Err(error));
        return;
    }
    if let Err(Ok(value)) = reply.send(Ok(Arc::new(TroveLibraryMedia { inner: media }))) {
        let closed = value.inner.close().await;
        shared.media_failure(&value.inner, closed);
    }
}

fn refresh_after_conflict(shared: &Shared, previous: u64) {
    let _ = shared.dispatch(&mut shared.lock(), Input::Send(Intent::Conflict(previous)));
}
