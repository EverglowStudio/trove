#![cfg(all(unix, not(target_os = "ios")))]
//! Central-only diagnostic: real media derivation products as root Thumbnail inputs.
//! No fabricated Ready, MIME policy, SQL, UI geometry, or legacy fixture reuse.

#[path = "library_preview_support/mod.rs"]
pub mod support;

use futures::{FutureExt, StreamExt};
use serde_json::{Value, json};
use std::{panic::AssertUnwindSafe, sync::Arc, sync::atomic::Ordering};
use support::{Harness, RangeIo, Server, TOKEN, WAIT, WORKSPACE, env_path, tools};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemRef, preview::*,
};
use trove_ffi::{
    ImageViewport, LibraryCloseReport, LibraryEntry, LibraryError, LibraryFile, LibraryImagePhase,
    LibraryItemKind, LibraryMediaOpenTarget, LibraryThumbnailPhase as Phase, LibraryView,
    TroveLibrary, TroveLibraryImage, TroveLibraryImageOutput, TroveLibraryMedia,
    TroveLibraryThumbnail,
};
use weft_core::{ConnectError, client::Client};

type Step<T> = Result<T, ()>;

#[derive(Debug)]
enum ObservationError {
    WaitExpired,
    EndOfStream,
    Library(LibraryError),
}

// Bounds apply to diagnostic output, not to production timeouts or work admission.
#[derive(Default)]
struct Trace {
    sequence: usize,
    failed: bool,
}

impl Trace {
    fn emit(&mut self, stage: &str, value: Value) {
        self.sequence += 1;
        let record = json!({"sequence": self.sequence, "stage": stage, "value": value});
        let line = record.to_string();
        if self.sequence <= 128 && line.len() <= MAX_FRAME_BYTES {
            println!("M13_ROOT_DERIVED {line}");
        } else {
            self.failed = true;
            if self.sequence == 129 || line.len() > MAX_FRAME_BYTES {
                println!("M13_ROOT_DERIVED {{\"diagnostic_bound_exceeded\":true}}");
            }
        }
    }

    fn check(&mut self, stage: &str, condition: bool) -> Step<()> {
        self.emit(stage, json!({"ok": condition}));
        if condition {
            Ok(())
        } else {
            self.failed = true;
            Err(())
        }
    }

    fn library<T>(&mut self, stage: &str, result: Result<T, LibraryError>) -> Step<T> {
        result.map_err(|error| {
            self.failed = true;
            self.emit(stage, json!({"library_error": format!("{error:?}")}));
        })
    }

    fn connect<T>(&mut self, stage: &str, result: Result<T, ConnectError>) -> Step<T> {
        result.map_err(|error| {
            self.failed = true;
            self.emit(stage, json!({"connect_code": format!("{:?}", error.code)}));
        })
    }

    fn host<T>(&mut self, stage: &str, result: trove_host::Result<T>) -> Step<T> {
        result.map_err(|error| {
            self.failed = true;
            self.emit(stage, json!({"host_error": host_error(&error, &mut 32)}));
        })
    }

    fn observation<T>(&mut self, stage: &str, result: Result<T, ObservationError>) -> Step<T> {
        result.map_err(|error| {
            self.failed = true;
            let value = match error {
                ObservationError::Library(error) => json!({"library_error": format!("{error:?}")}),
                error => json!({"observer_error": format!("{error:?}")}),
            };
            self.emit(stage, value);
        })
    }

    fn finished(&mut self, stage: &str, value: &PreviewFinished) {
        self.failed |= value.outcome.is_err();
        let outcome = match &value.outcome {
            Ok(PreviewReady::Thumbnail(ready)) => json!({
                "kind": "Thumbnail", "output_item_id": ready.output_item_id,
                "file": ready.published_file, "recipe_key": ready.recipe_key,
                "recipe_version": ready.recipe_version, "max_edge": ready.max_edge,
                "producer_artifact": ready.producer_artifact,
                "publication_command_id": ready.publication_command_id,
                "reused": ready.reused,
                "source_metadata": format!("{:?}", ready.original_metadata),
                "output_pixels": format!("{:?}", ready.output_pixels),
            }),
            Ok(PreviewReady::Tile(_)) => {
                self.failed = true;
                json!({"unexpected_kind": "Tile"})
            }
            Err(error) => json!({"primary": format!("{:?}", error.primary),
                "cleanup": error.cleanup.iter().map(|e| format!("{e:?}")).collect::<Vec<_>>() }),
        };
        self.emit(
            stage,
            json!({"operation": operation(&value.operation), "outcome": outcome}),
        );
    }

    fn library_close(&mut self, stage: &str, report: &LibraryCloseReport) {
        self.failed |= report.first_error.is_some()
            || !report.cleanup_errors.is_empty()
            || !report.media_drained
            || !report.client_local_drained;
        // HTTP acknowledgement=false and an embedded host_closed=None are facts,
        // not errors and not evidence of the separately owned backend's close.
        self.emit(
            stage,
            json!({
                "first_error": report.first_error.map(|e| format!("{e:?}")),
                "cleanup_errors": errors(&report.cleanup_errors),
                "cleanup_count": report.cleanup_errors.len(),
                "media_drained": report.media_drained, "cache_closed": report.cache_closed,
                "client_local_drained": report.client_local_drained,
                "client_cleanup_acknowledged": report.client_cleanup_acknowledged,
                "host_closed": report.host_closed,
            }),
        );
    }
}

fn errors(values: &[LibraryError]) -> Vec<String> {
    values.iter().take(32).map(|e| format!("{e:?}")).collect()
}

fn host_error(error: &trove_host::Error, remaining: &mut usize) -> Value {
    if *remaining == 0 {
        return json!({"remaining_causes_omitted": true});
    }
    *remaining -= 1;
    use trove_host::Error;
    match error {
        Error::Invalid(label) => json!({"kind": "Invalid", "label": label}),
        Error::Core(error) => json!({"kind": "Core", "code": format!("{:?}", error.code)}),
        Error::Cleanup { cause, cleanup } => json!({"kind": "Cleanup",
            "cause": host_error(cause, remaining), "cleanup": host_error(cleanup, remaining)}),
        Error::Io(error) => json!({"kind": "Io", "code": format!("{:?}", error.kind())}),
        Error::Worker(error) => {
            json!({"kind": "Worker", "panic": error.is_panic(), "cancelled": error.is_cancelled()})
        }
        Error::Files(_) => json!({"kind": "Files"}),
        Error::Management(_) => json!({"kind": "Management"}),
        Error::Automatic(_) => json!({"kind": "Automatic"}),
        Error::BrowserCapture(_) => json!({"kind": "BrowserCapture"}),
        Error::Execution(_) => json!({"kind": "Execution"}),
        Error::SyncInit(_) => json!({"kind": "SyncInit"}),
        #[cfg(target_os = "macos")]
        Error::MountCancelled => json!({"kind": "MountCancelled"}),
        #[cfg(target_os = "macos")]
        Error::MountMetadataRoute(error) => {
            json!({"kind": "MountMetadataRoute", "reason": format!("{error:?}")})
        }
        #[cfg(target_os = "macos")]
        Error::MountCommand { operation, code } => {
            json!({"kind": "MountCommand", "operation": operation, "code": code})
        }
    }
}

fn file(value: &LibraryFile) -> Value {
    json!({"hash": value.hash, "size": value.size, "media_type": value.media_type})
}

fn entry(value: &LibraryEntry) -> Value {
    json!({"item_id": value.item_id, "entry_id": value.entry_id,
        "display_name": value.display_name, "kind": format!("{:?}", value.kind),
        "file": value.file.as_ref().map(file)})
}

fn operation(value: &PreviewOperation) -> Value {
    json!({"producer_node_id": value.producer_node_id, "operation_id": value.operation_id,
        "source_item_id": value.request.source_item_id(), "expected": value.request.expected()})
}

fn thumbnail_rows(value: &LibraryView) -> Value {
    json!({"revision": value.revision, "visible_epoch": value.thumbnails.visible_epoch,
        "validation_pending": value.thumbnails.validation_pending,
        "page_error": value.error.map(|e| format!("{e:?}")),
        "rows": value.thumbnails.rows.iter().map(|row| json!({"source": entry(&row.source),
            "phase": format!("{:?}", row.phase), "error": row.error.map(|e| format!("{e:?}"))})).collect::<Vec<_>>()})
}

async fn view(
    product: &TroveLibrary,
    predicate: impl Fn(&LibraryView) -> bool,
) -> Result<LibraryView, ObservationError> {
    // Only a read-only observer is timed out. Owners remain in Owners and are
    // explicitly drained below; no operation future is aborted or detached.
    tokio::time::timeout(WAIT, async {
        let mut states = product.states();
        while let Some(state) = states.next().await {
            let state = state.map_err(ObservationError::Library)?;
            if let Some(error) = state.error {
                return Err(ObservationError::Library(error));
            }
            if state.closing || state.closed {
                return Err(ObservationError::Library(LibraryError::Closed));
            }
            if predicate(&state) {
                return Ok(state);
            }
        }
        Err(ObservationError::EndOfStream)
    })
    .await
    .map_err(|_| ObservationError::WaitExpired)?
}

fn settled(value: &LibraryView) -> bool {
    !value.loading && !value.thumbnails.validation_pending && !value.thumbnails.closing
}

#[derive(Default)]
struct Owners {
    seed: Option<Arc<TroveLibrary>>,
    original: Option<Arc<TroveLibraryMedia>>,
    image: Option<Arc<TroveLibraryImage>>,
    images: Vec<Arc<TroveLibraryImageOutput>>,
    server: Option<Server>,
    client: Option<Client>,
    preview: Option<ImagePreviewClient>,
    events: Option<PreviewEvents>,
    accepted: Option<PreviewOperation>,
    product: Option<Arc<TroveLibrary>>,
    thumbnails: Vec<Arc<TroveLibraryThumbnail>>,
    io: Arc<RangeIo>,
}

impl Owners {
    async fn close_images(&mut self, trace: &mut Trace) {
        if let Some(image) = &self.image {
            image.begin_close();
        }
        for output in &self.images {
            trace.emit(
                "seed.output.close.begin",
                json!({"kind": format!("{:?}", output.info().kind)}),
            );
            let _ = trace.library("seed.output.close", output.close().await);
        }
        if let Some(original) = &self.original {
            trace.emit("seed.original.close.begin", Value::Null);
            let _ = trace.library("seed.original.close", original.close().await);
        }
        if let Some(image) = &self.image {
            trace.emit("seed.image.close.begin", Value::Null);
            let report = image.owned_cancel_and_wait().await;
            trace.failed |= report.first_error.is_some()
                || !report.cleanup_errors.is_empty()
                || !report.operation_settled
                || !report.media_drained;
            trace.emit("seed.image.close", json!({"first_error": report.first_error.map(|e| format!("{e:?}")),
                "cleanup_errors": errors(&report.cleanup_errors), "cleanup_count": report.cleanup_errors.len(),
                "operation_settled": report.operation_settled, "media_drained": report.media_drained}));
        }
        self.images.clear();
        self.original = None;
        self.image = None;
    }

    async fn close_seed(&mut self, trace: &mut Trace) {
        self.close_images(trace).await;
        if let Some(seed) = &self.seed {
            trace.emit("seed.library.close.begin", Value::Null);
            trace.library_close("seed.library.close", &seed.close().await);
        }
        self.seed = None;
    }

    async fn cancel_public(&mut self, trace: &mut Trace) {
        if let (Some(preview), Some(accepted)) = (&self.preview, &self.accepted) {
            trace.emit("public.cancel_and_wait.begin", operation(accepted));
            match preview.cancel_and_wait(accepted.clone()).await {
                Ok(finished) => {
                    trace.finished("public.cancel_and_wait.finished", &finished);
                    self.accepted = None;
                }
                Err(error) => {
                    let _ = trace.connect::<()>("public.cancel_and_wait.error", Err(error));
                }
            }
        }
        // An unknown settlement is never permission to admit another request.
        // The backend owner is retained until its real close even in that case.
        self.events = None;
    }

    async fn close(&mut self, h: &Harness, trace: &mut Trace) {
        self.close_seed(trace).await;
        self.cancel_public(trace).await;
        if let Some(product) = &self.product {
            trace.emit("library.close_thumbnails.begin", Value::Null);
            let _ = trace.library(
                "library.withdraw",
                product.set_visible_thumbnails(0, Vec::new()),
            );
            for output in &self.thumbnails {
                let _ = trace.library("library.output.close", output.close().await);
            }
            let report = product.close_thumbnails().await;
            trace.failed |= report.first_error.is_some()
                || !report.cleanup_errors.is_empty()
                || !report.operation_settled
                || !report.media_drained;
            trace.emit("library.close_thumbnails", json!({"first_error": report.first_error.map(|e| format!("{e:?}")),
                "cleanup_errors": errors(&report.cleanup_errors), "cleanup_count": report.cleanup_errors.len(),
                "operation_settled": report.operation_settled, "media_drained": report.media_drained}));
            trace.emit("library.close.begin", Value::Null);
            trace.library_close("library.close", &product.close().await);
            let active = self.io.active.load(Ordering::Acquire);
            let closed = self.io.close_calls.load(Ordering::Acquire);
            trace.emit("library.range_io", json!({"calls": self.io.calls.load(Ordering::Acquire), "active": active, "close_calls": closed}));
            let _ = trace.check("library.range_io.drained_once", active == 0 && closed == 1);
        }
        if let Some(client) = &self.client {
            trace.emit("public.client.close.begin", Value::Null);
            let acknowledged = client.close().await;
            record_client(trace, "public.client.close", client, acknowledged);
        }
        if let Some(server) = &self.server {
            trace.emit("server.disconnect", Value::Null);
            server.disconnect();
        }
        trace.emit("direct.client.close.begin", Value::Null);
        let acknowledged = h.client.close().await;
        record_client(trace, "direct.client.close", &h.client, acknowledged);
        let _ = trace.check("direct.client.acknowledged", acknowledged);
        trace.emit("host.close.begin", Value::Null);
        let closed = trace.host("host.close.error", h.host.close().await);
        trace.emit("host.close.end", json!({"ok": closed.is_ok()}));
        // Stop transport admission before closing the backend, but keep the
        // server owner until backend settlement so an unknown operation cannot
        // leave its RPC handler waiting on an unclosed host during server join.
        if let Some(server) = self.server.take() {
            trace.emit("server.close.begin", Value::Null);
            let result = AssertUnwindSafe(server.close()).catch_unwind().await;
            let _ = trace.check("server.close", result.is_ok());
        }
    }
}

fn record_client(trace: &mut Trace, stage: &str, client: &Client, acknowledged: bool) {
    let calls = client.stats.calls.load(Ordering::Acquire);
    let watches = client.stats.watches.load(Ordering::Acquire);
    let closed = client.stats.closed.load(Ordering::Acquire);
    trace.failed |= !closed || calls != 0 || watches != 0;
    trace.emit(stage, json!({"cleanup_acknowledged": acknowledged, "closed": closed, "calls": calls, "watches": watches}));
}

async fn seed(h: &Harness, owners: &mut Owners, trace: &mut Trace) -> Step<Vec<LibraryEntry>> {
    trace.emit("seed.import.begin", Value::Null);
    let (small, small_file) = h
        .import_path(&env_path("WEFT_M13_IMAGE"), "image/png")
        .await;
    let (large, _) = h
        .import_path(&env_path("WEFT_M13_ROOT_LARGE_IMAGE"), "image/tiff")
        .await;
    // The same folder/alias shape as thumbnail-ui-host-01, through public Items.
    let mut mutations = vec![ItemMutation::Create {
        temp_id: "media".into(),
        kind: ItemContentKind::Metadata,
        types: vec![weft_core::items::DIRECTORY_TYPE.into()],
        title: "Library derivation ROI sources".into(),
        properties: Default::default(),
        file: None,
    }];
    for (index, name) in ["small.png", "small-2.png", "small-3.png", "small-4.png"]
        .into_iter()
        .enumerate()
    {
        mutations.push(ItemMutation::Link {
            relation: weft_core::items::DIRECTORY_RELATION.into(),
            types: Vec::new(),
            temp_id: format!("small-{index}"),
            parent: ItemRef::Temp("media".into()),
            child: ItemRef::Id(small.clone()),
            name: name.into(),
            order: ItemOrderTarget::End,
            properties: Default::default(),
        });
    }
    mutations.push(ItemMutation::Link {
        relation: weft_core::items::DIRECTORY_RELATION.into(),
        types: Vec::new(),
        temp_id: "large".into(),
        parent: ItemRef::Temp("media".into()),
        child: ItemRef::Id(large),
        name: "large.tif".into(),
        order: ItemOrderTarget::End,
        properties: Default::default(),
    });
    let receipt = trace.connect(
        "seed.organize",
        h.library
            .apply(uuid::Uuid::now_v7().to_string(), None, mutations)
            .await,
    )?;
    let Some(folder) = receipt.created_items.get("media") else {
        return trace
            .check("seed.folder_missing", false)
            .map(|()| Vec::new());
    };
    trace.emit("seed.library.open.begin", Value::Null);
    let product = h.local().await;
    owners.seed = Some(product.clone());
    trace.library(
        "seed.show_folder",
        product.show_directory(Some(folder.clone())).await,
    )?;
    let page = trace.observation("seed.folder", view(&product, settled).await)?;
    trace.check("seed.five_rows", page.entries.len() == 5 && !page.has_more)?;
    // Four aliases share the same Item and immutable file. Only the committed edge identifies a row.
    trace.check(
        "seed.ambiguous_original_rejected",
        matches!(
            product
                .open_item(small.clone(), small_file.hash.clone(), small_file.size)
                .await,
            Err(LibraryError::InvalidInput)
        ),
    )?;
    let Some(edge) = receipt.created_edges.get("small-0") else {
        trace.check("seed.alias_missing", false)?;
        return Err(());
    };
    trace.check(
        "seed.exact_alias",
        page.entries.iter().any(|row| {
            row.entry_id.as_ref() == Some(edge)
                && row.item_id == small
                && row.display_name == "small.png"
                && row.file.as_ref().is_some_and(|file| {
                    file.hash == small_file.hash
                        && file.size == small_file.size
                        && file.media_type == small_file.media_type
                })
        }),
    )?;
    let original = trace.library(
        "seed.open_original",
        product
            .open_media_target(LibraryMediaOpenTarget {
                item_id: small.clone(),
                entry_id: edge.clone(),
                display_name: "small.png".into(),
                expected_hash: small_file.hash,
                expected_size: small_file.size,
                media_type: small_file.media_type,
            })
            .await,
    )?;
    owners.original = Some(original.clone());
    let info = original.info();
    trace.check(
        "seed.original_identity",
        info.item_id == small
            && info.entry_id.as_ref() == Some(edge)
            && info.display_name == "small.png",
    )?;
    let image = trace.library("seed.select_image", product.select_image(original))?;
    owners.image = Some(image.clone());
    // A fixed real ROI demand produces two distinct media derivation products. This is not an
    // assertion about the historical Apple viewport or historical output hashes.
    trace.library(
        "seed.set_view",
        image.set_view(ImageViewport {
            width: 320,
            height: 240,
            zoom: 2.0,
            center_x: 0.5,
            center_y: 0.5,
        }),
    )?;
    trace.emit("seed.preview.begin", Value::Null);
    owners
        .images
        .push(trace.library("seed.preview", image.prepare_preview().await)?);
    trace.emit(
        "seed.preview.ready",
        json!({"info": format!("{:?}", owners.images[0].info())}),
    );
    let ready = tokio::time::timeout(WAIT, async {
        let mut states = image.states();
        while let Some(state) = states.next().await {
            let state = state.map_err(ObservationError::Library)?;
            if let Some(error) = state.error {
                return Err(ObservationError::Library(error));
            }
            if state.phase == LibraryImagePhase::PreviewReady && !state.source_validation_pending {
                return Ok(state);
            }
        }
        Err(ObservationError::EndOfStream)
    })
    .await
    .map_err(|_| ObservationError::WaitExpired)
    .and_then(|v| v);
    let ready = trace.observation("seed.preview.settled", ready)?;
    trace.emit("seed.detail.begin", json!({"view_epoch": ready.view_epoch}));
    owners
        .images
        .push(trace.library("seed.detail", image.detail(ready.view_epoch).await)?);
    trace.emit(
        "seed.detail.ready",
        json!({"info": format!("{:?}", owners.images[1].info())}),
    );
    let output_hashes: Vec<_> = owners
        .images
        .iter()
        .map(|output| output.info().output.hash)
        .collect();
    owners.close_images(trace).await;
    if trace.failed {
        return Err(());
    }
    trace.library("seed.show_root", product.show_directory(None).await)?;
    let page = trace.observation("seed.roots", view(&product, settled).await)?;
    let roots: Vec<_> = page
        .entries
        .iter()
        .filter(|entry| entry.kind == LibraryItemKind::File)
        .cloned()
        .collect();
    trace.emit("seed.roots", json!({"revision": page.revision, "entries": page.entries.iter().map(entry).collect::<Vec<_>>(), "has_more": page.has_more}));
    trace.check(
        "seed.root_shape",
        page.parent_item_id.is_none()
            && !page.has_more
            && page.entries.len() == 3
            && roots.len() == 2
            && roots.iter().all(|entry| {
                entry.entry_id.is_none()
                    && entry.file.as_ref().is_some_and(|file| {
                        file.media_type == "application/octet-stream"
                            && entry.display_name.strip_suffix(".png").is_some_and(|stem| {
                                stem.len() == 64
                                    && stem.bytes().all(|byte| byte.is_ascii_hexdigit())
                            })
                            && output_hashes.contains(&file.hash)
                    })
            })
            && roots[0].file != roots[1].file,
    )?;
    owners.close_seed(trace).await;
    if trace.failed {
        return Err(());
    }
    Ok(roots)
}

async fn public_thumbnail(
    owners: &mut Owners,
    trace: &mut Trace,
    source: &LibraryEntry,
) -> Step<PreviewFinished> {
    let Some(raw) = &source.file else {
        trace.check("public.file_missing", false)?;
        unreachable!("a successful file check has a source file");
    };
    let request = ThumbnailRequest {
        workspace_id: WORKSPACE.into(),
        source_item_id: source.item_id.clone(),
        expected: ItemFile {
            hash: raw.hash.clone(),
            size: raw.size,
            media_type: raw.media_type.clone(),
        },
    };
    trace.emit("public.start.begin", json!({"source": entry(source)}));
    trace.connect("public.request.validate", request.validate())?;
    trace.emit("public.request.valid", Value::Null);
    let Some(preview) = owners.preview.clone() else {
        trace.check("public.client_missing", false)?;
        unreachable!("a successful client check has a preview client");
    };
    let events = match preview.thumbnail(request).await {
        Ok(events) => events,
        Err(error) => {
            // No Accepted was observed. A transport/deadline error cannot prove
            // rejection before host admission; stop further admission and close.
            let _ = trace.connect::<()>("public.start.error_no_accepted_observed", Err(error));
            return Err(());
        }
    };
    owners.events = Some(events);
    trace.emit("public.start.returned_stream", Value::Null);
    let mut finished = false;
    let mut terminal = None;
    let mut count = 0;
    loop {
        let next = owners
            .events
            .as_mut()
            .expect("owned stream installed")
            .next()
            .await;
        match next {
            Some(Ok(PreviewEvent::Accepted(operation_value))) => {
                count += 1;
                trace.emit("public.accepted", operation(&operation_value));
                owners.accepted = Some(operation_value);
            }
            Some(Ok(PreviewEvent::Finished(value))) => {
                count += 1;
                trace.finished("public.finished", &value);
                finished = true;
                terminal = Some(value);
                owners.accepted = None;
            }
            Some(Err(error)) => {
                let stage = if owners.accepted.is_some() {
                    "public.stream.error_after_accepted"
                } else {
                    "public.stream.error_before_accepted_observed"
                };
                let _ = trace.connect::<()>(stage, Err(error));
                return Err(());
            }
            None => break,
        }
        trace.check("public.event_bound", count <= MAX_EVENTS)?;
    }
    owners.events = None;
    trace.check("public.eof", finished && count == MAX_EVENTS)?;
    // Return only the same typed terminal already observed through normal EOF.
    // Existing callers may discard it; feedback uses its actual publication ID.
    Ok(*terminal.expect("Finished retained after the existing EOF proof"))
}

async fn library_thumbnails(
    owners: &mut Owners,
    trace: &mut Trace,
    roots: &[LibraryEntry],
) -> Step<()> {
    let Some(product) = owners.product.clone() else {
        return trace.check("library.missing", false);
    };
    let page = trace.observation("library.root_page", view(&product, settled).await)?;
    trace.check(
        "library.same_two_root_entries",
        roots.iter().all(|row| page.entries.contains(row)),
    )?;
    trace.emit(
        "library.set_visible.begin",
        json!({"revision": page.revision, "sources": roots.iter().map(entry).collect::<Vec<_>>()}),
    );
    let epoch = trace.library(
        "library.set_visible",
        product.set_visible_thumbnails(page.revision, roots.to_vec()),
    )?;
    trace.emit(
        "library.set_visible.accepted",
        json!({"visible_epoch": epoch}),
    );
    let observed = view(&product, |state| {
        settled(state)
            && state.thumbnails.visible_epoch == epoch
            && state.thumbnails.rows.len() == 2
            && state
                .thumbnails
                .rows
                .iter()
                .all(|row| matches!(row.phase, Phase::Ready | Phase::Failed))
    })
    .await;
    trace.emit("library.rows.observed", thumbnail_rows(&product.snapshot()));
    let state = trace.observation("library.rows.wait", observed)?;
    trace.emit("library.rows.terminal", thumbnail_rows(&state));
    for (index, row) in state.thumbnails.rows.iter().enumerate() {
        if row.phase != Phase::Ready {
            trace.failed = true;
            continue;
        }
        let output = trace.library("library.thumbnail", product.thumbnail(epoch, index as u32))?;
        owners.thumbnails.push(output.clone());
        trace.library("library.ensure_current", output.ensure_current(epoch))?;
        let info = output.info();
        trace.emit("library.output.ready", json!({"source_item_id": row.source.item_id, "output_item_id": info.item_id, "file": file(&info.file)}));
        // The host produced this Ready. No pixel rendering or range-read success
        // is claimed by merely obtaining the public thumbnail output handle.
    }
    Ok(())
}

#[tokio::test]
#[ignore = "central queue only: fresh PNG/TIFF inputs and trusted media derivation worker/vips/vipsheader"]
async fn actual_root_derived_thumbnails_report_typed_boundaries() {
    let trusted = tools();
    // No host exists if required fresh-input variables are absent.
    let _ = env_path("WEFT_M13_IMAGE");
    let _ = env_path("WEFT_M13_ROOT_LARGE_IMAGE");
    let h = Harness::open().await;
    let mut owners = Owners::default();
    let mut trace = Trace::default();
    let result = AssertUnwindSafe(async {
        trace.emit("host.enable_preview.begin", Value::Null);
        trace.host(
            "host.enable_preview",
            h.host.enable_image_preview(trusted).await,
        )?;
        let roots = seed(&h, &mut owners, &mut trace).await?;
        let router = trace.host("server.register", h.host.register_image_preview(h.router()))?;
        trace.emit("server.start.begin", Value::Null);
        owners.server = Some(Server::start(&h.host, router).await);
        let server = owners.server.as_ref().expect("server installed");
        let client = trace.connect(
            "public.client.open",
            Client::authenticated_loopback(&server.origin, TOKEN),
        )?;
        owners.client = Some(client.clone());
        owners.preview =
            Some(trace.connect("public.preview.open", ImagePreviewClient::new(client))?);
        for root in &roots {
            public_thumbnail(&mut owners, &mut trace, root).await?;
        }
        // The second leg deliberately follows the public calls on this host.
        // A prior execution error remains a failure, even if this leg succeeds.
        trace.emit(
            "library.open.begin",
            json!({"public_leg_had_error": trace.failed}),
        );
        owners.product = Some(
            h.web(
                owners.server.as_ref().expect("server retained"),
                owners.io.clone(),
            )
            .await,
        );
        library_thumbnails(&mut owners, &mut trace, &roots).await
    })
    .catch_unwind()
    .await;
    match result {
        Ok(Ok(())) => {}
        Ok(Err(())) => trace.failed = true,
        Err(_) => {
            trace.failed = true;
            trace.emit("fixture_or_diagnostic.panic", Value::Null);
        }
    }
    owners.close(&h, &mut trace).await;
    trace.emit("diagnostic.end", json!({"ok": !trace.failed}));
    assert!(
        !trace.failed,
        "root-derived diagnostic failed; inspect M13_ROOT_DERIVED records including close"
    );
}

#[path = "library_root_derived_diagnostic/feedback.rs"]
mod feedback;

#[tokio::test]
#[ignore = "central queue only: fresh PNG/TIFF inputs and trusted media derivation worker/vips/vipsheader"]
async fn actual_published_thumbnail_roots_reenter_public_and_library() {
    feedback::run().await;
}
