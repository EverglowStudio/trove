#![cfg(unix)]

#[path = "library_media_support/mod.rs"]
mod support;

use futures::{FutureExt, StreamExt};
use std::{collections::BTreeSet, time::Duration};
use support::*;
use trove_core::library::{ItemContentKind, ItemMutation, ItemOrderTarget, ItemRef};
use trove_ffi::*;

#[tokio::test]
async fn rust_page_is_bounded_and_watch_restarts_the_current_query() {
    let h = Harness::open().await;
    let created = h
        .library
        .apply(
            h.command(),
            None,
            vec![
                create("folder", ItemContentKind::Metadata, "Folder"),
                ItemMutation::Create {
                    temp_id: "person".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec!["trove:person".into()],
                    title: "Catalog person".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "catalog-reference".into(),
                    parent: ItemRef::Temp("person".into()),
                    child: ItemRef::Temp("folder".into()),
                    relation: "trove:reference".into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let folder = created.created_items["folder"].clone();
    let mut mutations = Vec::new();
    for index in 0..65 {
        let name = format!("entry-{index:02}");
        mutations.push(create(&name, ItemContentKind::Text, &name));
        mutations.push(ItemMutation::Link {
            relation: weft_core::items::DIRECTORY_RELATION.into(),
            types: Vec::new(),
            temp_id: format!("edge-{index}"),
            parent: ItemRef::Id(folder.clone()),
            child: ItemRef::Temp(name.clone()),
            name,
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
    }
    let added = h.library.apply(h.command(), None, mutations).await.unwrap();
    let product = h.product().await;
    assert_eq!(product.snapshot().entries.len(), 1);
    assert_eq!(product.snapshot().entries[0].item_id, folder);
    assert_eq!(product.snapshot().entries[0].kind, LibraryItemKind::Folder);
    product.show_directory(Some(folder.clone())).await.unwrap();
    let first = product.snapshot();
    assert_eq!(first.entries.len(), LIBRARY_PAGE_SIZE as usize);
    assert!(first.has_more && !first.through.is_empty());
    assert!(first.entries.iter().all(|entry| entry.entry_id.is_some()));
    let ids: BTreeSet<_> = first
        .entries
        .iter()
        .map(|entry| entry.item_id.clone())
        .collect();
    product.next_page().await.unwrap();
    let second = product.snapshot();
    assert_eq!(
        second.entries.len(),
        1,
        "the Rust page is replaced, never accumulated"
    );
    assert!(!second.has_more);
    assert!(!ids.contains(&second.entries[0].item_id));
    assert_eq!(product.next_page().await, Err(LibraryError::Busy));

    let renamed = first.entries[0].entry_id.clone().unwrap();
    h.library
        .apply(
            h.command(),
            None,
            vec![ItemMutation::SetEdgeName {
                edge_id: renamed.clone(),
                name: "renamed-entry".into(),
            }],
        )
        .await
        .unwrap();
    // Watch revalidates the exact displayed anchor, even for a change on an earlier page.
    let watched = view_matching(&product, |view| view.revision > second.revision).await;
    assert_eq!(watched.error, None);
    assert_eq!(watched.parent_item_id, Some(folder.clone()));
    assert_eq!(
        watched.entries, second.entries,
        "watch preserves the second-page anchor and replaces, never accumulates, its window"
    );
    assert!(!watched.has_more);

    // Only explicit refresh returns to the first page and exposes its renamed entry.
    product.refresh().await.unwrap();
    let refreshed = view_matching(&product, |view| {
        view.entries.iter().any(|entry| {
            entry.entry_id.as_ref() == Some(&renamed) && entry.display_name == "renamed-entry"
        })
    })
    .await;
    assert_eq!(refreshed.parent_item_id, Some(folder.clone()));
    assert_eq!(refreshed.entries.len(), LIBRARY_PAGE_SIZE as usize);
    assert!(refreshed.has_more && refreshed.revision > second.revision);
    assert!(refreshed.revision > watched.revision);
    assert_eq!(refreshed.entries[0].entry_id.as_ref(), Some(&renamed));

    // Multiple entries for one canonical Item are not collapsed by name or Item ID.
    let duplicate = added.created_items["entry-00"].clone();
    h.library
        .apply(
            h.command(),
            None,
            vec![ItemMutation::Link {
                relation: weft_core::items::DIRECTORY_RELATION.into(),
                types: Vec::new(),
                temp_id: "alias".into(),
                parent: ItemRef::Id(folder),
                child: ItemRef::Id(duplicate.clone()),
                name: "alias".into(),
                properties: Default::default(),
                order: ItemOrderTarget::Start,
            }],
        )
        .await
        .unwrap();
    // A new entry before the current anchor also requires explicit refresh to become visible.
    let watched = view_matching(&product, |view| view.revision > refreshed.revision).await;
    assert_eq!(watched.error, None);
    assert_eq!(watched.parent_item_id, refreshed.parent_item_id);
    assert_eq!(watched.entries, refreshed.entries);
    assert!(watched.has_more);
    product.refresh().await.unwrap();
    let aliases = view_matching(&product, |view| {
        view.entries
            .iter()
            .filter(|entry| entry.item_id == duplicate)
            .count()
            == 2
    })
    .await;
    let edge_ids: BTreeSet<_> = aliases
        .entries
        .iter()
        .filter(|entry| entry.item_id == duplicate)
        .map(|entry| entry.entry_id.clone())
        .collect();
    assert_eq!(edge_ids.len(), 2);
    drained(&product.close().await, false);
    h.close().await;
}

#[tokio::test]
async fn fixed_cas_selection_survives_set_file_and_sibling_close() {
    let h = Harness::open().await;
    let before: Vec<u8> = (0..300 * 1024).map(|index| (index % 251) as u8).collect();
    let after: Vec<u8> = before.iter().map(|byte| byte ^ 0x5a).collect();
    let old_file = h.import(&before).await;
    let item = h.add_file("original.bin", old_file.clone(), true).await;
    let product = h.product().await;
    let old = selected(&product, &item, &old_file).await;
    let sibling = selected(&product, &item, &old_file).await;
    assert_eq!(old.info().representation, Representation::Original);
    assert_eq!(
        old.media().snapshot().source.identity,
        SourceIdentity::Cas {
            hash: old_file.hash.clone()
        }
    );
    assert_eq!(old.media().snapshot().source.channel, ReadChannel::Pinned);
    assert!(old.derivation().is_none());
    let start = 250 * 1024;
    assert_eq!(
        read(&old, start as u64, 32 * 1024).await,
        before[start..start + 32 * 1024]
    );

    let new_file = h.import(&after).await;
    h.replace(&item, new_file.clone()).await;
    view_matching(&product, |view| {
        view.entries.iter().any(|entry| {
            entry
                .file
                .as_ref()
                .is_some_and(|file| file.hash == new_file.hash)
        })
    })
    .await;
    assert!(matches!(
        product
            .open_item(item.clone(), old_file.hash.clone(), old_file.size)
            .await,
        Err(LibraryError::VersionChanged)
    ));
    assert_eq!(
        read(&old, start as u64, 32 * 1024).await,
        before[start..start + 32 * 1024]
    );
    let current = selected(&product, &item, &new_file).await;
    assert_eq!(
        read(&current, start as u64, 32 * 1024).await,
        after[start..start + 32 * 1024]
    );
    old.close().await.unwrap();
    assert_eq!(read(&sibling, 0, 64).await, before[..64]);
    drained(&product.close().await, false);
    assert_eq!(current.media().snapshot().phase, MediaPhase::Closed);
    assert_eq!(sibling.media().snapshot().budget.resources, 0);
    assert!(
        h.library.get(item).await.is_ok(),
        "borrowed Host and sibling Client stay usable"
    );
    h.close().await;
}

#[tokio::test]
async fn local_not_ready_is_explicit_and_missing_pair_never_falls_back_to_local() {
    let h = Harness::open().await;
    let file = h.import(b"CAS exists but the Item is not Ready yet").await;
    let item = h.add_file("unverified.bin", file.clone(), false).await;
    let product = h.product().await;
    assert!(matches!(
        product
            .open_item(item.clone(), file.hash.clone(), file.size)
            .await,
        Err(LibraryError::NotReady)
    ));
    h.mark_ready(&item).await;
    let media = selected(&product, &item, &file).await;
    media.close().await.unwrap();
    drained(&product.close().await, false);
    let pair = TroveLibrary::from_host(
        h.host.clone(),
        WORKSPACE.into(),
        LibraryLocation::Pair {
            pairing_id: "absent-pair".into(),
        },
    )
    .await;
    assert!(
        pair.is_err(),
        "an absent pair must not select the local Library"
    );
    assert!(h.library.get(item).await.is_ok());
    h.close().await;
}

#[tokio::test]
async fn media_capacity_is_bounded_and_released_only_after_owned_close() {
    let h = Harness::open().await;
    let file = h.import(b"bounded-media-window").await;
    let item = h.add_file("window.bin", file.clone(), true).await;
    let product = h.product().await;
    let mut media = Vec::new();
    for _ in 0..LIBRARY_MAX_MEDIA {
        media.push(selected(&product, &item, &file).await);
    }
    assert!(matches!(
        product
            .open_item(item.clone(), file.hash.clone(), file.size)
            .await,
        Err(LibraryError::Busy)
    ));
    media.remove(0).close().await.unwrap();
    media.push(selected(&product, &item, &file).await);
    drained(&product.close().await, false);
    for value in media {
        assert_eq!(value.media().snapshot().budget.resources, 0);
    }
    h.close().await;
}

#[tokio::test]
async fn dropped_close_observer_keeps_actual_buffers_and_leases_in_the_drain() {
    let h = Harness::open().await;
    let file = h.import(b"retained-media-resource").await;
    let item = h.add_file("retained.bin", file.clone(), true).await;
    let product = h.product().await;
    let selected = selected(&product, &item, &file).await;
    let media = selected.media();
    let generation = media.snapshot().generation;
    let buffer = media
        .read_at(generation, 0, file.size as u32, WorkPriority::Visible)
        .unwrap()
        .wait()
        .await
        .unwrap();
    let lease = media
        .reserve_resource(
            generation,
            ResourceKind::Compressed,
            file.size,
            WorkPriority::Visible,
        )
        .unwrap();
    lease.finish().unwrap();
    product.begin_close();
    assert_eq!(product.refresh().await, Err(LibraryError::Closed));
    assert!(product.close().now_or_never().is_none());
    assert!(
        tokio::time::timeout(Duration::from_millis(20), product.close())
            .await
            .is_err()
    );
    drop(buffer);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), product.close())
            .await
            .is_err()
    );
    drop(lease);
    let report = tokio::time::timeout(WAIT, product.close()).await.unwrap();
    drained(&report, false);
    assert_eq!(report, product.close().await);
    assert_eq!(media.snapshot().budget.compressed_bytes, 0);
    assert_eq!(media.snapshot().budget.resources, 0);
    assert!(product.snapshot().closed);
    h.close().await;
}

#[tokio::test]
async fn backend_failure_is_preserved_while_the_product_finishes_other_cleanup() {
    // This models the typed backend acknowledgement contract, not platform playback.
    let h = Harness::open().await;
    let file = h.import(b"backend-close-contract").await;
    let item = h.add_file("backend.bin", file.clone(), true).await;
    let product = h.product().await;
    let selected = selected(&product, &item, &file).await;
    let media = selected.media();
    let mut requests = media.attach_backend().unwrap();
    requests.next().await.unwrap().unwrap();
    product.begin_close();
    let request = requests.next().await.unwrap().unwrap();
    assert_eq!(request.target.intent, PlaybackIntent::Closed);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), product.close())
            .await
            .is_err()
    );
    media
        .report_backend(BackendReport {
            sequence: request.sequence,
            generation: request.generation,
            event: BackendEvent::Closed {
                result: MediaCloseResult {
                    first_error: Some(MediaError::Backend),
                    cleanup_errors: vec![
                        MediaError::Integrity,
                        MediaError::Io,
                        MediaError::Worker,
                        MediaError::Io,
                    ],
                    omitted_cleanup_errors: 0,
                },
            },
        })
        .unwrap();
    let report = tokio::time::timeout(WAIT, product.close()).await.unwrap();
    assert_eq!(report.first_error, Some(LibraryError::Media));
    assert_eq!(
        report.cleanup_errors,
        vec![
            LibraryError::Integrity,
            LibraryError::Media,
            LibraryError::Worker,
            LibraryError::Media
        ]
    );
    assert!(!report.media_drained);
    let media_report = media.close().await.unwrap();
    assert_eq!(media_report.first_error, Some(MediaError::Backend));
    assert_eq!(
        media_report.cleanup_errors,
        vec![
            MediaError::Integrity,
            MediaError::Io,
            MediaError::Worker,
            MediaError::Io
        ]
    );
    assert_eq!(media_report.omitted_cleanup_errors, 0);
    assert_eq!(media.close().await.unwrap(), media_report);
    assert_eq!(selected.close().await, Err(LibraryError::Media));
    assert_eq!(media.snapshot().close_result, Some(media_report));
    assert!(
        report.cache_closed && report.client_local_drained && report.client_cleanup_acknowledged
    );
    assert_eq!(report.host_closed, None);
    assert_eq!(report, product.close().await);
    assert!(h.library.get(item).await.is_ok());
    h.close().await;
}

#[tokio::test]
async fn strict_existing_constructor_and_owned_close_allow_reopen_without_reinitializing() {
    let temporary = tempfile::tempdir().unwrap();
    let missing = temporary.path().join("missing");
    assert!(
        TroveLibrary::open_existing(
            missing.to_str().unwrap().into(),
            WORKSPACE.into(),
            LibraryLocation::Local
        )
        .await
        .is_err()
    );
    assert!(!missing.join("library.sqlite").exists());
    let root = temporary.path().join("existing");
    let host = trove_host::TroveHost::initialize(config(&root))
        .await
        .unwrap();
    host.close().await.unwrap();
    drop(host);
    for _ in 0..3 {
        let product = TroveLibrary::open_existing(
            root.to_str().unwrap().into(),
            WORKSPACE.into(),
            LibraryLocation::Local,
        )
        .await
        .unwrap();
        drained(&product.close().await, true);
        drop(product);
    }
}

#[tokio::test]
async fn dropped_product_starts_shutdown_and_a_completion_observer_can_still_join() {
    let h = Harness::open().await;
    let file = h.import(b"drop-is-not-a-detached-resource-leak").await;
    let item = h.add_file("drop.bin", file.clone(), true).await;
    let product = h.product().await;
    let selected = selected(&product, &item, &file).await;
    let mut states = product.states();
    drop(product);
    tokio::time::timeout(WAIT, async {
        while let Some(state) = states.next().await {
            if state.unwrap().closed {
                return;
            }
        }
        panic!("Library stream ended before owned close completed");
    })
    .await
    .unwrap();
    assert_eq!(selected.media().snapshot().phase, MediaPhase::Closed);
    let reopened = h.product().await;
    drained(&reopened.close().await, false);
    h.close().await;
}

#[tokio::test]
#[ignore = "central queue: real media fixture image, libvips and prebuilt media derivation worker required"]
async fn actual_derived_image_ready_becomes_preview_and_completed_reuse_keeps_lineage() {
    let h = Harness::open().await;
    let image_path = env_path("WEFT_M12_IMAGE");
    let tools = weft_media_derive::ToolPaths {
        ffmpeg: None,
        ffprobe: None,
        vips: Some(env_path("WEFT_M10_VIPS")),
        vipsheader: Some(env_path("WEFT_M10_VIPSHEADER")),
        ..Default::default()
    };
    let executable = env_path("WEFT_M12_DERIVE_EXECUTABLE");
    let file = h.import_path(&image_path, "image/tiff").await;
    let item = h
        .add_file("real-large-image.tiff", file.clone(), true)
        .await;
    let product = h.product().await;
    let original = selected(&product, &item, &file).await;
    let image = TroveImageSession::open(original.media()).unwrap();
    let state = image.probe().await.unwrap();
    assert_eq!(state.phase, ImagePhase::DerivativeRequired);
    let demand = state
        .derivative
        .expect("use an actual large/tiled media fixture image");
    let demand = rust_demand(demand);
    image.close().await.unwrap();
    drop(image);
    let preview = tokio::time::timeout(
        Duration::from_secs(240),
        product.derive_image(original.clone(), demand, tools.clone(), executable.clone()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(original.media().snapshot().phase, MediaPhase::Closed);
    assert_eq!(
        preview.info().representation,
        Representation::Preview {
            original: SourceIdentity::Cas {
                hash: file.hash.clone()
            }
        }
    );
    let ready = preview
        .derivation()
        .expect("actual retained media derivation result");
    assert_eq!(ready.job.state, weft_ingest::JobState::Completed);
    assert_eq!(ready.request.source.version, file.hash);
    assert_eq!(preview.info().file.hash, ready.file.hash);
    assert_eq!(
        preview.info().file.media_type,
        ready.request.operation.media_type()
    );
    assert_eq!(
        preview.media().snapshot().source.identity,
        SourceIdentity::Cas {
            hash: ready.file.hash.clone()
        }
    );
    assert_eq!(
        h.library
            .get(item.clone())
            .await
            .unwrap()
            .summary
            .file
            .unwrap(),
        file
    );
    let output_path = h
        .host
        .files()
        .files()
        .ready_path(&ready.file.hash)
        .await
        .unwrap();
    let output = std::fs::read(output_path).unwrap();
    for (index, part) in output.chunks(256 * 1024).enumerate() {
        assert_eq!(
            read(&preview, (index * 256 * 1024) as u64, part.len() as u32).await,
            part
        );
    }
    let preview_image = TroveImageSession::open(preview.media()).unwrap();
    let state = preview_image.probe().await.unwrap();
    let header = state.header.unwrap();
    assert_eq!(header.format, ImageFormat::Png);
    assert!(header.stored_width <= 1024 && header.stored_height <= 1024);
    preview_image.close().await.unwrap();
    preview.close().await.unwrap();

    let reused = weft_media_derive::start(
        h.host.files().ingest(),
        ready.job.request.clone(),
        weft_media_derive::WorkerConfig {
            cas_root: h.host.files().root().join("cas"),
            scratch_root: h.host.files().root().join("media-derive-scratch"),
            tools,
        },
        executable,
        h.host.files().files().acquire_use().await.unwrap(),
    )
    .unwrap()
    .wait()
    .await
    .unwrap();
    let weft_media_derive::DerivationOutcome::Ready(reused) = reused else {
        panic!("completed reuse must retain its Ready result");
    };
    let reused = *reused;
    assert!(reused.reused && reused.report.is_none());
    assert_eq!(reused.file, ready.file);
    let original_again = selected(&product, &item, &file).await;
    let preview_again = product.open_ready(original_again, reused).await.unwrap();
    assert_eq!(
        preview_again.info().representation,
        preview.info().representation
    );
    assert_eq!(read(&preview_again, 0, 32).await, output[..32]);
    let stale_original = selected(&product, &item, &file).await;
    let replacement = h.import(b"a different actual CAS version").await;
    h.replace(&item, replacement.clone()).await;
    view_matching(&product, |view| {
        view.entries.iter().any(|entry| {
            entry
                .file
                .as_ref()
                .is_some_and(|value| value.hash == replacement.hash)
        })
    })
    .await;
    assert!(matches!(
        product.open_ready(stale_original.clone(), ready).await,
        Err(LibraryError::VersionChanged)
    ));
    assert_eq!(
        stale_original.media().snapshot().source.identity,
        SourceIdentity::Cas { hash: file.hash }
    );
    assert_ne!(stale_original.media().snapshot().phase, MediaPhase::Closed);
    drained(&product.close().await, false);
    h.close().await;
}

#[tokio::test]
#[ignore = "central queue: real media fixture image, libvips and prebuilt media derivation worker required"]
async fn actual_external_cas_derivation_uses_selected_root_and_survives_reopen() {
    let h = Harness::open_external().await;
    let root = h.host.files().root().to_owned();
    let cas = h.host.files().cas_root().to_owned();
    assert_ne!(cas, root.join("cas"));
    let file = h
        .import_path(&env_path("WEFT_M12_IMAGE"), "image/tiff")
        .await;
    let item = h
        .add_file("external-original.tiff", file.clone(), true)
        .await;
    let product = h.product().await;
    let original = selected(&product, &item, &file).await;
    let image = TroveImageSession::open(original.media()).unwrap();
    let state = image.probe().await.unwrap();
    assert_eq!(state.phase, ImagePhase::DerivativeRequired);
    let demand = rust_demand(state.derivative.unwrap());
    image.close().await.unwrap();
    drop(image);
    let preview = tokio::time::timeout(
        Duration::from_secs(240),
        product.derive_image(
            original.clone(),
            demand,
            weft_media_derive::ToolPaths {
                ffmpeg: None,
                ffprobe: None,
                vips: Some(env_path("WEFT_M10_VIPS")),
                vipsheader: Some(env_path("WEFT_M10_VIPSHEADER")),
                ..Default::default()
            },
            env_path("WEFT_M12_DERIVE_EXECUTABLE"),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(original.media().snapshot().phase, MediaPhase::Closed);
    assert_eq!(
        preview.info().representation,
        Representation::Preview {
            original: SourceIdentity::Cas {
                hash: file.hash.clone()
            },
        }
    );
    let ready = preview.derivation().unwrap();
    assert_eq!(ready.job.state, weft_ingest::JobState::Completed);
    assert_eq!(ready.request.source.hash, file.hash);
    let output_path = h
        .host
        .files()
        .files()
        .ready_path(&ready.file.hash)
        .await
        .unwrap();
    assert!(output_path.starts_with(std::fs::canonicalize(&cas).unwrap()));
    assert!(!root.join("cas").exists());
    let output = std::fs::read(&output_path).unwrap();
    assert_eq!(output.len() as u64, ready.file.size);
    assert!(output.starts_with(b"\x89PNG\r\n\x1a\n"));
    for (index, part) in output.chunks(256 * 1024).enumerate() {
        assert_eq!(
            read(&preview, (index * 256 * 1024) as u64, part.len() as u32).await,
            part
        );
    }
    drained(&product.close().await, false);
    assert!(h.client.close().await);
    h.host.close().await.unwrap();
    assert_eq!(h.host.files().cas_root(), cas);
    let reopened = trove_host::TroveHost::open_with_cas(config(&root), cas.clone())
        .await
        .unwrap();
    assert_eq!(reopened.files().cas_root(), cas);
    assert!(!root.join("cas").exists());
    let reader = reopened
        .files()
        .files()
        .open_reader(&ready.file.hash)
        .await
        .unwrap();
    assert_eq!(reader.manifest().hash, ready.file.hash);
    assert_eq!(reader.manifest().size, ready.file.size);
    drop(reader);
    let client = weft_core::client::Client::direct(reopened.files().owner());
    let library = trove_core::library::Library::new(client.clone(), WORKSPACE);
    assert_eq!(library.get(item).await.unwrap().summary.file.unwrap(), file);
    let derived = library.get(ready.item_id).await.unwrap();
    assert_eq!(derived.summary.file.unwrap().hash, ready.file.hash);
    assert_eq!(std::fs::read(output_path).unwrap(), output);
    assert!(client.close().await);
    reopened.close().await.unwrap();
    assert_eq!(reopened.files().cas_root(), cas);
}

fn rust_demand(value: ImageDerivativeRequest) -> weft_media::images::ImageDerivativeRequest {
    use weft_media::images as rust;
    // Convert the actual image pipeline FFI snapshot, without inventing a demand or a Ready DTO.
    assert!(matches!(value.original, SourceIdentity::Cas { .. }));
    rust::ImageDerivativeRequest {
        original: value.original.into(),
        frame_index: value.frame_index,
        region: value.region.map(Into::into),
        reason: value.reason.into(),
        max_edge: value.max_edge,
        recipe_version: value.recipe_version,
    }
}

#[tokio::test]
async fn repeated_media_and_library_close_merge_all_errors_once_through_pruning() {
    // Exercise both public entry orders against real Library/CAS sessions.
    for library_first in [false, true] {
        let h = Harness::open().await;
        let file = h.import(b"retained-close-report").await;
        let item = h.add_file("close-report.bin", file.clone(), true).await;
        let product = h.product().await;
        let selected_media = selected(&product, &item, &file).await;
        let media = selected_media.media();
        let mut requests = media.attach_backend().unwrap();
        requests.next().await.unwrap().unwrap();
        let request = media.command(MediaCommand::Close).unwrap();
        let expected = MediaCloseResult {
            first_error: Some(MediaError::Integrity),
            cleanup_errors: vec![MediaError::Io, MediaError::Io, MediaError::Worker],
            omitted_cleanup_errors: 3,
        };
        media
            .report_backend(BackendReport {
                sequence: request.sequence,
                generation: request.generation,
                event: BackendEvent::Closed {
                    result: expected.clone(),
                },
            })
            .unwrap();
        if library_first {
            assert_eq!(
                tokio::time::timeout(WAIT, selected_media.close())
                    .await
                    .unwrap(),
                Err(LibraryError::Integrity)
            );
        } else {
            assert_eq!(
                tokio::time::timeout(WAIT, media.close())
                    .await
                    .unwrap()
                    .unwrap(),
                expected
            );
        }
        for _ in 0..2 {
            assert_eq!(media.close().await.unwrap(), expected);
            assert_eq!(selected_media.close().await, Err(LibraryError::Integrity));
        }
        assert_eq!(media.snapshot().close_result, Some(expected.clone()));
        // Another admission must prune the closed slot; later finish cannot import it again.
        let sibling = selected(&product, &item, &file).await;
        sibling.close().await.unwrap();
        assert_eq!(
            sibling.media().close().await.unwrap(),
            MediaCloseResult::default()
        );
        let report = tokio::time::timeout(WAIT, product.close()).await.unwrap();
        assert_eq!(report.first_error, Some(LibraryError::Integrity));
        assert_eq!(
            report.cleanup_errors,
            vec![
                LibraryError::Media,
                LibraryError::Media,
                LibraryError::Worker,
                LibraryError::Media, // Explicit lossy projection of omitted detail.
            ]
        );
        assert!(!report.media_drained);
        assert!(
            report.cache_closed
                && report.client_local_drained
                && report.client_cleanup_acknowledged
        );
        assert_eq!(product.close().await, report);
        assert_eq!(selected_media.close().await, Err(LibraryError::Integrity));
        assert_eq!(media.close().await.unwrap(), expected);
        assert_eq!(product.close().await, report);
        h.close().await;
    }
}

#[tokio::test]
async fn metrics_follow_accepted_pages_once_and_ignore_subscriber_count() {
    let h = Harness::open().await;
    let file = h.import(b"synthetic/private contents").await;
    let item = h.add_file("synthetic/private name", file, true).await;
    let library = h.product().await;
    assert!(library.drain_metrics().events.is_empty());
    library.set_metrics_enabled(true);
    library.refresh().await.unwrap();
    assert_eq!(library.drain_metrics().events, [LibraryMetric::PageLoaded]);
    let (mut first, mut slow) = (library.states(), library.states());
    assert_eq!(
        first.next().await.unwrap().unwrap(),
        slow.next().await.unwrap().unwrap()
    );
    for _ in 0..67 {
        library.refresh().await.unwrap();
        assert_eq!(
            first.next().await.unwrap().unwrap().entries[0].item_id,
            item
        );
    }
    let last = slow.next().await.unwrap().unwrap();
    assert_eq!(last, library.snapshot());
    assert_eq!(library.next_page().await, Err(LibraryError::Busy));
    let metrics = library.drain_metrics();
    assert_eq!(metrics.events, vec![LibraryMetric::PageLoaded; 64]);
    assert_eq!(metrics.dropped, 3);
    assert!(library.drain_metrics().events.is_empty());
    library.refresh().await.unwrap();
    library.set_metrics_enabled(false);
    library.set_metrics_enabled(true);
    assert!(library.drain_metrics().events.is_empty());
    assert!(library.close().await.client_local_drained);
    assert!(slow.next().await.unwrap().unwrap().closed);
    assert!(slow.next().await.is_none());
    h.close().await;
}
