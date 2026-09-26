//! One finite reentry of actual Finished publication Items, never MediaInfo IDs.
use super::*;
use weft_core::items::{GetItem, LocalFileStatus};
use weft_ingest::{JobKey, JobRecord, JobSnapshot, JobState};
use weft_media_derive::{DerivationRequest, Operation, PLUGIN_ID};

fn observed<T, E: std::fmt::Display>(
    trace: &mut Trace,
    stage: &str,
    result: Result<T, E>,
) -> Step<T> {
    result.map_err(|error| {
        trace.failed = true;
        let text = error.to_string();
        trace.emit(
            stage,
            json!({
                "error_type": std::any::type_name::<E>(),
                "error": text.chars().take(512).collect::<String>(),
                "error_truncated": text.chars().count() > 512,
            }),
        );
    })
}

/// These are observations of the existing job and source/target, not new writes
/// or a substitute Ready. Readers are released before another control request.
async fn proof(
    h: &Harness,
    trace: &mut Trace,
    phase: &str,
    source: &LibraryEntry,
    publication: &ReadyPreview,
) -> Step<JobSnapshot> {
    let key = JobKey {
        namespace: PLUGIN_ID.into(),
        command_id: publication.publication_command_id.clone(),
    };
    let owner = h.host.files().owner();
    let ingest = h.host.files().ingest();
    let record = observed(
        trace,
        &format!("{phase}.job.query"),
        ingest.jobs().query(&key).await,
    )?;
    let job = match record {
        JobRecord::Full(job) => *job,
        other => {
            trace.emit(
                phase,
                json!({"job_state": format!("{:?}", other.state()), "full_details": false}),
            );
            trace.check("feedback.job_requires_full_details", false)?;
            unreachable!("a failed full-details check stops this proof");
        }
    };
    let recipe = observed(
        trace,
        &format!("{phase}.recipe.parse"),
        DerivationRequest::parse(&job.request.source),
    )?;
    let recipe_key = observed(trace, &format!("{phase}.recipe.key"), recipe.key())?;
    let submitted = observed(
        trace,
        &format!("{phase}.recipe.submit_identity"),
        recipe.submit(owner.identity().to_owned(), h.library.space(), None),
    )?;
    let targets = observed(
        trace,
        &format!("{phase}.job.targets"),
        ingest.jobs().targets(&key, "", 2).await,
    )?;
    trace.emit(
        phase,
        json!({
            "source": entry(source), "publication_item_id": publication.output_item_id,
            "publication_file": publication.published_file,
            "recipe_key": recipe_key, "recipe": recipe,
            "job": {"request": job.request, "request_digest": job.request_digest,
                "state": format!("{:?}", job.state), "attempt": job.attempt,
                "revision": job.revision, "root_target": job.root_target,
                "published_files": job.published_files, "published_bytes": job.published_bytes,
                "failure_kind": job.failure.as_ref().map(|failure| format!("{:?}", failure.kind))},
            "target_count": targets.len(),
            "targets": targets.iter().map(|target| json!({
                "key": target.key, "source": target.source, "item_id": target.item_id,
                "parent_item_id": target.parent_item_id, "name": target.name,
                "intent": target.intent, "sealed": target.sealed,
                "publication": target.publication,
            })).collect::<Vec<_>>(),
        }),
    );
    trace.check("feedback.exact_one_target", targets.len() == 1)?;
    let target = &targets[0];
    let source_file = trace.connect(
        &format!("{phase}.source.metadata"),
        owner
            .item_get_file_meta(GetItem {
                space: h.library.space(),
                item_id: source.item_id.clone(),
            })
            .await,
    )?;
    let output_file = trace.connect(
        &format!("{phase}.output.metadata"),
        owner
            .item_get_file_meta(GetItem {
                space: h.library.space(),
                item_id: publication.output_item_id.clone(),
            })
            .await,
    )?;
    let source_local = trace.connect(
        &format!("{phase}.source.local"),
        owner
            .item_file_state(h.library.space(), source.item_id.clone())
            .await,
    )?;
    let output_local = trace.connect(
        &format!("{phase}.output.local"),
        owner
            .item_file_state(h.library.space(), publication.output_item_id.clone())
            .await,
    )?;
    let mut reader = observed(
        trace,
        &format!("{phase}.cas.open"),
        h.host.files().files().open_reader(&output_file.hash).await,
    )?;
    let manifest = reader.manifest().clone();
    // Verify only a bounded PNG prefix (and its containing chunk). Do not claim
    // a full CAS rescan, decoder result, or screen pixels from this observation.
    let read = tokio::task::spawn_blocking(move || reader.read_at(0, 24)).await;
    let read = observed(trace, &format!("{phase}.cas.join"), read)?;
    let prefix = observed(trace, &format!("{phase}.cas.read"), read)?;
    trace.emit(&format!("{phase}.files"), json!({
        "source_item_id": source.item_id, "source_file": source_file,
        "output_item_id": publication.output_item_id, "output_file": output_file,
        "source_local": source_local, "output_local": output_local,
        "cas": {"hash": manifest.hash, "size": manifest.size,
            "verified_prefix": prefix.as_ref(), "reader_released": true},
        "target_equals_request_source": target.item_id.as_deref() == Some(source.item_id.as_str()),
    }));
    let same_file = source.file.as_ref().is_some_and(|file| {
        file.hash == source_file.hash
            && file.size == source_file.size
            && file.media_type == source_file.media_type
    });
    trace.check(
        "feedback.ready_proofs",
        same_file
            && source_file == publication.published_file
            && output_file == publication.published_file
            && source.item_id == publication.output_item_id
            && job.request.key == key
            && job.request == submitted
            && job.request.space == h.library.space()
            && job.request.parent_item_id.is_none()
            && job.request.plugin_id == PLUGIN_ID
            && job.request.artifact == publication.producer_artifact
            && job.state == JobState::Completed
            && job.published_files == 1
            && recipe_key == publication.recipe_key
            && recipe.recipe_version == publication.recipe_version
            && recipe.source.hash == source_file.hash
            && recipe.source.size == source_file.size
            && recipe.source.version == source_file.hash
            && recipe.operation
                == (Operation::Thumbnail {
                    max_edge: THUMBNAIL_MAX_EDGE,
                })
            && target.item_id.as_deref() == Some(publication.output_item_id.as_str())
            && target
                .intent
                .as_ref()
                .and_then(|intent| intent.file.as_ref())
                == Some(&output_file)
            && source_local.hash == source_file.hash
            && source_local.status == LocalFileStatus::Ready
            && source_local.verified_bytes == source_file.size
            && output_local.hash == output_file.hash
            && output_local.status == LocalFileStatus::Ready
            && output_local.verified_bytes == output_file.size
            && manifest.hash == output_file.hash
            && manifest.size == output_file.size
            && prefix.starts_with(b"\x89PNG\r\n\x1a\n"),
    )?;
    Ok(job)
}

pub(super) async fn run() {
    let trusted = tools();
    let _ = env_path("WEFT_M13_IMAGE");
    let _ = env_path("WEFT_M13_ROOT_LARGE_IMAGE");
    let h = Harness::open().await;
    let mut owners = Owners::default();
    let mut trace = Trace::default();
    let result = AssertUnwindSafe(async {
        trace.emit("feedback.host.enable_preview.begin", Value::Null);
        trace.host("feedback.host.enable_preview", h.host.enable_image_preview(trusted).await)?;
        let roots = seed(&h, &mut owners, &mut trace).await?;
        let router = trace.host("feedback.server.register", h.host.register_image_preview(h.router()))?;
        owners.server = Some(Server::start(&h.host, router).await);
        let server = owners.server.as_ref().expect("server installed");
        let client = trace.connect("feedback.public.client.open", Client::authenticated_loopback(&server.origin, TOKEN))?;
        owners.client = Some(client.clone());
        owners.preview = Some(trace.connect("feedback.public.preview.open", ImagePreviewClient::new(client))?);

        let mut publications = Vec::new();
        for root in &roots {
            trace.emit("feedback.first_public.begin", entry(root));
            let finished = public_thumbnail(&mut owners, &mut trace, root).await?;
            let expected = finished.operation.request.expected();
            let Ok(PreviewReady::Thumbnail(ready)) = &finished.outcome else {
                trace.check("feedback.first_public_requires_thumbnail", false)?;
                unreachable!("a failed first publication stops feedback admission");
            };
            // Require a real idempotent output, never derive repeatedly until a
            // fixed point happens or substitute the old MediaInfo item_id.
            trace.check("feedback.idempotent_new_publication",
                ready.published_file == *expected && ready.output_item_id != root.item_id)?;
            publications.push(ready.clone());
        }
        trace.check("feedback.two_distinct_publications", publications.len() == 2
            && publications[0].output_item_id != publications[1].output_item_id)?;
        trace.emit("feedback.library.open.begin", json!({
            "publication_ids_from_finished": publications.iter().map(|value| &value.output_item_id).collect::<Vec<_>>(),
            "media_info_item_id_is_not_publication_target": true,
        }));
        let product = h.web(owners.server.as_ref().expect("server retained"), owners.io.clone()).await;
        owners.product = Some(product.clone());
        let page = trace.observation("feedback.library.published_roots", view(&product, |state| {
            settled(state) && publications.iter().all(|publication| state.entries.iter()
                .any(|entry| entry.item_id == publication.output_item_id))
        }).await)?;
        // Keep current page order. Identity comes from Finished; each full entry
        // comes from the real Library page, never from a synthesized DTO.
        let feedback: Vec<_> = page.entries.iter().filter(|entry| publications.iter()
            .any(|publication| publication.output_item_id == entry.item_id)).cloned().collect();
        trace.emit("feedback.library.roots", json!({"revision": page.revision,
            "entries": page.entries.iter().map(entry).collect::<Vec<_>>(), "has_more": page.has_more}));
        trace.check("feedback.exact_five_root_rows", page.parent_item_id.is_none()
            && !page.has_more && page.entries.len() == 5 && feedback.len() == 2
            && feedback.iter().all(|row| row.entry_id.is_none() && row.kind == LibraryItemKind::File))?;

        for source in &feedback {
            let publication = publications.iter().find(|ready| ready.output_item_id == source.item_id)
                .expect("feedback row was selected by its Finished publication ID");
            let before = proof(&h, &mut trace, "feedback.before_public", source, publication).await?;
            trace.emit("feedback.public_reentry.begin", entry(source));
            // A typed failed Finished still proves settlement and permits the
            // finite Library leg. Trace retains the failure; it cannot pass.
            let finished = public_thumbnail(&mut owners, &mut trace, source).await?;
            trace.emit("feedback.public_reentry.settled", json!({
                "operation": operation(&finished.operation), "outcome_ok": finished.outcome.is_ok(),
            }));
            let after = proof(&h, &mut trace, "feedback.after_public", source, publication).await?;
            trace.check("feedback.public_job_identity_unchanged", before.request == after.request
                && before.request_digest == after.request_digest)?;
        }
        trace.emit("feedback.library_reentry.begin", json!({"public_leg_had_error": trace.failed,
            "sources": feedback.iter().map(entry).collect::<Vec<_>>()}));
        library_thumbnails(&mut owners, &mut trace, &feedback).await?;
        for source in &feedback {
            let publication = publications.iter().find(|ready| ready.output_item_id == source.item_id)
                .expect("Library used the same two Finished publication rows");
            proof(&h, &mut trace, "feedback.after_library", source, publication).await?;
        }
        Ok(())
    }).catch_unwind().await;
    match result {
        Ok(Ok(())) => {}
        Ok(Err(())) => trace.failed = true,
        Err(_) => {
            trace.failed = true;
            trace.emit("feedback.fixture_or_diagnostic.panic", Value::Null);
        }
    }
    owners.close(&h, &mut trace).await;
    trace.emit("feedback.diagnostic.end", json!({"ok": !trace.failed}));
    assert!(
        !trace.failed,
        "root feedback diagnostic failed; inspect M13_ROOT_DERIVED records including close"
    );
}
