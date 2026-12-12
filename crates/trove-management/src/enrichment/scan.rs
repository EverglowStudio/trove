//! Stage 1 (`scan`): Pure offline inspection (0 network) of scoped `trove:work`
//! items, companion CAS sidecars, embedded ZIP/CBZ sidecars, `trove:ext.clues`,
//! `local_observation`, and `source_url` hints.

use super::{
    DerivedLookupKey, EnrichmentAuthor, EnrichmentCandidatePatch, EnrichmentEngine, EnrichmentTag,
    ScanReport, ScanRequest, compute_candidate_digest,
    scoring::{CandidateScoringInput, WorkScoringContext, score_candidate},
    store::RunStatsDelta,
};
use crate::{Error, Result};
use rc_zip::{
    fsm::{ArchiveFsm, EntryFsm, FsmResult},
    parse::{Archive, Entry, Method},
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    Item, ItemFilter, ItemQuery, ItemQueryScope, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, EXTERNAL_ID_PROPERTY, FILE_TYPE,
        LOCATED_AT_RELATION, WORK_ARTIFACT_RELATION, WORK_TYPE, facts,
        sidecar::{
            MAX_COMIC_INFO_BYTES, MAX_GALLERY_TXT_BYTES, MAX_GENERIC_JSON_BYTES,
            MAX_INFO_JSON_BYTES, MAX_NFO_BYTES, ParsedSidecarMetadata, SidecarFormat,
            parse_sidecar,
        },
    },
};
use trove_integration_protocol::{LookupHints, MetadataLookupKey, MetadataSourceTier, TitleHints};
use weft_core::files::{FileReader, FileStore};

const MAX_ARCHIVE_INDEX_BYTES: u64 = 4 * 1024 * 1024;
const MAX_ARCHIVE_ENTRIES: usize = 8_192;
const ARCHIVE_IO_SLICE: usize = 64 * 1024;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct ScanCursor {
    after_work_id: String,
}

fn catalog_err(err: connectrpc::ConnectError) -> Error {
    Error::Catalog(std::sync::Arc::new(err))
}

impl EnrichmentEngine {
    /// Stage 1: Pure offline scan (0 network calls).
    ///
    /// Enumerates scoped `trove:work` items, parses companion CAS sidecars and
    /// embedded archive sidecars (`ComicInfo.xml` / `info.txt` / `info.json`),
    /// verifies `local_observation.sidecar_blake3` integrity, extracts lookup keys
    /// from `trove:ext.clues` / `source_url` / hashes / titles, and persists
    /// `trove_enrich_target` + local candidates in `EnrichmentStore`.
    pub async fn scan(&self, library: &Library, request: ScanRequest) -> Result<ScanReport> {
        let options_json = serde_json::to_string(&request).map_err(|_| Error::Schema)?;
        let route_policy_json =
            serde_json::to_string(&self.routing_policy).map_err(|_| Error::Schema)?;
        let library_id = library.space().workspace_id;

        let (run_id, mut after_cursor) = if let Some(existing_id) = request.resume_run_id.as_deref()
        {
            let existing = self.store.require_run(existing_id).await?;
            let after = existing
                .cursor_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<ScanCursor>(raw).ok())
                .map(|c| c.after_work_id)
                .unwrap_or_default();
            (existing.run_id, after)
        } else {
            let mode = if request.pure_meta_only {
                "pure_meta_only"
            } else {
                "full"
            };
            let created = self
                .store
                .create_run(&library_id, mode, &route_policy_json, &options_json)
                .await?;
            (created.run_id, String::new())
        };

        let catalog = library.catalog();
        let observed_graph_version = library.state().await.map_err(catalog_err)?.applied_version;
        let base_version_json =
            serde_json::to_string(&observed_graph_version).map_err(|_| Error::Schema)?;

        let work_items = collect_scoped_works(library, &request, &mut after_cursor).await?;
        let mut scanned_works = 0usize;
        let mut sidecar_candidates = 0usize;
        let mut archive_sidecar_candidates = 0usize;
        let mut derived_keys_total = 0usize;
        let mut skipped_tampered_sidecars = 0usize;
        let mut last_work_id: Option<String> = None;

        for work in work_items {
            if self.stop.is_cancelled() {
                let cursor = last_work_id.as_deref().map(|id| {
                    serde_json::to_string(&ScanCursor {
                        after_work_id: id.to_owned(),
                    })
                    .unwrap_or_default()
                });
                self.store
                    .update_run_state(
                        &run_id,
                        "cancelled",
                        Some(cursor),
                        None,
                        &RunStatsDelta {
                            scanned_count: scanned_works as i64,
                            candidate_count: (sidecar_candidates + archive_sidecar_candidates)
                                as i64,
                            ..Default::default()
                        },
                    )
                    .await?;
                return Ok(ScanReport {
                    run_id,
                    scanned_works,
                    sidecar_candidates,
                    archive_sidecar_candidates,
                    derived_keys_total,
                    skipped_tampered_sidecars,
                    cancelled: true,
                });
            }

            let work_id = work.summary.id.clone();
            let body_version = catalog
                .work_body_version(&work_id)
                .await
                .map_err(catalog_err)?;
            let base_body_clock_json =
                serde_json::to_string(&body_version).map_err(|_| Error::Schema)?;

            // Collect attached artifacts, files, and source locations for this Work.
            let attached = inspect_work_attachments(library, &work_id).await?;
            let mut derived_keys = Vec::new();
            let mut parsed_sidecars: Vec<(String, SidecarFormat, ParsedSidecarMetadata)> =
                Vec::new();
            let mut parsed_archive_sidecars: Vec<(String, SidecarFormat, ParsedSidecarMetadata)> =
                Vec::new();

            // Extract expected sidecar_blake3 from `trove:ext.local_observation` if present
            // so attached companion sidecar files are cross-checked against it.
            let expected_obs_blake3 = work
                .properties
                .get(facts::EXT_PROPERTY)
                .and_then(Value::as_object)
                .and_then(|ext| ext.get("local_observation"))
                .and_then(Value::as_object)
                .and_then(|obs| obs.get("sidecar_blake3"))
                .and_then(Value::as_str)
                .map(str::to_owned);

            // 1. Inspect ONLY companion sidecars and archives actually attached to this Work.
            //    NEVER read an unbound CAS blob directly from an unverified `sidecar_blake3`!
            if let Some(cas) = &self.file_store {
                let mut seen_sidecar_hashes = BTreeSet::new();
                for file in &attached.files {
                    let Some(item_file) = &file.summary.file else {
                        continue;
                    };
                    if !request.skip_sidecars
                        && let Some(fmt) = detect_sidecar_format(&file.summary.title)
                    {
                        if let Some(expected_hash) = expected_obs_blake3.as_deref()
                            && expected_hash != item_file.hash
                        {
                            skipped_tampered_sidecars += 1;
                            continue;
                        }
                        if seen_sidecar_hashes.insert(item_file.hash.clone())
                            && let Ok(bytes) =
                                read_cas_bounded(cas, &item_file.hash, sidecar_max_bytes(fmt)).await
                            && let Ok(parsed) = parse_sidecar(fmt, &bytes)
                        {
                            parsed_sidecars.push((
                                format!("sidecar:{}", sidecar_format_tag(fmt)),
                                fmt,
                                parsed,
                            ));
                        }
                    } else if !request.skip_archives
                        && is_zip_archive(&file.summary.title, &item_file.media_type)
                        && let Ok(Some((fmt, bytes))) =
                            read_embedded_zip_sidecar(cas, &item_file.hash).await
                        && let Ok(parsed) = parse_sidecar(fmt, &bytes)
                    {
                        parsed_archive_sidecars.push((
                            format!("archive_sidecar:{}", sidecar_format_tag(fmt)),
                            fmt,
                            parsed,
                        ));
                    }
                }
            }

            // 2. Derive lookup keys from Work properties, `trove:ext.clues`, `local_observation`,
            //    parsed sidecars, content hashes, and title hints.
            derive_keys_for_work(
                &work,
                &attached,
                &parsed_sidecars,
                &parsed_archive_sidecars,
                &mut derived_keys,
            );

            let target_fingerprint = compute_target_fingerprint(&work, &attached, &derived_keys)?;
            let derived_keys_json =
                serde_json::to_string(&derived_keys).map_err(|_| Error::Schema)?;
            let target_row = self
                .store
                .upsert_target(
                    &run_id,
                    &work_id,
                    &base_version_json,
                    &base_body_clock_json,
                    &target_fingerprint,
                    "scanned",
                    &derived_keys_json,
                )
                .await?;

            // 3. Persist local sidecar & archive sidecar candidates.
            let scoring_ctx = WorkScoringContext {
                title: work.summary.title.clone(),
                authors: Vec::new(),
                published_year: work
                    .properties
                    .get(facts::TimeField::Published.property())
                    .and_then(Value::as_i64)
                    .and_then(year_from_epoch_ms),
                duration_ms: work
                    .properties
                    .get(facts::DURATION_MS)
                    .and_then(Value::as_u64),
                source_url: work
                    .properties
                    .get(facts::SOURCE_URL)
                    .and_then(Value::as_str)
                    .map(str::to_owned),
            };

            for (source_id, _fmt, parsed) in parsed_sidecars {
                let patch = patch_from_sidecar(&parsed);
                if patch.is_empty() {
                    continue;
                }
                let score = score_candidate(
                    &scoring_ctx,
                    &CandidateScoringInput {
                        matched_key_kind: "sidecar".into(),
                        reported_confidence_bps: 9_200,
                        candidate_title: patch.title.clone(),
                        candidate_authors: patch
                            .authors
                            .iter()
                            .map(|a| a.display_name.clone())
                            .collect(),
                        candidate_published_year: patch.published_ms.and_then(year_from_epoch_ms),
                        candidate_duration_ms: None,
                        candidate_source_url: patch.source_url.clone(),
                    },
                );
                let digest = compute_candidate_digest("local_sidecar", &source_id, None, &patch)?;
                let patch_json = serde_json::to_string(&patch).map_err(|_| Error::Schema)?;
                let penalty_json =
                    serde_json::to_string(&score.penalty_breakdown).map_err(|_| Error::Schema)?;
                self.store
                    .insert_candidate(
                        &run_id,
                        &target_row.target_id,
                        &work_id,
                        "local_sidecar",
                        &source_id,
                        "local",
                        MetadataSourceTier::PreferredIndex,
                        "sidecar",
                        None,
                        9_200,
                        score.distance_bps,
                        score.confidence_bps,
                        false,
                        score.recommendation.as_str(),
                        &penalty_json,
                        &patch_json,
                        &digest,
                    )
                    .await?;
                sidecar_candidates += 1;
            }

            for (source_id, _fmt, parsed) in parsed_archive_sidecars {
                let patch = patch_from_sidecar(&parsed);
                if patch.is_empty() {
                    continue;
                }
                let score = score_candidate(
                    &scoring_ctx,
                    &CandidateScoringInput {
                        matched_key_kind: "sidecar".into(),
                        reported_confidence_bps: 9_100,
                        candidate_title: patch.title.clone(),
                        candidate_authors: patch
                            .authors
                            .iter()
                            .map(|a| a.display_name.clone())
                            .collect(),
                        candidate_published_year: patch.published_ms.and_then(year_from_epoch_ms),
                        candidate_duration_ms: None,
                        candidate_source_url: patch.source_url.clone(),
                    },
                );
                let digest = compute_candidate_digest("archive_sidecar", &source_id, None, &patch)?;
                let patch_json = serde_json::to_string(&patch).map_err(|_| Error::Schema)?;
                let penalty_json =
                    serde_json::to_string(&score.penalty_breakdown).map_err(|_| Error::Schema)?;
                self.store
                    .insert_candidate(
                        &run_id,
                        &target_row.target_id,
                        &work_id,
                        "archive_sidecar",
                        &source_id,
                        "local",
                        MetadataSourceTier::PreferredIndex,
                        "sidecar",
                        None,
                        9_100,
                        score.distance_bps,
                        score.confidence_bps,
                        false,
                        score.recommendation.as_str(),
                        &penalty_json,
                        &patch_json,
                        &digest,
                    )
                    .await?;
                archive_sidecar_candidates += 1;
            }

            // 4. Also emit low-priority fallback candidate from `local_observation` title/description/authors
            //    when no higher-tier sidecar already supplied them.
            if let Some(obs_patch) = patch_from_local_observation(&work)
                && !obs_patch.is_empty()
            {
                let score = score_candidate(
                    &scoring_ctx,
                    &CandidateScoringInput {
                        matched_key_kind: "sidecar".into(),
                        reported_confidence_bps: 8_600,
                        candidate_title: obs_patch.title.clone(),
                        candidate_authors: obs_patch
                            .authors
                            .iter()
                            .map(|a| a.display_name.clone())
                            .collect(),
                        candidate_published_year: None,
                        candidate_duration_ms: None,
                        candidate_source_url: obs_patch.source_url.clone(),
                    },
                );
                let digest = compute_candidate_digest(
                    "local_xattr",
                    "sidecar:local_observation",
                    None,
                    &obs_patch,
                )?;
                let patch_json = serde_json::to_string(&obs_patch).map_err(|_| Error::Schema)?;
                let penalty_json =
                    serde_json::to_string(&score.penalty_breakdown).map_err(|_| Error::Schema)?;
                self.store
                    .insert_candidate(
                        &run_id,
                        &target_row.target_id,
                        &work_id,
                        "local_xattr",
                        "sidecar:local_observation",
                        "local",
                        MetadataSourceTier::Fallback,
                        "sidecar",
                        None,
                        8_600,
                        score.distance_bps,
                        score.confidence_bps,
                        false,
                        score.recommendation.as_str(),
                        &penalty_json,
                        &patch_json,
                        &digest,
                    )
                    .await?;
                sidecar_candidates += 1;
            }

            derived_keys_total += derived_keys.len();
            scanned_works += 1;
            last_work_id = Some(work_id);
        }

        let (_, preserved_cancelled) = self
            .store
            .update_run_state_unless_cancelled(
                &run_id,
                "scanned",
                Some(None),
                None,
                &RunStatsDelta {
                    scanned_count: scanned_works as i64,
                    candidate_count: (sidecar_candidates + archive_sidecar_candidates) as i64,
                    ..Default::default()
                },
            )
            .await?;

        Ok(ScanReport {
            run_id,
            scanned_works,
            sidecar_candidates,
            archive_sidecar_candidates,
            derived_keys_total,
            skipped_tampered_sidecars,
            cancelled: preserved_cancelled || self.stop.is_cancelled(),
        })
    }
}

struct WorkAttachments {
    files: Vec<Item>,
    rel_paths: Vec<String>,
}

async fn collect_scoped_works(
    library: &Library,
    request: &ScanRequest,
    after_cursor: &mut String,
) -> Result<Vec<Item>> {
    let catalog = library.catalog();
    let provider_filter: BTreeSet<String> = request
        .source_providers
        .iter()
        .filter_map(|p| trove_core::library::catalog::identity::canonical_provider_slug(p).ok())
        .collect();

    if !request.work_ids.is_empty() {
        let mut out = Vec::new();
        for work_id in &request.work_ids {
            if !after_cursor.is_empty() && work_id.as_str() <= after_cursor.as_str() {
                continue;
            }
            let item = catalog.get(work_id.clone()).await.map_err(catalog_err)?;
            if !item.summary.alive || !item.summary.types.iter().any(|t| t == WORK_TYPE) {
                continue;
            }
            if !provider_filter.is_empty() && !matches_provider_filter(&item, &provider_filter) {
                continue;
            }
            out.push(item);
            if request.limit.is_some_and(|lim| out.len() >= lim) {
                break;
            }
        }
        return Ok(out);
    }

    let mut out = Vec::new();
    let mut after = after_cursor.clone();
    loop {
        let page = catalog
            .works(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                after,
                128,
            )
            .await
            .map_err(catalog_err)?;
        for entry in page.entries {
            if !entry.item.alive {
                continue;
            }
            let item = library.get(entry.item.id).await.map_err(catalog_err)?;
            if !provider_filter.is_empty() && !matches_provider_filter(&item, &provider_filter) {
                continue;
            }
            out.push(item);
            if request.limit.is_some_and(|lim| out.len() >= lim) {
                *after_cursor = page.through;
                return Ok(out);
            }
        }
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    Ok(out)
}

fn matches_provider_filter(work: &Item, filter: &BTreeSet<String>) -> bool {
    work.properties
        .get(facts::SOURCE_PROVIDER)
        .and_then(Value::as_str)
        .and_then(|raw| trove_core::library::catalog::identity::canonical_provider_slug(raw).ok())
        .is_some_and(|slug| filter.contains(&slug))
}

async fn inspect_work_attachments(library: &Library, work_id: &str) -> Result<WorkAttachments> {
    let mut artifact_ids = Vec::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.to_owned(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: ItemFilter {
                        types: vec![ARTIFACT_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after,
                128,
            )
            .await
            .map_err(catalog_err)?;
        for entry in page.entries {
            if entry.item.alive {
                artifact_ids.push(entry.item.id);
            }
        }
        if !page.has_more {
            break;
        }
        after = page.through;
    }

    let mut file_ids = BTreeSet::new();
    let mut rel_paths = BTreeSet::new();
    for artifact_id in &artifact_ids {
        let rep_page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: artifact_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: ItemFilter {
                        types: vec![FILE_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                String::new(),
                64,
            )
            .await
            .map_err(catalog_err)?;
        for entry in rep_page.entries {
            if entry.item.alive {
                file_ids.insert(entry.item.id);
            }
        }
        let loc_page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: artifact_id.clone(),
                        relation: LOCATED_AT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                32,
            )
            .await
            .map_err(catalog_err)?;
        for entry in loc_page.entries {
            if let Ok(loc) = library.get(entry.item.id).await
                && let Some(path) = loc
                    .properties
                    .get(facts::SOURCE_REL_PATH)
                    .and_then(Value::as_str)
            {
                rel_paths.insert(path.to_owned());
            }
        }
    }

    let mut files = Vec::with_capacity(file_ids.len());
    for file_id in file_ids {
        files.push(library.get(file_id).await.map_err(catalog_err)?);
    }
    Ok(WorkAttachments {
        files,
        rel_paths: rel_paths.into_iter().collect(),
    })
}

fn derive_keys_for_work(
    work: &Item,
    attached: &WorkAttachments,
    sidecars: &[(String, SidecarFormat, ParsedSidecarMetadata)],
    archive_sidecars: &[(String, SidecarFormat, ParsedSidecarMetadata)],
    out: &mut Vec<DerivedLookupKey>,
) {
    let mut dedup = BTreeSet::new();
    let mut push_key_scoped = |provider: Option<String>,
                               required_account_scope: Option<String>,
                               origin: &str,
                               key: MetadataLookupKey| {
        if let Ok(canonical) = serde_json::to_string(&(&provider, &required_account_scope, &key))
            && dedup.insert(canonical)
        {
            out.push(DerivedLookupKey {
                target_provider: provider,
                required_account_scope,
                origin: origin.to_owned(),
                key,
            });
        }
    };

    // 1. Existing canonical external_id (for non-local works that want metadata refresh).
    //    Preserve any account scope suffix (`trove.provider:account_id`) so account-scoped
    //    works NEVER fall back to anonymous or cross-account lookups!
    let mut work_required_account_scope: Option<String> = None;
    if let Some(ext_raw) = work
        .properties
        .get(EXTERNAL_ID_PROPERTY)
        .and_then(Value::as_str)
        && let Ok((ns, val)) = serde_json::from_str::<(String, String)>(ext_raw)
        && !trove_core::library::catalog::identity::is_local_provider(&ns)
        && !trove_core::library::catalog::identity::is_browser_provider(&ns)
    {
        let base_provider = ns.split(':').next().unwrap_or(&ns).to_owned();
        let account_scope =
            trove_core::library::catalog::identity::resolve_namespace_account_scope(
                &base_provider,
                &ns,
            )
            .ok()
            .and_then(|(_, scope)| scope.as_str().map(str::to_owned));
        work_required_account_scope = account_scope.clone();
        push_key_scoped(
            Some(base_provider.clone()),
            account_scope,
            "work_external_id",
            MetadataLookupKey::CanonicalExternalId {
                provider: base_provider,
                key: val,
            },
        );
    }

    let mut push_key = |provider: Option<String>, origin: &str, key: MetadataLookupKey| {
        push_key_scoped(provider, work_required_account_scope.clone(), origin, key);
    };

    // 2. Structured clues from `trove:ext.clues` (map of `"<provider>:<clue_kind>" -> value`
    //    or array of `{ "provider", "key_kind", "value" }`).
    if let Some(ext) = work
        .properties
        .get(facts::EXT_PROPERTY)
        .and_then(Value::as_object)
    {
        if let Some(clues) = ext.get("clues") {
            extract_keys_from_clues(clues, &mut push_key);
        }
        if let Some(obs) = ext.get("local_observation").and_then(Value::as_object)
            && let Some(urls) = obs.get("source_urls").and_then(Value::as_array)
        {
            for url_val in urls {
                if let Some(url) = url_val.as_str()
                    && facts::validate_public_url(url, "clue url").is_ok()
                {
                    push_key(
                        None,
                        "local_observation",
                        MetadataLookupKey::Url {
                            url: url.to_owned(),
                        },
                    );
                }
            }
        }
    }

    // 3. Work `trove:source_url`.
    if let Some(url) = work
        .properties
        .get(facts::SOURCE_URL)
        .and_then(Value::as_str)
        && facts::validate_public_url(url, "work source url").is_ok()
    {
        push_key(
            None,
            "work_source_url",
            MetadataLookupKey::Url {
                url: url.to_owned(),
            },
        );
    }

    // 4. URLs and release codes from parsed sidecars & archive sidecars.
    for (origin, _, parsed) in sidecars.iter().chain(archive_sidecars.iter()) {
        if let Some(url) = parsed.source_url.as_deref()
            && facts::validate_public_url(url, "sidecar url").is_ok()
        {
            push_key(
                None,
                origin,
                MetadataLookupKey::Url {
                    url: url.to_owned(),
                },
            );
        }
        if let Some(code) = parsed.ext.get("release_code").and_then(Value::as_str)
            && !code.trim().is_empty()
        {
            push_key(
                None,
                origin,
                MetadataLookupKey::ReleaseCode {
                    code: code.trim().to_owned(),
                    hints: Some(LookupHints {
                        creator_name: parsed.authors.first().map(|a| a.name.clone()),
                        published_year: parsed
                            .published_ms
                            .and_then(year_from_epoch_ms)
                            .and_then(|y| u16::try_from(y).ok()),
                        ..Default::default()
                    }),
                },
            );
        }
    }

    // 5. Content hashes from attached primary files (blake3) + optional sha256 clues.
    for file in &attached.files {
        if let Some(f) = &file.summary.file
            && detect_sidecar_format(&file.summary.title).is_none()
            && !f.hash.is_empty()
        {
            push_key(
                None,
                "file_blake3",
                MetadataLookupKey::ContentHash {
                    algorithm: "blake3".into(),
                    digest: f.hash.clone(),
                },
            );
        }
    }

    // 6. Title hints (fallback fuzzy search key) — NEVER send private local directory
    //    paths; only emit sanitized public basename validated via `validate_public_text`!
    let title = work.summary.title.trim();
    if !title.is_empty() && facts::validate_public_text(title, "title hint").is_ok() {
        let safe_basename = attached
            .rel_paths
            .iter()
            .find_map(|rel| sanitized_public_basename(rel));
        push_key(
            None,
            "work_title",
            MetadataLookupKey::TitleHints {
                hints: TitleHints {
                    title: title.to_owned(),
                    aliases: Vec::new(),
                    authors: Vec::new(),
                    published_year: work
                        .properties
                        .get(facts::TimeField::Published.property())
                        .and_then(Value::as_i64)
                        .and_then(year_from_epoch_ms)
                        .and_then(|y| u16::try_from(y).ok()),
                    published_day: None,
                    duration_ms: work
                        .properties
                        .get(facts::DURATION_MS)
                        .and_then(Value::as_u64),
                    filename: safe_basename,
                    language: None,
                },
            },
        );
    }
}

/// Extract ONLY the sanitized basename from a relative path, omitting all parent
/// directory segments and validating through `facts::validate_public_text`.
fn sanitized_public_basename(raw_path: &str) -> Option<String> {
    let leaf = raw_path
        .rsplit(['/', '\\'])
        .find(|seg| !seg.trim().is_empty())?
        .trim();
    if leaf.is_empty() || leaf == "." || leaf == ".." || leaf.len() > 255 {
        return None;
    }
    facts::validate_public_text(leaf, "hint filename").ok()?;
    Some(leaf.to_owned())
}

fn extract_keys_from_clues<F>(clues: &Value, push: &mut F)
where
    F: FnMut(Option<String>, &str, MetadataLookupKey),
{
    match clues {
        Value::Object(map) => {
            for (k, v) in map {
                let Some(val_str) = v.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
                    continue;
                };
                if let Some((provider, kind)) = k.split_once(':') {
                    let provider = provider.trim();
                    let kind = kind.trim();
                    if provider.is_empty() || kind.is_empty() {
                        continue;
                    }
                    match kind {
                        "url" | "source_url" => {
                            if facts::validate_public_url(val_str, "clue url").is_ok() {
                                push(
                                    Some(provider.to_owned()),
                                    "ext.clues",
                                    MetadataLookupKey::Url {
                                        url: val_str.to_owned(),
                                    },
                                );
                            }
                        }
                        "sha256" | "blake3" | "md5" => {
                            push(
                                Some(provider.to_owned()),
                                "ext.clues",
                                MetadataLookupKey::ContentHash {
                                    algorithm: kind.to_ascii_lowercase(),
                                    digest: val_str.to_owned(),
                                },
                            );
                        }
                        "code" | "release_code" => {
                            push(
                                Some(provider.to_owned()),
                                "ext.clues",
                                MetadataLookupKey::ReleaseCode {
                                    code: val_str.to_owned(),
                                    hints: None,
                                },
                            );
                        }
                        _ => {
                            push(
                                Some(provider.to_owned()),
                                "ext.clues",
                                MetadataLookupKey::CanonicalExternalId {
                                    provider: provider.to_owned(),
                                    key: format!("{kind}:{val_str}"),
                                },
                            );
                        }
                    }
                }
            }
        }
        Value::Array(items) => {
            for entry in items {
                let Some(obj) = entry.as_object() else {
                    continue;
                };
                let provider = obj
                    .get("provider")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                let kind = obj.get("kind").and_then(Value::as_str).unwrap_or("").trim();
                let value = obj
                    .get("value")
                    .or_else(|| obj.get("id"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if value.is_empty() {
                    continue;
                }
                match kind {
                    "canonical_external_id" => {
                        if let Some(p) = provider.clone() {
                            push(
                                Some(p.clone()),
                                "ext.clues.canonical",
                                MetadataLookupKey::CanonicalExternalId {
                                    provider: p,
                                    key: value.to_owned(),
                                },
                            );
                        }
                    }
                    "url" | "source_url" => {
                        if facts::validate_public_url(value, "clue url").is_ok() {
                            push(
                                provider,
                                "ext.clues",
                                MetadataLookupKey::Url {
                                    url: value.to_owned(),
                                },
                            );
                        }
                    }
                    "content_hash" => {
                        let alg = obj
                            .get("algorithm")
                            .and_then(Value::as_str)
                            .unwrap_or("sha256")
                            .to_ascii_lowercase();
                        // Leave `target_provider` unset for content-hash clues so multi-upstream
                        // hash-archive lookup providers can match by digest regardless of origin label.
                        push(
                            None,
                            "ext.clues",
                            MetadataLookupKey::ContentHash {
                                algorithm: alg,
                                digest: value.to_owned(),
                            },
                        );
                    }
                    "sha256" | "blake3" | "md5" => {
                        push(
                            None,
                            "ext.clues",
                            MetadataLookupKey::ContentHash {
                                algorithm: kind.to_ascii_lowercase(),
                                digest: value.to_owned(),
                            },
                        );
                    }
                    "release_code" | "code" => {
                        push(
                            provider,
                            "ext.clues",
                            MetadataLookupKey::ReleaseCode {
                                code: value.to_owned(),
                                hints: None,
                            },
                        );
                    }
                    other if !other.is_empty() => {
                        if let Some(p) = provider.clone() {
                            push(
                                Some(p.clone()),
                                "ext.clues",
                                MetadataLookupKey::CanonicalExternalId {
                                    provider: p,
                                    key: format!("{other}:{value}"),
                                },
                            );
                        }
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
}

fn patch_from_sidecar(parsed: &ParsedSidecarMetadata) -> EnrichmentCandidatePatch {
    EnrichmentCandidatePatch {
        provider_id: None,
        canonical_work_external_id: None,
        account_scope: None,
        title: parsed.title.clone(),
        aliases: parsed.aliases.clone(),
        summary: parsed.summary.clone(),
        body_text: parsed.body_text.clone(),
        body_format: parsed.body_format.clone(),
        published_ms: parsed.published_ms,
        published_at: parsed.published_at.clone(),
        source_url: parsed.source_url.clone(),
        content_rating: None,
        is_ai_generated: None,
        authors: parsed
            .authors
            .iter()
            .map(|a| EnrichmentAuthor {
                external_id: a.external_id.clone(),
                display_name: a.name.clone(),
                role: a.role.clone(),
                aliases: a.aliases.clone(),
                source_url: a.source_url.clone(),
            })
            .collect(),
        tags: parsed
            .tags
            .iter()
            .map(|t| EnrichmentTag {
                namespace: t.namespace.clone(),
                key: t.name.clone(),
                display_name: Some(t.name.clone()),
                aliases: Vec::new(),
            })
            .collect(),
        ext: parsed.ext.clone(),
        field_confidence_bps: BTreeMap::new(),
    }
}

fn patch_from_local_observation(work: &Item) -> Option<EnrichmentCandidatePatch> {
    let obs = work
        .properties
        .get(facts::EXT_PROPERTY)?
        .as_object()?
        .get("local_observation")?
        .as_object()?;
    let title = obs.get("title").and_then(Value::as_str).map(str::to_owned);
    let summary = obs
        .get("description")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let source_url = obs
        .get("source_urls")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_str)
        .filter(|u| facts::validate_public_url(u, "obs url").is_ok())
        .map(str::to_owned);
    let authors: Vec<EnrichmentAuthor> = obs
        .get("authors")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(|name| EnrichmentAuthor {
                    external_id: None,
                    display_name: name.to_owned(),
                    role: "author".into(),
                    aliases: Vec::new(),
                    source_url: None,
                })
                .collect()
        })
        .unwrap_or_default();
    let patch = EnrichmentCandidatePatch {
        title,
        summary,
        source_url,
        authors,
        ..Default::default()
    };
    (!patch.is_empty()).then_some(patch)
}

fn compute_target_fingerprint(
    work: &Item,
    attached: &WorkAttachments,
    derived_keys: &[DerivedLookupKey],
) -> Result<String> {
    let hashes: Vec<&str> = attached
        .files
        .iter()
        .filter_map(|f| f.summary.file.as_ref().map(|file| file.hash.as_str()))
        .collect();
    let payload = serde_json::to_vec(&(
        &work.summary.id,
        &work.summary.title,
        &work.properties,
        &hashes,
        derived_keys,
    ))
    .map_err(|_| Error::Schema)?;
    Ok(blake3::hash(&payload).to_hex().to_string())
}

fn detect_sidecar_format(name: &str) -> Option<SidecarFormat> {
    let leaf = name.rsplit('/').next().unwrap_or(name);
    if leaf.eq_ignore_ascii_case("ComicInfo.xml") {
        return Some(SidecarFormat::ComicInfo);
    }
    if leaf.eq_ignore_ascii_case("info.txt") {
        return Some(SidecarFormat::GalleryInfoTxt);
    }
    let lower = leaf.to_ascii_lowercase();
    if lower.ends_with(".nfo") {
        return Some(SidecarFormat::Nfo);
    }
    if lower.ends_with(".info.json") || lower == "info.json" {
        return Some(SidecarFormat::DownloaderInfoJson);
    }
    if lower.ends_with(".meta.json") || lower.ends_with(".sidecar.json") {
        return Some(SidecarFormat::GenericJson);
    }
    None
}

fn sidecar_format_tag(fmt: SidecarFormat) -> &'static str {
    match fmt {
        SidecarFormat::Nfo => "nfo",
        SidecarFormat::ComicInfo => "comic_info",
        SidecarFormat::GalleryInfoTxt => "gallery_info_txt",
        SidecarFormat::DownloaderInfoJson => "info_json",
        SidecarFormat::GenericJson => "json_sidecar",
        SidecarFormat::MacOsXattr => "xattr",
    }
}

fn sidecar_max_bytes(fmt: SidecarFormat) -> usize {
    match fmt {
        SidecarFormat::Nfo => MAX_NFO_BYTES,
        SidecarFormat::ComicInfo => MAX_COMIC_INFO_BYTES,
        SidecarFormat::GalleryInfoTxt => MAX_GALLERY_TXT_BYTES,
        SidecarFormat::DownloaderInfoJson => MAX_INFO_JSON_BYTES,
        SidecarFormat::GenericJson => MAX_GENERIC_JSON_BYTES,
        SidecarFormat::MacOsXattr => 64 * 1024,
    }
}

fn is_zip_archive(name: &str, media_type: &str) -> bool {
    if matches!(
        media_type,
        "application/zip" | "application/vnd.comicbook+zip" | "application/x-cbz"
    ) {
        return true;
    }
    let lower = name.to_ascii_lowercase();
    lower.ends_with(".zip") || lower.ends_with(".cbz")
}

async fn read_cas_bounded(cas: &FileStore, hash: &str, max_bytes: usize) -> Result<Vec<u8>> {
    let cas = cas.clone();
    let hash = hash.to_owned();
    tokio::task::spawn_blocking(move || {
        let mut reader = cas.open_reader(&hash).map_err(|_| Error::NotFound)?;
        let size = reader.manifest().size;
        if size > max_bytes as u64 {
            return Err(Error::Invalid("sidecar CAS blob exceeds format byte cap"));
        }
        let mut out = Vec::with_capacity(size as usize);
        let mut offset = 0u64;
        while offset < size {
            let chunk = reader
                .read_at(offset, size)
                .map_err(|_| Error::Evidence("CAS chunk verification failed"))?;
            if chunk.is_empty() {
                break;
            }
            out.extend_from_slice(&chunk);
            offset += chunk.len() as u64;
        }
        Ok(out)
    })
    .await
    .map_err(|err| Error::Worker(std::sync::Arc::new(err)))?
}

const ARCHIVE_CACHE_BLOCK_BYTES: u64 = 256 * 1024;
const MAX_CACHED_ARCHIVE_BLOCKS: usize = 8;
const MAX_ZIP_ENTRY_COMPRESSED_BYTES: u64 = 8 * 1024 * 1024;

/// Bounded per-archive CAS chunk cache preventing repeated full-chunk re-hashing
/// across adjacent small reads during ZIP central directory & sidecar entry scans.
struct CachedArchiveReader {
    reader: FileReader,
    total_size: u64,
    blocks: Vec<(u64, Vec<u8>)>,
}

impl CachedArchiveReader {
    fn new(reader: FileReader) -> Self {
        let total_size = reader.manifest().size;
        Self {
            reader,
            total_size,
            blocks: Vec::with_capacity(MAX_CACHED_ARCHIVE_BLOCKS),
        }
    }

    fn read_exact(&mut self, mut offset: u64, count: usize) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(count);
        let end = offset
            .checked_add(count as u64)
            .ok_or(Error::Invalid("archive range overflow"))?;
        if end > self.total_size {
            return Err(Error::Evidence("unexpected EOF reading CAS archive"));
        }
        while offset < end {
            let block_idx = offset / ARCHIVE_CACHE_BLOCK_BYTES;
            let block_start = block_idx * ARCHIVE_CACHE_BLOCK_BYTES;
            let block_pos =
                if let Some(pos) = self.blocks.iter().position(|(idx, _)| *idx == block_idx) {
                    pos
                } else {
                    let block_end = (block_start + ARCHIVE_CACHE_BLOCK_BYTES).min(self.total_size);
                    let mut buf = Vec::with_capacity((block_end - block_start) as usize);
                    let mut cursor = block_start;
                    while cursor < block_end {
                        let chunk = self
                            .reader
                            .read_at(cursor, block_end)
                            .map_err(|_| Error::Evidence("CAS archive read failed"))?;
                        if chunk.is_empty() {
                            return Err(Error::Evidence("unexpected EOF reading CAS archive"));
                        }
                        buf.extend_from_slice(&chunk);
                        cursor += chunk.len() as u64;
                    }
                    if self.blocks.len() >= MAX_CACHED_ARCHIVE_BLOCKS {
                        self.blocks.remove(0);
                    }
                    self.blocks.push((block_idx, buf));
                    self.blocks.len() - 1
                };
            let block = &self.blocks[block_pos].1;
            let in_block = (offset - block_start) as usize;
            let avail = block.len().saturating_sub(in_block);
            if avail == 0 {
                return Err(Error::Evidence("unexpected EOF reading CAS archive"));
            }
            let take = avail.min((end - offset) as usize);
            out.extend_from_slice(&block[in_block..in_block + take]);
            offset += take as u64;
        }
        Ok(out)
    }
}

fn max_compressed_bytes_for_sidecar(fmt: SidecarFormat) -> u64 {
    (sidecar_max_bytes(fmt) as u64)
        .saturating_mul(4)
        .min(MAX_ZIP_ENTRY_COMPRESSED_BYTES)
}

/// Zero-extraction bounded reader for embedded `ComicInfo.xml`, `info.txt`, or `info.json`
/// inside a ZIP/CBZ archive stored in CAS.
async fn read_embedded_zip_sidecar(
    cas: &FileStore,
    hash: &str,
) -> Result<Option<(SidecarFormat, Vec<u8>)>> {
    let cas = cas.clone();
    let hash = hash.to_owned();
    tokio::task::spawn_blocking(move || {
        let reader = cas.open_reader(&hash).map_err(|_| Error::NotFound)?;
        let mut cached = CachedArchiveReader::new(reader);
        let total_size = cached.total_size;
        let archive = parse_zip_directory(&mut cached, total_size)?;

        let mut selected: Option<(SidecarFormat, Entry)> = None;
        for (idx, entry) in archive.entries().enumerate() {
            if idx >= MAX_ARCHIVE_ENTRIES {
                break;
            }
            if !entry.kind().is_file() {
                continue;
            }
            if entry.flags & 1 != 0 || !matches!(entry.method, Method::Store | Method::Deflate) {
                continue;
            }
            let leaf = entry.name.rsplit('/').next().unwrap_or(&entry.name);
            let fmt = if leaf.eq_ignore_ascii_case("ComicInfo.xml") {
                Some(SidecarFormat::ComicInfo)
            } else if leaf.eq_ignore_ascii_case("info.txt") {
                Some(SidecarFormat::GalleryInfoTxt)
            } else if leaf.eq_ignore_ascii_case("info.json") {
                Some(SidecarFormat::DownloaderInfoJson)
            } else {
                None
            };
            if let Some(fmt) = fmt {
                let max_uncompressed = sidecar_max_bytes(fmt) as u64;
                let max_compressed = max_compressed_bytes_for_sidecar(fmt);
                if entry.uncompressed_size <= max_uncompressed
                    && entry.compressed_size <= max_compressed
                {
                    selected = Some((fmt, entry.clone()));
                    // Prefer ComicInfo.xml over info.txt/info.json when multiple exist.
                    if fmt == SidecarFormat::ComicInfo {
                        break;
                    }
                }
            }
        }
        let Some((fmt, entry)) = selected else {
            return Ok(None);
        };
        let bytes = read_zip_entry(&mut cached, total_size, fmt, entry)?;
        Ok(Some((fmt, bytes)))
    })
    .await
    .map_err(|err| Error::Worker(std::sync::Arc::new(err)))?
}

fn parse_zip_directory(reader: &mut CachedArchiveReader, total_size: u64) -> Result<Archive> {
    let mut fsm = ArchiveFsm::new(total_size);
    let mut read_bytes = 0u64;
    for _ in 0..1024 {
        if let Some(offset) = fsm.wants_read() {
            let available = total_size
                .checked_sub(offset)
                .ok_or(Error::Evidence("zip directory offset out of bounds"))?;
            let count = fsm
                .space()
                .len()
                .min(ARCHIVE_IO_SLICE)
                .min(available.min(usize::MAX as u64) as usize);
            if count == 0 {
                return Err(Error::Evidence("truncated zip directory"));
            }
            read_bytes += count as u64;
            if read_bytes > MAX_ARCHIVE_INDEX_BYTES {
                return Err(Error::Evidence("zip directory exceeded byte limit"));
            }
            let bytes = reader.read_exact(offset, count)?;
            fsm.space()[..count].copy_from_slice(&bytes);
            fsm.fill(count);
        }
        let step = tracing::dispatcher::with_default(&tracing::Dispatch::none(), || fsm.process())
            .map_err(|_| Error::Evidence("invalid zip archive directory"))?;
        match step {
            FsmResult::Continue(next) => fsm = next,
            FsmResult::Done(archive) => return Ok(archive),
        }
    }
    Err(Error::Evidence("zip directory parsing exceeded step limit"))
}

fn read_zip_entry(
    reader: &mut CachedArchiveReader,
    total_size: u64,
    fmt: SidecarFormat,
    entry: Entry,
) -> Result<Vec<u8>> {
    let max_uncompressed = sidecar_max_bytes(fmt) as u64;
    let max_compressed = max_compressed_bytes_for_sidecar(fmt);
    if entry.uncompressed_size > max_uncompressed || entry.compressed_size > max_compressed {
        return Err(Error::Evidence(
            "zip sidecar entry exceeded compressed/uncompressed cap",
        ));
    }
    let expected = entry.uncompressed_size as usize;
    // Enforce hard compressed input cap (<= 4 * max_uncompressed, max 8 MiB) to
    // bound decompression work against crafted deflate streams.
    let read_limit = entry
        .compressed_size
        .saturating_add(4 * 1024)
        .min(max_compressed);
    let mut offset = entry.header_offset;
    let mut fsm = EntryFsm::new(Some(entry), None);
    let mut output = vec![0u8; expected + 1];
    let mut filled = 0usize;
    let mut input_bytes = 0u64;
    let mut idle_steps = 0u8;

    for _ in 0..8192 {
        let mut supplied = 0usize;
        if fsm.wants_read() {
            let available = total_size
                .checked_sub(offset)
                .ok_or(Error::Evidence("zip entry offset out of bounds"))?;
            let count = fsm
                .space()
                .len()
                .min(ARCHIVE_IO_SLICE)
                .min(available.min(usize::MAX as u64) as usize)
                .min((read_limit.saturating_sub(input_bytes)) as usize);
            if count > 0 {
                let bytes = reader.read_exact(offset, count)?;
                fsm.space()[..count].copy_from_slice(&bytes);
                fsm.fill(count);
                offset += count as u64;
                input_bytes += count as u64;
                supplied = count;
            }
        }
        let end = (filled + ARCHIVE_IO_SLICE).min(output.len());
        let step = tracing::dispatcher::with_default(&tracing::Dispatch::none(), || {
            fsm.process(&mut output[filled..end])
        })
        .map_err(|_| Error::Evidence("invalid zip entry stream"))?;
        match step {
            FsmResult::Continue((next, outcome)) => {
                filled += outcome.bytes_written;
                if filled > expected {
                    return Err(Error::Evidence(
                        "zip entry decompressed beyond declared size",
                    ));
                }
                if supplied == 0 && outcome.bytes_written == 0 && outcome.bytes_read == 0 {
                    idle_steps += 1;
                    if idle_steps > 8 {
                        return Err(Error::Evidence("stalled reading zip entry"));
                    }
                } else {
                    idle_steps = 0;
                }
                fsm = next;
            }
            FsmResult::Done(_) => {
                output.truncate(filled);
                if filled != expected {
                    return Err(Error::Evidence("zip entry length mismatch"));
                }
                return Ok(output);
            }
        }
    }
    Err(Error::Evidence("zip entry decoding exceeded step limit"))
}

pub(crate) fn year_from_epoch_ms(ms: i64) -> Option<i32> {
    // Civil date calculation from UTC days since 1970-01-01 (Howard Hinnant's algorithm).
    let secs = ms.div_euclid(1_000);
    let days = secs.div_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    i32::try_from(year).ok()
}

#[cfg(test)]
mod clue_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn extract_keys_from_clues_array_supports_id_sha256_and_generic_kinds() {
        let clues = json!([
            {"id": "d3cd42f9f44a798f7af5c6957b05b16e839277985efe19be7df571000572d84d", "kind": "sha256", "provider": "archive-a"},
            {"id": "1959565949990060259", "kind": "status_id", "provider": "site-a"},
            {"id": "ABC-123", "kind": "code", "provider": "catalog-a"},
            {"value": "https://media.example.test/work/42", "kind": "url", "provider": "site-b"},
            {"value": "site-a:post:42", "kind": "canonical_external_id", "provider": "site-a"}
        ]);
        let mut out = Vec::new();
        extract_keys_from_clues(&clues, &mut |prov, origin, key| {
            out.push((prov, origin.to_owned(), key));
        });
        assert_eq!(out.len(), 5);
        assert_eq!(
            out[0],
            (
                None,
                "ext.clues".to_owned(),
                MetadataLookupKey::ContentHash {
                    algorithm: "sha256".to_owned(),
                    digest: "d3cd42f9f44a798f7af5c6957b05b16e839277985efe19be7df571000572d84d"
                        .to_owned(),
                }
            )
        );
        assert_eq!(
            out[1],
            (
                Some("site-a".to_owned()),
                "ext.clues".to_owned(),
                MetadataLookupKey::CanonicalExternalId {
                    provider: "site-a".to_owned(),
                    key: "status_id:1959565949990060259".to_owned(),
                }
            )
        );
        assert_eq!(
            out[2],
            (
                Some("catalog-a".to_owned()),
                "ext.clues".to_owned(),
                MetadataLookupKey::ReleaseCode {
                    code: "ABC-123".to_owned(),
                    hints: None,
                }
            )
        );
        assert_eq!(
            out[3],
            (
                Some("site-b".to_owned()),
                "ext.clues".to_owned(),
                MetadataLookupKey::Url {
                    url: "https://media.example.test/work/42".to_owned(),
                }
            )
        );
        assert_eq!(
            out[4],
            (
                Some("site-a".to_owned()),
                "ext.clues.canonical".to_owned(),
                MetadataLookupKey::CanonicalExternalId {
                    provider: "site-a".to_owned(),
                    key: "site-a:post:42".to_owned(),
                }
            )
        );
    }
}
