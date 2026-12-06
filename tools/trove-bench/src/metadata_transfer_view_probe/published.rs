//! Source-derived expectations for the frozen published Work list.
//! The caller owns the live reader and shuts down its Owner after the probes.
use crate::{Failure, Result, journal, probe::canonical_digest as digest, source};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    ItemContentKind,
    catalog::{
        facts::{FactOrigin, TimeField, TimeInput, TimeValue},
        normalize::normalize_time,
    },
    views::{read::ViewRead, saved::published_works, *},
};
use unicode_normalization::is_nfc;

const PAGE: u32 = 64;
const EXPECTED_WINDOW: usize = 2 * PAGE as usize;
const NAME_BUCKET_LIMIT: usize = 128;
const NAME_BASE_BYTES: usize = 248;

#[derive(Serialize)]
struct Work {
    id: String,
    title: String,
    base: String,
    published: TimeValue,
    content_created: TimeValue,
    published_ms: Option<i64>,
    field_used: Option<&'static str>,
    date_family: Option<DateFamily>,
}

pub struct Oracle {
    // Only two requested pages need full facts. Their name buckets include
    // matching Resources from the entire source, including outside this window.
    first: Vec<Work>,
    name_buckets: BTreeMap<String, Vec<String>>,
    total: u64,
    scanned: u64,
    unmapped: u64,
}

fn canonical_id(id: &str) -> bool {
    uuid::Uuid::parse_str(id).is_ok_and(|value| value.to_string() == id)
}

fn split_extension(value: &str) -> (&str, &str) {
    match value.rsplit_once('.') {
        Some((stem, extension)) if !stem.is_empty() && !extension.is_empty() => {
            (stem, &value[stem.len()..])
        }
        _ => (value, ""),
    }
}

fn numbered_name(base: &str, index: usize) -> Result<String> {
    if index >= NAME_BUCKET_LIMIT {
        return Err(Failure("published_name_bucket_capacity"));
    }
    if index == 0 {
        return Ok(base.to_owned());
    }
    let (stem, extension) = split_extension(base);
    Ok(format!("{stem} ({}){extension}", index + 1))
}

fn time(row: &source::Row, field: TimeField, column: &str) -> TimeValue {
    normalize_time(
        field,
        row.text(column).map(|value| TimeInput::Text(value.into())),
        FactOrigin {
            source_key: row.key.clone(),
            field: column.into(),
        },
        None,
    )
    .value
}

fn family(value: &TimeValue) -> Option<DateFamily> {
    match value {
        TimeValue::Instant { .. } => Some(DateFamily::Instant),
        TimeValue::CivilDate { .. } => Some(DateFamily::Civil),
        TimeValue::LocalDateTime { .. } | TimeValue::Unknown { .. } => None,
    }
}

/// Read the frozen original source before executing any destination view query.
/// Receipts translate source identities only; destination DTOs never seed facts.
pub async fn load(source: &source::Source, journal: &journal::Journal) -> Result<Oracle> {
    let evidence = source.evidence()?;
    let table = source::TABLES
        .iter()
        .find(|table| table.name == "resources")
        .copied()
        .ok_or(Failure("published_source_table"))?;
    let mut oracle = Oracle {
        first: Vec::new(),
        name_buckets: BTreeMap::new(),
        total: 0,
        scanned: 0,
        unmapped: 0,
    };
    let mut identities = BTreeSet::new();
    let mut after = None;
    loop {
        let rows = source.page_after(table, after.as_deref(), 128).await?;
        let Some(last) = rows.last() else {
            break;
        };
        if after.as_ref() == Some(&last.key) {
            return Err(Failure("published_source_cursor"));
        }
        after = Some(last.key.clone());
        oracle.scanned += rows.len() as u64;
        let keys = rows
            .iter()
            .map(|row| journal::Key::new("entity", "resources", &row.key))
            .collect::<Vec<_>>();
        let saved = journal.get_many(&keys).await?;
        for (row, key) in rows.iter().zip(&keys) {
            let Some(receipt) = saved.get(key) else {
                // A limited import can omit a real source Resource.
                oracle.unmapped += 1;
                continue;
            };
            if !canonical_id(&receipt.id)
                || receipt.fingerprint != row.fingerprint
                || receipt.source.is_some()
                || receipt.target.is_some()
                || receipt.relation.is_some()
                || !identities.insert(receipt.id.clone())
            {
                return Err(Failure("published_entity_receipt"));
            }
            let raw_title = row.text("title").unwrap_or("");
            let title = raw_title
                [..raw_title.floor_char_boundary(weft_core::items::MAX_ITEM_TITLE_BYTES)]
                .to_owned();
            // Only escaping/truncation is shared. Sibling allocation below is
            // independent of the reader, page order and retained fact window.
            let base =
                names::directory_component(if title.is_empty() { "untitled" } else { &title })
                    .map_err(|_| Failure("published_expected_name"))?;
            oracle
                .name_buckets
                .entry(base.clone())
                .or_default()
                .push(receipt.id.clone());
            let published = time(row, TimeField::Published, "published_at");
            let content_created = time(row, TimeField::ContentCreated, "remote_created_at");
            let published_ms = match &published {
                TimeValue::Instant { utc_ms } => Some(*utc_ms),
                _ => None,
            };
            let selected = family(&published)
                .map(|family| ("published", family))
                .or_else(|| family(&content_created).map(|family| ("content_created", family)));
            oracle.first.push(Work {
                id: receipt.id.clone(),
                title,
                base,
                published,
                content_created,
                published_ms,
                field_used: selected.map(|(field, _)| field),
                date_family: selected.map(|(_, family)| family),
            });
            oracle.total += 1;
        }
        // Option's reverse order puts Some(instants) before None, without negation.
        // Civil/fallback display dates never replace the Published ordering key.
        oracle.first.sort_by(|left, right| {
            right
                .published_ms
                .cmp(&left.published_ms)
                .then_with(|| left.title.as_bytes().cmp(right.title.as_bytes()))
                .then_with(|| left.id.as_bytes().cmp(right.id.as_bytes()))
        });
        oracle.first.truncate(EXPECTED_WINDOW);
    }
    if source.evidence()? != evidence {
        return Err(Failure("published_source_changed"));
    }
    if oracle.unmapped != 0 {
        return Err(Failure("published_full_import_missing_mapping"));
    }
    // Drop unrelated labels only after the full scan. A later Resource may
    // collide with a retained title through escaping or truncation as well.
    oracle
        .name_buckets
        .retain(|base, _| oracle.first.iter().any(|work| &work.base == base));
    if oracle
        .name_buckets
        .values()
        .any(|bucket| bucket.len() > NAME_BUCKET_LIMIT)
    {
        return Err(Failure("published_name_bucket_capacity"));
    }
    Ok(oracle)
}

fn expected_directory(plan: &ViewPlan, id: &str) -> Result<DirectoryKey> {
    let Operation::Members {
        open: MemberOpen::Directory { next },
        ..
    } = &plan.definition.tree.operation
    else {
        return Err(Failure("published_root_operation"));
    };
    Ok(DirectoryKey {
        library: plan.root.library.clone(),
        view: plan.root.view.clone(),
        node: next.id.clone(),
        groups: vec![GroupBinding {
            node: plan.root.node.clone(),
            value: GroupValue::Item { id: id.to_owned() },
        }],
    })
}

fn time_value_mtime_ns(value: &TimeValue) -> Option<i64> {
    match value {
        TimeValue::Instant { utc_ms } => utc_ms.checked_mul(1_000_000),
        TimeValue::CivilDate { year, month, day } => {
            date_layout::calendar_mtime_ns(DateGroupKey::Day {
                year: i16::try_from(*year).ok()?,
                month: u8::try_from(*month).ok()?,
                day: u8::try_from(*day).ok()?,
            })
        }
        TimeValue::LocalDateTime { .. } | TimeValue::Unknown { .. } => None,
    }
}

fn expected_entry(plan: &ViewPlan, work: &Work, oracle: &Oracle) -> Result<ViewEntry> {
    let key = expected_directory(plan, &work.id)?;
    let identity = EntryIdentity::Directory { key: key.clone() };
    let serialized =
        serde_json::to_string(&identity).map_err(|_| Failure("published_expected_identity"))?;
    let bucket = oracle
        .name_buckets
        .get(&work.base)
        .ok_or(Failure("published_expected_name_bucket"))?;
    // The allocation order is the complete EntryIdentity JSON string, not the
    // Published/title page order or an identity extracted from a returned name.
    let identities = bucket
        .iter()
        .map(|id| {
            serde_json::to_string(&EntryIdentity::Directory {
                key: expected_directory(plan, id)?,
            })
            .map_err(|_| Failure("published_expected_identity"))
        })
        .collect::<Result<BTreeSet<_>>>()?;
    let index = identities
        .iter()
        .position(|candidate| candidate == &serialized)
        .ok_or(Failure("published_expected_name_identity"))?;
    let mtime_ns =
        time_value_mtime_ns(&work.published).or_else(|| time_value_mtime_ns(&work.content_created));
    Ok(ViewEntry {
        identity,
        name: numbered_name(&work.base, index)?,
        target: ViewTarget::Directory { key },
        field_used: work.field_used.map(str::to_owned),
        date_family: work.date_family,
        mtime_ns,
    })
}

fn request(plan: &ViewPlan, directory: DirectoryKey, after: String) -> ViewPageRequest {
    ViewPageRequest {
        view: plan.definition.identity.clone(),
        directory,
        generation: Some(plan.generation.clone()),
        after,
        limit: PAGE,
    }
}

fn page_summary(page: &ViewPage, request: &ViewPageRequest) -> Result<Value> {
    Ok(json!({
        "count": page.entries.len(),
        "has_more": page.has_more,
        "full_entries_sha256": digest(&page.entries)?,
        "request_sha256": digest(request)?,
        "semantic_request_sha256": crate::probe::semantic_request_digest(request)?,
        "page_sha256": digest(page)?,
        "through_sha256": digest(&page.through)?,
        "digest_scope": "complete_ordered_ViewEntry_DTOs_including_File_ItemSummary"
    }))
}

fn check_envelope(page: &ViewPage, request: &ViewPageRequest, plan: &ViewPlan) -> Result<()> {
    if page.directory != request.directory
        || page.generation != plan.generation
        || !page.read_only
        || page.entries.len() > PAGE as usize
        || (page.has_more
            && (page.entries.is_empty()
                || page.through.is_empty()
                || page.through == request.after))
        || (!page.has_more && !page.through.is_empty())
    {
        return Err(Failure("published_page_envelope"));
    }
    Ok(())
}

fn check_root(
    page: &ViewPage,
    plan: &ViewPlan,
    oracle: &Oracle,
    offset: usize,
    summary: &mut Value,
) -> Result<()> {
    let end = offset + page.entries.len();
    let expected = oracle
        .first
        .get(offset..end)
        .ok_or(Failure("published_root_count"))?
        .iter()
        .map(|work| expected_entry(plan, work, oracle))
        .collect::<Result<Vec<_>>>()?;
    summary["expected_entries_sha256"] = json!(digest(&expected)?);
    if (page.entries.is_empty() && (offset as u64) < oracle.total)
        || page.has_more != ((end as u64) < oracle.total)
        || page.entries != expected
    {
        return Err(Failure("published_root_oracle"));
    }
    summary["source_oracle"] = json!("passed_for_all_ViewEntry_fields");
    Ok(())
}

fn check_file_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 255 || name.contains(['/', '\0', '~']) || !is_nfc(name) {
        return Err(Failure("published_expand_name_component"));
    }
    let (base, index) = if let Some((stem, suffix)) = name.rsplit_once(" (") {
        let (ordinal, extension) = suffix
            .split_once(')')
            .ok_or(Failure("published_expand_name_ordinal"))?;
        let number = ordinal
            .parse::<usize>()
            .map_err(|_| Failure("published_expand_name_ordinal"))?;
        if !(2..=NAME_BUCKET_LIMIT).contains(&number)
            || number.to_string() != ordinal
            || (!extension.is_empty() && !extension.starts_with('.'))
        {
            return Err(Failure("published_expand_name_ordinal"));
        }
        (format!("{stem}{extension}"), number - 1)
    } else {
        (name.to_owned(), 0)
    };
    if base.is_empty()
        || base.len() > NAME_BASE_BYTES
        || base.contains(['(', ')'])
        || base.starts_with(".weft-publish-")
        || numbered_name(&base, index)? != name
    {
        return Err(Failure("published_expand_name_component"));
    }
    let mut decoded = Vec::new();
    if base != "%_" {
        let mut bytes = base.bytes();
        while let Some(byte) = bytes.next() {
            if byte == b'%' {
                let mut value = 0;
                for _ in 0..2 {
                    let digit = match bytes.next() {
                        Some(digit @ b'0'..=b'9') => digit - b'0',
                        Some(digit @ b'A'..=b'F') => digit - b'A' + 10,
                        _ => return Err(Failure("published_expand_name_escape")),
                    };
                    value = value * 16 + digit;
                }
                decoded.push(value);
            } else {
                decoded.push(byte);
            }
        }
    }
    let decoded =
        String::from_utf8(decoded).map_err(|_| Failure("published_expand_name_escape"))?;
    // An ellipsis can hide the non-NFC tail that required escaped Unicode.
    // Check its component/escape shape without inventing the missing raw name.
    if !base.contains('…')
        && names::file_component(&decoded)
            .map_err(|_| Failure("published_expand_name_component"))?
            != base
    {
        return Err(Failure("published_expand_name_component"));
    }
    Ok(())
}

fn check_files(page: &ViewPage, work: &Work, seen: &mut BTreeSet<String>) -> Result<()> {
    for entry in &page.entries {
        let EntryIdentity::Representation {
            work: actual_work,
            artifact,
            binding,
            file,
            ..
        } = &entry.identity
        else {
            return Err(Failure("published_expand_identity"));
        };
        let ViewTarget::File { item } = &entry.target else {
            return Err(Failure("published_expand_target"));
        };
        check_file_name(&entry.name)?;
        // ExpandWork admits the dated Work scope without enabling assertion-pair
        // dates. Its representation rows must keep both pair date fields absent.
        // Public labels no longer carry provenance IDs. Keep the typed pair and
        // complete representation IDs canonical; only Work is source-verified.
        if actual_work != &work.id
            || [actual_work, artifact, binding, file]
                .into_iter()
                .any(|id| !canonical_id(id))
            || item.id != *file
            || !item.alive
            || item.kind != ItemContentKind::File
            || item.file.is_none()
            || entry.field_used.is_some()
            || entry.date_family.is_some()
            || !seen.insert(digest(&entry.identity)?)
        {
            return Err(Failure("published_expand_consistency"));
        }
    }
    Ok(())
}

/// Exercise the caller's version-checked reader over the transfer target.
/// Root DTOs have source-derived expectations. Expanded DTOs are fully hashed,
/// with their unverified representation membership/presentation stated explicitly.
pub async fn run<R: ViewRead>(
    views: &Views<'_, R>,
    plan: &ViewPlan,
    oracle: &Oracle,
    report: &mut Value,
) -> Result<()> {
    if !report.is_object() {
        return Err(Failure("published_report_shape"));
    }
    report["published"] = json!({
        "status": "running",
        "page_limit": PAGE,
        "oracle": {
            "basis": "original_resources_and_entity_journal_receipts",
            "scanned_resources": oracle.scanned,
            "mapped_works": oracle.total,
            "excluded_unmapped_resources": oracle.unmapped,
            "expected_window": oracle.first.len(),
            "expected_work_facts_sha256": digest(&oracle.first)?,
            "order": ["published_instant_desc_missing_last", "title_utf8_asc", "uuid_asc"],
            "display_date": ["published", "content_created"],
            "name_allocation": "complete_source_base_bucket_EntryIdentity_json_asc_ordinal_before_extension",
            "name_bucket_limit": NAME_BUCKET_LIMIT,
            "name_bucket_candidates": oracle.name_buckets.values().map(Vec::len).sum::<usize>(),
            "expected_name_buckets_sha256": digest(&oracle.name_buckets)?,
            "shared_pure_helpers": ["normalize_time", "names::directory_component"]
        },
        "root": {
            "unknown": {
                "full_unrendered_title": "ViewEntry_exposes_only_the_bounded_rendered_name",
                "selected_date_scalar": "ViewEntry_exposes_field_used_and_date_family_only"
            }
        },
        "expand_work": {
            "selection": "first_actual_root_entry_even_when_it_has_no_files",
            "source_checked_fields": ["identity.work"],
            "consistency_checks": ["canonical_typed_representation_identity", "canonical_file_target", "readable_component_and_ordinal_shape", "no_repeated_identity", "noncomposite_pair_dates_absent"],
            "shared_pure_helpers": ["names::file_component"],
            "unknown": {
                "membership_count_and_order": "no_independent_artifact_binding_oracle_in_this_module",
                "identity.artifact_binding_file": "internally_checked_but_not_source_verified",
                "name_presentation": "component_shape_checked_but_raw_presentation_and_complete_sibling_rank_are_not_source_verified",
                "target.item": "complete_ItemSummary_is_hashed_but_source_expected_DTO_is_unknown",
                "has_more": "cursor_shape_checked_without_independent_representation_count"
            }
        },
        "opaque_cursor_bytes": "unknown_expected_bytes_actual_cursor_reused_without_reconstruction"
    });
    let result: Result<()> = async {
        let definition = published_works::definition(plan.definition.identity.clone());
        let matching = presets::registry()
            .and_then(|registry| registry.compile(&definition.query))
            .map_err(|_| Failure("published_matching"))?;
        if plan.definition != definition
            || plan.matching != matching
            || plan.root.view != definition.identity.id
            || plan.root.node != definition.tree.id
            || !plan.root.groups.is_empty()
        {
            return Err(Failure("published_frozen_definition"));
        }
        let output = &mut report["published"];
        let first_request = request(plan, plan.root.clone(), String::new());
        let first = views
            .page(first_request.clone())
            .await
            .map_err(|_| Failure("published_root_first"))?;
        output["root"]["first"] = page_summary(&first, &first_request)?;
        check_envelope(&first, &first_request, plan)?;
        check_root(&first, plan, oracle, 0, &mut output["root"]["first"])?;
        if first.has_more {
            let next_request = request(plan, plan.root.clone(), first.through.clone());
            let next = views
                .page(next_request.clone())
                .await
                .map_err(|_| Failure("published_root_continuation"))?;
            output["root"]["continuation"] = page_summary(&next, &next_request)?;
            check_envelope(&next, &next_request, plan)?;
            check_root(
                &next,
                plan,
                oracle,
                first.entries.len(),
                &mut output["root"]["continuation"],
            )?;
        } else {
            output["root"]["continuation"] =
                json!({"status": "not_applicable", "reason": "no_next_page"});
        }
        let Some(entry) = first.entries.first() else {
            output["expand_work"]["status"] = json!("not_available_empty_work_list");
            return Err(Failure("published_no_work"));
        };
        let ViewTarget::Directory { key } = &entry.target else {
            return Err(Failure("published_work_directory"));
        };
        let work = oracle
            .first
            .first()
            .ok_or(Failure("published_expected_work"))?;
        output["expand_work"]["selected_work"] = json!(work.id);
        output["expand_work"]["selected_work_sha256"] = json!(digest(&work.id)?);
        let mut seen = BTreeSet::new();
        let first_request = request(plan, key.clone(), String::new());
        let files = views
            .page(first_request.clone())
            .await
            .map_err(|_| Failure("published_expand_first"))?;
        output["expand_work"]["first"] = page_summary(&files, &first_request)?;
        check_envelope(&files, &first_request, plan)?;
        check_files(&files, work, &mut seen)?;
        if files.has_more {
            let next_request = request(plan, key.clone(), files.through);
            let next = views
                .page(next_request.clone())
                .await
                .map_err(|_| Failure("published_expand_continuation"))?;
            output["expand_work"]["continuation"] = page_summary(&next, &next_request)?;
            check_envelope(&next, &next_request, plan)?;
            check_files(&next, work, &mut seen)?;
        } else {
            output["expand_work"]["continuation"] =
                json!({"status": "not_applicable", "reason": "no_next_page"});
        }
        output["expand_work"]["status"] = json!("observed_with_unknown_fields");
        Ok(())
    }
    .await;
    report["published"]["status"] = json!(if result.is_ok() {
        "source_checks_passed_with_explicit_unknowns"
    } else {
        "failed"
    });
    if let Err(error) = &result {
        report["published"]["failure"] = json!(error.0);
    }
    result
}
