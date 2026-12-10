//! Byte-bounded response packing for `MetadataLookupResponse`.
use trove_integration_protocol::*;

const OVERSIZED_ENTRY_DIAGNOSTIC: &str = "metadata entry exceeded response byte budget";

fn wrapper_bytes(truncated: bool, next_query_index: Option<u32>) -> Result<usize> {
    let empty = MetadataLookupResponse {
        entries: Vec::new(),
        truncated,
        next_query_index,
    };
    Ok(encode_bounded(&empty, MAX_PAYLOAD_BYTES)?.len())
}

fn truncate_utf8(text: &str, max_bytes: usize) -> Option<String> {
    if max_bytes == 0 || text.is_empty() {
        return None;
    }
    if text.len() <= max_bytes {
        return Some(text.to_owned());
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    if end == 0 {
        None
    } else {
        Some(text[..end].to_owned())
    }
}

fn maximize_body_text(
    entry: &mut MetadataLookupEntry,
    original_bodies: &[Option<String>],
    limit: usize,
) -> Result<Option<usize>> {
    let max_body_len = original_bodies
        .iter()
        .take(entry.candidates.len())
        .flatten()
        .map(String::len)
        .max()
        .unwrap_or(0);
    if max_body_len == 0 {
        return Ok(encode_bounded(entry, limit).ok().map(|b| b.len()));
    }
    for candidate in &mut entry.candidates {
        candidate.metadata.body_text = None;
    }
    if encode_bounded(entry, limit).is_err() {
        return Ok(None);
    }
    let mut lo = 0usize;
    let mut hi = max_body_len;
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        for (candidate, orig) in entry.candidates.iter_mut().zip(original_bodies) {
            candidate.metadata.body_text = orig.as_deref().and_then(|s| truncate_utf8(s, mid));
        }
        if encode_bounded(entry, limit).is_ok() {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    for (candidate, orig) in entry.candidates.iter_mut().zip(original_bodies) {
        candidate.metadata.body_text = orig.as_deref().and_then(|s| truncate_utf8(s, lo));
    }
    Ok(Some(encode_bounded(entry, limit)?.len()))
}

fn shrink_vec_field<T: Clone>(
    entry: &mut MetadataLookupEntry,
    limit: usize,
    extract: fn(&mut MetadataCandidate) -> &mut Vec<T>,
) -> Option<usize> {
    let original = extract(&mut entry.candidates[0]).clone();
    if original.is_empty() {
        return encode_bounded(entry, limit).ok().map(|b| b.len());
    }
    extract(&mut entry.candidates[0]).clear();
    if encode_bounded(entry, limit).is_err() {
        return None;
    }
    let mut lo = 0usize;
    let mut hi = original.len();
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        let field = extract(&mut entry.candidates[0]);
        field.clear();
        field.extend_from_slice(&original[..mid]);
        if encode_bounded(entry, limit).is_ok() {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    let field = extract(&mut entry.candidates[0]);
    field.clear();
    field.extend_from_slice(&original[..lo]);
    encode_bounded(entry, limit).ok().map(|b| b.len())
}

fn shrink_optional_string(
    entry: &mut MetadataLookupEntry,
    limit: usize,
    extract: fn(&mut MetadataCandidate) -> &mut Option<String>,
) -> Option<usize> {
    let Some(original) = extract(&mut entry.candidates[0]).clone() else {
        return encode_bounded(entry, limit).ok().map(|b| b.len());
    };
    *extract(&mut entry.candidates[0]) = None;
    if encode_bounded(entry, limit).is_err() {
        return None;
    }
    let mut lo = 0usize;
    let mut hi = original.len();
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        *extract(&mut entry.candidates[0]) = truncate_utf8(&original, mid);
        if encode_bounded(entry, limit).is_ok() {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    *extract(&mut entry.candidates[0]) = truncate_utf8(&original, lo);
    encode_bounded(entry, limit).ok().map(|b| b.len())
}

fn fit_first_entry(entry: &mut MetadataLookupEntry, limit: usize) -> Result<usize> {
    if let Ok(bytes) = encode_bounded(entry, limit) {
        return Ok(bytes.len());
    }
    let original_bodies: Vec<Option<String>> = entry
        .candidates
        .iter()
        .map(|c| c.metadata.body_text.clone())
        .collect();
    if let Some(len) = maximize_body_text(entry, &original_bodies, limit)? {
        return Ok(len);
    }
    // Phase 2: shed trailing lower-ranked candidates while keeping candidate 0.
    while entry.candidates.len() > 1 {
        entry.candidates.pop();
        if let Some(len) = maximize_body_text(entry, &original_bodies, limit)? {
            return Ok(len);
        }
    }
    // Phase 3: progressively trim optional secondary fields on candidate 0 so
    // an oversized single entry never stalls continuation on a valid budget.
    if !entry.candidates.is_empty() {
        entry.candidates[0].metadata.ext = None;
        for author in &mut entry.candidates[0].metadata.authors {
            author.ext = None;
        }
        if let Ok(bytes) = encode_bounded(entry, limit) {
            return Ok(bytes.len());
        }
        entry.candidates[0].field_confidence_bps.clear();
        if let Ok(bytes) = encode_bounded(entry, limit) {
            return Ok(bytes.len());
        }
        if let Some(len) = shrink_vec_field(entry, limit, |c| &mut c.metadata.aliases) {
            return Ok(len);
        }
        if let Some(len) = shrink_vec_field(entry, limit, |c| &mut c.metadata.collections) {
            return Ok(len);
        }
        if let Some(len) = shrink_vec_field(entry, limit, |c| &mut c.metadata.tags) {
            return Ok(len);
        }
        for author in &mut entry.candidates[0].metadata.authors {
            author.aliases.clear();
        }
        if let Ok(bytes) = encode_bounded(entry, limit) {
            return Ok(bytes.len());
        }
        if let Some(len) = shrink_vec_field(entry, limit, |c| &mut c.metadata.authors) {
            return Ok(len);
        }
        if let Some(len) = shrink_optional_string(entry, limit, |c| &mut c.metadata.summary) {
            return Ok(len);
        }
        entry.candidates[0].provenance.raw_ref = None;
        entry.candidates[0].provenance.canonical_url = None;
        entry.candidates[0].metadata.source_url = None;
        entry.diagnostic = None;
        if let Ok(bytes) = encode_bounded(entry, limit) {
            return Ok(bytes.len());
        }
        if let Some(len) = shrink_optional_string(entry, limit, |c| &mut c.metadata.title) {
            return Ok(len);
        }
    }

    // Phase 4 (absolute last resort): even the minimal candidate shell exceeds
    // the response byte budget. Emit a bounded, protocol-valid Unavailable entry
    // so continuation always makes forward progress.
    entry.status = MetadataLookupStatus::Unavailable;
    entry.candidates.clear();
    entry.retry_after_ms = None;
    entry.auth_required = false;
    entry.diagnostic = Some(OVERSIZED_ENTRY_DIAGNOSTIC.into());
    encode_bounded(entry, limit)
        .map(|bytes| bytes.len())
        .map_err(|_| Error::Limit("single metadata lookup entry exceeds max_response_bytes"))
}

/// Pack `MetadataLookupEntry` items into a byte-bounded `MetadataLookupResponse`
/// that never exceeds `max_response_bytes`.
///
/// Guarantees at least index `0` fits on any valid protocol budget (truncating
/// oversized `body_text` on valid UTF-8 boundaries, shedding trailing
/// candidates, progressively trimming optional secondary fields, or falling
/// back to a bounded `Unavailable` diagnostic entry as a last resort), and sets
/// `truncated = true, next_query_index = Some(idx)` when remaining entries must
/// be requested in a continuation call.
pub fn pack_lookup_response(
    entries: impl IntoIterator<Item = MetadataLookupEntry>,
    max_response_bytes: u32,
) -> Result<MetadataLookupResponse> {
    if !(MIN_METADATA_RESPONSE_BYTES..=MAX_METADATA_RESPONSE_BYTES).contains(&max_response_bytes) {
        return Err(Error::Invalid("metadata max_response_bytes"));
    }
    let budget = max_response_bytes as usize;
    let mut iter = entries.into_iter().peekable();
    let Some(mut first) = iter.next() else {
        return Ok(MetadataLookupResponse {
            entries: Vec::new(),
            truncated: false,
            next_query_index: None,
        });
    };

    let first_has_more = iter.peek().is_some();
    let first_wrapper = wrapper_bytes(first_has_more, first_has_more.then_some(1))?;
    let first_limit = budget.saturating_sub(first_wrapper);
    let first_len = fit_first_entry(&mut first, first_limit)?;

    let mut packed = vec![first];
    let mut entries_bytes = first_len;

    while let Some(next_entry) = iter.next() {
        let has_more = iter.peek().is_some();
        let next_count = u32::try_from(packed.len() + 1)
            .map_err(|_| Error::Limit("metadata response entry count"))?;
        let wrapper = wrapper_bytes(has_more, has_more.then_some(next_count))?;
        let remaining_for_entry = budget.saturating_sub(wrapper + entries_bytes + 1);
        match encode_bounded(&next_entry, remaining_for_entry) {
            Ok(encoded) => {
                entries_bytes += 1 + encoded.len();
                packed.push(next_entry);
            }
            Err(Error::Limit(_)) => {
                let next_idx = u32::try_from(packed.len())
                    .map_err(|_| Error::Limit("metadata response entry count"))?;
                let response = MetadataLookupResponse {
                    entries: packed,
                    truncated: true,
                    next_query_index: Some(next_idx),
                };
                encode_bounded(&response, budget)?;
                return Ok(response);
            }
            Err(err) => return Err(err),
        }
    }

    let response = MetadataLookupResponse {
        entries: packed,
        truncated: false,
        next_query_index: None,
    };
    encode_bounded(&response, budget)?;
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn sample_entry(query_id: &str, body_text: Option<String>) -> MetadataLookupEntry {
        MetadataLookupEntry {
            query_id: query_id.into(),
            status: MetadataLookupStatus::Verified,
            candidates: vec![MetadataCandidate {
                canonical_external_id: format!("work:{query_id}"),
                entity_kind: MetadataEntityKind::Work,
                confidence_bps: 9200,
                matched_key: MetadataLookupKeyKind::CanonicalExternalId,
                source_tier: MetadataSourceTier::Official,
                provenance: MetadataProvenance {
                    provider_id: "fixture.meta".into(),
                    endpoint_kind: "api".into(),
                    fetched_at_ms: 1_765_000_000_000,
                    canonical_url: None,
                    raw_ref: None,
                },
                metadata: NormalizedMetadataPatch {
                    title: Some(format!("Work {query_id}")),
                    body_text,
                    body_format: Some("plain".into()),
                    ..Default::default()
                },
                field_confidence_bps: BTreeMap::new(),
            }],
            retry_after_ms: None,
            auth_required: false,
            diagnostic: None,
            rule_version: "v1".into(),
        }
    }

    #[test]
    fn packs_all_entries_when_within_budget() {
        let entries: Vec<_> = (0..5)
            .map(|i| sample_entry(&format!("q{i}"), Some("short body".into())))
            .collect();
        let response = pack_lookup_response(entries, DEFAULT_METADATA_RESPONSE_BYTES).unwrap();
        assert!(!response.truncated);
        assert_eq!(response.next_query_index, None);
        assert_eq!(response.entries.len(), 5);
    }

    #[test]
    fn stops_before_budget_and_sets_next_query_index() {
        let entries: Vec<_> = (0..5)
            .map(|i| sample_entry(&format!("q{i}"), Some("a".repeat(6_000))))
            .collect();
        let budget = MIN_METADATA_RESPONSE_BYTES; // 16 KiB -> fits 2 entries (~12.5 KiB), stops before index 2
        let response = pack_lookup_response(entries, budget).unwrap();
        assert!(response.truncated);
        assert_eq!(response.next_query_index, Some(2));
        assert_eq!(response.entries.len(), 2);
        let encoded = encode_bounded(&response, budget as usize).unwrap();
        assert!(encoded.len() <= budget as usize);
    }

    #[test]
    fn truncates_oversized_first_entry_body_text_on_utf8_boundary() {
        let utf8_body = "世".repeat(10_000); // 30 KiB UTF-8
        let entries = vec![
            sample_entry("q0", Some(utf8_body)),
            sample_entry("q1", Some("tail".into())),
        ];
        let budget = MIN_METADATA_RESPONSE_BYTES; // 16 KiB
        let response = pack_lookup_response(entries, budget).unwrap();
        assert!(response.truncated);
        assert_eq!(response.next_query_index, Some(1));
        assert_eq!(response.entries.len(), 1);
        let body = response.entries[0].candidates[0]
            .metadata
            .body_text
            .as_deref()
            .expect("truncated body text should remain non-empty");
        assert!(!body.is_empty());
        assert!(body.len() < 30_000);
        assert!(body.chars().all(|c| c == '世'));
        validate_metadata_candidate(&response.entries[0].candidates[0]).unwrap();
        let encoded = encode_bounded(&response, budget as usize).unwrap();
        assert!(encoded.len() <= budget as usize);
    }

    #[test]
    fn trims_oversized_aliases_at_minimum_budget_without_stalling_continuation() {
        let mut oversized = sample_entry("q0", None);
        oversized.candidates[0].metadata.aliases =
            (0..17).map(|i| format!("{i:02}-{}", "a".repeat(1021))).collect();
        let entries = vec![oversized, sample_entry("q1", Some("b".repeat(4_000)))];
        let budget = MIN_METADATA_RESPONSE_BYTES; // 16_384 bytes
        let response = pack_lookup_response(entries, budget).unwrap();
        assert!(response.truncated);
        assert_eq!(response.next_query_index, Some(1));
        assert_eq!(response.entries.len(), 1);
        assert_eq!(response.entries[0].status, MetadataLookupStatus::Verified);
        assert_eq!(response.entries[0].candidates.len(), 1);
        let kept_aliases = response.entries[0].candidates[0].metadata.aliases.len();
        assert!((1..17).contains(&kept_aliases));
        validate_metadata_candidate(&response.entries[0].candidates[0]).unwrap();
        let encoded = encode_bounded(&response, budget as usize).unwrap();
        assert!(encoded.len() <= budget as usize);
    }

    #[test]
    fn falls_back_to_bounded_unavailable_when_minimal_candidate_shell_still_exceeds_budget() {
        let mut impossible = sample_entry("q0", None);
        impossible.candidates[0].canonical_external_id = "id:".to_owned() + &"k".repeat(20_000);
        let entries = vec![
            impossible,
            sample_entry("q1", Some("b".repeat(16_200))),
        ];
        let budget = MIN_METADATA_RESPONSE_BYTES;
        let response = pack_lookup_response(entries, budget).unwrap();
        assert!(response.truncated);
        assert_eq!(response.next_query_index, Some(1));
        assert_eq!(response.entries.len(), 1);
        assert_eq!(
            response.entries[0].status,
            MetadataLookupStatus::Unavailable
        );
        assert!(response.entries[0].candidates.is_empty());
        assert_eq!(
            response.entries[0].diagnostic.as_deref(),
            Some(OVERSIZED_ENTRY_DIAGNOSTIC)
        );
        let encoded = encode_bounded(&response, budget as usize).unwrap();
        assert!(encoded.len() <= budget as usize);
    }

    #[test]
    fn rejects_invalid_max_response_bytes() {
        assert!(pack_lookup_response(Vec::new(), MIN_METADATA_RESPONSE_BYTES - 1).is_err());
        assert!(pack_lookup_response(Vec::new(), MAX_METADATA_RESPONSE_BYTES + 1).is_err());
    }
}
