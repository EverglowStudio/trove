//! Warm, account-bound Unix Connect benchmark with a native Rust test provider.
//! The complete upstream body is resident before each client call. Timing also
//! includes admission, request transport and the validated reply over Connect.
//! No upstream network, production plugin or external account is involved.
use super::*;
use std::{
    sync::LazyLock,
    time::{Duration, Instant},
};

const BYTES: usize = 256 * 1024;
const PILOTS: usize = 5;
const SAMPLES: usize = 100;
const LIMIT: Duration = Duration::from_millis(100);
const MATCHES: [usize; 8] = [8, 21, 34, 47, 60, 73, 86, 99];

#[derive(serde::Serialize, serde::Deserialize)]
struct Record {
    id: String,
    title: String,
    code: String,
    description: String,
}

static BODY: LazyLock<Vec<u8>> = LazyLock::new(|| {
    let mut rows: Vec<_> = (0..100)
        .map(|i| Record {
            id: format!("work:{i}"),
            title: format!("作品 {i}"),
            code: if i % 13 == 8 { "SAMPLE" } else { "OTHER" }.into(),
            description: String::new(),
        })
        .collect();
    let remaining = BYTES - serde_json::to_vec(&rows).unwrap().len();
    for (i, row) in rows.iter_mut().enumerate() {
        row.description = "x".repeat(remaining / 100 + usize::from(i < remaining % 100));
    }
    let bytes = serde_json::to_vec(&rows).unwrap();
    assert_eq!(bytes.len(), BYTES);
    bytes
});

pub(super) fn scrape(
    query: &p::MetadataLookupQuery,
    code: &str,
    auth_tag: &str,
) -> Result<Vec<p::MetadataCandidate>, ConnectError> {
    let rows: Vec<Record> = serde_json::from_slice(&BODY)
        .map_err(|_| ConnectError::internal("invalid catalog response"))?;
    if rows.len() != 100 {
        return Err(ConnectError::internal("incomplete catalog response"));
    }
    Ok(rows
        .into_iter()
        .filter(|row| row.code == code)
        .take(query.max_candidates as usize)
        .map(|row| p::MetadataCandidate {
            canonical_external_id: row.id,
            entity_kind: p::MetadataEntityKind::Work,
            confidence_bps: 9500,
            matched_key: query.key.kind(),
            source_tier: p::MetadataSourceTier::Official,
            provenance: p::MetadataProvenance {
                provider_id: descriptor().provider.provider_id,
                endpoint_kind: auth_tag.into(),
                fetched_at_ms: 1_765_000_000_000,
                canonical_url: None,
                raw_ref: None,
            },
            metadata: p::NormalizedMetadataPatch {
                title: Some(row.title),
                ..Default::default()
            },
            field_confidence_bps: Default::default(),
        })
        .collect())
}

fn verified(reply: &p::MetadataLookupResponse, id: &str, endpoint: &str) -> bool {
    let [entry] = reply.entries.as_slice() else {
        return false;
    };
    !reply.truncated
        && reply.next_query_index.is_none()
        && entry.query_id == id
        && entry.status == p::MetadataLookupStatus::Verified
        && entry.rule_version == "v1"
        && entry.candidates.len() == MATCHES.len()
        && entry.candidates.iter().zip(MATCHES).all(|(candidate, i)| {
            candidate.canonical_external_id == format!("work:{i}")
                && candidate.metadata.title == Some(format!("作品 {i}"))
                && candidate.entity_kind == p::MetadataEntityKind::Work
                && candidate.matched_key == p::MetadataLookupKeyKind::ReleaseCode
                && candidate.confidence_bps == 9500
                && candidate.source_tier == p::MetadataSourceTier::Official
                && candidate.provenance.provider_id == descriptor().provider.provider_id
                && candidate.provenance.endpoint_kind == endpoint
                && candidate.provenance.fetched_at_ms == 1_765_000_000_000
        })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "native Rust fixture over local Connect, 5 pilots and 100 measured calls"]
async fn account_lookup_latency() {
    LazyLock::force(&BODY);
    let h = Harness::new(Behavior::Success).await;
    let provider = h.provider.clone();
    let (owner, routes) = route_runtime().await;
    let cancel = CancellationToken::new();
    let binding = execution(p::Capability::MetadataLookup).binding;
    let account = binding.account.id.to_string();
    let endpoint = format!("acct:{account}:direct");
    let mut passed = true;
    for (phase, count) in [("pilot", PILOTS), ("formal", SAMPLES)] {
        let mut times = Vec::with_capacity(count);
        let mut first_failure = None;
        for round in 1..=count {
            let id = format!("native-{phase}-{round}");
            let attempt = Attempt::new(id.as_str(), 1).unwrap();
            attempt.bind_account_ref(Some(&account)).unwrap();
            let permit = acquire_direct_permit(&routes, &id, 1, &cancel).await;
            let context =
                serde_json::to_vec(&serde_json::json!({"route": permit.lease()})).unwrap();
            let request = p::MetadataLookupRequest {
                binding: p::ExecutionBinding::Account(binding.clone()),
                queries: vec![p::MetadataLookupQuery {
                    query_id: id.clone(),
                    key: p::MetadataLookupKey::ReleaseCode {
                        code: "SAMPLE".into(),
                        hints: None,
                    },
                    requested_fields: vec!["title".into()],
                    max_candidates: 8,
                }],
                max_response_bytes: p::DEFAULT_METADATA_RESPONSE_BYTES,
            };
            let start = Instant::now();
            let reply = h
                .client
                .lookup_metadata(&attempt, &permit, request, context, DEADLINE)
                .await;
            let elapsed = start.elapsed();
            permit.release().await.unwrap();
            let ok = reply.as_ref().is_ok_and(|r| verified(r, &id, &endpoint));
            println!(
                "native phase={phase} round={round} elapsed_ns={} ok={ok}",
                elapsed.as_nanos()
            );
            if ok {
                times.push(elapsed);
            } else {
                first_failure.get_or_insert(round);
                eprintln!("native {id} invalid lookup: {reply:?}");
            }
        }
        let success = times.len();
        println!(
            "native phase={phase} n={count} success={success} first_failure={first_failure:?}"
        );
        if success != count {
            passed = false;
            continue;
        }
        times.sort_unstable();
        let rank = |p: usize| times[(count * p).div_ceil(100) - 1];
        println!(
            "native phase={phase} p50_ns={} p95_ns={} max_ns={} limit_ms={}",
            rank(50).as_nanos(),
            rank(95).as_nanos(),
            rank(100).as_nanos(),
            LIMIT.as_millis()
        );
        if phase == "formal" {
            passed &= rank(95) <= LIMIT;
        }
    }
    drop(routes);
    owner.close().await.unwrap();
    tokio::time::timeout(DEADLINE, h.close(false))
        .await
        .expect("Connect drain timed out");
    let hooks = provider.hooks();
    for (phase, count) in [("pilot", PILOTS), ("formal", SAMPLES)] {
        for round in 1..=count {
            let id = format!("native-{phase}-{round}");
            let mut calls = hooks.iter().filter(|call| call.request_id == id);
            let call = calls
                .next()
                .unwrap_or_else(|| panic!("missing finish for {id}"));
            assert_ne!(call.lease_id, 0);
            assert_eq!(call.attempt, 1);
            assert!(calls.next().is_none(), "duplicate finish for {id}");
        }
    }
    assert!(
        passed,
        "native fixture lookup failed or formal P95 exceeded 100 ms"
    );
}
