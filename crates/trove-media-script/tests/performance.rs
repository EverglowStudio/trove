//! cargo test -p trove-media-script --test performance -- --ignored --nocapture
//! One Tokio test keeps the two samples separate. Each wave submits eight
//! invocations to the host's four slots. No live network or warm-up exclusions.
//! Pre-boundary time includes queueing, module setup and the HTTP callback.
//! Gate both receipt-to-validation and total lookup time. For cancellation,
//! the latency limit starts only when cancellation is requested.
use serde_json::{Value, json};
use std::{
    future::pending,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokio::task::JoinSet;
use trove_media_script::{CancellationToken, HttpRequest, Limits, ScriptError, run};

const SCRIPT: &str = include_str!("main.js");
const BYTES: usize = 256 * 1024;
const WAVE: usize = 8;
const LOOKUPS: usize = 128;
const CANCELS: usize = 100;
const LOOKUP_LIMIT: Duration = Duration::from_millis(100);
const TOTAL_LIMIT: Duration = Duration::from_millis(150);
const DRAIN_LIMIT: Duration = Duration::from_secs(1);

fn fixture() -> Arc<[u8]> {
    let rows: Vec<_> = (0..100)
        .map(|id| {
            json!({
                "id":id, "code":if id % 3 == 1 {"A&B"} else {"other"},
                "name":format!("作品 {id}"), "page":format!("https://api.example.com/title/{id}")
            })
        })
        .collect();
    let mut response = json!({"results":rows, "padding":""});
    response["padding"] = Value::String("x".repeat(BYTES - response.to_string().len()));
    let bytes = serde_json::to_vec(&response).unwrap();
    assert_eq!(bytes.len(), BYTES);
    bytes.into()
}

fn valid(request: &HttpRequest) -> bool {
    request.method == "GET"
        && request.url == "https://api.example.com/search"
        && request.options == json!({"query":{"code":"A&B"}})
}

fn query() -> Value {
    json!({"key":{"code":"A&B"},"max_candidates":8})
}

struct Sample {
    submitted: Instant,
    boundary: Option<Instant>,
    finished: Instant,
    failure: Option<&'static str>,
}

async fn lookup(submitted: Instant, bytes: Arc<[u8]>, expected: Arc<Value>) -> Sample {
    let received = Arc::new(OnceLock::new());
    let start = received.clone();
    let result = run(
        SCRIPT,
        "lookupMetadata",
        query(),
        json!({}),
        Limits::default(),
        CancellationToken::new(),
        move |request| {
            let start = start.clone();
            let bytes = bytes.clone();
            async move {
                if !valid(&request) || start.set(Instant::now()).is_err() {
                    return Err(ScriptError::Denied);
                }
                // Start at complete response receipt, before host JSON decoding.
                serde_json::from_slice(&bytes).map_err(|_| ScriptError::InvalidJson)
            }
        },
    )
    .await;
    let failure = match result {
        Ok(rows) if rows == *expected && received.get().is_some() => None,
        Ok(_) => Some("wrong candidates or missing callback"),
        Err(ScriptError::Timeout) => Some("lookup timeout"),
        Err(_) => Some("lookup failed"),
    };
    Sample {
        submitted,
        boundary: received.get().copied(),
        finished: Instant::now(),
        failure,
    }
}

async fn cancel(submitted: Instant) -> Sample {
    let token = CancellationToken::new();
    let started = CancellationToken::new();
    let dropped = CancellationToken::new();
    let (ready, done) = (started.clone(), dropped.clone());
    let work = run(
        SCRIPT,
        "lookupMetadata",
        query(),
        json!({}),
        Limits::default(),
        token.clone(),
        move |request| {
            let (ready, done) = (ready.clone(), done.clone());
            async move {
                if !valid(&request) {
                    return Err(ScriptError::Denied);
                }
                let _receipt = done.drop_guard();
                ready.cancel();
                pending().await
            }
        },
    );
    tokio::pin!(work);
    let mut boundary = None;
    let result = tokio::select! {
        early = &mut work => early,
        _ = started.cancelled() => {
            boundary = Some(Instant::now());
            token.cancel();
            // Await the host's blocking worker, including QuickJS disposal and
            // slot release. A cancellation signal alone is never a receipt.
            work.await
        }
    };
    let failure = if boundary.is_none() {
        Some("worker ended before cancellation")
    } else if result != Err(ScriptError::Cancelled) {
        Some("unexpected cancellation result")
    } else if !dropped.is_cancelled() {
        Some("pending HTTP future still live")
    } else {
        None
    };
    Sample {
        submitted,
        boundary,
        finished: Instant::now(),
        failure,
    }
}

fn summary(mut samples: Vec<Duration>) -> (Value, Option<Duration>) {
    samples.sort_unstable();
    if samples.is_empty() {
        return (json!({"n":0}), None);
    }
    let percentile = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1];
    let p95 = percentile(95);
    (
        json!({
            "n":samples.len(),"p50_us":percentile(50).as_micros(),
            "p95_us":p95.as_micros(),"max_us":samples.last().unwrap().as_micros()
        }),
        Some(p95),
    )
}

async fn measure<F, Fut>(name: &str, count: usize, limit: Duration, invoke: F) -> bool
where
    F: Fn(Instant) -> Fut,
    Fut: Future<Output = Sample> + Send + 'static,
{
    let lookup = name == "lookup";
    let mut total = Vec::new();
    let mut before = Vec::new();
    let mut after = Vec::new();
    let mut first_failure = None;
    let mut first_over = None;
    let mut successes = 0;
    for base in (0..count).step_by(WAVE) {
        let mut wave = JoinSet::new();
        for index in base..(base + WAVE).min(count) {
            let task = invoke(Instant::now());
            wave.spawn(async move { (index + 1, task.await) });
        }
        while let Some(joined) = wave.join_next().await {
            let Ok((number, sample)) = joined else {
                first_failure
                    .get_or_insert_with(|| json!({"wave_start":base+1,"error":"task failed"}));
                continue;
            };
            let overall = sample.finished - sample.submitted;
            total.push(overall);
            if let Some(boundary) = sample.boundary {
                before.push(boundary - sample.submitted);
                let elapsed = sample.finished - boundary;
                after.push(elapsed);
                if elapsed > limit || (lookup && overall > TOTAL_LIMIT) {
                    first_over.get_or_insert_with(|| {
                        json!({
                            "sample":number,"boundary_to_finish_us":elapsed.as_micros(),
                            "submit_to_finish_us":overall.as_micros()
                        })
                    });
                }
            }
            if let Some(error) = sample.failure {
                first_failure.get_or_insert_with(|| json!({"sample":number,"error":error}));
            } else {
                successes += 1;
            }
        }
    }
    let (total, total_p95) = summary(total);
    let (before, _) = summary(before);
    let (after, p95) = summary(after);
    let passed = successes == count
        && p95.is_some_and(|d| d <= limit)
        && (!lookup || total_p95.is_some_and(|d| d <= TOTAL_LIMIT));
    println!(
        "\n{}",
        json!({
            "boundary":if lookup {"response_received"} else {"cancel_requested"},
            "operation":name,"wave":WAVE,"attempted":count,"successes":successes,
            "failed":count-successes,"first_failure":first_failure,"first_over_limit":first_over,
            "submit_to_boundary_including_queue":before,"boundary_to_finish":after,
            "submit_to_finish":total,"p95_limit_us":limit.as_micros(),
            "total_p95_limit_us":lookup.then_some(TOTAL_LIMIT.as_micros()),"passed":passed
        })
    );
    passed
}

#[tokio::test]
#[ignore = "standalone latency and cancellation gate"]
async fn metadata_and_drain_gate() {
    let bytes = fixture();
    let expected = Arc::new(Value::Array((0..8).map(|n| {
        let id = 1 + n * 3;
        json!({"id":id.to_string(),"title":format!("作品 {id}"),"sourceUrl":format!("https://api.example.com/title/{id}")})
    }).collect()));
    let lookup_ok = measure("lookup", LOOKUPS, LOOKUP_LIMIT, |start| {
        lookup(start, bytes.clone(), expected.clone())
    })
    .await;
    let drain_ok = measure("cancel", CANCELS, DRAIN_LIMIT, cancel).await;
    assert!(
        lookup_ok && drain_ok,
        "media script performance gate failed"
    );
}
