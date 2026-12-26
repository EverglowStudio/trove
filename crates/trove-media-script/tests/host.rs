use serde_json::{Value, json};
use std::{future::pending, time::Duration};
use trove_media_script::{CancellationToken, HttpRequest, Limits, ScriptError::*, run};

const MAIN: &str = include_str!("main.js");
const GET: &str =
    "export async function test(_,ctx){return await ctx.http.getJson('https://api.example.com')}";

async fn deny(_: HttpRequest) -> Result<Value, trove_media_script::ScriptError> {
    Err(Denied)
}

async fn eval(source: &str, limits: Limits) -> Result<Value, trove_media_script::ScriptError> {
    run(
        source,
        "test",
        Value::Null,
        Value::Null,
        limits,
        CancellationToken::new(),
        deny,
    )
    .await
}

#[tokio::test]
async fn metadata_filters_a_quarter_mib_and_caps_candidates() {
    let hits=run(MAIN, "lookupMetadata", json!({"key":{"code":"A&B"},"max_candidates":8}), json!({}), Limits::default(), CancellationToken::new(), |request| async move {
        assert_eq!(request.method, "GET");
        assert_eq!(request.url, "https://api.example.com/search");
        assert_eq!(request.options,json!({"query":{"code":"A&B"}}));
        let rows:Vec<_>=(0..100).map(|id|json!({"id":id,"name":"作品","code":if id==0 {"X"}else{"A&B"},"page":"https://api.example.com/title"})).collect();
        let mut result=json!({"results":rows,"padding":""});
        result["padding"]=Value::String("x".repeat((256<<10)-result.to_string().len()));
        Ok(result)
    }).await.unwrap();
    assert_eq!(hits.as_array().unwrap().len(), 8);
    assert_eq!(
        hits[7],
        json!({"id":"8","title":"作品","sourceUrl":"https://api.example.com/title"})
    );
}

#[tokio::test]
async fn paginates_post_with_public_config() {
    let mut cursor = Value::Null;
    for expected in [json!("two"), Value::Null] {
        let next = expected.clone();
        let page = run(
            MAIN,
            "search",
            json!({"cursor":cursor}),
            json!({"endpoint":"https://page.example/"}),
            Limits::default(),
            CancellationToken::new(),
            move |request| {
                assert_eq!(request.method, "POST");
                assert_eq!(request.url, "https://page.example/");
                assert_eq!(
                    request.options,
                    json!({"body":{"query":"items","variables":{"cursor":cursor}}})
                );
                std::future::ready(Ok(json!({"items":[" test "],"next":next})))
            },
        )
        .await
        .unwrap();
        assert_eq!(page, json!({"items":["test"],"next":expected}));
        cursor = page["next"].clone();
    }
}

#[tokio::test]
async fn denies_without_exposing_system_or_previous_realm() {
    assert_eq!(eval(GET, Limits::default()).await, Err(Denied));
    let source = "export function test(){const prior=globalThis.previous;globalThis.previous=1; return [prior,typeof process,typeof fetch,typeof require,typeof std,typeof os,typeof Deno]}";
    for _ in 0..2 {
        assert_eq!(
            eval(source, Limits::default()).await.unwrap(),
            json!([
                null,
                "undefined",
                "undefined",
                "undefined",
                "undefined",
                "undefined",
                "undefined"
            ])
        );
    }
    assert_eq!(
        eval(
            "import 'file:///absent'; export function test(){return 1}",
            Limits::default()
        )
        .await,
        Err(Execution)
    );
}

#[tokio::test]
async fn enforces_request_response_and_output_quota() {
    assert_eq!(
        eval(
            GET,
            Limits {
                max_requests: 0,
                ..Limits::default()
            }
        )
        .await,
        Err(Limit)
    );
    let limits = Limits {
        response_bytes: 12,
        ..Limits::default()
    };
    assert_eq!(
        run(
            GET,
            "test",
            Value::Null,
            Value::Null,
            limits,
            CancellationToken::new(),
            |_| async { Ok(json!("x".repeat(11))) }
        )
        .await,
        Err(Limit)
    );
    assert_eq!(
        eval(
            "export function test(){return 'x'.repeat(1000)}",
            Limits {
                json_bytes: 12,
                ..Limits::default()
            }
        )
        .await,
        Err(Limit)
    );
}

#[tokio::test]
async fn interrupts_spin_and_recovers_after_resource_errors() {
    let limits = Limits {
        timeout: Duration::from_millis(50),
        ..Limits::default()
    };
    for code in ["for(;;){}", "for(;;) await Promise.resolve()"] {
        assert_eq!(
            eval(&format!("export async function test(){{{code}}}"), limits).await,
            Err(Timeout)
        );
    }
    for code in [
        "export function test(){return test()+1}",
        "export function test(){return new ArrayBuffer(32000000)}",
    ] {
        assert_eq!(eval(code, Limits::default()).await, Err(Execution));
    }
    assert_eq!(
        eval("export const test = () => 42", Limits::default()).await,
        Ok(json!(42))
    );
}

#[tokio::test]
async fn cancellation_drains_http_and_suppresses_late_results() {
    let token = CancellationToken::new();
    let started = CancellationToken::new();
    let drained = CancellationToken::new();
    let (ready, done) = (started.clone(), drained.clone());
    let task = run(
        GET,
        "test",
        Value::Null,
        Value::Null,
        Limits::default(),
        token.clone(),
        move |_| {
            let guard = done.clone().drop_guard();
            ready.cancel();
            async move {
                let _guard = guard;
                pending().await
            }
        },
    );
    let (result, ()) = tokio::join!(task, async {
        started.cancelled().await;
        token.cancel()
    });
    assert_eq!(result, Err(Cancelled));
    assert!(drained.is_cancelled());
    let token = CancellationToken::new();
    assert_eq!(
        run(
            GET,
            "test",
            Value::Null,
            Value::Null,
            Limits::default(),
            token.clone(),
            move |_| {
                token.cancel();
                std::future::ready(Ok(json!("late")))
            }
        )
        .await,
        Err(Cancelled)
    );
}

#[tokio::test]
async fn cancel_running_script_after_async_resume() {
    let token = CancellationToken::new();
    let ready = CancellationToken::new();
    let signal = ready.clone();
    let task = run(
        "export async function test(_,ctx){await ctx.http.getJson('https://api.example.com');for(;;){}}",
        "test",
        Value::Null,
        Value::Null,
        Limits::default(),
        token.clone(),
        move |_| {
            signal.cancel();
            std::future::ready(Ok(Value::Null))
        },
    );
    let (result, ()) = tokio::join!(task, async {
        ready.cancelled().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        token.cancel()
    });
    assert_eq!(result, Err(Cancelled));
}

#[tokio::test]
async fn promise_rejection_and_multiple_requests() {
    let fail = |_| async { Err(Http) };
    assert_eq!(
        run(
            GET,
            "test",
            Value::Null,
            Value::Null,
            Limits::default(),
            CancellationToken::new(),
            fail
        )
        .await,
        Err(Http)
    );
    let script = r#"export async function test(_, {http}) {
        const [a,b]=await Promise.all([
            http.getJson('https://api.example.com/a').catch(e=>e.message),
            http.getJson('https://api.example.com/b')
        ]);
        return [a,b]
    }"#;
    let result = run(
        script,
        "test",
        Value::Null,
        Value::Null,
        Limits::default(),
        CancellationToken::new(),
        |req| async move {
            if req.url.ends_with("/a") {
                Err(Http)
            } else {
                Ok(json!(2))
            }
        },
    )
    .await;
    assert_eq!(result, Ok(json!(["HTTP request failed", 2])));
}

#[tokio::test]
async fn timeout_while_waiting_for_http_drops_its_future() {
    let drained = CancellationToken::new();
    let signal = drained.clone();
    let limits = Limits {
        timeout: Duration::from_millis(100),
        ..Limits::default()
    };
    let result = run(
        GET,
        "test",
        Value::Null,
        Value::Null,
        limits,
        CancellationToken::new(),
        move |_| {
            let signal = signal.clone();
            async move {
                let _guard = signal.drop_guard();
                pending().await
            }
        },
    )
    .await;
    assert_eq!(result, Err(Timeout));
    assert!(drained.is_cancelled());
}
