use super::*;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an empty isolated TROVE_TEST_DATABASE_URL_FILE"]
async fn postgres_tls_operators_read_digest_and_logs_with_both_proofs() {
    let mut input = Input::new();
    input.config.database_url_file = std::env::var_os("TROVE_TEST_DATABASE_URL_FILE")
        .unwrap()
        .into();
    input.enable();
    let setup = runtime::NasHost::initialize(input.config.clone())
        .await
        .unwrap();
    setup.close().await.unwrap();
    drop(setup);
    let nas = runtime::NasHost::open(input.config.clone()).await.unwrap();
    let library = input.client(&nas, LIBRARY_TOKEN);
    let (transport, config) = library.connection().unwrap();
    let mut proof = http::HeaderValue::from_static(MANAGEMENT_TOKEN);
    proof.set_sensitive(true);
    let mut headers = http::HeaderMap::new();
    headers.insert(MANAGEMENT_HEADER, proof);
    let without_library = ManagementServiceClient::new(
        transport,
        config
            .with_default_headers(headers)
            .with_default_timeout(WAIT),
    );
    for (client, code) in [
        (rpc(&library, &[]), ErrorCode::PermissionDenied),
        (without_library, ErrorCode::Unauthenticated),
    ] {
        assert_eq!(
            client
                .get_status_digest(StatusDigestRequest::default())
                .await
                .unwrap_err()
                .code,
            code
        );
        assert_eq!(
            client
                .query_logs(QueryLogsRequest::default())
                .await
                .unwrap_err()
                .code,
            code
        );
        let tail_error = match client.tail_logs(TailLogsRequest::default()).await {
            Err(error) => error,
            Ok(mut stream) => stream.message().await.unwrap_err(),
        };
        assert_eq!(tail_error.code, code);
    }
    let client = rpc(&library, &[MANAGEMENT_TOKEN]);
    let digest = client
        .get_status_digest(StatusDigestRequest::default())
        .await
        .unwrap()
        .into_owned();
    assert!(
        digest.storage.database_bytes > 0 && digest.storage.cas_volume_available_bytes.unwrap() > 0
    );
    assert_eq!(digest.storage.cas_ready_bytes, 0);
    assert_eq!(digest.workload.active_jobs, 0);
    assert_eq!(
        client
            .get_browser_watch_live_status(Empty::default())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );

    let job = uuid::Uuid::now_v7().to_string();
    let filter = HostLogFilter {
        job_id: Some(job.clone()),
        ..Default::default()
    };
    let mut tail = client
        .tail_logs(TailLogsRequest {
            filter: Some(filter.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    tracing::dispatcher::with_default(&nas.logging().dispatch(), || {
        tracing::warn!(target: "trove::management", job_id = %job, phase = TaskPhase::Verify as i32,
            message = "synthetic private detail", detail = "synthetic secret text");
    });
    let entry = tokio::time::timeout(Duration::from_secs(10), tail.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .to_owned_message();
    assert_eq!(entry.job_id.as_deref(), Some(job.as_str()));
    assert_eq!(entry.phase, Some(TaskPhase::Verify.into()));
    let page = client
        .query_logs(QueryLogsRequest {
            filter: Some(filter).into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(page.entries, [entry]);
    let json = serde_json::to_string(&page).unwrap();
    for private in [
        "synthetic private detail",
        "synthetic secret text",
        LIBRARY_TOKEN,
        MANAGEMENT_TOKEN,
    ] {
        assert!(!json.contains(private));
    }
    drop(tail);
    drop(client);
    library.close().await;
    close(&nas).await;
}
