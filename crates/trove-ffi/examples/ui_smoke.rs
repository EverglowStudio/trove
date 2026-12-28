//! Native manifest, 6-scenario isolated fixture preparation, offline M2 verification,
//! negative verifier self-check, and isolated loopback Connect management fixture server.

use bytes::Bytes;
use http::{HeaderValue, Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::{rt::TokioIo, server::conn::auto::Builder as ConnBuilder};
use serde_json::{Value, json};
use std::{
    env, fs,
    net::SocketAddr,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::net::TcpListener;
use trove_ffi::TroveLibrary;
use trove_ui::{
    smoke::{self, SmokeScenario},
    smoke_replay,
};

type BoxErr = Box<dyn std::error::Error>;

#[derive(Clone)]
struct MockMgmtState {
    workspace_id: String,
    bearer_token: String,
    management_token: String,
    revoked: Arc<AtomicBool>,
    cancelled_jobs: Arc<Mutex<std::collections::BTreeSet<String>>>,
}

impl MockMgmtState {
    fn new(workspace_id: String) -> Self {
        let nonce = uuid::Uuid::now_v7().simple().to_string();
        Self {
            workspace_id,
            bearer_token: format!("smoke-bearer-{nonce}"),
            management_token: format!("smoke-mgmt-tok-{nonce}"),
            revoked: Arc::new(AtomicBool::new(false)),
            cancelled_jobs: Arc::new(Mutex::new(std::collections::BTreeSet::new())),
        }
    }

    fn check_auth(&self, headers: &http::HeaderMap) -> Result<(), (StatusCode, Value)> {
        if self.revoked.load(Ordering::Acquire) {
            return Err((
                StatusCode::UNAUTHORIZED,
                json!({"code": "unauthenticated", "message": "management authorization revoked"}),
            ));
        }
        let expected_auth = format!("Bearer {}", self.bearer_token);
        let auth_ok = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            == Some(expected_auth.as_str());
        let mgmt_ok = headers
            .get("x-trove-management")
            .and_then(|v| v.to_str().ok())
            == Some(self.management_token.as_str());
        if !auth_ok || !mgmt_ok {
            return Err((
                StatusCode::UNAUTHORIZED,
                json!({"code": "unauthenticated", "message": "missing or invalid smoke management credentials"}),
            ));
        }
        Ok(())
    }

    fn check_workspace(&self, body: &Value) -> Result<(), (StatusCode, Value)> {
        if let Some(ws) = body.get("workspaceId").and_then(Value::as_str)
            && !ws.is_empty()
            && ws != self.workspace_id
        {
            return Err((
                StatusCode::FORBIDDEN,
                json!({"code": "permission_denied", "message": "workspace scope mismatch"}),
            ));
        }
        Ok(())
    }

    fn build_jobs(&self) -> Vec<Value> {
        let cancelled = self
            .cancelled_jobs
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let state_for = |id: &str, default_state: &str| -> String {
            if cancelled.contains(id) {
                "cancelled".into()
            } else {
                default_state.into()
            }
        };
        vec![
            // Vector 1: pending with targets == 0 (first page read still allowed, WaitingReason::None)
            json!({
                "commandId": "job-pending-zero",
                "sourceId": "smoke-source-1",
                "state": state_for("job-pending-zero", "pending"),
                "attempt": "1",
                "revision": "1",
                "targets": "0",
                "publishedFiles": "0",
                "publishedBytes": "0",
                "providerId": "fixture",
                "workspaceId": self.workspace_id,
                "canPause": false,
                "canResume": false,
                "canRetry": false,
                "title": "Pending Zero Targets Job",
                "origin": "subscription"
            }),
            // Vector 2: multi-page job targets
            json!({
                "commandId": "job-paged",
                "sourceId": "smoke-source-2",
                "state": state_for("job-paged", "running"),
                "attempt": "1",
                "revision": "2",
                "targets": "4",
                "publishedFiles": "2",
                "publishedBytes": "4096",
                "providerId": "fixture",
                "workspaceId": self.workspace_id,
                "canPause": true,
                "canResume": false,
                "canRetry": false,
                "title": "Paginated Targets Job",
                "origin": "subscription"
            }),
            // Vector 3: unknown wire enum / future state string
            json!({
                "commandId": "job-unknown-enum",
                "sourceId": "smoke-source-3",
                "state": "future_vendor_state_v99",
                "attempt": "1",
                "revision": "3",
                "targets": "1",
                "publishedFiles": "0",
                "publishedBytes": "0",
                "providerId": "fixture",
                "workspaceId": self.workspace_id,
                "canPause": false,
                "canResume": false,
                "canRetry": false,
                "title": "Unknown Enum Job",
                "origin": "source"
            }),
            // Vector 4a: failed job already replaced -> retry MUST stay disabled
            json!({
                "commandId": "job-replaced",
                "sourceId": "smoke-source-4",
                "state": "failed",
                "attempt": "1",
                "revision": "4",
                "targets": "1",
                "publishedFiles": "0",
                "publishedBytes": "0",
                "failureKind": "transient",
                "errorId": "err-smoke-replaced",
                "providerId": "fixture",
                "workspaceId": self.workspace_id,
                "canPause": false,
                "canResume": false,
                "canRetry": true,
                "replacedByCommandId": "job-replacement",
                "title": "Replaced Failed Job",
                "origin": "capture"
            }),
            // Vector 4b: replacement job (retryable because replacedByCommandId is absent)
            json!({
                "commandId": "job-replacement",
                "sourceId": "smoke-source-4",
                "state": state_for("job-replacement", "failed"),
                "attempt": "2",
                "revision": "5",
                "targets": "1",
                "publishedFiles": "0",
                "publishedBytes": "0",
                "failureKind": "transient",
                "errorId": "err-smoke-retryable",
                "providerId": "fixture",
                "workspaceId": self.workspace_id,
                "canPause": false,
                "canResume": false,
                "canRetry": true,
                "replacesCommandId": "job-replaced",
                "title": "Replacement Retryable Job",
                "origin": "capture"
            }),
            // Vector 5: live stream job emitting normal + stale late progress frames
            json!({
                "commandId": "job-live-stream",
                "sourceId": "smoke-source-5",
                "state": state_for("job-live-stream", "running"),
                "attempt": "1",
                "revision": "6",
                "targets": "2",
                "publishedFiles": "1",
                "publishedBytes": "2048",
                "providerId": "fixture",
                "workspaceId": self.workspace_id,
                "canPause": true,
                "canResume": false,
                "canRetry": false,
                "title": "Live Progress Job",
                "origin": "subscription"
            }),
        ]
    }
}

fn json_response(status: StatusCode, body: Value) -> Response<Full<Bytes>> {
    let mut res = Response::new(Full::new(Bytes::from(body.to_string())));
    *res.status_mut() = status;
    res.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    res.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    res
}

fn connect_stream_frame(flags: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(flags);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

async fn handle_mock_mgmt(
    state: Arc<MockMgmtState>,
    req: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, hyper::Error> {
    let path = req.uri().path().to_owned();
    let method = req.method().clone();
    let headers = req.headers().clone();

    if path == "/redirect-trap" {
        let mut res = Response::new(Full::new(Bytes::new()));
        *res.status_mut() = StatusCode::FOUND;
        res.headers_mut().insert(
            header::LOCATION,
            HeaderValue::from_static("http://127.0.0.1/redirected-target"),
        );
        return Ok(res);
    }

    if path == "/_smoke_control/revoke" && method == Method::POST {
        state.revoked.store(true, Ordering::Release);
        return Ok(json_response(StatusCode::OK, json!({"revoked": true})));
    }

    if let Err((status, err_body)) = state.check_auth(&headers) {
        return Ok(json_response(status, err_body));
    }

    let raw_body = req.into_body().collect().await?.to_bytes();
    let body: Value = if raw_body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&raw_body).unwrap_or_else(|_| json!({}))
    };

    if let Err((status, err_body)) = state.check_workspace(&body) {
        return Ok(json_response(status, err_body));
    }

    match path.as_str() {
        "/trove.management.v1.ManagementService/GetStatusDigest" => Ok(json_response(
            StatusCode::OK,
            json!({
                "subscriptions": [{
                    "executionNodeId": "smoke-node-local"
                }]
            }),
        )),
        "/trove.management.v1.ManagementService/GetSubscriptionCapabilities" => Ok(json_response(
            StatusCode::OK,
            json!({
                "nodeId": "smoke-node-local"
            }),
        )),
        "/trove.management.v1.ManagementService/ListJobs" => {
            let jobs = state.build_jobs();
            let after = body.get("after").and_then(Value::as_str).unwrap_or("");
            let limit = body.get("limit").and_then(Value::as_u64).unwrap_or(50) as usize;
            let start = if after.is_empty() {
                0
            } else {
                jobs.iter()
                    .position(|j| j["commandId"].as_str() == Some(after))
                    .map(|idx| idx + 1)
                    .unwrap_or(jobs.len())
            };
            let slice: Vec<Value> = jobs.iter().skip(start).take(limit).cloned().collect();
            let next = if start + slice.len() < jobs.len() {
                slice
                    .last()
                    .and_then(|j| j["commandId"].as_str())
                    .unwrap_or("")
                    .to_owned()
            } else {
                String::new()
            };
            Ok(json_response(
                StatusCode::OK,
                json!({"jobs": slice, "next": next}),
            ))
        }
        "/trove.management.v1.ManagementService/GetJob" => {
            let cmd = body
                .get("commandId")
                .and_then(Value::as_str)
                .unwrap_or("");
            if let Some(job) = state
                .build_jobs()
                .into_iter()
                .find(|j| j["commandId"].as_str() == Some(cmd))
            {
                Ok(json_response(StatusCode::OK, job))
            } else {
                Ok(json_response(
                    StatusCode::NOT_FOUND,
                    json!({"code": "not_found", "message": "job not found"}),
                ))
            }
        }
        "/trove.management.v1.ManagementService/CancelJob" => {
            let cmd = body
                .get("commandId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            state
                .cancelled_jobs
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(cmd.clone());
            if let Some(job) = state
                .build_jobs()
                .into_iter()
                .find(|j| j["commandId"].as_str() == Some(cmd.as_str()))
            {
                Ok(json_response(StatusCode::OK, job))
            } else {
                Ok(json_response(
                    StatusCode::NOT_FOUND,
                    json!({"code": "not_found", "message": "job not found"}),
                ))
            }
        }
        "/trove.management.v1.ManagementService/ListJobTargets" => {
            let cmd = body
                .get("commandId")
                .and_then(Value::as_str)
                .unwrap_or("");
            let after = body
                .get("afterTargetKey")
                .and_then(Value::as_str)
                .unwrap_or("");
            if cmd == "job-pending-zero" {
                return Ok(json_response(
                    StatusCode::OK,
                    json!({"targets": [], "nextTargetKey": ""}),
                ));
            }
            if cmd == "job-paged" {
                let (targets, next) = if after.is_empty() {
                    (
                        vec![
                            json!({"targetKey": "t-01", "name": "Item 01", "sealed": true, "projected": true}),
                            json!({"targetKey": "t-02", "name": "Item 02", "sealed": true, "projected": true}),
                        ],
                        "t-02",
                    )
                } else {
                    (
                        vec![
                            json!({"targetKey": "t-03", "name": "Item 03", "sealed": false, "projected": false}),
                            json!({"targetKey": "t-04", "name": "Item 04", "sealed": false, "projected": false}),
                        ],
                        "",
                    )
                };
                return Ok(json_response(
                    StatusCode::OK,
                    json!({"targets": targets, "nextTargetKey": next}),
                ));
            }
            Ok(json_response(
                StatusCode::OK,
                json!({"targets": [], "nextTargetKey": ""}),
            ))
        }
        "/trove.management.v1.ManagementService/WatchJobProgress" => {
            // Connect server-streaming JSON envelope:
            // Frame 1: sequence 2 (live progress 60%)
            // Frame 2: stale/late sequence 1 (20% — consumer MUST ignore regression!)
            // Frame 3: sequence 3 (completed 100%)
            // Frame 4: end-of-stream (flags = 0x02, "{}")
            let cmd = body
                .get("commandId")
                .and_then(Value::as_str)
                .unwrap_or("job-live-stream");
            let frames = [
                json!({
                    "namespace": "trove.management",
                    "commandId": cmd,
                    "executionNodeId": "smoke-node-local",
                    "sequence": "2",
                    "generation": "1",
                    "stageInstance": "1",
                    "percent": 60,
                    "waitingReason": "PROGRESS_WAITING_REASON_UNSPECIFIED",
                    "observationStatus": "PROGRESS_OBSERVATION_STATUS_LIVE"
                }),
                json!({
                    "namespace": "trove.management",
                    "commandId": cmd,
                    "executionNodeId": "smoke-node-local",
                    "sequence": "1",
                    "generation": "1",
                    "stageInstance": "1",
                    "percent": 20,
                    "waitingReason": "PROGRESS_WAITING_REASON_UNSPECIFIED",
                    "observationStatus": "PROGRESS_OBSERVATION_STATUS_LIVE"
                }),
                json!({
                    "namespace": "trove.management",
                    "commandId": cmd,
                    "executionNodeId": "smoke-node-local",
                    "sequence": "3",
                    "generation": "1",
                    "stageInstance": "1",
                    "percent": 100,
                    "waitingReason": "PROGRESS_WAITING_REASON_UNSPECIFIED",
                    "observationStatus": "PROGRESS_OBSERVATION_STATUS_COMPLETED"
                }),
            ];
            let mut body_bytes = Vec::new();
            for frame in frames {
                let encoded = frame.to_string();
                body_bytes.extend_from_slice(&connect_stream_frame(0x00, encoded.as_bytes()));
            }
            body_bytes.extend_from_slice(&connect_stream_frame(0x02, b"{}"));
            let mut res = Response::new(Full::new(Bytes::from(body_bytes)));
            *res.status_mut() = StatusCode::OK;
            res.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/connect+json"),
            );
            res.headers_mut().insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("no-store"),
            );
            Ok(res)
        }
        _ => Ok(json_response(
            StatusCode::NOT_FOUND,
            json!({"code": "unimplemented", "message": "unknown management RPC"}),
        )),
    }
}

async fn run_management_fixture(workspace_id: String, port: u16) -> Result<(), BoxErr> {
    smoke::validate_smoke_workspace_id(&workspace_id)?;
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    let state = Arc::new(MockMgmtState::new(workspace_id.clone()));
    let info = json!({
        "url": format!("http://{bound}"),
        "workspace_id": state.workspace_id,
        "bearer_token": state.bearer_token,
        "management_token": state.management_token,
        "redirect_url": format!("http://{bound}/redirect-trap"),
        "revoke_url": format!("http://{bound}/_smoke_control/revoke"),
        "jobs": [
            "job-pending-zero",
            "job-paged",
            "job-unknown-enum",
            "job-replaced",
            "job-replacement",
            "job-live-stream"
        ]
    });
    println!("{info}");

    loop {
        let (stream, _) = listener.accept().await?;
        let state_clone = Arc::clone(&state);
        tokio::spawn(async move {
            let io = TokioIo::new(stream);
            let svc = service_fn(move |req| handle_mock_mgmt(Arc::clone(&state_clone), req));
            let _ = ConnBuilder::new(hyper_util::rt::TokioExecutor::new())
                .serve_connection(io, svc)
                .await;
        });
    }
}

fn run_negative_self_check() -> Result<String, BoxErr> {
    let mut verified_rejections = Vec::new();

    // 1. Reject production workspace IDs.
    if smoke::validate_smoke_workspace_id("personal").is_ok()
        || smoke::validate_smoke_workspace_id("ui-smoke-").is_ok()
    {
        return Err("negative check failed: production workspace accepted".into());
    }
    verified_rejections.push("production_workspace_rejected");

    // 2. Reject non-canonical and overflow U64String inputs.
    for bad in ["", "00", "01", "+1", "-1", "1e5", "18446744073709551616"] {
        if smoke_replay::verify_u64_string_wire(bad).is_ok() {
            return Err(format!("negative check failed: accepted bad U64String `{bad}`").into());
        }
    }
    verified_rejections.push("non_canonical_u64_string_rejected");

    // 3. Reject truncated RSB1 bundle bytes.
    if smoke_replay::verify_bundle(b"RSB1\x01\x01").is_ok() {
        return Err("negative check failed: accepted truncated RSB1".into());
    }
    verified_rejections.push("truncated_bundle_rejected");

    // 4. Reject required-role skipped environment replay reports (including fraudulent `verified: true` + `skipped`).
    for bad_env in [
        json!({
            "sessions": [
                {"kind": "connection", "result": {"verified": true, "events": 0}},
                {"kind": "thumbnails", "result": {"verified": false, "skipped": "unsupported checkpoint"}}
            ]
        }),
        json!({
            "sessions": [
                {"kind": "connection", "result": {"verified": true, "events": 0}},
                {"kind": "thumbnails", "result": {"verified": true, "skipped": "unsupported checkpoint"}}
            ]
        }),
    ] {
        if smoke_replay::verify_environment_report(&bad_env.to_string(), &["connection", "thumbnails"]).is_ok() {
            return Err("negative check failed: accepted skipped required role".into());
        }
    }
    verified_rejections.push("skipped_required_role_rejected");

    // 5. Reject R3 management proof spoofing RST4 integrity_verified.
    let spoofed_mgmt = json!({
        "schema_version": 1,
        "proof_class": "r3_sanitized_lifecycle",
        "integrity_verified_for_rst4": true,
        "run_id": "neg",
        "round": 1,
        "platform": "web",
        "workspace_id": "ui-smoke-neg",
        "auth_generation": "1",
        "sequence_start": "1",
        "sequence_end": "1",
        "sequence_numbers": [1],
        "evicted_events": 0,
        "event_cursor": "1",
        "cursor_aligned": true,
        "terminal_receipt_id": "r1",
        "terminal_status": "revoked_drained",
        "pending_zero_targets_verified": true,
        "pagination_verified": true,
        "unknown_enum_handled": true,
        "replacement_retry_verified": true,
        "late_progress_ignored": true,
        "revocation_drained": true,
        "redirect_rejected": true,
        "no_ambient_credentials": true
    });
    if smoke_replay::verify_management_lifecycle_proof(
        &spoofed_mgmt.to_string(),
        "neg",
        1,
        "web",
        "ui-smoke-neg",
    )
    .is_ok()
    {
        return Err("negative check failed: accepted spoofed R3 integrity_verified".into());
    }
    verified_rejections.push("r3_spoofed_integrity_rejected");

    Ok(json!({
        "status": "passed",
        "verified_rejections": verified_rejections,
    })
    .to_string())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), BoxErr> {
    let args: Vec<_> = env::args().skip(1).collect();
    let read = |dir: &str, name: &str| fs::read_to_string(Path::new(dir).join(name));
    let output = match args.as_slice() {
        // Backward-compatible Scenario 1 commands
        [cmd, run, platform, workspace] if cmd == "plan" => smoke::plan(run, platform, workspace)?,
        [cmd, root, workspace] if cmd == "seed" => {
            trove_ffi::library::smoke::seed_native(root.clone(), workspace.clone()).await?
        }
        // Multi-scenario plan & seed (all 6 scenarios)
        [cmd, scenario, run, platform, workspace] if cmd == "plan" => {
            smoke::plan_for_scenario(scenario, run, platform, workspace)?
        }
        [cmd, scenario, root, workspace] if cmd == "seed" => {
            TroveLibrary::seed_ui_smoke_native_scenario(root.clone(), workspace.clone(), scenario)
                .await?
        }
        [cmd, dir] if cmd == "validate" => {
            smoke::validate_scenario_report(
                &read(dir, "plan.json")?,
                &read(dir, "fixture.json")?,
                &read(dir, "report.json")?,
            )?;
            return Ok(());
        }
        [cmd, dir, launch, workspace, file] if cmd == "correlate" => {
            smoke_replay::correlate(
                &read(dir, "report.json")?,
                launch.parse()?,
                workspace,
                &fs::read(file)?,
            )?;
            return Ok(());
        }
        [cmd, corr_file, report_file, bundle_arg] if cmd == "correlate-strict" => {
            let bundle = if bundle_arg == "--no-bundle" {
                None
            } else {
                Some(fs::read(bundle_arg)?)
            };
            smoke_replay::correlate_strict(
                &fs::read_to_string(corr_file)?,
                &fs::read_to_string(report_file)?,
                bundle.as_deref(),
                None,
            )?
        }
        [cmd, corr_file, report_file, bundle_arg, proof_file] if cmd == "correlate-strict" => {
            let bundle = if bundle_arg == "--no-bundle" {
                None
            } else {
                Some(fs::read(bundle_arg)?)
            };
            let proof = fs::read_to_string(proof_file)?;
            smoke_replay::correlate_strict(
                &fs::read_to_string(corr_file)?,
                &fs::read_to_string(report_file)?,
                bundle.as_deref(),
                Some(&proof),
            )?
        }
        [cmd, scenario, launch, file] if cmd == "verify-scenario" => {
            let parsed = SmokeScenario::parse(scenario)?;
            smoke_replay::verify_scenario_bundle(parsed, launch.parse()?, &fs::read(file)?)?
        }
        [cmd, scenario, launch, file, proof_file] if cmd == "verify-scenario" => {
            let parsed = SmokeScenario::parse(scenario)?;
            let bundle_summary =
                smoke_replay::verify_scenario_bundle(parsed, launch.parse()?, &fs::read(file)?)?;
            let summary_val: Value = serde_json::from_str(&bundle_summary)?;
            let ws = summary_val["workspace_id"]
                .as_str()
                .ok_or("missing workspace_id")?;
            let proof_raw = fs::read_to_string(proof_file)?;
            let proof_doc: Value = serde_json::from_str(&proof_raw)?;
            let run_id = proof_doc["run_id"]
                .as_str()
                .ok_or("management proof missing run_id")?;
            let round = proof_doc["round"]
                .as_u64()
                .and_then(|v| u32::try_from(v).ok())
                .ok_or("management proof missing round")?;
            let platform = proof_doc["platform"]
                .as_str()
                .ok_or("management proof missing platform")?;
            let mgmt = smoke_replay::verify_management_lifecycle_proof(
                &proof_raw,
                run_id,
                round,
                platform,
                ws,
            )?;
            json!({
                "bundle": summary_val,
                "management_proof": serde_json::from_str::<Value>(&mgmt)?,
            })
            .to_string()
        }
        [cmd, file] if cmd == "replay" => smoke_replay::verify_bundle(&fs::read(file)?)?,
        [cmd, file] if cmd == "environment" => {
            smoke_replay::verify_environment(&fs::read(file)?).await?
        }
        [cmd, scenario, launch, file] if cmd == "environment" => {
            let parsed = SmokeScenario::parse(scenario)?;
            smoke_replay::verify_scenario_environment(parsed, launch.parse()?, &fs::read(file)?)
                .await?
        }
        [cmd] if cmd == "negative-check" => run_negative_self_check()?,
        [cmd, workspace] if cmd == "management-fixture" => {
            run_management_fixture(workspace.clone(), 0).await?;
            return Ok(());
        }
        [cmd, workspace, flag, port] if cmd == "management-fixture" && flag == "--port" => {
            run_management_fixture(workspace.clone(), port.parse()?).await?;
            return Ok(());
        }
        _ => {
            return Err(
                "expected: plan [SCENARIO] RUN PLATFORM WORKSPACE | seed [SCENARIO] ROOT WORKSPACE | \
                 validate DIR | correlate DIR LAUNCH WORKSPACE RECORDING | \
                 correlate-strict CORR REPORT BUNDLE|--no-bundle [PROOF] | \
                 verify-scenario SCENARIO LAUNCH BUNDLE [PROOF] | replay BUNDLE | \
                 environment [SCENARIO LAUNCH] RECORDING | negative-check | management-fixture WORKSPACE [--port PORT]"
                    .into(),
            );
        }
    };
    println!("{output}");
    Ok(())
}
