//! Request-backed collection waits for a completed observation without occupying the
//! profile's serial native operation. Persistence still uses the real Owner/CAS.

use super::*;

#[tokio::test]
async fn idle_header_binding_does_not_block_cookies_and_observations_keep_cas_deduplication() {
    let mut fixture = Fixture::open_unregistered(
        tempfile::Builder::new()
            .prefix("auto-headers-")
            .tempdir_in("/tmp")
            .unwrap(),
    )
    .await;
    for name in [
        "trove.headers",
        "trove.gamma",
        "trove.session",
        "trove.identity",
    ] {
        fixture.providers.push(
            provider::Registered::start(
                &fixture.management,
                fixture.root.path(),
                name,
                "fixture-v1",
                Some(rules::declaration(name)),
            )
            .await,
        );
    }
    let header = fixture.bind("trove.headers", 7).await;
    let cookie = fixture.bind("trove.gamma", 8).await;
    let session_capture = fixture.bind("trove.session", 9).await;
    let identity = fixture.bind("trove.identity", 10).await;
    let mut browser = Browser::open(fixture.native()).await;
    let session = fixture.start();
    let watch = browser.watch().await;
    assert_eq!(watch["bindings"].as_array().unwrap().len(), 4);

    // Header, session-capture and identity bindings have no request observation. None may occupy the one
    // native slot, regardless of their positions in the persisted binding list.
    let request = browser.next().await;
    assert_eq!(request["target"]["provider"], "trove.gamma");
    browser.credentials(&request, "first").await;
    state(&session, |snapshot| {
        snapshot.bindings.iter().all(|status| {
            if status.binding == header
                || status.binding == session_capture
                || status.binding == identity
            {
                matches!(status.collection, Collection::Observing)
            } else {
                status.binding == cookie && matches!(status.collection, Collection::Saved)
            }
        })
    })
    .await;
    browser.quiet().await;
    assert_eq!(fixture.credential(&header).await.revision, 0);
    assert_eq!(fixture.credential(&session_capture).await.revision, 0);
    assert_eq!(fixture.credential(&identity).await.revision, 0);
    assert_eq!(fixture.credential(&cookie).await.revision, 1);

    for (sequence, reason) in [(2, "cookie_changed"), (3, "page_ready")] {
        browser.change(&watch, sequence, "dirty", reason).await;
        let request = browser.next().await;
        assert_eq!(request["target"]["provider"], "trove.gamma");
        browser.credentials(&request, "first").await;
        browser.quiet().await;
        assert_eq!(fixture.credential(&header).await.revision, 0);
        assert_eq!(fixture.credential(&session_capture).await.revision, 0);
        assert_eq!(fixture.credential(&identity).await.revision, 0);
    }

    // Only header and session-capture bindings receive observations; identity stays idle.
    // Header retains the same headers, which CAS deduplicates; session-capture's fresh
    // capture identity is a new payload.
    let mut latest_capture = Value::Null;
    for sequence in [4_u64, 5] {
        let bindings: Vec<_> = watch["bindings"]
            .as_array()
            .unwrap()
            .iter()
            .map(|binding| {
                let observed = binding["binding_id"] == header.binding.binding_id
                    || binding["binding_id"] == session_capture.binding.binding_id;
                json!({
                    "binding_id":binding["binding_id"],
                    "generation":if observed { sequence } else { 3 },
                    "state":"dirty",
                    "reason":if observed { "request_observed" } else { "page_ready" },
                })
            })
            .collect();
        browser
            .send(json!({"version":1,"type":"credential_watch","snapshot":{
                "request_id":watch["request_id"],"sequence":sequence,"bindings":bindings,
            }}))
            .await;
        for _ in 0..2 {
            let request = browser.next().await;
            if request["target"]["provider"] == "trove.headers" {
                browser.credentials(&request, "observed").await;
            } else {
                assert_eq!(request["target"]["provider"], "trove.session");
                assert_eq!(
                    request["target"]["credential_revision"],
                    (sequence - 4).to_string()
                );
                assert_ne!(request["request_id"], latest_capture["capture_id"]);
                latest_capture = session_capture_credentials(&mut browser, &request, false).await;
            }
        }
        state(&session, |snapshot| {
            snapshot.bindings.len() == 4
                && snapshot.bindings.iter().all(|status| {
                    if status.binding == identity {
                        return matches!(status.collection, Collection::Observing)
                            && status
                                .credential
                                .as_ref()
                                .is_some_and(|credential| credential.revision == 0);
                    }
                    let revision = if status.binding == session_capture {
                        sequence - 3
                    } else {
                        1
                    };
                    matches!(status.collection, Collection::Saved)
                        && status
                            .credential
                            .as_ref()
                            .is_some_and(|credential| credential.revision == revision)
                })
        })
        .await;
        browser.quiet().await;
        assert_eq!(fixture.credential(&header).await.revision, 1);
        assert_eq!(
            fixture.credential(&session_capture).await.revision,
            sequence - 3
        );
        assert_eq!(fixture.credential(&identity).await.revision, 0);
        assert_eq!(
            fixture.payload(&session_capture).await,
            json!({"browser":{"version":1,"capture":latest_capture},"secret":"0123456789abcdef"})
        );
    }
    assert_eq!(
        fixture.payload(&header).await["credentials"]["authorization"],
        "Bearer fixture-observed"
    );
    assert_eq!(fixture.credential(&header).await.revision, 1);
    let stored = fixture.payload(&session_capture).await;
    // Neither expired material nor a native collection failure may replace the
    // last committed capture. The same watch remains usable through both failures.
    for (sequence, code) in [
        (6, CredentialRefreshCode::DataLoss),
        (7, CredentialRefreshCode::Unavailable),
    ] {
        let bindings: Vec<_> = watch["bindings"]
            .as_array()
            .unwrap()
            .iter()
            .map(|binding| {
                let generation = if binding["binding_id"] == session_capture.binding.binding_id {
                    sequence
                } else if binding["binding_id"] == header.binding.binding_id {
                    5
                } else {
                    3
                };
                json!({
                    "binding_id":binding["binding_id"],"generation":generation,"state":"dirty",
                    "reason":if generation == 3 { "page_ready" } else { "request_observed" },
                })
            })
            .collect();
        browser
            .send(json!({"version":1,"type":"credential_watch","snapshot":{
                "request_id":watch["request_id"],"sequence":sequence,"bindings":bindings,
            }}))
            .await;
        let request = browser.next().await;
        assert_eq!(request["target"]["provider"], "trove.session");
        assert_eq!(request["target"]["credential_revision"], "2");
        if sequence == 6 {
            session_capture_credentials(&mut browser, &request, true).await;
        } else {
            browser
                .send(
                    json!({"version":1,"type":"result","request_id":request["request_id"],
                    "result":{"type":"error","code":"capture_failed"}}),
                )
                .await;
        }
        state(&session, |snapshot| {
            snapshot.bindings.iter().any(|status| {
                status.binding == session_capture
                    && matches!(status.collection, Collection::Rejected { code: actual } if actual == code)
            })
        })
        .await;
        browser.quiet().await;
        assert_eq!(fixture.credential(&session_capture).await.revision, 2);
        assert_eq!(fixture.payload(&session_capture).await, stored);
        assert_eq!(fixture.credential(&identity).await.revision, 0);
    }
    browser
        .change(&watch, 8, "permission_required", "permission_changed")
        .await;
    state(&session, |snapshot| {
        snapshot
            .bindings
            .iter()
            .all(|status| matches!(status.collection, Collection::PermissionRequired))
    })
    .await;
    browser.quiet().await;
    assert_eq!(fixture.credential(&header).await.revision, 1);
    assert_eq!(fixture.credential(&session_capture).await.revision, 2);
    assert_eq!(fixture.payload(&session_capture).await, stored);
    assert_eq!(fixture.credential(&identity).await.revision, 0);
    browser.stop_session(&session, &watch).await;
    browser.close().await;
    drop(session);
    fixture.finish().await.close().unwrap();
}

async fn session_capture_credentials(
    browser: &mut Browser,
    request: &Value,
    expired: bool,
) -> Value {
    assert_eq!(request["type"], "credentials");
    let target = &request["target"];
    let now = unix_ms().unwrap();
    let (captured_at_ms, expires_at_ms) = if expired {
        (now - 1_000, now - 1)
    } else {
        (now, target["expires_at_ms"].as_u64().unwrap())
    };
    // Use the existing native provider contract's synthetic session-capture material.
    let capture = json!({"version":1,"capture_id":request["request_id"],"provider":"session",
        "captured_at_ms":captured_at_ms,"expires_at_ms":expires_at_ms,
        "page":{"url":request["page_url"],"title":"synthetic session","source_key":null,
            "headers":{"origin":rules::origin("trove.session"),"values":[
                {"name":"authorization","value":"Bearer synthetic-token"},
                {"name":"user-agent","value":"fixture-agent"}]}},"media":[]});
    let refresh = json!({"version":1,"request_id":request["request_id"],
        "session_id":target["session_id"],"provider":"trove.session","origin":rules::origin("trove.session"),
        "captured_at_ms":captured_at_ms,"expires_at_ms":expires_at_ms,"rule_ref":target["rule_ref"],
        "materials":rules::materials(json!({"capture":capture,"secret":"0123456789abcdef"}))});
    browser
        .send(
            json!({"version":1,"type":"result","request_id":request["request_id"],
            "result":{"type":"credentials","refresh":refresh}}),
        )
        .await;
    capture
}
