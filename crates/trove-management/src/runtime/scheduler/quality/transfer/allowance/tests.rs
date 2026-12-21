use super::*;
use weft_plugin_sdk::Invocation;

fn fixture(index: u8) -> store::CredentialSnapshot {
    store::CredentialSnapshot {
        account_revision: 1,
        credential_revision: 1,
        payload: serde_json::to_vec(&json!({"fixture":index})).unwrap(),
    }
}

fn route() -> RouteLease {
    RouteLease {
        plugin_id: "fixture".into(),
        request_id: "check".into(),
        attempt: 1,
        lease_id: "lease".into(),
        node_id: "direct".into(),
        node_revision: "direct-v1".into(),
        engine_generation: 1,
        endpoint: weft_route::RouteEndpoint::Direct,
    }
}

#[test]
fn allowance_action_only_carries_the_two_accounts_and_permitted_route() {
    let mut pair = Credentials {
        content: fixture(1),
        budget: Some(fixture(2)),
    };
    let lease = route();
    let action = request(&pair, &lease).unwrap();
    assert_eq!(action.action, "trove.quality_allowance.v1");
    assert!(action.payload.is_empty());
    assert!(!action.invocation.is_set());
    assert_eq!(
        serde_json::from_slice::<Value>(&action.context).unwrap(),
        json!({"fixture":1,"quality_account":{"fixture":2},"route":lease})
    );
    for key in [
        "route",
        "quality_account",
        "quality_upgrade",
        "skip_keys",
        "retry_scan",
        "retry_keys",
    ] {
        let mut invalid = fixture(3);
        invalid.payload = serde_json::to_vec(&json!({(key): []})).unwrap();
        pair.budget = Some(invalid);
        assert!(request(&pair, &lease).is_err());
        std::mem::swap(&mut pair.content, pair.budget.as_mut().unwrap());
        assert!(request(&pair, &lease).is_err());
        pair.content = fixture(1);
    }
    pair.budget = None;
    assert!(request(&pair, &lease).is_err());
}

fn payload() -> Value {
    json!({
        "version":1, "same_member":true, "views_used":99, "views_limit":100,
        "views_reserve":5, "balance_lower":0, "balance_unit":10, "balance_reserve":25,
    })
}

fn response(payload: Vec<u8>) -> ActionResponse {
    ActionResponse {
        invocation: Some(Invocation {
            request_id: "check".into(),
            instance_id: "fixture".into(),
            account_ref: Some(uuid::Uuid::now_v7().to_string()),
            attempt: 1,
            lease_id: 1,
            ..Default::default()
        })
        .into(),
        payload,
        ..Default::default()
    }
}

#[test]
fn allowance_reports_low_balances_but_rejects_invalid_or_identifying_fields() {
    let decode = |value: &Value| Allowance::decode(response(serde_json::to_vec(value).unwrap()));
    let valid = payload();
    assert_eq!(
        serde_json::to_value(decode(&valid).unwrap()).unwrap(),
        valid
    );
    // A conservative lower bound may be the first integer inside a
    // rounded interval, rather than a multiple of the display unit.
    let mut rounded = valid.clone();
    rounded["balance_lower"] = json!(12_001);
    rounded["balance_unit"] = json!(1_000);
    assert_eq!(decode(&rounded).unwrap().balance_lower, 12_001);
    for (key, value) in [
        ("version", json!(2)),
        ("same_member", json!(false)),
        ("views_used", json!(101)),
        ("views_limit", json!(0)),
        ("views_reserve", json!(101)),
        ("balance_lower", json!(-1)),
        ("balance_unit", json!(0)),
        ("balance_reserve", json!(-1)),
        ("balance_reserve", json!(1.5)),
        ("balance_reserve", json!("25")),
        ("member", json!("unexpected")),
    ] {
        let mut invalid = valid.clone();
        invalid[key] = value;
        assert!(matches!(decode(&invalid), Err(Error::Schema)), "{key}");
    }
    for key in valid.as_object().unwrap().keys() {
        let mut missing = valid.clone();
        missing.as_object_mut().unwrap().remove(key);
        assert!(decode(&missing).is_err(), "{key}");
    }
}

#[test]
fn allowance_requires_a_compact_bounded_object_and_an_invocation() {
    let valid = payload().to_string();
    let mut missing = response(valid.as_bytes().to_vec());
    missing.invocation = Default::default();
    assert!(Allowance::decode(missing).is_err());
    for invalid in [
        valid.replacen('{', "{\"version\":1,", 1),
        format!("{valid}\n"),
        "[1,true,99,100,5,0,10,25]".into(),
        valid.replace("25", "18446744073709551616"),
        "{".repeat(MAX_PAYLOAD + 1),
    ] {
        assert!(matches!(
            Allowance::decode(response(invalid.into_bytes())),
            Err(Error::Schema)
        ));
    }
}

#[test]
fn allowance_discards_remote_text_and_headers_even_on_combined_failures() {
    let mut rpc = connectrpc::ConnectError::resource_exhausted("unexpected");
    rpc.trailers_mut()
        .insert("x-test", "unexpected".parse().unwrap());
    let failure = HostError::CallCleanup {
        cause: Arc::new(rpc.into()),
        cleanup: Arc::new(connectrpc::ConnectError::unavailable("unexpected").into()),
    };
    let safe = Admission::default().action_error(failure);
    assert_eq!(safe.code(), connectrpc::ErrorCode::ResourceExhausted);
    assert!(!format!("{safe:?}").contains("unexpected"));
}

#[tokio::test]
async fn allowance_keeps_retry_after_for_both_accounts_across_window_release() {
    let platform = weft_storage::Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform)
        .await
        .unwrap()
        .with_clock(Arc::new(|| 1000));
    let accounts = [
        uuid::Uuid::now_v7().to_string(),
        uuid::Uuid::now_v7().to_string(),
    ];
    let mut admission = Admission::default();
    for account in &accounts {
        let calls = ProviderCalls::attach(&store, "space", "fixture", account, Default::default())
            .await
            .unwrap();
        assert!(
            calls
                .enter_window("host", "v1", "instance")
                .await
                .unwrap()
                .is_none()
        );
        admission.calls.push(calls);
    }
    admission.admit().unwrap();
    admission.dispatched();
    let mut refusal = connectrpc::ConnectError::resource_exhausted("quality_rate_limited");
    refusal
        .trailers_mut()
        .insert("retry-after", "71".parse().unwrap());
    let failure = admission.action_error(HostError::CallObservation {
        cause: Arc::new(refusal.into()),
        observation: Arc::new(HostError::Closed),
    });
    assert_eq!(failure.code(), connectrpc::ErrorCode::ResourceExhausted);
    assert!(admission.admit().is_err());
    admission.drain(Ok(())).await.unwrap();
    assert!(admission.calls.iter().all(|call| !call.has_open_window()));
    let reopened = ManagementStore::open(&platform)
        .await
        .unwrap()
        .with_clock(Arc::new(|| 1000));
    for account in &accounts {
        assert_eq!(
            reopened
                .check_account_hold("space", "fixture", account)
                .await
                .unwrap(),
            Some(71_000)
        );
    }
}
