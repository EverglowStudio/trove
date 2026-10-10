use serde_json::json;
use trove_browser_contract::{
    CredentialRefresh, CredentialRefreshCode, CredentialRefreshOutcome, CredentialRefreshReceipt,
    CredentialTarget, Error,
    credential::{MAX_COOKIE_BYTES, MAX_CREDENTIAL_BYTES, MAX_SAFE_INTEGER, MAX_USER_AGENT_BYTES},
};

mod support;
use support::{check, text as material_text, text_mut as material_text_mut};

fn target() -> CredentialTarget {
    support::target("trove.alpha", 300_000)
}

fn request() -> CredentialRefresh {
    support::refresh(
        "trove.alpha",
        "https://alpha.example",
        json!({
        "cookie":"auth_token=synthetic_auth_only; ct0=synthetic_csrf_only",
        "user_agent":"Synthetic browser/1.0"}),
        1_000,
    )
}

#[test]
fn wire_fields_round_trip_without_replacing_full_u64_revisions_with_numbers() {
    let mut fixed = target();
    fixed.account_revision = u64::MAX.to_string();
    fixed.credential_revision = u64::MAX.to_string();
    fixed.validate(2_000).unwrap();
    let encoded = serde_json::to_value(&fixed).unwrap();
    assert_eq!(encoded.as_object().unwrap().len(), 12);
    assert_eq!(encoded["account_revision"], json!("18446744073709551615"));
    assert_eq!(
        encoded["credential_revision"],
        json!("18446744073709551615")
    );
    assert_eq!(
        serde_json::from_value::<CredentialTarget>(encoded).unwrap(),
        fixed
    );
    let refresh = request();
    check(&refresh, 2_000).unwrap();
    let bytes = refresh.encode(2_000).unwrap();
    let decoded = CredentialRefresh::parse(&bytes, 2_000).unwrap();
    assert_eq!(
        material_text(&decoded, "cookie"),
        material_text(&refresh, "cookie")
    );
    assert_eq!(
        serde_json::to_value(decoded)
            .unwrap()
            .as_object()
            .unwrap()
            .len(),
        9
    );
}

#[test]
fn revisions_and_fixed_target_are_checked_without_truncation_or_aliases() {
    for bad in [
        "",
        "00",
        "01",
        "-1",
        "+1",
        " 1",
        "1.0",
        "1e3",
        "18446744073709551616",
    ] {
        let mut fixed = target();
        fixed.credential_revision = bad.into();
        assert_eq!(fixed.validate(2_000), Err(Error::Invalid));
        fixed.account_revision = bad.into();
        fixed.credential_revision = "0".into();
        assert_eq!(fixed.validate(2_000), Err(Error::Invalid));
    }
    let mut fixed = target();
    fixed.account_revision = "0".into();
    assert_eq!(fixed.validate(2_000), Err(Error::Invalid));
    fixed = target();
    fixed.provider = "trove.other".into();
    assert_eq!(fixed.validate(2_000), Err(Error::Invalid));
    fixed = target();
    fixed.session_id = "not-a-uuid".into();
    assert_eq!(fixed.validate(2_000), Err(Error::Invalid));
    fixed = target();
    fixed.account_label.push('\n');
    assert_eq!(fixed.validate(2_000), Err(Error::Invalid));
    fixed = target();
    fixed.expires_at_ms = MAX_SAFE_INTEGER + 1;
    assert_eq!(fixed.validate(2_000), Err(Error::Expired));
    assert_eq!(target().validate(300_000), Err(Error::Expired));
}

#[test]
fn freshness_matches_the_existing_window_and_javascript_safe_integer_boundary() {
    let mut value = request();
    value.expires_at_ms = value.captured_at_ms + 300_000;
    value.validate(2_000).unwrap();
    value.expires_at_ms += 1;
    assert_eq!(value.validate(2_000), Err(Error::Expired));
    value = request();
    assert_eq!(value.validate(value.expires_at_ms), Err(Error::Expired));
    value.captured_at_ms = 32_001;
    assert_eq!(value.validate(2_000), Err(Error::Expired));
    value.captured_at_ms = 32_000;
    value.validate(2_000).unwrap();
    value.expires_at_ms = value.captured_at_ms;
    assert_eq!(value.validate(2_000), Err(Error::Expired));
    value.captured_at_ms = MAX_SAFE_INTEGER - 1;
    value.expires_at_ms = MAX_SAFE_INTEGER;
    value.validate(MAX_SAFE_INTEGER - 1).unwrap();
    value.expires_at_ms += 1;
    assert_eq!(value.validate(MAX_SAFE_INTEGER - 1), Err(Error::Expired));
}

#[test]
fn only_declared_origins_and_required_allowlisted_cookie_names_are_accepted() {
    for origin in ["https://alpha.example", "https://alt-alpha.example"] {
        let mut value = request();
        value.origin = origin.into();
        check(&value, 2_000).unwrap();
    }
    for origin in [
        "http://alpha.example",
        "https://alpha.example/",
        "https://alpha.example:443",
        "https://api.alpha.example",
        "https://alpha.example.evil.invalid",
    ] {
        let mut value = request();
        value.origin = origin.into();
        assert_eq!(check(&value, 2_000), Err(Error::HeaderScope));
    }
    for cookie in [
        "auth_token=a",
        "ct0=b; auth_token=a",
        "auth_token=Az09_-; ct0=b",
    ] {
        let mut value = request();
        *material_text_mut(&mut value, "cookie") = cookie.into();
        check(&value, 2_000).unwrap();
    }
    for cookie in [
        "ct0=a",
        "auth_token=",
        "auth_token=a; auth_token=b",
        "auth_token=a; ct0=b; ct0=c",
        "auth_token=a; other=b",
        "Auth_token=a",
        "auth_token=a=b",
        "auth_token=a/b",
        "auth_token=a+b",
        "auth_token=a b",
        "auth_token=é",
        "auth_token=a;",
    ] {
        let mut value = request();
        *material_text_mut(&mut value, "cookie") = cookie.into();
        assert_eq!(check(&value, 2_000), Err(Error::HeaderScope));
    }
    let mut value = request();
    *material_text_mut(&mut value, "cookie") =
        format!("auth_token={}; ct0={}", "a".repeat(1024), "b".repeat(1024));
    check(&value, 2_000).unwrap();
    material_text_mut(&mut value, "cookie").push('b');
    assert_eq!(check(&value, 2_000), Err(Error::HeaderScope));
}

#[test]
fn header_controls_and_every_wire_budget_fail_without_echoing_values() {
    let mut value = request();
    *material_text_mut(&mut value, "user_agent") = "A".repeat(MAX_USER_AGENT_BYTES);
    check(&value, 2_000).unwrap();
    material_text_mut(&mut value, "user_agent").push('A');
    assert_eq!(check(&value, 2_000), Err(Error::Capacity));
    value = request();
    *material_text_mut(&mut value, "cookie") = "a".repeat(MAX_COOKIE_BYTES + 1);
    assert_eq!(check(&value, 2_000), Err(Error::Capacity));
    for control in ['\r', '\n', '\t', '\0', '\u{007f}', '\u{0085}'] {
        let mut value = request();
        material_text_mut(&mut value, "user_agent").push(control);
        let error = check(&value, 2_000).err().unwrap();
        assert!(!error.to_string().contains("Synthetic"));
        value = request();
        material_text_mut(&mut value, "cookie").push(control);
        let error = check(&value, 2_000).err().unwrap();
        assert!(!error.to_string().contains("synthetic_auth_only"));
    }
    value = request();
    material_text_mut(&mut value, "user_agent").clear();
    assert_eq!(check(&value, 2_000), Err(Error::Invalid));
    let mut bytes = request().encode(2_000).unwrap();
    bytes.resize(MAX_CREDENTIAL_BYTES, b' ');
    CredentialRefresh::parse(&bytes, 2_000).unwrap();
    bytes.push(b' ');
    assert!(matches!(
        CredentialRefresh::parse(&bytes, 2_000),
        Err(Error::Capacity)
    ));
}

#[test]
fn wrong_shapes_and_unknown_fields_cannot_sneak_target_selection_into_a_refresh() {
    let original = serde_json::to_value(request()).unwrap();
    for (field, bad) in [
        ("account_id", json!(target().account_id)),
        ("captured_at_ms", json!(-1)),
        ("expires_at_ms", json!(1.5)),
        ("request_id", json!(7)),
        (
            "materials",
            json!([{"id":"cookie","value":{"kind":"text"}}]),
        ),
        ("session", json!({"cookie":"auth_token=a"})),
    ] {
        let mut value = original.clone();
        value[field] = bad;
        let bytes = serde_json::to_vec(&value).unwrap();
        assert!(matches!(
            CredentialRefresh::parse(&bytes, 2_000),
            Err(Error::Invalid)
        ));
    }
    let mut value = original.clone();
    value["materials"][0]["value"]["other"] = json!("synthetic_not_allowed");
    assert!(matches!(
        CredentialRefresh::parse(&serde_json::to_vec(&value).unwrap(), 2_000),
        Err(Error::Invalid)
    ));
    value = original;
    value["version"] = json!(2);
    assert!(matches!(
        CredentialRefresh::parse(&serde_json::to_vec(&value).unwrap(), 2_000),
        Err(Error::Version)
    ));
    let mut fixed = serde_json::to_value(target()).unwrap();
    fixed["credential_revision"] = json!(1);
    assert!(serde_json::from_value::<CredentialTarget>(fixed).is_err());
}

#[test]
fn only_terminal_outcomes_with_the_exact_next_revision_can_finish() {
    use CredentialRefreshOutcome::*;
    for outcome in [
        Accepted,
        Writing,
        Updated {
            credential_revision: "9".into(),
        },
        Updated {
            credential_revision: "11".into(),
        },
        Updated {
            credential_revision: "010".into(),
        },
    ] {
        assert_eq!(outcome.validate_finish("9"), Err(Error::Invalid));
    }
    Updated {
        credential_revision: "10".into(),
    }
    .validate_finish("9")
    .unwrap();
    Updated {
        credential_revision: u64::MAX.to_string(),
    }
    .validate_finish(&(u64::MAX - 1).to_string())
    .unwrap();
    assert_eq!(
        Updated {
            credential_revision: "0".into()
        }
        .validate_finish(&u64::MAX.to_string()),
        Err(Error::Invalid)
    );
    for outcome in [
        Rejected {
            code: CredentialRefreshCode::Conflict,
        },
        Unconfirmed {
            code: CredentialRefreshCode::Unavailable,
        },
        Cancelled,
    ] {
        outcome.validate_finish("9").unwrap();
    }
}

#[test]
fn receipt_fields_and_fixed_error_codes_are_sanitized_and_exact() {
    use CredentialRefreshCode::*;
    let codes = [
        InvalidArgument,
        NotFound,
        PermissionDenied,
        ResourceExhausted,
        FailedPrecondition,
        Conflict,
        Canceled,
        DeadlineExceeded,
        Unavailable,
        Unauthenticated,
        DataLoss,
        Internal,
        Unknown,
    ];
    let names = [
        "invalid_argument",
        "not_found",
        "permission_denied",
        "resource_exhausted",
        "failed_precondition",
        "conflict",
        "canceled",
        "deadline_exceeded",
        "unavailable",
        "unauthenticated",
        "data_loss",
        "internal",
        "unknown",
    ];
    for (code, name) in codes.into_iter().zip(names) {
        assert_eq!(serde_json::to_value(code).unwrap(), json!(name));
    }
    let receipt = CredentialRefreshReceipt {
        version: 1,
        request_id: request().request_id,
        session_id: target().session_id,
        expires_at_ms: target().expires_at_ms,
        outcome: CredentialRefreshOutcome::Unconfirmed { code: Unavailable },
    };
    let value = serde_json::to_value(&receipt).unwrap();
    assert_eq!(value.as_object().unwrap().len(), 5);
    assert_eq!(
        value["outcome"],
        json!({"state":"unconfirmed","code":"unavailable"})
    );
    assert_eq!(
        serde_json::from_value::<CredentialRefreshReceipt>(value.clone()).unwrap(),
        receipt
    );
    for secret in [
        "cookie",
        "user_agent",
        "synthetic_auth_only",
        "synthetic_csrf_only",
    ] {
        assert!(!value.to_string().contains(secret));
        assert!(!format!("{receipt:?}").contains(secret));
    }
    assert_eq!(
        serde_json::to_value(CredentialRefreshOutcome::Cancelled).unwrap(),
        json!({"state":"cancelled"})
    );
    for value in [
        json!({"state":"authenticated"}),
        json!({"state":"rejected","code":"synthetic_secret"}),
        json!({"state":"updated","credential_revision":10}),
        json!({"state":"unconfirmed","code":"unknown","cookie":"synthetic_secret"}),
    ] {
        assert!(serde_json::from_value::<CredentialRefreshOutcome>(value).is_err());
    }
}

#[test]
fn subdomain_and_exact_cookie_providers_keep_complete_scoped_session_headers_without_claiming_identity()
 {
    for (provider, origin, required) in [
        ("trove.beta", "https://creator.beta.example", "BETA_SESS"),
        ("trove.gamma", "https://www.gamma.example", "session_id"),
    ] {
        let fixed = support::target(provider, 300_000);
        fixed.validate(2_000).unwrap();
        let mut refresh = support::refresh(
            provider,
            origin,
            json!({"cookie":"synthetic=placeholder", "user_agent":"Synthetic browser/1.0"}),
            1_000,
        );
        *material_text_mut(&mut refresh, "cookie") = format!(
            "{required}=synthetic%3Dsession; cf_clearance=synthetic-clearance; browser_flags={{\"enabled\":true,\"group\":\"fixture\"}}"
        );
        check(&refresh, 2_000).unwrap();
        let encoded = refresh.encode(2_000).unwrap();
        let decoded = CredentialRefresh::parse(&encoded, 2_000).unwrap();
        check(&decoded, 2_000).unwrap();
        assert_eq!(
            material_text(&decoded, "cookie"),
            material_text(&refresh, "cookie")
        );
        for cookie in [
            "cf_clearance=synthetic".into(),
            format!("{required}="),
            format!("{required}=one; {required}=two"),
            format!("{required}=contains,comma"),
            format!("{required}=synthetic; unsafe=back\\slash"),
            format!("{required}=synthetic; unsafe=has space"),
            format!("{required}=synthetic\r\nInjected: value"),
        ] {
            *material_text_mut(&mut refresh, "cookie") = cookie;
            assert!(check(&refresh, 2_000).is_err());
        }
        *material_text_mut(&mut refresh, "cookie") = format!("{required}=synthetic");
        for bad_origin in [
            "https://alpha.example",
            "http://www.gamma.example",
            "https://beta.example.evil.invalid",
            "https://www.gamma.example:8443",
        ] {
            refresh.origin = bad_origin.into();
            assert_eq!(check(&refresh, 2_000), Err(Error::HeaderScope));
        }
    }
}

#[test]
fn auxiliary_duplicates_keep_browser_order_and_count_as_individual_pairs() {
    for (provider, origin, required) in [
        ("trove.beta", "https://creator.beta.example", "BETA_SESS"),
        ("trove.gamma", "https://www.gamma.example", "session_id"),
    ] {
        let mut refresh = support::refresh(
            provider,
            origin,
            json!({"cookie":"synthetic=placeholder", "user_agent":"Synthetic browser/1.0"}),
            1_000,
        );
        let mut cookies = vec![format!("{required}=synthetic")];
        cookies.extend((0..127).map(|index| format!("auxiliary={index}")));
        let original = cookies.join("; ");
        *material_text_mut(&mut refresh, "cookie") = original.clone();
        check(&refresh, 2_000).unwrap();
        let encoded = refresh.encode(2_000).unwrap();
        let decoded = CredentialRefresh::parse(&encoded, 2_000).unwrap();
        check(&decoded, 2_000).unwrap();
        assert_eq!(material_text(&decoded, "cookie"), original);
        material_text_mut(&mut refresh, "cookie").push_str("; auxiliary=overflow");
        assert_eq!(check(&refresh, 2_000), Err(Error::HeaderScope));
        *material_text_mut(&mut refresh, "cookie") =
            format!("{required}=synthetic; auxiliary=first; {required}=second");
        assert_eq!(check(&refresh, 2_000), Err(Error::HeaderScope));
    }
}
