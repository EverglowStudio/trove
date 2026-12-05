use serde_json::{Value, json};
use trove_browser_contract::{
    CredentialRefresh, Error,
    rules::{Declaration, MAX_CONTEXT_BYTES, MAX_RULE_BYTES, Material, MaterialValue},
};

mod support;
use support::{NOW, PROVIDERS, declaration, declaration_bytes, refresh, target};

fn cookie(provider: &str, origin: &str, value: &str) -> CredentialRefresh {
    refresh(
        provider,
        origin,
        json!({"cookie":value,"user_agent":"Synthetic UA"}),
        NOW,
    )
}

fn apply(
    provider: &str,
    previous: Option<Value>,
    refresh: &CredentialRefresh,
) -> Result<Value, Error> {
    let previous = previous.map(|v| serde_json::to_vec(&v).unwrap());
    let bytes = declaration(provider).validate().unwrap().apply_context(
        previous.as_deref(),
        refresh,
        NOW,
    )?;
    Ok(serde_json::from_slice(&bytes).unwrap())
}

#[test]
fn all_fixture_declarations_validate_and_hash_canonical_data() {
    for provider in PROVIDERS {
        let bytes = declaration_bytes(provider);
        let rule = Declaration::parse(&bytes).unwrap();
        assert_eq!(rule.provider, provider);
        let checked = rule.validate().unwrap();
        assert_eq!(checked.provider(), provider);
        assert_eq!(checked.collection(), &rule.collection);
        let reference = checked.rule_ref("fixture-artifact-v1").unwrap();
        assert_eq!(reference.declaration_digest.len(), 64);
        reference.validate().unwrap();
        let encoded = serde_json::to_value(&rule).unwrap();
        let compact = serde_json::to_vec(&encoded).unwrap();
        let pretty = serde_json::to_vec_pretty(&encoded).unwrap();
        assert_eq!(
            Declaration::parse(&compact)
                .unwrap()
                .rule_ref("fixture-artifact-v1")
                .unwrap(),
            reference
        );
        assert_eq!(
            Declaration::parse(&pretty)
                .unwrap()
                .rule_ref("fixture-artifact-v1")
                .unwrap(),
            reference
        );
        // serde_json's sorted object representation is the canonical digest input.
        assert_eq!(
            reference.declaration_digest,
            blake3::hash(&compact).to_hex().to_string()
        );
        let mut changed = rule.clone();
        changed
            .context
            .initial
            .insert("fixture".into(), json!(true));
        assert_ne!(changed.rule_ref("fixture-artifact-v1").unwrap(), reference);
    }
}

#[test]
fn a_new_cookie_provider_uses_only_a_declaration_and_the_same_contract() {
    let mut rule = declaration("trove.alpha");
    rule.provider = "trove.fixture-new-site".into();
    rule.collection.page_scopes.truncate(1);
    rule.collection.page_scopes[0].origin = "https://fixture.example".into();
    if let trove_browser_contract::rules::Collector::CookiesV1(params) =
        &mut rule.collection.collector
    {
        params.root = "fixture.example".into();
    }
    let mut fixed = target("trove.alpha", NOW + 300_000);
    fixed.provider = rule.provider.clone();
    fixed.rule_ref = rule.rule_ref("new-artifact").unwrap();
    fixed.collection = rule.collection.clone();
    let mut value = cookie(
        "trove.alpha",
        "https://fixture.example",
        "auth_token=fixture_token",
    );
    value.provider = rule.provider.clone();
    value.rule_ref = fixed.rule_ref.clone();
    value.validate_for(&fixed, NOW).unwrap();
    let context: Value =
        serde_json::from_slice(&rule.apply_context(None, &value, NOW).unwrap()).unwrap();
    assert_eq!(context["credentials"]["cookie"], "auth_token=fixture_token");
    assert_eq!(context["credentials"]["kind"], "session");
    let mut substituted = value.clone();
    substituted.rule_ref.artifact = "other-artifact".into();
    assert!(substituted.validate_for(&fixed, NOW).is_err());
    substituted = value.clone();
    substituted.rule_ref.declaration_digest = "0".repeat(64);
    assert!(substituted.validate_for(&fixed, NOW).is_err());
    assert!(rule.apply_context(None, &substituted, NOW).is_err());
    substituted = value;
    substituted.session_id = "33333333-3333-4333-8333-333333333333".into();
    assert!(substituted.validate_for(&fixed, NOW).is_err());
}

#[test]
fn strict_grammar_rejects_unknown_code_and_bounded_path_escape() {
    let original = serde_json::to_value(declaration("trove.alpha")).unwrap();
    let cases: [fn(&mut Value); 15] = [
        |v| v["collection"]["collector"]["capability"] = json!("script"),
        |v| v["collection"]["collector"]["parameters"]["script"] = json!("return document.cookie"),
        |v| v["collection"]["fields"][0]["source"] = json!({"kind":"selector","selector":"*"}),
        |v| v["collection"]["fields"][0]["id"] = json!("__proto__"),
        |v| v["collection"]["fields"][0]["id"] = json!("constructor"),
        |v| v["collection"]["page_scopes"][0]["origin"] = json!("https://*.example.com"),
        |v| v["collection"]["page_scopes"][0]["origin"] = json!("https://alpha.example:443"),
        |v| v["collection"]["fields"][1] = v["collection"]["fields"][0].clone(),
        |v| v["context"]["replace"][0]["path"] = json!(["route"]),
        |v| v["context"]["replace"][0]["path"] = json!(["credentials", "route"]),
        |v| v["context"]["replace"][0]["path"] = json!(["$.credentials"]),
        |v| v["context"]["replace"][0]["path"] = json!(["__proto__"]),
        |v| v["context"]["replace"][0]["value"] = json!({"kind":"expression","value":"eval()"}),
        |v| v["context"]["replace"][0]["value"] = json!({"kind":"constant","value":{"route":{}}}),
        |v| v["context"]["replace"][0]["value"] = json!({"kind":"field","id":"missing"}),
    ];
    for alter in cases {
        let mut value = original.clone();
        alter(&mut value);
        assert!(Declaration::parse(&serde_json::to_vec(&value).unwrap()).is_err());
    }
    let mut oversized = serde_json::to_vec(&original).unwrap();
    oversized.resize(MAX_RULE_BYTES, b' ');
    Declaration::parse(&oversized).unwrap();
    oversized.push(b' ');
    assert!(matches!(
        Declaration::parse(&oversized),
        Err(Error::Capacity)
    ));
}

#[test]
fn request_rules_reject_unbounded_and_noncanonical_urls_and_unknown_headers() {
    let original = serde_json::to_value(declaration("trove.headers")).unwrap();
    for path in [
        "/",
        "/*",
        "/api/?token=x",
        "/api/#fragment",
        "/api/ space",
        "/api/../",
        "/api/\\escape",
    ] {
        let mut rule = original.clone();
        rule["collection"]["collector"]["parameters"]["scope"]["path"] = json!(path);
        assert!(Declaration::parse(&serde_json::to_vec(&rule).unwrap()).is_err());
    }
    for name in [
        "Authorization",
        "set-cookie",
        "sec-session",
        "proxy-authorization",
        "x-forwarded-auth",
    ] {
        let mut rule = original.clone();
        rule["collection"]["collector"]["parameters"]["scope"]["required_headers"] = json!([name]);
        rule["collection"]["fields"][0]["source"]["name"] = json!(name);
        assert!(Declaration::parse(&serde_json::to_vec(&rule).unwrap()).is_err());
    }
    let mut rule = serde_json::to_value(declaration("trove.cookie-bound")).unwrap();
    rule["collection"]["fields"][0]["source"]["transform"] = json!("strip_bearer");
    assert!(Declaration::parse(&serde_json::to_vec(&rule).unwrap()).is_err());
}

#[test]
fn fields_scopes_and_materials_are_finite_and_typed() {
    let original = serde_json::to_value(declaration("trove.alpha")).unwrap();
    for (field, size) in [("fields", 17), ("page_scopes", 9)] {
        let mut rule = original.clone();
        let first = rule["collection"][field][0].clone();
        rule["collection"][field] = Value::Array(vec![first; size]);
        assert!(matches!(
            Declaration::parse(&serde_json::to_vec(&rule).unwrap()),
            Err(Error::Capacity)
        ));
    }
    let fixed = target("trove.alpha", NOW + 300_000);
    let value = cookie(
        "trove.alpha",
        "https://alpha.example",
        "auth_token=synthetic",
    );
    let mut duplicate = value.clone();
    duplicate.materials.push(value.materials[0].clone());
    assert!(matches!(
        duplicate.validate_for(&fixed, NOW),
        Err(Error::Duplicate)
    ));
    let mut unknown = value.clone();
    unknown.materials.push(Material {
        id: "unknown".into(),
        value: MaterialValue::Text("synthetic".into()),
    });
    assert!(unknown.validate_for(&fixed, NOW).is_err());
    let mut missing = value.clone();
    missing.materials.retain(|m| m.id != "cookie");
    assert!(missing.validate_for(&fixed, NOW).is_err());
    let mut wrong_kind = serde_json::to_value(&value).unwrap();
    wrong_kind["materials"][0]["value"] = json!({"kind":"object","value":{"cookie":"synthetic"}});
    assert!(serde_json::from_value::<CredentialRefresh>(wrong_kind).is_err());
    let mut too_many = value;
    too_many.materials = (0..17)
        .map(|i| Material {
            id: format!("field_{i}"),
            value: MaterialValue::Text("synthetic".into()),
        })
        .collect();
    assert!(matches!(
        too_many.validate_for(&fixed, NOW),
        Err(Error::Capacity)
    ));
}

#[test]
fn target_authorization_can_outlast_capture_but_capture_cannot_outlast_target() {
    let fixed = target("trove.alpha", NOW + 600_000);
    fixed.validate(NOW).unwrap();
    fixed.validate(NOW + 310_000).unwrap();
    let value = cookie(
        "trove.alpha",
        "https://alpha.example",
        "auth_token=synthetic",
    );
    value.validate_for(&fixed, NOW).unwrap();
    let mut shorter = fixed;
    shorter.expires_at_ms = value.expires_at_ms - 1;
    assert_eq!(value.validate_for(&shorter, NOW), Err(Error::Expired));
    let mut too_long = value;
    too_long.expires_at_ms = NOW + 300_001;
    assert_eq!(too_long.validate(NOW), Err(Error::Expired));
}

#[test]
fn cookie_context_preserves_existing_settings_and_honors_allow_anonymous() {
    for (provider, origin, value) in [
        (
            "trove.alpha",
            "https://alpha.example",
            "auth_token=synthetic",
        ),
        (
            "trove.beta",
            "https://creator.beta.example",
            "BETA_SESS=synthetic",
        ),
        (
            "trove.gamma",
            "https://www.gamma.example",
            "session_id=synthetic",
        ),
    ] {
        let refresh = cookie(provider, origin, value);
        let before = json!({"version":1,"credentials":{"kind":"session","cookie":"old","user_agent":null},
            "route":{"original":"unchanged"},"filters":{"drm":"preserve"}});
        let after = apply(provider, Some(before.clone()), &refresh).unwrap();
        assert_eq!(after["route"], before["route"]);
        assert_eq!(after["filters"], before["filters"]);
        assert_eq!(
            after["credentials"],
            json!({"kind":"session","cookie":value,"user_agent":"Synthetic UA"})
        );
        apply(provider, None, &refresh).unwrap();
        for invalid in [
            json!({}),
            json!({"version":1}),
            json!({"version":2}),
            json!({"version":1,"credentials":{"kind":"session","cookie":"old","unknown":true}}),
            json!({"version":1,"credentials":{"kind":"anonymous","cookie":"old"}}),
        ] {
            assert!(apply(provider, Some(invalid), &refresh).is_err());
        }
        let anonymous = apply(
            provider,
            Some(json!({"version":1,"credentials":{"kind":"anonymous"}})),
            &refresh,
        );
        assert_eq!(anonymous.is_ok(), provider == "trove.beta");
    }
    let mut refresh = cookie(
        "trove.alpha",
        "https://alpha.example",
        "auth_token=synthetic",
    );
    refresh.materials.retain(|m| m.id != "user_agent");
    assert_eq!(
        apply("trove.alpha", None, &refresh).unwrap()["credentials"]["user_agent"],
        Value::Null
    );
}

#[test]
fn flat_cookie_origins_and_multi_origin_site_preserve_the_original_scope() {
    let flat_refresh = cookie(
        "trove.flat-api",
        "https://flat.example",
        "uid=123; uid_sig=synthetic",
    );
    let mut previous = json!({"version":1,"unchanged":"keep","api_origin":"https://flat.example/"});
    let after = apply("trove.flat-api", Some(previous.clone()), &flat_refresh).unwrap();
    assert_eq!(after["api_origin"], previous["api_origin"]);
    assert_eq!(after["cookie"], "uid=123; uid_sig=synthetic");
    assert_eq!(after["unchanged"], "keep");
    previous["api_origin"] = json!("https://evil.invalid");
    assert!(apply("trove.flat-api", Some(previous), &flat_refresh).is_err());
    assert!(
        apply(
            "trove.flat-api",
            Some(json!({"version":1,"credentials":{}})),
            &flat_refresh
        )
        .is_err()
    );
    let refresh = cookie(
        "trove.multi-origin",
        "https://mirror.example",
        "member_id=1; pass_hash=synthetic",
    );
    let after = apply(
        "trove.multi-origin",
        Some(json!({"version":1,"site":"https://mirror.example/"})),
        &refresh,
    )
    .unwrap();
    assert_eq!(after["site"], "https://mirror.example/");
    assert_eq!(
        apply("trove.multi-origin", None, &refresh).unwrap()["site"],
        "https://mirror.example"
    );
    assert!(
        apply(
            "trove.multi-origin",
            Some(json!({"version":1,"site":"https://primary.example"})),
            &refresh
        )
        .is_err()
    );
}

#[test]
fn dynamic_context_keeps_optional_nulls_signing_rules_and_browser_mode() {
    let headers = refresh(
        "trove.headers",
        "https://headers.example",
        json!({"authorization":"Token synthetic","user_agent":"Synthetic UA"}),
        NOW,
    );
    let mapped = apply("trove.headers", None, &headers).unwrap();
    assert_eq!(
        mapped["credentials"],
        json!({"authorization":"Token synthetic","cookie":null,"client_data":null})
    );
    assert!(
        apply(
            "trove.headers",
            Some(json!({"version":1,"api_origin":"https://evil.invalid"})),
            &headers
        )
        .is_err()
    );
    let identity = refresh(
        "trove.identity",
        "https://identity.example",
        json!({"account_id":"9007199254740993","auth_token":"synthetic","client_id":"client","session_id":"session","check_key":"check","user_agent":"Synthetic UA"}),
        NOW,
    );
    assert_eq!(
        apply("trove.identity", None, &identity).unwrap()["credentials"]["account_id"],
        "9007199254740993"
    );
    assert!(
        apply(
            "trove.identity",
            Some(json!({"version":1,"api_base":"https://evil.invalid"})),
            &identity
        )
        .is_err()
    );
    let bound_material = json!({"cookie":"auth_id=123; aux=synthetic","auth_id":"123","x_bc":"bc","app_token":"app","x_rev":"rev","user_agent":"Synthetic UA"});
    let bound = refresh(
        "trove.cookie-bound",
        "https://bound.example",
        bound_material.clone(),
        NOW,
    );
    assert_eq!(
        apply("trove.cookie-bound", None, &bound).unwrap(),
        json!({
            "version":1,
            "rule_source":{
                "url":"https://rules.bound.example/signing.json",
                "time_unit":"milliseconds",
                "user_id_mode":"session"
            },
            "credentials":bound_material.clone()
        })
    );
    for signing in ["rules", "rule_source"] {
        let mut before = json!({"version":1,"drm":{"existing":true}});
        before[signing] = json!({"preserved":true});
        let mut expected = before.clone();
        expected["credentials"] = bound_material.clone();
        assert_eq!(
            apply("trove.cookie-bound", Some(before), &bound).unwrap(),
            expected
        );
    }
    for before in [
        Some(json!({"version":1})),
        Some(json!({"version":1,"rules":{},"rule_source":{}})),
        Some(json!({"version":1,"rules":null,"rule_source":null})),
        Some(json!({"version":1,"rules":{},"api_base":"https://evil.invalid"})),
    ] {
        assert!(apply("trove.cookie-bound", before, &bound).is_err());
    }
    let bearer = refresh(
        "trove.bearer",
        "https://bearer.example",
        json!({"device_id":"device","access_token":"token","captcha_token":"captcha","user_agent":"Synthetic UA"}),
        NOW,
    );
    assert_eq!(
        apply("trove.bearer", None, &bearer).unwrap()["credentials"]["kind"],
        "browser"
    );
    for previous in [
        json!({"version":1,"credentials":{"kind":"password"}}),
        json!({"version":1,"credentials":{"kind":"token"}}),
        json!({"version":1,"auth_base":"https://evil.invalid"}),
        json!({"version":1,"api_base":"https://evil.invalid"}),
    ] {
        assert!(apply("trove.bearer", Some(previous), &bearer).is_err());
    }
}

#[test]
fn context_input_and_output_budgets_fail_without_echoing_secrets() {
    let value = cookie(
        "trove.alpha",
        "https://alpha.example",
        "auth_token=synthetic",
    );
    let rule = declaration("trove.alpha");
    let mut bytes = vec![b' '; MAX_CONTEXT_BYTES + 1];
    assert!(matches!(
        rule.apply_context(Some(&bytes), &value, NOW),
        Err(Error::Capacity)
    ));
    let base = json!({"version":1,"credentials":{"kind":"session","cookie":"x"},"other":"a".repeat(MAX_CONTEXT_BYTES-150)});
    bytes = serde_json::to_vec(&base).unwrap();
    assert!(bytes.len() < MAX_CONTEXT_BYTES);
    let mut large = value;
    *support::text_mut(&mut large, "user_agent") = "u".repeat(1024);
    let error = rule.apply_context(Some(&bytes), &large, NOW).err().unwrap();
    assert_eq!(error, Error::Capacity);
    assert!(!error.to_string().contains("synthetic"));
}

#[test]
fn capture_is_revalidated_when_applying_context_after_waiting_for_cas() {
    let capture = json!({"version":1,"capture_id":support::ID,"provider":"session","captured_at_ms":NOW,"expires_at_ms":NOW+60_000,
        "page":{"url":"https://www.session.example/","title":"synthetic session","source_key":null,"headers":{"origin":"https://www.session.example","values":[{"name":"authorization","value":"Bearer synthetic"},{"name":"user-agent","value":"Synthetic UA"}]}},"media":[]});
    let value = refresh(
        "trove.session",
        "https://www.session.example",
        json!({"capture":capture,"secret":"0123456789abcdef"}),
        NOW,
    );
    let rule = declaration("trove.session").validate().unwrap();
    let after: Value =
        serde_json::from_slice(&rule.apply_context(None, &value, NOW).unwrap()).unwrap();
    assert_eq!(
        after,
        json!({"browser":{"version":1,"capture":capture},"secret":"0123456789abcdef"})
    );
    assert!(matches!(
        rule.apply_context(None, &value, NOW + 60_000),
        Err(Error::Expired)
    ));
    assert!(
        rule.apply_context(Some(br#"{"version":1}"#), &value, NOW)
            .is_err()
    );
}

#[test]
fn per_page_scope_required_and_forbidden_cookie_rules_enforce_origin_isolation() {
    let mut raw = support::declaration_json("trove.multi-origin");
    // Only the mirror origin requires `gate_token` and forbids `"placeholder"` / `"deleted"`.
    raw["collection"]["page_scopes"][1]["required_cookies"] = json!(["gate_token"]);
    raw["collection"]["page_scopes"][1]["forbidden_cookie_values"] = json!([
        {"name": "gate_token", "values": ["placeholder", "deleted"]}
    ]);
    let rule = Declaration::parse(&serde_json::to_vec(&raw).unwrap())
        .unwrap()
        .validate()
        .unwrap();
    let rule_ref = rule.rule_ref("fixture-artifact-v1").unwrap();
    let mut target = support::target("trove.multi-origin", NOW + 300_000);
    target.rule_ref = rule_ref.clone();
    target.collection = rule.collection().clone();

    let make_refresh = |origin: &str, cookie_header: &str| {
        let mut r = support::refresh(
            "trove.multi-origin",
            origin,
            json!({"cookie": cookie_header, "user_agent": "Synthetic UA"}),
            NOW,
        );
        r.rule_ref = rule_ref.clone();
        r
    };

    // Sibling origin https://primary.example is completely unaffected by mirror's extra rules.
    make_refresh("https://primary.example", "member_id=1; pass_hash=ok")
        .validate_for(&target, NOW)
        .unwrap();
    make_refresh(
        "https://primary.example",
        "member_id=1; pass_hash=ok; gate_token=placeholder",
    )
    .validate_for(&target, NOW)
    .unwrap();

    // https://mirror.example requires gate_token and rejects forbidden values & duplicates.
    assert_eq!(
        make_refresh("https://mirror.example", "member_id=1; pass_hash=ok")
            .validate_for(&target, NOW),
        Err(Error::HeaderScope)
    );
    for bad in [
        "member_id=1; pass_hash=ok; gate_token=placeholder",
        "member_id=1; pass_hash=ok; gate_token=deleted",
        "member_id=1; pass_hash=ok; gate_token=valid; gate_token=other",
    ] {
        assert_eq!(
            make_refresh("https://mirror.example", bad).validate_for(&target, NOW),
            Err(Error::HeaderScope)
        );
    }
    let valid_mirror = make_refresh(
        "https://mirror.example",
        "member_id=1; pass_hash=ok; gate_token=valid_hex_token",
    );
    valid_mirror.validate_for(&target, NOW).unwrap();
    let applied: Value =
        serde_json::from_slice(&rule.apply_context(None, &valid_mirror, NOW).unwrap()).unwrap();
    assert_eq!(applied["site"], "https://mirror.example");
    assert_eq!(
        applied["cookie"],
        "member_id=1; pass_hash=ok; gate_token=valid_hex_token"
    );

    // Invalid scope cookie rules fail closed at Declaration::parse time.
    let mut bad_allowlist = support::declaration_json("trove.alpha");
    bad_allowlist["collection"]["page_scopes"][0]["required_cookies"] = json!(["not_in_allowed"]);
    assert_eq!(
        Declaration::parse(&serde_json::to_vec(&bad_allowlist).unwrap()).err(),
        Some(Error::Invalid)
    );

    let mut bad_empty_values = raw.clone();
    bad_empty_values["collection"]["page_scopes"][1]["forbidden_cookie_values"] =
        json!([{"name": "gate_token", "values": []}]);
    assert_eq!(
        Declaration::parse(&serde_json::to_vec(&bad_empty_values).unwrap()).err(),
        Some(Error::Capacity)
    );

    let mut bad_no_cookie_field = support::declaration_json("trove.bearer");
    bad_no_cookie_field["collection"]["page_scopes"][0]["required_cookies"] = json!(["gate"]);
    assert_eq!(
        Declaration::parse(&serde_json::to_vec(&bad_no_cookie_field).unwrap()).err(),
        Some(Error::Invalid)
    );
}

#[test]
fn scope_required_cookies_enforces_optional_cookie_field_and_prefers_most_specific_subdomain() {
    // 1) Optional cookie field (e.g. request_headers_v1) CANNOT be omitted on a scope with required_cookies,
    //    while remaining optional on sibling scopes without required_cookies.
    let mut headers_raw = support::declaration_json("trove.headers");
    headers_raw["collection"]["page_scopes"] = json!([
        {"origin": "https://headers.example", "include_subdomains": false},
        {
            "origin": "https://strict.headers.example",
            "include_subdomains": false,
            "required_cookies": ["gate"]
        }
    ]);
    let headers_rule = Declaration::parse(&serde_json::to_vec(&headers_raw).unwrap())
        .unwrap()
        .validate()
        .unwrap();
    let headers_ref = headers_rule.rule_ref("fixture-artifact-v1").unwrap();
    let mut headers_target = support::target("trove.headers", NOW + 300_000);
    headers_target.rule_ref = headers_ref.clone();
    headers_target.collection = headers_rule.collection().clone();

    let mut sibling_ok = support::refresh(
        "trove.headers",
        "https://headers.example",
        json!({"authorization": "Token synthetic", "user_agent": "Synthetic UA"}),
        NOW,
    );
    sibling_ok.rule_ref = headers_ref.clone();
    sibling_ok.validate_for(&headers_target, NOW).unwrap();

    let mut strict_omitted = support::refresh(
        "trove.headers",
        "https://strict.headers.example",
        json!({"authorization": "Token synthetic", "user_agent": "Synthetic UA"}),
        NOW,
    );
    strict_omitted.rule_ref = headers_ref.clone();
    assert_eq!(
        strict_omitted.validate_for(&headers_target, NOW),
        Err(Error::Invalid)
    );

    let mut strict_present = support::refresh(
        "trove.headers",
        "https://strict.headers.example",
        json!({"authorization": "Token synthetic", "cookie": "gate=ok", "user_agent": "Synthetic UA"}),
        NOW,
    );
    strict_present.rule_ref = headers_ref;
    strict_present.validate_for(&headers_target, NOW).unwrap();

    // 2) Overlapping include_subdomains scopes resolve unambiguously to the most specific suffix
    //    regardless of declaration array order.
    let mut overlap_raw = support::declaration_json("trove.multi-origin");
    overlap_raw["collection"]["page_scopes"] = json!([
        {"origin": "https://primary.example", "include_subdomains": true},
        {
            "origin": "https://vip.primary.example",
            "include_subdomains": true,
            "required_cookies": ["vip_pass"]
        }
    ]);
    let overlap = Declaration::parse(&serde_json::to_vec(&overlap_raw).unwrap())
        .unwrap()
        .validate()
        .unwrap();
    let matched = overlap
        .collection()
        .matching_scope("https://edge.vip.primary.example")
        .unwrap();
    assert_eq!(matched.origin, "https://vip.primary.example");
    assert_eq!(matched.required_cookies, vec!["vip_pass"]);
}
