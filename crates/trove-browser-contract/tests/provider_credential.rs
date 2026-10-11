use serde_json::{Value, json};
use trove_browser_contract::{
    CredentialRefresh,
    rules::{Material, MaterialValue},
};

mod support;
use support::{ID, NOW, check, declaration};

fn refresh(provider: &str, origin: &str, fields: Value) -> CredentialRefresh {
    support::refresh(provider, origin, fields, NOW)
}

fn dynamic() -> Vec<(&'static str, &'static str, Value)> {
    vec![
        (
            "trove.headers",
            "https://headers.example",
            json!({"authorization":"Token token=synthetic", "cookie":null, "client_data":null, "user_agent":"Synthetic UA"}),
        ),
        (
            "trove.identity",
            "https://identity.example",
            json!({"account_id":"9007199254740993", "auth_token":"synthetic", "client_id":"synthetic-client", "session_id":"synthetic-session", "check_key":"synthetic-check", "user_agent":"Synthetic UA"}),
        ),
        (
            "trove.cookie-bound",
            "https://bound.example",
            json!({"cookie":"auth_id=123; aux=synthetic", "auth_id":"123", "x_bc":"synthetic-bc", "app_token":"synthetic-app", "x_rev":"synthetic-rev", "user_agent":"Synthetic UA"}),
        ),
        (
            "trove.bearer",
            "https://bearer.example",
            json!({"device_id":"synthetic-device", "access_token":"synthetic-access", "captcha_token":"synthetic-captcha", "user_agent":"Synthetic UA"}),
        ),
    ]
}

#[test]
fn cookie_providers_require_the_actual_fields_and_only_official_selected_origins() {
    for (provider, origin, cookie) in [
        (
            "trove.flat-api",
            "https://flat.example",
            "uid=123; uid_sig=synthetic",
        ),
        (
            "trove.multi-origin",
            "https://primary.example",
            "member_id=123; pass_hash=synthetic",
        ),
        (
            "trove.multi-origin",
            "https://mirror.example",
            "member_id=123; pass_hash=synthetic; aux=synthetic",
        ),
    ] {
        let value = refresh(
            provider,
            origin,
            json!({"cookie":cookie,"user_agent":"Synthetic UA"}),
        );
        check(&value, NOW).unwrap();
        let rule = declaration(provider);
        for bad in [
            format!("{origin}.evil.invalid"),
            format!("{origin}:8443"),
            origin.replace("https:", "http:"),
            format!("{origin}/path"),
        ] {
            assert!(rule.collection.validate_origin(&bad).is_err());
        }
        assert!(
            check(
                &refresh(
                    provider,
                    origin,
                    json!({"cookie":"aux=synthetic","user_agent":"Synthetic UA"})
                ),
                NOW
            )
            .is_err()
        );
    }
}

#[test]
fn typed_material_roundtrips_and_rejects_cross_provider_or_extra_fields() {
    for (provider, origin, fields) in dynamic() {
        let value = refresh(provider, origin, fields.clone());
        check(&value, NOW).unwrap();
        let decoded = CredentialRefresh::parse(&value.encode(NOW).unwrap(), NOW).unwrap();
        check(&decoded, NOW).unwrap();
        assert_eq!(
            serde_json::to_value(&decoded.materials).unwrap(),
            serde_json::to_value(&value.materials).unwrap()
        );
        assert!(
            serde_json::from_value::<MaterialValue>(
                json!({"kind":"text","value":{"token":"synthetic"}})
            )
            .is_err()
        );
        assert!(
            serde_json::from_value::<MaterialValue>(
                json!({"kind":"text","value":"synthetic","script":"arbitrary"})
            )
            .is_err()
        );
        let mut extra = value.clone();
        extra.materials.push(Material {
            id: "arbitrary_provider_json".into(),
            value: MaterialValue::Text("synthetic".into()),
        });
        assert!(check(&extra, NOW).is_err());
        let mut wrong = value.clone();
        wrong.provider = "trove.gamma".into();
        wrong.origin = "https://www.gamma.example".into();
        assert!(check(&wrong, NOW).is_err());
        let mut oversized = fields;
        oversized["user_agent"] = json!("u".repeat(1025));
        assert!(check(&refresh(provider, origin, oversized), NOW).is_err());
    }
}

#[test]
fn account_identifiers_are_canonical_and_cookie_bound_fields_must_agree() {
    let cases = dynamic();
    for invalid in [
        json!(9007199254740993_u64),
        json!("01"),
        json!("0"),
        json!("18446744073709551616"),
        json!("username"),
    ] {
        let mut fields = cases[1].2.clone();
        fields["account_id"] = invalid;
        let wire = support::refresh_json(cases[1].0, cases[1].1, fields, NOW);
        assert!(match serde_json::from_value::<CredentialRefresh>(wire) {
            Ok(value) => check(&value, NOW).is_err(),
            Err(_) => true,
        });
    }
    let mut fields = cases[2].2.clone();
    fields["auth_id"] = json!("124");
    assert!(check(&refresh(cases[2].0, cases[2].1, fields), NOW).is_err());
}

fn session_capture() -> CredentialRefresh {
    refresh(
        "trove.session",
        "https://www.session.example",
        json!({"secret":"0123456789abcdef", "capture":{
        "version":1,"capture_id":ID,"provider":"session","captured_at_ms":NOW,"expires_at_ms":NOW+60_000,
        "page":{"url":"https://www.session.example/","title":"synthetic session","source_key":null,
            "headers":{"origin":"https://www.session.example","values":[{"name":"authorization","value":"Bearer synthetic-token"},
                {"name":"user-agent","value":"Synthetic UA"}]}},"media":[]}}),
    )
}

#[test]
fn session_capture_retains_short_lifetime_same_origin_and_fixed_page_headers() {
    let value = session_capture();
    check(&value, NOW).unwrap();
    let decoded = CredentialRefresh::parse(&value.encode(NOW).unwrap(), NOW).unwrap();
    check(&decoded, NOW).unwrap();
    assert_eq!(decoded.provider, "trove.session");
    for mode in [
        "expired",
        "time_binding",
        "capture_id",
        "origin",
        "media",
        "secret",
        "headers",
        "missing_ua",
    ] {
        let mut value = session_capture();
        if mode == "secret" {
            *support::text_mut(&mut value, "secret") = "guessed".into();
        } else {
            if mode == "expired" {
                value.expires_at_ms = NOW;
            }
            let capture = support::capture_mut(&mut value);
            match mode {
                "expired" => capture.expires_at_ms = NOW,
                "time_binding" => capture.expires_at_ms -= 1,
                "capture_id" => capture.capture_id = "22222222-2222-4222-8222-222222222222".into(),
                "origin" => capture.page.url = "https://evil.invalid/".into(),
                "media" => capture.page.source_key = Some("invented".into()),
                "headers" => {
                    capture.page.headers.as_mut().unwrap().values[0].name = "cookie".into()
                }
                "missing_ua" => {
                    capture.page.headers.as_mut().unwrap().values.pop();
                }
                _ => unreachable!(),
            }
        }
        assert!(check(&value, NOW).is_err());
    }
}
