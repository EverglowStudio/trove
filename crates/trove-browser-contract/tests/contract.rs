use trove_browser_contract::*;

fn capture() -> Capture {
    Capture {
        version: VERSION,
        capture_id: "fixture-1".into(),
        provider: "browser".into(),
        captured_at_ms: 1_000,
        expires_at_ms: 100_000,
        page: CapturedPage {
            url: "https://fixture.invalid/watch?id=1#player".into(),
            title: "Fixture".into(),
            source_key: None,
            headers: None,
        },
        media: vec![CapturedMedia {
            url: "https://cdn.invalid/file?fixture_signature=a".into(),
            display_name: "Media".into(),
            source_key: None,
            headers: ScopedHeaders {
                origin: "https://cdn.invalid".into(),
                values: vec![],
            },
        }],
    }
}

#[cfg(feature = "route-context")]
#[test]
fn ingest_encoder_keeps_the_exact_typed_lease_and_rechecks_lifetime() {
    use weft_route_client::{RouteEndpoint, RouteLease};
    let capture = capture();
    let route = RouteLease {
        plugin_id: "trove.browser".into(),
        request_id: "actual-claim-request".into(),
        attempt: 7,
        lease_id: "encoder-contract-lease".into(),
        node_id: "direct".into(),
        node_revision: "direct-v1".into(),
        engine_generation: 3,
        endpoint: RouteEndpoint::Direct,
    };
    let bytes = encode_ingest_context(&capture, &route, 2_000).unwrap();
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value.as_object().unwrap().len(), 3);
    assert_eq!(value["version"], 1);
    assert_eq!(value["capture"], serde_json::to_value(&capture).unwrap());
    assert_eq!(value["route"], serde_json::to_value(&route).unwrap());
    assert_eq!(
        encode_ingest_context(&capture, &route, 100_000),
        Err(Error::Expired)
    );
    let mut wrong = route.clone();
    wrong.plugin_id = "trove.other".into();
    assert_eq!(
        encode_ingest_context(&capture, &wrong, 2_000),
        Err(Error::Invalid)
    );
    wrong = route;
    wrong.attempt = 0;
    assert_eq!(
        encode_ingest_context(&capture, &wrong, 2_000),
        Err(Error::Invalid)
    );
}

#[test]
fn stored_structure_preserves_capture_while_intake_checks_real_time() {
    let original = capture();
    let encoded = original.encode(2_000).unwrap();
    original.validate_structure().unwrap();
    assert_eq!(original.validate(100_000), Err(Error::Expired));
    assert_eq!(original.encode(100_000), Err(Error::Expired));
    assert!(matches!(
        Capture::parse(&encoded, 100_000),
        Err(Error::Expired)
    ));
    assert_eq!(serde_json::to_vec(&original).unwrap(), encoded);

    let mut invalid = original.clone();
    invalid.expires_at_ms = invalid.captured_at_ms + MAX_LIFETIME_MS + 1;
    assert_eq!(invalid.validate_structure(), Err(Error::Expired));
    invalid.expires_at_ms = invalid.captured_at_ms;
    assert_eq!(invalid.validate_structure(), Err(Error::Expired));
    invalid = original.clone();
    invalid.version = VERSION + 1;
    assert_eq!(invalid.validate_structure(), Err(Error::Version));
    invalid = original.clone();
    invalid.media[0].headers.origin = "https://different.invalid".into();
    assert_eq!(invalid.validate_structure(), Err(Error::HeaderScope));
    invalid = original.clone();
    invalid.provider = "invalid provider".into();
    assert_eq!(invalid.validate_structure(), Err(Error::Invalid));

    let mut future = original;
    future.captured_at_ms = 40_000;
    future.validate_structure().unwrap();
    assert_eq!(future.validate(2_000), Err(Error::Expired));
}

#[test]
fn capture_roundtrip_retains_full_page_fragment_but_network_scope_and_identity_remain_normalized() {
    let mut original = capture();
    original.page.headers = Some(ScopedHeaders {
        origin: "https://fixture.invalid".into(),
        values: vec![CapturedHeader {
            name: "cookie".into(),
            value: "synthetic-only".into(),
        }],
    });
    let bytes = original.encode(2_000).unwrap();
    let decoded = Capture::parse(&bytes, 2_000).unwrap();
    assert_eq!(
        decoded.page.url,
        "https://fixture.invalid/watch?id=1#player"
    );
    assert_eq!(decoded.encode(2_000).unwrap(), bytes);
    assert_eq!(
        http_url(&decoded.page.url).unwrap().as_str(),
        "https://fixture.invalid/watch?id=1"
    );
    let mut other_fragment = decoded.clone();
    other_fragment.page.url = "https://fixture.invalid/watch?id=1#show-related".into();
    assert_eq!(
        page_id(&decoded).unwrap(),
        page_id(&other_fragment).unwrap()
    );
    assert_ne!(decoded.page.url, other_fragment.page.url);
    other_fragment.page.headers.as_mut().unwrap().origin = "https://other.invalid".into();
    assert_eq!(other_fragment.validate(2_000), Err(Error::HeaderScope));
}

#[test]
fn meaningful_queries_and_source_keys_have_distinct_identity_rules() {
    let first = capture();
    let mut second = first.clone();
    second.page.url = "https://fixture.invalid/watch?id=1#changed".into();
    second.media[0].display_name = "Renamed".into();
    assert_eq!(
        first.receipt().unwrap().media_ids,
        second.receipt().unwrap().media_ids
    );
    second.page.url = "https://fixture.invalid/watch?id=2".into();
    assert_ne!(page_id(&first).unwrap(), page_id(&second).unwrap());
    second = first.clone();
    second.media[0].url = "https://cdn.invalid/file?fixture_signature=b".into();
    assert_ne!(
        media_id(&first, &first.media[0]).unwrap(),
        media_id(&second, &second.media[0]).unwrap()
    );
    let mut site = first.clone();
    site.provider = "fixture-site".into();
    site.page.source_key = Some("post:42".into());
    site.media[0].source_key = Some("file:7".into());
    let old = site.receipt().unwrap();
    site.media[0].url = second.media[0].url.clone();
    assert_eq!(old.media_ids, site.receipt().unwrap().media_ids);
    site.validate(2_000).unwrap();
    site.provider = "browser".into();
    assert_eq!(site.validate(2_000), Err(Error::Invalid));
}

#[test]
fn version_expiry_budget_and_duplicate_validation_is_fail_closed() {
    let base = capture();
    let mut value = base.clone();
    value.version = 2;
    assert!(matches!(value.validate(2_000), Err(Error::Version)));
    assert!(matches!(base.validate(100_000), Err(Error::Expired)));
    value = base.clone();
    value.expires_at_ms = value.captured_at_ms + MAX_LIFETIME_MS + 1;
    assert!(matches!(value.validate(2_000), Err(Error::Expired)));
    value = base.clone();
    value.media.push(value.media[0].clone());
    assert!(matches!(value.validate(2_000), Err(Error::Duplicate)));
    assert!(matches!(
        Capture::parse(&vec![b' '; MAX_CAPTURE_BYTES + 1], 2_000),
        Err(Error::Capacity)
    ));
    value = base;
    value.media.clear();
    assert!(matches!(value.validate(2_000), Err(Error::Capacity)));
}

#[test]
fn credential_origin_framing_and_url_protocol_are_checked() {
    let base = capture();
    let mut value = base.clone();
    value.media[0].headers.origin = "https://different.invalid".into();
    assert_eq!(value.validate(2_000), Err(Error::HeaderScope));
    for name in [
        "Host",
        "Range",
        "Proxy-Authorization",
        "If-Match",
        "Accept-Encoding",
        "Connection",
        "Sec-Fetch-Site",
    ] {
        value = base.clone();
        value.media[0].headers.values.push(CapturedHeader {
            name: name.into(),
            value: "fixture".into(),
        });
        assert_eq!(value.validate(2_000), Err(Error::HeaderScope), "{name}");
    }
    for url in [
        "file:///tmp/fixture",
        "blob:https://fixture.invalid/id",
        "https://user:secret@fixture.invalid/a",
    ] {
        assert!(http_url(url).is_err());
    }
    value = base;
    value.media[0].headers.values.push(CapturedHeader {
        name: "cookie".into(),
        value: "fixture=non-private".into(),
    });
    let encoded = value.encode(2_000).unwrap();
    let parsed = Capture::parse(&encoded, 2_000).unwrap();
    let receipt = serde_json::to_string(&parsed.receipt().unwrap()).unwrap();
    assert!(
        !receipt.contains("signature")
            && !receipt.contains("non-private")
            && !receipt.contains("cdn.invalid")
    );
}
