use super::*;
use crate::native::{MAX_SELECTED_CAPTURE_BYTES, MediaSelection};
use trove_browser_contract::CapturedHeader;

const FULL_PAGE: &str = "https://example.test/watch/selected#show-related";
const MEDIA: &str = "https://example.test/media.mp4";

fn selection() -> MediaSelection {
    MediaSelection {
        provider: "browser".into(),
        url: MEDIA.into(),
    }
}

fn selected_request() -> Request {
    let mut request = capture_request();
    let Request::Capture {
        page_url,
        media_selection,
        ..
    } = &mut request
    else {
        unreachable!()
    };
    *page_url = FULL_PAGE.into();
    *media_selection = Some(selection());
    request
}

fn selected_reply(request: &Request) -> Reply {
    let mut reply = captured(request);
    let Outcome::Capture { capture } = &mut reply.result else {
        unreachable!()
    };
    capture.page.url = FULL_PAGE.into();
    reply
}

#[test]
fn media_selection_request_rejects_unknown_shape_provider_noncanonical_and_oversized_urls() {
    let time = wire::now().unwrap();
    let request = selected_request();
    request.validate(time).unwrap();
    let base = serde_json::to_value(&request).unwrap();
    for invalid in [
        json!({}),
        json!({"provider":"browser"}),
        json!({"provider":"browser","url":MEDIA,"index":0}),
        json!({"provider":"","url":MEDIA}),
        json!({"provider":"bad provider","url":MEDIA}),
        json!({"provider":"a".repeat(65),"url":MEDIA}),
        json!({"provider":"browser","url":format!("{MEDIA}#fragment")}),
        json!({"provider":"browser","url":"https://EXAMPLE.test/media.mp4"}),
        json!({"provider":"browser","url":"https://user:secret@example.test/media.mp4"}),
        json!({"provider":"browser","url":"file:///private/media"}),
        json!({"provider":"browser","url":format!("https://example.test/{}", "a".repeat(16 * 1024))}),
    ] {
        let mut value = base.clone();
        value["media_selection"] = invalid;
        assert!(
            serde_json::from_value::<Request>(value)
                .map(|request| request.validate(time).is_err())
                .unwrap_or(true)
        );
    }
    // The whole request retains its original control limit, even if each URL
    // separately fits the locator bound.
    let long = format!("https://example.test/{}", "a".repeat(16_350));
    let mut value = base;
    value["page_url"] = json!(long);
    value["media_selection"]["url"] = value["page_url"].clone();
    let request: Request = serde_json::from_value(value).unwrap();
    assert_eq!(request.validate(time), Err(Error::ResourceExhausted));
}

#[test]
fn probe_and_capture_keep_canonical_fragments_while_credential_and_network_scopes_stay_strict() {
    let time = wire::now().unwrap();
    for url in [
        FULL_PAGE,
        "https://www.variants.example/profiles/example#clip/a/AbC123",
        "https://example.test/#",
    ] {
        wire::capture_page(url).unwrap();
        assert_eq!(wire::page(url), Err(Error::InvalidRequest));
        let request = Request::Probe {
            version: 1,
            request_id: Uuid::new_v4().to_string(),
            page_url: url.into(),
            expires_at_ms: time + 60_000,
        };
        request.validate(time).unwrap();
    }
    for url in [
        "https://EXAMPLE.test/#show-related",
        "https://example.test:443/#show-related",
        "https://example.test/#not canonical",
        "https://example.test/#bad\nfragment",
    ] {
        assert_eq!(wire::capture_page(url), Err(Error::InvalidRequest));
    }
    let request = selected_request();
    selected_reply(&request).validate(&request, time).unwrap();
    for page in [PAGE, "https://example.test/watch/selected#changed"] {
        let mut reply = selected_reply(&request);
        let Outcome::Capture { capture } = &mut reply.result else {
            unreachable!()
        };
        capture.page.url = page.into();
        assert_eq!(reply.validate(&request, time), Err(Error::Protocol));
    }
    let mut credential = credential_request("trove.alpha", "https://alpha.example/home");
    if let Request::Credentials { page_url, .. } = &mut credential {
        page_url.push_str("#show-related");
    }
    assert_eq!(credential.validate(time), Err(Error::InvalidRequest));
}

#[test]
fn selected_reply_binds_one_original_url_provider_time_and_scoped_headers() {
    let request = selected_request();
    for mutation in [
        "provider",
        "url",
        "none",
        "extra",
        "duplicate",
        "time",
        "expiry",
        "scope",
    ] {
        let mut reply = selected_reply(&request);
        let Outcome::Capture { capture } = &mut reply.result else {
            unreachable!()
        };
        match mutation {
            "provider" => capture.provider = "site-single-b".into(),
            "url" => capture.media[0].url.push_str("?signature=other"),
            "none" => capture.media.clear(),
            "extra" => {
                let mut other = capture.media[0].clone();
                other.url.push_str("?rendition=other");
                capture.media.push(other);
            }
            "duplicate" => capture.media.push(capture.media[0].clone()),
            "time" => capture.captured_at_ms = wire::now().unwrap() + 30_001,
            "expiry" => capture.expires_at_ms += 1,
            "scope" => capture.media[0].headers.origin = "https://other.test".into(),
            _ => unreachable!(),
        }
        let time = if mutation == "time" {
            capture.captured_at_ms - 30_001
        } else {
            wire::now().unwrap()
        };
        assert_eq!(
            reply.validate(&request, time),
            Err(Error::Protocol),
            "{mutation}"
        );
    }
}

#[test]
fn selected_site_reply_keeps_adapter_keys_and_headers_without_regenerating_capture() {
    for (provider, page, page_key, url, media_key) in [
        (
            "site-single-a",
            "https://www.single-a.example/view_video.php?viewkey=AbC123#show-related",
            "site-single-a:video:AbC123",
            "https://cdn.invalid/master.m3u8?sig=synthetic",
            "video",
        ),
        (
            "site-single-b",
            "https://single-b.example/videos/example-AbC123#show-related",
            "site-single-b:video:AbC123",
            "https://single-b.example/api/videos/123/original-video-config",
            "video",
        ),
        (
            "site-variants",
            "https://www.variants.example/profiles/example#clip/a/AbC123",
            "site-variants:video:AbC123",
            "https://cdn.invalid/high.mp4",
            "video:high",
        ),
        (
            "site-grouped",
            "https://grouped.example/?p=123#show-related",
            "site-grouped:post:123",
            "https://host.grouped.example/abcd1234efgh",
            "host:abcd1234efgh",
        ),
    ] {
        let mut request = selected_request();
        let Request::Capture {
            page_url,
            include_session,
            media_selection,
            ..
        } = &mut request
        else {
            unreachable!()
        };
        *page_url = page.into();
        *include_session = true;
        *media_selection = Some(MediaSelection {
            provider: provider.into(),
            url: url.into(),
        });
        request.validate(wire::now().unwrap()).unwrap();
        let mut reply = selected_reply(&request);
        let Outcome::Capture { capture } = &mut reply.result else {
            unreachable!()
        };
        capture.provider = provider.into();
        capture.page.url = page.into();
        capture.page.source_key = Some(page_key.into());
        capture.page.headers = Some(ScopedHeaders {
            origin: trove_browser_contract::http_url(page)
                .unwrap()
                .origin()
                .ascii_serialization(),
            values: vec![CapturedHeader {
                name: "cookie".into(),
                value: "synthetic-only".into(),
            }],
        });
        capture.media[0].url = url.into();
        capture.media[0].source_key = Some(media_key.into());
        capture.media[0].headers.origin = trove_browser_contract::http_url(url)
            .unwrap()
            .origin()
            .ascii_serialization();
        let original = capture.encode(wire::now().unwrap()).unwrap();
        reply.validate(&request, wire::now().unwrap()).unwrap();
        let Outcome::Capture { capture } = &reply.result else {
            unreachable!()
        };
        assert_eq!(capture.encode(wire::now().unwrap()).unwrap(), original);
        assert_eq!(capture.media[0].source_key.as_deref(), Some(media_key));
    }
}

#[test]
fn selected_capture_ingress_accepts_exact_64k_rejects_one_byte_more_without_trimming() {
    let mut request = selected_request();
    let Request::Capture {
        include_session, ..
    } = &mut request
    else {
        unreachable!()
    };
    *include_session = true;
    let mut reply = selected_reply(&request);
    let Outcome::Capture { capture } = &mut reply.result else {
        unreachable!()
    };
    capture.page.headers = Some(ScopedHeaders {
        origin: "https://example.test".into(),
        values: vec![CapturedHeader {
            name: "cookie".into(),
            value: "a".repeat(30_000),
        }],
    });
    capture.media[0].headers.values.push(CapturedHeader {
        name: "cookie".into(),
        value: "a".repeat(30_000),
    });
    // Two separately bounded cookie fields reach the exact serialized Capture
    // ingress limit with otherwise valid fields.
    let len = capture.encode(wire::now().unwrap()).unwrap().len();
    let remaining = MAX_SELECTED_CAPTURE_BYTES - len;
    capture.page.headers.as_mut().unwrap().values[0]
        .value
        .push_str(&"a".repeat(remaining / 2));
    capture.media[0].headers.values[0]
        .value
        .push_str(&"a".repeat(remaining - remaining / 2));
    assert_eq!(
        capture.encode(wire::now().unwrap()).unwrap().len(),
        MAX_SELECTED_CAPTURE_BYTES
    );
    reply.validate(&request, wire::now().unwrap()).unwrap();
    let Outcome::Capture { capture } = &mut reply.result else {
        unreachable!()
    };
    capture.media[0].headers.values[0].value.push('a');
    assert_eq!(
        capture.encode(wire::now().unwrap()).unwrap().len(),
        MAX_SELECTED_CAPTURE_BYTES + 1
    );
    assert_eq!(
        reply.validate(&request, wire::now().unwrap()),
        Err(Error::Protocol)
    );
    let Request::Capture {
        media_selection, ..
    } = &mut request
    else {
        unreachable!()
    };
    *media_selection = None;
    reply.validate(&request, wire::now().unwrap()).unwrap();
}

#[tokio::test]
async fn selected_capture_real_pipe_roundtrip_and_wrong_selection() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    for substituted in [false, true] {
        let client_config = config.clone();
        let operation = tokio::spawn(async move {
            Client::new(client_config)
                .unwrap()
                .capture(
                    &Uuid::new_v4().to_string(),
                    FULL_PAGE,
                    wire::now().unwrap() + 60_000,
                    CaptureOptions {
                        include_session: false,
                        media_selection: Some(selection()),
                    },
                    Some(&Selection {
                        browser_id: PROFILE1.into(),
                        tab_id: 7,
                    }),
                    &CancellationToken::new(),
                )
                .await
        });
        let request = browser.next().await;
        assert!(
            matches!(&request, Request::Capture { page_url, media_selection: Some(selected), .. }
            if page_url == FULL_PAGE && selected.provider == "browser" && selected.url == MEDIA)
        );
        let mut reply = selected_reply(&request);
        let Outcome::Capture { capture } = &mut reply.result else {
            unreachable!()
        };
        if substituted {
            capture.media[0].url.push_str("?other");
        }
        let expected = capture.encode(wire::now().unwrap()).unwrap();
        browser.reply(reply).await;
        let actual = tokio::time::timeout(WAIT, operation)
            .await
            .unwrap()
            .unwrap();
        if substituted {
            assert!(matches!(actual, Err(Error::Protocol)));
        } else {
            assert_eq!(
                actual.unwrap().encode(wire::now().unwrap()).unwrap(),
                expected
            );
        }
    }
    browser.close(Ok(())).await;
}

#[tokio::test]
async fn selected_capture_real_pipe_cancellation_keeps_busy_until_the_matching_terminal() {
    let dir = Directory::new();
    let config = dir.config();
    let mut browser = Browser::start(config.clone(), PROFILE1).await;
    let client_config = config.clone();
    let stop = CancellationToken::new();
    let stopping = stop.clone();
    let operation = tokio::spawn(async move {
        Client::new(client_config)
            .unwrap()
            .capture(
                &Uuid::new_v4().to_string(),
                FULL_PAGE,
                wire::now().unwrap() + 60_000,
                CaptureOptions {
                    include_session: true,
                    media_selection: Some(selection()),
                },
                Some(&Selection {
                    browser_id: PROFILE1.into(),
                    tab_id: 7,
                }),
                &stopping,
            )
            .await
    });
    let request = browser.next().await;
    stop.cancel();
    assert!(
        matches!(browser.next().await, Request::Cancel { request_id, .. } if request_id == request.id())
    );
    assert!(!operation.is_finished());
    busy(&config).await;
    browser
        .reply(Reply::error(request.id(), Error::Cancelled))
        .await;
    assert!(matches!(
        tokio::time::timeout(WAIT, operation)
            .await
            .unwrap()
            .unwrap(),
        Err(Error::Cancelled)
    ));
    browser.close(Ok(())).await;
}
