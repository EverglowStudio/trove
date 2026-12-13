use super::*;
use weft_route::RouteCatalogState;

const LINK: &str = "https://feed.invalid/private?token=synthetic-marker";
const YAML: &[u8] = br#"
proxies:
  - {name: primary, type: trojan, server: proxy.invalid, port: 443, password: fixture-password}
"#;

#[test]
fn only_strict_https_and_explicit_fetch_routes_are_accepted() {
    assert!(validated_url(LINK).is_ok());
    for bad in [
        "",
        "http://feed.invalid",
        "https://user:pass@feed.invalid",
        "https://@feed.invalid",
        "https://feed.invalid/#part",
        "https://feed.invalid:0",
        "https://feed.invalid:/",
        "https:///feed.invalid",
        "https://feed.invalid\\other",
        "https://feed.invalid/\nmore",
        "https://feed.invalid x",
        "https://feed.invalid/%XX",
        &format!("https://feed.invalid/{}", "x".repeat(8192)),
    ] {
        let Err(error) = validated_url(bad) else {
            panic!("invalid link accepted")
        };
        assert!(!format!("{error:?}").contains("feed.invalid"));
    }
    use route_choice::Selection::*;
    let choice = |value| RouteChoice {
        selection: Some(value),
        ..Default::default()
    };
    assert!(selection(None).is_err());
    for value in [
        Local(true),
        Direct(false),
        Node("direct".into()),
        Node("".into()),
        Pool("p".into()),
    ] {
        assert!(selection(Some(&choice(value))).is_err());
    }
    assert_eq!(
        selection(Some(&choice(Direct(true)))).unwrap(),
        RouteSelection::Direct
    );
    assert_eq!(
        selection(Some(&choice(Node("other".into())))).unwrap(),
        RouteSelection::Node("other".into())
    );
}

#[test]
fn refresh_keeps_host_policy_and_protects_pool_and_individual_references() {
    let mut local =
        parse_subscription(&RouteCatalog::default(), "alpha", LINK, YAML, 19001).unwrap();
    let mut other =
        parse_subscription(&RouteCatalog::default(), "alpha", LINK, YAML, 21001).unwrap();
    let node = local.nodes[0].id.clone();
    assert_eq!(other.nodes[0].id, node);
    local.direct_enabled = false;
    local.nodes[0].enabled = false;
    local.pools.push(weft_route::RoutePool {
        id: "pool".into(),
        node_ids: vec![node.clone()],
        selected_node: node.clone(),
    });
    let (url, port) = stored_feed(&local, "alpha").unwrap();
    assert!(url == LINK);
    assert_eq!(port, 19001);
    assert!(matches!(
        stored_feed(&local, "missing"),
        Err(Error::NotFound)
    ));
    let changed = String::from_utf8(YAML.to_vec())
        .unwrap()
        .replace("proxy.invalid", "updated.invalid")
        + "  - {name: extra, type: trojan, server: extra.invalid, port: 443, password: fixture}\n";
    assert!(!replacement_changed(&local, "alpha", &url, YAML, port).unwrap());
    assert!(replacement_changed(&local, "alpha", &url, changed.as_bytes(), port).unwrap());
    let next = parse_subscription(&local, "alpha", &url, changed.as_bytes(), port).unwrap();
    other = parse_subscription(&other, "alpha", &url, changed.as_bytes(), 21001).unwrap();
    let refreshed = next.nodes.iter().find(|n| n.id == node).unwrap();
    let independent = other.nodes.iter().find(|n| n.id == node).unwrap();
    assert!(!refreshed.enabled && independent.enabled);
    assert_eq!(refreshed.mixed_port, 19001);
    assert_eq!(independent.mixed_port, 21001);
    assert_ne!(refreshed.revision, local.nodes[0].revision);
    assert_eq!(next.pools, local.pools);
    assert!(!next.direct_enabled && other.direct_enabled);
    let removed = changed.replace("primary", "renamed");
    for catalog in [&local, &other] {
        assert!(matches!(
            replacement_changed(catalog, "alpha", LINK, removed.as_bytes(), port),
            Err(Error::Conflict)
        ));
    }
    assert!(replacement_changed(&local, "alpha", LINK, b"bad fixture", port).is_err());
    // Treat an echoed link in a node label as private too.
    local.nodes[0].name = LINK.into();
    let summary = super::super::route_list(
        RouteCatalogState {
            active: local,
            candidate: Some(next),
            generation: 7,
        },
        None,
    );
    assert!(summary.candidate_pending);
    assert_eq!(summary.subscriptions[0].id, "alpha");
    assert_eq!(summary.subscriptions[0].node_count, 1);
    assert_eq!(summary.nodes[0].subscription_id, "alpha");
    assert!(summary.nodes[0].name.is_empty());
    let output = serde_json::to_string(&summary).unwrap();
    for private in [
        "feed.invalid",
        "synthetic-marker",
        "proxy.invalid",
        "fixture-password",
        "extra.invalid",
    ] {
        assert!(!output.contains(private));
    }
}

#[tokio::test]
async fn request_uses_clash_and_body_limits_apply_even_without_a_length() {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let req = request(&client, validated_url(LINK).unwrap())
        .build()
        .unwrap();
    assert_eq!(
        req.headers()[reqwest::header::USER_AGENT],
        "clash-verge/v2.4.0"
    );
    for status in [206, 302, 401, 503] {
        let response = hyper::Response::builder()
            .status(status)
            .body(YAML)
            .unwrap();
        assert!(read_document(response.into()).await.is_err());
    }
    let response = hyper::Response::new(vec![1u8; MAX_SUBSCRIPTION_BYTES + 1]);
    assert!(read_document(response.into()).await.is_err());
    let stream = futures::stream::iter([
        Ok::<_, std::io::Error>(vec![1u8; MAX_SUBSCRIPTION_BYTES]),
        Ok(vec![2]),
    ]);
    let response = hyper::Response::new(reqwest::Body::wrap_stream(stream));
    assert!(read_document(response.into()).await.is_err());
    let response = hyper::Response::new(vec![1u8; MAX_SUBSCRIPTION_BYTES]);
    assert_eq!(
        read_document(response.into()).await.unwrap().len(),
        MAX_SUBSCRIPTION_BYTES
    );
    let response = hyper::Response::new(YAML);
    let bytes = read_document(response.into()).await.unwrap();
    assert!(replacement_changed(&RouteCatalog::default(), "alpha", LINK, &bytes, 19001).unwrap());
}

#[tokio::test]
async fn failed_proxy_connect_never_contacts_the_origin_or_forwards_the_link() {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = RouteEndpoint::Mixed {
        address: proxy.local_addr().unwrap(),
    };
    let url = validated_url(&format!(
        "https://{}/synthetic-marker",
        origin.local_addr().unwrap()
    ))
    .unwrap();
    let refuse = async {
        let (mut connection, _) = proxy.accept().await.unwrap();
        let mut data = Vec::new();
        while !data.ends_with(b"\r\n\r\n") {
            assert!(data.len() < 4096);
            data.push(connection.read_u8().await.unwrap());
        }
        assert!(data.starts_with(b"CONNECT "));
        assert!(!String::from_utf8_lossy(&data).contains("synthetic-marker"));
        connection
            .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::select! {
            biased;
            _ = origin.accept() => panic!("contacted origin directly"),
            ((), result) = async { tokio::join!(refuse, get_document(&endpoint, url)) } => {
                assert!(matches!(result, Err(Error::Route(RouteError::Subscription))));
            }
        }
    })
    .await
    .unwrap();
}
