#![cfg(not(target_arch = "wasm32"))]

//! R02: `RouteOps` intentionally omits `Serialize`/`FlightRecordable` so raw
//! `ImportRouteFeed` URLs and body bytes can never enter a `Replayable` tape,
//! and both unconfigured and R3-configured `MetadataOnly` engines leak zero bytes.

use futures::StreamExt;
use rust_state::{
    ClaimAuthority, Engine, WorkClassification,
    recording::{DispatchMeta, FlightConfig, FlightError, Origin, TapeMeta},
};
use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::sync::Notify;
use trove_ui::management_ops::routes::{
    RouteCatalogSnapshot, RouteOps, RouteOpsIntent, RouteOpsReply, RouteOpsWork,
};

macro_rules! assert_not_impl_flight_recordable {
    ($ty:ty) => {
        const _: fn() = || {
            trait AmbiguousIfImpl<A> {
                fn some_item() {}
            }
            impl<T: ?Sized> AmbiguousIfImpl<()> for T {}
            struct Invalid;
            impl<T: ?Sized + rust_state::recording::FlightRecordable> AmbiguousIfImpl<Invalid> for T {}
            let _ = <$ty as AmbiguousIfImpl<_>>::some_item;
        };
    };
}

macro_rules! assert_not_impl_serialize {
    ($ty:ty) => {
        const _: fn() = || {
            trait AmbiguousIfImpl<A> {
                fn some_item() {}
            }
            impl<T: ?Sized> AmbiguousIfImpl<()> for T {}
            struct Invalid;
            impl<T: ?Sized + serde::Serialize> AmbiguousIfImpl<Invalid> for T {}
            let _ = <$ty as AmbiguousIfImpl<_>>::some_item;
        };
    };
}

assert_not_impl_flight_recordable!(RouteOps);
assert_not_impl_serialize!(RouteOps);

fn classify_route_work(work: &RouteOpsWork) -> WorkClassification {
    match work {
        RouteOpsWork::ImportFeed { .. } | RouteOpsWork::SubscribeFeed { .. } => {
            WorkClassification {
                sensitive: true,
                kind: Some("route_feed".into()),
                privileged: true,
                irreversible_once_claimed: false,
                requires_two_phase_ack: false,
            }
        }
        _ => WorkClassification::default(),
    }
}

fn is_sensitive_route_work(work: &RouteOpsWork) -> bool {
    matches!(
        work,
        RouteOpsWork::ImportFeed { .. } | RouteOpsWork::SubscribeFeed { .. }
    )
}

async fn run_import_feed_metadata_only(configured: bool, session_instance_id: u64) {
    let secret_url = "https://secret-feed.example.invalid/sub?token=TOP_SECRET_R02_TOKEN_9f8e7d";
    let secret_body = b"TOP_SECRET_R02_FEED_PAYLOAD_YAML_node_password_xyz123".to_vec();

    let imported = Arc::new(AtomicUsize::new(0));
    let imported_driver = Arc::clone(&imported);
    let catalog_loaded = Arc::new(Notify::new());
    let catalog_loaded_driver = Arc::clone(&catalog_loaded);
    let expected_url = secret_url.to_owned();
    let expected_body = secret_body.clone();

    let builder = Engine::builder(RouteOps::new("node-r02"))
        .events(NonZeroUsize::new(16).unwrap())
        .metadata_recording(FlightConfig::default(), session_instance_id);
    let builder = if configured {
        builder
            .classify_host_work(classify_route_work)
            .sensitive_host_work(is_sensitive_route_work)
            .claim_authority(ClaimAuthority::new())
    } else {
        builder
    };

    let engine = builder
        .start(move |_, work, _| {
            let imported_driver = Arc::clone(&imported_driver);
            let catalog_loaded_driver = Arc::clone(&catalog_loaded_driver);
            let expected_url = expected_url.clone();
            let expected_body = expected_body.clone();
            async move {
                match work {
                    RouteOpsWork::ImportFeed {
                        subscription_id,
                        url,
                        content,
                        ..
                    } => {
                        assert_eq!(url, expected_url);
                        assert_eq!(content, expected_body);
                        imported_driver.fetch_add(1, Ordering::AcqRel);
                        Ok(RouteOpsReply::MutationSucceeded {
                            subscription_id: Some(subscription_id),
                        })
                    }
                    RouteOpsWork::ListRoutes { .. } => {
                        catalog_loaded_driver.notify_one();
                        Ok(RouteOpsReply::RoutesLoaded {
                            catalog: RouteCatalogSnapshot::default(),
                            provider_overrides: None,
                            frozen_active_routes: None,
                        })
                    }
                    other => panic!("unexpected RouteOps work: {other:?}"),
                }
            }
        })
        .expect("MetadataOnly RouteOps engine must start");

    let mut facts = engine.facts(0).expect("subscribe to RouteOps facts");
    let _ = engine
        .dispatch_with_meta(
            RouteOpsIntent::ImportRouteFeed {
                subscription_id: "sub-r02".into(),
                url: secret_url.to_owned(),
                content: secret_body.clone(),
                first_port: 10800,
            },
            DispatchMeta::user().with_action("import_route_feed"),
        )
        .await
        .expect("dispatch ImportRouteFeed");

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        catalog_loaded.notified().await;
        let _ = facts.next().await;
    })
    .await
    .expect("ImportRouteFeed driver completion and catalog reload");
    assert_eq!(imported.load(Ordering::Acquire), 1);

    assert!(
        matches!(
            engine.export_flight_tape(None, TapeMeta::default()).await,
            Err(FlightError::PolicyRejected(_))
        ),
        "MetadataOnly must reject full RST4 wire export"
    );

    let events = engine
        .export_metadata_events()
        .await
        .expect("export MetadataEvents");
    assert!(
        !events.is_empty(),
        "expected recorded MetadataEvents for ImportRouteFeed"
    );
    assert_eq!(events[0].origin, Origin::User);
    assert_eq!(events[0].action_name, Some("import_route_feed"));

    let json = serde_json::to_string(&events).expect("serialize MetadataEvents");
    let debug = format!("{events:?}");
    for needle in [
        secret_url,
        "TOP_SECRET_R02_TOKEN_9f8e7d",
        "TOP_SECRET_R02_FEED_PAYLOAD",
        "node_password_xyz123",
    ] {
        assert!(!json.contains(needle), "secret leaked in JSON: {needle}");
        assert!(!debug.contains(needle), "secret leaked in Debug: {needle}");
    }
    let body_text = std::str::from_utf8(&secret_body).expect("utf8 body");
    assert!(!json.contains(body_text));
    assert!(!debug.contains(body_text));

    engine.shutdown().await.expect("shutdown RouteOps engine");
}

#[tokio::test]
async fn route_ops_unconfigured_and_r3_metadata_only_isolate_import_feed() {
    run_import_feed_metadata_only(false, 1).await;
    run_import_feed_metadata_only(true, 2).await;
}
