#![cfg(not(target_arch = "wasm32"))]

//! R02: `RouteOps` with R3 sensitivity/classification rejects `Replayable`
//! recording and isolates `ImportRouteFeed` URL and body bytes under `MetadataOnly`.

use futures::StreamExt;
use rust_state::{
    ActorError, ClaimAuthority, Engine, WorkClassification,
    recording::{
        DispatchMeta, FlightConfig, FlightError, Origin, RecordingPolicy, RecordingProfile,
        TapeMeta,
    },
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

#[tokio::test]
async fn route_ops_rejects_replayable_and_isolates_import_feed_under_metadata_only() {
    let secret_url = "https://secret-feed.example.invalid/sub?token=TOP_SECRET_R02_TOKEN_9f8e7d";
    let secret_body = b"TOP_SECRET_R02_FEED_PAYLOAD_YAML_node_password_xyz123".to_vec();

    // 1. Replayable MUST be rejected when custom classifier is configured.
    let rejected_classifier = Engine::builder(RouteOps::new("node-r02"))
        .classify_host_work(classify_route_work)
        .flight_recording(
            RecordingPolicy::Replayable,
            RecordingProfile::Flight,
            FlightConfig::default(),
            1,
        )
        .expect("configure replayable recording")
        .start(|_, _, _| async {
            Ok(RouteOpsReply::MutationSucceeded {
                subscription_id: None,
            })
        });
    assert!(
        matches!(rejected_classifier, Err(ActorError::StartFailed)),
        "classifier-protected RouteOps must reject Replayable with StartFailed"
    );

    // 2. Replayable MUST also be rejected when sensitive vault + ClaimAuthority are configured.
    let rejected_vault = Engine::builder(RouteOps::new("node-r02"))
        .sensitive_host_work(is_sensitive_route_work)
        .claim_authority(ClaimAuthority::new())
        .flight_recording(
            RecordingPolicy::Replayable,
            RecordingProfile::Flight,
            FlightConfig::default(),
            2,
        )
        .expect("configure replayable recording")
        .start(|_, _, _| async {
            Ok(RouteOpsReply::MutationSucceeded {
                subscription_id: None,
            })
        });
    assert!(
        matches!(rejected_vault, Err(ActorError::StartFailed)),
        "vault-protected RouteOps must reject Replayable with StartFailed"
    );

    // 3. MetadataOnly MUST succeed and leak zero bytes of URL or body.
    let imported = Arc::new(AtomicUsize::new(0));
    let imported_driver = Arc::clone(&imported);
    let catalog_loaded = Arc::new(Notify::new());
    let catalog_loaded_driver = Arc::clone(&catalog_loaded);
    let expected_url = secret_url.to_owned();
    let expected_body = secret_body.clone();

    let engine = Engine::builder(RouteOps::new("node-r02"))
        .events(NonZeroUsize::new(16).unwrap())
        .classify_host_work(classify_route_work)
        .sensitive_host_work(is_sensitive_route_work)
        .claim_authority(ClaimAuthority::new())
        .metadata_recording(FlightConfig::default(), 3)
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
