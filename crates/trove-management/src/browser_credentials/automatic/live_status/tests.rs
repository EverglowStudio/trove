use std::time::{Duration, Instant};

use serde_json::Value;
use trove_browser_contract::{
    CredentialRefreshCode as RefreshCode, CredentialRefreshOutcome, CredentialRefreshReceipt,
};
use trove_browser_helper::native::{
    CredentialWatchReason, CredentialWatchState, Error as NativeError,
};

use super::super::{
    AutomaticBindingStatus, AutomaticCollection as Collection, AutomaticFailure, AutomaticSnapshot,
    EnrollmentObservation, SiteAuthentication, WatchObservation,
};
use super::project;
use crate::{
    api::{
        self, BrowserCollectionError as CollectionError, BrowserCollectionState as CollectionState,
        BrowserEnrollmentState as EnrollmentState, BrowserWatchAvailability as Availability,
        BrowserWatchReason as Reason, BrowserWatchState as WatchState,
    },
    browser_watch::{BrowserWatchBinding, BrowserWatchBindingRecord},
};

fn binding(id: u64, collection: Collection) -> AutomaticBindingStatus {
    AutomaticBindingStatus {
        binding: BrowserWatchBindingRecord {
            binding: BrowserWatchBinding {
                binding_id: format!("10000000-0000-4000-8000-{id:012}"),
                account_id: format!("20000000-0000-4000-8000-{id:012}"),
                browser_id: format!("30000000-0000-4000-8000-{id:012}"),
                tab_id: 100 + id,
                page_url: "https://bound.example/my/subscriptions".into(),
                extension_origin: "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
                enabled: true,
            },
            revision: 10 + id,
        },
        collection,
        credential: None,
        receipt: None,
        site_authentication: SiteAuthentication::Unverified,
        observation: None,
    }
}

fn initialized(bindings: Vec<AutomaticBindingStatus>) -> AutomaticSnapshot {
    AutomaticSnapshot {
        initialized: true,
        bindings,
        ..Default::default()
    }
}

fn public_json(status: &api::BrowserWatchLiveStatus) -> Value {
    let value = serde_json::to_value(status).unwrap();
    for field in value.as_object().unwrap().keys() {
        assert!(
            ["availability", "bindings", "lastEnrollment"].contains(&field.as_str()),
            "unexpected field: {field}"
        );
    }
    // Proto JSON may omit an empty repeated field or an absent optional scalar.
    if let Some(bindings) = value.get("bindings") {
        let bindings = bindings.as_array().unwrap();
        assert_eq!(bindings.len(), status.bindings.len());
        for binding in bindings {
            for (field, value) in binding.as_object().unwrap() {
                assert!(
                    [
                        "bindingId",
                        "bindingRevision",
                        "accountId",
                        "browserId",
                        "tabId",
                        "collection",
                        "collectionError",
                        "watchState",
                        "reason",
                        "observationAgeMs"
                    ]
                    .contains(&field.as_str()),
                    "unexpected binding field: {field}"
                );
                assert!(
                    value.is_string() || value.is_number() || value.is_null(),
                    "non-scalar field: {field}"
                );
            }
        }
    } else {
        assert!(status.bindings.is_empty());
    }
    if let Some(enrollment) = value.get("lastEnrollment") {
        assert!(status.last_enrollment.as_option().is_some());
        for (field, value) in enrollment.as_object().unwrap() {
            assert!(
                [
                    "accountId",
                    "provider",
                    "state",
                    "collectionError",
                    "nativeError",
                    "matchingTabCount",
                    "observationAgeMs"
                ]
                .contains(&field.as_str()),
                "unexpected enrollment field: {field}"
            );
            assert!(
                value.is_string() || value.is_number() || value.is_null(),
                "non-scalar enrollment field: {field}"
            );
        }
    } else {
        assert!(status.last_enrollment.as_option().is_none());
    }
    value
}

#[test]
fn unobserved_sources_are_explicitly_unknown_and_empty() {
    let now = Instant::now();
    let empty = AutomaticSnapshot::default();
    let uninitialized = AutomaticSnapshot {
        bindings: vec![binding(1, Collection::Starting)],
        ..Default::default()
    };
    for source in [None, Some(&empty), Some(&uninitialized)] {
        let status = project(source, false, now);
        assert_eq!(status.availability, Availability::Unknown);
        assert!(status.bindings.is_empty());
        assert!(status.last_enrollment.as_option().is_none());
        assert_eq!(
            public_json(&status)["availability"],
            "BROWSER_WATCH_AVAILABILITY_UNKNOWN"
        );
    }
}

#[test]
fn initialized_empty_source_is_live() {
    let status = project(Some(&initialized(Vec::new())), false, Instant::now());
    assert_eq!(status.availability, Availability::Live);
    assert!(status.bindings.is_empty());
    assert!(status.last_enrollment.as_option().is_none());
    public_json(&status);
}

#[test]
fn closed_or_disconnected_sources_never_report_live() {
    let now = Instant::now();
    for (closed, source_closed, failure, expected) in [
        (true, false, None, Availability::Closed),
        (true, true, None, Availability::Closed),
        (false, true, None, Availability::Unavailable),
        (
            false,
            false,
            Some(AutomaticFailure::Task),
            Availability::Unavailable,
        ),
    ] {
        let snapshot = AutomaticSnapshot {
            closed,
            failure,
            ..initialized(vec![binding(1, Collection::Saved)])
        };
        let status = project(Some(&snapshot), source_closed, now);
        assert_eq!(status.availability, expected);
        public_json(&status);
    }
}

#[test]
fn request_backed_starting_subscription_and_request_observation_remain_distinct() {
    let now = Instant::now();
    let starting = project(
        Some(&initialized(vec![binding(1, Collection::Starting)])),
        false,
        now,
    );
    assert_eq!(starting.availability, Availability::Live);
    let row = &starting.bindings[0];
    assert_eq!(row.collection, CollectionState::Starting);
    assert_eq!(row.collection_error, None);
    assert_eq!(row.watch_state, WatchState::Unknown);
    assert_eq!(row.reason, Reason::Unknown);
    assert_eq!(row.observation_age_ms, None);
    let wire = public_json(&starting);
    assert_eq!(
        wire["bindings"][0]["watchState"],
        "BROWSER_WATCH_STATE_UNKNOWN"
    );
    assert_eq!(
        wire["bindings"][0]["reason"],
        "BROWSER_WATCH_REASON_UNKNOWN"
    );
    assert!(
        wire["bindings"][0]
            .get("observationAgeMs")
            .is_none_or(Value::is_null)
    );

    for (reason, collection, expected_reason, expected_collection) in [
        (
            CredentialWatchReason::Subscribed,
            Collection::Observing,
            Reason::Subscribed,
            CollectionState::Observing,
        ),
        (
            CredentialWatchReason::CookieChanged,
            Collection::Observing,
            Reason::CookieChanged,
            CollectionState::Observing,
        ),
        (
            CredentialWatchReason::PageReady,
            Collection::Observing,
            Reason::PageReady,
            CollectionState::Observing,
        ),
        (
            CredentialWatchReason::RequestObserved,
            Collection::Collecting,
            Reason::RequestObserved,
            CollectionState::Collecting,
        ),
        (
            CredentialWatchReason::RequestObserved,
            Collection::Saved,
            Reason::RequestObserved,
            CollectionState::Saved,
        ),
    ] {
        let mut observed = binding(1, collection);
        observed.observation = Some(WatchObservation {
            state: CredentialWatchState::Dirty,
            reason,
            received_at: now,
        });
        let status = project(Some(&initialized(vec![observed])), false, now);
        let row = &status.bindings[0];
        assert_eq!(row.watch_state, WatchState::Dirty);
        assert_eq!(row.reason, expected_reason);
        assert_eq!(row.collection, expected_collection);
        assert_eq!(row.collection_error, None);
        assert_eq!(row.observation_age_ms, Some(0));
        assert!(
            public_json(&status)["bindings"][0]
                .get("observationAgeMs")
                .is_some_and(|value| !value.is_null())
        );
    }
}

#[test]
fn bindings_keep_independent_ages_and_permission_or_page_classifications() {
    let received = Instant::now();
    let now = received + Duration::from_millis(900);
    for (state, reason, collection, expected_state, expected_reason, expected_collection) in [
        (
            CredentialWatchState::PageChanged,
            CredentialWatchReason::PageChanged,
            Collection::PageChanged,
            WatchState::PageChanged,
            Reason::PageChanged,
            CollectionState::PageChanged,
        ),
        (
            CredentialWatchState::PageNotFound,
            CredentialWatchReason::PageClosed,
            Collection::PageNotFound,
            WatchState::PageNotFound,
            Reason::PageClosed,
            CollectionState::PageNotFound,
        ),
    ] {
        let mut permission = binding(1, Collection::PermissionRequired);
        permission.observation = Some(WatchObservation {
            state: CredentialWatchState::PermissionRequired,
            reason: CredentialWatchReason::PermissionChanged,
            received_at: received,
        });
        let mut page = binding(2, collection);
        page.observation = Some(WatchObservation {
            state,
            reason,
            received_at: received + Duration::from_millis(700),
        });
        let snapshot = initialized(vec![permission, page]);
        for elapsed in [0, 1_000] {
            let status = project(Some(&snapshot), false, now + Duration::from_millis(elapsed));
            assert_eq!(status.availability, Availability::Live);
            assert_eq!(status.bindings.len(), 2);
            for (row, input) in status.bindings.iter().zip(&snapshot.bindings) {
                assert_eq!(row.binding_id, input.binding.binding.binding_id);
                assert_eq!(row.binding_revision, input.binding.revision);
                assert_eq!(row.account_id, input.binding.binding.account_id);
                assert_eq!(row.browser_id, input.binding.binding.browser_id);
                assert_eq!(row.tab_id, input.binding.binding.tab_id);
                assert_eq!(row.collection_error, None);
            }
            let first = &status.bindings[0];
            assert_eq!(first.watch_state, WatchState::PermissionRequired);
            assert_eq!(first.reason, Reason::PermissionChanged);
            assert_eq!(first.collection, CollectionState::PermissionRequired);
            assert_eq!(first.observation_age_ms, Some(900 + elapsed));
            let second = &status.bindings[1];
            assert_eq!(second.watch_state, expected_state);
            assert_eq!(second.reason, expected_reason);
            assert_eq!(second.collection, expected_collection);
            assert_eq!(second.observation_age_ms, Some(200 + elapsed));
        }
    }
}

#[test]
fn collection_errors_preserve_typed_categories() {
    let now = Instant::now();
    for (collection, expected_state, expected_error) in [
        (
            Collection::Rejected {
                code: RefreshCode::DeadlineExceeded,
            },
            CollectionState::Rejected,
            CollectionError::DeadlineExceeded,
        ),
        (
            Collection::Unconfirmed {
                code: RefreshCode::Unavailable,
            },
            CollectionState::Unconfirmed,
            CollectionError::Unavailable,
        ),
        (
            Collection::Unavailable {
                code: RefreshCode::InvalidArgument,
            },
            CollectionState::Unavailable,
            CollectionError::InvalidArgument,
        ),
    ] {
        let status = project(Some(&initialized(vec![binding(1, collection)])), false, now);
        let row = &status.bindings[0];
        assert_eq!(row.collection, expected_state);
        assert_eq!(row.collection_error, Some(expected_error.into()));
        assert_eq!(row.watch_state, WatchState::Unknown);
        assert_eq!(row.reason, Reason::Unknown);
        assert_eq!(row.observation_age_ms, None);
        assert!(
            public_json(&status)["bindings"][0]
                .get("collectionError")
                .is_some_and(|value| !value.is_null())
        );
    }
}

#[test]
fn live_status_json_exposes_only_public_scalar_fields() {
    let now = Instant::now();
    let mut input = binding(
        1,
        Collection::RetryWaiting {
            code: NativeError::Protocol,
            delay_ms: 987_654,
        },
    );
    input.binding.binding.page_url =
        "https://bound.example/private-page-canary?token=private-query-canary".into();
    input.credential = Some(api::CredentialStatus {
        present: true,
        revision: 123,
        phase: api::CredentialPhase::Ready.into(),
        sync: Some(api::CredentialSyncStatus {
            state: api::CredentialSyncState::Synchronized.into(),
            authorized_members: 2,
            pending_members: 0,
            ..Default::default()
        })
        .into(),
        ..Default::default()
    });
    input.receipt = Some(CredentialRefreshReceipt {
        version: trove_browser_contract::VERSION,
        request_id: "40000000-0000-4000-8000-000000000001".into(),
        session_id: "50000000-0000-4000-8000-000000000001".into(),
        expires_at_ms: 123_456_789,
        outcome: CredentialRefreshOutcome::Updated {
            credential_revision: "123".into(),
        },
    });
    input.observation = Some(WatchObservation {
        state: CredentialWatchState::Dirty,
        reason: CredentialWatchReason::RequestObserved,
        received_at: now,
    });
    let mut snapshot = initialized(vec![input]);
    snapshot.last_enrollment = Some(enrollment(EnrollmentState::Rejected, now));
    let status = project(Some(&snapshot), false, now + Duration::from_millis(25));
    assert_eq!(status.bindings.len(), 1);
    assert_eq!(status.bindings[0].collection, CollectionState::RetryWaiting);
    assert_eq!(
        status.bindings[0].collection_error,
        Some(CollectionError::DataLoss.into())
    );
    let wire = public_json(&status).to_string();
    for excluded in [
        snapshot.bindings[0].binding.binding.page_url.as_str(),
        snapshot.bindings[0]
            .binding
            .binding
            .extension_origin
            .as_str(),
        snapshot.bindings[0]
            .receipt
            .as_ref()
            .unwrap()
            .request_id
            .as_str(),
        snapshot.bindings[0]
            .receipt
            .as_ref()
            .unwrap()
            .session_id
            .as_str(),
    ] {
        assert!(!wire.contains(excluded));
    }
    let last = public_json(&status)["lastEnrollment"].to_string();
    for excluded in [
        snapshot.bindings[0].binding.binding.browser_id.as_str(),
        "browserId",
        "tabId",
        "pageUrl",
        "credential",
        "receipt",
    ] {
        assert!(!last.contains(excluded));
    }
}

fn enrollment(state: EnrollmentState, received_at: Instant) -> EnrollmentObservation {
    EnrollmentObservation {
        account_id: "20000000-0000-4000-8000-000000000002".into(),
        provider: "trove.alpha".into(),
        state,
        collection_error: None,
        native_error: None,
        matching_tab_count: None,
        received_at,
    }
}

#[test]
fn last_enrollment_is_visible_before_binding_initialization_and_ages_monotonically() {
    let received_at = Instant::now();
    for state in [EnrollmentState::Preparing, EnrollmentState::Discovering] {
        let snapshot = AutomaticSnapshot {
            last_enrollment: Some(enrollment(state, received_at)),
            ..Default::default()
        };
        for elapsed in [0, 25, 900] {
            let status = project(
                Some(&snapshot),
                false,
                received_at + Duration::from_millis(elapsed),
            );
            assert_eq!(status.availability, Availability::Unknown);
            assert!(status.bindings.is_empty());
            let last = status.last_enrollment.as_option().unwrap();
            assert_eq!(last.state, state);
            assert_eq!(last.account_id, "20000000-0000-4000-8000-000000000002");
            assert_eq!(last.provider, "trove.alpha");
            assert_eq!(last.collection_error, None);
            assert_eq!(last.native_error, None);
            assert_eq!(last.matching_tab_count, None);
            assert_eq!(last.observation_age_ms, elapsed);
            public_json(&status);
        }
    }
}

#[test]
fn last_enrollment_keeps_zero_and_successful_discovery_counts_in_terminal_results() {
    let received_at = Instant::now();
    for (state, count, error) in [
        (EnrollmentState::NoMatchingPage, 0, None),
        (EnrollmentState::AmbiguousPages, 2, None),
        (EnrollmentState::Enrolled, 1, None),
        (
            EnrollmentState::Rejected,
            1,
            Some((RefreshCode::Conflict, CollectionError::Conflict)),
        ),
    ] {
        let mut observed = enrollment(state, received_at);
        observed.matching_tab_count = Some(count);
        observed.collection_error = error.map(|(code, _)| code);
        let snapshot = AutomaticSnapshot {
            last_enrollment: Some(observed),
            ..initialized(Vec::new())
        };
        for source_closed in [false, true] {
            let status = project(
                Some(&snapshot),
                source_closed,
                received_at + Duration::from_millis(60_000),
            );
            assert!(status.bindings.is_empty());
            let last = status.last_enrollment.as_option().unwrap();
            assert_eq!(last.state, state);
            assert_eq!(last.matching_tab_count, Some(count));
            assert_eq!(last.collection_error, error.map(|(_, code)| code.into()));
            assert_eq!(last.native_error, None);
            assert_eq!(last.observation_age_ms, 60_000);
            assert_eq!(
                public_json(&status)["lastEnrollment"]["matchingTabCount"],
                count
            );
        }
    }
}

#[test]
fn last_enrollment_preserves_every_fixed_native_error_name() {
    let now = Instant::now();
    for (native, name) in [
        (NativeError::InvalidRequest, "invalid_request"),
        (NativeError::PermissionRequired, "permission_required"),
        (NativeError::PageNotFound, "page_not_found"),
        (NativeError::PageChanged, "page_changed"),
        (NativeError::NoMedia, "no_media"),
        (NativeError::UnsupportedPage, "unsupported_page"),
        (NativeError::CaptureFailed, "capture_failed"),
        (NativeError::ResourceExhausted, "resource_exhausted"),
        (NativeError::Cancelled, "cancelled"),
        (NativeError::Busy, "busy"),
        (NativeError::Disconnected, "disconnected"),
        (NativeError::Protocol, "protocol"),
        (NativeError::Expired, "expired"),
    ] {
        let mut observed = enrollment(EnrollmentState::Rejected, now);
        observed.native_error = Some(native);
        let snapshot = AutomaticSnapshot {
            last_enrollment: Some(observed),
            ..Default::default()
        };
        let status = project(Some(&snapshot), false, now);
        let last = status.last_enrollment.as_option().unwrap();
        assert_eq!(last.native_error.as_deref(), Some(name));
        assert_eq!(last.matching_tab_count, None);
        assert_eq!(public_json(&status)["lastEnrollment"]["nativeError"], name);
    }
}
