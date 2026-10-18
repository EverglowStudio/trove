//! A local read of the original session, with no browser or Store operations.
use std::time::Instant;

use trove_browser_contract::CredentialRefreshCode;
use trove_browser_helper::native::{
    CredentialWatchReason, CredentialWatchState, Error as NativeError,
};

use super::{AutomaticCollection, AutomaticSnapshot};
use crate::{Management, api};

impl Management {
    /// Read only the existing Host session. No attached/initialized observation
    /// is explicitly unknown, including on hosts without browser listeners.
    pub fn browser_watch_live_status(&self) -> api::BrowserWatchLiveStatus {
        let (snapshot, source_closed) = {
            let source = self
                .browser_credential_states
                .lock()
                .expect("browser credential observation");
            match source.as_ref() {
                Some(source) => (Some(source.borrow().clone()), source.has_changed().is_err()),
                None => (None, false),
            }
        };
        project(snapshot.as_ref(), source_closed, Instant::now())
    }
}

fn project(
    snapshot: Option<&AutomaticSnapshot>,
    source_closed: bool,
    now: Instant,
) -> api::BrowserWatchLiveStatus {
    use api::BrowserWatchAvailability as Availability;
    let Some(snapshot) = snapshot else {
        return api::BrowserWatchLiveStatus {
            availability: Availability::Unknown.into(),
            ..Default::default()
        };
    };
    let availability = if snapshot.closed {
        Availability::Closed
    } else if source_closed || snapshot.failure.is_some() {
        Availability::Unavailable
    } else if snapshot.initialized {
        Availability::Live
    } else {
        Availability::Unknown
    };
    let bindings = if snapshot.initialized {
        snapshot
            .bindings
            .iter()
            .map(|status| {
                let binding = &status.binding.binding;
                let (collection, collection_error) = collection(&status.collection);
                let (watch_state, reason, observation_age_ms) = match &status.observation {
                    Some(observed) => (
                        watch_state(observed.state),
                        reason(observed.reason),
                        now.checked_duration_since(observed.received_at)
                            .and_then(|age| u64::try_from(age.as_millis()).ok()),
                    ),
                    None => (
                        api::BrowserWatchState::Unknown,
                        api::BrowserWatchReason::Unknown,
                        None,
                    ),
                };
                api::BrowserWatchLiveBinding {
                    binding_id: binding.binding_id.clone(),
                    binding_revision: status.binding.revision,
                    account_id: binding.account_id.clone(),
                    browser_id: binding.browser_id.clone(),
                    tab_id: binding.tab_id,
                    collection: collection.into(),
                    collection_error: collection_error.map(Into::into),
                    watch_state: watch_state.into(),
                    reason: reason.into(),
                    observation_age_ms,
                    ..Default::default()
                }
            })
            .collect()
    } else {
        Vec::new()
    };
    api::BrowserWatchLiveStatus {
        availability: availability.into(),
        bindings,
        last_enrollment: snapshot
            .last_enrollment
            .as_ref()
            .map(|observed| api::BrowserEnrollmentObservation {
                account_id: observed.account_id.clone(),
                provider: observed.provider.clone(),
                state: observed.state.into(),
                collection_error: observed.collection_error.map(|code| error(code).into()),
                native_error: observed.native_error.map(|code| native_error(code).into()),
                matching_tab_count: observed.matching_tab_count,
                observation_age_ms: u64::try_from(
                    now.saturating_duration_since(observed.received_at)
                        .as_millis(),
                )
                .unwrap_or(u64::MAX),
                ..Default::default()
            })
            .into(),
        ..Default::default()
    }
}

fn native_error(value: NativeError) -> &'static str {
    match value {
        NativeError::InvalidRequest => "invalid_request",
        NativeError::PermissionRequired => "permission_required",
        NativeError::PageNotFound => "page_not_found",
        NativeError::PageChanged => "page_changed",
        NativeError::NoMedia => "no_media",
        NativeError::UnsupportedPage => "unsupported_page",
        NativeError::CaptureFailed => "capture_failed",
        NativeError::ResourceExhausted => "resource_exhausted",
        NativeError::Cancelled => "cancelled",
        NativeError::Busy => "busy",
        NativeError::Disconnected => "disconnected",
        NativeError::Protocol => "protocol",
        NativeError::Expired => "expired",
    }
}

fn collection(
    value: &AutomaticCollection,
) -> (
    api::BrowserCollectionState,
    Option<api::BrowserCollectionError>,
) {
    use api::BrowserCollectionState as State;
    match value {
        AutomaticCollection::Disabled => (State::Disabled, None),
        AutomaticCollection::Starting => (State::Starting, None),
        AutomaticCollection::Observing => (State::Observing, None),
        AutomaticCollection::Collecting => (State::Collecting, None),
        AutomaticCollection::Writing => (State::Writing, None),
        AutomaticCollection::Saved => (State::Saved, None),
        AutomaticCollection::Conflict => (State::Conflict, None),
        AutomaticCollection::Deleted => (State::Deleted, None),
        AutomaticCollection::Bootstrapping => (State::Bootstrapping, None),
        AutomaticCollection::PermissionRequired => (State::PermissionRequired, None),
        AutomaticCollection::PageChanged => (State::PageChanged, None),
        AutomaticCollection::PageNotFound => (State::PageNotFound, None),
        AutomaticCollection::Unavailable { code } => (State::Unavailable, Some(error(*code))),
        AutomaticCollection::Rejected { code } => (State::Rejected, Some(error(*code))),
        AutomaticCollection::Unconfirmed { code } => (State::Unconfirmed, Some(error(*code))),
        AutomaticCollection::RetryWaiting { code, .. } => (
            State::RetryWaiting,
            Some(error(super::super::Error::Native(*code).code())),
        ),
        AutomaticCollection::Closed => (State::Closed, None),
    }
}

fn error(value: CredentialRefreshCode) -> api::BrowserCollectionError {
    use api::BrowserCollectionError as Code;
    match value {
        CredentialRefreshCode::InvalidArgument => Code::InvalidArgument,
        CredentialRefreshCode::NotFound => Code::NotFound,
        CredentialRefreshCode::PermissionDenied => Code::PermissionDenied,
        CredentialRefreshCode::ResourceExhausted => Code::ResourceExhausted,
        CredentialRefreshCode::FailedPrecondition => Code::FailedPrecondition,
        CredentialRefreshCode::Conflict => Code::Conflict,
        CredentialRefreshCode::Canceled => Code::Canceled,
        CredentialRefreshCode::DeadlineExceeded => Code::DeadlineExceeded,
        CredentialRefreshCode::Unavailable => Code::Unavailable,
        CredentialRefreshCode::Unauthenticated => Code::Unauthenticated,
        CredentialRefreshCode::DataLoss => Code::DataLoss,
        CredentialRefreshCode::Internal => Code::Internal,
        CredentialRefreshCode::Unknown => Code::Unknown,
    }
}

fn watch_state(value: CredentialWatchState) -> api::BrowserWatchState {
    use api::BrowserWatchState as State;
    match value {
        CredentialWatchState::Dirty => State::Dirty,
        CredentialWatchState::PermissionRequired => State::PermissionRequired,
        CredentialWatchState::PageChanged => State::PageChanged,
        CredentialWatchState::PageNotFound => State::PageNotFound,
    }
}

fn reason(value: CredentialWatchReason) -> api::BrowserWatchReason {
    use api::BrowserWatchReason as Reason;
    match value {
        CredentialWatchReason::Subscribed => Reason::Subscribed,
        CredentialWatchReason::CookieChanged => Reason::CookieChanged,
        CredentialWatchReason::RequestObserved => Reason::RequestObserved,
        CredentialWatchReason::PageReady => Reason::PageReady,
        CredentialWatchReason::PageChanged => Reason::PageChanged,
        CredentialWatchReason::PageClosed => Reason::PageClosed,
        CredentialWatchReason::PermissionChanged => Reason::PermissionChanged,
    }
}

#[cfg(test)]
mod tests;
