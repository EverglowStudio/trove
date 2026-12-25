//! Scheduling policy only. No provider message, body or selector is inspected or logged here.
use crate::{Error, api::TaskPhase};
use connectrpc::{ConnectError, ErrorCode};

pub(crate) const QUICK_RETRIES: u32 = 5;
// Remember one more failure to distinguish the first slow retry from a sustained outage.
pub(super) const SUBSCRIPTION_STREAK: u32 = QUICK_RETRIES + 1;
pub(crate) const RATE_LIMITED: &str = "rate_limited";
pub(crate) const COOLDOWN_MS: i64 = 300_000;
/// Hard cumulative attempt cap for a single retained rate-limited subscription job.
pub(crate) const MAX_RESUMABLE_ATTEMPTS: u32 = 12;
/// Maximum consecutive zero-progress rate-limited retries before settling and reclaiming staging.
pub(crate) const MAX_RESUMABLE_ZERO_PROGRESS_ATTEMPTS: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
    Network,
    Limited(i64),
    Capacity,
    Other,
}

fn number(value: &str) -> Option<u64> {
    value
        .bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| value.parse().ok())
        .flatten()
}

fn split_after(label: &str) -> (&str, Option<i64>) {
    if let Some((base, seconds)) = label.rsplit_once("/retry_after_")
        && let Some(seconds) = number(seconds)
    {
        return (base, Some(seconds.min(86_400) as i64 * 1000));
    }
    (label, None)
}

pub(super) fn plugin_limit_wait_ms(
    code: ErrorCode,
    label: Option<&str>,
    after_ms: i64,
) -> Option<i64> {
    let (base, stored) = split_after(label?);
    let wait = after_ms.max(stored.unwrap_or(0));
    (code == ErrorCode::ResourceExhausted && base == "plugin.rpc/resource_exhausted" && wait > 0)
        .then_some(wait)
}

/// Return the server wait floor (ms) when a failure is a resumable provider
/// rate limit (`plugin.rpc/resource_exhausted` with a positive `retry-after`,
/// or a classified HTTP 429 rate limit on `ResourceExhausted`/`Unavailable`).
///
/// True capacity errors (`ResourceExhausted`/`OutOfRange` without retry-after,
/// `publication/capacity`, `*.budget/used_X/limit_Y`), source/content changes,
/// auth/permission denials, and protocol/argument failures always return `None`.
pub(super) fn resumable_rate_limit_wait_ms(
    code: ErrorCode,
    label: Option<&str>,
    after_ms: i64,
) -> Option<i64> {
    if !matches!(code, ErrorCode::ResourceExhausted | ErrorCode::Unavailable) {
        return None;
    }
    if let Some(wait) = plugin_limit_wait_ms(code, label, after_ms) {
        return Some(wait);
    }
    match Fault::classify(code, label) {
        Fault::Limited(floor) => Some(COOLDOWN_MS.max(floor).max(after_ms)),
        _ => None,
    }
}

pub(crate) fn has_permission_denial_detail(label: &str) -> bool {
    let (base, _) = split_after(label);
    base.strip_prefix("plugin.rpc/permission_denied/")
        .is_some_and(|detail| !detail.is_empty())
}

/// Recover the Connect error code from a persisted `plugin.rpc/<code>...` or
/// `connect/<code>...` diagnostic label when settling a post-crash failed run.
pub(crate) fn diagnostic_label_error_code(label: &str) -> Option<ErrorCode> {
    let (base, _) = split_after(label);
    let rest = base
        .strip_prefix("plugin.rpc/")
        .or_else(|| base.strip_prefix("connect/"))?;
    let segment = rest.split('/').next()?;
    match segment {
        "canceled" | "cancelled" => Some(ErrorCode::Canceled),
        "unknown" => Some(ErrorCode::Unknown),
        "invalid_argument" => Some(ErrorCode::InvalidArgument),
        "deadline_exceeded" => Some(ErrorCode::DeadlineExceeded),
        "not_found" => Some(ErrorCode::NotFound),
        "already_exists" => Some(ErrorCode::AlreadyExists),
        "permission_denied" => Some(ErrorCode::PermissionDenied),
        "resource_exhausted" => Some(ErrorCode::ResourceExhausted),
        "failed_precondition" => Some(ErrorCode::FailedPrecondition),
        "aborted" => Some(ErrorCode::Aborted),
        "out_of_range" => Some(ErrorCode::OutOfRange),
        "unimplemented" => Some(ErrorCode::Unimplemented),
        "internal" => Some(ErrorCode::Internal),
        "unavailable" => Some(ErrorCode::Unavailable),
        "data_loss" => Some(ErrorCode::DataLoss),
        "unauthenticated" => Some(ErrorCode::Unauthenticated),
        _ => None,
    }
}

/// Reconstruct a provider floor independently of the mutable next-check time.
pub(crate) fn provider_wait_ms(label: &str) -> Option<i64> {
    let (base, after) = split_after(label);
    if base.ends_with(".http_429") {
        Some(COOLDOWN_MS.max(after.unwrap_or(0)))
    } else {
        after
    }
}

/// Keep a typed Retry-After on any failure across restarts. Use only
/// the stored diagnostic and bounded seconds, never the header value itself.
pub(crate) fn history_label(
    code: ErrorCode,
    label: String,
    after_ms: i64,
) -> crate::Result<String> {
    if after_ms <= provider_wait_ms(&label).unwrap_or(0) {
        return Ok(label);
    }
    let (base, floor) = split_after(&label);
    let seconds = (after_ms.max(floor.unwrap_or(0)).min(86_400_000) + 999) / 1000;
    let suffix = format!("/retry_after_{seconds}");
    let label = if base.len() + suffix.len() <= 128 {
        format!("{base}{suffix}")
    } else if base.ends_with(".http_429") {
        format!("connect.http_429{suffix}")
    } else {
        format!("connect/{}{suffix}", code.as_str())
    };
    crate::error::remember_stored_label(label.clone())?;
    Ok(label)
}

// Only implementation and input-contract failures are candidates for a
// replacement check. Never treat remote access failures as local repairs.
pub(crate) fn allows_replacement(code: ErrorCode, label: Option<&str>) -> bool {
    matches!(
        code,
        ErrorCode::Unimplemented | ErrorCode::InvalidArgument | ErrorCode::Internal
    ) && !access_failure(code, label)
        && Fault::classify(code, label) == Fault::Other
}

fn access_failure(code: ErrorCode, label: Option<&str>) -> bool {
    let (base, _) = split_after(label.unwrap_or_default());
    matches!(
        code,
        ErrorCode::PermissionDenied | ErrorCode::Unauthenticated
    ) || base.ends_with(".http_403")
        || base.ends_with(".http_401")
}

// This exemption shortens only the local interval. The caller must still
// apply provider_wait_ms independently, even on a new artifact.
pub(crate) fn allows_manual(code: ErrorCode, label: Option<&str>) -> bool {
    !access_failure(code, label) && Fault::classify(code, label).can_verify(code)
}

fn jitter(base: i64) -> i64 {
    // UUIDv7's low bits are random. Add up to 50% to spread simultaneous failures.
    let random = uuid::Uuid::now_v7().as_u128() as u32;
    base + i64::from(random) % (base / 2 + 1)
}

impl Fault {
    fn can_verify(self, code: ErrorCode) -> bool {
        self == Self::Capacity || (self == Self::Other && code == ErrorCode::DataLoss)
    }

    pub(crate) fn classify(code: ErrorCode, label: Option<&str>) -> Self {
        let (label, after) = split_after(label.unwrap_or_default());
        if label.ends_with(".http_429") {
            return Self::Limited(after.unwrap_or(0));
        }
        if label == "publication/capacity" {
            return Self::Capacity;
        }
        if let Some((_, amounts)) = label.rsplit_once(".budget/used_")
            && let Some((used, limit)) = amounts.split_once("/limit_")
            && number(used).is_some()
            && number(limit).is_some()
        {
            return Self::Capacity;
        }
        match code {
            ErrorCode::Unavailable | ErrorCode::DeadlineExceeded => Self::Network,
            ErrorCode::ResourceExhausted | ErrorCode::OutOfRange => Self::Capacity,
            _ => Self::Other,
        }
    }

    pub(crate) fn plan(self, interval_secs: u32, previous: u32, retry_after_ms: i64) -> Decision {
        let interval_ms = i64::from(interval_secs) * 1000;
        let (reason, delay) = match self {
            Self::Network if previous < QUICK_RETRIES => ("network", jitter(2_000i64 << previous)),
            Self::Network => ("exhausted", interval_ms.max(COOLDOWN_MS)),
            Self::Limited(floor) => (RATE_LIMITED, COOLDOWN_MS.max(floor)),
            Self::Capacity => ("capacity", interval_ms.max(COOLDOWN_MS)),
            Self::Other => ("interval", interval_ms.max(COOLDOWN_MS)),
        };
        Decision {
            reason,
            wait_ms: delay.max(retry_after_ms),
            attempt: previous.saturating_add(1),
            provider_delay: matches!(self, Self::Limited(_)) || retry_after_ms > 0,
        }
    }

    // A long polling interval is appropriate after success. Waiting that long
    // for a failed head check also stalls every due history page behind it.
    pub(super) fn subscription_plan(
        self,
        interval_secs: u32,
        previous: u32,
        retry_after_ms: i64,
        code: ErrorCode,
        label: Option<&str>,
    ) -> Decision {
        if self != Self::Network || access_failure(code, label) {
            return self.plan(interval_secs, previous, retry_after_ms);
        }
        let floor = retry_after_ms.max(label.and_then(provider_wait_ms).unwrap_or(0));
        let mut decision = self.plan(interval_secs, previous, floor);
        if previous >= QUICK_RETRIES {
            let base = if previous == QUICK_RETRIES {
                COOLDOWN_MS
            } else {
                2 * COOLDOWN_MS
            };
            decision.wait_ms = decision.wait_ms.min(jitter(base)).max(floor);
        }
        decision
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Decision {
    pub(crate) wait_ms: i64,
    pub(crate) reason: &'static str,
    pub(crate) attempt: u32,
    pub(crate) provider_delay: bool,
}

impl Decision {
    pub(crate) fn log(
        self,
        command: &str,
        subscription: Option<&str>,
        provider: Option<&str>,
        code: ErrorCode,
    ) {
        tracing::warn!(target: "trove::management", event="schedule.retry",
            job_id=command, subscription_id=subscription, provider_id=provider,
            error_code=code.grpc_code(), phase=TaskPhase::Queued as i32,
            retry_decision=self.reason, retry_wait_ms=self.wait_ms, retry_attempt=self.attempt,
            duration_ms=self.wait_ms, "scheduled retry");
    }
}

/// Honor the longest valid Retry-After across all headers and trailers of
/// the first Connect error in the primary chain.
pub(crate) fn server_wait_ms(error: &Error, now: i64) -> i64 {
    let mut source: &(dyn std::error::Error + 'static) = error;
    for _ in 0..weft_host_logging::MAX_ERROR_DEPTH {
        if let Some(rpc) = source.downcast_ref::<ConnectError>().or_else(|| {
            source
                .downcast_ref::<std::sync::Arc<ConnectError>>()
                .map(AsRef::as_ref)
        }) {
            return rpc_wait_ms(rpc, now);
        }
        let Some(next) = source.source() else { break };
        source = next;
    }
    0
}

pub(crate) fn rpc_wait_ms(rpc: &ConnectError, now: i64) -> i64 {
    let wait = [rpc.response_headers(), rpc.trailers()]
        .into_iter()
        .flat_map(|headers| headers.get_all("retry-after"))
        .filter_map(|value| {
            let value = value.to_str().ok()?.trim();
            if !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()) {
                // An oversized decimal is still a wait, never an absent header.
                let seconds = value.parse::<u64>().unwrap_or(u64::MAX);
                return Some(seconds.min(86_400) as i64 * 1000);
            }
            let date = rc_zip::chrono::DateTime::parse_from_rfc2822(value).ok()?;
            Some(
                date.timestamp_millis()
                    .saturating_sub(now)
                    .clamp(0, 86_400_000),
            )
        })
        .max()
        .unwrap_or(0);
    // The exact explicit quality limit is shared across both account
    // windows. Local budget deferrals must not delay ordinary imports.
    if wait == 0
        && rpc.code == ErrorCode::ResourceExhausted
        && rpc.message.as_deref() == Some("quality_rate_limited")
    {
        COOLDOWN_MS
    } else {
        wait
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn outage_rechecks_bound_only_local_network_delays() {
        let plan = |interval, previous, code, label, after| {
            Fault::classify(code, label).subscription_plan(interval, previous, after, code, label)
        };
        for code in [ErrorCode::DeadlineExceeded, ErrorCode::Unavailable] {
            let slow = plan(86_400, QUICK_RETRIES, code, None, 0);
            assert_eq!(slow.reason, "exhausted");
            assert!(!slow.provider_delay);
            assert!((300_000..=450_000).contains(&slow.wait_ms));
            let later = plan(86_400, SUBSCRIPTION_STREAK, code, None, 0);
            assert!((600_000..=900_000).contains(&later.wait_ms));
            assert_eq!(plan(1, QUICK_RETRIES, code, None, 0).wait_ms, COOLDOWN_MS);
            assert_eq!(
                plan(540, SUBSCRIPTION_STREAK, code, None, 0).wait_ms,
                540_000
            );
            for (label, wait) in [
                ("fixture.http_401", 14_400_000),
                ("fixture.http_403", 14_400_000),
                ("fixture.http_429/retry_after_1200", 1_200_000),
                ("plugin.rpc/unavailable/retry_after_1800", 1_800_000),
            ] {
                let d = plan(14_400, SUBSCRIPTION_STREAK, code, Some(label), 0);
                assert_eq!(d.wait_ms, wait);
            }
            let d = plan(
                14_400,
                QUICK_RETRIES,
                code,
                Some("connect/unavailable/retry_after_901"),
                1_200_000,
            );
            assert_eq!(d.wait_ms, 1_200_000);
            assert!(d.provider_delay);
        }
        for code in [
            ErrorCode::PermissionDenied,
            ErrorCode::DataLoss,
            ErrorCode::ResourceExhausted,
        ] {
            assert_eq!(
                plan(14_400, SUBSCRIPTION_STREAK, code, None, 0).wait_ms,
                14_400_000
            );
        }
    }

    #[test]
    fn schedule_retry_network_is_jittered_bounded_and_respects_provider_limits() {
        for prior in 0..QUICK_RETRIES {
            let wait = Fault::Network.plan(3600, prior, 0).wait_ms;
            assert!(((2000 << prior)..=(3000 << prior)).contains(&wait));
        }
        assert_eq!(
            Fault::Network.plan(3600, QUICK_RETRIES, 0).wait_ms,
            3_600_000
        );
        assert_eq!(Fault::Network.plan(1, u32::MAX, 0).wait_ms, COOLDOWN_MS);
        assert_eq!(Fault::Network.plan(3600, 0, 90_000).wait_ms, 90_000);
        let fault = |label| Fault::classify(ErrorCode::Unavailable, Some(label));
        assert_eq!(fault("provider.http_429"), Fault::Limited(0));
        assert_eq!(
            fault("provider.http_429/retry_after_3600")
                .plan(1, 0, 0)
                .wait_ms,
            3_600_000
        );
        assert_eq!(
            fault("provider.http_429/retry_after_18446744073709551615"),
            Fault::Limited(86_400_000)
        );
        assert_eq!(
            fault("provider.budget/used_18446744073709551615/limit_1"),
            Fault::Capacity
        );
        for code in [
            ErrorCode::InvalidArgument,
            ErrorCode::ResourceExhausted,
            ErrorCode::DataLoss,
        ] {
            assert!(Fault::classify(code, None).plan(1, 0, 0).wait_ms >= COOLDOWN_MS);
        }
    }

    #[test]
    fn schedule_retry_provider_floor_keeps_the_larger_header_or_429_delay() {
        let code = ErrorCode::Unavailable;
        for (label, header, expected) in [
            ("fixture.http_429", 0, COOLDOWN_MS),
            ("fixture.http_429/retry_after_900", 60_000, 900_000),
            ("fixture.http_429/retry_after_60", 900_000, 900_000),
            ("connect/unavailable", 61_100, 62_000),
        ] {
            let saved = history_label(code, label.into(), header).unwrap();
            assert_eq!(provider_wait_ms(&saved), Some(expected));
        }
        assert_eq!(provider_wait_ms("connect/unavailable"), None);
        assert_eq!(provider_wait_ms("fixture.budget/used_2/limit_1"), None);
    }

    #[test]
    fn schedule_retry_manual_verification_preserves_throttling() {
        for code in [ErrorCode::PermissionDenied, ErrorCode::Unauthenticated] {
            assert!(!allows_manual(code, Some("publication/capacity")));
            assert!(!allows_replacement(code, None));
        }
        for label in ["fixture.http_401", "fixture.http_403", "fixture.http_429"] {
            assert!(!allows_manual(ErrorCode::DataLoss, Some(label)));
            assert!(!allows_replacement(ErrorCode::InvalidArgument, Some(label)));
        }
        assert!(!allows_replacement(ErrorCode::Unavailable, None));
        let capacity = ErrorCode::ResourceExhausted;
        let data_loss = ErrorCode::DataLoss;
        for code in [capacity, data_loss] {
            assert!(allows_manual(code, None));
            assert!(!allows_manual(code, Some("provider.http_429")));
            assert!(!allows_manual(
                code,
                Some("provider.http_429/retry_after_0")
            ));
            let label = history_label(code, "publication/capacity".into(), 60_000).unwrap();
            assert_eq!(provider_wait_ms(&label), Some(60_000));
        }
        assert!(!allows_manual(ErrorCode::Unavailable, None));
    }

    #[test]
    fn schedule_retry_reads_only_typed_retry_after() {
        let mut rpc = ConnectError::unavailable("retry-after: 9999");
        rpc.response_headers_mut()
            .append("retry-after", b"\xff".as_slice().try_into().unwrap());
        for value in ["invalid", "60", "10"] {
            rpc.response_headers_mut()
                .append("retry-after", value.parse().unwrap());
        }
        for value in ["5", "Thu, 01 Jan 1970 00:02:00 GMT", "-1"] {
            rpc.trailers_mut()
                .append("retry-after", value.parse().unwrap());
        }
        let cause = Error::Ingest(weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(
            Arc::new(rpc),
        )));
        assert_eq!(server_wait_ms(&cause, 500), 119_500);
        assert_eq!(server_wait_ms(&cause, 100_000), 60_000);
    }

    #[test]
    fn schedule_retry_ignores_unusable_metadata_and_nested_rpc() {
        let mut nested = ConnectError::unavailable("fixture");
        nested
            .trailers_mut()
            .insert("retry-after", "900".parse().unwrap());
        let mut rpc = ConnectError::unavailable("retry-after: 9999").with_source(nested);
        rpc.response_headers_mut()
            .append("retry-after", "-1".parse().unwrap());
        rpc.trailers_mut()
            .append("retry-after", "invalid".parse().unwrap());
        assert_eq!(server_wait_ms(&Error::Catalog(Arc::new(rpc)), 500), 0);
    }

    #[test]
    fn schedule_retry_bounds_duplicate_retry_after_for_direct_rpc() {
        use weft_core::{files::FileError, managed_files::ManagedFileError};

        for (value, expected) in [
            ("60", 60_000),
            ("18446744073709551616", 86_400_000),
            ("18446744073709551616x", 1_000),
            (" 00012 ", 12_000),
            ("86401", 86_400_000),
            ("Sat, 03 Jan 1970 00:00:00 GMT", 86_400_000),
        ] {
            let mut rpc = ConnectError::unavailable("fixture");
            for header in ["1", value] {
                rpc.response_headers_mut()
                    .append("retry-after", header.parse().unwrap());
            }
            let file = ManagedFileError::File(FileError::Remote(rpc));
            let cause = Error::Ingest(weft_ingest::Error::Cas(Arc::new(file)));
            let wait = server_wait_ms(&cause, 0);
            assert_eq!(wait, expected);
            let fault = Fault::classify(ErrorCode::Unavailable, Some("fixture.http_429"));
            assert_eq!(fault.plan(1, 0, wait).wait_ms, expected.max(300_000));
        }
    }

    #[test]
    fn schedule_retry_follows_nested_primary_errors_only() {
        use weft_ingest::Error as IngestError;
        let provider = |seconds: &str| {
            let mut rpc = ConnectError::unavailable("fixture");
            rpc.response_headers_mut()
                .insert("retry-after", seconds.parse().unwrap());
            IngestError::Provider(weft_plugin_host::Error::Rpc(Arc::new(rpc)))
        };
        for (primary, expected) in [(provider("75"), 75_000), (IngestError::Closed, 0)] {
            let error = Error::Cleanup {
                cause: Arc::new(Error::Ingest(IngestError::Cleanup {
                    cause: Arc::new(primary),
                    cleanup: Arc::new(provider("900")),
                })),
                cleanup: Arc::new(Error::Ingest(provider("3600"))),
            };
            assert_eq!(server_wait_ms(&error, 0), expected);
        }
    }

    #[test]
    fn resumable_rate_limit_rejects_capacity_auth_and_non_retry_errors() {
        use ErrorCode::*;
        // Positive cases: explicit plugin rate limit with retry-after or HTTP 429.
        assert_eq!(
            resumable_rate_limit_wait_ms(
                ResourceExhausted,
                Some("plugin.rpc/resource_exhausted"),
                5_000,
            ),
            Some(5_000)
        );
        assert_eq!(
            resumable_rate_limit_wait_ms(
                ResourceExhausted,
                Some("plugin.rpc/resource_exhausted/retry_after_9"),
                0,
            ),
            Some(9_000)
        );
        assert_eq!(
            resumable_rate_limit_wait_ms(
                ResourceExhausted,
                Some("plugin.rpc/resource_exhausted/provider.http_429"),
                15_000,
            ),
            Some(COOLDOWN_MS)
        );
        assert_eq!(
            resumable_rate_limit_wait_ms(Unavailable, Some("provider.http_429/retry_after_600"), 0,),
            Some(600_000)
        );

        // Negative cases: capacity without retry-after, budgets, OutOfRange, auth, source/data errors.
        for (code, label, after) in [
            (ResourceExhausted, None, 0),
            (ResourceExhausted, None, 60_000),
            (ResourceExhausted, Some("plugin.rpc/resource_exhausted"), 0),
            (
                ResourceExhausted,
                Some("plugin.rpc/resource_exhausted/retry_after_0"),
                0,
            ),
            (ResourceExhausted, Some("publication/capacity"), 60_000),
            (
                ResourceExhausted,
                Some("provider.budget/used_10/limit_10"),
                60_000,
            ),
            (
                OutOfRange,
                Some("plugin.rpc/resource_exhausted/retry_after_10"),
                10_000,
            ),
            (DataLoss, Some("provider.http_429"), 10_000),
            (NotFound, Some("provider.http_429"), 10_000),
            (PermissionDenied, Some("provider.http_429"), 10_000),
            (Unauthenticated, Some("provider.http_429"), 10_000),
            (FailedPrecondition, Some("provider.http_429"), 10_000),
            (InvalidArgument, Some("provider.http_429"), 10_000),
            (Canceled, Some("provider.http_429"), 10_000),
            (Unavailable, Some("plugin.rpc/unavailable"), 10_000),
        ] {
            assert_eq!(
                resumable_rate_limit_wait_ms(code, label, after),
                None,
                "unexpectedly retained ({code:?}, {label:?}, {after})"
            );
        }
    }
}
