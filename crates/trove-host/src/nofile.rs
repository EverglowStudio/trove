//! Raise the process open-file descriptor (`RLIMIT_NOFILE`) soft limit early at
//! host startup so concurrent multi-segment ingest and remux pipelines (and all
//! child plugin processes they spawn) do not hit `EMFILE` under low default soft
//! limits such as 1024.

use nix::{
    errno::Errno,
    sys::resource::{Resource, getrlimit, setrlimit},
};

/// Default soft open-file descriptor target requested at host startup.
pub const DEFAULT_NOFILE_TARGET: u64 = 65_536;

/// Fallback cap for macOS kernels that clamp `RLIMIT_NOFILE` to `OPEN_MAX` (10,240)
/// with `EINVAL` when `rlim_max` is `RLIM_INFINITY`.
#[cfg(target_os = "macos")]
const MACOS_OPEN_MAX_FALLBACK: u64 = 10_240;

/// Observed `RLIMIT_NOFILE` state after attempting to raise the soft limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NofileLimit {
    pub previous_soft: u64,
    pub soft: u64,
    pub hard: u64,
    pub raised: bool,
}

/// Compute the new `RLIMIT_NOFILE` soft limit to request, or `None` if `soft`
/// already meets or exceeds `hard.min(desired)`. Never lowers an existing limit
/// and never requests a soft limit above `hard`.
pub fn compute_nofile_target(soft: u64, hard: u64, desired: u64) -> Option<u64> {
    let target = hard.min(desired);
    (soft < target).then_some(target)
}

/// Raise `RLIMIT_NOFILE` soft limit up to `hard.min(desired)` without lowering
/// an already-higher soft limit. On macOS, falls back to `hard.min(10_240)` if
/// the kernel rejects a higher target with `EINVAL`.
pub fn raise_nofile_soft_limit(desired: u64) -> std::result::Result<NofileLimit, Errno> {
    let (soft, hard) = getrlimit(Resource::RLIMIT_NOFILE)?;

    let Some(target) = compute_nofile_target(soft, hard, desired) else {
        return Ok(NofileLimit {
            previous_soft: soft,
            soft,
            hard,
            raised: false,
        });
    };

    match setrlimit(Resource::RLIMIT_NOFILE, target, hard) {
        Ok(()) => Ok(NofileLimit {
            previous_soft: soft,
            soft: target,
            hard,
            raised: true,
        }),
        #[cfg(target_os = "macos")]
        Err(Errno::EINVAL) => {
            let fallback_desired = desired.min(MACOS_OPEN_MAX_FALLBACK);
            let Some(fallback) = compute_nofile_target(soft, hard, fallback_desired) else {
                return Ok(NofileLimit {
                    previous_soft: soft,
                    soft,
                    hard,
                    raised: false,
                });
            };
            if fallback >= target {
                return Err(Errno::EINVAL);
            }
            setrlimit(Resource::RLIMIT_NOFILE, fallback, hard)?;
            Ok(NofileLimit {
                previous_soft: soft,
                soft: fallback,
                hard,
                raised: true,
            })
        }
        Err(err) => Err(err),
    }
}

/// Best-effort startup helper raising `RLIMIT_NOFILE` to `DEFAULT_NOFILE_TARGET`.
/// Logs a non-fatal warning if the OS rejects the raise so host startup never fails.
pub fn ensure_default_nofile_soft_limit() {
    match raise_nofile_soft_limit(DEFAULT_NOFILE_TARGET) {
        Ok(limit) if limit.raised => {
            tracing::info!(
                target: "trove::host",
                previous_soft = limit.previous_soft,
                soft = limit.soft,
                hard = limit.hard,
                "raised RLIMIT_NOFILE soft limit"
            );
        }
        Ok(_) => {}
        Err(error) => {
            tracing::warn!(
                target: "trove::host",
                error = %error,
                desired = DEFAULT_NOFILE_TARGET,
                "failed to raise RLIMIT_NOFILE soft limit; continuing with inherited limit"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compute_nofile_target_raises_only_when_below_capped_desired() {
        // Standard container default: soft=1024, hard=524288 -> raise to 65536.
        assert_eq!(compute_nofile_target(1024, 524_288, 65_536), Some(65_536));
        // Hard limit below desired caps target at hard.
        assert_eq!(compute_nofile_target(1024, 8_192, 65_536), Some(8_192));
        // Infinite hard limit (u64::MAX) caps cleanly at desired.
        assert_eq!(compute_nofile_target(256, u64::MAX, 65_536), Some(65_536));
        // Existing soft equal to desired or hard is a no-op.
        assert_eq!(compute_nofile_target(65_536, 524_288, 65_536), None);
        assert_eq!(compute_nofile_target(8_192, 8_192, 65_536), None);
        // Never lowers an already-higher soft limit.
        assert_eq!(compute_nofile_target(131_072, 524_288, 65_536), None);
        // Zero desired never lowers soft.
        assert_eq!(compute_nofile_target(1024, 524_288, 0), None);
    }

    #[test]
    fn raise_nofile_soft_limit_succeeds_and_never_lowers_existing_soft_limit() {
        let (before_soft, before_hard) = getrlimit(Resource::RLIMIT_NOFILE).unwrap();

        let outcome = raise_nofile_soft_limit(DEFAULT_NOFILE_TARGET)
            .expect("raising RLIMIT_NOFILE soft limit must succeed on host");
        assert_eq!(outcome.previous_soft, before_soft);
        assert_eq!(outcome.hard, before_hard);
        assert!(
            outcome.soft >= before_soft,
            "soft limit must never decrease: before={before_soft}, after={}",
            outcome.soft
        );
        assert!(outcome.soft <= before_hard);

        // Requesting a lower desired limit must be a strict no-op and preserve the current soft limit.
        let lower = raise_nofile_soft_limit(outcome.soft.saturating_sub(1))
            .expect("lower target must succeed as no-op");
        assert!(!lower.raised);
        assert_eq!(lower.soft, outcome.soft);

        let (after_soft, _) = getrlimit(Resource::RLIMIT_NOFILE).unwrap();
        assert_eq!(after_soft, outcome.soft);
    }
}
