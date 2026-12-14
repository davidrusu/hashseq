//! When to replace a route before it expires. A route the Capability Authority allowed carries
//! `expires_at` (Unix milliseconds): the decision's validity (`decision_validity_ms`, 1 s..24 h,
//! an hour by default). Its handle ends then, `renew_route` or not, and neither SDK keeps a
//! lease: the holder opens a fresh route in time or loses it.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Refresh this often when `expires_at` cannot be read against the wall clock.
const FALLBACK: Duration = Duration::from_secs(60);
/// The longest validity a policy can set, with a margin.
const MAX_VALIDITY_MS: u64 = 25 * 3600 * 1000;
/// Never refresh more often than this.
const MIN_GAP: Duration = Duration::from_millis(500);

/// When to refresh a route expiring at `expires_at`: halfway there. `None` when it never expires.
pub(crate) fn refresh_at(expires_at: Option<u64>) -> Option<Instant> {
    let now_ms = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_millis() as u64;
    Some(Instant::now() + refresh_in(expires_at?, now_ms))
}

/// Half the time left until `expires_at`. logosd writes Unix milliseconds; seconds,
/// microseconds and nanoseconds are read too, whichever lands within a policy's validity of
/// `now_ms`, so a change of unit degrades to an early refresh, not a lost route.
fn refresh_in(expires_at: u64, now_ms: u64) -> Duration {
    for unit_ns in [1_000_000u64, 1_000_000_000, 1_000, 1] {
        let at_ms = (expires_at as u128 * unit_ns as u128 / 1_000_000) as u64;
        if at_ms > now_ms && at_ms - now_ms <= MAX_VALIDITY_MS {
            return Duration::from_millis((at_ms - now_ms) / 2).max(MIN_GAP);
        }
    }
    FALLBACK
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_797_000_000_000; // ms, December 2026

    #[test]
    fn refreshes_halfway_in_any_epoch_unit() {
        let hour = 3_600_000;
        assert_eq!(refresh_in(NOW + hour, NOW), Duration::from_secs(1800));
        assert_eq!(refresh_in((NOW + hour) / 1000, NOW), Duration::from_secs(1800));
        assert_eq!(refresh_in((NOW + hour) * 1000, NOW), Duration::from_secs(1800));
        assert_eq!(refresh_in((NOW + hour) * 1_000_000, NOW), Duration::from_secs(1800));
    }

    #[test]
    fn short_and_unreadable_expiries() {
        assert_eq!(refresh_in(NOW + 400, NOW), MIN_GAP);
        assert_eq!(refresh_in(NOW - 5, NOW), FALLBACK); // already past: try soon
        assert_eq!(refresh_in(42, NOW), FALLBACK); // a monotonic clock, not the epoch
    }
}
