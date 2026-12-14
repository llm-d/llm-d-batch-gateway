//! Status-aware Go HTTP backoff, including Resty's final min/max clamp.
use super::EndpointConfig;
use std::time::{Duration, SystemTime};

pub(super) fn retryable(status: u16, dropped: &str) -> bool {
    if matches!(status, 429 | 503) {
        return dropped != "rejected-ttl-expired";
    }
    status >= 500
}
pub(super) fn delay(
    config: &EndpointConfig,
    status: Option<u16>,
    attempt: u32,
    header: Option<&str>,
    now: SystemTime,
    jitter: f64,
) -> Duration {
    let initial = Duration::from_millis(config.initial_backoff_ms);
    let maximum = Duration::from_millis(config.max_backoff_ms);
    if matches!(status, Some(429 | 503))
        && let Some(delay) = header.and_then(|s| retry_after(s, now))
    {
        return delay.clamp(initial, maximum);
    }
    let base = if status == Some(429) {
        initial.saturating_mul(3)
    } else {
        initial
    };
    let cap = if matches!(status, Some(502..=504)) {
        maximum / 2
    } else {
        maximum
    };
    // cenkalti starts at InitialInterval even when it exceeds MaxInterval;
    // the cap applies only when advancing to the next exponential interval.
    let mut interval = base;
    for _ in 1..attempt.max(1) {
        interval = interval.saturating_mul(2).min(cap);
    }
    interval
        .mul_f64(0.5 + jitter.clamp(0.0, 1.0))
        .clamp(initial, maximum)
}
fn retry_after(value: &str, now: SystemTime) -> Option<Duration> {
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    httpdate::parse_http_date(value)
        .ok()
        .map(|date| date.duration_since(now).unwrap_or_default())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn go_status_and_backoff_vectors() {
        let c = EndpointConfig {
            initial_backoff_ms: 1000,
            max_backoff_ms: 10000,
            ..Default::default()
        };
        for (status, attempt, header, expected) in [
            (429, 1, None, 3000),
            (429, 2, None, 6000),
            (500, 3, None, 4000),
            (502, 5, None, 5000),
            (503, 5, None, 5000),
            (504, 5, None, 5000),
            (429, 1, Some("0"), 1000),
            (503, 1, Some("120"), 10000),
            (503, 1, Some("3"), 3000),
        ] {
            assert_eq!(
                delay(
                    &c,
                    Some(status),
                    attempt,
                    header,
                    SystemTime::UNIX_EPOCH,
                    0.5
                )
                .as_millis(),
                expected
            );
        }
        for (status, expected) in [
            (200, false),
            (400, false),
            (429, true),
            (500, true),
            (503, true),
        ] {
            assert_eq!(retryable(status, ""), expected);
        }
        assert!(!retryable(429, "rejected-ttl-expired"));
        assert!(!retryable(503, "rejected-ttl-expired"));
        assert!(retryable(500, "rejected-ttl-expired"));
        assert_eq!(
            retry_after("Thu, 01 Jan 1970 00:00:03 GMT", SystemTime::UNIX_EPOCH),
            Some(Duration::from_secs(3))
        );
    }
}
