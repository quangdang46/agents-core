//! Port of `packages/server/src/server/hub/relationship-retry.ts`.
//!
//! The TS policy takes an injected `random` (default `Math.random`); the
//! port takes the random value as a parameter so the delay stays pure.

const INITIAL_DELAY_MS: f64 = 500.0;
const MAX_BASE_DELAY_MS: f64 = 30_000.0;
const MIN_JITTER_FACTOR: f64 = 0.75;
const JITTER_RANGE: f64 = 0.5;

/// `BoundedExponentialHubRetryPolicy.delay(attempt)` for one random draw.
pub fn hub_retry_delay(attempt: f64, random: f64) -> i64 {
    let base = (INITIAL_DELAY_MS * 2f64.powf(attempt)).min(MAX_BASE_DELAY_MS);
    let jitter = MIN_JITTER_FACTOR + random * JITTER_RANGE;
    ((base * jitter).round() as i64).max(1)
}
