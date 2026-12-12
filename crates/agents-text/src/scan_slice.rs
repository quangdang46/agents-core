//! Port of `packages/server/src/server/file-observer/internal/scan-slice.ts`.
//!
//! The TS budget reads `performance.now()` and yields via `setImmediate`.
//! The port makes the clock explicit: callers pass `now_ms` and decide
//! when to yield, keeping the stride/expiry arithmetic pure.

pub const SCAN_YIELD_BUDGET_MS: f64 = 8.0;
pub const SCAN_YIELD_CHECK_STRIDE: u64 = 256;

/// Cooperative time-slice budget state (`createScanSliceBudget`).
#[derive(Debug, Clone)]
pub struct ScanSliceBudget {
    slice_started_at: f64,
    entries_since_check: u64,
}

/// One `shouldYield()` step as pure arithmetic on explicit state:
/// returns `(yielded, entries_since_check_after)`.
pub fn should_yield_step(
    slice_started_at: f64,
    entries_since_check: u64,
    now_ms: f64,
) -> (bool, u64) {
    let next = entries_since_check + 1;
    if next < SCAN_YIELD_CHECK_STRIDE {
        return (false, next);
    }
    (now_ms - slice_started_at >= SCAN_YIELD_BUDGET_MS, 0)
}

impl ScanSliceBudget {
    pub fn new(started_at: f64) -> Self {
        Self {
            slice_started_at: started_at,
            entries_since_check: 0,
        }
    }

    /// `shouldYield()` at time `now_ms`.
    pub fn should_yield(&mut self, now_ms: f64) -> bool {
        let (yielded, counter) =
            should_yield_step(self.slice_started_at, self.entries_since_check, now_ms);
        self.entries_since_check = counter;
        yielded
    }

    /// `isExpired()` at time `now_ms`.
    pub fn is_expired(&self, now_ms: f64) -> bool {
        now_ms - self.slice_started_at >= SCAN_YIELD_BUDGET_MS
    }

    /// `yield()`: reset the slice at `now_ms` (the caller yields to the
    /// event loop between calls).
    pub fn yield_now(&mut self, now_ms: f64) {
        self.entries_since_check = 0;
        self.slice_started_at = now_ms;
    }
}
