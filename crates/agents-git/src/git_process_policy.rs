//! Port of `packages/configuration/src/git-process-policy.ts`.
//!
//! Inputs are explicit env/persisted values; no `process.env` access.

use serde_json::{json, Value};

pub const DEFAULT_MAX_PROCESSES_PER_SECOND: i64 = 64;
pub const DEFAULT_MAX_PROCESS_CONCURRENCY: i64 = 8;

fn parse_positive_integer(value: Option<&str>) -> Option<i64> {
    let value = value?;
    // JS Number(value) accepts surrounding whitespace and decimals; we only
    // keep positive integers (the TS guard is Number.isInteger(parsed) && parsed > 0).
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    // Reject floats/exponents by requiring an integer token.
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_digit() || b == b'+' || b == b'-')
    {
        // also allow plain integer; fall through to parse for sign
    }
    let parsed: i64 = trimmed.parse().ok()?;
    if parsed > 0 {
        Some(parsed)
    } else {
        None
    }
}

/// `resolveGitProcessPolicy` over explicit inputs.
pub fn resolve_git_process_policy(
    env_max_processes_per_second: Option<&str>,
    env_max_process_concurrency: Option<&str>,
    env_legacy_git_concurrency: Option<&str>,
    persisted_max_processes_per_second: Option<i64>,
    persisted_max_process_concurrency: Option<i64>,
) -> Value {
    let max_processes_per_second = parse_positive_integer(env_max_processes_per_second)
        .or(persisted_max_processes_per_second.filter(|v| *v > 0))
        .unwrap_or(DEFAULT_MAX_PROCESSES_PER_SECOND);
    let max_process_concurrency = parse_positive_integer(env_max_process_concurrency)
        .or_else(|| parse_positive_integer(env_legacy_git_concurrency))
        .or(persisted_max_process_concurrency.filter(|v| *v > 0))
        .unwrap_or(DEFAULT_MAX_PROCESS_CONCURRENCY);
    json!({
        "maxProcessesPerSecond": max_processes_per_second,
        "maxProcessConcurrency": max_process_concurrency
    })
}
