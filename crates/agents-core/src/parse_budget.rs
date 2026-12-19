//! Shared JSON parse-expansion budget.
//!
//! A raw frame cap (100 MiB on the daemon socket, host links,
//! plugin stdio lines, provider stdio lines, OpenCode HTTP
//! bodies / SSE data, and MCP stdio
//! request lines) does not bound
//! parsed memory: a number-dense frame (`[0,0,0,…]`, two raw
//! bytes per element) expands into a `serde_json::Value` tree
//! many times its raw size, and per-connection caps multiply
//! that by connection / link / plugin / provider-child /
//! in-flight MCP request count.
//! Charging raw length against a global budget therefore
//! admitted parallel parses whose retained trees dwarfed the
//! budget.
//!
//! [`estimate_json_parse_charge`] pre-scans the raw bytes —
//! counting value nodes outside strings and string content
//! inside them — so the charge tracks retained parse memory
//! (raw text held during parse + estimated `Value` tree)
//! without paying the parse it bounds. String-heavy frames
//! charge roughly raw + string content (~2x raw for one large
//! text payload, the honest peak), while number/object-dense
//! frames charge per node and trip the budget before parsing.
//! The scan stops as soon as the charge passes the caller's
//! cap, so refusing an expansion bomb costs a bounded prefix
//! scan, not a full pass over a 100 MiB frame.
//!
//! One process-wide account ([`shared_parse_budget`]) is shared
//! by the daemon inbound path, host-link readers, plugin
//! stdout readers, provider stdio readers (JSON-RPC, Pi,
//! Claude interactive, and one-shot CLIs), OpenCode serve
//! HTTP/SSE payloads, the MCP stdio server, forge CLI
//! subprocess output, and the CLI daemon client's response
//! frames, so expansion is bounded in total
//! rather than per surface. Try-acquire only: past the cap the
//! caller refuses (daemon close 1013 / `resource_limit`, host
//! link dropped outcome-unknown, plugin / provider child
//! killed like an oversize line, MCP request answered
//! `-32603` `resource_limit` with a null id) instead of
//! queueing raw frames behind the budget. Where the parsed
//! tree outlives the reader (a queued incoming message, a
//! response oneshot), the guard travels with the item and
//! releases when the consumer drops it; the MCP handler holds
//! its guard for the whole request, executor call included.
//! Host-link solicited replies are the exception: at handoff
//! the parse guard converts to a retained-reply charge
//! (estimated tree bytes, per-link + global budgets in
//! `agents-host-link`) held until the consumer drops the
//! reply, so long-retained replies neither pile up uncharged
//! nor starve this shared parse account.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

/// Process-wide parse-expansion budget. Sized so one maximum
/// string-heavy frame (100 MiB raw + ~100 MiB parsed tree)
/// plus a retained body clone of it (~100 MiB, the daemon
/// long-RPC path) still fits alone, while node-dense frames
/// are charged their expansion and cannot parse in parallel
/// past this total.
pub const MAX_SHARED_PARSE_BYTES: usize = 512 * 1024 * 1024;

/// Charged per scalar/container node: a `Value` slot (32 B)
/// plus container capacity slack / allocation overhead.
const NODE_BYTES: usize = 64;
/// Charged per container on top of its children: the
/// `Vec`/`IndexMap` allocation a container owns even when
/// small. Object entries additionally charge their key string.
const CONTAINER_BYTES: usize = 128;

/// Estimate the retained bytes of parsing `raw` as JSON: the
/// raw text itself (held by the caller during parse) plus the
/// estimated `Value` tree. Returns early with a value greater
/// than `cap` once the charge passes it; the exact total past
/// the cap is not computed. Invalid JSON is charged by the
/// same token scan — the parse that follows fails and the
/// guard releases.
pub fn estimate_json_parse_charge(raw: &[u8], cap: usize) -> usize {
    let mut charge = raw.len();
    if charge > cap {
        return charge;
    }
    let mut i = 0;
    while i < raw.len() {
        match raw[i] {
            b'"' => {
                // String node: slot + content allocation. The
                // raw content length bounds the decoded length
                // (every escape decodes to no more bytes than
                // it occupies), so counting raw content is a
                // safe over-estimate.
                let start = i + 1;
                i = start;
                while i < raw.len() {
                    match raw[i] {
                        b'\\' => i += 2,
                        b'"' => break,
                        _ => i += 1,
                    }
                }
                let content = i.min(raw.len()).saturating_sub(start);
                charge = charge.saturating_add(NODE_BYTES + content);
                // Skip the closing quote when present.
                i = i.saturating_add(1);
            }
            b'{' | b'[' => {
                charge = charge.saturating_add(CONTAINER_BYTES);
                i += 1;
            }
            b'}' | b']' | b',' | b':' | b' ' | b'\t' | b'\n' | b'\r' => {
                i += 1;
            }
            _ => {
                // Scalar token (number / true / false / null,
                // or invalid garbage the parse will reject):
                // one node however long the token is.
                charge = charge.saturating_add(NODE_BYTES);
                while i < raw.len()
                    && !matches!(raw[i], b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r')
                {
                    i += 1;
                }
            }
        }
        if charge > cap {
            return charge;
        }
    }
    charge
}

/// A byte account charged before JSON parsing; guards release
/// on drop (finish, abort, or refusal path alike).
#[derive(Debug)]
pub struct ParseBudget {
    used: AtomicUsize,
    budget: usize,
}

impl ParseBudget {
    pub fn new(budget: usize) -> Arc<Self> {
        Arc::new(ParseBudget {
            used: AtomicUsize::new(0),
            budget,
        })
    }

    pub fn used_bytes(&self) -> usize {
        self.used.load(Ordering::SeqCst)
    }

    pub fn budget_bytes(&self) -> usize {
        self.budget
    }

    /// Charge `bytes` if the budget allows.
    pub fn try_acquire(self: &Arc<Self>, bytes: usize) -> Option<ParseGuard> {
        let mut current = self.used.load(Ordering::SeqCst);
        loop {
            let next = current.checked_add(bytes)?;
            if next > self.budget {
                return None;
            }
            match self
                .used
                .compare_exchange_weak(current, next, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => {
                    return Some(ParseGuard {
                        account: self.clone(),
                        bytes,
                    })
                }
                Err(actual) => current = actual,
            }
        }
    }

    /// Charge the estimated parse expansion of `raw` (see
    /// [`estimate_json_parse_charge`]) before parsing it. The
    /// scan cap is this budget: a frame whose charge alone
    /// passes the budget is refused after a bounded prefix
    /// scan. Hold the guard for as long as the raw text and
    /// the parsed tree are retained.
    pub fn try_acquire_json(self: &Arc<Self>, raw: &[u8]) -> Option<ParseGuard> {
        let charge = estimate_json_parse_charge(raw, self.budget);
        self.try_acquire(charge.max(1))
    }
}

/// RAII charge against a [`ParseBudget`].
#[derive(Debug)]
pub struct ParseGuard {
    account: Arc<ParseBudget>,
    bytes: usize,
}

impl ParseGuard {
    pub fn charged_bytes(&self) -> usize {
        self.bytes
    }
}

impl Drop for ParseGuard {
    fn drop(&mut self) {
        let _ = self
            .account
            .used
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |used| {
                Some(used.saturating_sub(self.bytes))
            });
    }
}

/// Why a budgeted parse did not produce a value.
#[derive(Debug)]
pub enum BudgetedParseError {
    /// The estimated expansion did not fit the budget;
    /// nothing was parsed.
    Refused,
    /// The bytes are not valid JSON.
    Invalid(serde_json::Error),
}

/// Parse `raw` under `budget`: charge the estimated
/// expansion first and refuse before parsing when it does
/// not fit. The returned guard travels with the tree:
/// hold it while the tree (or clones of it) is retained,
/// e.g. across the caller's typed conversion.
pub fn parse_json_budgeted(
    budget: &Arc<ParseBudget>,
    raw: &str,
) -> Result<(serde_json::Value, ParseGuard), BudgetedParseError> {
    let guard = budget
        .try_acquire_json(raw.as_bytes())
        .ok_or(BudgetedParseError::Refused)?;
    let value = serde_json::from_str(raw).map_err(BudgetedParseError::Invalid)?;
    Ok((value, guard))
}

/// The one process-wide parse account shared by the daemon
/// inbound path, host-link readers, plugin stdout readers,
/// provider stdio readers (JSON-RPC, Pi, Claude, one-shot),
/// OpenCode HTTP/SSE payloads, the MCP stdio server, and the
/// CLI daemon client's response frames.
pub fn shared_parse_budget() -> Arc<ParseBudget> {
    static SHARED: OnceLock<Arc<ParseBudget>> = OnceLock::new();
    SHARED
        .get_or_init(|| ParseBudget::new(MAX_SHARED_PARSE_BYTES))
        .clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn number_dense(bytes: usize) -> String {
        // `[0,0,0,…]`: two raw bytes per number node.
        let mut raw = String::with_capacity(bytes);
        raw.push('[');
        while raw.len() + 2 < bytes {
            raw.push_str("0,");
        }
        raw.push_str("0]");
        raw
    }

    #[test]
    fn number_dense_charge_dwarfs_raw_and_caps_early() {
        let raw = number_dense(1024 * 1024);
        let charge = estimate_json_parse_charge(raw.as_bytes(), MAX_SHARED_PARSE_BYTES);
        // ~512k nodes at 64 B: >30x the raw length.
        assert!(charge > raw.len() * 16, "{charge} vs raw {}", raw.len());
        // Capped scan refuses a bomb against a small budget
        // without computing the full total.
        let capped = estimate_json_parse_charge(raw.as_bytes(), 4 * 1024 * 1024);
        assert!(capped > 4 * 1024 * 1024);
        assert!(capped < charge, "scan stopped early: {capped} < {charge}");
    }

    #[test]
    fn string_heavy_charge_tracks_raw_not_node_count() {
        // One large text payload: digits/brackets inside the
        // string are content, not nodes.
        let raw = format!("{{\"prompt\":\"{}\"}}", "0,".repeat(512 * 1024));
        let charge = estimate_json_parse_charge(raw.as_bytes(), MAX_SHARED_PARSE_BYTES);
        // Raw + string content + a few nodes: ~2x raw, nowhere
        // near the number-dense charge for the same raw size.
        assert!(charge >= raw.len(), "{charge}");
        assert!(charge < raw.len() * 3, "{charge} vs raw {}", raw.len());
        let dense = number_dense(raw.len());
        assert!(estimate_json_parse_charge(dense.as_bytes(), MAX_SHARED_PARSE_BYTES) > charge * 8);
    }

    #[test]
    fn escaped_quotes_do_not_end_string_scan() {
        // `\"` inside the string must not expose the digits
        // after it as scalar nodes.
        let raw = format!("{{\"prompt\":\"{}\"}}", "\\\"0,".repeat(64 * 1024));
        let charge = estimate_json_parse_charge(raw.as_bytes(), MAX_SHARED_PARSE_BYTES);
        assert!(charge < raw.len() * 3, "{charge} vs raw {}", raw.len());
    }

    #[test]
    fn budget_refuses_second_concurrent_expansion() {
        let budget = ParseBudget::new(16 * 1024 * 1024);
        let frame = number_dense(256 * 1024);
        let first = budget
            .try_acquire_json(frame.as_bytes())
            .expect("first dense frame fits");
        assert!(first.charged_bytes() > frame.len() * 16);
        assert!(
            budget.try_acquire_json(frame.as_bytes()).is_none(),
            "second concurrent dense frame refused"
        );
        // A string-heavy frame of the same raw size is not
        // overcharged: it still fits beside the first.
        let text = format!("{{\"prompt\":\"{}\"}}", "x".repeat(frame.len()));
        let text_guard = budget
            .try_acquire_json(text.as_bytes())
            .expect("string-heavy frame fits beside dense frame");
        drop(text_guard);
        drop(first);
        assert_eq!(budget.used_bytes(), 0);
        assert!(budget.try_acquire_json(frame.as_bytes()).is_some());
    }

    #[test]
    fn shared_budget_is_one_account() {
        let a = shared_parse_budget();
        let b = shared_parse_budget();
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(a.budget_bytes(), MAX_SHARED_PARSE_BYTES);
    }
}
