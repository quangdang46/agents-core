//! Port of `packages/server/src/server/session/legacy-rewind-epoch/index.ts`.
//!
//! A client without rewind capability sees each retirement as a new epoch.
//! The wire epoch suffix is `.r<N>` (N >= 1). Nothing is stored/rotated.

use serde_json::{json, Value};

/// `legacyWireEpoch(epoch, retirementCount)`.
pub fn legacy_wire_epoch(epoch: &str, retirement_count: i64) -> String {
    if retirement_count == 0 {
        epoch.to_string()
    } else {
        format!("{epoch}.r{retirement_count}")
    }
}

/// `readLegacyWireCursor({epoch, seq})` -> `{epoch, seq, retirementCount}`.
pub fn read_legacy_wire_cursor(epoch: &str, seq: i64) -> Value {
    if let Some((base, count)) = parse_retirement_suffix(epoch) {
        json!({"epoch": base, "seq": seq, "retirementCount": count})
    } else {
        json!({"epoch": epoch, "seq": seq, "retirementCount": 0})
    }
}

fn parse_retirement_suffix(epoch: &str) -> Option<(String, i64)> {
    let (base, suffix) = epoch.rsplit_once(".r")?;
    if suffix.is_empty() {
        return None;
    }
    let bytes = suffix.as_bytes();
    if bytes[0] == b'0' {
        // `r0...` is not a valid positive-count suffix (and `r0` is not >0).
        return None;
    }
    if !bytes.iter().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let count: i64 = suffix.parse().ok()?;
    if count < 1 {
        return None;
    }
    Some((base.to_string(), count))
}
