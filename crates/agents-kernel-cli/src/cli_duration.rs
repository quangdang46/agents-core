//! Port of `parseDuration` from `packages/cli/src/utils/duration.ts`.
//!
//! Bare digits mean seconds; otherwise one or more `<digits><s|m|h|d>`
//! groups. `parseInt` semantics: leading-digit runs parse as f64, so
//! huge inputs lose precision exactly like JS numbers. Errors carry the
//! original (untrimmed) input.

use agents_kernel_js::js_text::js_trim;

pub fn parse_duration(input: &str) -> Result<i64, String> {
    let trimmed = js_trim(input);
    let invalid =
        || format!("Invalid duration format: {input}. Use formats like: 5m, 30s, 1h, 2h30m, 1d");
    if !trimmed.is_empty() && trimmed.bytes().all(|b| b.is_ascii_digit()) {
        // parseInt -> f64; *1000 then returned as JS number. Port as i64
        // via f64 to mirror precision loss, saturating like JS Infinity
        // would surface at the napi boundary (inputs here are bounded by
        // CLI argument length in practice).
        let n: f64 = trimmed.parse().unwrap_or(0.0);
        return Ok((n * 1000.0) as i64);
    }
    if trimmed.is_empty() {
        return Err(invalid());
    }
    let bytes = trimmed.as_bytes();
    let mut i = 0;
    let mut total: f64 = 0.0;
    let mut groups = 0;
    while i < bytes.len() {
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if start == i || i >= bytes.len() {
            return Err(invalid());
        }
        let value: f64 = trimmed[start..i].parse().unwrap_or(0.0);
        let unit = bytes[i];
        i += 1;
        let mult = match unit {
            b's' => 1000.0,
            b'm' => 60_000.0,
            b'h' => 3_600_000.0,
            b'd' => 86_400_000.0,
            _ => return Err(invalid()),
        };
        total += value * mult;
        groups += 1;
    }
    if groups == 0 {
        return Err(invalid());
    }
    Ok(total as i64)
}
