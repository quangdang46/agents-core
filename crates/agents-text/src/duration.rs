//! Port of `packages/workflows/src/internal/duration.ts`.

const UNIT_MS: &[(&str, i128)] = &[
    ("ms", 1),
    ("s", 1_000),
    ("m", 60_000),
    ("h", 3_600_000),
    ("d", 86_400_000),
];

fn json_string(value: &serde_json::Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".to_string())
}

/// `parseDurationMs` over a JSON input (number | string) with the TS
/// field-name parameter; `Err` carries the exact TS message.
pub fn parse_duration_ms(value: &serde_json::Value, field_name: &str) -> Result<i64, String> {
    match value {
        serde_json::Value::Number(number) => {
            let amount = number.as_f64().unwrap_or(f64::NAN);
            if !amount.is_finite() || amount <= 0.0 {
                return Err(format!(
                    "{field_name} must be a positive finite number of milliseconds"
                ));
            }
            Ok(amount.trunc() as i64)
        }
        serde_json::Value::String(text) => {
            let trimmed = agents_js::js_text::js_trim(text);
            match parse_pattern(trimmed) {
                Some((amount, multiplier)) => {
                    // Checked: a saturating-parsed amount times the unit
                    // multiplier must report out-of-range, not wrap.
                    let total = amount.checked_mul(multiplier).unwrap_or(i128::MAX);
                    if total <= 0 || total > 9_007_199_254_740_991i128 {
                        return Err(format!(
                            "{field_name} is out of range: {}",
                            json_string(value)
                        ));
                    }
                    Ok(total as i64)
                }
                None => Err(format!(
                    "{field_name} must be a positive duration like \"30s\", \"15m\", \"2h\", or \"14d\" (got {})",
                    json_string(value)
                )),
            }
        }
        _ => Err(format!(
            "{field_name} must be a positive duration like \"30s\", \"15m\", \"2h\", or \"14d\" (got {})",
            json_string(value)
        )),
    }
}

/// `/^([1-9][0-9]*)(ms|s|m|h|d)$/u` → (amount, unit-ms).
fn parse_pattern(trimmed: &str) -> Option<(i128, i128)> {
    let bytes = trimmed.as_bytes();
    if !matches!(bytes.first(), Some(b'1'..=b'9')) {
        return None;
    }
    let mut pos = 0;
    let mut amount: i128 = 0;
    while pos < bytes.len() && bytes[pos].is_ascii_digit() {
        amount = amount
            .saturating_mul(10)
            .saturating_add((bytes[pos] - b'0') as i128);
        pos += 1;
    }
    let unit = &trimmed[pos..];
    let multiplier = UNIT_MS
        .iter()
        .find(|(name, _)| *name == unit)
        .map(|(_, ms)| *ms)?;
    Some((amount, multiplier))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn huge_amount_is_out_of_range_not_wrapped() {
        let v = serde_json::json!("340282366920938463463374607431768212s");
        assert!(parse_duration_ms(&v, "ttl").is_err());
        assert_eq!(
            parse_duration_ms(&serde_json::json!("30s"), "ttl"),
            Ok(30_000)
        );
    }
}
