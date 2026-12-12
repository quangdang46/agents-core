//! Port of `shallowEqual` from `packages/plugin/src/client/shallow.ts`
//! over JSON values.
//!
//! The TS version keys on prototypes and Maps/Sets/iterables, which do
//! not exist in JSON: arrays compare elementwise with `Object.is`
//! (NaN equals NaN, -0 differs from +0), objects compare own enumerable
//! string-keyed entries regardless of key order (the Map path in TS).
//! `Object.is` on primitives: numbers compare by value with NaN==NaN
//! and +0!==-0; strings/bools/null by identity. Note serde_json parses
//! `-0` as the integer 0, so that one distinction is lost before the
//! port sees it (the harness excludes the bare 0/-0 pair).

use serde_json::Value;

fn object_is(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            let (fx, fy) = (x.as_f64(), y.as_f64());
            match (fx, fy) {
                (Some(fx), Some(fy)) => fx == fy && fx.is_sign_positive() == fy.is_sign_positive(),
                _ => x == y,
            }
        }
        _ => a == b,
    }
}

/// `shallowEqual` for JSON-shaped values.
pub fn shallow_equal(left: &Value, right: &Value) -> bool {
    if object_is(left, right) {
        return true;
    }
    match (left, right) {
        (Value::Array(l), Value::Array(r)) => {
            l.len() == r.len() && l.iter().zip(r.iter()).all(|(a, b)| object_is(a, b))
        }
        (Value::Object(l), Value::Object(r)) => {
            l.len() == r.len()
                && l.iter()
                    .all(|(k, v)| r.get(k).is_some_and(|rv| object_is(v, rv)))
        }
        _ => false,
    }
}
