//! Native contract tests for `error_utils`, mirroring the JS semantics of
//! `packages/protocol/src/error-utils.ts` (no TS test file exists). JS Error
//! values cross in the `{"__type":"error","message":...}` envelope.

use paseo_core_protocol::error_utils::{get_error_message, get_error_message_or};
use serde_json::json;

fn error_value(message: &str) -> serde_json::Value {
    json!({ "__type": "error", "message": message })
}

#[test]
fn error_envelope_reads_message() {
    let err = error_value("boom");
    assert_eq!(get_error_message(Some(&err)), "boom");
    assert_eq!(get_error_message_or(Some(&err), "fallback"), "boom");
    // Envelope without a string message behaves like Error with empty text.
    assert_eq!(get_error_message(Some(&json!({"__type":"error"}))), "");
}

#[test]
fn strings_pass_through() {
    assert_eq!(get_error_message(Some(&json!("oops"))), "oops");
    assert_eq!(get_error_message(Some(&json!(""))), "");
    assert_eq!(
        get_error_message_or(Some(&json!("oops")), "fallback"),
        "oops"
    );
    // Empty string falls back in the Or variant only.
    assert_eq!(
        get_error_message_or(Some(&json!("")), "fallback"),
        "fallback"
    );
}

#[test]
fn undefined_and_null_differ() {
    // JS `undefined` crosses as None; present null crosses as JSON null.
    assert_eq!(get_error_message(None), "undefined");
    assert_eq!(get_error_message(Some(&json!(null))), "null");
    assert_eq!(get_error_message_or(None, "fallback"), "fallback");
    assert_eq!(
        get_error_message_or(Some(&json!(null)), "fallback"),
        "fallback"
    );
}

#[test]
fn js_string_semantics_for_json_values() {
    assert_eq!(get_error_message(Some(&json!(true))), "true");
    assert_eq!(get_error_message(Some(&json!(42))), "42");
    assert_eq!(get_error_message(Some(&json!(1.5))), "1.5");
    assert_eq!(get_error_message(Some(&json!([1, null, [2, 3]]))), "1,,2,3");
    assert_eq!(get_error_message(Some(&json!({}))), "[object Object]");
    assert_eq!(get_error_message(Some(&json!({"a": 1}))), "[object Object]");
}

#[test]
fn js_number_formatting() {
    assert_eq!(get_error_message(Some(&json!(1e21))), "1e+21");
    assert_eq!(get_error_message(Some(&json!(1e-7))), "1e-7");
    assert_eq!(
        get_error_message(Some(&json!(1.2345678901234568e20))),
        "123456789012345680000"
    );
    assert_eq!(get_error_message(Some(&json!(0.000001))), "0.000001");
    assert_eq!(get_error_message(Some(&json!(-0.0))), "0");
}
