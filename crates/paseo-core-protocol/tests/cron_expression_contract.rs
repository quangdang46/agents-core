//! Native contract tests for `cron_expression`, mirroring
//! `packages/protocol/src/schedule/cron-expression.test.ts` plus the f64
//! round-trip edges of the TS step parser.

use paseo_core_protocol::cron_expression::{
    parse_cron_expression, validate_cron_expression, ParsedCronExpression,
};

fn minute_matches(parsed: &ParsedCronExpression) -> Vec<i64> {
    (0..60)
        .filter(|&value| parsed.minute.matches(value as f64))
        .collect()
}

#[test]
fn cron_matches_structurally_valid_expressions() {
    let cron = parse_cron_expression("*/5 9-17 * 1,6 1-5").unwrap();

    assert!(cron.minute.matches(10.0));
    assert!(!cron.minute.matches(11.0));
    assert!(cron.hour.matches(12.0));
    assert!(!cron.hour.matches(18.0));
    assert!(cron.month.matches(6.0));
    assert!(!cron.day_of_week.matches(0.0));

    assert!(cron.minute.is_wildcard);
    assert!(!cron.hour.is_wildcard);
    assert!(cron.day_of_month.is_wildcard);
    assert!(!cron.month.is_wildcard);
    assert!(!cron.day_of_week.is_wildcard);
}

#[test]
fn cron_rejects_step_after_standalone_number() {
    assert_eq!(
        validate_cron_expression("0/15 * * * *").as_deref(),
        Some("Invalid cron minute step: use * or a range before /")
    );
}

#[test]
fn cron_rejects_ignored_numeric_steps() {
    for (expression, field) in [
        ("5/1 * * * *", "minute"),
        ("0,5/15 * * * *", "minute"),
        ("* 1/2 * * *", "hour"),
        ("* * 1/2 * *", "day-of-month"),
        ("* * * 1/2 *", "month"),
        ("* * * * 1/2", "day-of-week"),
    ] {
        assert_eq!(
            validate_cron_expression(expression).as_deref(),
            Some(format!("Invalid cron {field} step: use * or a range before /").as_str()),
            "{expression}"
        );
    }
}

#[test]
fn cron_preserves_supported_steps() {
    for (expression, expected) in [
        ("*/15 * * * *", vec![0, 15, 30, 45]),
        ("0-59/15 * * * *", vec![0, 15, 30, 45]),
        ("5-59/15 * * * *", vec![5, 20, 35, 50]),
    ] {
        let cron = parse_cron_expression(expression).unwrap();
        assert_eq!(minute_matches(&cron), expected, "{expression}");
    }
}

#[test]
fn cron_reports_invalid_expressions() {
    for (expression, expected) in [
        ("* * *", "Cron expressions must have 5 fields"),
        ("*/5/2 * * * *", "Invalid cron minute step"),
        ("60 * * * *", "Invalid cron minute value"),
        ("* 24 * * *", "Invalid cron hour value"),
        ("* * 31-1 * *", "Invalid cron day-of-month range"),
        ("* * * */0 *", "Invalid cron month step"),
        ("* * * * mon", "Invalid cron day-of-week value"),
    ] {
        assert_eq!(
            validate_cron_expression(expression).as_deref(),
            Some(expected),
            "{expression}"
        );
        assert_eq!(
            parse_cron_expression(expression),
            Err(expected.to_string()),
            "{expression}"
        );
    }
}

#[test]
fn cron_validate_accepts_supported_steps() {
    for expression in [
        "*/15 * * * *",
        "0-59/15 * * * *",
        "5-59/15 * * * *",
        "*/5 9-17 * 1,6 1-5",
        "* * * * *",
    ] {
        assert_eq!(validate_cron_expression(expression), None, "{expression}");
    }
}

#[test]
fn cron_numeric_step_keeps_singleton_match() {
    // COMPAT(cronNumericSteps): parsing ignores the step on a numeric base;
    // only validation rejects it.
    let cron = parse_cron_expression("5/15 * * * *").unwrap();
    assert!(cron.minute.matches(5.0));
    assert!(!cron.minute.matches(15.0));
    assert!(!cron.minute.matches(20.0));
    assert!(!cron.minute.is_wildcard);
}

#[test]
fn cron_huge_step_round_trips_through_f64() {
    // 1e20 written out: parseInt/String round-trips, so the step is accepted
    // and only the range start matches.
    let expression = "*/100000000000000000000 * * * *";
    let cron = parse_cron_expression(expression).unwrap();
    assert!(cron.minute.matches(0.0));
    assert!(!cron.minute.matches(1.0));
    assert_eq!(minute_matches(&cron), vec![0]);
    assert_eq!(validate_cron_expression(expression), None);
}

#[test]
fn cron_step_beyond_safe_integer_rejected() {
    // 2^53 + 1 rounds to 9007199254740992; the String round-trip rejects it.
    let expression = "*/9007199254740993 * * * *";
    assert_eq!(
        parse_cron_expression(expression),
        Err("Invalid cron minute step".to_string())
    );
    assert_eq!(
        validate_cron_expression(expression).as_deref(),
        Some("Invalid cron minute step")
    );
}

#[test]
fn cron_fractional_and_leading_zero_steps_rejected() {
    for expression in ["*/1.5 * * * *", "*/05 * * * *", "*/0 * * * *"] {
        assert_eq!(
            parse_cron_expression(expression),
            Err("Invalid cron minute step".to_string()),
            "{expression}"
        );
        assert_eq!(
            validate_cron_expression(expression).as_deref(),
            Some("Invalid cron minute step"),
            "{expression}"
        );
    }
}

#[test]
fn cron_matches_uses_set_semantics() {
    let cron = parse_cron_expression("0 * * * *").unwrap();
    assert!(cron.minute.matches(0.0));
    assert!(cron.minute.matches(-0.0));
    assert!(!cron.minute.matches(0.5));
    assert!(!cron.minute.matches(f64::NAN));
    assert!(!cron.minute.matches(f64::INFINITY));
}

#[test]
fn cron_field_count_and_shape_edges() {
    for (expression, expected) in [
        ("", "Cron expressions must have 5 fields"),
        ("* * * * * *", "Cron expressions must have 5 fields"),
        ("1,,2 * * * *", "Invalid cron minute field"),
        ("5-2 * * * *", "Invalid cron minute range"),
        ("0 * * * 7", "Invalid cron day-of-week value"),
        ("0 0 0 * *", "Invalid cron day-of-month value"),
    ] {
        assert_eq!(
            validate_cron_expression(expression).as_deref(),
            Some(expected),
            "{expression}"
        );
    }
}
