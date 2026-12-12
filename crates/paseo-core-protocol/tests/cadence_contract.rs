//! Native contract tests for `cadence`, mirroring
//! `packages/protocol/src/schedule/cadence.test.ts`.

use paseo_core_protocol::cadence::every_ms_to_five_field_cron;

#[test]
fn converts_representable_intervals() {
    assert_eq!(
        every_ms_to_five_field_cron(60_000.0).as_deref(),
        Some("*/1 * * * *")
    );
    assert_eq!(
        every_ms_to_five_field_cron(15.0 * 60_000.0).as_deref(),
        Some("*/15 * * * *")
    );
    assert_eq!(
        every_ms_to_five_field_cron(60.0 * 60_000.0).as_deref(),
        Some("0 * * * *")
    );
    assert_eq!(
        every_ms_to_five_field_cron(6.0 * 60.0 * 60_000.0).as_deref(),
        Some("0 */6 * * *")
    );
    assert_eq!(
        every_ms_to_five_field_cron(24.0 * 60.0 * 60_000.0).as_deref(),
        Some("0 0 * * *")
    );
}

#[test]
fn rejects_unrepresentable_intervals() {
    for every_ms in [
        30_000.0,
        7.0 * 60_000.0,
        5.0 * 60.0 * 60_000.0,
        48.0 * 60.0 * 60_000.0,
    ] {
        assert_eq!(every_ms_to_five_field_cron(every_ms), None, "{every_ms}");
    }
}

#[test]
fn rejects_non_positive_fractional_and_non_finite() {
    assert_eq!(every_ms_to_five_field_cron(0.0), None);
    assert_eq!(every_ms_to_five_field_cron(-60_000.0), None);
    assert_eq!(every_ms_to_five_field_cron(90_000.0), None);
    assert_eq!(every_ms_to_five_field_cron(f64::NAN), None);
    assert_eq!(every_ms_to_five_field_cron(f64::INFINITY), None);
}
