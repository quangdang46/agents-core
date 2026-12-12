//! Port of `packages/protocol/src/schedule/cadence.ts`.
//!
//! The input crosses as f64: JS `Number.isInteger` checks drive the result,
//! so non-finite and fractional-minute intervals reject to `None`.

/// `everyMsToFiveFieldCron`: an exact rolling interval becomes its five-field
/// cron equivalent only when cron's calendar boundaries would not change it.
pub fn every_ms_to_five_field_cron(every_ms: f64) -> Option<String> {
    let minutes = every_ms / 60_000.0;
    if minutes.fract() != 0.0 || minutes <= 0.0 {
        return None;
    }
    let minutes = minutes as i64;
    if minutes < 60 && 60 % minutes == 0 {
        return Some(format!("*/{minutes} * * * *"));
    }
    if minutes == 60 {
        return Some("0 * * * *".to_string());
    }
    if minutes % 60 != 0 {
        return None;
    }
    let hours = minutes / 60;
    if hours < 24 && 24 % hours == 0 {
        return Some(format!("0 */{hours} * * *"));
    }
    if hours == 24 {
        return Some("0 0 * * *".to_string());
    }
    None
}
