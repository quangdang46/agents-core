//! Port of `packages/server/src/server/agent/stale-provider-session-error.ts`.
//!
//! `ponytail:` the TS class identity (`instanceof`) cannot cross napi; the
//! port carries the message shape only. Upgrade path: a typed error class
//! in the binding layer if a JS host needs the guard.

/// `StaleProviderSessionError` message: `Provider session {id} is stale {cause}`.
pub fn stale_provider_session_message(session_id: &str, cause: Option<&str>) -> String {
    let cause = cause.unwrap_or("after its plugin reloaded");
    format!("Provider session {session_id} is stale {cause}")
}

/// The error's `name`.
pub const STALE_PROVIDER_SESSION_ERROR_NAME: &str = "StaleProviderSessionError";
