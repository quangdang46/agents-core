//! Port of `packages/server/src/server/lifecycle-reasons.ts`.

use agents_kernel_js::js_text::js_trim;

pub const CLIENT_SHUTDOWN_RPC_REASON: &str = "client_shutdown_rpc";
pub const DEFAULT_CLIENT_RESTART_RPC_REASON: &str = "client_restart_rpc";

/// `normalizeClientRestartRpcReason`: trimmed reason, defaulting when the
/// reason is missing or blank.
pub fn normalize_client_restart_rpc_reason(reason: Option<&str>) -> String {
    match reason {
        Some(value) if !js_trim(value).is_empty() => js_trim(value).to_string(),
        _ => DEFAULT_CLIENT_RESTART_RPC_REASON.to_string(),
    }
}
