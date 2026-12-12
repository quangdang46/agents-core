//! Port of `packages/client/src/daemon-client-relay-utils.ts`.

pub const PROTECTED_HANDSHAKE_FAILED_CLOSE_CODE: i64 = 4002;

/// `describeEndpointSecurityClose`: message when the client closed because
/// endpoint security could not be established.
pub fn describe_endpoint_security_close(code: Option<i64>, reason: Option<&str>) -> Option<String> {
    if code != Some(PROTECTED_HANDSHAKE_FAILED_CLOSE_CODE) {
        return None;
    }
    let detail = match reason {
        Some(reason) if !reason.is_empty() => reason,
        _ => "protected mode unavailable",
    };
    Some(format!("Endpoint security handshake failed: {detail}"))
}
