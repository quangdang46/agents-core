//! Pure physical-socket helpers
//! (`packages/server/src/server/websocket/physical-socket.ts`).
//! Lease timers/socket sends stay TS.

pub const MAX_PHYSICAL_SOCKET_BUFFERED_BYTES: i64 = 64 * 1024 * 1024;
pub const APPLICATION_SOCKET_LEASE_MS: i64 = 45_000;
pub const APPLICATION_SOCKET_LEASE_CHECK_INTERVAL_MS: i64 = 10_000;

pub fn outbound_frame_byte_length_str(s: &str) -> i64 {
    s.len() as i64
}

pub fn physical_socket_has_capacity(buffered_amount: Option<i64>, frame_bytes: i64) -> bool {
    match buffered_amount {
        None => true,
        Some(b) => b + frame_bytes <= MAX_PHYSICAL_SOCKET_BUFFERED_BYTES,
    }
}

/// Lease deadline decision: expired iff deadline <= now (TS skips only when `deadline > now`).
pub fn lease_is_expired(deadline: i64, now: i64) -> bool {
    deadline <= now
}

pub fn lease_claim_deadline(now: i64) -> i64 {
    now + APPLICATION_SOCKET_LEASE_MS
}
