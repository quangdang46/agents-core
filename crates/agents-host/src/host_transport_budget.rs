//! Port of `HostTransportBudget` from
//! `packages/client/src/node/buffering.ts`: byte accounting until the
//! socket send callback fires. The `reserve` release closure becomes an
//! explicit id the caller releases exactly once (`release` is idempotent
//! in TS; here a second release of the same id is a no-op).

use std::collections::HashMap;

pub const DEFAULT_HOST_TRANSPORT_BUDGET_LIMIT: i64 = 256 * 1024 * 1024;
pub const HOST_TRANSPORT_BUDGET_LIMIT_MESSAGE: &str = "Connected host buffer limit reached";
pub const HOST_TRANSPORT_BUDGET_LIMIT_CODE: &str = "resource_limit";

#[derive(Debug, Clone)]
pub struct HostTransportBudget {
    limit: i64,
    used: i64,
    next_id: i64,
    reservations: HashMap<i64, i64>,
}

impl HostTransportBudget {
    pub fn new(limit: i64) -> Self {
        Self {
            limit,
            used: 0,
            next_id: 1,
            reservations: HashMap::new(),
        }
    }

    pub fn buffered_bytes(&self) -> i64 {
        self.used
    }

    pub fn limit_bytes(&self) -> i64 {
        self.limit
    }

    /// `assertCapacity`: Err carries the TS error message.
    pub fn assert_capacity(&self, bytes: i64) -> Result<(), &'static str> {
        if bytes > self.limit - self.used {
            Err(HOST_TRANSPORT_BUDGET_LIMIT_MESSAGE)
        } else {
            Ok(())
        }
    }

    /// `reserve`: returns the reservation id, or Err when over capacity.
    pub fn reserve(&mut self, bytes: i64) -> Result<i64, &'static str> {
        self.assert_capacity(bytes)?;
        self.used += bytes;
        let id = self.next_id;
        self.next_id += 1;
        self.reservations.insert(id, bytes);
        Ok(id)
    }

    /// The release closure from `reserve`; idempotent like the TS closure.
    pub fn release(&mut self, id: i64) {
        if let Some(bytes) = self.reservations.remove(&id) {
            self.used -= bytes;
        }
    }
}

impl Default for HostTransportBudget {
    fn default() -> Self {
        Self::new(DEFAULT_HOST_TRANSPORT_BUDGET_LIMIT)
    }
}
