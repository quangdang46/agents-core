//! `agents-daemon` — WebSocket daemon for `agents-core`.
//!
//! A transport adapter over [`AgentsCore`]: it accepts WebSocket clients,
//! runs the `hello` / `server_info` handshake, dispatches dotted-namespace
//! RPCs (`agent.list`, `agent.run`, `agent.logs`, …), and streams core
//! events to subscribed clients. No agent business logic lives here.
//!
//! Admission auth is required by default (issue #8): principals,
//! credentials, and pairing invitations live in [`auth`]; see
//! `docs/permissions.md` for the model.

pub mod auth;
pub mod discovery;
pub mod home_lock;
/// Physical host link manager, extracted below the daemon (issue #3)
/// so MCP `serverId` routing can share it without depending on the
/// daemon. Re-exported here for existing `crate::host_link` paths.
pub use agents_host_link as host_link;
pub mod protocol;
pub mod rpc;
pub mod server;

pub use auth::{AuthManager, Authenticated, IssuerBinding, PrincipalKind};
pub use home_lock::DaemonHomeLock;
pub use protocol::{DAEMON_VERSION, PROTOCOL_VERSION};
pub use rpc::{RpcContext, SessionState};
pub use server::{Daemon, DaemonConfig, DaemonStartupError};
