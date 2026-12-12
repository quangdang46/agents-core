//! Connected-host / relay kernel helpers.
//!
//! Split out of `paseo-core-protocol` as the second kernel domain
//! (issue #4): pure move, no behavior change. `paseo-core-protocol`
//! re-exports these modules so contract tests keep compiling.

pub mod connection_offer;
pub mod daemon_client_relay_utils;
pub mod daemon_endpoints;
pub mod host_channel_flow_control;
pub mod host_route;
pub mod host_target;
pub mod host_transport_budget;
pub mod hostnames;
pub mod loopback;
pub mod service_tunnel;
pub mod session_authorization;
pub mod ssh_transport;

/// Shared JS text helpers live in the JS kernel leaf crate.
pub use agents_kernel_js::js_text;
