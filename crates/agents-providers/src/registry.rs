//! Built-in provider registry: mock + CLI providers + ACP providers.

use crate::acp::{builtin_acp_specs, AcpClient};
use crate::cli::{builtin_specs, CliProviderClient};
use crate::mock::MockClient;
use agents_core::ProviderRegistry;
use std::sync::Arc;

/// Build the registry with every built-in provider client.
///
/// Registration order is load-bearing: ACP specs register last and take
/// precedence for providers that have both a CLI launch spec and an ACP
/// adapter (`copilot`, `antigravity`). The CLI specs still carry their
/// launch config/catalog, but the ACP client is the real session driver
/// (interactive turns, streaming tool calls, permissions); the CLI
/// one-shot path for those two returns `ProviderUnavailable`.
pub fn builtin_registry() -> ProviderRegistry {
    let mut registry = ProviderRegistry::new();
    registry.register(Arc::new(MockClient::new()));
    for spec in builtin_specs() {
        registry.register(Arc::new(CliProviderClient::new(spec)));
    }
    for spec in builtin_acp_specs() {
        registry.register(Arc::new(AcpClient::new(spec)));
    }
    registry
}
