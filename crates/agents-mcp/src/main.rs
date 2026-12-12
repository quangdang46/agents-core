//! `agents-mcp` binary: MCP server over stdio for `agents-core`.
//!
//! Reads newline-delimited JSON-RPC from stdin, writes responses to
//! stdout. Intended to be launched by an MCP host (e.g. an agent that
//! supports MCP servers over stdio) or by a provider as the Paseo tool
//! fallback (`/mcp/agents` in the TS daemon).
//!
//! Usage: `agents-mcp [--home <dir>]`

use agents_core::{AgentsCore, CoreConfig};
use agents_mcp::core_mcp_server;
use agents_providers::builtin_registry;
use std::path::PathBuf;

fn default_home() -> PathBuf {
    std::env::var("HOME")
        .map(|h| PathBuf::from(h).join(".agents-core"))
        .unwrap_or_else(|_| PathBuf::from(".agents-core"))
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let mut args = std::env::args().skip(1);
    let mut home = default_home();
    while let Some(arg) = args.next() {
        if arg == "--home" {
            if let Some(value) = args.next() {
                home = PathBuf::from(value);
            }
        }
    }
    let core = AgentsCore::new(CoreConfig::new(home));
    let registry = builtin_registry();
    for id in registry.providers() {
        if let Some(client) = registry.get(&id) {
            core.register_provider(client).await;
        }
    }
    core.start()
        .await
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))?;
    let server = core_mcp_server(core);
    server.serve_stdio().await
}
