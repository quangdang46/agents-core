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
use agents_providers::registry_with_overrides;
use clap::Parser;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(
    name = "agents-mcp",
    version,
    about = "MCP server over stdio for agents-core"
)]
struct Cli {
    /// Home directory for agent records, timelines, workspaces.
    #[arg(long)]
    home: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let cli = Cli::parse();
    let home = cli.home.unwrap_or_else(CoreConfig::default_home);
    let core = AgentsCore::new(CoreConfig::new(home));
    let overrides = core
        .load_daemon_config()
        .map(|c| c.agents.providers)
        .unwrap_or_default();
    let registry = registry_with_overrides(&overrides);
    for id in registry.providers() {
        if let Some(client) = registry.get(&id) {
            core.register_provider(client).await;
        }
    }
    core.start()
        .await
        .map_err(|e| std::io::Error::other(e.to_string()))?;
    let server = core_mcp_server(core);
    server.serve_stdio().await
}
