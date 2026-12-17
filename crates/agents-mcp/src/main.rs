//! `agents-mcp` binary: MCP server over stdio for `agents-core`.
//!
//! Reads newline-delimited JSON-RPC from stdin, writes responses to
//! stdout. Intended to be launched by an MCP host (e.g. an agent that
//! supports MCP servers over stdio) or by a provider as the agents tool
//! fallback (`/mcp/agents` in the TS daemon).
//!
//! Usage: `agents-mcp [--home <dir>] [--provider <id>] [--caller-agent <id>]`

use agents_core::{AgentsCore, CoreConfig, StartMode};
use agents_mcp::core_mcp_server_with_policy_and_caller;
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
    /// Default: $AGENTS_CORE_HOME, else legacy $PASEO_HOME,
    /// else ~/.agents-core (core resolution, same as CLI).
    #[arg(long)]
    home: Option<PathBuf>,
    /// Provider id whose `agentsTools` policy applies (exact
    /// `agents.providers` key); absent means global policy only.
    #[arg(long)]
    provider: Option<String>,
    /// Agent this server was injected for; agent-scoped tools
    /// stamp/default to this caller identity.
    #[arg(long)]
    caller_agent: Option<String>,
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let home = match CoreConfig::resolve_home_arg(cli.home) {
        Ok(home) => home,
        Err(message) => {
            eprintln!("agents-mcp: {message}");
            std::process::exit(2);
        }
    };
    let core = AgentsCore::new(CoreConfig::new(home));
    // Startup exit codes match the CLI matrix (docs/cli.md):
    // invalid config is 2, generic startup failure is 1.
    let config = match core.load_daemon_config() {
        Ok(config) => config,
        Err(e) => {
            eprintln!("agents-mcp: config load failed, refusing to serve tools: {e}");
            std::process::exit(2);
        }
    };
    let policy = agents_core::tools::ToolPolicy::resolve_daemon(
        &config.daemon,
        cli.provider
            .as_deref()
            .and_then(|id| config.agents.providers.get(id))
            .and_then(|p| p.agents_tools.as_ref()),
    );
    let overrides = config.agents.providers;
    let registry = registry_with_overrides(&overrides);
    for diagnostic in registry.diagnostics() {
        eprintln!(
            "agents-mcp: warning: agents.providers.{}: {}",
            diagnostic.provider, diagnostic.error
        );
    }
    core.register_provider_registry(registry).await;
    // Secondary: the injected MCP server shares the daemon's
    // home. Explicit tool calls may mutate, but startup must not
    // repair/resume/dispatch/tick against the running daemon.
    if let Err(e) = core.start_with_mode(StartMode::Secondary).await {
        eprintln!("agents-mcp: core start failed: {e}");
        std::process::exit(1);
    }
    let server = core_mcp_server_with_policy_and_caller(core, &policy, cli.caller_agent);
    // Prefixed stderr + exit 1 on a stdio serve failure,
    // never the `Error: <Debug>` a `main() -> io::Result`
    // prints (a broken stdout pipe already ends serve
    // cleanly inside `serve_stdio`).
    if let Err(e) = server.serve_stdio().await {
        eprintln!("agents-mcp: {e}");
        std::process::exit(1);
    }
}
