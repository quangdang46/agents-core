//! `agents-mcp` binary: MCP server over stdio for `agents-core`.
//!
//! Reads newline-delimited JSON-RPC from stdin, writes responses to
//! stdout. Intended to be launched by an MCP host (e.g. an agent that
//! supports MCP servers over stdio) or by a provider as the agents tool
//! fallback (`/mcp/agents` in the TS daemon).
//!
//! Usage: `agents-mcp [--home <dir>] [--provider <id>] [--caller-agent <id>]`

use agents_core::{AgentsCore, CoreConfig, StartMode};
use agents_mcp::core_mcp_server_with_live_config;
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
    /// Provider id whose `agentsTools` policy applies; must be
    /// a known provider (registered, or an exact
    /// `agents.providers` config key) — an unknown or blank id
    /// is a startup error (exit 2), never a silent fall-back to
    /// the global policy. Absent means global policy only.
    #[arg(long)]
    provider: Option<String>,
    /// Agent this server was injected for; agent-scoped tools
    /// stamp/default to this caller identity. Must be non-blank
    /// and name an existing agent in the home — otherwise
    /// startup fails (exit 2) instead of serving tools stamped
    /// with a caller that does not exist.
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
    // Startup exit codes match the CLI matrix (docs/cli.md)
    // via the typed taxonomy, not a blanket 2: invalid config
    // is 2, a corrupt-JSON (serialization) or IO config load
    // is 1 — the same exit the CLI gives that error.
    let config = match core.load_daemon_config() {
        Ok(config) => config,
        Err(e) => {
            eprintln!("agents-mcp: config load failed, refusing to serve tools: {e}");
            std::process::exit(e.cli_exit_code());
        }
    };
    // Startup identity validation (exit 2, the invalid-config
    // class): a `--provider` typo must not silently drop the
    // provider's `agentsTools` policy to the global one, and a
    // blank `--caller-agent` must not silently serve unscoped.
    // Known = registered in the registry built from config
    // (incl. diagnostic-only entries) or an exact
    // `agents.providers` key.
    if let Some(caller) = &cli.caller_agent {
        if caller.trim().is_empty() {
            eprintln!("agents-mcp: --caller-agent must not be blank");
            std::process::exit(2);
        }
    }
    let overrides = config.agents.providers.clone();
    let registry = registry_with_overrides(&overrides);
    if let Some(provider) = &cli.provider {
        let known = !provider.trim().is_empty()
            && (config.agents.providers.contains_key(provider)
                || registry.listing_ids().iter().any(|id| id == provider));
        if !known {
            eprintln!(
                "agents-mcp: unknown --provider {provider:?} (not a registered provider or agents.providers config key); refusing to serve with the global tool policy"
            );
            std::process::exit(2);
        }
    }
    let policy = agents_core::tools::ToolPolicy::resolve_daemon(
        &config.daemon,
        cli.provider
            .as_deref()
            .and_then(|id| config.agents.providers.get(id))
            .and_then(|p| p.agents_tools.as_ref()),
    );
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
        // Typed taxonomy exit, not a blanket 1 (same as the
        // config-load refusal above and the daemon's core
        // start): an invalid-config start failure is 2.
        std::process::exit(e.cli_exit_code());
    }
    // The caller identity stamps parent/attribution/finish
    // notifications: it must name an agent that exists in this
    // home (archived counts — the record is still the caller),
    // checked against the loaded secondary snapshot before any
    // tool is served.
    if let Some(caller) = &cli.caller_agent {
        if core.snapshot_async(caller).await.is_none() {
            eprintln!(
                "agents-mcp: --caller-agent {caller:?} does not name an existing agent in this home; refusing to serve tools stamped with an unknown caller"
            );
            std::process::exit(2);
        }
    }
    // Live config: startup resolved the registry/policy
    // above (and refused an unknown provider/caller), but
    // the daemon patches config without restarting this
    // injected server — each tools/list/call re-fingerprints
    // config.json and applies provider/policy changes, or
    // refuses while the config does not parse.
    let server =
        core_mcp_server_with_live_config(core, cli.provider.clone(), cli.caller_agent, &policy);
    // Prefixed stderr + exit 1 on a stdio serve failure,
    // never the `Error: <Debug>` a `main() -> io::Result`
    // prints (a broken stdout pipe already ends serve
    // cleanly inside `serve_stdio`).
    if let Err(e) = server.serve_stdio().await {
        eprintln!("agents-mcp: {e}");
        std::process::exit(1);
    }
}
