//! `agents-daemon` binary: start the WebSocket daemon.
//!
//! Listens on `--host` / `--port` (default `127.0.0.1:6767`, the TS
//! daemon's port) against a home directory (`--home`, default
//! `~/.agents-core`). Stops cleanly on SIGTERM / SIGINT.

use agents_core::{AgentsCore, CoreConfig, StartMode};
use agents_daemon::{Daemon, DaemonConfig, DaemonHomeLock};
use agents_providers::registry_with_overrides;
use clap::Parser;
use std::path::PathBuf;
use tokio::sync::oneshot;

#[derive(Parser, Debug)]
#[command(
    name = "agents-daemon",
    version,
    about = "WebSocket daemon for agents-core"
)]
struct Cli {
    /// Interface to listen on. Default: `daemon.listen` from
    /// config.json, else 127.0.0.1.
    #[arg(long)]
    host: Option<String>,
    /// Port to listen on. Default: `daemon.listen` from
    /// config.json, else 6767.
    #[arg(long)]
    port: Option<u16>,
    /// Home directory for agent records, timelines, workspaces.
    /// Default: $AGENTS_CORE_HOME, else legacy $PASEO_HOME,
    /// else ~/.agents-core (core resolution, same as CLI).
    #[arg(long)]
    home: Option<PathBuf>,
    /// Name of an environment variable holding the daemon password
    /// (managed-by-env semantics; the password itself never appears on
    /// the command line). Without this, AGENTS_CORE_PASSWORD, then legacy
    /// PASEO_PASSWORD, then AGENTS_DAEMON_PASSWORD, then the
    /// persisted hash are used.
    #[arg(long)]
    password_env: Option<String>,
    /// UNSAFE: disable admission auth entirely. Loopback binds only;
    /// anything that can reach the socket controls the daemon.
    #[arg(long)]
    unsafe_disable_auth: bool,
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    // Install SIGTERM/SIGINT handlers before bind and core
    // start, not after: a signal during startup (bind,
    // provider registry, Primary recovery) previously hit the
    // default disposition and killed the process uncleanly —
    // local credential/discovery left pointing at a dead port,
    // core never stopped. Tokio buffers a signal delivered
    // before the first `recv`, so one arriving during startup
    // is honored as soon as `serve` starts and teardown runs
    // in order.
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("failed to install SIGTERM handler");
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .expect("failed to install SIGINT handler");
    let home = match CoreConfig::resolve_home_arg(cli.home) {
        Ok(home) => home,
        Err(message) => {
            eprintln!("agents-daemon: {message}");
            std::process::exit(2);
        }
    };
    // One daemon per home: take the paseo.pid flock before core
    // start (primary recovery) and before bind rotates the local
    // credential, and hold it for the process lifetime. A second
    // daemon on this home exits here, naming the holder.
    // An unwritable home (or a second daemon) is a generic
    // startup failure: exit 1 (docs/cli.md).
    let _home_lock = match DaemonHomeLock::acquire(&home) {
        Ok(lock) => lock,
        Err(e) => {
            eprintln!("agents-daemon: {e}");
            std::process::exit(1);
        }
    };
    // Read + scrub the password env BEFORE core start: primary
    // start can spawn providers/workspace git, and a custom
    // --password-env name is in no child strip list. Standard
    // spellings are scrubbed too (from_env is skipped when a
    // custom var is given). Unset var fails before side effects.
    let password = match &cli.password_env {
        Some(var) => {
            let value = std::env::var(var);
            // Scrub in every outcome: a non-UTF-8 or empty value
            // must not leak into provider/plugin children either.
            std::env::remove_var(var);
            match value {
                Ok(value) if !value.is_empty() => Some(value),
                Err(std::env::VarError::NotUnicode(_)) => {
                    eprintln!("agents-daemon: --password-env {var}: variable is not valid UTF-8");
                    std::process::exit(2);
                }
                _ => {
                    eprintln!("agents-daemon: --password-env {var}: variable is unset or empty");
                    std::process::exit(2);
                }
            }
        }
        None => None,
    };
    if cli.password_env.is_some() {
        for key in [
            "AGENTS_CORE_PASSWORD",
            "PASEO_PASSWORD",
            "AGENTS_DAEMON_PASSWORD",
        ] {
            std::env::remove_var(key);
        }
    }
    let core = AgentsCore::new(CoreConfig::new(home));
    // A corrupt config must not silently become defaults:
    // listen address, provider overrides, and auth-adjacent
    // settings would all change without the operator knowing.
    // Exit by the typed taxonomy (`cli_exit_code`, docs/cli.md),
    // not a blanket 2: corrupt JSON is a serialization error,
    // exit 1 — the same exit the CLI and agents-mcp give it.
    // (An `InvalidConfig` load error stays 2.)
    let daemon_config = match core.load_daemon_config() {
        Ok(config) => config,
        Err(e) => {
            eprintln!("agents-daemon: config.json could not be loaded: {e}");
            std::process::exit(e.cli_exit_code());
        }
    };
    let (host, port) = match agents_core::resolve_listen(
        cli.host.as_deref(),
        cli.port,
        Some(daemon_config.daemon.listen.as_str()),
    ) {
        Ok(addr) => addr,
        Err(e) => {
            eprintln!("agents-daemon: {e}");
            std::process::exit(2);
        }
    };
    if cli.unsafe_disable_auth {
        eprintln!(
            "agents-daemon: WARNING --unsafe-disable-auth: admission auth is OFF. \
             Anything that can reach this socket controls the daemon. Loopback only."
        );
    }
    // Typed startup taxonomy (`DaemonStartupError::exit_code`,
    // docs/cli.md): corrupt server identity / invalid config
    // is 2, an unwritable home is 1 -- never a blanket 2.
    let daemon = match Daemon::try_new(
        core.clone(),
        DaemonConfig {
            host,
            port,
            server_id: String::new(), // persistent identity from core home
            auth_required: !cli.unsafe_disable_auth,
            password,
            ..Default::default()
        },
    ) {
        Ok(daemon) => daemon,
        Err(e) => {
            eprintln!("agents-daemon: {e}");
            std::process::exit(e.exit_code());
        }
    };
    // Bind first: bind policy (non-loopback/auth), port
    // availability, and the local credential are all settled
    // before Primary recovery/dispatch. A refused start must
    // have no provider side effects — no queue dispatch, no
    // schedule firing, no running-record repair.
    // Startup/serve failures are prefixed `agents-daemon: ...`
    // on stderr with a matrix exit code (docs/cli.md), never
    // the `Error: <Debug>` a `main() -> io::Result` prints.
    // The exit comes from the typed `DaemonStartupError`:
    // bind-policy refusals are invalid config (`2`), an OS
    // bind failure -- `EACCES` included, though its io kind
    // is also `PermissionDenied` -- and other bind/serve I/O
    // failures are generic (`1`).
    let listener = match daemon.bind().await {
        Ok(listener) => listener,
        Err(e) => {
            eprintln!("agents-daemon: {e}");
            std::process::exit(e.exit_code());
        }
    };
    let addr = match listener.local_addr() {
        Ok(addr) => addr,
        Err(e) => {
            eprintln!("agents-daemon: {e}");
            std::process::exit(1);
        }
    };
    let overrides = daemon_config.agents.providers;
    let registry = registry_with_overrides(&overrides);
    // Config entries that could not register as written are
    // logged here and carried as `error` in provider listings;
    // they never silently vanish (docs/custom-providers.md).
    for diagnostic in registry.diagnostics() {
        eprintln!(
            "agents-daemon: warning: agents.providers.{}: {}",
            diagnostic.provider, diagnostic.error
        );
    }
    // envPassThrough names that will not reach the provider
    // child: warn once here at daemon startup (registry
    // construction itself is silent — it also runs on every
    // CLI invocation, where this was pure noise).
    let mut provider_ids: Vec<&String> = overrides.keys().collect();
    provider_ids.sort();
    for provider_id in provider_ids {
        let missing = agents_providers::missing_env_pass_through(&overrides[provider_id]);
        if !missing.is_empty() {
            eprintln!(
                "agents-daemon: warning: agents.providers.{}: envPassThrough variable(s) will not reach the provider child: {}",
                agents_text::log_sanitize::sanitize_log_field_capped(provider_id, 256),
                agents_core::provider::bound_echo_keys(
                    missing.iter().map(String::as_str),
                    missing.len()
                )
            );
        }
    }
    core.register_provider_registry(registry).await;
    // The daemon is the home's primary owner: recovery, queue
    // dispatch, schedule ticker, observers, idle collection.
    if let Err(e) = core.start_with_mode(StartMode::Primary).await {
        // Bound but never served: do not leave a live local
        // credential / discovery record pointing at a dead port.
        daemon.abort_bound_start();
        eprintln!("agents-daemon: core start failed: {e}");
        std::process::exit(e.cli_exit_code());
    }
    eprintln!(
        "agents-daemon {} listening on ws://{} (server_id={})",
        agents_daemon::DAEMON_VERSION,
        addr,
        daemon.server_id()
    );

    // Clean shutdown on SIGTERM or SIGINT.
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        tokio::select! {
            _ = sigterm.recv() => eprintln!("agents-daemon: SIGTERM received, shutting down"),
            _ = sigint.recv() => eprintln!("agents-daemon: SIGINT received, shutting down"),
        }
        let _ = shutdown_tx.send(());
    });

    if let Err(e) = daemon.serve(listener, shutdown_rx).await {
        eprintln!("agents-daemon: {e}");
        std::process::exit(e.exit_code());
    }
    eprintln!("agents-daemon: stopped");
}
