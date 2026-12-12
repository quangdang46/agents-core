//! `agents-daemon` binary: start the WebSocket daemon.
//!
//! Listens on `--host` / `--port` (default `127.0.0.1:6767`, the TS
//! daemon's port) against a home directory (`--home`, default
//! `~/.agents-core`). Stops cleanly on SIGTERM / SIGINT.

use agents_core::{AgentsCore, CoreConfig};
use agents_daemon::{Daemon, DaemonConfig};
use agents_providers::builtin_registry;
use clap::Parser;
use std::path::PathBuf;
use tokio::sync::oneshot;

#[derive(Parser, Debug)]
#[command(name = "agents-daemon", about = "WebSocket daemon for agents-core")]
struct Cli {
    /// Interface to listen on.
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    /// Port to listen on.
    #[arg(long, default_value_t = 6767)]
    port: u16,
    /// Home directory for agent records, timelines, workspaces.
    #[arg(long)]
    home: Option<PathBuf>,
    /// Name of an environment variable holding the daemon password
    /// (managed-by-env semantics; the password itself never appears on
    /// the command line). Without this, PASEO_PASSWORD, then
    /// AGENTS_DAEMON_PASSWORD, then the persisted hash are used.
    #[arg(long)]
    password_env: Option<String>,
    /// UNSAFE: disable admission auth entirely. Loopback binds only;
    /// anything that can reach the socket controls the daemon.
    #[arg(long)]
    unsafe_disable_auth: bool,
}

fn default_home() -> PathBuf {
    std::env::var("HOME")
        .map(|h| PathBuf::from(h).join(".agents-core"))
        .unwrap_or_else(|_| PathBuf::from(".agents-core"))
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let cli = Cli::parse();
    let home = cli.home.unwrap_or_else(default_home);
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

    let password = match &cli.password_env {
        Some(var) => match std::env::var(var) {
            Ok(value) if !value.is_empty() => Some(value),
            _ => {
                eprintln!("agents-daemon: --password-env {var}: variable is unset or empty");
                std::process::exit(2);
            }
        },
        None => None,
    };
    if cli.unsafe_disable_auth {
        eprintln!(
            "agents-daemon: WARNING --unsafe-disable-auth: admission auth is OFF. \
             Anything that can reach this socket controls the daemon. Loopback only."
        );
    }
    let daemon = Daemon::new(
        core,
        DaemonConfig {
            host: cli.host,
            port: cli.port,
            server_id: String::new(), // persistent identity from core home
            auth_required: !cli.unsafe_disable_auth,
            password,
            ..Default::default()
        },
    );
    let listener = daemon.bind().await?;
    let addr = listener.local_addr()?;
    eprintln!(
        "agents-daemon {} listening on ws://{} (server_id={})",
        agents_daemon::DAEMON_VERSION,
        addr,
        daemon.server_id()
    );

    // Clean shutdown on SIGTERM or SIGINT.
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler");
        let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
            .expect("failed to install SIGINT handler");
        tokio::select! {
            _ = sigterm.recv() => eprintln!("agents-daemon: SIGTERM received, shutting down"),
            _ = sigint.recv() => eprintln!("agents-daemon: SIGINT received, shutting down"),
        }
        let _ = shutdown_tx.send(());
    });

    daemon.serve(listener, shutdown_rx).await?;
    eprintln!("agents-daemon: stopped");
    Ok(())
}
