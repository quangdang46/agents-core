//! `agents` — thin headless CLI for `agents-core`.
//!
//! Docker-style commands over the in-process core (mirrors the TS CLI in
//! `packages/cli`: `paseo run/ls/logs/wait`). State lives in the core home
//! (`--home`, `$AGENTS_CORE_HOME`, or `~/.agents-core`): agent records are
//! JSON files, timelines are SQLite (`paseo.db`), so `ls`/`logs` work
//! across processes.
//! `run --detach` spawns a worker process; `stop` signals that worker by
//! its pid file. `agents daemon start` runs the WebSocket daemon
//! (`agents-daemon`) against the same home.

use agents_core::{
    AgentSessionConfig, AgentsCore, CoreConfig, CoreEvent, TimelineKind, WorkspaceKind,
};
use agents_providers::builtin_registry;
use clap::{Parser, Subcommand};
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[derive(Parser)]
#[command(
    name = "agents",
    version,
    about = "Headless agent orchestration core CLI"
)]
struct Cli {
    /// Core home directory (state: agents/, timeline/, projects/, schedules/).
    #[arg(long, global = true, env = "AGENTS_CORE_HOME")]
    home: Option<PathBuf>,

    /// Print machine-readable JSON instead of human text.
    #[arg(long, global = true)]
    json: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Create an agent and run a prompt in the foreground.
    Run {
        /// Prompt to send.
        prompt: String,
        #[arg(long, default_value = "mock")]
        provider: String,
        #[arg(long, default_value = ".")]
        cwd: String,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        mode: Option<String>,
        /// Run in the background (detached worker process).
        #[arg(long)]
        detach: bool,
        /// Run an existing agent instead of creating one.
        #[arg(long)]
        agent_id: Option<String>,
        /// Internal: worker mode for --detach.
        #[arg(long, hide = true)]
        worker: Option<String>,
    },
    /// Create an agent without running it.
    Create {
        #[arg(long, default_value = "mock")]
        provider: String,
        #[arg(long, default_value = ".")]
        cwd: String,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        mode: Option<String>,
        #[arg(long)]
        title: Option<String>,
    },
    /// List agents.
    Ls {
        /// Include archived agents.
        #[arg(short, long)]
        all: bool,
    },
    /// Show an agent's timeline.
    Logs {
        agent_id: String,
        /// Number of rows (default 200, the daemon's fetch page).
        #[arg(long, default_value = "200")]
        limit: usize,
    },
    /// Stop an agent's running turn (detached worker or this process).
    Stop { agent_id: String },
    /// Archive an agent (soft delete; cascades to managed children).
    Archive { agent_id: String },
    /// Delete an agent entirely.
    Delete { agent_id: String },
    /// Inspect one agent in detail.
    Inspect { agent_id: String },
    /// Wait until an agent settles (idle/error/closed) or the timeout elapses.
    Wait {
        agent_id: String,
        #[arg(long, default_value = "60")]
        timeout_secs: u64,
    },
    /// Show core status: home, counts, providers.
    Status,
    /// Daemon commands (WebSocket daemon; see crates/agents-daemon).
    #[command(subcommand)]
    Daemon(DaemonCommands),
    /// Provider commands.
    #[command(subcommand)]
    Provider(ProviderCommands),
    /// Workspace commands.
    #[command(subcommand)]
    Workspace(WorkspaceCommands),
    /// Schedule commands.
    #[command(subcommand)]
    Schedule(ScheduleCommands),
    /// Plugin commands (any-language process plugins, docs/plugins.md).
    #[command(subcommand)]
    Plugin(PluginCommands),
    /// Connected-host registry commands (docs/connected-hosts.md).
    #[command(subcommand)]
    Host(HostCommands),
}

#[derive(Subcommand)]
enum HostCommands {
    /// List registered hosts (credentials never shown).
    Ls,
    /// Register a direct WebSocket host.
    Add {
        source_key: String,
        url: String,
        #[arg(long)]
        label: Option<String>,
        /// Name of an environment variable holding the destination
        /// credential (never pass the credential itself).
        #[arg(long)]
        credential_env: Option<String>,
        #[arg(long)]
        update: bool,
    },
    /// Remove a registration by id.
    Remove { registration_id: String },
}

#[derive(Subcommand)]
enum PluginCommands {
    /// Start configured plugins, list them with tools/hooks, stop them.
    Ls,
    /// Call one plugin tool with JSON arguments.
    Call {
        plugin_id: String,
        tool: String,
        /// JSON arguments object.
        #[arg(default_value = "{}")]
        arguments: String,
    },
}

#[derive(Subcommand)]
enum DaemonCommands {
    /// Start the WebSocket daemon (spawns the agents-daemon binary).
    Start {
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        #[arg(long, default_value_t = 6767)]
        port: u16,
        /// Name of an environment variable holding the daemon password
        /// (passed through to agents-daemon; never the password itself).
        #[arg(long)]
        password_env: Option<String>,
        /// UNSAFE: disable admission auth. Loopback binds only.
        #[arg(long)]
        unsafe_disable_auth: bool,
    },
    /// Create a pairing invitation code (shown once; single-use,
    /// expiring). Operates on the auth store in the daemon home, so it
    /// works while the daemon runs. The local operator is
    /// owner-equivalent, so the default grant is the owner preset;
    /// narrow it with --permissions.
    Pair {
        /// Comma-separated permissions, or a preset: owner, operator,
        /// viewer.
        #[arg(long)]
        permissions: Option<String>,
        /// Invitation lifetime in seconds (default 600, max 3600).
        #[arg(long, default_value_t = 600)]
        ttl_secs: i64,
        /// Label for the principal created on redeem.
        #[arg(long)]
        label: Option<String>,
        /// Principal kind: device (default) or service. A service
        /// principal acts for external subjects and cannot manage
        /// its own access (docs/hub.md).
        #[arg(long, default_value = "device")]
        kind: String,
        /// Opaque external subject id (e.g. a Hub user/role id).
        /// Stored and shown in principal views, never interpreted.
        #[arg(long)]
        external_subject: Option<String>,
    },
    /// List paired principals and their credentials (no secrets).
    Principals,
    /// Revoke a principal (and its credentials) or a single credential.
    /// Live sessions on it are evicted by the running daemon.
    Revoke {
        #[arg(long, conflicts_with = "credential_id")]
        principal_id: Option<String>,
        #[arg(long)]
        credential_id: Option<String>,
    },
}

#[derive(Subcommand)]
enum ProviderCommands {
    /// List providers and their availability.
    Ls,
}

#[derive(Subcommand)]
enum WorkspaceCommands {
    /// List workspaces.
    Ls,
    /// Create a workspace (and its project, if needed).
    Create {
        path: String,
        #[arg(long, default_value = "directory")]
        kind: String,
    },
}

#[derive(Subcommand)]
enum ScheduleCommands {
    /// List schedules.
    Ls,
}

async fn build_core(home: PathBuf) -> Result<AgentsCore, agents_core::AgentsError> {
    let core = AgentsCore::new(CoreConfig::new(home));
    let registry = builtin_registry();
    for id in registry.providers() {
        if let Some(client) = registry.get(&id) {
            core.register_provider(client).await;
        }
    }
    core.start().await?;
    Ok(core)
}

fn print_json<T: serde::Serialize>(json_mode: bool, value: &T) {
    if json_mode {
        println!("{}", serde_json::to_string_pretty(value).unwrap());
    }
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let home = cli.home.clone().unwrap_or_else(CoreConfig::default_home);
    let json_mode = cli.json;
    if let Err(e) = run(cli, home).await {
        if json_mode {
            println!("{}", serde_json::json!({ "error": e.to_string() }));
        } else {
            eprintln!("agents: error: {e}");
        }
        std::process::exit(1);
    }
}

async fn run(cli: Cli, home: PathBuf) -> Result<(), agents_core::AgentsError> {
    let json_mode = cli.json;
    match cli.command {
        Commands::Run {
            prompt,
            provider,
            cwd,
            model,
            mode,
            detach,
            agent_id,
            worker,
        } => {
            if let Some(worker_id) = worker {
                // Prompt arrives on stdin (see detach spawn): argv
                // is world-readable via `ps`, prompts are not.
                let prompt = if prompt == "-" {
                    use std::io::Read;
                    let mut text = String::new();
                    std::io::stdin().read_to_string(&mut text)?;
                    text
                } else {
                    prompt
                };
                return run_worker(home, worker_id, prompt).await;
            }
            let core = build_core(home.clone()).await?;
            let agent_id = match agent_id {
                Some(id) => id,
                None => {
                    let record = core
                        .agents()
                        .create(AgentSessionConfig {
                            provider: provider.clone(),
                            cwd: cwd.clone(),
                            model,
                            mode_id: mode,
                            ..Default::default()
                        })
                        .await?;
                    record.id
                }
            };
            if detach {
                // Spawn a detached worker running this same binary.
                let exe = std::env::current_exe()?;
                let mut cmd = tokio::process::Command::new(exe);
                cmd.arg("--home")
                    .arg(&home)
                    .arg("run")
                    .arg("-")
                    .arg("--agent-id")
                    .arg(&agent_id)
                    .arg("--worker")
                    .arg(&agent_id)
                    .stdin(std::process::Stdio::piped())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null());
                let mut child = cmd.spawn()?;
                if let Some(mut stdin) = child.stdin.take() {
                    use tokio::io::AsyncWriteExt;
                    stdin.write_all(prompt.as_bytes()).await?;
                    stdin.shutdown().await?;
                }
                let pid = child.id().ok_or_else(|| {
                    agents_core::AgentsError::Other("could not spawn worker".into())
                })?;
                std::fs::create_dir_all(home.join("workers"))?;
                std::fs::write(
                    home.join("workers").join(format!("{agent_id}.pid")),
                    pid.to_string(),
                )?;
                // Detach: do not wait.
                drop(child);
                if json_mode {
                    println!(
                        "{}",
                        serde_json::json!({ "agentId": agent_id, "pid": pid, "detached": true })
                    );
                } else {
                    println!("agent {agent_id} running in background (pid {pid})");
                    println!("agents logs {agent_id}   # follow the timeline");
                    println!("agents stop {agent_id}   # stop it");
                }
                return Ok(());
            }
            // Foreground: stream assistant text as it arrives.
            let done = Arc::new(AtomicBool::new(false));
            let mut sub = core.subscribe_agent(agent_id.clone());
            let done2 = done.clone();
            let stream_task = tokio::spawn(async move {
                loop {
                    if done2.load(Ordering::SeqCst) {
                        break;
                    }
                    match tokio::time::timeout(Duration::from_millis(200), sub.recv()).await {
                        Ok(Ok(CoreEvent::AgentStream { event, .. })) => {
                            if let agents_core::AgentStreamEvent::Timeline { item, .. } = event {
                                if let TimelineKind::AssistantMessage { text, .. } = &item.kind {
                                    print!("{text}");
                                    let _ = std::io::stdout().flush();
                                }
                            }
                        }
                        Ok(Ok(_)) => {}
                        Ok(Err(_)) => break,
                        Err(_) => continue,
                    }
                }
            });
            let result = core.run_agent(&agent_id, &prompt).await;
            done.store(true, Ordering::SeqCst);
            let _ = stream_task.await;
            match result {
                Ok(r) => {
                    if !json_mode {
                        println!();
                        if r.canceled {
                            println!("(turn canceled)");
                        }
                    } else {
                        print_json(
                            true,
                            &serde_json::json!({
                                "agentId": agent_id,
                                "finalText": r.final_text,
                                "canceled": r.canceled,
                            }),
                        );
                    }
                    Ok(())
                }
                Err(e) => Err(e),
            }
        }
        Commands::Create {
            provider,
            cwd,
            model,
            mode,
            title,
        } => {
            let core = build_core(home).await?;
            let record = core
                .agents()
                .create(AgentSessionConfig {
                    provider,
                    cwd,
                    model,
                    mode_id: mode,
                    title,
                    ..Default::default()
                })
                .await?;
            if json_mode {
                print_json(true, &record);
            } else {
                println!("{}  {}  {}", record.id, record.provider, record.cwd);
            }
            Ok(())
        }
        Commands::Ls { all } => {
            let core = build_core(home).await?;
            let agents = core.list_snapshots(all, false);
            if json_mode {
                let rows: Vec<_> = agents.iter().map(|s| &s.record).collect();
                print_json(true, &rows);
            } else if agents.is_empty() {
                println!("No agents. Run `agents run \"Fix the failing test\"` to create one.");
            } else {
                for snap in agents {
                    let r = &snap.record;
                    let archived = if r.is_archived() { " [archived]" } else { "" };
                    println!(
                        "{:<36}  {:<10}  {:<12}  {}{}",
                        r.id,
                        r.provider,
                        r.last_status,
                        r.title.clone().unwrap_or_else(|| r.cwd.clone()),
                        archived
                    );
                }
            }
            Ok(())
        }
        Commands::Logs { agent_id, limit } => {
            let core = build_core(home).await?;
            let rows = core.fetch_timeline(&agent_id, 0, limit).await;
            if json_mode {
                print_json(true, &rows);
            } else if rows.is_empty() {
                println!("No timeline rows for {agent_id}.");
            } else {
                for row in rows {
                    let text = match &row.kind {
                        TimelineKind::UserMessage { text, .. } => format!("you: {text}"),
                        TimelineKind::AssistantMessage { text, .. } => format!("{text}"),
                        TimelineKind::Reasoning { text } => format!("(thinking) {text}"),
                        TimelineKind::ToolCall { name, status, .. } => {
                            format!("(tool {name} {})", status.clone().unwrap_or_default())
                        }
                        TimelineKind::ToolResult { call_id, .. } => {
                            format!("(tool result {call_id})")
                        }
                        TimelineKind::System { text } => format!("(system) {text}"),
                        TimelineKind::Error { text } => format!("(error) {text}"),
                        TimelineKind::PermissionRequest { name, .. } => {
                            format!("(permission requested: {name})")
                        }
                        TimelineKind::TurnMetrics { .. } => "(metrics)".to_string(),
                    };
                    println!("[{} seq={}] {}", row.timestamp.to_rfc3339(), row.seq, text);
                }
            }
            Ok(())
        }
        Commands::Stop { agent_id } => {
            // Detached worker: signal it by pid file.
            let pid_file = home.join("workers").join(format!("{agent_id}.pid"));
            if pid_file.exists() {
                let pid = std::fs::read_to_string(&pid_file)?.trim().to_string();
                let status = tokio::process::Command::new("kill")
                    .arg("-TERM")
                    .arg(&pid)
                    .status()
                    .await;
                match status {
                    Ok(s) if s.success() => {
                        println!("stopped worker {pid} for agent {agent_id}");
                    }
                    _ => println!("could not signal worker {pid} (it may already be gone)"),
                }
                let _ = std::fs::remove_file(&pid_file);
                return Ok(());
            }
            // No worker: try the in-process interrupt path.
            let core = build_core(home).await?;
            let stopped = core.interrupt_agent(&agent_id).await?;
            if stopped {
                println!("interrupted agent {agent_id}");
            } else {
                println!("agent {agent_id} is not running");
            }
            Ok(())
        }
        Commands::Archive { agent_id } => {
            let core = build_core(home).await?;
            let record = core.archive_agent(&agent_id).await?;
            if json_mode {
                print_json(true, &record);
            } else {
                println!("archived {}", record.id);
            }
            Ok(())
        }
        Commands::Delete { agent_id } => {
            let core = build_core(home).await?;
            let record = core.delete_agent(&agent_id).await?;
            if json_mode {
                print_json(true, &record);
            } else {
                println!("deleted {}", record.id);
            }
            Ok(())
        }
        Commands::Inspect { agent_id } => {
            let core = build_core(home).await?;
            match core.snapshot(&agent_id) {
                Some(snap) => {
                    if json_mode {
                        print_json(true, &snap.record);
                    } else {
                        let r = &snap.record;
                        println!("id:         {}", r.id);
                        println!("provider:   {}", r.provider);
                        println!("cwd:        {}", r.cwd);
                        println!("status:     {}", r.last_status);
                        println!("title:      {}", r.title.clone().unwrap_or_default());
                        println!("created:    {}", r.created_at);
                        println!("updated:    {}", r.updated_at);
                        println!("workspace:  {}", r.workspace_id.clone().unwrap_or_default());
                        println!("parent:     {}", r.parent_agent_id().unwrap_or("-"));
                        println!("children:   {}", snap.children);
                        println!("pending permissions: {}", snap.pending_permissions);
                        if let Some(e) = &r.last_error {
                            println!("last error: {e}");
                        }
                    }
                    Ok(())
                }
                None => Err(agents_core::AgentsError::AgentNotFound(agent_id)),
            }
        }
        Commands::Wait {
            agent_id,
            timeout_secs,
        } => {
            let core = build_core(home).await?;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
            loop {
                let status = core.snapshot(&agent_id).map(|s| s.record.last_status);
                match status {
                    None => return Err(agents_core::AgentsError::AgentNotFound(agent_id)),
                    Some(s)
                        if s != agents_core::AgentStatus::Running
                            && s != agents_core::AgentStatus::Initializing =>
                    {
                        if json_mode {
                            println!(
                                "{}",
                                serde_json::json!({ "agentId": agent_id, "status": s.to_string() })
                            );
                        } else {
                            println!("agent {agent_id} settled: {s}");
                        }
                        return Ok(());
                    }
                    _ => {
                        if tokio::time::Instant::now() >= deadline {
                            return Err(agents_core::AgentsError::Timeout {
                                operation: format!("wait for agent {agent_id}"),
                                waited_ms: timeout_secs * 1000,
                            });
                        }
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                }
            }
        }
        Commands::Host(command) => {
            let registry = agents_core::HostRegistry::new(&home);
            match command {
                HostCommands::Ls => {
                    let hosts = registry.list()?;
                    if json_mode {
                        print_json(true, &serde_json::json!({ "hosts": hosts }));
                    } else if hosts.is_empty() {
                        println!("no hosts registered");
                    } else {
                        for host in &hosts {
                            println!(
                                "{}  {}  {}  {}",
                                host.registration_id, host.source_key, host.target_url, host.status
                            );
                        }
                    }
                    Ok(())
                }
                HostCommands::Add {
                    source_key,
                    url,
                    label,
                    credential_env,
                    update,
                } => {
                    let credential = match &credential_env {
                        Some(var) => Some(std::env::var(var).map_err(|_| {
                            agents_core::AgentsError::Other(format!(
                                "--credential-env {var}: variable is unset"
                            ))
                        })?),
                        None => None,
                    };
                    let host = registry.add(
                        "local",
                        &source_key,
                        label,
                        agents_core::HostTarget {
                            kind: "direct".to_string(),
                            url,
                            credential,
                            auth_kind: None,
                        },
                        update,
                    )?;
                    println!(
                        "{}  {}  {}",
                        host.registration_id, host.source_key, host.status
                    );
                    Ok(())
                }
                HostCommands::Remove { registration_id } => {
                    let removed = registry.remove(&registration_id)?;
                    println!("{}", if removed { "removed" } else { "not found" });
                    Ok(())
                }
            }
        }
        Commands::Plugin(command) => {
            let core = AgentsCore::new(CoreConfig::new(home.clone()));
            let config = core.load_daemon_config()?;
            if !config.plugins_enabled {
                return Err(agents_core::AgentsError::Other(
                    "plugins are disabled: set pluginsEnabled=true in config.json".to_string(),
                ));
            }
            let manager = agents_plugins::PluginManager::new(None, Some(home.clone()));
            for (id, entry) in &config.plugins {
                if !entry.enabled {
                    continue;
                }
                let directory = match agents_plugins::resolve_plugin_source(&home, id, entry) {
                    Ok(directory) => directory,
                    Err(e) => {
                        eprintln!("plugin '{id}' failed to resolve source: {e}");
                        continue;
                    }
                };
                if let Err(e) = manager
                    .start_plugin_with_settings(
                        &directory,
                        entry.permissions.as_deref(),
                        entry.settings.clone(),
                    )
                    .await
                {
                    eprintln!("plugin '{id}' failed to start: {e}");
                }
            }
            let result = match command {
                PluginCommands::Ls => {
                    let plugins = manager.list().await;
                    if json_mode {
                        print_json(true, &serde_json::json!({ "plugins": plugins }));
                    } else if plugins.is_empty() {
                        println!("no plugins configured");
                    } else {
                        for plugin in &plugins {
                            let tools: Vec<&str> =
                                plugin.tools.iter().map(|t| t.name.as_str()).collect();
                            println!(
                                "{}  {:?}  tools=[{}]  hooks=[{}]",
                                plugin.id,
                                plugin.status,
                                tools.join(", "),
                                plugin.hooks.join(", ")
                            );
                        }
                    }
                    Ok(())
                }
                PluginCommands::Call {
                    plugin_id,
                    tool,
                    arguments,
                } => {
                    let arguments: serde_json::Value =
                        serde_json::from_str(&arguments).map_err(|e| {
                            agents_core::AgentsError::Other(format!("arguments must be JSON: {e}"))
                        })?;
                    // Local operator is owner-equivalent.
                    let caller: std::collections::HashSet<String> =
                        agents_core::plugins::known_plugin_permissions()
                            .into_iter()
                            .collect();
                    match manager
                        .call_tool(&plugin_id, &tool, arguments, &caller)
                        .await
                    {
                        Ok(result) => {
                            println!("{}", serde_json::to_string_pretty(&result).unwrap());
                            Ok(())
                        }
                        Err(e) => Err(agents_core::AgentsError::Other(e.to_string())),
                    }
                }
            };
            manager.shutdown_all().await;
            result
        }
        Commands::Status => {
            let core = build_core(home.clone()).await?;
            let agents = core.list_snapshots(true, true);
            let running = agents
                .iter()
                .filter(|s| s.record.last_status == agents_core::AgentStatus::Running)
                .count();
            let providers = core.providers().await;
            if json_mode {
                print_json(
                    true,
                    &serde_json::json!({
                        "home": home,
                        "agents": agents.len(),
                        "running": running,
                        "providers": providers,
                    }),
                );
            } else {
                println!("home:      {}", home.display());
                println!("agents:    {} ({} running)", agents.len(), running);
                println!("providers: {}", providers.join(", "));
            }
            Ok(())
        }
        Commands::Daemon(DaemonCommands::Start {
            host,
            port,
            password_env,
            unsafe_disable_auth,
        }) => {
            // Exec the sibling agents-daemon binary (same dir as `agents`,
            // falling back to PATH); one implementation, two entry points.
            let exe = std::env::current_exe()
                .ok()
                .and_then(|p| p.parent().map(|d| d.join("agents-daemon")))
                .filter(|p| p.exists())
                .unwrap_or_else(|| PathBuf::from("agents-daemon"));
            let mut cmd = std::process::Command::new(exe);
            cmd.arg("--host")
                .arg(&host)
                .arg("--port")
                .arg(port.to_string())
                .arg("--home")
                .arg(&home);
            if let Some(var) = &password_env {
                cmd.arg("--password-env").arg(var);
            }
            if unsafe_disable_auth {
                eprintln!(
                    "agents: WARNING --unsafe-disable-auth: admission auth is OFF. \
                     Anything that can reach the socket controls the daemon."
                );
                cmd.arg("--unsafe-disable-auth");
            }
            let status = cmd.status().map_err(|e| {
                agents_core::AgentsError::Other(format!("failed to start agents-daemon: {e}"))
            })?;
            if !status.success() {
                return Err(agents_core::AgentsError::Other(format!(
                    "agents-daemon exited with {status}"
                )));
            }
            Ok(())
        }
        Commands::Daemon(DaemonCommands::Pair {
            permissions,
            ttl_secs,
            label,
            kind,
            external_subject,
        }) => {
            use agents_daemon::auth::{
                expand_preset, owner_permissions, validate_permissions, AuthManager, PrincipalKind,
                MAX_INVITATION_TTL_SECS,
            };
            let kind = PrincipalKind::parse(&kind).ok_or_else(|| {
                agents_core::AgentsError::Other("--kind must be device or service".into())
            })?;
            if !(1..=MAX_INVITATION_TTL_SECS).contains(&ttl_secs) {
                return Err(agents_core::AgentsError::Other(
                    "--ttl-secs must be between 1 and 3600".into(),
                ));
            }
            let requested = match &permissions {
                None => owner_permissions(),
                Some(value) => match expand_preset(value.trim()) {
                    Some(perms) => perms,
                    None => {
                        let list: Vec<String> = value
                            .split(',')
                            .map(|p| p.trim().to_string())
                            .filter(|p| !p.is_empty())
                            .collect();
                        validate_permissions(&list).map_err(|e| {
                            agents_core::AgentsError::Other(format!(
                                "{e}: {value} (expected comma-separated permissions or owner/operator/viewer)"
                            ))
                        })?
                    }
                },
            };
            let auth = AuthManager::from_env(home);
            let created = auth
                .create_invitation_typed(
                    &owner_permissions(),
                    Some(requested),
                    ttl_secs,
                    label,
                    kind,
                    external_subject.clone(),
                )
                .map_err(|e| agents_core::AgentsError::Other(e.to_string()))?;
            if json_mode {
                // The code is the operator-requested output, shown once.
                println!(
                    "{}",
                    serde_json::json!({
                        "code": created.code,
                        "invitationId": created.invitation_id,
                        "permissions": created.permissions,
                        "expiresAt": created.expires_at,
                        "principalKind": kind.as_str(),
                        "externalSubject": external_subject,
                    })
                );
            } else {
                println!("pairing code (single-use, shown once): {}", created.code);
                println!("permissions: {}", created.permissions.join(", "));
                println!("expires at unix time {}", created.expires_at);
                println!(
                    "redeem with daemon.auth.pairing.redeem.request, then hello \
                     with the issued credential"
                );
            }
            Ok(())
        }
        Commands::Daemon(DaemonCommands::Principals) => {
            let auth = agents_daemon::AuthManager::from_env(home);
            let principals = auth
                .list_principals()
                .map_err(|e| agents_core::AgentsError::Other(e.to_string()))?;
            if json_mode {
                println!("{}", serde_json::json!({ "principals": principals }));
            } else if principals.is_empty() {
                println!("No paired principals. Create one with `agents daemon pair`.");
            } else {
                for p in &principals {
                    let revoked = if p.revoked_at.is_some() {
                        " [revoked]"
                    } else {
                        ""
                    };
                    let subject = p
                        .external_subject
                        .as_deref()
                        .map(|subject| format!(" subject:{subject}"))
                        .unwrap_or_default();
                    println!(
                        "{}  [{}]{}  {}{}  permissions: {}",
                        p.id,
                        p.kind.as_str(),
                        subject,
                        p.label.clone().unwrap_or_default(),
                        revoked,
                        p.permissions.join(", ")
                    );
                    for c in &p.credentials {
                        let revoked = if c.revoked_at.is_some() {
                            " [revoked]"
                        } else {
                            ""
                        };
                        println!("  credential {}{}", c.id, revoked);
                    }
                }
            }
            Ok(())
        }
        Commands::Daemon(DaemonCommands::Revoke {
            principal_id,
            credential_id,
        }) => {
            let auth = agents_daemon::AuthManager::from_env(home);
            let (kind, id, revoked) = match (&principal_id, &credential_id) {
                (Some(id), None) => (
                    "principal",
                    id.clone(),
                    auth.revoke_principal(id)
                        .map_err(|e| agents_core::AgentsError::Other(e.to_string()))?,
                ),
                (None, Some(id)) => (
                    "credential",
                    id.clone(),
                    auth.revoke_credential(id)
                        .map_err(|e| agents_core::AgentsError::Other(e.to_string()))?,
                ),
                _ => {
                    return Err(agents_core::AgentsError::Other(
                        "pass exactly one of --principal-id or --credential-id".into(),
                    ))
                }
            };
            if json_mode {
                println!(
                    "{}",
                    serde_json::json!({ "revoked": revoked, "kind": kind, "id": id })
                );
            } else if revoked {
                println!("revoked {kind} {id}");
            } else {
                println!("{kind} {id} not found or already revoked");
            }
            Ok(())
        }
        Commands::Provider(ProviderCommands::Ls) => {
            let core = build_core(home).await?;
            let registry = builtin_registry();
            let mut rows = Vec::new();
            for id in registry.providers() {
                let available = registry
                    .get(&id)
                    .map(|c| {
                        let c = c.clone();
                        async move { c.is_available().await }
                    })
                    .unwrap();
                let available = available.await;
                let _ = core;
                rows.push(serde_json::json!({
                    "provider": id,
                    "available": available,
                }));
            }
            if json_mode {
                print_json(true, &rows);
            } else {
                for row in rows {
                    println!(
                        "{:<12}  {}",
                        row["provider"].as_str().unwrap_or(""),
                        if row["available"].as_bool().unwrap_or(false) {
                            "available"
                        } else {
                            "unavailable (binary not installed)"
                        }
                    );
                }
            }
            Ok(())
        }
        Commands::Workspace(WorkspaceCommands::Ls) => {
            let core = build_core(home).await?;
            let workspaces = core.list_workspaces(false).await;
            if json_mode {
                print_json(true, &workspaces);
            } else if workspaces.is_empty() {
                println!("No workspaces.");
            } else {
                for ws in workspaces {
                    println!("{:<24}  {}  {}", ws.workspace_id, ws.cwd, ws.name());
                }
            }
            Ok(())
        }
        Commands::Workspace(WorkspaceCommands::Create { path, kind }) => {
            let core = build_core(home).await?;
            let kind = match kind.as_str() {
                "worktree" => WorkspaceKind::Worktree,
                "local_checkout" => WorkspaceKind::LocalCheckout,
                _ => WorkspaceKind::Directory,
            };
            let project = core.create_project(&path).await?;
            let ws = core
                .create_workspace(&project.project_id, path, kind)
                .await?;
            if json_mode {
                print_json(true, &ws);
            } else {
                println!("{}  {}", ws.workspace_id, ws.cwd);
            }
            Ok(())
        }
        Commands::Schedule(ScheduleCommands::Ls) => {
            let core = build_core(home).await?;
            let schedules = core.list_schedules().await;
            if json_mode {
                print_json(true, &schedules);
            } else if schedules.is_empty() {
                println!("No schedules.");
            } else {
                for s in schedules {
                    println!(
                        "{:<10}  {:<10}  {}",
                        s.id,
                        format!("{:?}", s.status).to_lowercase(),
                        s.prompt
                    );
                }
            }
            Ok(())
        }
    }
}

/// Detached worker: run one turn for an existing agent, then exit.
async fn run_worker(
    home: PathBuf,
    agent_id: String,
    prompt: String,
) -> Result<(), agents_core::AgentsError> {
    let core = build_core(home.clone()).await?;
    std::fs::create_dir_all(home.join("workers"))?;
    std::fs::write(
        home.join("workers").join(format!("{agent_id}.pid")),
        std::process::id().to_string(),
    )?;
    let result = core.run_agent(&agent_id, &prompt).await;
    let _ = std::fs::remove_file(home.join("workers").join(format!("{agent_id}.pid")));
    result.map(|_| ())
}
