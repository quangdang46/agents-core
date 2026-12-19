//! Embedded (in-process) example: build a core, register the
//! built-in providers with any `agents.providers` overrides from
//! the home's `config.json`, run one mock agent while subscribed
//! to its events, print its reply and the stream-event count.
//!
//! Run it with:
//!
//! ```text
//! cargo run -p agents-core --example embedded
//! ```
//!
//! Expected output (the mock provider echoes the prompt, so no
//! provider CLI or network is needed):
//!
//! ```text
//! Mock reply to: Say hello
//! stream events: 4
//! ```
//!
//! With no argument the example uses a throwaway home under the
//! system temp directory and removes it afterwards. The throwaway
//! name carries a random suffix and is created exclusively
//! (`create_dir`, retrying on collision), never derived from the
//! pid alone: a crashed earlier run's leftover home must not be
//! silently reused by a later process that happens to get the
//! same pid, and a predictable `/tmp` path must not be
//! pre-plantable as a symlink. Pass a home
//! directory to keep the state (agent record, timeline, config):
//!
//! ```text
//! cargo run -p agents-core --example embedded -- /path/to/home
//! ```
//!
//! At most one argument is accepted; more is a usage error
//! (exit 2). On every path after the core is built — success,
//! config/start/create/run failure — the core is stopped and a
//! throwaway home is removed, so an error never leaks a running
//! core or the temp home.

use agents_core::{AgentSessionConfig, AgentsCore, CoreConfig, CoreEvent};
use std::path::PathBuf;
use std::time::Duration;

async fn run_example(core: &AgentsCore) -> agents_core::Result<()> {
    // The core starts with an empty provider registry. Register the
    // whole registry built from `agents.providers` in the home's
    // `config.json` (built-ins plus custom providers, display
    // metadata, and config diagnostics). Registering clients one by
    // one with `register_provider` drops that metadata, so prefer
    // `register_provider_registry` — it is what the CLI, daemon,
    // and MCP server do. A missing `config.json` yields defaults; a
    // corrupt one is an error here instead of silently dropping
    // every override.
    let overrides = core.load_daemon_config()?.agents.providers;
    let registry = agents_providers::registry_with_overrides(&overrides);
    core.register_provider_registry(registry).await;

    core.start().await?;
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let agent = core
        .agents()
        .create(AgentSessionConfig {
            provider: "mock".into(),
            cwd: cwd.to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await?;
    // Subscribe before the turn starts: `subscribe_agent`
    // filters the core event bus to this agent (a UI would
    // spawn a task recv-ing for the agent's whole lifetime;
    // `core.subscribe()` is the unfiltered form). Events are
    // counted live alongside the run, then the queue is
    // drained so events published just before the turn
    // settled are not missed. A lagged receiver gets
    // `Err(RecvError::Lagged)` instead of blocking the core —
    // resync from `core.snapshot`/timeline on that.
    let mut events = core.subscribe_agent(agent.id.clone());
    let run = core.run_agent(&agent.id, "Say hello");
    tokio::pin!(run);
    let mut stream_events = 0usize;
    let result = loop {
        tokio::select! {
            result = &mut run => break result?,
            event = events.recv() => {
                if matches!(event, Ok(CoreEvent::AgentStream { .. })) {
                    stream_events += 1;
                }
            }
        }
    };
    while let Ok(Ok(event)) = tokio::time::timeout(Duration::from_millis(10), events.recv()).await {
        if matches!(event, CoreEvent::AgentStream { .. }) {
            stream_events += 1;
        }
    }
    println!("{}", result.final_text);
    println!("stream events: {stream_events}");
    Ok(())
}

/// Create a fresh throwaway home: random suffix, exclusive
/// `create_dir`, retry on collision. Pid-only naming reused a
/// crashed run's stale home whenever the pid was recycled (and
/// was predictable enough to pre-plant in a shared `/tmp`).
fn throwaway_home() -> std::io::Result<PathBuf> {
    use std::time::{SystemTime, UNIX_EPOCH};
    // xorshift64* seeded from the clock and pid: example-grade
    // randomness is enough — exclusivity, not secrecy, is the
    // guarantee (create_dir fails if the name already exists).
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
        ^ u64::from(std::process::id()).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut state = if seed == 0 {
        0x2545_F491_4F6C_DD1D
    } else {
        seed
    };
    let mut next = move || {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        state.wrapping_mul(0x2545_F491_4F6C_DD1D)
    };
    for _ in 0..64 {
        let candidate =
            std::env::temp_dir().join(format!("agents-core-embedded-example-{:016x}", next()));
        match std::fs::create_dir(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "could not create a unique throwaway home",
    ))
}

#[tokio::main]
async fn main() -> agents_core::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (home, throwaway) = match args.as_slice() {
        [] => (throwaway_home()?, true),
        [home] => (PathBuf::from(home), false),
        _ => {
            eprintln!("usage: embedded [home]");
            std::process::exit(2);
        }
    };

    let core = AgentsCore::new(CoreConfig::new(home.clone()));
    let result = run_example(&core).await;
    // Cleanup on error paths too: `stop` is a no-op when the
    // core never started, and the throwaway home is removed
    // even when config load / start / run failed. The original
    // error wins over a stop error.
    let stop_result = core.stop().await;
    if throwaway {
        let _ = std::fs::remove_dir_all(&home);
    }
    result?;
    stop_result
}
