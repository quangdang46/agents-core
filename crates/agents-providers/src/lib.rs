//! `agents-providers` — provider adapters for `agents-core`.
//!
//! Every adapter implements the `AgentClient` / `AgentSession` traits in
//! `agents-core` (port of `packages/server/src/server/agent/agent-sdk-types.ts`).
//! Providers handle their own login; configured provider env (API keys
//! included) is passed to the provider child (SECURITY.md).
//!
//! Included adapters:
//! * [`mock`] — in-process fake (tests, demos, `agents run --provider mock`)
//! * [`cli`] — launch specs (binary/modes/models) for Claude Code,
//!   Codex, OpenCode, Pi, GitHub Copilot, Antigravity, and Muse
//!   Code, plus the one-shot fallback client; the registered
//!   drivers for the first four are the dedicated modules below,
//!   Copilot/Antigravity run over [`acp`], and only Muse Code
//!   runs on the `cli` client (catalog-only)
//! * [`claude`] — Claude Code interactive stream-json driver
//! * [`acp`] — generic ACP agents over stdio JSON-RPC (Cursor, Kimi,
//!   Kiro, Trae, Copilot, Antigravity, and OpenCode as
//!   `opencode-acp`; only `opencode-acp` is proven live, the rest
//!   are registered unproven from vendor docs)
//! * [`codex`] — Codex AppServer over stdio JSON-RPC (interactive Codex)
//! * [`pi`] — Pi over its own JSONL RPC (`pi --mode rpc`)
//! * [`msp`] — Muse Code over the Muse Session Protocol
//!   (`muse serve`); library-only, not in the built-in registry
//!   pending authenticated live proof
//! * [`opencode`] — OpenCode over `opencode serve` HTTP + SSE
//! * [`registry`] — built-in registry plus custom-provider
//!   overrides (`registry_with_overrides`)
//! * [`jsonrpc`] — shared newline-delimited JSON-RPC 2.0 transport
//! * [`process`] — shared spawn / binary-resolution helpers

pub mod acp;
pub mod claude;
pub mod cli;
pub mod codex;
pub(crate) mod common;
pub mod jsonrpc;
pub mod mock;
pub mod msp;
pub mod opencode;
pub mod pi;
pub mod process;
pub mod registry;
pub mod transport_channel;

pub use acp::{AcpClient, AcpSession, AcpSpec, AcpTransport};
pub use claude::{ClaudeClient, ClaudeLineMapper, ClaudeSession, ClaudeStreamEvent};
pub use cli::{CliProviderClient, CliSession, ProviderSpec};
pub use codex::CodexClient;
pub use jsonrpc::{JsonRpcIncoming, JsonRpcTransport};
pub use mock::{MockClient, MockRecorder, MockRunGate, MockSession};
pub use msp::MspClient;
pub use opencode::OpenCodeClient;
pub use pi::PiClient;
pub use registry::{
    builtin_registry, load_claude_settings_models, missing_env_pass_through,
    parse_claude_settings_models, registry_with_overrides,
    registry_with_overrides_and_claude_settings, selected_provider_override_ids,
    MissingEnvPassThrough, MAX_MISSING_ENV_PASS_THROUGH,
};

/// Binary name for a built-in provider id, resolved from the
/// specs that register it: ACP specs win over CLI one-shot
/// specs for the same id (copilot/antigravity run over ACP, so
/// `antigravity` resolves to `agy`, not the CLI spec's
/// `antigravity`). `None` for ids with no spec (`mock`, custom
/// ids, unknown ids). This is the one source `provider doctor`
/// resolves built-in binaries from; a config override command
/// still wins over it at the call site. `muse` returns `None`
/// despite its CLI spec naming a binary: it is catalog-only,
/// doctor never probes it, and its doctor row's `binary` stays
/// `null` as before.
pub fn builtin_binary(id: &str) -> Option<String> {
    if id == "muse" {
        return None;
    }
    if let Some(spec) = acp::builtin_acp_specs().into_iter().find(|s| s.id == id) {
        return Some(spec.binary.into_owned());
    }
    cli::builtin_specs()
        .into_iter()
        .find(|s| s.id == id)
        .map(|s| s.binary.into_owned())
}

/// Capacity of every provider transport's incoming channel
/// (JSON-RPC notifications/requests, Pi events, Claude lines,
/// OpenCode SSE events). The reader task
/// awaits channel space instead of accumulating without bound
/// while no turn is draining (idle flood): backpressure reaches
/// the child's stdout pipe, responses are dispatched by the
/// reader into their oneshot waiters and are never queued behind
/// the channel, and the next turn drains the backlog and
/// completes. Control-plane requests made while idle drain and
/// discard queued incoming first (see `jsonrpc::drain_while`),
/// so a full idle queue cannot strand their response behind the
/// flood.
pub(crate) const TRANSPORT_INCOMING_CAPACITY: usize = 1024;

/// Cap on in-flight requests awaiting a response on one
/// provider transport (JSON-RPC, Pi). A wedged child plus
/// callers spawning requests without bound otherwise pins one
/// pending waiter per call forever; past the cap a request is
/// refused before anything is sent. Matches the plugin
/// runtime's pending cap.
pub(crate) const MAX_PENDING_REQUESTS: usize = 256;

/// Deadline for provider setup/control RPCs (initialize,
/// session/thread start/resume/load, MSP setup commands,
/// steer acceptance): a child that never answers must fail
/// session creation bounded instead of hanging it forever.
/// Callers kill the child on expiry/error where they own a
/// not-yet-handed-out transport.
pub(crate) const SETUP_RPC_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Cap on detached (spawned) respond/notify/send frames queued
/// behind one transport's stdin lock. Each detached frame pins
/// a task + its payload; a child flooding server requests (or a
/// caller flooding notifications) while a large write holds the
/// lock otherwise grows tasks without bound. Policy on excess
/// is explicit and fail-closed: the frame is dropped AND the
/// child group is killed — a dropped respond would otherwise
/// leave the child waiting forever on a permission answer, so
/// the transport dies visibly instead of hanging silently.
/// Sized at 2x `agents_core::MAX_PENDING_PERMISSIONS` (64):
/// turn-end answers the whole pending cap cancelled at once,
/// and that legitimate burst must never trip the excess kill.
pub(crate) const MAX_DETACHED_SENDS: usize = 128;

/// Queued-byte budget for the same incoming channels, charged on
/// the raw line / serialized event size. 64 MiB is the scale the
/// daemon outbound budget and the turn-event budget already use;
/// the count cap alone allowed 1024 near-100 MiB lines to pin
/// ~100 GiB. A single item over the budget passes alone (see
/// `transport_channel`), so a valid max-size line never deadlocks
/// a transport.
pub(crate) const TRANSPORT_INCOMING_BYTES_BUDGET: usize = 64 * 1024 * 1024;

/// Mint a turn id for a provider session.
///
/// Turn ids (and the assistant `message_id`s derived as
/// `{turn_id}-msg`) are persisted in the timeline and used as fold
/// keys, so they must be globally unique — not just unique within
/// one session instance. A bare per-session counter resets whenever
/// a session is resumed in a new process (each CLI invocation), so
/// the resumed turn reused e.g. `pi-turn-1` / `pi-turn-1-msg` and
/// the timeline fold concatenated the new reply onto the stored
/// one (dogfood 2026-12-13). The counter stays for readability /
/// ordering hints; the uuid suffix carries uniqueness. Ids are
/// opaque: nothing parses them, steer matching compares the exact
/// string handed out for the active turn.
pub(crate) fn unique_turn_id(prefix: &str, turn_no: u64) -> String {
    format!("{prefix}-turn-{turn_no}-{}", uuid::Uuid::new_v4().simple())
}

/// Test helper: write an executable mock script without ETXTBSY races.
/// Parallel test threads fork while a script fd is open for writing; the
/// child inherits the fd and exec of that path fails with "Text file
/// busy". Writing a temp file, closing it, then renaming means the exec
/// path is never open for write.
#[cfg(test)]
pub(crate) fn write_mock_script(
    dir: &std::path::Path,
    name: &str,
    content: &str,
) -> std::path::PathBuf {
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;
    let tmp = dir.join(format!("{name}.tmp"));
    {
        let mut file = std::fs::File::create(&tmp).unwrap();
        file.write_all(content.as_bytes()).unwrap();
    }
    std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o755)).unwrap();
    let script = dir.join(name);
    std::fs::rename(&tmp, &script).unwrap();
    script
}

/// Test helper: poll `cond` until it holds (30s deadline).
/// Condition waits on observable state (turn active, mock
/// marker/log, drained queue) replace fixed sleeps before
/// interrupt/steer/abort, which under load could fire
/// before the turn reached the state being asserted about
/// (vacuous pass or hang) and otherwise just wasted time.
#[cfg(test)]
pub(crate) async fn wait_until(mut cond: impl FnMut() -> bool, what: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        if cond() {
            return;
        }
        assert!(std::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

#[cfg(test)]
mod builtin_binary_tests {
    #[test]
    fn every_registered_builtin_except_mock_and_muse_has_a_binary() {
        // Doctor probes a binary for every registered built-in
        // except mock (in-process) and muse (catalog-only):
        // a new built-in registered without a spec binary
        // would report unknown-binary forever.
        for id in super::builtin_registry().listing_ids() {
            if id == "mock" || id == "muse" {
                continue;
            }
            let binary = super::builtin_binary(&id);
            assert!(
                binary.as_deref().is_some_and(|b| !b.is_empty()),
                "registered built-in {id} has no builtin_binary"
            );
        }
    }

    #[test]
    fn acp_spec_wins_over_cli_spec() {
        assert_eq!(super::builtin_binary("antigravity").as_deref(), Some("agy"));
        assert_eq!(super::builtin_binary("copilot").as_deref(), Some("copilot"));
        assert_eq!(
            super::builtin_binary("opencode-acp").as_deref(),
            Some("opencode")
        );
        assert_eq!(
            super::builtin_binary("cursor").as_deref(),
            Some("cursor-agent")
        );
        assert_eq!(super::builtin_binary("claude").as_deref(), Some("claude"));
        assert_eq!(super::builtin_binary("mock"), None);
        assert_eq!(super::builtin_binary("muse"), None);
        assert_eq!(super::builtin_binary("no-such-provider"), None);
    }
}

#[cfg(test)]
mod turn_id_tests {
    #[test]
    fn turn_ids_unique_across_restart_counter_reset() {
        // Same provider + same counter (session resumed in a new
        // process) must still mint distinct timeline fold keys.
        let a = super::unique_turn_id("pi", 1);
        let b = super::unique_turn_id("pi", 1);
        assert_ne!(a, b);
        assert!(a.starts_with("pi-turn-1-"));
    }
}
