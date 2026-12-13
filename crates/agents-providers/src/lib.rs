//! `agents-providers` — provider adapters for `agents-core`.
//!
//! Every adapter implements the `AgentClient` / `AgentSession` traits in
//! `agents-core` (port of `packages/server/src/server/agent/agent-sdk-types.ts`).
//! Providers handle their own authentication; the core never manages API keys.
//!
//! Included adapters:
//! * [`mock`] — in-process fake (tests, demos, `agents run --provider mock`)
//! * [`cli`] — CLI-based providers: Claude Code, Codex, OpenCode, Pi,
//!   GitHub Copilot, Antigravity, Muse Code
//! * [`claude`] — Claude Code stream-json parser + resume (used by [`cli`])
//! * [`acp`] — generic ACP agents over stdio JSON-RPC (Cursor, Kimi, Kiro, Trae,
//!   Copilot, Antigravity)
//! * [`codex`] — Codex AppServer over stdio JSON-RPC (interactive Codex)
//! * [`pi`] — Pi over its own JSONL RPC (`pi --mode rpc`)
//! * [`msp`] — Muse Code over the Muse Session Protocol (`muse serve`)
//! * [`opencode`] — OpenCode over `opencode serve` HTTP + SSE
//! * [`jsonrpc`] — shared newline-delimited JSON-RPC 2.0 transport
//! * [`process`] — shared spawn / binary-resolution helpers

pub mod acp;
pub mod claude;
pub mod cli;
pub mod codex;
pub mod jsonrpc;
pub mod mock;
pub mod msp;
pub mod opencode;
pub mod pi;
pub mod process;
pub mod registry;

pub use acp::{AcpClient, AcpSession, AcpSpec, AcpTransport};
pub use claude::{ClaudeLineMapper, ClaudeStreamEvent};
pub use cli::{CliProviderClient, CliSession, ProviderSpec};
pub use codex::CodexClient;
pub use jsonrpc::{JsonRpcIncoming, JsonRpcTransport};
pub use mock::{MockClient, MockRecorder, MockSession};
pub use msp::MspClient;
pub use opencode::OpenCodeClient;
pub use pi::PiClient;
pub use registry::{builtin_registry, registry_with_overrides};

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
