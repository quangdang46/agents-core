//! `agents` — thin headless CLI for `agents-core`.
//!
//! Docker-style commands over the in-process core (mirrors the TS CLI in
//! `packages/cli`: `paseo run/ls/logs/wait`). State lives in the core home
//! (`--home`, `$AGENTS_CORE_HOME`, or `~/.agents-core`): agent records are
//! JSON files, timelines are SQLite (`agents-core.db`), so `ls`/`logs` work
//! across processes. No command starts the core primary — a daemon may
//! own the home — so reads load read-only and mutations load secondary
//! (see `StartMode`); startup never repairs, resumes, or dispatches
//! against the running daemon.
//! `run --detach` spawns a worker process; `stop` signals that worker by
//! its pid file. `agents daemon start` runs the WebSocket daemon
//! (`agents-daemon`) against the same home.

use agents_core::{
    AgentSessionConfig, AgentsCore, CoreConfig, CoreEvent, ScheduleCadence, ScheduleTarget,
    ScheduleUpdate, StartMode, TimelineKind, WorkspaceKind,
};
use agents_providers::registry_with_overrides;

mod daemon_client;
use clap::{CommandFactory, Parser, Subcommand};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[derive(Parser)]
#[command(
    name = "agents",
    version,
    about = "Headless agent orchestration core CLI",
    arg_required_else_help = true,
    after_help = "Examples:\n  agents run --provider mock \"summarize this repo\"\n  agents ls\n  agents status\n  agents daemon start\n  agents completion bash"
)]
struct Cli {
    /// Core home directory (state: agents/, projects/, schedules/,
    /// config.json, agents-core.db SQLite timeline/queue;
    /// timeline/ is the legacy JSONL fallback only).
    /// Default: $AGENTS_CORE_HOME, else legacy $PASEO_HOME, else
    /// ~/.agents-core (resolved in core so CLI/daemon/MCP agree;
    /// clap `env` here would shadow the legacy alias with a
    /// blank primary).
    #[arg(long, global = true)]
    home: Option<PathBuf>,

    /// Print machine-readable JSON instead of human text.
    #[arg(long, global = true)]
    json: bool,

    /// Running daemon WebSocket URL for daemon-backed commands
    /// (agent logs, plugin logs/restart/reload/stop/tunnel,
    /// queue, daemon config, and live-agent/workspace mutations
    /// routed to a daemon holding the home). Loopback only: the local
    /// credential is owner-equivalent.
    #[arg(long, global = true, env = "AGENTS_DAEMON_URL")]
    daemon_url: Option<String>,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// Create an agent and run a prompt in the foreground.
    Run {
        /// Prompt to send.
        prompt: String,
        /// Provider id for the new agent (default mock;
        /// `provider ls` lists the registered ids).
        #[arg(long, default_value = "mock")]
        provider: String,
        /// Working directory for the new agent (default `.`,
        /// the current directory).
        #[arg(long, default_value = ".")]
        cwd: String,
        /// Model id for the new agent; omit for the provider
        /// default (a blank value is a usage error).
        #[arg(long)]
        model: Option<String>,
        /// Mode id for the new agent; omit for the provider
        /// default.
        #[arg(long)]
        mode: Option<String>,
        /// Thinking option id for the new agent.
        #[arg(long)]
        thinking: Option<String>,
        /// Provider options as a JSON object (docs/custom-providers.md).
        #[arg(long)]
        provider_options: Option<String>,
        /// Legacy feature values as a JSON object, folded under
        /// --provider-options (explicit options win).
        #[arg(long)]
        feature_values: Option<String>,
        /// Title for the new agent.
        #[arg(long)]
        title: Option<String>,
        /// Workspace id for the new agent.
        #[arg(long)]
        workspace_id: Option<String>,
        /// Background agent: hidden from default `ls` (see
        /// `ls --background`); not the same as --detach.
        #[arg(long)]
        background: bool,
        /// Archive the agent after its first terminal turn
        /// (daemon `autoArchive` parity).
        #[arg(long)]
        auto_archive: bool,
        /// Notify the parent agent when the turn finishes
        /// (daemon `notifyOnFinish: true`; the default).
        /// Persists on the agent, including with --agent-id.
        #[arg(long, conflicts_with = "no_notify_on_finish")]
        notify_on_finish: bool,
        /// Suppress the parent finish notification (daemon
        /// `notifyOnFinish: false`). Persists on the agent
        /// until --notify-on-finish re-enables it.
        #[arg(long)]
        no_notify_on_finish: bool,
        /// System prompt for the new agent (Claude/OpenCode drivers only; other providers reject it).
        #[arg(long)]
        system_prompt: Option<String>,
        /// MCP server configs as a JSON object for the new agent.
        #[arg(long)]
        mcp_servers: Option<String>,
        /// Run in the background (detached worker process).
        #[arg(long)]
        detach: bool,
        /// Run an existing agent instead of creating one.
        #[arg(long, conflicts_with_all = ["provider", "cwd", "model", "mode", "thinking", "provider_options", "feature_values", "title", "workspace_id", "background", "auto_archive", "system_prompt", "mcp_servers"])]
        agent_id: Option<String>,
        /// Internal: worker mode for --detach.
        #[arg(long, hide = true)]
        worker: Option<String>,
    },
    /// Create an agent without running it.
    Create {
        /// Provider id for the new agent (default mock;
        /// `provider ls` lists the registered ids).
        #[arg(long, default_value = "mock")]
        provider: String,
        /// Working directory for the new agent (default `.`,
        /// the current directory).
        #[arg(long, default_value = ".")]
        cwd: String,
        /// Model id for the new agent; omit for the provider
        /// default (a blank value is a usage error).
        #[arg(long)]
        model: Option<String>,
        /// Mode id for the new agent; omit for the provider
        /// default.
        #[arg(long)]
        mode: Option<String>,
        /// Thinking option id for the new agent.
        #[arg(long)]
        thinking: Option<String>,
        /// Title for the new agent.
        #[arg(long)]
        title: Option<String>,
        /// Provider options as a JSON object (docs/custom-providers.md).
        #[arg(long)]
        provider_options: Option<String>,
        /// Legacy feature values as a JSON object, folded under
        /// --provider-options (explicit options win).
        #[arg(long)]
        feature_values: Option<String>,
        /// Workspace id for the new agent.
        #[arg(long)]
        workspace_id: Option<String>,
        /// Background agent: hidden from default `ls` (see
        /// `ls --background`).
        #[arg(long)]
        background: bool,
        /// Archive the agent after its first terminal turn
        /// (daemon `autoArchive` parity).
        #[arg(long)]
        auto_archive: bool,
        /// Notify the parent agent when the turn finishes
        /// (daemon `notifyOnFinish: true`; the default).
        #[arg(long, conflicts_with = "no_notify_on_finish")]
        notify_on_finish: bool,
        /// Suppress the parent finish notification (daemon
        /// `notifyOnFinish: false`). Persists on the agent
        /// until a later --notify-on-finish re-enables it.
        #[arg(long)]
        no_notify_on_finish: bool,
        /// Creation idempotency key (1..=256 bytes): a retry
        /// with the same key and arguments returns the same
        /// agent instead of creating a second one.
        #[arg(long)]
        idempotency_key: Option<String>,
        /// System prompt for the new agent (Claude/OpenCode drivers only; other providers reject it).
        #[arg(long)]
        system_prompt: Option<String>,
        /// MCP server configs as a JSON object for the new agent.
        #[arg(long)]
        mcp_servers: Option<String>,
    },
    /// List agents.
    #[command(visible_alias = "list")]
    Ls {
        /// Include archived agents.
        #[arg(short, long)]
        all: bool,
        /// Include background agents (hidden by default).
        #[arg(long)]
        background: bool,
    },
    /// Show an agent's most recent timeline rows, oldest first.
    /// Routed through the daemon (`agent.logs`) when it holds
    /// the home, otherwise read in-process; `--json` prints
    /// the full `agent.logs` wire payload either way.
    Logs {
        /// Agent id (from `agents ls`).
        agent_id: String,
        /// Most-recent rows to show, oldest first (default 200,
        /// the daemon's fetch page; 1..=1000, the same bound
        /// `agent.logs` enforces — larger is a usage error,
        /// never a silently clamped page).
        #[arg(long, default_value_t = 200, value_parser = clap::value_parser!(u64).range(1..=1000))]
        limit: u64,
        /// Page forward: rows after this seq (daemon
        /// `agent.logs` direction=after parity). Must be at
        /// least 1: `--after-seq 0` is a usage error (exit 2),
        /// never the tail page -- omit the flag for the most
        /// recent rows.
        #[arg(long, conflicts_with_all = ["before_seq", "cursor"], value_parser = clap::value_parser!(u64).range(1..))]
        after_seq: Option<u64>,
        /// Page backward: the `--limit` rows before this seq
        /// (daemon `agent.logs` direction=before parity).
        #[arg(long, conflicts_with = "cursor")]
        before_seq: Option<u64>,
        /// Fetch direction (daemon `agent.logs` / MCP
        /// `agent_logs` parity): tail (most recent; takes no
        /// cursor), after, or before (both page from
        /// `--cursor` or the matching seq flag). Omit to infer:
        /// `--after-seq`/`--cursor` page after, `--before-seq`
        /// pages before, otherwise tail.
        #[arg(long, value_parser = ["tail", "after", "before"])]
        direction: Option<String>,
        /// Page cursor as a JSON object from a previous
        /// `logs --json` page:
        /// `{"seq":42,"epoch":"…","retirementCount":1}`
        /// (`seq` required, integer >= 0; `epoch` and
        /// `retirementCount` optional). Pages after it unless
        /// `--direction before` is given. A stale epoch or
        /// retirement count answers a reset tail page
        /// (`reset`/`staleCursor` in `--json`), never the
        /// pre-rewind rows.
        #[arg(long, conflicts_with_all = ["epoch", "retirement_count"])]
        cursor: Option<String>,
        /// Cursor epoch (from a previous page's `epoch`) for
        /// `--after-seq`/`--before-seq`: names the timeline
        /// generation the seq belongs to, so a rewind since
        /// then reads as `staleCursor` instead of silently
        /// paging the new history. 1..=256 bytes.
        #[arg(long)]
        epoch: Option<String>,
        /// Cursor retirement count (from a previous page's
        /// `retirementCount`) for
        /// `--after-seq`/`--before-seq`.
        #[arg(long)]
        retirement_count: Option<u64>,
        /// Extend the page to whole-turn boundaries (daemon
        /// `agent.logs` `wholeTurns` parity), so a page never
        /// splits a turn; may return more than `--limit` rows.
        #[arg(long)]
        whole_turns: bool,
        /// Read the projected timeline of this provider
        /// subagent instead of the root timeline (daemon
        /// `agent.logs` `subagentId` parity). 1..=256 bytes.
        #[arg(long)]
        subagent_id: Option<String>,
    },
    /// Stop an agent's running turn: routed to the daemon first
    /// when it holds the home, otherwise the detached worker's
    /// pid file, then an in-process interrupt.
    Stop {
        /// Agent id to stop.
        agent_id: String,
    },
    /// Archive an agent (soft delete; cascades to managed children).
    Archive {
        /// Agent id to archive.
        agent_id: String,
    },
    /// Switch an agent to another provider with a prompt (the
    /// switch prompt runs on the target; see
    /// docs/agent-lifecycle.md). The prompt is required.
    Switch {
        /// Agent id to switch.
        agent_id: String,
        /// Target provider id.
        provider: String,
        /// Non-empty prompt to run on the target provider.
        #[arg(long)]
        prompt: String,
        /// Model id for the target provider; omit to leave unset.
        #[arg(long)]
        model: Option<String>,
        /// Mode id for the target provider; omit to leave unset.
        #[arg(long)]
        mode: Option<String>,
        /// Thinking option id for the target provider; omit to
        /// leave unset.
        #[arg(long)]
        thinking: Option<String>,
        /// queue appends behind queued items; direct (default)
        /// inserts behind current-provider items; interrupt admits
        /// direct then promotes. Steer cannot switch provider.
        #[arg(long, default_value = "direct", value_parser = ["queue", "direct", "interrupt"])]
        behavior: String,
    },
    /// Queue-track commands against the running daemon (the
    /// daemon owns the live queue; a secondary in-process core
    /// would read its own empty one). Needs `agents daemon start`.
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents queue list <agent-id>\n  agents queue promote <agent-id> <message-id>"
    )]
    Queue(QueueCommands),
    /// Respond to a pending permission request in the running
    /// daemon (live sessions belong to the daemon; needs
    /// `agents daemon start`).
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents permission respond <agent-id> <request-id> --behavior allow"
    )]
    Permission(PermissionCommands),
    /// Rewind an agent's conversation to before a user message
    /// (its timeline message id; see `agents logs`). Providers
    /// without a wired rewind refuse.
    Rewind {
        /// Agent id to rewind.
        agent_id: String,
        /// Timeline message id to rewind to before (from
        /// `agents logs`).
        message_id: String,
    },
    /// Fork an agent at its current context (native provider
    /// fork only; unsupported providers refuse).
    Fork {
        /// Agent id to fork.
        agent_id: String,
        /// Title for the forked agent.
        #[arg(long)]
        title: Option<String>,
    },
    /// Delete an agent entirely.
    #[command(visible_alias = "remove")]
    Delete {
        /// Agent id to delete.
        agent_id: String,
    },
    /// Inspect one agent in detail.
    Inspect {
        /// Agent id to inspect.
        agent_id: String,
    },
    /// Set an agent's mode (daemon `agent.mode.set`): routed
    /// through the running daemon when it holds the home, so a
    /// live session applies it now; otherwise persisted for
    /// the next resume. A mode outside the provider catalog
    /// is refused, never persisted as fiction.
    Mode {
        /// Agent id whose mode to set.
        agent_id: String,
        /// Mode id from the provider catalog (`provider
        /// catalog <id>` lists them; blank is a usage error).
        mode_id: String,
    },
    /// Set or clear an agent's model override (daemon
    /// `agent.model.set`): routed through the running daemon
    /// when it holds the home, so a live session applies it
    /// now; otherwise persisted for the next resume.
    /// `--clear` removes the override (provider default);
    /// omitting both is a usage error, never a silent clear.
    Model {
        /// Agent id whose model to set.
        agent_id: String,
        /// Model id to set (blank is a usage error; conflicts
        /// with --clear).
        #[arg(conflicts_with = "clear")]
        model_id: Option<String>,
        /// Clear the model override back to the provider
        /// default.
        #[arg(long)]
        clear: bool,
    },
    /// Replace an agent's plugin-owned metadata object
    /// wholesale (daemon `agent.metadata.update`): routed
    /// through the running daemon when it holds the home.
    /// The core never reads a key; `{}` clears it.
    Metadata {
        /// Agent id whose metadata to replace.
        agent_id: String,
        /// JSON metadata object (at most 64 KiB serialized,
        /// the daemon bound).
        metadata: String,
    },
    /// Detach a subagent from its parent (daemon
    /// `agent.detach`): removes the parent/open-tab labels,
    /// the agent keeps its cwd/workspace and behaves like a
    /// root agent. Not `run --detach` (background process).
    /// Routed through the running daemon when it holds the
    /// home.
    Detach {
        /// Agent id to detach from its parent.
        agent_id: String,
    },
    /// Attention commands for an agent.
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents attention acknowledge <agent-id>"
    )]
    Attention(AttentionCommands),
    /// Wait until an agent settles (idle/error/closed) or the timeout elapses.
    Wait {
        /// Agent id to wait for.
        agent_id: String,
        /// Seconds to wait (default 60, max 31622400 = 366 days;
        /// 0 checks once). Larger values are a usage error
        /// (exit 2), never an overflowing deadline.
        #[arg(long, default_value_t = 60, value_parser = clap::value_parser!(u64).range(0..=31_622_400))]
        timeout_secs: u64,
    },
    /// Show core status: home, counts, providers, and whether
    /// a daemon holds this home (with its listen address when
    /// the discovery record verifies).
    Status,
    /// Print a shell completion script for `agents` to stdout
    /// (bash, elvish, fish, powershell, or zsh). Static: reads
    /// no home and contacts no daemon; `--json` does not apply.
    Completion {
        /// Shell to generate completions for.
        #[arg(value_enum)]
        shell: clap_complete::Shell,
    },
    /// Daemon commands (WebSocket daemon; see crates/agents-daemon).
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents daemon start\n  agents daemon stop\n  agents daemon pair --permissions viewer"
    )]
    Daemon(DaemonCommands),
    /// Provider commands.
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents provider ls\n  agents provider doctor"
    )]
    Provider(ProviderCommands),
    /// Workspace commands.
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents workspace ls\n  agents workspace create .\n  agents workspace pin <workspace-id>"
    )]
    Workspace(WorkspaceCommands),
    /// Schedule commands.
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents schedule ls\n  agents schedule create --prompt \"check CI\" --every-ms 3600000 --provider mock --cwd ."
    )]
    Schedule(ScheduleCommands),
    /// Plugin commands (any-language process plugins, docs/plugins.md).
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents plugin ls\n  agents plugin validate ./my-plugin"
    )]
    Plugin(PluginCommands),
    /// Connected-host registry commands (docs/connected-hosts.md).
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents host ls\n  agents host probe <registration-id>"
    )]
    Host(HostCommands),
    /// Skills selection commands (same controller as the daemon
    /// `agent.skills.*` RPCs; source `$AGENTS_SKILLS_SOURCE` or
    /// `<home>/skills-source`). Runs in this process; the
    /// `skills.lock` flock serializes it against a daemon
    /// reconcile on the same home.
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents skills status\n  agents skills reconcile"
    )]
    Skills(SkillsCommands),
    /// Forge commands (parity with daemon `forge.*` RPCs; the
    /// same repo/host/number trust gate runs before any forge
    /// CLI is spawned).
    #[command(
        after_help = "Examples:\n  agents forge github pr view --repo owner/repo --number 1\n  agents forge github issue create --repo owner/repo --title \"bug\""
    )]
    Forge {
        /// github | gitlab | gitea
        #[arg(value_parser = ["github", "gitlab", "gitea"])]
        forge: Option<String>,
        #[command(subcommand)]
        command: Option<ForgeCommands>,
    },
}

#[derive(Subcommand)]
enum AttentionCommands {
    /// Acknowledge an agent's attention flag (daemon
    /// `agent.attention.acknowledge`): deliberate focus /
    /// interaction with the chat clears `requiresAttention`.
    /// Routed through the running daemon when it holds the
    /// home.
    Acknowledge {
        /// Agent id whose attention to acknowledge.
        agent_id: String,
    },
}

#[derive(Subcommand)]
enum QueueCommands {
    /// List an agent's queued messages (held state, dispatching
    /// rows included).
    #[command(visible_alias = "ls")]
    List {
        /// Agent id whose queue to list.
        agent_id: String,
        /// Cursor from a previous list; when current the daemon
        /// answers unchanged with no rows.
        #[arg(long)]
        since_cursor: Option<String>,
    },
    /// Withdraw one queued message (its messageId stays spent).
    Withdraw {
        /// Agent id owning the queued message.
        agent_id: String,
        /// Queued message id (from `queue list`).
        message_id: String,
    },
    /// Promote one queued message ("Send now").
    Promote {
        /// Agent id owning the queued message.
        agent_id: String,
        /// Queued message id (from `queue list`).
        message_id: String,
        /// steer enters the running turn; interrupt cuts it and
        /// dispatches in queue order. A provider-switch row always
        /// promotes through the switch path.
        #[arg(long, default_value = "steer", value_parser = ["steer", "interrupt"])]
        behavior: String,
    },
}

#[derive(Subcommand)]
enum ForgeCommands {
    /// Pull/merge request operations.
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents forge github pr view --repo owner/repo --number 1\n  agents forge github pr merge --repo owner/repo --number 1"
    )]
    Pr(ForgePrCommands),
    /// Issue operations.
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents forge github issue create --repo owner/repo --title \"bug\"\n  agents forge github issue close --repo owner/repo --number 1"
    )]
    Issue(ForgeIssueCommands),
}

#[derive(Subcommand)]
enum ForgePrCommands {
    /// View one pull/merge request.
    View {
        /// Repository: owner/name (GitLab: group[/subgroup]/project).
        #[arg(long)]
        repo: String,
        /// Pull/merge request or issue number (positive).
        #[arg(long)]
        number: u64,
        /// Explicit host: only `github.com` is pinned (GitHub);
        /// any other explicit host fails closed. Omit to use the
        /// operator-configured forge CLI default.
        #[arg(long)]
        host: Option<String>,
    },
    /// Checks/review facts for one pull/merge request.
    Facts {
        /// Repository: owner/name (GitLab: group[/subgroup]/project).
        #[arg(long)]
        repo: String,
        /// Pull/merge request or issue number (positive).
        #[arg(long)]
        number: u64,
        /// Explicit host: only `github.com` is pinned (GitHub);
        /// any other explicit host fails closed. Omit to use the
        /// operator-configured forge CLI default.
        #[arg(long)]
        host: Option<String>,
    },
    /// Merge one pull/merge request (trust-gated).
    Merge {
        /// Repository: owner/name (GitLab: group[/subgroup]/project).
        #[arg(long)]
        repo: String,
        /// Pull/merge request or issue number (positive).
        #[arg(long)]
        number: u64,
        /// Explicit host: only `github.com` is pinned (GitHub);
        /// any other explicit host fails closed. Omit to use the
        /// operator-configured forge CLI default.
        #[arg(long)]
        host: Option<String>,
        /// merge | squash | rebase (GitLab: merge|squash only —
        /// rebase is refused; squash maps to glab --squash)
        #[arg(long, default_value = "merge", value_parser = ["merge", "squash", "rebase"])]
        method: String,
        /// Delete the head/source branch after merging (all
        /// three forges).
        #[arg(long)]
        delete_branch: bool,
    },
    /// Check out a pull/merge request head into --cwd.
    Checkout {
        /// Repository: owner/name (GitLab: group[/subgroup]/project).
        #[arg(long)]
        repo: String,
        /// Pull/merge request or issue number (positive).
        #[arg(long)]
        number: u64,
        /// Explicit host: only `github.com` is pinned (GitHub);
        /// any other explicit host fails closed. Omit to use the
        /// operator-configured forge CLI default.
        #[arg(long)]
        host: Option<String>,
        /// Existing checkout directory to check the head out
        /// into; a missing/non-directory cwd is an error, never
        /// a fallback to this process's directory.
        #[arg(long)]
        cwd: String,
    },
    /// GitHub only: one batched poll wave over repo#number
    /// targets (1..=50 entries, duplicates included).
    Poll {
        /// Comma-separated owner/repo#number targets
        /// (1..=50 entries; empty entries are dropped, an
        /// all-empty list is refused).
        #[arg(long)]
        targets: String,
        /// Explicit host: only `github.com` is pinned (GitHub);
        /// any other explicit host fails closed. Omit to use the
        /// operator-configured forge CLI default.
        #[arg(long)]
        host: Option<String>,
    },
}

#[derive(Subcommand)]
enum ForgeIssueCommands {
    /// Create an issue.
    Create {
        /// Repository: owner/name (GitLab: group[/subgroup]/project).
        #[arg(long)]
        repo: String,
        /// Issue title.
        #[arg(long)]
        title: String,
        /// Issue body (default empty).
        #[arg(long, default_value = "")]
        body: String,
        /// Explicit host: only `github.com` is pinned (GitHub);
        /// any other explicit host fails closed. Omit to use the
        /// operator-configured forge CLI default.
        #[arg(long)]
        host: Option<String>,
    },
    /// GitHub only (daemon parity).
    Close {
        /// Repository: owner/name (GitLab: group[/subgroup]/project).
        #[arg(long)]
        repo: String,
        /// Pull/merge request or issue number (positive).
        #[arg(long)]
        number: u64,
        /// Closing comment.
        #[arg(long)]
        comment: Option<String>,
        /// Explicit host: only `github.com` is pinned (GitHub);
        /// any other explicit host fails closed. Omit to use the
        /// operator-configured forge CLI default.
        #[arg(long)]
        host: Option<String>,
    },
}

#[derive(Subcommand)]
enum SkillsCommands {
    /// Show skills status (available/installed/selection/plan).
    Status,
    /// Save a selection and converge. Removals need --confirm;
    /// without it the plan prints and nothing changes.
    #[command(group(clap::ArgGroup::new("selection").args(["all", "custom"]).required(true)))]
    Select {
        /// Select every available skill.
        #[arg(long, conflicts_with = "custom")]
        all: bool,
        /// Comma-separated skill names.
        #[arg(long)]
        custom: Option<String>,
        /// Apply removals in the plan; without it a plan that
        /// removes skills prints and changes nothing (exit 1).
        #[arg(long)]
        confirm: bool,
    },
    /// Converge to the stored selection.
    Reconcile {
        /// Apply removals in the plan; without it a plan that
        /// removes skills prints and changes nothing (exit 1).
        #[arg(long)]
        confirm: bool,
    },
    /// Remove every managed skill (selection is retained).
    Uninstall,
    /// Import a legacy top-level `skills.selection` config entry.
    ImportLegacy,
}

#[derive(Subcommand)]
enum PermissionCommands {
    /// Allow or deny one pending permission request (ids from
    /// `agents logs --json` permission_request rows / inspect).
    Respond {
        /// Agent id owning the pending permission request.
        agent_id: String,
        /// Permission request id (RPC `permissionRequestId`).
        permission_request_id: String,
        /// allow or deny the request.
        #[arg(long, value_parser = ["allow", "deny"])]
        behavior: String,
        /// Selected permission action id (ACP only: an option
        /// the request offered, matching --behavior; refused
        /// by Codex/OpenCode, leaving the request pending).
        #[arg(long)]
        selected_action_id: Option<String>,
        /// Deny message shown to the agent where the driver
        /// can deliver it (OpenCode, legacy Codex approvals);
        /// refused where it cannot (ACP, current Codex
        /// approvals), leaving the request pending.
        #[arg(long)]
        message: Option<String>,
    },
}

#[derive(Subcommand)]
enum HostCommands {
    /// List registered hosts (credentials never shown).
    #[command(visible_alias = "list")]
    Ls,
    /// Register a host (direct WebSocket, or SSH transport;
    /// routed through the daemon when it holds the home, so a
    /// retarget invalidates its cached link; otherwise direct
    /// registry update).
    Add {
        /// Stable registration key for this producer (re-adding the
        /// same key unchanged returns the saved entry).
        source_key: String,
        /// Destination URL: ws:// or wss:// for direct,
        /// ssh://user@host[:port][?daemonPort=N] for ssh.
        url: String,
        /// Transport kind: direct (default) or ssh (the remote
        /// path for hosts without a public wss endpoint).
        #[arg(long, default_value = "direct", value_parser = ["direct", "ssh"])]
        kind: String,
        /// Display label shown in host lists.
        #[arg(long)]
        label: Option<String>,
        /// Name of an environment variable holding the destination
        /// credential (never pass the credential itself).
        #[arg(long)]
        credential_env: Option<String>,
        /// How the credential authenticates at the destination:
        /// credential (paired token), password, or
        /// localCredential. Defaults to credential when a
        /// credential is given; inert without --credential-env
        /// (stored, but there is no credential to authenticate
        /// with).
        #[arg(long, value_parser = ["credential", "password", "localCredential"])]
        auth_kind: Option<String>,
        /// Replace the saved registration for this source key when
        /// the input changed (without it, changed input is an
        /// error). Use `host update` for label/enabled changes.
        #[arg(long)]
        update: bool,
    },
    /// Update a registered host's label/enabled state (routed
    /// through the daemon when it holds the home, so its cached
    /// link invalidates; otherwise direct registry update).
    Update {
        /// Registration id from `host ls` (not the serverId).
        registration_id: String,
        /// New display label.
        #[arg(long, conflicts_with = "clear_label")]
        label: Option<String>,
        /// Clear the display label.
        #[arg(long)]
        clear_label: bool,
        /// Enable the host.
        #[arg(long, conflicts_with = "disable")]
        enable: bool,
        /// Disable the host (routed calls refuse).
        #[arg(long)]
        disable: bool,
        /// Replace the pinned server identity on next probe.
        #[arg(long)]
        replace_identity: bool,
    },
    /// Probe a registered host: connect, pin its server
    /// identity, and report link grants + multiplexing.
    Probe {
        /// Registration id from `host ls` (not the serverId).
        registration_id: String,
    },
    /// Remove a registration by id (routed through the daemon
    /// when it holds the home, so its cached link closes;
    /// otherwise direct registry update).
    #[command(visible_alias = "delete")]
    Remove {
        /// Registration id from `host ls` (not the serverId).
        registration_id: String,
    },
}

#[derive(Subcommand)]
enum PluginCommands {
    /// Validate a plugin directory's manifest without starting it
    /// or needing pluginsEnabled. Prints a config snippet.
    Validate {
        /// Plugin directory containing the manifest.
        directory: PathBuf,
    },
    /// Scaffold a new Python plugin (manifest + plugin.py + README).
    /// Refuses to overwrite existing scaffold files unless --force.
    Init {
        /// Directory to scaffold the plugin into.
        directory: PathBuf,
        /// Plugin id (default: directory name).
        #[arg(long)]
        id: Option<String>,
        /// Overwrite existing scaffold files.
        #[arg(long)]
        force: bool,
    },
    /// List configured plugins with tools/hooks. Routes through
    /// the daemon when it holds the home (lists its running
    /// plugins); otherwise starts them locally for the listing
    /// and stops them on exit.
    #[command(visible_alias = "list")]
    Ls,
    /// Call one plugin tool with JSON arguments.
    Call {
        /// Plugin id (from `plugin ls`).
        plugin_id: String,
        /// Tool name the plugin contributes.
        tool: String,
        /// JSON arguments object.
        #[arg(default_value = "{}")]
        arguments: String,
    },
    /// Plugin settings (persisted; a running daemon plugin sees
    /// them on its next host.settings.get).
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents plugin settings get <plugin-id>\n  agents plugin settings set <plugin-id> '{}'"
    )]
    Settings(PluginSettingsCommands),
    /// Contributed usage sources.
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents plugin usage check <plugin-id> <source-id>\n  agents plugin usage reports"
    )]
    Usage(PluginUsageCommands),
    /// Contributed provider surface.
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents plugin provider status <plugin-id> <provider-id>\n  agents plugin provider catalog <plugin-id> <provider-id>"
    )]
    Provider(PluginProviderCommands),
    /// Contributed worktree manager.
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents plugin worktree create <plugin-id> '<json request>'"
    )]
    Worktree(PluginWorktreeCommands),
    /// Logs from the running daemon's plugin (daemon-backed).
    Logs {
        /// Plugin id to show logs for.
        plugin_id: String,
    },
    /// Restart a plugin in the running daemon (daemon-backed).
    Restart {
        /// Plugin id to restart.
        plugin_id: String,
    },
    /// Reload one plugin in the running daemon: re-read its
    /// config entry + manifest and replace the registration
    /// (daemon-backed; logs preserved).
    Reload {
        /// Plugin id to reload.
        plugin_id: String,
    },
    /// Stop a plugin in the running daemon until restart (daemon-backed).
    Stop {
        /// Plugin id to stop.
        plugin_id: String,
    },
    /// Tunnel providers in the running daemon (daemon-backed).
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents plugin tunnel status <plugin-id> <provider-id>\n  agents plugin tunnel open <plugin-id> <provider-id> --id web --port 3000"
    )]
    Tunnel(PluginTunnelCommands),
}

#[derive(Subcommand)]
enum PluginTunnelCommands {
    /// Tunnel provider status in the running daemon.
    Status {
        /// Plugin id contributing the tunnel provider.
        plugin_id: String,
        /// Tunnel provider id within the plugin.
        provider_id: String,
    },
    /// Open a tunnel exposure in the running daemon.
    Open {
        /// Plugin id contributing the tunnel provider.
        plugin_id: String,
        /// Tunnel provider id within the plugin.
        provider_id: String,
        /// Exposure id to open.
        #[arg(long)]
        id: String,
        /// Target host to expose (default 127.0.0.1).
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        /// Target port (1..=65535; 0 is refused at parse time,
        /// not by the daemon).
        #[arg(long, value_parser = clap::value_parser!(u16).range(1..=65535))]
        port: u16,
        /// Optional human label for the exposure (target.label).
        #[arg(long)]
        label: Option<String>,
        /// Optional hostname slug for the exposure (target.slug).
        #[arg(long)]
        slug: Option<String>,
    },
    /// Close a tunnel exposure in the running daemon.
    Close {
        /// Plugin id contributing the tunnel provider.
        plugin_id: String,
        /// Tunnel provider id within the plugin.
        provider_id: String,
        /// Exposure id to close.
        exposure_id: String,
    },
}

#[derive(Subcommand)]
enum PluginSettingsCommands {
    /// Print persisted settings JSON.
    Get {
        /// Plugin id whose settings to print.
        plugin_id: String,
    },
    /// Replace persisted settings with a JSON object.
    Set {
        /// Plugin id whose settings to replace.
        plugin_id: String,
        /// JSON settings object.
        settings: String,
    },
}

#[derive(Subcommand)]
enum PluginUsageCommands {
    /// Check one contributed usage source.
    Check {
        /// Plugin id contributing the usage source.
        plugin_id: String,
        /// Usage source id within the plugin.
        source_id: String,
    },
    /// Settled usage reports across plugins (crashed/failed ones
    /// respawn for their last-known sources; stopped ones skip).
    Reports,
}

#[derive(Subcommand)]
enum PluginProviderCommands {
    /// Contributed provider status.
    Status {
        /// Plugin id contributing the provider.
        plugin_id: String,
        /// Contributed provider id within the plugin.
        provider_id: String,
    },
    /// Contributed provider model/mode catalog.
    Catalog {
        /// Plugin id contributing the provider.
        plugin_id: String,
        /// Contributed provider id within the plugin.
        provider_id: String,
    },
    /// Run one settled contributed-provider session.
    SessionRun {
        /// Plugin id contributing the provider.
        plugin_id: String,
        /// Contributed provider id within the plugin.
        provider_id: String,
        /// JSON request object with a non-empty prompt.
        request: String,
    },
}

#[derive(Subcommand)]
enum PluginWorktreeCommands {
    /// Create a worktree via the plugin manager.
    Create {
        /// Plugin id contributing the worktree manager.
        plugin_id: String,
        /// JSON request {cwd, action, worktreeSlug?, refName?}.
        request: String,
    },
    /// Remove a plugin-managed worktree.
    #[command(visible_alias = "delete")]
    Remove {
        /// Plugin id contributing the worktree manager.
        plugin_id: String,
        /// JSON request object for the removal.
        request: String,
    },
    /// Restore a plugin-managed worktree.
    Restore {
        /// Plugin id contributing the worktree manager.
        plugin_id: String,
        /// JSON request object for the restore.
        request: String,
    },
}

#[derive(Subcommand)]
enum DaemonCommands {
    /// Start the WebSocket daemon (execs the agents-daemon binary on Unix).
    Start {
        /// Interface to listen on. Default: `daemon.listen` from
        /// config.json, else 127.0.0.1 (resolved by agents-daemon).
        #[arg(long)]
        host: Option<String>,
        /// Port to listen on. Default: `daemon.listen` from
        /// config.json, else 6767 (resolved by agents-daemon).
        #[arg(long)]
        port: Option<u16>,
        /// Name of an environment variable holding the daemon password
        /// (passed through to agents-daemon; never the password itself).
        #[arg(long)]
        password_env: Option<String>,
        /// UNSAFE: disable admission auth. Loopback binds only.
        #[arg(long)]
        unsafe_disable_auth: bool,
    },
    /// Stop the daemon holding this home (Unix): SIGTERM, but
    /// only after its identity verifies (home flock held, pid
    /// records and discovery agree, discovery serverId matches
    /// this home, and on Linux the pid holds the home lock and
    /// runs `agents-daemon`). An unverified holder is refused,
    /// never signalled. No daemon is a reported no-op.
    Stop,
    /// Create a pairing invitation code (shown once; single-use,
    /// expiring). Operates on the auth store in the daemon home, so it
    /// works while the daemon runs.
    ///
    /// WARNING: with no --permissions this grants the full owner
    /// preset (every permission, including access.manage and
    /// daemon.manage) — the local operator is owner-equivalent, but
    /// whoever redeems the code gets that full grant too. Narrow it
    /// with --permissions viewer/operator/<list> unless full control
    /// is intended. (The RPC pairing.create default is viewer, not
    /// owner; see docs/permissions.md.)
    Pair {
        /// Comma-separated permissions, or a preset: owner, operator,
        /// viewer. Default: owner (all permissions) — see warning
        /// above. An empty value is rejected, not a default.
        #[arg(long)]
        permissions: Option<String>,
        /// Invitation lifetime in seconds (default 600, max 3600).
        #[arg(long, default_value_t = 600, value_parser = clap::value_parser!(i64).range(1..=3600))]
        ttl_secs: i64,
        /// Label for the principal created on redeem.
        #[arg(long)]
        label: Option<String>,
        /// Principal kind: device (default) or service. A service
        /// principal acts for external subjects and cannot manage
        /// its own access (docs/hub.md).
        #[arg(long, default_value = "device", value_parser = ["device", "service"])]
        kind: String,
        /// Opaque external subject id (e.g. a Hub user/role id).
        /// Stored and shown in principal views, never interpreted.
        #[arg(long)]
        external_subject: Option<String>,
    },
    /// Daemon config (`config.json`): read the redacted view
    /// or apply a sparse patch. Routed through the running
    /// daemon when it holds the home (its launch snapshot
    /// decides restart-required, and a providers patch
    /// reloads the live registry); otherwise applied to the
    /// file directly for the next start.
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents daemon config get\n  agents daemon config update '{\"daemon\":{\"listen\":\"127.0.0.1:6768\"}}'"
    )]
    Config(DaemonConfigCommands),
    /// Set/clear the persisted daemon password (never via argv).
    #[command(
        subcommand,
        arg_required_else_help = true,
        after_help = "Examples:\n  agents daemon password set --password-env AGENTS_DAEMON_PASSWORD\n  agents daemon password clear"
    )]
    Password(DaemonPasswordCommands),
    /// List paired principals and their credentials (no secrets).
    Principals,
    /// Revoke a principal (and its credentials) or a single credential.
    /// Live sessions on it are evicted by the running daemon.
    #[command(group(clap::ArgGroup::new("revoke_target").args(["principal_id", "credential_id"]).required(true)))]
    Revoke {
        /// Principal id to revoke, with all its credentials
        /// (from `daemon principals`; conflicts with
        /// --credential-id).
        #[arg(long, conflicts_with = "credential_id")]
        principal_id: Option<String>,
        /// Single credential id to revoke (from
        /// `daemon principals`).
        #[arg(long)]
        credential_id: Option<String>,
    },
}

#[derive(Subcommand)]
enum DaemonConfigCommands {
    /// Print the stored config, secrets redacted, with the
    /// startup-only paths pending a restart
    /// (`restartRequired`) and the stored paths no consumer
    /// reads (`storedNoConsumer`) — daemon
    /// `daemon.config.get`. Prints the JSON document with
    /// or without --json.
    Get,
    /// Apply a sparse config patch (daemon
    /// `daemon.config.update`): only the named fields are
    /// written, `null` removes a key, lists replace whole,
    /// known fields are validated before anything is
    /// written. `daemon.auth` is not patchable (see
    /// `daemon password`).
    Update {
        /// JSON patch object, e.g.
        /// '{"daemon":{"listen":"127.0.0.1:6768"}}'.
        patch: String,
    },
}

#[derive(Subcommand)]
enum DaemonPasswordCommands {
    /// Set the persisted password from an environment variable.
    /// Routed through the running daemon when it holds the home
    /// (sessions evict); otherwise written to the auth store.
    Set {
        /// Name of an environment variable holding the new
        /// password (1..=72 bytes; never pass it directly).
        #[arg(long)]
        password_env: String,
    },
    /// Clear the persisted password (password sessions evict
    /// when routed through the running daemon).
    Clear,
}

#[derive(Subcommand)]
enum ProviderCommands {
    /// List providers and their availability.
    #[command(visible_alias = "list")]
    Ls,
    /// Show one provider's catalog: models, modes, availability.
    /// A catalog entry carrying an `error` (broken config,
    /// failed/timed-out refresh) prints its one report and
    /// exits 1, like `provider doctor <id>`; catalog-only or
    /// incomplete-without-error entries exit 0.
    Catalog {
        /// Provider id (e.g. mock, claude, codex).
        id: String,
    },
    /// Probe provider binaries: missing vs broken vs ok (--version,
    /// bounded), plus envPassThrough delivery (a declared
    /// variable that will not reach the child is `missing-env`,
    /// never `ok`). Auth is not checked and never claimed. A
    /// single bad provider exits 1; the all-providers survey
    /// exits 0 with per-row statuses.
    Doctor {
        /// Provider id; omit for all (survey, exit 0).
        id: Option<String>,
    },
}

#[derive(Subcommand)]
enum WorkspaceCommands {
    /// List workspaces.
    #[command(visible_alias = "list")]
    Ls {
        /// Include archived workspaces (hidden by default;
        /// daemon `workspace.list` includeArchived parity).
        #[arg(long)]
        all: bool,
        /// Include background workspaces (hidden by default).
        #[arg(long)]
        background: bool,
    },
    /// Archive a workspace (cascades to its agents; removes a
    /// clean core-owned worktree, refuses a dirty one).
    Archive {
        /// Workspace id to archive (from `workspace ls`).
        workspace_id: String,
    },
    /// Restore/unarchive a workspace (recreates a missing
    /// core-owned worktree, recovers its archived agents).
    Restore {
        /// Workspace id to restore (from `workspace ls`).
        workspace_id: String,
    },
    /// Recovery state for a workspace.
    Inspect {
        /// Workspace id to inspect (from `workspace ls`).
        workspace_id: String,
    },
    /// Git status for a workspace (branch, head, dirty
    /// counts, derived forgeWeb).
    Status {
        /// Workspace id to show git status for (from `workspace ls`).
        workspace_id: String,
    },
    /// Run a named `package.json` script in a workspace
    /// (daemon `workspace.script.run`): routed through the
    /// running daemon when it holds the home, otherwise run
    /// in-process. The script name must exist in the
    /// manifest; output is capped and the run is bounded
    /// at 120s. Human mode prints the script's stdout (and
    /// stderr on stderr); `--json` prints
    /// `{workspaceId, script, command, exitCode, success,
    /// stdout, stderr}`. A non-zero script exit prints the
    /// same output and exits 1.
    RunScript {
        /// Workspace id whose script runs (from `workspace ls`).
        workspace_id: String,
        /// Named `package.json` script to run.
        script: String,
    },
    /// Pin a workspace to the top of the sidebar (`pinnedAt`;
    /// daemon `workspace.pin.set`): routed through the running
    /// daemon when it holds the home.
    Pin {
        /// Workspace id to pin (from `workspace ls`).
        workspace_id: String,
    },
    /// Clear a workspace's pin (`pinnedAt: null`; daemon
    /// `workspace.pin.set`): routed through the running daemon
    /// when it holds the home.
    Unpin {
        /// Workspace id to unpin (from `workspace ls`).
        workspace_id: String,
    },
    /// Set or clear a workspace's title override (daemon
    /// `workspace.title.set`): routed through the running
    /// daemon when it holds the home. `--clear` returns to
    /// the display name; a blank title is a usage error,
    /// never a silent clear, and omitting both is too.
    Title {
        /// Workspace id to title (from `workspace ls`).
        workspace_id: String,
        /// New title (stored trimmed; conflicts with --clear).
        #[arg(conflicts_with = "clear")]
        title: Option<String>,
        /// Clear the title override back to the display name.
        #[arg(long)]
        clear: bool,
    },
    /// Replace a workspace's plugin-owned metadata object
    /// wholesale (daemon `workspace.metadata.update`):
    /// routed through the running daemon when it holds the
    /// home. The core never reads a key; `{}` clears it.
    Metadata {
        /// Workspace id whose metadata to replace (from
        /// `workspace ls`).
        workspace_id: String,
        /// JSON metadata object (at most 64 KiB serialized,
        /// the daemon bound).
        metadata: String,
    },
    /// Shared host-local label catalog and assignments.
    /// Mutations route through the daemon when it holds the
    /// home; `labels ls` reads in-process.
    #[command(
        after_help = "Examples:\n  agents workspace labels ls\n  agents workspace labels create bug --color red\n  agents workspace labels set <workspace-id> bug"
    )]
    Labels {
        #[command(subcommand)]
        command: LabelCommands,
    },
    /// Create a workspace (and its project, if needed).
    Create {
        /// Workspace path (existing directory / checkout).
        path: String,
        /// Workspace kind (default local_checkout, matching
        /// MCP/RPC omission; `localCheckout` is the RPC/MCP
        /// spelling alias; directory stays explicit).
        #[arg(long, default_value = "local_checkout", value_parser = ["directory", "worktree", "local_checkout", "localCheckout"])]
        kind: String,
        /// Native worktree: new branch slug (kind=worktree cuts a
        /// core-owned git worktree under <home>/worktrees).
        #[arg(long)]
        slug: Option<String>,
        /// Base ref (branch-off) or existing branch (checkout).
        #[arg(long)]
        ref_name: Option<String>,
        /// Native worktree action (default branch-off;
        /// `checkout-branch` is the RPC/MCP alias of
        /// `checkout`); only valid with --kind worktree and
        /// --slug.
        #[arg(long, value_parser = ["branch-off", "checkout", "checkout-branch"])]
        action: Option<String>,
        /// Idempotency key (1..=256 bytes): retrying with the
        /// same key and arguments returns the same workspace
        /// (daemon or local), a different payload conflicts.
        #[arg(long)]
        idempotency_key: Option<String>,
        /// Background workspace: hidden from default
        /// `workspace ls` (daemon `background` parity; part of
        /// the idempotency payload when keyed).
        #[arg(long)]
        background: bool,
        /// Existing project id to create the workspace in
        /// (daemon `projectId` parity); omission opens the
        /// project rooted at the path.
        #[arg(long)]
        project_id: Option<String>,
    },
}

#[derive(Subcommand)]
#[command(arg_required_else_help = true)]
enum LabelCommands {
    /// List the shared label catalog.
    #[command(visible_alias = "list")]
    Ls,
    /// Create a label (name is normalized; unique
    /// case-insensitively; daemon `workspace.labels.create`):
    /// routed through the running daemon when it holds the home.
    Create {
        /// Label name (normalized; unique case-insensitively).
        name: String,
        /// One of: violet sky emerald orange pink indigo teal red amber blue.
        #[arg(long, value_parser = ["violet", "sky", "emerald", "orange", "pink", "indigo", "teal", "red", "amber", "blue"])]
        color: String,
    },
    /// Rename and/or recolour a label in one commit; a rename
    /// rewrites every assignment (daemon
    /// `workspace.labels.update`): routed through the running
    /// daemon when it holds the home.
    Update {
        /// Current label name.
        name: String,
        /// New label name (rewrites every assignment).
        #[arg(long)]
        new_name: Option<String>,
        /// New label colour: violet sky emerald orange pink
        /// indigo teal red amber blue.
        #[arg(long, value_parser = ["violet", "sky", "emerald", "orange", "pink", "indigo", "teal", "red", "amber", "blue"])]
        color: Option<String>,
    },
    /// Delete a label and strip it from every assignment
    /// (daemon `workspace.labels.delete`): routed through the
    /// running daemon when it holds the home.
    #[command(visible_alias = "remove")]
    Delete {
        /// Label name to delete (stripped from assignments).
        name: String,
    },
    /// Replace a workspace's assignment (no names clears it;
    /// daemon `workspace.labels.set`): routed through the
    /// running daemon when it holds the home.
    Set {
        /// Workspace id whose label assignment to replace.
        workspace_id: String,
        /// Label names to assign (none clears the assignment).
        names: Vec<String>,
    },
}

#[derive(Subcommand)]
// Parsed once per process; boxing clap fields buys nothing.
#[allow(clippy::large_enum_variant)]
enum ScheduleCommands {
    /// List schedules.
    #[command(visible_alias = "list")]
    Ls,
    /// Create a schedule with one cadence (--cron or --every-ms);
    /// target an existing agent with --agent-id, or spawn a new
    /// agent per run.
    #[command(group(clap::ArgGroup::new("cadence").args(["cron", "every_ms"]).required(true)))]
    Create {
        /// Prompt sent on each run.
        #[arg(long)]
        prompt: String,
        /// Five-field cron expression, evaluated in UTC only:
        /// a non-UTC --timezone is rejected.
        #[arg(long, conflicts_with = "every_ms")]
        cron: Option<String>,
        /// Rolling interval cadence in milliseconds (the
        /// alternative to --cron).
        #[arg(long)]
        every_ms: Option<u64>,
        /// Cron timezone, UTC only (UTC, Etc/UTC, GMT, or
        /// Etc/GMT); any other value is rejected. Omit for UTC.
        #[arg(long, requires = "cron")]
        timezone: Option<String>,
        /// Display name for the schedule.
        #[arg(long)]
        name: Option<String>,
        /// Max executions before completing.
        #[arg(long)]
        max_runs: Option<u32>,
        /// Send each run to this existing agent (conflicts with
        /// the new-agent flags below).
        #[arg(long, conflicts_with_all = ["provider", "cwd", "model", "mode", "thinking", "title", "provider_options", "feature_values", "system_prompt", "mcp_servers"])]
        agent_id: Option<String>,
        /// Provider for a new agent per run.
        #[arg(long)]
        provider: Option<String>,
        /// Working directory for each run's new agent
        /// (required with --provider for a new-agent target).
        #[arg(long)]
        cwd: Option<String>,
        /// Model id for each run's new agent; omit for the
        /// provider default.
        #[arg(long)]
        model: Option<String>,
        /// Mode id for each run's new agent; omit for the
        /// provider default.
        #[arg(long)]
        mode: Option<String>,
        /// Thinking option for each run's new agent.
        #[arg(long)]
        thinking: Option<String>,
        /// Title for each run's new agent.
        #[arg(long)]
        title: Option<String>,
        /// Provider options as a JSON object for each run's new
        /// agent (docs/custom-providers.md).
        #[arg(long)]
        provider_options: Option<String>,
        /// Legacy feature values as a JSON object, folded under
        /// --provider-options.
        #[arg(long)]
        feature_values: Option<String>,
        /// System prompt for each run's new agent (Claude/OpenCode drivers only; other providers reject it at run creation).
        #[arg(long)]
        system_prompt: Option<String>,
        /// MCP server configs as a JSON object for each run's
        /// new agent.
        #[arg(long)]
        mcp_servers: Option<String>,
    },
    /// Update a schedule's prompt, cadence, name, or max runs.
    Update {
        /// Schedule id (from `schedule ls`).
        id: String,
        /// New prompt for each run.
        #[arg(long)]
        prompt: Option<String>,
        /// Five-field cron expression, evaluated in UTC only:
        /// a non-UTC --timezone is rejected.
        #[arg(long, conflicts_with = "every_ms")]
        cron: Option<String>,
        /// Rolling interval cadence in milliseconds (the
        /// alternative to --cron).
        #[arg(long)]
        every_ms: Option<u64>,
        /// Cron timezone, UTC only (UTC, Etc/UTC, GMT, or
        /// Etc/GMT); any other value is rejected. Omit for UTC.
        /// Alone (no --cron) it retimes the existing cron
        /// expression under the new timezone.
        #[arg(long, conflicts_with = "every_ms")]
        timezone: Option<String>,
        /// New display name for the schedule.
        #[arg(long, conflicts_with = "clear_name")]
        name: Option<String>,
        /// Clear the schedule's display name.
        #[arg(long)]
        clear_name: bool,
        /// New max executions before completing.
        #[arg(long, conflicts_with = "clear_max_runs")]
        max_runs: Option<u32>,
        /// Clear the max-runs cap (run without a cap).
        #[arg(long)]
        clear_max_runs: bool,
    },
    /// Pause a schedule.
    Pause {
        /// Schedule id to pause (from `schedule ls`).
        id: String,
    },
    /// Resume a paused schedule.
    Resume {
        /// Schedule id to resume (from `schedule ls`).
        id: String,
    },
    /// Delete a schedule.
    #[command(visible_alias = "remove")]
    Delete {
        /// Schedule id to delete (from `schedule ls`).
        id: String,
    },
}

/// `--provider-options '<json object>'` (docs/custom-providers.md).
fn parse_provider_options(
    raw: Option<String>,
) -> Result<Option<std::collections::HashMap<String, serde_json::Value>>, agents_core::AgentsError>
{
    parse_json_object_flag("--provider-options", raw)
}

/// A `--flag '<json object>'` schedule-create argument.
fn parse_json_object_flag(
    flag: &str,
    raw: Option<String>,
) -> Result<Option<std::collections::HashMap<String, serde_json::Value>>, agents_core::AgentsError>
{
    match raw {
        None => Ok(None),
        Some(text) => serde_json::from_str(&text).map(Some).map_err(|e| {
            agents_core::AgentsError::InvalidConfig(format!("{flag} must be a JSON object: {e}"))
        }),
    }
}

/// `--mcp-servers '<json object>'` for schedule create.
fn parse_mcp_servers_flag(
    raw: Option<String>,
) -> Result<
    Option<std::collections::HashMap<String, agents_core::McpServerConfig>>,
    agents_core::AgentsError,
> {
    match raw {
        None => Ok(None),
        Some(text) => serde_json::from_str(&text).map(Some).map_err(|e| {
            agents_core::AgentsError::InvalidConfig(format!(
                "--mcp-servers must be a JSON object of MCP server configs: {e}"
            ))
        }),
    }
}

/// `--feature-values` folded under `--provider-options`
/// (explicit options win), matching MCP `create_agent` and
/// schedule runs: the core persists one provider-options map,
/// so the legacy feature map never travels separately. Parsed
/// before routing so a bad JSON object is exit 2 with no side
/// effect on the local and daemon-routed paths alike.
fn parse_create_provider_options(
    provider_options: Option<String>,
    feature_values: Option<String>,
) -> Result<Option<std::collections::HashMap<String, serde_json::Value>>, agents_core::AgentsError>
{
    let feature = parse_json_object_flag("--feature-values", feature_values)?;
    let explicit = parse_provider_options(provider_options)?;
    match (feature, explicit) {
        (None, explicit) => Ok(explicit),
        (Some(mut merged), explicit) => {
            if let Some(explicit) = explicit {
                merged.extend(explicit);
            }
            Ok(Some(merged))
        }
    }
}

/// `--notify-on-finish` / `--no-notify-on-finish` as the
/// tri-state creation/prompt field: neither flag leaves the
/// stored setting (default on) untouched.
fn notify_on_finish_flag(notify: bool, no_notify: bool) -> Option<bool> {
    match (notify, no_notify) {
        (true, false) => Some(true),
        (false, true) => Some(false),
        _ => None,
    }
}

/// `--workspace-id` must name a workspace: a blank id is a
/// usage error before routing, never a silently unassigned
/// agent on one path and a stored blank on the other.
fn validate_workspace_id(workspace_id: &Option<String>) -> Result<(), agents_core::AgentsError> {
    if workspace_id
        .as_deref()
        .is_some_and(|id| id.trim().is_empty())
    {
        return Err(agents_core::AgentsError::InvalidConfig(
            "--workspace-id must not be blank".into(),
        ));
    }
    Ok(())
}

/// A positional JSON-object argument (`daemon config update`
/// patch, agent/workspace `metadata`), parsed before routing
/// so a malformed object is exit 2 with no side effect on
/// the local and daemon-routed paths alike (the daemon
/// answers the same shapes `invalid_request`, presented as
/// the CLI `invalid_config` alias).
fn parse_json_object_arg(
    what: &str,
    raw: &str,
) -> Result<serde_json::Map<String, serde_json::Value>, agents_core::AgentsError> {
    let value: serde_json::Value = serde_json::from_str(raw).map_err(|e| {
        agents_core::AgentsError::InvalidConfig(format!("{what} must be a JSON object: {e}"))
    })?;
    value.as_object().cloned().ok_or_else(|| {
        agents_core::AgentsError::InvalidConfig(format!("{what} must be a JSON object"))
    })
}

/// Agent/workspace metadata argument: a JSON object within
/// 64 KiB serialized, the daemon `req_metadata` bound
/// (measured on the reserialized object, like the daemon).
fn parse_metadata_arg(
    raw: &str,
) -> Result<std::collections::HashMap<String, serde_json::Value>, agents_core::AgentsError> {
    let object = parse_json_object_arg("metadata", raw)?;
    if serde_json::to_string(&object)
        .map(|text| text.len())
        .unwrap_or(usize::MAX)
        > 64 * 1024
    {
        return Err(agents_core::AgentsError::InvalidConfig(
            "metadata must be a JSON object within 64 KiB".into(),
        ));
    }
    Ok(object.into_iter().collect())
}

/// Local failure of an operation the daemon answers with a
/// per-operation fallback code (`daemon_config_get_failed`,
/// `agent_metadata_update_failed`, …): typed core errors
/// keep their wire code/exit, the generic bucket takes the
/// fallback the routed path preserves, so `--json` code and
/// exit read the same with or without a daemon. The
/// `code: ` prefix is the flattened routed form
/// [`error_code_exit`] parses back.
fn local_operation_error(
    error: agents_core::AgentsError,
    fallback: &'static str,
) -> agents_core::AgentsError {
    if error.wire_code_or(fallback) == fallback {
        agents_core::AgentsError::Other(format!("{fallback}: {error}"))
    } else {
        error
    }
}

/// Local (no daemon holds the home) `daemon config get`
/// payload, in the same shape the routed RPC answers. No
/// core start: the raw view must stay readable (and
/// repairable via update) when the typed config does not
/// parse. The store read runs on the blocking pool
/// (`daemon_config_view_async`): sync file IO must not pin
/// an async worker.
async fn local_daemon_config_get_payload(
    home: PathBuf,
) -> Result<serde_json::Value, agents_core::AgentsError> {
    let core = AgentsCore::new(CoreConfig::new(home));
    let view = core
        .daemon_config_view_async()
        .await
        .map_err(|error| local_operation_error(error, "daemon_config_get_failed"))?;
    Ok(serde_json::json!({
        "config": view.config,
        "restartRequired": view.restart_required,
        "storedNoConsumer": view.stored_no_consumer,
    }))
}

/// Local (no daemon holds the home) `daemon config update`
/// payload, in the same shape the routed RPC answers: the
/// patch lands in the file for the next daemon start. The
/// patch runs on the blocking pool
/// (`update_daemon_config_async`): its `config.json` flock
/// wait (up to 10s) + fsync must not pin an async worker.
/// Serialization is unchanged — the flock still orders
/// cross-process writers; only the waiting thread moves.
async fn local_daemon_config_update_payload(
    home: PathBuf,
    patch: serde_json::Value,
) -> Result<serde_json::Value, agents_core::AgentsError> {
    let core = AgentsCore::new(CoreConfig::new(home));
    let result = core
        .update_daemon_config_async(patch)
        .await
        .map_err(|error| local_operation_error(error, "daemon_config_update_failed"))?;
    Ok(serde_json::json!({
        "config": result.config,
        "applied": result.applied,
        "restartRequired": result.restart_required,
        "storedNoConsumer": result.stored_no_consumer,
    }))
}

/// `skills import-legacy` payload: import a legacy
/// top-level `skills.selection` into
/// `agents.skills.selection`, answering whether anything
/// was imported. The import runs on the blocking pool
/// (`import_legacy_selection_async`): its `skills.lock`
/// flock wait (up to 60s) plus config IO must not pin an
/// async worker. Serialization is unchanged — the flock
/// still orders cross-process writers; only the waiting
/// thread moves.
async fn skills_import_legacy_payload(
    controller: std::sync::Arc<agents_core::SkillsController>,
) -> Result<serde_json::Value, agents_core::AgentsError> {
    let imported = controller.import_legacy_selection_async().await?;
    Ok(serde_json::json!({ "imported": imported }))
}

/// One agent-setting operation (mode/model/metadata/detach/
/// attention) in the daemon RPC shape: routed through the
/// daemon when it holds the home (the live session/publish
/// belong to it), otherwise the local secondary core runs
/// `local`, which returns the same `{agent: …}` payload the
/// RPC answers. `fallback` is the daemon handler's
/// per-operation error code, mirrored locally.
async fn routed_or_local_agent_payload<F, Fut>(
    home: &std::path::Path,
    daemon_url: &str,
    rpc: &str,
    params: serde_json::Value,
    timeout_secs: u64,
    fallback: &'static str,
    local: F,
) -> Result<serde_json::Value, agents_core::AgentsError>
where
    F: FnOnce(AgentsCore) -> Fut,
    Fut: std::future::Future<Output = Result<serde_json::Value, agents_core::AgentsError>>,
{
    if let Some(payload) = routed(home, daemon_url, rpc, params, timeout_secs).await? {
        return Ok(payload);
    }
    let core = build_core(home.to_path_buf(), StartMode::Secondary).await?;
    local(core)
        .await
        .map_err(|error| local_operation_error(error, fallback))
}

/// The `{agent: …}` payload after a local agent-setting
/// operation, matching the daemon handler: the fresh
/// snapshot projection, or `fallback` when the agent is
/// already gone from the snapshot (deleted concurrently).
async fn agent_snapshot_payload(
    core: &AgentsCore,
    agent_id: &str,
    fallback: serde_json::Value,
) -> serde_json::Value {
    match core.snapshot_async(agent_id).await {
        Some(snapshot) => {
            serde_json::json!({ "agent": agents_core::agent_wire_json(&snapshot) })
        }
        None => fallback,
    }
}

/// One workspace-setting operation (title/metadata/pin/
/// labels-set) in the
/// daemon RPC shape `{workspace: …}`: routed when the
/// daemon holds the home, otherwise local; `fallback` is
/// the daemon handler's per-operation error code.
async fn routed_or_local_workspace_payload<F, Fut>(
    home: &std::path::Path,
    daemon_url: &str,
    rpc: &str,
    params: serde_json::Value,
    fallback: &'static str,
    local: F,
) -> Result<serde_json::Value, agents_core::AgentsError>
where
    F: FnOnce(AgentsCore) -> Fut,
    Fut: std::future::Future<Output = Result<agents_core::Workspace, agents_core::AgentsError>>,
{
    if let Some(payload) = routed(home, daemon_url, rpc, params, 40).await? {
        return Ok(payload);
    }
    let core = build_core(home.to_path_buf(), StartMode::Secondary).await?;
    let workspace = local(core)
        .await
        .map_err(|error| local_operation_error(error, fallback))?;
    Ok(serde_json::json!({ "workspace": agents_core::workspace_wire_json(&workspace) }))
}

/// One label-catalog mutation (create/update/delete) in the
/// CLI's bare-label shape: routed through the daemon when it
/// holds the home (its `{label, labels}` RPC payload unwraps
/// to the label the local path prints), otherwise local;
/// `fallback` is the daemon handler's per-operation code.
async fn routed_or_local_label_payload<F, Fut>(
    home: &std::path::Path,
    daemon_url: &str,
    rpc: &str,
    params: serde_json::Value,
    fallback: &'static str,
    local: F,
) -> Result<serde_json::Value, agents_core::AgentsError>
where
    F: FnOnce(AgentsCore) -> Fut,
    Fut:
        std::future::Future<Output = Result<agents_core::WorkspaceLabel, agents_core::AgentsError>>,
{
    if let Some(payload) = routed(home, daemon_url, rpc, params, 40).await? {
        return Ok(payload["label"].clone());
    }
    let core = build_core(home.to_path_buf(), StartMode::Secondary).await?;
    let label = local(core)
        .await
        .map_err(|error| local_operation_error(error, fallback))?;
    Ok(serde_json::to_value(&label).unwrap_or(serde_json::Value::Null))
}

/// Does a daemon hold this home (exclusive flock on
/// `paseo.pid`)? Live-agent mutations must then route through
/// it: a secondary core has no live session/queue, so e.g.
/// `stop` would report success while the daemon turn runs on.
fn daemon_holds_home(home: &std::path::Path) -> bool {
    // Fail closed: a lock-probe error (permissions, IO) must
    // not read as "no daemon" and let this process run a
    // second core against a daemon-owned home. Routing to
    // the daemon then fails honestly if none is there.
    ["agents-core.pid", "paseo.pid"]
        .iter()
        .any(|name| agents_fs::file_lock::is_exclusively_locked(&home.join(name)).unwrap_or(true))
}

/// The pid named by the home pid-file record
/// (`agents-core.pid`, else legacy `paseo.pid`), when a
/// record parses. Diagnostic only — the flock is the
/// authority (see `daemon_holds_home`).
fn pid_file_pid(home: &std::path::Path) -> Option<u32> {
    ["agents-core.pid", "paseo.pid"].iter().find_map(|name| {
        let text = agents_core::read_to_string_capped(&home.join(name), 4096).ok()?;
        let record: serde_json::Value = serde_json::from_str(&text).ok()?;
        u32::try_from(record.get("pid")?.as_u64()?).ok()
    })
}

/// The discovery record, trusted only while the home flock
/// is held and its pid matches the pid-file record, so a
/// stale file from a crashed daemon is never followed —
/// the one trust rule URL resolution, `status`, and
/// `daemon stop` share.
fn trusted_discovery(home: &std::path::Path) -> Option<agents_daemon::discovery::DaemonDiscovery> {
    if !daemon_holds_home(home) {
        return None;
    }
    let found = agents_daemon::discovery::read_discovery(home)?;
    (pid_file_pid(home) == Some(found.pid)).then_some(found)
}

/// Daemon presence for `agents status`: `running` is the
/// home flock (a probe error fails closed, like routing);
/// `listen` is the trusted discovery address, `null` when
/// no daemon runs or its discovery record does not verify
/// (held flock, missing/mismatched record — running, but
/// the address is not claimed). On non-Unix there is no
/// flock, so this reports not-running (the documented
/// platform limitation routing shares).
#[derive(Debug, Clone, PartialEq, Eq)]
struct DaemonStatus {
    running: bool,
    listen: Option<String>,
}

fn daemon_status(home: &std::path::Path) -> DaemonStatus {
    let running = daemon_holds_home(home);
    let listen = if running {
        trusted_discovery(home).map(|found| found.listen.to_string())
    } else {
        None
    };
    DaemonStatus { running, listen }
}

/// Human `status` daemon line value.
fn daemon_status_line(status: &DaemonStatus) -> String {
    match (status.running, &status.listen) {
        (true, Some(listen)) => format!("running ({})", display_field(listen)),
        (true, None) => "running (listen unknown)".to_string(),
        (false, _) => "not running".to_string(),
    }
}

/// Identity-verified daemon for `daemon stop`: `Ok(None)`
/// when no daemon holds the home, `Ok(Some((pid, listen)))`
/// only when every record agrees — flock held, discovery
/// readable, every present pid record naming the discovery
/// pid, discovery `serverId` matching this home's identity
/// (the `AGENTS_CORE_SERVER_ID`/`PASEO_SERVER_ID` override
/// or the `server-id` file), and on Linux the pid actually
/// holding a home pid lock with an `agents-daemon` argv[0]
/// (pid reuse must not signal an unrelated process). Any
/// disagreement is a refusal naming the reason, never a
/// signal. Unix only: no flock/SIGTERM elsewhere.
fn verified_daemon(
    home: &std::path::Path,
) -> Result<Option<(u32, String)>, agents_core::AgentsError> {
    #[cfg(not(unix))]
    {
        let _ = home;
        Err(agents_core::AgentsError::Other(
            "daemon stop is not supported on this platform (no home flock or SIGTERM);              stop the daemon process manually"
                .to_string(),
        ))
    }
    #[cfg(unix)]
    {
        if !daemon_holds_home(home) {
            return Ok(None);
        }
        let refuse = |reason: &str| {
            agents_core::AgentsError::Other(format!(
                "a daemon holds this home but its identity could not be verified                  ({reason}); refusing to signal it — check `agents status` and stop                  the process manually if it is the daemon"
            ))
        };
        let found = agents_daemon::discovery::read_discovery(home)
            .ok_or_else(|| refuse("no readable daemon-listen.json discovery record"))?;
        let pid = found.pid;
        if pid <= 1 || pid > i32::MAX as u32 || pid == std::process::id() {
            return Err(refuse("discovery pid is not a single other process"));
        }
        // Every present pid record must parse and agree; at
        // least one must name the discovery pid.
        let mut named = false;
        for name in ["agents-core.pid", "paseo.pid"] {
            match agents_core::read_to_string_capped(&home.join(name), 4096) {
                Ok(text) => {
                    let record_pid = serde_json::from_str::<serde_json::Value>(&text)
                        .ok()
                        .and_then(|record| {
                            record
                                .get("pid")
                                .and_then(|pid| pid.as_u64())
                                .and_then(|pid| u32::try_from(pid).ok())
                        });
                    match record_pid {
                        Some(record_pid) if record_pid == pid => named = true,
                        _ => return Err(refuse("pid records do not agree with discovery")),
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(refuse("a pid record is unreadable")),
            }
        }
        if !named {
            return Err(refuse("no pid record names the discovery pid"));
        }
        // The discovery serverId must be this home's identity.
        if found.server_id.is_empty() {
            return Err(refuse("discovery record carries no serverId"));
        }
        let env_id = ["AGENTS_CORE_SERVER_ID", "PASEO_SERVER_ID"]
            .iter()
            .find_map(|name| std::env::var(name).ok())
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let file_id = agents_core::read_to_string_capped(&home.join("server-id"), 4096)
            .ok()
            .map(|text| text.trim().to_string())
            .filter(|value| !value.is_empty());
        if env_id.as_deref() != Some(found.server_id.as_str())
            && file_id.as_deref() != Some(found.server_id.as_str())
        {
            return Err(refuse(
                "discovery serverId does not match this home's server identity",
            ));
        }
        // Linux: the pid must hold a home pid lock and run
        // the daemon binary. Where /proc is unavailable the
        // flock + agreeing records above are the check.
        if std::path::Path::new("/proc").exists() {
            let cmdline = std::fs::File::open(format!("/proc/{pid}/cmdline")).and_then(|file| {
                use std::io::Read;
                let mut buf = Vec::new();
                file.take(64 * 1024).read_to_end(&mut buf)?;
                Ok(buf)
            });
            let argv0 = match cmdline {
                Ok(cmdline) => cmdline
                    .split(|b| *b == 0)
                    .next()
                    .map(|arg| String::from_utf8_lossy(arg).into_owned())
                    .unwrap_or_default(),
                Err(_) => return Err(refuse("daemon process cmdline is unreadable")),
            };
            let argv0_name = std::path::Path::new(&argv0)
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default();
            if argv0_name != "agents-daemon" {
                return Err(refuse("discovery pid does not run agents-daemon"));
            }
            if !pid_holds_home_lock(pid, home) {
                return Err(refuse("discovery pid does not hold the home lock"));
            }
        }
        Ok(Some((pid, found.listen.to_string())))
    }
}

/// Linux identity check for `daemon stop`: does `pid` hold
/// an open fd on a home pid file (same device+inode)? The
/// flock holder keeps that fd for its whole lifetime, so
/// this ties the pid to this home, not just to a record.
#[cfg(unix)]
fn pid_holds_home_lock(pid: u32, home: &std::path::Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let lock_ids: Vec<(u64, u64)> = ["agents-core.pid", "paseo.pid"]
        .iter()
        .filter_map(|name| std::fs::metadata(home.join(name)).ok())
        .map(|meta| (meta.dev(), meta.ino()))
        .collect();
    if lock_ids.is_empty() {
        return false;
    }
    let Ok(entries) = std::fs::read_dir(format!("/proc/{pid}/fd")) else {
        return false;
    };
    entries.flatten().any(|entry| {
        std::fs::read_link(entry.path())
            .ok()
            .and_then(|target| std::fs::metadata(target).ok())
            .is_some_and(|meta| lock_ids.contains(&(meta.dev(), meta.ino())))
    })
}

/// Resolve daemon URL: flag/env > trusted discovery file >
/// `daemon.listen` config > loopback default. Wildcard listen
/// maps to loopback. Discovery is trusted only while the home
/// flock is held and its pid matches the pid-file record, so a
/// stale file from a crashed daemon is never followed.
///
/// An explicit flag/env value is validated here, for every
/// command (`invalid_config`, exit 2): a local command must
/// not silently ignore a URL that could never be used, and a
/// daemon-backed command must not report it as a generic
/// runtime failure. Discovered/config-derived URLs are not
/// usage errors — a non-loopback `daemon.listen` is a
/// legitimate bind, refused only at the connect gate (the
/// local credential is loopback-only, exit 1) when a daemon
/// call actually needs it; an unparseable `daemon.listen`
/// names the config instead of silently falling back to a
/// different address than the operator configured.
fn resolve_daemon_url(
    home: &std::path::Path,
    flag: Option<String>,
) -> Result<String, agents_core::AgentsError> {
    if let Some(url) = flag {
        let url = url.trim();
        if url.is_empty() {
            return Err(agents_core::AgentsError::InvalidConfig(
                "--daemon-url must not be empty (check AGENTS_DAEMON_URL); \
                 omit it to discover the running daemon"
                    .to_string(),
            ));
        }
        daemon_client::validate_explicit_daemon_url(url)?;
        return Ok(url.to_string());
    }
    if let Some(found) = trusted_discovery(home) {
        let ip = found.listen.ip();
        if ip.is_unspecified() || ip.is_loopback() {
            let host = if ip.is_unspecified() {
                "127.0.0.1".to_string()
            } else if ip.is_ipv6() {
                format!("[{ip}]")
            } else {
                ip.to_string()
            };
            return Ok(format!("ws://{host}:{}", found.listen.port()));
        }
    }
    let listen = AgentsCore::new(CoreConfig::new(home.to_path_buf()))
        .load_daemon_config()
        .ok()
        .map(|c| c.daemon.listen);
    let (host, port) = agents_core::resolve_listen(None, None, listen.as_deref()).map_err(|e| {
        agents_core::AgentsError::InvalidConfig(format!(
            "{e} in config.json; fix daemon.listen or pass --daemon-url"
        ))
    })?;
    let host = match host.as_str() {
        "0.0.0.0" | "::" | "[::]" => "127.0.0.1".to_string(),
        h if h.contains(':') && !h.starts_with('[') => format!("[{h}]"),
        h => h.to_string(),
    };
    Ok(format!("ws://{host}:{port}"))
}

/// Route one RPC through the daemon iff it holds the home.
/// Fail-closed: a held home with an unreachable daemon is an
/// error naming --daemon-url, never a secondary fallback.
async fn routed(
    home: &std::path::Path,
    daemon_url: &str,
    rpc: &str,
    params: serde_json::Value,
    timeout_secs: u64,
) -> Result<Option<serde_json::Value>, agents_core::AgentsError> {
    if !daemon_holds_home(home) {
        return Ok(None);
    }
    daemon_client::call_daemon_gated(
        home,
        daemon_url,
        rpc,
        params,
        "cliAgentRouting",
        timeout_secs,
    )
    .await
    .map(Some)
    .map_err(|e| match e {
        // A routed timeout keeps its typed taxonomy
        // (code `timeout`, exit 124): rewrapping it in
        // `Other` flattened it to exit 1 / code `error`,
        // unlike `wait --timeout-secs`. Context is added
        // to the operation, the variant is preserved.
        agents_core::AgentsError::Timeout {
            operation,
            waited_ms,
        } => agents_core::AgentsError::Timeout {
            operation: format!(
                "routing {rpc} ({operation}); check --daemon-url ({daemon_url}) \
                     — refusing secondary fallback"
            ),
            waited_ms,
        },
        other => agents_core::AgentsError::Other(format!(
            "daemon holds this home but routing {rpc} failed ({other}); \
                 check --daemon-url ({daemon_url}) — refusing secondary fallback"
        )),
    })
}

/// `routed` for callers that already observed the daemon
/// holding the home: if it released the home between the
/// check and the route (TOCTOU), that is an error to retry —
/// never a panic, and never a silent secondary fallback for a
/// mutation the daemon may have partly owned.
async fn routed_required(
    home: &std::path::Path,
    daemon_url: &str,
    rpc: &str,
    params: serde_json::Value,
    timeout_secs: u64,
) -> Result<serde_json::Value, agents_core::AgentsError> {
    routed(home, daemon_url, rpc, params, timeout_secs)
        .await?
        .ok_or_else(|| {
            agents_core::AgentsError::Other(format!(
                "daemon released this home while routing {rpc}; retry the command"
            ))
        })
}

/// Response deadline for one routed plugin RPC. A call that
/// may respawn a crashed plugin and then issue a request
/// legitimately takes up to
/// [`agents_plugins::PLUGIN_RESPAWN_REQUEST_WORST_CASE`]
/// (80s at the default plugin deadlines: initialize
/// write+answer, then request write+answer) before the
/// daemon can answer — the old flat 40s reported a CLI
/// timeout (outcome unknown) while the daemon was still
/// inside the plugin's budget, and also cut off
/// `usage.list_reports` inside its 60s listing budget.
/// Those RPCs get 90s; provider session runs and worktree
/// operations keep their long 600s; list/logs/settings/stop
/// never wait on a plugin answer and keep 40s.
fn plugin_routed_timeout_secs(rpc: &str) -> u64 {
    match rpc {
        "plugin.provider.session.run"
        | "plugin.worktree.create"
        | "plugin.worktree.remove"
        | "plugin.worktree.restore" => 600,
        "plugin.tool.call"
        | "plugin.usage.check"
        | "usage.list_reports"
        | "plugin.tunnel.status"
        | "plugin.tunnel.open"
        | "plugin.tunnel.close"
        | "plugin.provider.status"
        | "plugin.provider.catalog"
        | "plugin.restart"
        | "plugin.reload" => 90,
        _ => 40,
    }
}

/// Build a core for one CLI command. The CLI never owns the home
/// (a daemon may be running against it), so no command starts
/// primary: read commands load read-only (no home creation, no
/// repair/resume/queue dispatch/ticker), mutating commands load
/// secondary (explicit operation allowed, no recovery).
async fn build_core(
    home: PathBuf,
    mode: StartMode,
) -> Result<AgentsCore, agents_core::AgentsError> {
    let core = AgentsCore::new(CoreConfig::new(home));
    // A corrupt config is an error, not a silent fall-back to
    // defaults that drops every provider override (missing file
    // already yields defaults inside load_daemon_config).
    let overrides = core.load_daemon_config()?.agents.providers;
    let registry = registry_with_overrides(&overrides);
    core.register_provider_registry(registry).await;
    core.start_with_mode(mode).await?;
    Ok(core)
}

fn validate_plugin_dir(
    directory: &std::path::Path,
) -> Result<serde_json::Value, agents_core::AgentsError> {
    let err = |m: String| agents_core::AgentsError::InvalidConfig(m);
    if !directory.is_dir() {
        return Err(agents_core::AgentsError::PluginNotFound(
            directory.display().to_string(),
        ));
    }
    let manifest_file = agents_core::plugins::manifest_path(directory);
    let raw = agents_core::read_to_string_capped(&manifest_file, agents_core::MAX_MANIFEST_BYTES)
        .map_err(|e| err(format!("cannot read {}: {e}", manifest_file.display())))?;
    let manifest = agents_core::plugins::parse_plugin_manifest(&raw).map_err(err)?;
    let mut warnings = Vec::new();
    if manifest_file
        .file_name()
        .is_some_and(|n| n == agents_core::plugins::LEGACY_MANIFEST_FILENAME)
    {
        warnings.push(format!(
            "legacy manifest name; rename to {}",
            agents_core::plugins::MANIFEST_FILENAME
        ));
    }
    let command = manifest.command.clone().unwrap_or_default();
    if command.is_empty() {
        return Err(err(
            "plugin manifest: 'command' argv is required to run this plugin".into(),
        ));
    }
    if command[0].contains('/') {
        let program = directory.join(&command[0]);
        if !program.is_file() {
            return Err(err(format!(
                "plugin command not found in directory: {}",
                command[0]
            )));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if std::fs::metadata(&program)
                .map(|m| m.permissions().mode() & 0o111 == 0)
                .unwrap_or(false)
            {
                return Err(err(format!(
                    "plugin command is not executable: {}",
                    command[0]
                )));
            }
        }
    }
    // Relative path arguments (the usual ["python3", "plugin.py"]) must
    // exist, or validate passes a plugin that cannot start.
    for arg in &command[1..] {
        if !arg.starts_with('-')
            && (arg.contains('/')
                || ["py", "js", "mjs", "sh", "rb", "pl"]
                    .iter()
                    .any(|e| arg.ends_with(&format!(".{e}"))))
            && !std::path::Path::new(arg).is_absolute()
            && !directory.join(arg).exists()
        {
            return Err(err(format!(
                "plugin command argument not found in directory: {arg}"
            )));
        }
    }
    if directory
        .join(agents_core::plugins::MANIFEST_FILENAME)
        .is_file()
        && directory
            .join(agents_core::plugins::LEGACY_MANIFEST_FILENAME)
            .is_file()
    {
        warnings.push(format!(
            "both {} and {} exist; the legacy manifest is ignored",
            agents_core::plugins::MANIFEST_FILENAME,
            agents_core::plugins::LEGACY_MANIFEST_FILENAME
        ));
    }
    if let Ok(raw_value) = serde_json::from_str::<serde_json::Value>(&raw) {
        if let Some(obj) = raw_value.as_object() {
            const KNOWN: &[&str] = &[
                "id",
                "name",
                "description",
                "icon",
                "media",
                "requirements",
                "build",
                "command",
                "permissions",
                "env",
            ];
            let unknown: Vec<&String> = obj
                .keys()
                .filter(|key| !KNOWN.contains(&key.as_str()))
                .collect();
            for key in unknown.iter().take(16) {
                let shown: String = key.chars().take(128).collect();
                warnings.push(format!("unknown manifest key ignored: {shown}"));
            }
            if unknown.len() > 16 {
                warnings.push(format!(
                    "and {} more unknown manifest keys ignored",
                    unknown.len() - 16
                ));
            }
        }
    }
    for asset in manifest.icon.iter().chain(manifest.media.iter().flatten()) {
        if asset.starts_with("https://") {
            continue;
        }
        if !directory.join(asset).is_file() {
            warnings.push(format!("manifest asset missing on disk: {asset}"));
        }
    }
    if manifest
        .permissions
        .as_ref()
        .is_some_and(|permissions| !permissions.is_empty())
    {
        warnings.push(
            "config snippet pins the manifest permissions; omitting 'permissions'              in config instead grants everything the manifest requests"
                .to_string(),
        );
    }
    let canonical = directory
        .canonicalize()
        .unwrap_or_else(|_| directory.to_path_buf());
    Ok(serde_json::json!({
        "ok": true,
        "id": manifest.id,
        "manifest": manifest_file.display().to_string(),
        "command": command,
        "permissions": manifest.permissions.clone().unwrap_or_default(),
        "warnings": warnings,
        "configSnippet": {
            "pluginsEnabled": true,
            "plugins": { manifest.id.clone(): {
                "source": "directory",
                "path": canonical,
                "enabled": true,
                "permissions": manifest.permissions.unwrap_or_default(),
            }},
        },
    }))
}

fn init_plugin_dir(
    directory: &std::path::Path,
    id: Option<&str>,
    force: bool,
) -> Result<serde_json::Value, agents_core::AgentsError> {
    let err = |m: String| agents_core::AgentsError::InvalidConfig(m);
    let id = match id {
        Some(id) => id.to_string(),
        None => directory
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_string(),
    };
    if !agents_core::plugins::is_valid_plugin_id(&id) {
        return Err(err(format!(
            "invalid plugin id '{id}': lowercase letter, then letters/digits/dashes (pass --id)"
        )));
    }
    std::fs::create_dir_all(directory)
        .map_err(|e| err(format!("cannot create {}: {e}", directory.display())))?;
    let files: [(&str, String); 3] = [
        ("agents-plugin.json", serde_json::to_string_pretty(&serde_json::json!({
            "id": id, "name": id, "description": "TODO: what this plugin does.",
            "command": ["python3", "plugin.py"], "permissions": ["workspace.read"],
        })).unwrap() + "\n"),
        ("plugin.py", PLUGIN_SCAFFOLD_PY.to_string()),
        ("README.md", format!("# {id}\n\nScaffolded by `agents plugin init`. Validate with\n`agents plugin validate .`, enable via the config snippet it\nprints, then `agents plugin ls` / `agents plugin call {id} echo '{{}}'`.\nSee `docs/plugins.md` and `plugin-examples/reference-python`\nfor host calls, settings, and hooks.\n")),
    ];
    // create_new without --force: a dangling symlink named
    // plugin.py must fail, not write through to its target
    // outside the plugin directory. Roll back partial scaffold.
    let mut created: Vec<std::path::PathBuf> = Vec::new();
    for (name, content) in &files {
        let path = directory.join(name);
        let result = if force {
            std::fs::write(&path, content)
        } else {
            use std::io::Write;
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .and_then(|mut f| f.write_all(content.as_bytes()))
        };
        if let Err(e) = result {
            if !force {
                for done in &created {
                    let _ = std::fs::remove_file(done);
                }
            }
            return Err(err(if e.kind() == std::io::ErrorKind::AlreadyExists {
                format!(
                    "{} already exists (use --force to overwrite scaffold files)",
                    path.display()
                )
            } else {
                format!("cannot write {}: {e}", path.display())
            }));
        }
        created.push(path);
    }
    Ok(
        serde_json::json!({ "ok": true, "id": id, "directory": directory,
        "files": files.iter().map(|(n, _)| *n).collect::<Vec<_>>() }),
    )
}

/// Scaffold written by `agents plugin init`. Frame handling
/// mirrors `plugin-examples/echo-python`: a malformed line
/// (non-JSON, non-object, wrong-typed params) is logged to
/// stderr and skipped/errored, a notification (no `id`) is
/// handled without a reply, and a reply frame (no `method`)
/// is ignored — none of them kills the plugin or earns a
/// spurious response. Only requests carrying an `id` are
/// answered.
const PLUGIN_SCAFFOLD_PY: &str = r#"#!/usr/bin/env python3
"""Minimal agents-core plugin: one echo tool, one hook.

Stdout is JSON-RPC only; log to stderr. For host calls
(host.agent.list, host.settings.get/set, notifications) copy
plugin-examples/reference-python instead: calling the host from
a tool/hook needs a reader thread plus pending-id correlation.

Robustness (same as plugin-examples/echo-python): a malformed
line (non-JSON, non-object, wrong-typed params) is logged to
stderr and skipped, and a notification (a request with no
`id`) is handled without a reply -- neither kills the plugin.
Only requests carrying an `id` get a response.
"""
import json
import sys


def send(message):
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()


def log(message):
    print(f"plugin: {message}", file=sys.stderr, flush=True)


def handle(request):
    """Handle one request: return (result, error), exactly one
    of which is not None; error is a (code, message) pair."""
    method = request.get("method")
    params = request.get("params")
    if params is None:
        params = {}
    if not isinstance(params, dict):
        return None, (-32602, "params must be an object")
    if method == "initialize":
        return {
            "protocolVersion": 1,
            "capabilities": ["tools", "hooks"],
            "tools": [{
                "name": "echo",
                "description": "Return the arguments unchanged.",
                "inputSchema": {"type": "object"},
                "requiredPermissions": ["workspace.read"],
            }],
            "hooks": ["agent.state"],
        }, None
    if method == "plugin.tool.call":
        if params.get("name") != "echo":
            return None, (-32601, f"unknown tool {params.get('name')}")
        return params.get("arguments") or {}, None
    if method == "plugin.hook.invoke":
        log(f"hook {params.get('name')}: {params.get('payload')}")
        return {}, None
    return None, (-32601, f"unknown method {method}")


def main():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            request = json.loads(line)
        except ValueError:
            log(f"ignoring non-JSON stdin line: {line[:120]}")
            continue
        if not isinstance(request, dict):
            log(f"ignoring non-object stdin frame: {line[:120]}")
            continue
        if request.get("method") == "shutdown":
            break
        if "method" not in request:
            # A reply to a plugin -> host request; this plugin
            # sends none, so there is nothing to correlate.
            continue
        result, error = handle(request)
        if "id" not in request:
            continue  # notification: handled, never answered
        if error is not None:
            code, message = error
            send({"jsonrpc": "2.0", "id": request["id"],
                  "error": {"code": code, "message": message}})
        else:
            send({"jsonrpc": "2.0", "id": request["id"],
                  "result": result})


if __name__ == "__main__":
    main()
"#;

/// Stable CLI error surface: machine `code` for `--json` plus a
/// process exit code scripts can branch on. The taxonomy itself
/// lives in `agents_core::AgentsError::wire_code` /
/// `cli_code` / `cli_exit_code` (single source; docs/cli.md
/// matrix) — this only adds the routed-string parsing:
/// daemon errors arrive flattened as `code: message`, the
/// routed wrapper embeds it as `daemon holds this home but
/// routing <rpc> failed (code: message); ...`. Parse only
/// those two positions — a message that merely mentions a
/// code in prose (even `failed (code: ...)`) is not that
/// error. Typed wire codes keep their exit; the daemon's
/// documented non-typed codes (auth/admission/channel, see
/// [`routed_daemon_code_exit`]) keep theirs; the daemon's
/// per-operation fallbacks (`*_failed`, `*_error`, and
/// `unknown_rpc`) are preserved verbatim at exit 1 instead of
/// flattening to `error`, bounded to a short lowercase
/// snake_case token so a hostile/buggy daemon cannot inject
/// an arbitrary `--json` code.
fn error_code_exit(e: &agents_core::AgentsError) -> (String, i32) {
    use agents_core::AgentsError as E;
    if let E::Other(message) = e {
        let rest = if message.starts_with("daemon holds this home but routing ") {
            message
                .split_once(" failed (")
                .map(|(_, rest)| rest)
                .unwrap_or(message.as_str())
        } else {
            message.as_str()
        };
        let wire = rest.split_once(": ").map(|(code, _)| code).unwrap_or("");
        // An older/host-linked daemon answers a settled
        // session-open failure as RPC `agent_run_failed`;
        // the turn still settled in error, so the CLI
        // code is `turn_failed` like the local path.
        if wire == "agent_run_failed" {
            return ("turn_failed".to_string(), 1);
        }
        if let Some((code, exit)) = E::from_wire_code(wire) {
            // Canonical wire `invalid_request` presents as
            // the documented CLI alias, routed and local
            // alike (`AgentsError::cli_code`).
            if code == "invalid_request" {
                return (agents_core::INVALID_CONFIG_CLI_ALIAS.to_string(), exit);
            }
            // `error` is the generic bucket, not a typed
            // routed code worth preserving over the fallback.
            if code != "error" {
                return (code.to_string(), exit);
            }
        }
        if let Some(exit) = routed_daemon_code_exit(wire) {
            return (wire.to_string(), exit);
        }
        if is_bounded_daemon_code(wire) {
            return (wire.to_string(), 1);
        }
        return ("error".to_string(), 1);
    }
    (e.cli_code().to_string(), e.cli_exit_code())
}

/// Exit for a documented daemon code that is neither a typed
/// core wire code ([`agents_core::AgentsError::from_wire_code`])
/// nor a `*_failed`/`*_error` fallback (docs/rpc-index.md
/// Errors): auth, admission, and channel codes a routed call
/// can carry back. An explicit allowlist, so a hostile/buggy
/// daemon still cannot inject an arbitrary `--json` code.
/// Exits match the local path / docs/cli.md matrix:
/// - `2` usage/invalid: `managed_by_env` is the one local
///   exception (env-managed password refusal stays local
///   `InvalidConfig`, docs/cli.md; routed it keeps its code
///   at the same exit); `invalid_password` (password shape),
///   `invalid_permission`/`invalid_label`/
///   `invalid_external_subject` (local `daemon pair`) keep
///   their machine code locally too ([`local_auth_error`]);
///   `current_password_required` is a missing required proof,
///   and `invalid_channel`/`invalid_json`/`invalid_hello`/
///   `attachments_unsupported` refuse the request shape before
///   admission, like `invalid_request`.
/// - `3` not found: bare `not_found` is the auth store's
///   unknown principal/credential, the same outcome local
///   `daemon revoke` exits `3` for.
/// - `1` otherwise: credential/password refusals
///   (`incorrect_password`, `invalid_credential`,
///   `invitation_expired`, `invitation_used`, `unauthorized`,
///   `password_required`, `credential_required`) follow
///   `permission_denied`; capacity/backoff (`throttled`,
///   `rate_limited`, `channel_limit`, `too_many_invitations`,
///   `too_many_principals`) follows `resource_limit`; and
///   `password_changed` is a rotation conflict, like
///   `message_id_conflict`. (`rate_limited` is a webhook /
///   plugin-callback status today, not an `rpc_error` code;
///   it is listed so a daemon that does send it preserves it
///   at the same exit as `throttled`.)
fn routed_daemon_code_exit(code: &str) -> Option<i32> {
    Some(match code {
        "managed_by_env"
        | "invalid_password"
        | "current_password_required"
        | "invalid_permission"
        | "invalid_label"
        | "invalid_external_subject"
        | "invalid_channel"
        | "invalid_json"
        | "invalid_hello"
        | "attachments_unsupported" => 2,
        "not_found" => 3,
        "incorrect_password"
        | "invalid_credential"
        | "invitation_expired"
        | "invitation_used"
        | "unauthorized"
        | "password_required"
        | "credential_required"
        | "throttled"
        | "rate_limited"
        | "channel_limit"
        | "too_many_invitations"
        | "too_many_principals"
        | "password_changed" => 1,
        _ => return None,
    })
}

/// Local plugin failure in the routed shape: the daemon maps
/// a plugin manager error to `plugin_not_found` (exit 3),
/// `plugins_disabled` (exit 2, named plugin while
/// `pluginsEnabled` is false),
/// `permission_denied`, `timeout` for a plugin deadline
/// (exit 124), `invalid_request` for `-32602` invalid
/// params (CLI `invalid_config`, exit 2), and `plugin_error`
/// for everything else (daemon `plugin_rpc_error`). Mirror
/// it locally instead of flattening to `error`: the
/// `plugin_error: ` prefix is the flattened routed form, so
/// `--json` code and the human message read the same on both
/// paths.
fn local_plugin_error(error: agents_plugins::PluginError) -> agents_core::AgentsError {
    use agents_plugins::PluginError;
    match error {
        PluginError::NotFound(id) => agents_core::AgentsError::PluginNotFound(id),
        PluginError::Disabled(_) => agents_core::AgentsError::PluginsDisabled,
        PluginError::PermissionDenied { message, .. } => {
            agents_core::AgentsError::PermissionDenied(message)
        }
        PluginError::Timeout { plugin, millis } => agents_core::AgentsError::Timeout {
            operation: format!("plugin '{plugin}' request"),
            waited_ms: millis,
        },
        PluginError::Rpc {
            code: -32602,
            message,
            ..
        } => agents_core::AgentsError::InvalidConfig(message),
        other => agents_core::AgentsError::Other(format!("plugin_error: {other}")),
    }
}

/// Local forge failure in the routed shape: the daemon keeps
/// typed core codes and maps the generic bucket to
/// `forge_error` (`wire_code_or("forge_error")`); mirror it
/// locally instead of flattening to `error`. The
/// `forge_error: ` prefix is the flattened routed form, so
/// `--json` code and the human message read the same on both
/// paths. Gate refusals stay `InvalidConfig` (exit 2).
fn local_forge_error(error: agents_core::AgentsError) -> agents_core::AgentsError {
    local_operation_error(error, "forge_error")
}

/// Local daemon-auth failure in the routed shape: the daemon
/// answers auth RPCs with the `AuthError::code()` machine
/// code (`invalid_permission`, `too_many_invitations`,
/// `auth_store_error`, …); mirror it locally for `daemon
/// pair`/`principals`/`revoke`/`password set|clear` instead
/// of flattening to `invalid_config`/`error`. The
/// `code: ` prefix is the flattened routed form, so
/// `--json` code, exit ([`routed_daemon_code_exit`] /
/// typed `permission_denied` / bounded `auth_store_error`),
/// and the human message read the same on both paths:
/// `invalid_*` shape refusals exit 2, `not_found` 3, the
/// rest 1. The one documented exception is `managed_by_env`:
/// the local env-managed password refusal stays
/// `InvalidConfig` (`invalid_config`, exit 2, docs/cli.md),
/// while routed it keeps `managed_by_env` at the same exit.
fn local_auth_error(error: agents_daemon::auth::AuthError) -> agents_core::AgentsError {
    local_auth_error_with_context(error, None)
}

/// [`local_auth_error`] with CLI context appended to the
/// message (the offending `--permissions` value and the
/// expected shapes), code prefix unchanged.
fn local_auth_error_with_context(
    error: agents_daemon::auth::AuthError,
    context: Option<String>,
) -> agents_core::AgentsError {
    use agents_daemon::auth::AuthError;
    match error {
        AuthError::ManagedByEnv => agents_core::AgentsError::InvalidConfig(
            "password is managed by environment and cannot be changed here".into(),
        ),
        other => {
            let code = other.code();
            match context {
                Some(context) => {
                    agents_core::AgentsError::Other(format!("{code}: {other}: {context}"))
                }
                None => agents_core::AgentsError::Other(format!("{code}: {other}")),
            }
        }
    }
}

/// A daemon per-operation fallback code worth preserving:
/// `unknown_rpc`, or a `*_failed` / `*_error` token, at most
/// 64 bytes of lowercase snake_case starting with a letter.
fn is_bounded_daemon_code(code: &str) -> bool {
    (code == "unknown_rpc" || code.ends_with("_failed") || code.ends_with("_error"))
        && code.len() <= 64
        && code.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
        && code
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

/// The one `stop --json` success shape, every path (routed,
/// detached-worker signal, stale pid file, in-process):
/// `{agentId, interrupted, stalePidFile, pid}` with `pid`
/// null unless a worker pid was signalled. Documented in
/// docs/cli.md; the contract test pins the key set.
fn stop_json(
    agent_id: &str,
    interrupted: bool,
    stale_pid_file: bool,
    pid: Option<u32>,
) -> serde_json::Value {
    serde_json::json!({
        "agentId": agent_id,
        "interrupted": interrupted,
        "stalePidFile": stale_pid_file,
        "pid": pid,
    })
}

/// Normalize a routed plugin payload to the local CLI shape:
/// usage reports collect the `.update` stream, usage check
/// unwraps `report`, call/provider/worktree/tunnel unwrap
/// `result`, settings unwrap `settings` — exactly what the
/// local manager path prints. `requestId` is already stripped
/// centrally in `daemon_client`. Logs/list/restart/stop/reload
/// keep their payload (human rendering reads it; `--json`
/// prints it as the daemon shaped it, minus `requestId`).
fn normalize_routed_plugin_payload(
    rpc: &str,
    payload: serde_json::Value,
    updates: &[serde_json::Value],
) -> serde_json::Value {
    match rpc {
        "usage.list_reports" => serde_json::json!({
            "reports": updates
                .iter()
                .map(|update| update["report"].clone())
                .collect::<Vec<_>>(),
        }),
        "plugin.usage.check" => payload["report"].clone(),
        "plugin.tool.call"
        | "plugin.provider.status"
        | "plugin.provider.catalog"
        | "plugin.provider.session.run"
        | "plugin.worktree.create"
        | "plugin.worktree.remove"
        | "plugin.worktree.restore"
        | "plugin.tunnel.status"
        | "plugin.tunnel.open"
        | "plugin.tunnel.close" => payload["result"].clone(),
        "plugin.settings.get" | "plugin.settings.set" => payload["settings"].clone(),
        _ => payload,
    }
}

/// Terminal-safe rendering of a stored/remote string for human
/// output. Titles, labels, prompts, cwds, plugin/host/provider
/// fields, and error text are attacker- or provider-controlled:
/// a raw ESC (CSI/OSC), CR, BS, or C1 control in one lets it
/// clear the screen, forge rows, or set a hyperlink/clipboard
/// when the operator runs `ls`/`inspect`/… — terminal injection
/// via a field the operator never typed. Every human (non-JSON)
/// interpolation goes through `display_field` (single-line:
/// newline/tab are escaped too, so a field cannot forge extra
/// rows) or `display_text` (body text: newline/tab keep their
/// layout, everything else control is escaped). Escapes are
/// visible (`\x1b`, `\n`, `\u{85}`), never silently dropped, so
/// the operator can see the field was hostile. `--json` output
/// is untouched: serde already escapes C0 controls there and
/// the document must stay parseable.
fn sanitize_display(input: &str, multiline: bool) -> String {
    agents_text::log_sanitize::sanitize_log(input, multiline)
}

/// Worker prompt from stdin, capped at the transport limit:
/// `--worker` is callable by anyone, an unbounded read is OOM.
fn read_worker_prompt(
    reader: impl std::io::Read,
    cap: usize,
) -> Result<String, agents_core::AgentsError> {
    use std::io::Read;
    let mut bytes = Vec::new();
    reader
        .take(cap as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(agents_core::AgentsError::Io)?;
    if bytes.len() > cap {
        return Err(agents_core::AgentsError::InvalidConfig(format!(
            "worker prompt exceeds {cap} bytes"
        )));
    }
    String::from_utf8(bytes)
        .map_err(|_| agents_core::AgentsError::InvalidConfig("worker prompt is not UTF-8".into()))
}

#[allow(clippy::too_many_arguments)]
fn print_workspace_status(
    workspace_id: &str,
    cwd: &str,
    is_git_repository: bool,
    branch: Option<&str>,
    head: Option<&str>,
    modified_files: u64,
    untracked_files: u64,
    clean: bool,
) {
    if !is_git_repository {
        write_stdout(&format!(
            "{}  {}  not a git repository\n",
            display_field(workspace_id),
            display_field(cwd)
        ));
        return;
    }
    write_stdout(&format!(
        "{}  {}  {} @ {}  modified={} untracked={} {}\n",
        display_field(workspace_id),
        display_field(cwd),
        display_field(branch.unwrap_or("-")),
        display_field(head.unwrap_or("-")),
        modified_files,
        untracked_files,
        if clean { "clean" } else { "dirty" }
    ));
}

/// One single-line human field (id, title, label, cwd, …).
/// Terminal `extends` base for a provider id (custom chain
/// resolved through config overrides, cycle-bounded).
fn provider_base(
    overrides: &std::collections::HashMap<String, agents_core::ProviderOverride>,
    id: &str,
) -> String {
    let mut current = id.to_string();
    for _ in 0..16 {
        match overrides.get(&current).and_then(|o| o.extends.clone()) {
            Some(next) if next != current => current = next,
            _ => break,
        }
    }
    current
}

/// Prefix cap for one human display field: a planted
/// title/cwd/label can be megabytes, and one `ls` row
/// must not flood the terminal with it. Body text
/// (`display_text`) stays uncapped — final text and
/// timeline output are the content the operator asked
/// for, not a field in a row.
const MAX_DISPLAY_FIELD_BYTES: usize = 8192;

fn display_field(value: &str) -> agents_text::log_sanitize::SanitizedLogField<'_> {
    // Borrowed capped sink: the field renders straight into
    // the caller's format string; a megabyte title/cwd is
    // never cloned or fully sanitized to keep an 8KiB prefix.
    agents_text::log_sanitize::log_field_capped(value, MAX_DISPLAY_FIELD_BYTES)
}

/// Multi-line human body text (final text, timeline, errors).
fn display_text(value: &str) -> String {
    sanitize_display(value, true)
}

/// Count cap for one human list: each item is already a
/// capped field, but a planted 10k-entry list (labels,
/// permissions, tools) still flooded the row — and paid
/// the sanitize+join for every entry. The rest collapse
/// to `and N more`, the same marker the bounded error
/// echoes use; lists at or under the cap render exactly
/// as before.
const MAX_DISPLAY_LIST_ITEMS: usize = 64;

/// A comma-joined human list; each item is a field.
fn display_list<T: AsRef<str>>(items: &[T]) -> String {
    // Borrowed items rendered through the capped sink into
    // one output string: no per-item clone before the cap,
    // no intermediate Vec<String> to join.
    use std::fmt::Write as _;
    let mut out = String::new();
    let shown = items.len().min(MAX_DISPLAY_LIST_ITEMS);
    for (index, item) in items.iter().take(shown).enumerate() {
        if index > 0 {
            out.push_str(", ");
        }
        let _ = write!(out, "{}", display_field(item.as_ref()));
    }
    let hidden = items.len() - shown;
    if hidden > 0 {
        if shown > 0 {
            out.push_str(", ");
        }
        let _ = write!(out, "and {hidden} more");
    }
    out
}

/// Write exact text to stdout without `println!`'s panic on a
/// closed pipe. Child-spawning commands ignore SIGPIPE (so a
/// dying provider/plugin child is an EPIPE error, not exit
/// 141), which means their own stdout writes surface EPIPE as
/// an error instead of dying by signal like the read-only
/// commands (`agents ls | head`). Convention (docs/cli.md):
/// a broken stdout pipe exits `141` (128+SIGPIPE, the same
/// status the read-only path dies with), any other stdout
/// write failure is `agents: error: ...` on stderr + exit
/// `1` -- never a panic (101) and never a silent success
/// with truncated output.
fn write_stdout(text: &str) {
    write_stdout_to(&mut std::io::stdout().lock(), text);
}

fn write_stdout_to<W: std::io::Write>(writer: &mut W, text: &str) {
    match writer
        .write_all(text.as_bytes())
        .and_then(|()| writer.flush())
    {
        Ok(()) => {}
        Err(e) => {
            let exit = stdout_error_exit(&e);
            if exit != 141 {
                eprintln!("agents: error: writing to stdout: {e}");
            }
            std::process::exit(exit);
        }
    }
}

fn stdout_error_exit(error: &std::io::Error) -> i32 {
    if error.kind() == std::io::ErrorKind::BrokenPipe {
        141
    } else {
        1
    }
}

/// Line output through [`write_stdout`]: every human/JSON line
/// the CLI prints goes through here (or `write_stdout`
/// directly), so no stdout path can panic on a broken pipe.
macro_rules! outln {
    () => {
        write_stdout("\n")
    };
    ($($arg:tt)*) => {
        write_stdout(&format!("{}\n", format_args!($($arg)*)))
    };
}

/// Every `--json` document goes through secret redaction:
/// stored state printed by ls/inspect/settings commands
/// (agent config, schedule MCP env, plugin settings, host
/// registrations) must not leak credential values into
/// terminal scrollback, logs, or pasted output. Keys and
/// shape stay visible (`agents_core::redact`). The one
/// deliberate exception is `daemon pair`, whose code is the
/// operator-requested one-time output and prints explicitly.
fn print_json<T: serde::Serialize>(json_mode: bool, value: &T) {
    if json_mode {
        write_stdout(&format!(
            "{}\n",
            serde_json::to_string_pretty(&agents_core::redacted_json(value)).unwrap()
        ));
    }
}

/// Pretty-print a JSON payload outside `--json` mode (plugin
/// settings/call results print JSON either way), redacted
/// the same way.
fn print_json_always<T: serde::Serialize>(value: &T) {
    write_stdout(&format!(
        "{}\n",
        serde_json::to_string_pretty(&agents_core::redacted_json(value)).unwrap()
    ));
}

/// Human `plugin ls` status: the lowercase serde spelling the
/// daemon-routed list prints (`running`/`stopped`/`crashed`/
/// `failed`), never the local enum's Debug casing (`Running`),
/// so the row reads the same with or without a daemon.
fn plugin_status_label(status: agents_plugins::PluginStatus) -> &'static str {
    use agents_plugins::PluginStatus;
    match status {
        PluginStatus::Running => "running",
        PluginStatus::Stopped => "stopped",
        PluginStatus::Crashed => "crashed",
        PluginStatus::Failed => "failed",
    }
}

/// Doctor version from a successful `--version` probe: the
/// first stdout line, trimmed. An empty/whitespace-only first
/// line is no version (`null` in `--json`), never `""`.
fn doctor_version(stdout: &[u8]) -> Option<String> {
    let version = String::from_utf8_lossy(stdout)
        .lines()
        .next()
        .unwrap_or_default()
        .trim()
        .to_string();
    (!version.is_empty()).then_some(version)
}

/// Doctor status for a `--version` probe that exited nonzero:
/// `broken (exit 1)` / `broken (signal 9)`, never the doubled
/// `broken (exit exit status: 1)` ExitStatus's Display gives.
fn doctor_broken_exit(status: std::process::ExitStatus) -> String {
    match status.code() {
        Some(code) => format!("broken (exit {code})"),
        None => {
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                if let Some(signal) = status.signal() {
                    return format!("broken (signal {signal})");
                }
            }
            "broken (exit status unknown)".to_string()
        }
    }
}

/// Rows from a `logs` wire page (`items`). A malformed page
/// or row is a serialization error, never silently dropped
/// rows (`filter_map` hid a corrupt/short page as a shorter
/// history with exit 0).
fn parse_logs_items(
    page: &serde_json::Value,
) -> Result<Vec<agents_core::TimelineItem>, agents_core::AgentsError> {
    let items = page["items"].as_array().ok_or_else(|| {
        agents_core::AgentsError::Other(
            "timeline page is malformed: items is not an array".to_string(),
        )
    })?;
    items
        .iter()
        .map(|item| {
            serde_json::from_value::<agents_core::TimelineItem>(item.clone())
                .map_err(agents_core::AgentsError::Serde)
        })
        .collect()
}

/// `logs` fetch flags, normalized by [`logs_fetch_params`]
/// into the daemon `agent.logs` / MCP `agent_logs` params.
struct LogsFetch<'a> {
    agent_id: &'a str,
    limit: u64,
    after_seq: Option<u64>,
    before_seq: Option<u64>,
    direction: Option<&'a str>,
    cursor: Option<&'a str>,
    epoch: Option<&'a str>,
    retirement_count: Option<u64>,
    whole_turns: bool,
    subagent_id: Option<&'a str>,
}

fn logs_usage(message: impl Into<String>) -> agents_core::AgentsError {
    agents_core::AgentsError::InvalidConfig(message.into())
}

/// Cursor epoch bound shared with the RPC/MCP validators:
/// non-blank, at most 256 bytes.
fn validate_logs_epoch(epoch: &str) -> Result<(), agents_core::AgentsError> {
    if epoch.trim().is_empty() || epoch.len() > 256 {
        return Err(logs_usage(
            "cursor epoch must be a non-empty string of at most 256 bytes",
        ));
    }
    Ok(())
}

/// Parse `--cursor '<json>'`: exactly the RPC/MCP cursor
/// object (`seq` required integer >= 0, optional `epoch` /
/// `retirementCount`; explicit nulls are absent, unknown
/// fields refuse instead of being silently dropped). Every
/// failure is a usage error (exit 2) before routing, so the
/// local and daemon paths refuse the same cursor.
fn parse_logs_cursor(raw: &str) -> Result<serde_json::Value, agents_core::AgentsError> {
    if raw.len() > 4096 {
        return Err(logs_usage("--cursor must be a JSON object within 4 KiB"));
    }
    let object = parse_json_object_arg("--cursor", raw)?;
    for key in object.keys() {
        if !["seq", "epoch", "retirementCount"].contains(&key.as_str()) {
            return Err(logs_usage(format!(
                "--cursor does not accept field '{key}' (seq, epoch, retirementCount)"
            )));
        }
    }
    // i64 cap: the RPC validator reads seq/retirementCount as
    // i64, so a larger value must refuse here too instead of
    // paging locally and failing only when routed.
    let Some(seq) = object
        .get("seq")
        .and_then(serde_json::Value::as_u64)
        .filter(|seq| *seq <= i64::MAX as u64)
    else {
        return Err(logs_usage(
            "--cursor 'seq' is required and must be an integer >= 0",
        ));
    };
    let mut cursor = serde_json::json!({ "seq": seq });
    match object.get("epoch") {
        None | Some(serde_json::Value::Null) => {}
        Some(serde_json::Value::String(epoch)) => {
            validate_logs_epoch(epoch)?;
            cursor["epoch"] = serde_json::json!(epoch);
        }
        Some(_) => {
            return Err(logs_usage(
                "--cursor 'epoch' must be a non-empty string of at most 256 bytes",
            ))
        }
    }
    match object.get("retirementCount") {
        None | Some(serde_json::Value::Null) => {}
        Some(value) => {
            let Some(count) = value.as_u64().filter(|count| *count <= i64::MAX as u64) else {
                return Err(logs_usage(
                    "--cursor 'retirementCount' must be an integer >= 0",
                ));
            };
            cursor["retirementCount"] = serde_json::json!(count);
        }
    }
    Ok(cursor)
}

/// Normalized `agent.logs` params from the `logs` flags —
/// one shape for the routed RPC and the local
/// `fetch_timeline_wire` options (minus `agentId`), so both
/// paths fetch the same page. Direction inference mirrors
/// MCP: a cursor alone pages `after`, `--before-seq` pages
/// `before`, no cursor is `tail`; `tail` refuses any cursor
/// and `after`/`before` require one (the seq flags are the
/// cursor's seq, `--epoch`/`--retirement-count` its other
/// fields).
fn logs_fetch_params(fetch: &LogsFetch<'_>) -> Result<serde_json::Value, agents_core::AgentsError> {
    if fetch.agent_id.is_empty() || fetch.agent_id.len() > 256 {
        return Err(logs_usage("agent id must be 1..=256 bytes"));
    }
    if fetch.limit == 0 || fetch.limit > 1000 {
        return Err(logs_usage("--limit must be between 1 and 1000"));
    }
    if fetch
        .after_seq
        .or(fetch.before_seq)
        .is_some_and(|seq| seq > i64::MAX as u64)
        || fetch
            .retirement_count
            .is_some_and(|count| count > i64::MAX as u64)
    {
        return Err(logs_usage(
            "cursor seq/retirementCount must fit in a signed 64-bit integer",
        ));
    }
    if let Some(epoch) = fetch.epoch {
        validate_logs_epoch(epoch)
            .map_err(|_| logs_usage("--epoch must be a non-empty string of at most 256 bytes"))?;
    }
    let cursor = fetch.cursor.map(parse_logs_cursor).transpose()?;
    let seq_flag = fetch.after_seq.or(fetch.before_seq);
    if cursor.is_some() && seq_flag.is_some() {
        return Err(logs_usage(
            "--cursor conflicts with --after-seq/--before-seq (the cursor carries its seq)",
        ));
    }
    if cursor.is_some() && (fetch.epoch.is_some() || fetch.retirement_count.is_some()) {
        return Err(logs_usage(
            "--cursor conflicts with --epoch/--retirement-count (put them in the cursor JSON)",
        ));
    }
    if seq_flag.is_none() && (fetch.epoch.is_some() || fetch.retirement_count.is_some()) {
        return Err(logs_usage(
            "--epoch/--retirement-count annotate a seq: pass --after-seq or --before-seq (or use --cursor)",
        ));
    }
    let direction = match fetch.direction {
        Some("tail") => {
            if cursor.is_some() || seq_flag.is_some() {
                return Err(logs_usage(
                    "--direction tail takes no --cursor/--after-seq/--before-seq",
                ));
            }
            "tail"
        }
        Some(direction @ ("after" | "before")) => {
            if direction == "after" && fetch.before_seq.is_some() {
                return Err(logs_usage(
                    "--direction after conflicts with --before-seq (use --after-seq or --cursor)",
                ));
            }
            if direction == "before" && fetch.after_seq.is_some() {
                return Err(logs_usage(
                    "--direction before conflicts with --after-seq (use --before-seq or --cursor)",
                ));
            }
            if cursor.is_none() && seq_flag.is_none() {
                return Err(logs_usage(format!(
                    "--direction {direction} requires --cursor or --{direction}-seq"
                )));
            }
            direction
        }
        Some(other) => {
            return Err(logs_usage(format!(
                "--direction must be tail, after, or before, got '{other}'"
            )))
        }
        None if fetch.before_seq.is_some() => "before",
        None if cursor.is_some() || fetch.after_seq.is_some() => "after",
        None => "tail",
    };
    let cursor = cursor.or_else(|| {
        seq_flag.map(|seq| {
            let mut cursor = serde_json::json!({ "seq": seq });
            if let Some(epoch) = fetch.epoch {
                cursor["epoch"] = serde_json::json!(epoch);
            }
            if let Some(count) = fetch.retirement_count {
                cursor["retirementCount"] = serde_json::json!(count);
            }
            cursor
        })
    });
    if let Some(subagent_id) = fetch.subagent_id {
        if subagent_id.is_empty() || subagent_id.len() > 256 {
            return Err(logs_usage("--subagent-id must be 1..=256 bytes"));
        }
    }
    let mut params = serde_json::json!({
        "agentId": fetch.agent_id,
        "direction": direction,
        "limit": fetch.limit,
        "wholeTurns": fetch.whole_turns,
    });
    if let Some(subagent_id) = fetch.subagent_id {
        params["subagentId"] = serde_json::json!(subagent_id);
    }
    if let Some(cursor) = cursor {
        params["cursor"] = cursor;
    }
    Ok(params)
}

/// `logs --json` document: the full daemon `agent.logs` wire
/// payload, projected to the same key set MCP `agent_logs`
/// returns, identically routed and local. Fields a page omits
/// (the JSONL fallback has no `epoch`/`retirementCount`; an
/// older daemon may omit the fetch-page fields) fill `null`,
/// the page booleans `false`, and the arrays `[]` — transport
/// keys (`requestId`) never leak. A present-but-malformed
/// array field is an error, never a silently emptied page.
fn logs_page_payload(
    agent_id: &str,
    page: &serde_json::Value,
) -> Result<serde_json::Value, agents_core::AgentsError> {
    if !page.is_object() {
        return Err(agents_core::AgentsError::Other(
            "timeline page is malformed: not an object".to_string(),
        ));
    }
    for key in ["items", "rows", "retirements"] {
        if let Some(value) = page.get(key) {
            if !value.is_array() {
                return Err(agents_core::AgentsError::Other(format!(
                    "timeline page is malformed: {key} is not an array"
                )));
            }
        }
    }
    // Rows the human renderer would print must parse, on the
    // --json path too: a corrupt page is not a short history.
    if page.get("items").is_some() {
        parse_logs_items(page)?;
    }
    let array_or_empty = |key: &str| {
        page.get(key)
            .filter(|value| value.is_array())
            .cloned()
            .unwrap_or_else(|| serde_json::json!([]))
    };
    let bool_or_false = |key: &str| {
        page.get(key)
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
    };
    let value_or_null = |key: &str| page.get(key).cloned().unwrap_or(serde_json::Value::Null);
    Ok(serde_json::json!({
        "agentId": page["agentId"].as_str().filter(|id| !id.is_empty()).unwrap_or(agent_id),
        "subagentId": value_or_null("subagentId"),
        "items": array_or_empty("items"),
        "rows": array_or_empty("rows"),
        "retirements": array_or_empty("retirements"),
        "epoch": value_or_null("epoch"),
        "direction": value_or_null("direction"),
        "reset": bool_or_false("reset"),
        "staleCursor": bool_or_false("staleCursor"),
        "gap": bool_or_false("gap"),
        "window": value_or_null("window"),
        "hasOlder": bool_or_false("hasOlder"),
        "hasNewer": bool_or_false("hasNewer"),
        "startSeq": value_or_null("startSeq"),
        "endSeq": value_or_null("endSeq"),
        "retirementCount": value_or_null("retirementCount"),
    }))
}

/// `status --json` document. `home` is a lossy string: a
/// non-UTF-8 home is a valid path honored byte-for-byte
/// everywhere else, but serializing the raw `PathBuf` fails
/// (and `json!` would panic) -- the JSON surface shows the
/// replacement-character spelling, like human output.
fn status_json(
    home: &std::path::Path,
    agents: usize,
    running: usize,
    providers: &[String],
    daemon: &DaemonStatus,
) -> serde_json::Value {
    serde_json::json!({
        "home": home.to_string_lossy(),
        "agents": agents,
        "running": running,
        "providers": providers,
        "daemon": {
            "running": daemon.running,
            "listen": daemon.listen,
        },
    })
}

/// Shell completion script for `agents`, generated from the
/// clap tree so it can never drift from the real commands
/// (aliases included). Static output: no home, no daemon.
fn print_completion(shell: clap_complete::Shell) {
    let mut command = Cli::command();
    let mut script = Vec::new();
    clap_complete::generate(shell, &mut command, "agents", &mut script);
    write_stdout(&String::from_utf8_lossy(&script));
}

/// The completion request in a parsed command, if any:
/// answered in `main` before home/daemon-URL resolution,
/// like help — a bad `$AGENTS_CORE_HOME` or
/// `$AGENTS_DAEMON_URL` must not break generating a script
/// that reads neither.
fn completion_shell(command: &Option<Commands>) -> Option<clap_complete::Shell> {
    match command {
        Some(Commands::Completion { shell }) => Some(*shell),
        _ => None,
    }
}

/// Bare `forge` / `forge <name>` help, printed before any
/// daemon-URL validation: help is the successful outcome
/// (exit 0), like every other bare/group command clap
/// answers at parse time -- a bad `$AGENTS_DAEMON_URL` must
/// not turn it into an `invalid_config` error.
fn is_bare_forge(command: &Option<Commands>) -> bool {
    matches!(command, Some(Commands::Forge { command: None, .. }))
}

fn print_forge_help() {
    use clap::CommandFactory;
    let mut cmd = Cli::command();
    let _ = cmd.find_subcommand_mut("forge").map(|c| c.print_help());
    outln!();
}

/// Exit for a synchronously settled turn riding a switch /
/// queue-promote receipt or daemon payload: canceled is 130, a
/// settled error is 1, anything else (including still-queued,
/// where the result is an earlier drain's) is success.
fn settled_exit(queued: bool, canceled: bool, error: Option<&str>) -> Option<i32> {
    if queued {
        return None;
    }
    if canceled {
        return Some(130);
    }
    if error.is_some() {
        return Some(1);
    }
    None
}

/// Same, from a daemon payload's `queued`/`canceled`/`error`.
fn payload_settled_exit(payload: &serde_json::Value) -> Option<i32> {
    settled_exit(
        payload["queued"].as_bool().unwrap_or(false),
        payload["canceled"].as_bool().unwrap_or(false),
        payload["error"].as_str(),
    )
}

/// Did argv ask for `--json` before the `--` terminator?
/// Clap has not parsed yet when a usage error surfaces, so
/// `--json` usage errors need this pre-scan to answer with
/// one JSON document instead of clap's text. Tokens after
/// `--` are positional data (a prompt literally reading
/// `--json`), never the flag. `--json=<value>` counts as
/// asking: it is a usage error (the flag takes no value),
/// and the caller still expects the JSON error surface.
fn argv_requests_json(args: impl IntoIterator<Item = std::ffi::OsString>) -> bool {
    for arg in args {
        if arg == "--" {
            return false;
        }
        if arg == "--json" || arg.to_str().is_some_and(|arg| arg.starts_with("--json=")) {
            return true;
        }
    }
    false
}

/// Commands that spawn a child process and may write to its
/// stdin: provider turns (`run`/`create`/`switch`/`fork`/
/// `rewind`), mode/model catalog fetches and live-session
/// writes, forge CLIs, workspace git, host ssh/probe,
/// provider probes, plugins, and the daemon. These re-ignore
/// SIGPIPE (see `main`) so child death is an EPIPE error,
/// never exit 141.
fn command_spawns_children(command: &Commands) -> bool {
    matches!(
        command,
        Commands::Run { .. }
            | Commands::Create { .. }
            | Commands::Switch { .. }
            | Commands::Fork { .. }
            | Commands::Rewind { .. }
            | Commands::Mode { .. }
            | Commands::Model { .. }
            | Commands::Forge { .. }
            | Commands::Workspace(_)
            | Commands::Host(_)
            | Commands::Provider(_)
            | Commands::Plugin(_)
            | Commands::Daemon(_)
    )
}

#[tokio::main]
async fn main() {
    // Rust ignores SIGPIPE: `agents ls | head` panicked with
    // "failed printing to stdout: Broken pipe" (dogfood
    // 2026-12-13). Restore the default disposition so the CLI
    // dies quietly like other Unix tools.
    #[cfg(unix)]
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => {
            // Help/version are the documented exception to
            // `--json`: they print their text and exit 0 even
            // when `--json` is present (docs/cli.md). Bare/group
            // commands print help as a successful outcome too
            // (clap reports it as an error kind with exit 2 on
            // stderr by default).
            match error.kind() {
                clap::error::ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand => {
                    write_stdout(&display_text(&error.to_string()));
                    return;
                }
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion => {
                    write_stdout(&display_text(&error.render().to_string()));
                    return;
                }
                _ => {}
            }
            if argv_requests_json(std::env::args_os().skip(1)) {
                // One JSON document on stdout, exit 2 — the
                // same error surface as every other `--json`
                // failure, never clap text on stderr.
                outln!(
                    "{}",
                    serde_json::json!({
                        "error": error.render().to_string().trim(),
                        "code": "usage",
                    })
                );
                std::process::exit(2);
            }
            // Clap echoes the offending argv token; sanitize
            // before it reaches the terminal.
            eprint!("{}", display_text(&error.render().to_string()));
            std::process::exit(error.exit_code());
        }
    };
    // Child-spawning commands write to child stdin (provider,
    // plugin, git, forge CLI, ssh): a child that dies mid-write
    // must surface as an EPIPE error document, not kill the CLI
    // with SIGPIPE (exit 141). Read-only commands keep SIG_DFL
    // so `agents ls | head` still dies quietly.
    #[cfg(unix)]
    if cli.command.as_ref().is_some_and(command_spawns_children) {
        unsafe {
            libc::signal(libc::SIGPIPE, libc::SIG_IGN);
        }
    }
    if cli.command.is_none() {
        // `agents` / `agents --home <dir>` with no subcommand:
        // help is the successful outcome, not a usage error.
        let _ = Cli::command().print_help();
        outln!();
        return;
    }
    if let Some(shell) = completion_shell(&cli.command) {
        print_completion(shell);
        return;
    }
    let json_mode = cli.json;
    let home = match CoreConfig::resolve_home_arg(cli.home.clone()) {
        Ok(home) => home,
        Err(message) => {
            if json_mode {
                outln!(
                    "{}",
                    serde_json::json!({ "error": message, "code": agents_core::INVALID_CONFIG_CLI_ALIAS })
                );
            } else {
                eprintln!("agents: error: {}", display_text(&message));
            }
            std::process::exit(2);
        }
    };
    if let Err(e) = run(cli, home).await {
        let (code, exit) = error_code_exit(&e);
        if json_mode {
            outln!(
                "{}",
                serde_json::json!({ "error": e.to_string(), "code": code })
            );
        } else {
            eprintln!("agents: error: {}", display_text(&e.to_string()));
        }
        std::process::exit(exit);
    }
}

/// Expected routing class per leaf command (docs/cli.md
/// Routing): the table lives beside the dispatch below so a
/// change that moves a command between `routed()` /
/// daemon-required / in-process updates it in the same diff;
/// `cli_doc_tests` fails if docs/cli.md's table diverges from
/// this one (or from the clap tree).
#[cfg(test)]
const EXPECTED_ROUTING: &[(&str, &str)] = &[
    ("archive", "daemon if it holds home"),
    ("attention acknowledge", "daemon if it holds home"),
    ("completion", "in-process"),
    ("create", "daemon if it holds home"),
    ("daemon config get", "daemon if it holds home"),
    ("daemon config update", "daemon if it holds home"),
    ("daemon pair", "in-process"),
    ("daemon password clear", "daemon if it holds home"),
    ("daemon password set", "daemon if it holds home"),
    ("daemon principals", "in-process"),
    ("daemon revoke", "in-process"),
    ("daemon start", "in-process"),
    ("daemon stop", "in-process"),
    ("delete", "daemon if it holds home"),
    ("detach", "daemon if it holds home"),
    ("forge issue close", "in-process"),
    ("forge issue create", "in-process"),
    ("forge pr checkout", "in-process"),
    ("forge pr facts", "in-process"),
    ("forge pr merge", "in-process"),
    ("forge pr poll", "in-process"),
    ("forge pr view", "in-process"),
    ("fork", "daemon if it holds home"),
    ("host add", "daemon if it holds home"),
    ("host ls", "in-process"),
    ("host probe", "daemon if it holds home"),
    ("host remove", "daemon if it holds home"),
    ("host update", "daemon if it holds home"),
    ("inspect", "in-process"),
    ("logs", "daemon if it holds home"),
    ("ls", "in-process"),
    ("metadata", "daemon if it holds home"),
    ("mode", "daemon if it holds home"),
    ("model", "daemon if it holds home"),
    ("permission respond", "daemon required"),
    ("plugin call", "daemon if it holds home"),
    ("plugin init", "in-process"),
    ("plugin logs", "daemon required"),
    ("plugin ls", "daemon if it holds home"),
    ("plugin provider catalog", "daemon if it holds home"),
    ("plugin provider session-run", "daemon if it holds home"),
    ("plugin provider status", "daemon if it holds home"),
    ("plugin reload", "daemon required"),
    ("plugin restart", "daemon required"),
    ("plugin settings get", "daemon if it holds home"),
    ("plugin settings set", "daemon if it holds home"),
    ("plugin stop", "daemon required"),
    ("plugin tunnel close", "daemon required"),
    ("plugin tunnel open", "daemon required"),
    ("plugin tunnel status", "daemon required"),
    ("plugin usage check", "daemon if it holds home"),
    ("plugin usage reports", "daemon if it holds home"),
    ("plugin validate", "in-process"),
    ("plugin worktree create", "daemon if it holds home"),
    ("plugin worktree remove", "daemon if it holds home"),
    ("plugin worktree restore", "daemon if it holds home"),
    ("provider catalog", "in-process"),
    ("provider doctor", "in-process"),
    ("provider ls", "in-process"),
    ("queue list", "daemon required"),
    ("queue promote", "daemon required"),
    ("queue withdraw", "daemon required"),
    ("rewind", "daemon if it holds home"),
    ("run", "daemon if it holds home"),
    ("schedule create", "in-process"),
    ("schedule delete", "in-process"),
    ("schedule ls", "in-process"),
    ("schedule pause", "in-process"),
    ("schedule resume", "in-process"),
    ("schedule update", "in-process"),
    ("skills import-legacy", "in-process"),
    ("skills reconcile", "in-process"),
    ("skills select", "in-process"),
    ("skills status", "in-process"),
    ("skills uninstall", "in-process"),
    ("status", "in-process"),
    ("stop", "daemon if it holds home"),
    ("switch", "daemon if it holds home"),
    ("wait", "in-process"),
    ("workspace archive", "daemon if it holds home"),
    ("workspace create", "daemon if it holds home"),
    ("workspace inspect", "in-process"),
    ("workspace labels create", "daemon if it holds home"),
    ("workspace labels delete", "daemon if it holds home"),
    ("workspace labels ls", "in-process"),
    ("workspace labels set", "daemon if it holds home"),
    ("workspace labels update", "daemon if it holds home"),
    ("workspace ls", "in-process"),
    ("workspace metadata", "daemon if it holds home"),
    ("workspace pin", "daemon if it holds home"),
    ("workspace restore", "daemon if it holds home"),
    ("workspace run-script", "daemon if it holds home"),
    ("workspace status", "daemon if it holds home"),
    ("workspace title", "daemon if it holds home"),
    ("workspace unpin", "daemon if it holds home"),
];

async fn run(cli: Cli, home: PathBuf) -> Result<(), agents_core::AgentsError> {
    let json_mode = cli.json;
    // Bare forge help before daemon-URL validation (see
    // `print_forge_help`); a real forge command still gets
    // the startup validation every command gets.
    if is_bare_forge(&cli.command) {
        print_forge_help();
        return Ok(());
    }
    let daemon_url = resolve_daemon_url(&home, cli.daemon_url.clone())?;
    match cli.command.expect("checked in main") {
        Commands::Run {
            prompt,
            provider,
            cwd,
            model,
            mode,
            thinking,
            provider_options,
            feature_values,
            title,
            workspace_id,
            background,
            auto_archive,
            notify_on_finish,
            no_notify_on_finish,
            system_prompt,
            mcp_servers,
            detach,
            agent_id,
            worker,
        } => {
            let notify_on_finish = notify_on_finish_flag(notify_on_finish, no_notify_on_finish);
            if let Some(worker_id) = worker {
                // Prompt arrives on stdin (see detach spawn): argv
                // is world-readable via `ps`, prompts are not.
                let prompt = if prompt == "-" {
                    read_worker_prompt(
                        std::io::stdin(),
                        agents_core::line_reader::MAX_STDIO_LINE_BYTES,
                    )?
                } else {
                    prompt
                };
                return run_worker(home, worker_id, prompt).await;
            }
            // Blank prompt is invalid_config (exit 2) before
            // any side effect: without this, `run` created the
            // agent (locally or via the daemon) and only then
            // failed in run_agent, leaving an orphan behind.
            agents_core::validate_prompt(&prompt)?;
            // New-agent flags parse/validate before routing:
            // bad JSON or a blank workspace id is exit 2 with
            // no agent created, local and routed alike.
            validate_workspace_id(&workspace_id)?;
            let provider_options = parse_create_provider_options(provider_options, feature_values)?;
            let mcp_servers = parse_mcp_servers_flag(mcp_servers)?;
            // Absolutize relative --cwd against the CLI
            // caller's cwd before routing (workspace create
            // parity): the daemon would otherwise store "."
            // or resolve it against its own cwd.
            let cwd = agents_core::canonical_workspace_path(&cwd);
            if daemon_holds_home(&home) {
                // Live session/queue belong to the daemon: create
                // + run/prompt there, never a second session here.
                // A new agent gets notifyOnFinish at creation
                // (below); an existing one gets it on the
                // prompt/run itself (prompt-follow-up parity).
                let existing_agent = agent_id.is_some();
                let agent_id = match agent_id {
                    Some(id) => id,
                    None => {
                        let payload = routed_required(
                            &home,
                            &daemon_url,
                            "agent.create",
                            serde_json::json!({"provider": provider, "cwd": cwd,
                                "model": model, "modeId": mode, "thinkingOptionId": thinking,
                                "title": title, "workspaceId": workspace_id,
                                "background": background.then_some(true),
                                "autoArchive": auto_archive.then_some(true),
                                "notifyOnFinish": notify_on_finish,
                                "systemPrompt": system_prompt,
                                "mcpServers": mcp_servers.clone(),
                                "providerOptions": provider_options.clone()}),
                            40,
                        )
                        .await?;
                        payload["agent"]["id"]
                            .as_str()
                            .unwrap_or_default()
                            .to_string()
                    }
                };
                if detach {
                    let payload = routed_required(
                        &home,
                        &daemon_url,
                        "agent.prompt",
                        serde_json::json!({"agentId": agent_id, "prompt": prompt,
                            "notifyOnFinish": existing_agent.then_some(notify_on_finish).flatten()}),
                        40,
                    )
                    .await?;
                    // Admission guidance from the daemon receipt
                    // (docs/agent-lifecycle.md); null/absent on an
                    // older daemon.
                    let guidance = payload["guidance"].as_str();
                    if json_mode {
                        outln!(
                            "{}",
                            serde_json::json!({"agentId": agent_id, "pid": null, "detached": true,
                                "messageId": payload["messageId"], "status": payload["status"],
                                "behavior": payload["behavior"], "guidance": guidance})
                        );
                    } else {
                        if let Some(guidance) = guidance {
                            outln!("{}", display_text(guidance));
                        }
                        outln!(
                            "agent {} running in background (daemon)",
                            display_field(&agent_id)
                        );
                        outln!(
                            "agents logs {}   # follow the timeline",
                            display_field(&agent_id)
                        );
                        outln!("agents stop {}   # stop it", display_field(&agent_id));
                    }
                    return Ok(());
                }
                let payload = routed_required(
                    &home,
                    &daemon_url,
                    "agent.run",
                    serde_json::json!({"agentId": agent_id, "prompt": prompt,
                        "notifyOnFinish": existing_agent.then_some(notify_on_finish).flatten()}),
                    3600,
                )
                .await?;
                if json_mode {
                    print_json(
                        true,
                        &serde_json::json!({"agentId": agent_id,
                        "finalText": payload["finalText"], "canceled": payload["canceled"],
                        "error": payload["error"], "code": payload["code"],
                        "usage": payload["usage"]}),
                    );
                } else {
                    if let Some(t) = payload["finalText"].as_str().filter(|t| !t.is_empty()) {
                        outln!("{}", display_text(t));
                    }
                    if payload["canceled"].as_bool() == Some(true) {
                        outln!("(turn canceled)");
                    }
                    if let Some(e) = payload["error"].as_str() {
                        eprintln!("agents: error: {}", display_text(e));
                    }
                }
                if payload["canceled"].as_bool() == Some(true) {
                    std::process::exit(130);
                }
                // A turn that settled in error is not a successful
                // run, even though agent.run answered normally.
                if payload["error"].as_str().is_some() {
                    std::process::exit(1);
                }
                return Ok(());
            }
            let core = build_core(home.clone(), StartMode::Secondary).await?;
            let agent_id_was_existing = agent_id.is_some();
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
                            thinking_option_id: thinking,
                            title,
                            workspace_id,
                            background: background.then_some(true),
                            auto_archive: auto_archive.then_some(true),
                            notify_on_finish,
                            system_prompt,
                            mcp_servers,
                            provider_options,
                            ..Default::default()
                        })
                        .await?;
                    record.id
                }
            };
            // Existing agent (--agent-id): persist the notify
            // setting before the turn, like a prompt follow-up.
            // A new agent already carries it from creation.
            // Archived/unknown refuses before any mutation.
            if agent_id_was_existing {
                if let Some(notify) = notify_on_finish {
                    core.require_agent_not_archived(&agent_id).await?;
                    core.set_notify_on_finish(&agent_id, notify).await?;
                }
            }
            if detach {
                // Preflight before spawning: the worker's stdio
                // is discarded and it claims the pid file before
                // `run_agent` refuses an unknown/archived agent,
                // so detach reported `detached: true` success for
                // a worker that immediately died. Refuse here
                // with the foreground taxonomy (`agent_not_found`
                // exit 3, `agent_archived` exit 1) and no worker
                // or pid file at all.
                core.require_agent_not_archived(&agent_id).await?;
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
                // The worker claims the pid file itself (flock,
                // refuse-double); the parent must not write it —
                // an overwrite here is how two detached workers
                // for one agent used to both run. Wait briefly
                // for the claim so `stop` right after detach
                // finds it, and so a refused double-detach is an
                // error here instead of a silent no-op worker.
                if let Some(pid_file) = worker_pid_file(&home, &agent_id) {
                    for _ in 0..100 {
                        let claimed = agents_core::read_to_string_capped(&pid_file, 4096)
                            .ok()
                            .and_then(|text| parse_worker_pid(&text))
                            == Some(pid);
                        if claimed {
                            break;
                        }
                        if let Ok(Some(status)) = child.try_wait() {
                            // Exit 0 before the claim was
                            // observed is a fast turn that
                            // claimed, ran, released the pid
                            // file, and finished between polls
                            // (mock/fast providers) — success,
                            // not a refused double-detach. Only
                            // a nonzero exit is a refusal/failure.
                            if status.success() {
                                break;
                            }
                            return Err(agents_core::AgentsError::Other(format!(
                                "detached worker exited before claiming {agent_id} (status {status}); another worker may already be running"
                            )));
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    }
                }
                // Detach: do not wait.
                drop(child);
                if json_mode {
                    outln!(
                        "{}",
                        serde_json::json!({ "agentId": agent_id, "pid": pid, "detached": true })
                    );
                } else {
                    outln!(
                        "agent {} running in background (pid {pid})",
                        display_field(&agent_id)
                    );
                    outln!(
                        "agents logs {}   # follow the timeline",
                        display_field(&agent_id)
                    );
                    outln!("agents stop {}   # stop it", display_field(&agent_id));
                }
                return Ok(());
            }
            // Foreground: stream assistant text as it arrives.
            // In --json mode stdout must carry only the JSON result,
            // so the stream echo is suppressed entirely (dogfood
            // 2026-12-13: `stored{...}` polluted the JSON).
            let done = Arc::new(AtomicBool::new(false));
            let mut sub = core.subscribe_agent(agent_id.clone());
            let done2 = done.clone();
            let stream_task = (!json_mode).then(|| {
                tokio::spawn(async move {
                    loop {
                        if done2.load(Ordering::SeqCst) {
                            break;
                        }
                        match tokio::time::timeout(Duration::from_millis(200), sub.recv()).await {
                            Ok(Ok(CoreEvent::AgentStream { event, .. })) => {
                                if let agents_core::AgentStreamEvent::Timeline { item, .. } = event
                                {
                                    if let TimelineKind::AssistantMessage { text, .. } = &item.kind
                                    {
                                        write_stdout(&display_text(text));
                                    }
                                }
                            }
                            Ok(Ok(_)) => {}
                            Ok(Err(_)) => break,
                            Err(_) => continue,
                        }
                    }
                })
            });
            let result = core.run_agent(&agent_id, &prompt).await;
            done.store(true, Ordering::SeqCst);
            if let Some(stream_task) = stream_task {
                let _ = stream_task.await;
            }
            match result {
                Ok(r) => {
                    if !json_mode {
                        outln!();
                        if r.canceled {
                            outln!("(turn canceled)");
                        }
                        if let Some(e) = &r.error {
                            eprintln!("agents: error: {}", display_text(&e.to_string()));
                        }
                    } else {
                        print_json(
                            true,
                            &serde_json::json!({
                                "agentId": agent_id,
                                "finalText": r.final_text,
                                "canceled": r.canceled,
                                "error": r.error,
                                "code": r.code,
                                "usage": r.usage,
                            }),
                        );
                    }
                    if r.canceled {
                        std::process::exit(130);
                    }
                    // A turn that settled in error is not a
                    // successful run, even though run_agent
                    // returned Ok with the settled result.
                    if r.error.is_some() {
                        std::process::exit(1);
                    }
                    Ok(())
                }
                // Session-open provider failure (bad model,
                // missing provider binary): the core settled
                // the agent in `error`; present the same
                // settled shape as a turn-stage failure and
                // the routed path, not a bare `provider_error`
                // document without the agent id.
                Err(
                    e @ (agents_core::AgentsError::Provider { .. }
                    | agents_core::AgentsError::ProviderUnavailable(_)
                    | agents_core::AgentsError::StaleSessionHandle { .. }),
                ) => {
                    if json_mode {
                        print_json(
                            true,
                            &serde_json::json!({
                                "agentId": agent_id,
                                "finalText": "",
                                "canceled": false,
                                "error": e.to_string(),
                                "code": "turn_failed",
                                "usage": null,
                            }),
                        );
                    } else {
                        eprintln!("agents: error: {}", display_text(&e.to_string()));
                    }
                    std::process::exit(1);
                }
                Err(e) => Err(e),
            }
        }
        Commands::Create {
            provider,
            cwd,
            model,
            mode,
            thinking,
            title,
            provider_options,
            feature_values,
            workspace_id,
            background,
            auto_archive,
            notify_on_finish,
            no_notify_on_finish,
            idempotency_key,
            system_prompt,
            mcp_servers,
        } => {
            let notify_on_finish = notify_on_finish_flag(notify_on_finish, no_notify_on_finish);
            // Parse/validate before routing (see `run`).
            validate_workspace_id(&workspace_id)?;
            let provider_options = parse_create_provider_options(provider_options, feature_values)?;
            let mcp_servers = parse_mcp_servers_flag(mcp_servers)?;
            let cwd = agents_core::canonical_workspace_path(&cwd);
            if let Some(payload) = routed(
                &home,
                &daemon_url,
                "agent.create",
                serde_json::json!({"provider": provider, "cwd": cwd, "model": model,
                    "modeId": mode, "thinkingOptionId": thinking, "title": title,
                    "workspaceId": workspace_id,
                    "background": background.then_some(true),
                    "autoArchive": auto_archive.then_some(true),
                    "notifyOnFinish": notify_on_finish,
                    "idempotencyKey": idempotency_key,
                    "systemPrompt": system_prompt,
                    "mcpServers": mcp_servers.clone(),
                    "providerOptions": provider_options.clone()}),
                40,
            )
            .await?
            {
                let agent = &payload["agent"];
                if json_mode {
                    print_json(true, agent);
                } else {
                    outln!(
                        "{}  {}  {}",
                        display_field(agent["id"].as_str().unwrap_or_default()),
                        display_field(agent["provider"].as_str().unwrap_or_default()),
                        display_field(agent["cwd"].as_str().unwrap_or_default())
                    );
                }
                return Ok(());
            }
            let core = build_core(home, StartMode::Secondary).await?;
            let config = AgentSessionConfig {
                provider,
                cwd,
                model,
                mode_id: mode,
                thinking_option_id: thinking,
                title,
                workspace_id,
                background: background.then_some(true),
                auto_archive: auto_archive.then_some(true),
                notify_on_finish,
                system_prompt,
                mcp_servers,
                provider_options,
                ..Default::default()
            };
            let record = match &idempotency_key {
                Some(key) => core.create_agent_idempotent(config, key).await?.0,
                None => core.agents().create(config).await?,
            };
            if json_mode {
                print_json(true, &agents_core::agent_record_wire_json(&record));
            } else {
                outln!(
                    "{}  {}  {}",
                    display_field(&record.id),
                    display_field(&record.provider),
                    display_field(&record.cwd)
                );
            }
            Ok(())
        }
        Commands::Ls { all, background } => {
            let core = build_core(home, StartMode::ReadOnly).await?;
            let agents = core.list_snapshots_async(all, background).await;
            if json_mode {
                let rows: Vec<_> = agents.iter().map(agents_core::agent_wire_json).collect();
                print_json(true, &rows);
            } else if agents.is_empty() {
                outln!("No agents. Run `agents run \"Fix the failing test\"` to create one.");
            } else {
                for snap in agents {
                    let r = &snap.record;
                    let archived = if r.is_archived() { " [archived]" } else { "" };
                    outln!(
                        "{:<36}  {:<10}  {:<12}  {}{}",
                        display_field(&r.id),
                        display_field(&r.provider),
                        display_field(&r.last_status.to_string()),
                        display_field(r.title.as_deref().unwrap_or(&r.cwd)),
                        archived
                    );
                }
            }
            Ok(())
        }
        Commands::Logs {
            agent_id,
            limit,
            after_seq,
            before_seq,
            direction,
            cursor,
            epoch,
            retirement_count,
            whole_turns,
            subagent_id,
        } => {
            // Validate + normalize before routing: a malformed
            // cursor/direction is the same usage error (exit 2)
            // with or without a daemon, and both paths fetch
            // with identical params.
            let params = logs_fetch_params(&LogsFetch {
                agent_id: &agent_id,
                limit,
                after_seq,
                before_seq,
                direction: direction.as_deref(),
                cursor: cursor.as_deref(),
                epoch: epoch.as_deref(),
                retirement_count,
                whole_turns,
                subagent_id: subagent_id.as_deref(),
            })?;
            // Routed when the daemon holds the home (its page
            // is authoritative for the live timeline and an
            // unreachable daemon fails closed); otherwise the
            // read-only local core answers the same wire fetch.
            let page = match routed(&home, &daemon_url, "agent.logs", params.clone(), 40).await? {
                Some(payload) => payload,
                None => {
                    let core = build_core(home, StartMode::ReadOnly).await?;
                    if core.snapshot_async(&agent_id).await.is_none() {
                        return Err(agents_core::AgentsError::AgentNotFound(agent_id));
                    }
                    let mut options = params;
                    let subagent_id = options
                        .get("subagentId")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string);
                    if let Some(object) = options.as_object_mut() {
                        object.remove("agentId");
                        object.remove("subagentId");
                    }
                    let mut page = core
                        .fetch_timeline_wire_scoped(&agent_id, subagent_id.as_deref(), options)
                        .await;
                    if let Some(subagent_id) = &subagent_id {
                        page["subagentId"] = serde_json::json!(subagent_id);
                    }
                    page
                }
            };
            let payload = logs_page_payload(&agent_id, &page)?;
            if json_mode {
                print_json(true, &payload);
                return Ok(());
            }
            if payload["reset"] == serde_json::json!(true) {
                let why = match (
                    payload["staleCursor"] == serde_json::json!(true),
                    payload["gap"] == serde_json::json!(true),
                ) {
                    (true, true) => "stale cursor, gap",
                    (true, false) => "stale cursor",
                    (false, true) => "gap",
                    (false, false) => "cursor reset",
                };
                outln!("(cursor reset: {why}; showing the most recent rows)");
            }
            let rows = parse_logs_items(&payload)?;
            if rows.is_empty() {
                outln!("No timeline rows for {}.", display_field(&agent_id));
            } else {
                for row in rows {
                    let text = match &row.kind {
                        TimelineKind::UserMessage { text, .. } => format!("you: {text}"),
                        TimelineKind::AssistantMessage { text, .. } => text.to_string(),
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
                        TimelineKind::ProviderSwitch {
                            from_provider,
                            to_provider,
                            ..
                        } => format!("(switched provider: {from_provider} -> {to_provider})"),
                    };
                    outln!(
                        "[{} seq={}] {}",
                        row.timestamp.to_rfc3339(),
                        row.seq,
                        display_text(&text)
                    );
                }
            }
            Ok(())
        }
        Commands::Stop { agent_id } => {
            if let Some(payload) = routed(
                &home,
                &daemon_url,
                "agent.stop",
                serde_json::json!({"agentId": agent_id}),
                40,
            )
            .await?
            {
                let interrupted = payload["interrupted"].as_bool() == Some(true);
                if json_mode {
                    outln!("{}", stop_json(&agent_id, interrupted, false, None));
                } else if interrupted {
                    outln!("interrupted agent {}", display_field(&agent_id));
                } else {
                    outln!("agent {} is not running", display_field(&agent_id));
                }
                return Ok(());
            }
            // Detached worker: signal it by pid file, after
            // validating the id, the pid, and (on Linux) that the
            // pid is still this agent's worker.
            let pid_file = worker_pid_file(&home, &agent_id);
            if let Some(pid_file) = pid_file.filter(|path| path.exists()) {
                let pid = agents_core::read_to_string_capped(&pid_file, 4096)
                    .ok()
                    .and_then(|text| parse_worker_pid(&text));
                let Some(pid) = pid.filter(|pid| pid_is_worker(*pid, &agent_id)) else {
                    // A stale pid file is not proof the agent
                    // exists: an unknown id is exit 3
                    // (`agent_not_found`) like every other stop
                    // path, not a stale-file success. The stale
                    // file is reclaimed either way.
                    let core = build_core(home.clone(), StartMode::ReadOnly).await?;
                    let exists = core.snapshot_async(&agent_id).await.is_some();
                    let _ = std::fs::remove_file(&pid_file);
                    if !exists {
                        return Err(agents_core::AgentsError::AgentNotFound(agent_id));
                    }
                    if json_mode {
                        outln!("{}", stop_json(&agent_id, false, true, None));
                    } else {
                        outln!(
                            "stale worker pid file for agent {}; not signalling",
                            display_field(&agent_id)
                        );
                    }
                    return Ok(());
                };
                // Signal directly, never by spawning a bare
                // `kill` resolved through PATH/cwd.
                let signaled = signal_worker(pid);
                if json_mode {
                    outln!("{}", stop_json(&agent_id, signaled, false, Some(pid)));
                } else if signaled {
                    outln!(
                        "stopped worker {pid} for agent {}",
                        display_field(&agent_id)
                    );
                } else {
                    outln!("could not signal worker {pid} (it may already be gone)");
                }
                let _ = std::fs::remove_file(&pid_file);
                if !signaled {
                    std::process::exit(1);
                }
                return Ok(());
            }
            // No worker: try the in-process interrupt path.
            let core = build_core(home, StartMode::Secondary).await?;
            let stopped = core.interrupt_agent(&agent_id).await?;
            if json_mode {
                outln!("{}", stop_json(&agent_id, stopped, false, None));
            } else if stopped {
                outln!("interrupted agent {}", display_field(&agent_id));
            } else {
                outln!("agent {} is not running", display_field(&agent_id));
            }
            Ok(())
        }
        Commands::Archive { agent_id } => {
            if let Some(payload) = routed(
                &home,
                &daemon_url,
                "agent.archive",
                serde_json::json!({"agentId": agent_id}),
                40,
            )
            .await?
            {
                if json_mode {
                    print_json(true, &payload["agent"]);
                } else {
                    outln!("archived {}", display_field(&agent_id));
                }
                return Ok(());
            }
            let core = build_core(home, StartMode::Secondary).await?;
            let record = core.archive_agent(&agent_id).await?;
            if json_mode {
                print_json(true, &agents_core::agent_record_wire_json(&record));
            } else {
                outln!("archived {}", display_field(&record.id));
            }
            Ok(())
        }
        Commands::Switch {
            agent_id,
            provider,
            prompt,
            model,
            mode,
            thinking,
            behavior,
        } => {
            if prompt.trim().is_empty() || provider.trim().is_empty() || agent_id.trim().is_empty()
            {
                return Err(agents_core::AgentsError::InvalidConfig(
                    "switch requires a non-empty agent id, provider, and --prompt".to_string(),
                ));
            }
            if let Some(payload) = routed(
                &home,
                &daemon_url,
                "agent.provider.switch",
                serde_json::json!({"agentId": agent_id, "provider": provider, "prompt": prompt,
                    "model": model, "modeId": mode, "thinkingOptionId": thinking,
                    "activeTurnBehavior": behavior}),
                3600,
            )
            .await?
            {
                if json_mode {
                    print_json(true, &payload);
                } else if payload["queued"].as_bool() == Some(true) {
                    outln!(
                        "provider switch to {} queued for agent {} ({})",
                        display_field(&provider),
                        display_field(&agent_id),
                        display_field(payload["messageId"].as_str().unwrap_or_default())
                    );
                } else {
                    outln!(
                        "agent {} switched to {}",
                        display_field(&agent_id),
                        display_field(&provider)
                    );
                    if let Some(t) = payload["finalText"].as_str().filter(|t| !t.is_empty()) {
                        outln!("{}", display_text(t));
                    }
                    if payload["canceled"].as_bool() == Some(true) {
                        outln!("(turn canceled)");
                    }
                    if let Some(e) = payload["error"].as_str() {
                        eprintln!("agents: error: {}", display_text(e));
                    }
                }
                if let Some(exit) = payload_settled_exit(&payload) {
                    std::process::exit(exit);
                }
                return Ok(());
            }
            let core = build_core(home, StartMode::Secondary).await?;
            let (behavior, promote) = match behavior.as_str() {
                "queue" => (agents_core::ProviderSwitchBehavior::Queue, false),
                "interrupt" => (agents_core::ProviderSwitchBehavior::Direct, true),
                _ => (agents_core::ProviderSwitchBehavior::Direct, false),
            };
            let settings = agents_core::ProviderSwitchSettings {
                model,
                mode_id: mode,
                thinking_option_id: thinking,
            };
            let receipt = core
                .queue_provider_switch(&agent_id, &provider, settings, &prompt, behavior)
                .await?;
            let receipt = if promote && receipt.queued {
                core.promote_provider_switch(&agent_id, &receipt.message_id)
                    .await?
            } else {
                receipt
            };
            if json_mode {
                print_json(
                    true,
                    &serde_json::json!({
                        "agentId": agent_id,
                        "accepted": true,
                        "queued": receipt.queued,
                        "messageId": receipt.message_id,
                        "provider": provider,
                        "finalText": receipt.result.as_ref().map(|r| r.final_text.clone()),
                        "error": receipt.result.as_ref().and_then(|r| r.error.clone()),
                        "code": receipt.result.as_ref().and_then(|r| r.code.clone()),
                        "canceled": receipt.result.as_ref().map(|r| r.canceled).unwrap_or(false),
                    }),
                );
            } else if receipt.queued {
                outln!(
                    "provider switch to {} queued for agent {} ({})",
                    display_field(&provider),
                    display_field(&agent_id),
                    display_field(&receipt.message_id)
                );
            } else {
                outln!(
                    "agent {} switched to {}",
                    display_field(&agent_id),
                    display_field(&provider)
                );
                if let Some(result) = &receipt.result {
                    if !result.final_text.is_empty() {
                        outln!("{}", display_text(&result.final_text));
                    }
                    if result.canceled {
                        outln!("(turn canceled)");
                    }
                    if let Some(e) = &result.error {
                        eprintln!("agents: error: {}", display_text(&e.to_string()));
                    }
                }
            }
            if let Some(exit) = settled_exit(
                receipt.queued,
                receipt.result.as_ref().map(|r| r.canceled).unwrap_or(false),
                receipt.result.as_ref().and_then(|r| r.error.as_deref()),
            ) {
                std::process::exit(exit);
            }
            Ok(())
        }
        Commands::Queue(command) => {
            let (rpc, params, timeout_secs) = match &command {
                QueueCommands::List {
                    agent_id,
                    since_cursor,
                } => (
                    "agent.queue.list",
                    serde_json::json!({ "agentId": agent_id, "sinceCursor": since_cursor }),
                    40,
                ),
                QueueCommands::Withdraw {
                    agent_id,
                    message_id,
                } => (
                    "agent.queue.withdraw",
                    serde_json::json!({ "agentId": agent_id, "messageId": message_id }),
                    40,
                ),
                QueueCommands::Promote {
                    agent_id,
                    message_id,
                    behavior,
                } => (
                    "agent.queue.promote",
                    serde_json::json!({
                        "agentId": agent_id,
                        "messageId": message_id,
                        "activeTurnBehavior": behavior,
                    }),
                    // An interrupt/idle promote dispatches
                    // synchronously and answers when the turn
                    // settles.
                    600,
                ),
            };
            let payload = daemon_client::call_daemon_gated(
                &home,
                &daemon_url,
                rpc,
                params,
                "agentQueueTrack",
                timeout_secs,
            )
            .await?;
            let is_promote = matches!(command, QueueCommands::Promote { .. });
            if json_mode {
                print_json(true, &payload);
            } else {
                match command {
                    QueueCommands::List { agent_id, .. } => {
                        let held = payload["held"].as_bool().unwrap_or(false);
                        let messages = payload["messages"].as_array().cloned().unwrap_or_default();
                        outln!(
                            "agent {} queue: {} message(s){}",
                            display_field(&agent_id),
                            messages.len(),
                            if held { " (held)" } else { "" }
                        );
                        for message in &messages {
                            let switch = message["providerSwitch"]["targetProvider"]
                                .as_str()
                                .map(|target| format!(" switch->{}", display_field(target)))
                                .unwrap_or_default();
                            outln!(
                                "  #{} {} [{}/{}]{} {}",
                                message["seq"].as_u64().unwrap_or(0),
                                display_field(message["messageId"].as_str().unwrap_or_default()),
                                display_field(message["sender"].as_str().unwrap_or_default()),
                                display_field(message["behavior"].as_str().unwrap_or_default()),
                                if message["dispatching"].as_bool() == Some(true) {
                                    " dispatching"
                                } else {
                                    ""
                                },
                                switch,
                            );
                            outln!(
                                "      {}",
                                display_field(message["text"].as_str().unwrap_or_default())
                            );
                        }
                    }
                    QueueCommands::Withdraw { message_id, .. } => {
                        outln!("withdrew queued message {}", display_field(&message_id));
                    }
                    QueueCommands::Promote { message_id, .. } => {
                        if payload["queued"].as_bool() == Some(true) {
                            outln!(
                                "queued message {} still queued ({} could not dispatch now)",
                                display_field(&message_id),
                                display_field(payload["behavior"].as_str().unwrap_or_default())
                            );
                        } else {
                            outln!(
                                "promoted queued message {} ({})",
                                display_field(&message_id),
                                display_field(payload["behavior"].as_str().unwrap_or_default())
                            );
                            if let Some(t) = payload["finalText"].as_str().filter(|t| !t.is_empty())
                            {
                                outln!("{}", display_text(t));
                            }
                            if payload["canceled"].as_bool() == Some(true) {
                                outln!("(turn canceled)");
                            }
                            if let Some(e) = payload["error"].as_str() {
                                eprintln!("agents: error: {}", display_text(e));
                            }
                        }
                    }
                }
            }
            // A promote that dispatched and settled in
            // error/canceled exits 1/130 (payload error/code/
            // canceled), like `run`; still-queued is success.
            if is_promote {
                if let Some(exit) = payload_settled_exit(&payload) {
                    std::process::exit(exit);
                }
            }
            Ok(())
        }
        Commands::Permission(PermissionCommands::Respond {
            agent_id,
            permission_request_id,
            behavior,
            selected_action_id,
            message,
        }) => {
            if behavior == "allow" && message.is_some() {
                return Err(agents_core::AgentsError::InvalidConfig(
                    "--message is a deny message; it cannot accompany --behavior allow".to_string(),
                ));
            }
            let mut response = serde_json::json!({ "behavior": behavior });
            if let Some(id) = &selected_action_id {
                response["selectedActionId"] = serde_json::json!(id);
            }
            if let Some(message) = &message {
                response["message"] = serde_json::json!(message);
            }
            let payload = daemon_client::call_daemon_gated(
                &home,
                &daemon_url,
                "agent.permission.respond",
                serde_json::json!({
                    "agentId": agent_id,
                    "permissionRequestId": permission_request_id,
                    "response": response,
                }),
                "cliAgentRouting",
                40,
            )
            .await
            .map_err(|e| {
                let text = e.to_string();
                if text.starts_with("agent_not_found:") {
                    agents_core::AgentsError::AgentNotFound(agent_id.clone())
                } else if text.starts_with("permission_request_not_found:") {
                    agents_core::AgentsError::PermissionRequestNotFound(
                        permission_request_id.clone(),
                    )
                } else {
                    e
                }
            })?;
            if json_mode {
                print_json(true, &payload);
            } else {
                outln!(
                    "responded {} to permission {} on agent {}",
                    display_field(&behavior),
                    display_field(&permission_request_id),
                    display_field(&agent_id)
                );
            }
            Ok(())
        }
        Commands::Rewind {
            agent_id,
            message_id,
        } => {
            if let Some(payload) = routed(
                &home,
                &daemon_url,
                "agent.timeline.rewind",
                serde_json::json!({"agentId": agent_id, "messageId": message_id}),
                3600,
            )
            .await?
            {
                if json_mode {
                    print_json(true, &payload);
                } else {
                    outln!(
                        "rewound agent {}: {} timeline rows retired",
                        display_field(&agent_id),
                        payload["retired"].as_u64().unwrap_or(0)
                    );
                }
                return Ok(());
            }
            let core = build_core(home, StartMode::Secondary).await?;
            let retired = core.rewind_agent(&agent_id, &message_id).await?;
            if json_mode {
                print_json(
                    true,
                    &serde_json::json!({ "agentId": agent_id, "retired": retired }),
                );
            } else {
                outln!(
                    "rewound agent {}: {retired} timeline rows retired",
                    display_field(&agent_id)
                );
            }
            Ok(())
        }
        Commands::Fork { agent_id, title } => {
            if let Some(payload) = routed(
                &home,
                &daemon_url,
                "agent.fork",
                serde_json::json!({"agentId": agent_id, "title": title}),
                3600,
            )
            .await?
            {
                if json_mode {
                    print_json(
                        true,
                        &serde_json::json!({
                    "agentId": payload["agentId"], "sourceAgentId": agent_id,
                    "agent": payload["agent"]}),
                    );
                } else {
                    outln!(
                        "forked agent {} -> {}",
                        display_field(&agent_id),
                        display_field(payload["agentId"].as_str().unwrap_or_default())
                    );
                }
                return Ok(());
            }
            let core = build_core(home, StartMode::Secondary).await?;
            let forked = core.fork_agent(&agent_id, title).await?;
            if json_mode {
                print_json(
                    true,
                    &serde_json::json!({
                        "agentId": forked.id,
                        "sourceAgentId": agent_id,
                        "agent": agents_core::agent_record_wire_json(&forked),
                    }),
                );
            } else {
                outln!(
                    "forked agent {} -> {}",
                    display_field(&agent_id),
                    display_field(&forked.id)
                );
            }
            Ok(())
        }
        Commands::Delete { agent_id } => {
            if let Some(_payload) = routed(
                &home,
                &daemon_url,
                "agent.delete",
                serde_json::json!({"agentId": agent_id}),
                40,
            )
            .await?
            {
                // One shape on both paths: `{agentId}` (the
                // routed payload, requestId already stripped in
                // daemon_client; rebuilt here so a daemon-side
                // additive field cannot drift the CLI shape).
                if json_mode {
                    print_json(true, &serde_json::json!({ "agentId": agent_id }));
                } else {
                    outln!("deleted {}", display_field(&agent_id));
                }
                return Ok(());
            }
            let core = build_core(home, StartMode::Secondary).await?;
            let record = core.delete_agent(&agent_id).await?;
            if json_mode {
                print_json(true, &serde_json::json!({ "agentId": record.id }));
            } else {
                outln!("deleted {}", display_field(&record.id));
            }
            Ok(())
        }
        Commands::Inspect { agent_id } => {
            let core = build_core(home, StartMode::ReadOnly).await?;
            match core.snapshot_async(&agent_id).await {
                Some(snap) => {
                    if json_mode {
                        print_json(true, &agents_core::agent_wire_json(&snap));
                    } else {
                        let r = &snap.record;
                        outln!("id:         {}", display_field(&r.id));
                        outln!("provider:   {}", display_field(&r.provider));
                        outln!("cwd:        {}", display_field(&r.cwd));
                        outln!("status:     {}", display_field(&r.last_status.to_string()));
                        outln!(
                            "title:      {}",
                            display_field(r.title.as_deref().unwrap_or_default())
                        );
                        outln!("created:    {}", display_field(&r.created_at.to_string()));
                        outln!("updated:    {}", display_field(&r.updated_at.to_string()));
                        outln!(
                            "workspace:  {}",
                            display_field(r.workspace_id.as_deref().unwrap_or_default())
                        );
                        outln!(
                            "parent:     {}",
                            display_field(r.parent_agent_id().unwrap_or("-"))
                        );
                        outln!("children:   {}", snap.children);
                        outln!("pending permissions: {}", snap.pending_permissions);
                        if let Some(e) = &r.last_error {
                            outln!("last error: {}", display_text(e));
                        }
                    }
                    Ok(())
                }
                None => Err(agents_core::AgentsError::AgentNotFound(agent_id)),
            }
        }
        Commands::Mode { agent_id, mode_id } => {
            // Blank mode is exit 2 before routing (daemon
            // `agent.mode.set` requires a non-empty modeId;
            // the core refuses the same locally).
            if mode_id.trim().is_empty() {
                return Err(agents_core::AgentsError::InvalidConfig(
                    "mode requires a non-empty mode id".into(),
                ));
            }
            let (local_agent_id, local_mode_id) = (agent_id.clone(), mode_id.clone());
            let payload = routed_or_local_agent_payload(
                &home,
                &daemon_url,
                "agent.mode.set",
                serde_json::json!({"agentId": &agent_id, "modeId": &mode_id}),
                // A live apply or an offline catalog fetch can
                // spawn/wait on the provider; 40s (the flock
                // class) cut that off as a CLI timeout with
                // the outcome unknown.
                90,
                "agent_lifecycle_failed",
                |core| async move {
                    core.set_mode(&local_agent_id, &local_mode_id).await?;
                    Ok(agent_snapshot_payload(
                        &core,
                        &local_agent_id,
                        serde_json::json!({ "agentId": local_agent_id }),
                    )
                    .await)
                },
            )
            .await?;
            if json_mode {
                print_json(true, &payload);
            } else {
                outln!(
                    "agent {} mode {}",
                    display_field(&agent_id),
                    display_field(&mode_id)
                );
            }
            Ok(())
        }
        Commands::Model {
            agent_id,
            model_id,
            clear,
        } => {
            // Exactly one of <model-id>/--clear, validated
            // before routing: omission is never the daemon's
            // null-clear by accident, and a blank id is exit
            // 2 on both paths.
            let model_id = match (model_id, clear) {
                (Some(model), false) if !model.trim().is_empty() => Some(model),
                (None, true) => None,
                (Some(_), false) => {
                    return Err(agents_core::AgentsError::InvalidConfig(
                        "model requires a non-empty model id (or --clear)".into(),
                    ));
                }
                _ => {
                    return Err(agents_core::AgentsError::InvalidConfig(
                        "model requires a model id or --clear".into(),
                    ));
                }
            };
            let (local_agent_id, local_model_id) = (agent_id.clone(), model_id.clone());
            let payload = routed_or_local_agent_payload(
                &home,
                &daemon_url,
                "agent.model.set",
                serde_json::json!({"agentId": &agent_id, "modelId": &model_id}),
                90,
                "agent_lifecycle_failed",
                |core| async move {
                    core.set_model(&local_agent_id, local_model_id.as_deref())
                        .await?;
                    Ok(agent_snapshot_payload(
                        &core,
                        &local_agent_id,
                        serde_json::json!({ "agentId": local_agent_id }),
                    )
                    .await)
                },
            )
            .await?;
            if json_mode {
                print_json(true, &payload);
            } else if let Some(model) = &model_id {
                outln!(
                    "agent {} model {}",
                    display_field(&agent_id),
                    display_field(model)
                );
            } else {
                outln!("agent {} model cleared", display_field(&agent_id));
            }
            Ok(())
        }
        Commands::Metadata { agent_id, metadata } => {
            let metadata = parse_metadata_arg(&metadata)?;
            let key_count = metadata.len();
            let local_agent_id = agent_id.clone();
            let payload = routed_or_local_agent_payload(
                &home,
                &daemon_url,
                "agent.metadata.update",
                serde_json::json!({"agentId": &agent_id, "metadata": &metadata}),
                40,
                "agent_metadata_update_failed",
                |core| async move {
                    let record = core.set_agent_metadata(&local_agent_id, metadata).await?;
                    Ok(agent_snapshot_payload(
                        &core,
                        &local_agent_id,
                        serde_json::json!({
                            "agentId": record.id,
                            "metadata": record.metadata,
                        }),
                    )
                    .await)
                },
            )
            .await?;
            if json_mode {
                print_json(true, &payload);
            } else {
                outln!(
                    "agent {} metadata updated ({key_count} keys)",
                    display_field(&agent_id)
                );
            }
            Ok(())
        }
        Commands::Detach { agent_id } => {
            let local_agent_id = agent_id.clone();
            let payload = routed_or_local_agent_payload(
                &home,
                &daemon_url,
                "agent.detach",
                serde_json::json!({"agentId": &agent_id}),
                40,
                "agent_lifecycle_failed",
                |core| async move {
                    core.detach_agent(&local_agent_id).await?;
                    Ok(agent_snapshot_payload(
                        &core,
                        &local_agent_id,
                        serde_json::json!({ "agentId": local_agent_id }),
                    )
                    .await)
                },
            )
            .await?;
            if json_mode {
                print_json(true, &payload);
            } else {
                outln!(
                    "detached agent {} from its parent",
                    display_field(&agent_id)
                );
            }
            Ok(())
        }
        Commands::Attention(AttentionCommands::Acknowledge { agent_id }) => {
            let local_agent_id = agent_id.clone();
            let payload = routed_or_local_agent_payload(
                &home,
                &daemon_url,
                "agent.attention.acknowledge",
                serde_json::json!({"agentId": &agent_id}),
                40,
                "agent_lifecycle_failed",
                |core| async move {
                    core.acknowledge_attention(&local_agent_id).await?;
                    Ok(agent_snapshot_payload(
                        &core,
                        &local_agent_id,
                        serde_json::json!({ "agentId": local_agent_id }),
                    )
                    .await)
                },
            )
            .await?;
            if json_mode {
                print_json(true, &payload);
            } else {
                outln!(
                    "acknowledged attention for agent {}",
                    display_field(&agent_id)
                );
            }
            Ok(())
        }
        Commands::Wait {
            agent_id,
            timeout_secs,
        } => {
            let core = build_core(home, StartMode::ReadOnly).await?;
            // Clap caps timeout_secs at 366 days; checked_add is
            // defense in depth so no value can panic the deadline
            // arithmetic (exit 2, the usage class, if it ever did).
            let deadline = tokio::time::Instant::now()
                .checked_add(Duration::from_secs(timeout_secs))
                .ok_or_else(|| {
                    agents_core::AgentsError::InvalidConfig(format!(
                        "--timeout-secs {timeout_secs} is too large (max 31622400)"
                    ))
                })?;
            loop {
                // The turn runs in another process (daemon/worker):
                // re-read the record each poll instead of watching
                // the snapshot loaded at startup.
                core.reload_state().await?;
                let snapshot = core.snapshot_async(&agent_id).await;
                let status = snapshot.as_ref().map(|s| s.record.last_status);
                match status {
                    None => return Err(agents_core::AgentsError::AgentNotFound(agent_id)),
                    Some(s)
                        if s != agents_core::AgentStatus::Running
                            && s != agents_core::AgentStatus::Initializing =>
                    {
                        let failed = matches!(
                            s,
                            agents_core::AgentStatus::Error | agents_core::AgentStatus::Closed
                        );
                        let record = snapshot.as_ref().map(|snap| &snap.record);
                        let error = if failed {
                            record.and_then(|r| r.last_error.clone())
                        } else {
                            None
                        };
                        let code = if failed {
                            Some(
                                record
                                    .and_then(|r| r.last_error_code.clone())
                                    .unwrap_or_else(|| {
                                        if s == agents_core::AgentStatus::Closed {
                                            "agent_closed".to_string()
                                        } else {
                                            "turn_failed".to_string()
                                        }
                                    }),
                            )
                        } else {
                            None
                        };
                        if json_mode {
                            outln!(
                                "{}",
                                serde_json::json!({
                                    "agentId": agent_id,
                                    "status": s.to_string(),
                                    "error": error,
                                    "code": code,
                                })
                            );
                        } else {
                            outln!(
                                "agent {} settled: {}",
                                display_field(&agent_id),
                                display_field(&s.to_string())
                            );
                            if let Some(e) = &error {
                                eprintln!("agents: error: {}", display_text(&e.to_string()));
                            }
                        }
                        // Settled in error/closed is a failed wait,
                        // not success (scripts gate on this).
                        if matches!(
                            s,
                            agents_core::AgentStatus::Error | agents_core::AgentStatus::Closed
                        ) {
                            std::process::exit(1);
                        }
                        return Ok(());
                    }
                    _ => {
                        if tokio::time::Instant::now() >= deadline {
                            return Err(agents_core::AgentsError::Timeout {
                                operation: format!("wait for agent {agent_id}"),
                                waited_ms: timeout_secs.saturating_mul(1000),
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
                        // Daemon `host.list` parity: additive
                        // `selfServerId` beside `hosts` (human
                        // output unchanged). Fail closed on a
                        // corrupt server-id / invalid
                        // AGENTS_CORE_SERVER_ID, like local
                        // `host probe` — never a fabricated id.
                        let self_server_id = agents_core::load_or_create_server_id(&home)?;
                        print_json(
                            true,
                            &serde_json::json!({ "hosts": hosts, "selfServerId": self_server_id }),
                        );
                    } else if hosts.is_empty() {
                        outln!("no hosts registered");
                    } else {
                        for host in &hosts {
                            outln!(
                                "{}  {}  {}  {}",
                                display_field(&host.registration_id),
                                display_field(&host.source_key),
                                display_field(&host.target_url),
                                display_field(&host.status)
                            );
                        }
                    }
                    Ok(())
                }
                HostCommands::Add {
                    source_key,
                    url,
                    kind,
                    label,
                    credential_env,
                    auth_kind,
                    update,
                } => {
                    let credential = match &credential_env {
                        Some(var) => Some({
                            let value = std::env::var(var);
                            std::env::remove_var(var);
                            value
                                .map_err(|e| {
                                    agents_core::AgentsError::InvalidConfig(format!(
                                        "--credential-env {var}: {}",
                                        match e {
                                            std::env::VarError::NotUnicode(_) =>
                                                "variable is not valid UTF-8",
                                            std::env::VarError::NotPresent => "variable is unset",
                                        }
                                    ))
                                })
                                .and_then(|value| {
                                    if value.trim().is_empty() {
                                        Err(agents_core::AgentsError::InvalidConfig(format!(
                                            "--credential-env {var}: variable is empty"
                                        )))
                                    } else {
                                        Ok(value)
                                    }
                                })?
                        }),
                        None => None,
                    };
                    // Through the daemon when it holds the home
                    // (host.update/probe parity): an in-process
                    // retarget left the daemon's cached link
                    // open to the old destination, against the
                    // documented invalidation. The local
                    // credential session registers under the
                    // same "local" producer as the direct path,
                    // and the credential rides only the
                    // loopback daemon call that stores it.
                    let mut params = serde_json::json!({
                        "sourceKey": &source_key,
                        "url": &url,
                        "kind": &kind,
                        "update": update,
                    });
                    if let Some(label) = &label {
                        params["label"] = serde_json::json!(label);
                    }
                    if let Some(credential) = &credential {
                        params["credential"] = serde_json::json!(credential);
                    }
                    if let Some(auth_kind) = &auth_kind {
                        params["authKind"] = serde_json::json!(auth_kind);
                    }
                    let host = match routed(&home, &daemon_url, "host.add", params, 40).await? {
                        Some(payload) => payload["host"].clone(),
                        None => serde_json::to_value(registry.add(
                            "local",
                            &source_key,
                            label,
                            agents_core::HostTarget {
                                kind,
                                url,
                                credential,
                                auth_kind,
                                extra: Default::default(),
                            },
                            update,
                        )?)
                        .unwrap_or_default(),
                    };
                    if json_mode {
                        print_json(true, &host);
                    } else {
                        outln!(
                            "{}  {}  {}",
                            display_field(host["registrationId"].as_str().unwrap_or_default()),
                            display_field(host["sourceKey"].as_str().unwrap_or_default()),
                            display_field(host["status"].as_str().unwrap_or_default())
                        );
                    }
                    Ok(())
                }
                HostCommands::Update {
                    registration_id,
                    label,
                    clear_label,
                    enable,
                    disable,
                    replace_identity,
                } => {
                    let label_value: Option<Option<String>> = if clear_label {
                        Some(None)
                    } else {
                        label.map(Some)
                    };
                    let enabled = if enable {
                        Some(true)
                    } else if disable {
                        Some(false)
                    } else {
                        None
                    };
                    if label_value.is_none() && enabled.is_none() && !replace_identity {
                        return Err(agents_core::AgentsError::InvalidConfig(
                            "host update requires --label, --clear-label, --enable, --disable, or --replace-identity"
                                .to_string(),
                        ));
                    }
                    let mut params = serde_json::json!({
                        "registrationId": registration_id,
                        "replaceIdentity": replace_identity,
                    });
                    if let Some(label) = &label_value {
                        params["label"] = serde_json::json!(label);
                    }
                    if let Some(enabled) = enabled {
                        params["enabled"] = serde_json::json!(enabled);
                    }
                    let host = match routed(&home, &daemon_url, "host.update", params, 40).await? {
                        Some(payload) => payload["host"].clone(),
                        None => serde_json::to_value(registry.update(
                            &registration_id,
                            label_value,
                            enabled,
                            replace_identity,
                        )?)
                        .unwrap_or_default(),
                    };
                    if json_mode {
                        print_json(true, &host);
                    } else {
                        outln!(
                            "{}  {}  {}",
                            display_field(host["registrationId"].as_str().unwrap_or_default()),
                            display_field(host["sourceKey"].as_str().unwrap_or_default()),
                            display_field(host["status"].as_str().unwrap_or_default())
                        );
                    }
                    Ok(())
                }
                HostCommands::Probe { registration_id } => {
                    // Through the daemon when it holds the home
                    // (its link manager pins identity for routed
                    // calls); otherwise probe directly here.
                    let payload = match routed(
                        &home,
                        &daemon_url,
                        "host.probe",
                        serde_json::json!({ "registrationId": registration_id }),
                        40,
                    )
                    .await?
                    {
                        Some(payload) => payload,
                        None => {
                            // Fail closed on a corrupt server-id /
                            // invalid AGENTS_CORE_SERVER_ID: probing
                            // with an empty identity would pin the
                            // peer against the wrong self id.
                            let server_id = agents_core::load_or_create_server_id(&home)?;
                            let links = agents_daemon::host_link::HostLinkManager::new(
                                std::sync::Arc::new(agents_core::HostRegistry::new(&home)),
                                server_id,
                            );
                            links.probe(&registration_id).await.map_err(|e| {
                                // Unknown registration is
                                // host_not_found/exit 3, same as
                                // the routed probe; connect
                                // failures stay generic.
                                if e == format!("no host registration '{registration_id}'") {
                                    agents_core::AgentsError::HostNotFound(registration_id.clone())
                                } else {
                                    agents_core::AgentsError::Other(format!(
                                        "host probe failed: {e}"
                                    ))
                                }
                            })?
                        }
                    };
                    if json_mode {
                        print_json(true, &payload);
                    } else {
                        outln!(
                            "{}  {}  {}  multiplexing={}",
                            display_field(payload["registrationId"].as_str().unwrap_or_default()),
                            display_field(payload["serverId"].as_str().unwrap_or_default()),
                            display_field(payload["status"].as_str().unwrap_or_default()),
                            payload["multiplexing"].as_bool().unwrap_or(false)
                        );
                    }
                    Ok(())
                }
                HostCommands::Remove { registration_id } => {
                    // Routed like host update: the daemon
                    // invalidates (closes) its cached link for
                    // the removed registration. Unknown id is
                    // the same report + exit 3 on both paths:
                    // the daemon answers `removed: false`, not
                    // an RPC error.
                    let removed = match routed(
                        &home,
                        &daemon_url,
                        "host.remove",
                        serde_json::json!({ "registrationId": &registration_id }),
                        40,
                    )
                    .await?
                    {
                        Some(payload) => payload["removed"].as_bool().unwrap_or(false),
                        None => registry.remove(&registration_id)?,
                    };
                    if json_mode {
                        outln!(
                            "{}",
                            serde_json::json!({"registrationId": registration_id, "removed": removed})
                        );
                    } else {
                        outln!("{}", if removed { "removed" } else { "not found" });
                    }
                    if !removed {
                        std::process::exit(3);
                    }
                    Ok(())
                }
            }
        }
        Commands::Plugin(command) => {
            // Daemon-backed commands act on the running daemon's
            // plugin manager; this process's own manager would be
            // fake parity (empty logs, throwaway restart).
            // validate/init are pure filesystem: no config gate, no
            // daemon, no plugin process started.
            match &command {
                PluginCommands::Validate { directory } => {
                    let report = validate_plugin_dir(directory)?;
                    if json_mode {
                        print_json(true, &report);
                    } else {
                        outln!(
                            "ok: {} ({})",
                            display_field(report["id"].as_str().unwrap_or_default()),
                            display_field(report["manifest"].as_str().unwrap_or_default())
                        );
                        for warning in report["warnings"].as_array().into_iter().flatten() {
                            outln!(
                                "warning: {}",
                                display_field(warning.as_str().unwrap_or_default())
                            );
                        }
                        outln!(
                            "enable in $AGENTS_CORE_HOME/config.json:\n{}",
                            serde_json::to_string_pretty(&report["configSnippet"]).unwrap()
                        );
                    }
                    return Ok(());
                }
                PluginCommands::Init {
                    directory,
                    id,
                    force,
                } => {
                    let report = init_plugin_dir(directory, id.as_deref(), *force)?;
                    if json_mode {
                        print_json(true, &report);
                    } else {
                        outln!(
                            "created plugin '{}' in {}",
                            display_field(report["id"].as_str().unwrap_or_default()),
                            display_field(&directory.to_string_lossy())
                        );
                        outln!(
                            "next: agents plugin validate {}",
                            display_field(&directory.to_string_lossy())
                        );
                    }
                    return Ok(());
                }
                _ => {}
            }
            // JSON argument syntax is CLI validation (exit 2)
            // on both paths: a routed call/settings must not
            // forward Null for unparseable input, and a local
            // call must not spawn plugins first.
            let json_arg: Option<(&str, &String)> = match &command {
                PluginCommands::Call { arguments, .. } => Some(("arguments", arguments)),
                PluginCommands::Settings(PluginSettingsCommands::Set { settings, .. }) => {
                    Some(("settings", settings))
                }
                PluginCommands::Provider(PluginProviderCommands::SessionRun {
                    request, ..
                }) => Some(("request", request)),
                PluginCommands::Worktree(
                    PluginWorktreeCommands::Create { request, .. }
                    | PluginWorktreeCommands::Remove { request, .. }
                    | PluginWorktreeCommands::Restore { request, .. },
                ) => Some(("request", request)),
                _ => None,
            };
            if let Some((what, raw)) = json_arg {
                serde_json::from_str::<serde_json::Value>(raw).map_err(|e| {
                    agents_core::AgentsError::InvalidConfig(format!(
                        "plugin {what} must be JSON: {e}"
                    ))
                })?;
            }
            let daemon_call: Option<(&str, serde_json::Value)> = match &command {
                PluginCommands::Logs { plugin_id } => {
                    Some(("plugin.logs", serde_json::json!({ "pluginId": plugin_id })))
                }
                PluginCommands::Restart { plugin_id } => Some((
                    "plugin.restart",
                    serde_json::json!({ "pluginId": plugin_id }),
                )),
                PluginCommands::Stop { plugin_id } => {
                    Some(("plugin.stop", serde_json::json!({ "pluginId": plugin_id })))
                }
                PluginCommands::Reload { plugin_id } => Some((
                    "plugin.reload",
                    serde_json::json!({ "pluginId": plugin_id }),
                )),
                PluginCommands::Tunnel(PluginTunnelCommands::Status {
                    plugin_id,
                    provider_id,
                }) => Some((
                    "plugin.tunnel.status",
                    serde_json::json!({ "pluginId": plugin_id, "providerId": provider_id }),
                )),
                PluginCommands::Tunnel(PluginTunnelCommands::Open {
                    plugin_id,
                    provider_id,
                    id,
                    host,
                    port,
                    label,
                    slug,
                }) => {
                    // Optional pass-throughs are omitted, never
                    // sent as null: the manager refuses a present
                    // but blank/non-string label/slug.
                    let mut target = serde_json::json!({
                        "id": id, "host": host, "port": port,
                    });
                    if let Some(label) = label {
                        target["label"] = serde_json::json!(label);
                    }
                    if let Some(slug) = slug {
                        target["slug"] = serde_json::json!(slug);
                    }
                    Some((
                        "plugin.tunnel.open",
                        serde_json::json!({
                            "pluginId": plugin_id, "providerId": provider_id,
                            "target": target,
                        }),
                    ))
                }
                PluginCommands::Tunnel(PluginTunnelCommands::Close {
                    plugin_id,
                    provider_id,
                    exposure_id,
                }) => Some((
                    "plugin.tunnel.close",
                    serde_json::json!({
                        "pluginId": plugin_id, "providerId": provider_id,
                        "exposureId": exposure_id,
                    }),
                )),
                // ls/call/settings/usage/provider/worktree route
                // through the daemon when it holds the home: a
                // second local manager would spawn duplicate
                // plugin processes racing the daemon's (settings
                // files, git installs). Without a daemon the
                // local manager below is the operator surface.
                PluginCommands::Ls if daemon_holds_home(&home) => {
                    Some(("plugin.list", serde_json::json!({})))
                }
                PluginCommands::Call {
                    plugin_id,
                    tool,
                    arguments,
                } if daemon_holds_home(&home) => {
                    let arguments: serde_json::Value =
                        serde_json::from_str(arguments).expect("validated above");
                    Some((
                        "plugin.tool.call",
                        serde_json::json!({
                            "pluginId": plugin_id, "tool": tool, "arguments": arguments,
                        }),
                    ))
                }
                PluginCommands::Settings(PluginSettingsCommands::Get { plugin_id })
                    if daemon_holds_home(&home) =>
                {
                    Some((
                        "plugin.settings.get",
                        serde_json::json!({ "pluginId": plugin_id }),
                    ))
                }
                PluginCommands::Settings(PluginSettingsCommands::Set {
                    plugin_id,
                    settings,
                }) if daemon_holds_home(&home) => {
                    let settings: serde_json::Value =
                        serde_json::from_str(settings).expect("validated above");
                    Some((
                        "plugin.settings.set",
                        serde_json::json!({ "pluginId": plugin_id, "settings": settings }),
                    ))
                }
                PluginCommands::Usage(PluginUsageCommands::Check {
                    plugin_id,
                    source_id,
                }) if daemon_holds_home(&home) => Some((
                    "plugin.usage.check",
                    serde_json::json!({ "pluginId": plugin_id, "sourceId": source_id }),
                )),
                // Finite stream: one .update per settled report
                // plus a terminal response; the client collects
                // the updates (daemon_client).
                PluginCommands::Usage(PluginUsageCommands::Reports) if daemon_holds_home(&home) => {
                    Some(("usage.list_reports", serde_json::json!({})))
                }
                PluginCommands::Provider(PluginProviderCommands::Status {
                    plugin_id,
                    provider_id,
                }) if daemon_holds_home(&home) => Some((
                    "plugin.provider.status",
                    serde_json::json!({ "pluginId": plugin_id, "providerId": provider_id }),
                )),
                PluginCommands::Provider(PluginProviderCommands::Catalog {
                    plugin_id,
                    provider_id,
                }) if daemon_holds_home(&home) => Some((
                    "plugin.provider.catalog",
                    serde_json::json!({ "pluginId": plugin_id, "providerId": provider_id }),
                )),
                PluginCommands::Provider(PluginProviderCommands::SessionRun {
                    plugin_id,
                    provider_id,
                    request,
                }) if daemon_holds_home(&home) => {
                    let request: serde_json::Value =
                        serde_json::from_str(request).expect("validated above");
                    Some((
                        "plugin.provider.session.run",
                        serde_json::json!({
                            "pluginId": plugin_id, "providerId": provider_id,
                            "request": request,
                        }),
                    ))
                }
                PluginCommands::Worktree(PluginWorktreeCommands::Create { plugin_id, request })
                    if daemon_holds_home(&home) =>
                {
                    let request: serde_json::Value =
                        serde_json::from_str(request).expect("validated above");
                    Some((
                        "plugin.worktree.create",
                        serde_json::json!({ "pluginId": plugin_id, "request": request }),
                    ))
                }
                PluginCommands::Worktree(PluginWorktreeCommands::Remove { plugin_id, request })
                    if daemon_holds_home(&home) =>
                {
                    let request: serde_json::Value =
                        serde_json::from_str(request).expect("validated above");
                    Some((
                        "plugin.worktree.remove",
                        serde_json::json!({ "pluginId": plugin_id, "request": request }),
                    ))
                }
                PluginCommands::Worktree(PluginWorktreeCommands::Restore {
                    plugin_id,
                    request,
                }) if daemon_holds_home(&home) => {
                    let request: serde_json::Value =
                        serde_json::from_str(request).expect("validated above");
                    Some((
                        "plugin.worktree.restore",
                        serde_json::json!({ "pluginId": plugin_id, "request": request }),
                    ))
                }
                _ => None,
            };
            if let Some((rpc, params)) = daemon_call {
                // Fail-closed: a daemon holding the home that
                // cannot be reached is an error here, never a
                // duplicate local manager racing its plugins.
                let timeout_secs = plugin_routed_timeout_secs(rpc);
                let (payload, updates) = daemon_client::call_daemon_gated_with_updates(
                    &home,
                    &daemon_url,
                    rpc,
                    params,
                    "pluginRuntime",
                    timeout_secs,
                )
                .await?;
                let payload = normalize_routed_plugin_payload(rpc, payload, &updates);
                if json_mode {
                    print_json(true, &payload);
                } else if rpc == "plugin.logs" {
                    if let Some(lines) = payload["lines"].as_array() {
                        for line in lines {
                            outln!("{}", display_field(line.as_str().unwrap_or_default()));
                        }
                    }
                } else if rpc == "plugin.list" {
                    let plugins = payload["plugins"].as_array().cloned().unwrap_or_default();
                    if plugins.is_empty() {
                        outln!("no plugins configured");
                    } else {
                        for plugin in &plugins {
                            let tools: Vec<&str> = plugin["tools"]
                                .as_array()
                                .map(|tools| {
                                    tools.iter().filter_map(|t| t["name"].as_str()).collect()
                                })
                                .unwrap_or_default();
                            let hooks: Vec<&str> = plugin["hooks"]
                                .as_array()
                                .map(|hooks| hooks.iter().filter_map(|h| h.as_str()).collect())
                                .unwrap_or_default();
                            let last_error = plugin["lastError"]
                                .as_str()
                                .map(|e| format!("  lastError={}", display_field(e)))
                                .unwrap_or_default();
                            outln!(
                                "{}  {}  tools=[{}]  hooks=[{}]{}",
                                display_field(plugin["id"].as_str().unwrap_or_default()),
                                display_field(plugin["status"].as_str().unwrap_or_default()),
                                display_list(&tools),
                                display_list(&hooks),
                                last_error
                            );
                        }
                    }
                } else if rpc == "plugin.tool.call"
                    || rpc == "plugin.settings.get"
                    || rpc == "plugin.settings.set"
                {
                    // Already unwrapped to the local shape above.
                    print_json_always(&payload);
                } else if rpc == "plugin.restart" || rpc == "plugin.stop" || rpc == "plugin.reload"
                {
                    outln!(
                        "{} {} ({})",
                        if rpc == "plugin.stop" {
                            "stopped"
                        } else if rpc == "plugin.reload" {
                            "reloaded"
                        } else {
                            "restarted"
                        },
                        display_field(payload["plugin"]["id"].as_str().unwrap_or_default()),
                        display_field(payload["plugin"]["status"].as_str().unwrap_or("unknown"))
                    );
                } else {
                    print_json_always(&payload);
                }
                return Ok(());
            }
            let core = AgentsCore::new(CoreConfig::new(home.clone()));
            let config = core.load_daemon_config()?;
            let manager = agents_plugins::PluginManager::new(None, Some(home.clone()));
            // `pluginsEnabled: false` is the daemon shape too:
            // `plugin ls` / usage reports are empty success
            // (exit 0), and a command naming a plugin is
            // `plugins_disabled` (exit 2) — never an exit/shape
            // that depends on whether a daemon holds the home.
            manager.set_plugins_disabled(!config.plugins_enabled);
            // Start nothing while disabled.
            for (id, entry) in config.plugins.iter().filter(|_| config.plugins_enabled) {
                if !entry.enabled {
                    continue;
                }
                let typos = entry.typo_keys();
                if !typos.is_empty() {
                    let detail = typos
                        .iter()
                        .map(|(written, suggested)| {
                            format!(
                                "'{}' (did you mean '{}'?)",
                                display_field(written),
                                display_field(suggested)
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    let error = format!("plugin config has unknown near-miss key(s): {detail}");
                    eprintln!(
                        "plugin '{}' refused: {}",
                        display_field(id),
                        display_text(&error.to_string())
                    );
                    manager
                        .record_failed(
                            id,
                            &agents_plugins::plugin_source_directory(&home, id, entry),
                            &error,
                        )
                        .await;
                    continue;
                }
                let resolve_home = home.clone();
                let resolve_id = id.clone();
                let resolve_entry = entry.source_only_clone();
                let resolved = tokio::task::spawn_blocking(move || {
                    agents_plugins::resolve_plugin_source(
                        &resolve_home,
                        &resolve_id,
                        &resolve_entry,
                    )
                })
                .await
                .unwrap_or_else(|e| {
                    Err(agents_plugins::PluginError::Io {
                        plugin: id.clone(),
                        message: format!("plugin source resolve task: {e}"),
                    })
                });
                let directory = match resolved {
                    Ok(directory) => directory,
                    Err(e) => {
                        eprintln!(
                            "plugin '{}' failed to resolve source: {}",
                            display_field(id),
                            display_text(&e.to_string())
                        );
                        manager
                            .record_failed(
                                id,
                                &agents_plugins::plugin_source_directory(&home, id, entry),
                                &e.to_string(),
                            )
                            .await;
                        continue;
                    }
                };
                if let Err(e) = manager
                    .start_plugin_expected(
                        &directory,
                        Some(id),
                        entry.permissions.as_deref(),
                        entry.settings.clone(),
                    )
                    .await
                {
                    eprintln!(
                        "plugin '{}' failed to start: {}",
                        display_field(id),
                        display_text(&e.to_string())
                    );
                    // Manifest errors were never registered;
                    // spawn/initialize/settings failures already
                    // kept their entry (never downgraded).
                    manager.record_failed(id, &directory, &e.to_string()).await;
                }
            }
            let result = match command {
                PluginCommands::Ls => {
                    let plugins = manager.list().await;
                    if json_mode {
                        print_json(true, &serde_json::json!({ "plugins": plugins }));
                    } else if plugins.is_empty() {
                        outln!("no plugins configured");
                    } else {
                        for plugin in &plugins {
                            let tools: Vec<&str> =
                                plugin.tools.iter().map(|t| t.name.as_str()).collect();
                            let last_error = plugin
                                .last_error
                                .as_deref()
                                .map(|e| format!("  lastError={}", display_field(e)))
                                .unwrap_or_default();
                            outln!(
                                "{}  {}  tools=[{}]  hooks=[{}]{}",
                                display_field(&plugin.id),
                                plugin_status_label(plugin.status),
                                display_list(&tools),
                                display_list(&plugin.hooks),
                                last_error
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
                            agents_core::AgentsError::InvalidConfig(format!(
                                "plugin arguments must be JSON: {e}"
                            ))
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
                            print_json_always(&result);
                            Ok(())
                        }
                        Err(e) => Err(local_plugin_error(e)),
                    }
                }
                other => {
                    // Local operator is owner-equivalent (same as
                    // `plugin call`). logs/restart/tunnel are
                    // daemon-backed above, never own-manager.
                    let caller: std::collections::HashSet<String> =
                        agents_core::plugins::known_plugin_permissions()
                            .into_iter()
                            .collect();
                    let parse = |raw: &str| {
                        serde_json::from_str::<serde_json::Value>(raw).map_err(|e| {
                            agents_core::AgentsError::InvalidConfig(format!(
                                "plugin argument must be JSON: {e}"
                            ))
                        })
                    };
                    let result = match other {
                        PluginCommands::Settings(PluginSettingsCommands::Get { plugin_id }) => {
                            manager.settings(&plugin_id).await
                        }
                        PluginCommands::Settings(PluginSettingsCommands::Set {
                            plugin_id,
                            settings,
                        }) => match parse(&settings) {
                            Ok(value) => manager.set_settings(&plugin_id, value).await,
                            Err(e) => Err(agents_plugins::PluginError::Rpc {
                                plugin: plugin_id,
                                code: -32602,
                                message: e.to_string(),
                            }),
                        },
                        PluginCommands::Usage(PluginUsageCommands::Check {
                            plugin_id,
                            source_id,
                        }) => manager.check_usage(&plugin_id, &source_id, &caller).await,
                        PluginCommands::Usage(PluginUsageCommands::Reports) => Ok(
                            serde_json::json!({ "reports": manager.list_usage_reports(&caller).await }),
                        ),
                        PluginCommands::Provider(PluginProviderCommands::Status {
                            plugin_id,
                            provider_id,
                        }) => {
                            manager
                                .provider_status(&plugin_id, &provider_id, &caller)
                                .await
                        }
                        PluginCommands::Provider(PluginProviderCommands::Catalog {
                            plugin_id,
                            provider_id,
                        }) => {
                            manager
                                .provider_catalog(&plugin_id, &provider_id, &caller)
                                .await
                        }
                        PluginCommands::Provider(PluginProviderCommands::SessionRun {
                            plugin_id,
                            provider_id,
                            request,
                        }) => match parse(&request) {
                            Ok(value) => {
                                manager
                                    .provider_session_run(&plugin_id, &provider_id, value, &caller)
                                    .await
                            }
                            Err(e) => Err(agents_plugins::PluginError::Rpc {
                                plugin: plugin_id,
                                code: -32602,
                                message: e.to_string(),
                            }),
                        },
                        PluginCommands::Worktree(PluginWorktreeCommands::Create {
                            plugin_id,
                            request,
                        }) => match parse(&request) {
                            Ok(value) => manager.worktree_create(&plugin_id, value, &caller).await,
                            Err(e) => Err(agents_plugins::PluginError::Rpc {
                                plugin: plugin_id,
                                code: -32602,
                                message: e.to_string(),
                            }),
                        },
                        PluginCommands::Worktree(PluginWorktreeCommands::Remove {
                            plugin_id,
                            request,
                        }) => match parse(&request) {
                            Ok(value) => manager.worktree_remove(&plugin_id, value, &caller).await,
                            Err(e) => Err(agents_plugins::PluginError::Rpc {
                                plugin: plugin_id,
                                code: -32602,
                                message: e.to_string(),
                            }),
                        },
                        PluginCommands::Worktree(PluginWorktreeCommands::Restore {
                            plugin_id,
                            request,
                        }) => match parse(&request) {
                            Ok(value) => manager.worktree_restore(&plugin_id, value, &caller).await,
                            Err(e) => Err(agents_plugins::PluginError::Rpc {
                                plugin: plugin_id,
                                code: -32602,
                                message: e.to_string(),
                            }),
                        },
                        PluginCommands::Validate { .. }
                        | PluginCommands::Init { .. }
                        | PluginCommands::Ls
                        | PluginCommands::Call { .. }
                        | PluginCommands::Logs { .. }
                        | PluginCommands::Restart { .. }
                        | PluginCommands::Reload { .. }
                        | PluginCommands::Stop { .. }
                        | PluginCommands::Tunnel(_) => unreachable!(),
                    };
                    match result {
                        Ok(value) => {
                            print_json_always(&value);
                            Ok(())
                        }
                        // JSON-argument parse failures ride a
                        // -32602 wrapper above; local_plugin_error
                        // keeps them CLI validation (exit 2), not
                        // plugin failure.
                        Err(e) => Err(local_plugin_error(e)),
                    }
                }
            };
            manager.shutdown_all().await;
            result
        }
        Commands::Status => {
            let core = build_core(home.clone(), StartMode::ReadOnly).await?;
            let agents = core.list_snapshots_async(true, true).await;
            let running = agents
                .iter()
                .filter(|s| s.record.last_status == agents_core::AgentStatus::Running)
                .count();
            let providers = core.providers().await;
            let daemon = daemon_status(&home);
            if json_mode {
                print_json(
                    true,
                    &status_json(&home, agents.len(), running, &providers, &daemon),
                );
            } else {
                outln!("home:      {}", display_field(&home.to_string_lossy()));
                outln!("agents:    {} ({} running)", agents.len(), running);
                outln!("providers: {}", display_list(&providers));
                outln!("daemon:    {}", daemon_status_line(&daemon));
            }
            Ok(())
        }
        Commands::Completion { shell } => {
            // Answered in `main` before home/daemon-URL
            // resolution; this arm keeps `run` total.
            print_completion(shell);
            Ok(())
        }
        Commands::Daemon(DaemonCommands::Start {
            host,
            port,
            password_env,
            unsafe_disable_auth,
        }) => {
            // Exec the sibling agents-daemon binary (same dir
            // as `agents`), else a trusted PATH resolution
            // (absolute entries only, exec bit required): a
            // bare-name fallback would exec a planted
            // `./agents-daemon` from the cwd under `PATH=.`.
            let sibling = std::env::current_exe()
                .ok()
                .and_then(|p| p.parent().map(|d| d.join("agents-daemon")));
            let exe = sibling
                .as_deref()
                .and_then(|p| {
                    agents_core::subprocess::resolve_trusted_program(&p.to_string_lossy())
                })
                .or_else(|| agents_core::subprocess::resolve_trusted_program("agents-daemon"))
                .ok_or_else(|| {
                    agents_core::AgentsError::Other(
                        "agents-daemon binary not found next to agents or on a trusted PATH"
                            .to_string(),
                    )
                })?;
            let mut cmd = std::process::Command::new(exe);
            // Only explicit flags are passed: agents-daemon
            // resolves `daemon.listen` from config.json for the
            // rest, so the CLI cannot shadow it with defaults.
            if let Some(host) = &host {
                cmd.arg("--host").arg(host);
            }
            if let Some(port) = port {
                cmd.arg("--port").arg(port.to_string());
            }
            cmd.arg("--home").arg(&home);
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
            // Replace this process with the daemon on Unix:
            // spawning and waiting orphaned the daemon when the
            // wrapper was killed (dogfood 2026-12-13), leaving the
            // port bound and the local credential behind.
            #[cfg(unix)]
            {
                use std::os::unix::process::CommandExt as _;
                let e = cmd.exec();
                Err(agents_core::AgentsError::Other(format!(
                    "failed to start agents-daemon: {e}"
                )))
            }
            #[cfg(not(unix))]
            let status = cmd.status().map_err(|e| {
                agents_core::AgentsError::Other(format!("failed to start agents-daemon: {e}"))
            })?;
            #[cfg(not(unix))]
            {
                if !status.success() {
                    return Err(agents_core::AgentsError::Other(format!(
                        "agents-daemon exited with {status}"
                    )));
                }
                Ok(())
            }
        }
        Commands::Daemon(DaemonCommands::Stop) => {
            match verified_daemon(&home)? {
                None => {
                    if json_mode {
                        print_json(
                            true,
                            &serde_json::json!({
                                "stopped": false,
                                "running": false,
                                "pid": null,
                                "listen": null,
                            }),
                        );
                    } else {
                        outln!("daemon not running");
                    }
                }
                Some((pid, listen)) => {
                    // Re-verify immediately before signalling:
                    // the holder must not have changed since
                    // the first check.
                    if verified_daemon(&home)? != Some((pid, listen.clone())) {
                        return Err(agents_core::AgentsError::Other(
                            "the daemon holding this home changed while verifying it;                              retry `agents daemon stop`"
                                .to_string(),
                        ));
                    }
                    if !signal_worker(pid) {
                        return Err(agents_core::AgentsError::Other(format!(
                            "could not signal daemon pid {pid} (it may already be gone)"
                        )));
                    }
                    // The daemon shuts down cleanly on SIGTERM;
                    // stopped means the home flock is released,
                    // not merely that the signal was delivered.
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
                    while daemon_holds_home(&home) {
                        if tokio::time::Instant::now() >= deadline {
                            return Err(agents_core::AgentsError::Other(format!(
                                "sent SIGTERM to daemon pid {pid} but it still holds                                  this home after 30s; check `agents status`"
                            )));
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    if json_mode {
                        print_json(
                            true,
                            &serde_json::json!({
                                "stopped": true,
                                "running": false,
                                "pid": pid,
                                "listen": listen,
                            }),
                        );
                    } else {
                        outln!("daemon stopped (pid {pid}, {})", display_field(&listen));
                    }
                }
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
                agents_core::AgentsError::InvalidConfig("--kind must be device or service".into())
            })?;
            if !(1..=MAX_INVITATION_TTL_SECS).contains(&ttl_secs) {
                return Err(agents_core::AgentsError::InvalidConfig(
                    "--ttl-secs must be between 1 and 3600".into(),
                ));
            }
            if permissions.is_none() {
                // Point-of-use warning (stderr, so --json stdout stays
                // machine-readable): the bare command is the docker /
                // first-pair path, and its grant is full owner.
                eprintln!(
                    "warning: no --permissions given; this pairing code grants the \
                     full owner preset (all permissions, including access.manage). \
                     Narrow it with --permissions viewer|operator|<comma-separated list>."
                );
            }
            let requested = match &permissions {
                None => owner_permissions(),
                Some(value) if value.trim().is_empty() => {
                    return Err(agents_core::AgentsError::InvalidConfig(
                        "--permissions must not be empty; omit it for the owner \
                         default, or name viewer/operator/a permission list"
                            .into(),
                    ));
                }
                Some(value) => match expand_preset(value.trim()) {
                    Some(perms) => perms,
                    None => {
                        let list: Vec<String> = value
                            .split(',')
                            .map(|p| p.trim().to_string())
                            .filter(|p| !p.is_empty())
                            .collect();
                        validate_permissions(&list).map_err(|e| {
                            local_auth_error_with_context(
                                e,
                                Some(format!(
                                    "{value} (expected comma-separated permissions or owner/operator/viewer)"
                                )),
                            )
                        })?
                    }
                },
            };
            let auth =
                AuthManager::from_env(home).map_err(agents_core::AgentsError::InvalidConfig)?;
            let created = auth
                .create_invitation_typed(
                    &owner_permissions(),
                    Some(requested),
                    ttl_secs,
                    label,
                    kind,
                    external_subject.clone(),
                )
                .map_err(local_auth_error)?;
            if json_mode {
                // The code is the operator-requested output, shown once.
                outln!(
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
                outln!(
                    "pairing code (single-use, shown once): {}",
                    display_field(&created.code)
                );
                outln!("permissions: {}", display_list(&created.permissions));
                outln!("expires at unix time {}", created.expires_at);
                outln!(
                    "redeem with daemon.auth.pairing.redeem.request, then hello \
                     with the issued credential"
                );
            }
            Ok(())
        }
        Commands::Daemon(DaemonCommands::Config(command)) => {
            match command {
                DaemonConfigCommands::Get => {
                    // Routed when the daemon holds the home:
                    // only its launch snapshot knows which
                    // stored paths still require a restart.
                    // Locally the snapshot is the file as read,
                    // so nothing is pending against a daemon
                    // that is not running. No core start either
                    // way locally: the raw view must stay
                    // readable (and repairable via update)
                    // when the typed config does not parse.
                    let payload = match routed(
                        &home,
                        &daemon_url,
                        "daemon.config.get",
                        serde_json::json!({}),
                        40,
                    )
                    .await?
                    {
                        Some(payload) => payload,
                        None => local_daemon_config_get_payload(home).await?,
                    };
                    // The document is the output, with or
                    // without --json (workspace inspect /
                    // plugin settings get parity), secrets
                    // already redacted by the config view.
                    print_json_always(&payload);
                }
                DaemonConfigCommands::Update { patch } => {
                    let patch =
                        serde_json::Value::Object(parse_json_object_arg("config patch", &patch)?);
                    // Routed when the daemon holds the home so
                    // a providers patch reloads its live
                    // registry; locally the patch lands in the
                    // file for the next start (provider paths
                    // then read restart-required, truthfully).
                    let payload = match routed(
                        &home,
                        &daemon_url,
                        "daemon.config.update",
                        serde_json::json!({ "patch": &patch }),
                        40,
                    )
                    .await?
                    {
                        Some(payload) => payload,
                        None => local_daemon_config_update_payload(home, patch).await?,
                    };
                    if json_mode {
                        print_json(true, &payload);
                    } else {
                        let paths = |key: &str| -> String {
                            let list: Vec<String> = payload[key]
                                .as_array()
                                .map(|items| {
                                    items
                                        .iter()
                                        .filter_map(|item| item.as_str().map(str::to_string))
                                        .collect()
                                })
                                .unwrap_or_default();
                            if list.is_empty() {
                                "none".to_string()
                            } else {
                                display_list(&list)
                            }
                        };
                        outln!("config updated");
                        outln!("applied: {}", paths("applied"));
                        outln!("restart required: {}", paths("restartRequired"));
                        outln!("stored, no consumer: {}", paths("storedNoConsumer"));
                    }
                }
            }
            Ok(())
        }
        Commands::Daemon(DaemonCommands::Password(command)) => {
            let new_password: Option<String> = match &command {
                DaemonPasswordCommands::Set { password_env } => {
                    let value = std::env::var(password_env);
                    std::env::remove_var(password_env);
                    let value = value.map_err(|e| {
                        agents_core::AgentsError::InvalidConfig(format!(
                            "--password-env {password_env}: {}",
                            match e {
                                std::env::VarError::NotUnicode(_) => "variable is not valid UTF-8",
                                std::env::VarError::NotPresent => "variable is unset",
                            }
                        ))
                    })?;
                    if value.is_empty() || value.len() > 72 {
                        // Same `invalid_password` code/exit 2
                        // the daemon answers routed.
                        return Err(local_auth_error(
                            agents_daemon::auth::AuthError::InvalidPassword,
                        ));
                    }
                    Some(value)
                }
                DaemonPasswordCommands::Clear => None,
            };
            // Through the daemon when it holds the home so
            // session eviction happens; local credential proves
            // same-user access, no currentPassword needed.
            let payload = match routed(
                &home,
                &daemon_url,
                "daemon.auth.password.set",
                serde_json::json!({ "password": new_password }),
                40,
            )
            .await?
            {
                Some(payload) => payload,
                None => {
                    let auth = agents_daemon::AuthManager::from_env(home.clone())
                        .map_err(agents_core::AgentsError::InvalidConfig)?;
                    if auth.password_managed_by_env() {
                        // Documented exception: local refusal
                        // is `invalid_config`/2; routed keeps
                        // `managed_by_env` at the same exit.
                        return Err(agents_core::AgentsError::InvalidConfig(
                            "password is managed by environment and cannot be changed here".into(),
                        ));
                    }
                    let hash = match &new_password {
                        Some(password) => Some(
                            agents_daemon::auth::AuthManager::hash_password(password)
                                .map_err(local_auth_error)?,
                        ),
                        None => None,
                    };
                    auth.set_password_hash(hash).map_err(local_auth_error)?;
                    serde_json::json!({
                        "passwordConfigured": new_password.is_some(),
                        "disconnectedSessionCount": 0,
                    })
                }
            };
            if json_mode {
                print_json(true, &payload);
            } else if payload["passwordConfigured"].as_bool() == Some(true) {
                outln!("daemon password set");
            } else {
                outln!("daemon password cleared");
            }
            Ok(())
        }
        Commands::Daemon(DaemonCommands::Principals) => {
            let auth = agents_daemon::AuthManager::from_env(home)
                .map_err(agents_core::AgentsError::InvalidConfig)?;
            let principals = auth.list_principals().map_err(local_auth_error)?;
            if json_mode {
                print_json(true, &serde_json::json!({ "principals": principals }));
            } else if principals.is_empty() {
                outln!("No paired principals. Create one with `agents daemon pair`.");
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
                        .map(|subject| format!(" subject:{}", display_field(subject)))
                        .unwrap_or_default();
                    outln!(
                        "{}  [{}]{}  {}{}  permissions: {}",
                        display_field(&p.id),
                        display_field(p.kind.as_str()),
                        subject,
                        display_field(p.label.as_deref().unwrap_or_default()),
                        revoked,
                        display_list(&p.permissions)
                    );
                    for c in &p.credentials {
                        let revoked = if c.revoked_at.is_some() {
                            " [revoked]"
                        } else {
                            ""
                        };
                        outln!("  credential {}{}", display_field(&c.id), revoked);
                    }
                }
            }
            Ok(())
        }
        Commands::Daemon(DaemonCommands::Revoke {
            principal_id,
            credential_id,
        }) => {
            let auth = agents_daemon::AuthManager::from_env(home)
                .map_err(agents_core::AgentsError::InvalidConfig)?;
            let (kind, id, revoked) = match (&principal_id, &credential_id) {
                (Some(id), None) => (
                    "principal",
                    id.clone(),
                    auth.revoke_principal(id).map_err(local_auth_error)?,
                ),
                (None, Some(id)) => (
                    "credential",
                    id.clone(),
                    auth.revoke_credential(id).map_err(local_auth_error)?,
                ),
                _ => {
                    return Err(agents_core::AgentsError::InvalidConfig(
                        "pass exactly one of --principal-id or --credential-id".into(),
                    ))
                }
            };
            if json_mode {
                outln!(
                    "{}",
                    serde_json::json!({ "revoked": revoked, "kind": kind, "id": id })
                );
            } else if revoked {
                outln!("revoked {} {}", display_field(kind), display_field(&id));
            } else {
                outln!(
                    "{} {} not found or already revoked",
                    display_field(kind),
                    display_field(&id)
                );
            }
            if !revoked {
                // Not found is exit 3, like host remove; the
                // report above is the one output document.
                std::process::exit(3);
            }
            Ok(())
        }
        Commands::Provider(ProviderCommands::Ls) => {
            let core = build_core(home, StartMode::ReadOnly).await?;
            let overrides = core.load_daemon_config()?.agents.providers;
            let registry = registry_with_overrides(&overrides);
            let mut rows = Vec::new();
            // Listing ids include config entries that failed to
            // register; they carry their diagnostic as `error`
            // instead of vanishing (docs/custom-providers.md).
            for id in registry.listing_ids() {
                let client = registry.get(&id);
                let available = match &client {
                    Some(client) => client.is_available().await,
                    None => false,
                };
                let metadata = registry.metadata(&id);
                let diagnostic = registry.diagnostic(&id);
                // `available` is binary presence; `runnable`
                // separates catalog-only bases (muse, incl.
                // customs extending it) and diagnostic entries
                // (broken config, no client) from providers a
                // run can actually use.
                let runnable =
                    diagnostic.is_none() && client.as_ref().is_some_and(|c| c.runnable());
                rows.push(serde_json::json!({
                    "provider": id,
                    "label": metadata.and_then(|m| m.label.clone())
                        .or_else(|| diagnostic.and_then(|d| d.label.clone())),
                    "description": metadata.and_then(|m| m.description.clone())
                        .or_else(|| diagnostic.and_then(|d| d.description.clone())),
                    "order": metadata.and_then(|m| m.order)
                        .or_else(|| diagnostic.and_then(|d| d.order)),
                    "available": available,
                    "runnable": runnable,
                    "error": diagnostic.map(|d| d.error.clone()),
                }));
            }
            if json_mode {
                print_json(true, &rows);
            } else {
                for row in rows {
                    let status = if let Some(error) = row["error"].as_str() {
                        format!("error: {}", display_field(error))
                    } else if !row["runnable"].as_bool().unwrap_or(true) {
                        // Binary may be present, but run is
                        // catalog-only (doctor says the same).
                        "catalog-only".to_string()
                    } else if row["available"].as_bool().unwrap_or(false) {
                        "available".to_string()
                    } else {
                        "unavailable (binary not installed)".to_string()
                    };
                    outln!(
                        "{:<12}  {}",
                        display_field(row["provider"].as_str().unwrap_or("")),
                        status
                    );
                }
            }
            Ok(())
        }
        Commands::Provider(ProviderCommands::Catalog { id }) => {
            let core = build_core(home, StartMode::ReadOnly).await?;
            let entries = core.provider_catalogs(Some(&id)).await?;
            let entry = entries
                .into_iter()
                .next()
                .ok_or_else(|| agents_core::AgentsError::ProviderUnavailable(id.clone()))?;
            if json_mode {
                print_json(true, &entry);
            } else {
                outln!(
                    "{}  {}",
                    display_field(&entry.provider),
                    if entry.error.is_some() {
                        // Diagnostic entry: binary presence was
                        // never checked; the error line below
                        // carries the reason.
                        "unavailable"
                    } else if !entry.runnable {
                        // Catalog-only base (muse): binary may
                        // be present, run is unavailable.
                        "catalog-only"
                    } else if entry.available {
                        "available"
                    } else {
                        "unavailable (binary not installed)"
                    }
                );
                if let Some(label) = &entry.label {
                    outln!("label  {}", display_field(label));
                }
                if let Some(description) = &entry.description {
                    outln!("description  {}", display_field(description));
                }
                if let Some(caps) = &entry.capabilities {
                    // One line; an absent optional flag is
                    // unknown (ACP fork pre-spawn), not false.
                    let opt = |value: Option<bool>| match value {
                        Some(true) => "true",
                        Some(false) => "false",
                        None => "unknown",
                    };
                    outln!(
                        "capabilities  rewind={} fork={} dynamicModes={} mcp={} persistence={} reasoning={}",
                        opt(caps.supports_rewind_conversation),
                        opt(caps.supports_fork_current),
                        caps.supports_dynamic_modes,
                        caps.supports_mcp_servers,
                        caps.supports_session_persistence,
                        caps.supports_reasoning_stream
                    );
                }
                if entry.incomplete == Some(true) {
                    outln!("catalog incomplete: synthetic/partial models, not provider-confirmed");
                }
                if let Some(error) = &entry.error {
                    outln!("catalog error: {}", display_text(&error.to_string()));
                }
                for model in &entry.models {
                    outln!(
                        "model  {}{}  {}",
                        display_field(&model.id),
                        if model.is_default == Some(true) {
                            " (default)"
                        } else {
                            ""
                        },
                        display_field(&model.label)
                    );
                }
                for mode in &entry.modes {
                    outln!(
                        "mode   {}  {}",
                        display_field(&mode.id),
                        display_field(&mode.label)
                    );
                }
            }
            if entry.error.is_some() {
                // Single-id catalog is an explicit probe of one
                // provider, like `provider doctor <id>`: a broken
                // entry (diagnostic config, failed/timed-out
                // refresh) exits 1 after its one report document,
                // with no second error document. Catalog-only
                // (muse) and incomplete-without-error entries are
                // not failures and stay exit 0.
                std::process::exit(1);
            }
            Ok(())
        }
        Commands::Provider(ProviderCommands::Doctor { id }) => {
            let core = build_core(home, StartMode::ReadOnly).await?;
            let overrides = core.load_daemon_config()?.agents.providers;
            let registry = registry_with_overrides(&overrides);
            // Built-in binaries resolve from the provider specs
            // (`agents_providers::builtin_binary`, ACP spec wins),
            // never a CLI-local copy that drifts from them.
            let ids: Vec<String> = match &id {
                Some(id) => vec![id.clone()],
                None => registry.listing_ids(),
            };
            let mut rows = Vec::new();
            // Full missing-env totals beside the rows: the
            // JSON row shape is unchanged (retained names in
            // `missingEnv`, no new field), so the human render
            // reads the total from here to say how many names
            // the retained cap held back.
            let mut missing_env_totals: Vec<usize> = Vec::new();
            let mut any_bad = false;
            // Custom providers resolve their binary from the
            // config override: explicit command first, else the
            // extends chain down to a built-in. Previously every
            // custom id reported unknown-binary (real dogfood).
            let resolve_binary = |pid: &str| -> Option<String> {
                let mut current = pid.to_string();
                for _ in 0..16 {
                    if let Some(binary) = agents_providers::builtin_binary(&current) {
                        // An override command on a built-in id wins.
                        if current == pid {
                            if let Some(command) = overrides
                                .get(pid)
                                .and_then(|over| over.command.as_ref())
                                .and_then(|command| command.binary())
                            {
                                return Some(command.to_string());
                            }
                        }
                        return Some(binary);
                    }
                    let over = overrides.get(&current)?;
                    if let Some(command) =
                        over.command.as_ref().and_then(|command| command.binary())
                    {
                        return Some(command.to_string());
                    }
                    current = over.extends.clone()?;
                }
                None
            };
            for pid in &ids {
                let diagnostic = registry.diagnostic(pid).map(|d| d.error.clone());
                let binary_name = resolve_binary(pid);
                // A binary that answers --version is not `ok`
                // when a declared envPassThrough variable will
                // not reach the child (unset/empty here, invalid,
                // or a refused daemon secret): the provider
                // would start without its key and fail auth.
                // Retained names are capped in the registry;
                // `total` carries the full distinct count for
                // the error text. The doctor JSON shape does
                // not change: `missingEnv` stays the name
                // array, now the retained prefix.
                let missing_env = overrides
                    .get(pid)
                    .map(agents_providers::missing_env_pass_through)
                    .unwrap_or_default();
                if !missing_env.is_empty() {
                    any_bad = true;
                }
                // Terminal extends base: custom mock/muse and
                // disabled/unregistered ids must not probe a
                // binary and report ok/unknown-binary.
                let base = provider_base(&overrides, pid);
                let disabled = overrides.get(pid).and_then(|o| o.enabled) == Some(false);
                let (mut status, version) = if disabled {
                    any_bad = true;
                    ("disabled".to_string(), None)
                } else if registry.get(pid).is_none() && diagnostic.is_none() {
                    any_bad = true;
                    ("not-registered".to_string(), None)
                } else if diagnostic.is_some() {
                    // Before the mock/muse shortcuts: a typo'd
                    // custom-mock/muse config that failed to
                    // register is broken, not ok/catalog-only.
                    any_bad = true;
                    ("broken-config".to_string(), None)
                } else if base == "mock" {
                    ("ok".to_string(), None)
                } else if base == "muse" {
                    // Catalog/availability only: run always
                    // fails ProviderUnavailable (README).
                    any_bad = true;
                    ("catalog-only".to_string(), None)
                } else {
                    match binary_name.as_deref() {
                        None => {
                            any_bad = true;
                            ("unknown-binary".to_string(), None)
                        }
                        Some(binary) => match agents_providers::process::find_binary(binary) {
                            None => {
                                any_bad = true;
                                ("missing".to_string(), None)
                            }
                            Some(path) => {
                                // Bounded probe: capped output,
                                // group-kill on timeout, secret
                                // strip + sanitized PATH, neutral
                                // cwd — a spewing/hanging binary
                                // must not pin memory or outlive
                                // the probe as an orphan.
                                let probe = tokio::task::spawn_blocking(move || {
                                    let mut cmd = agents_core::subprocess::BoundedCommand::new(
                                        &path.to_string_lossy(),
                                        &["--version".to_string()],
                                    );
                                    cmd.timeout = std::time::Duration::from_secs(5);
                                    cmd.stdout_cap = 64 * 1024;
                                    cmd.stderr_cap = 64 * 1024;
                                    cmd.cwd = Some(std::env::temp_dir());
                                    agents_core::subprocess::run_bounded(cmd)
                                })
                                .await;
                                match probe {
                                    Ok(Ok(out)) if out.status.success() => {
                                        ("ok".to_string(), doctor_version(&out.stdout))
                                    }
                                    Ok(Ok(out)) => {
                                        any_bad = true;
                                        (doctor_broken_exit(out.status), None)
                                    }
                                    Ok(Err(agents_core::subprocess::BoundedError::Timeout(_))) => {
                                        any_bad = true;
                                        ("broken (version probe timeout)".to_string(), None)
                                    }
                                    Ok(Err(e)) => {
                                        any_bad = true;
                                        (format!("broken ({e})"), None)
                                    }
                                    Err(e) => {
                                        any_bad = true;
                                        (format!("broken (version probe task: {e})"), None)
                                    }
                                }
                            }
                        },
                    }
                };
                if status == "ok" && !missing_env.is_empty() {
                    status = "missing-env".to_string();
                }
                let env_error = (!missing_env.is_empty()).then(|| {
                    format!(
                        "envPassThrough variable(s) will not reach the provider child: {}{}",
                        display_list(&missing_env.names),
                        if missing_env.hidden() > 0 {
                            format!(", and {} more", missing_env.hidden())
                        } else {
                            String::new()
                        }
                    )
                });
                let error = match (diagnostic, env_error) {
                    (Some(diagnostic), Some(env_error)) => {
                        Some(format!("{diagnostic}; {env_error}"))
                    }
                    (diagnostic, env_error) => diagnostic.or(env_error),
                };
                missing_env_totals.push(missing_env.total);
                rows.push(serde_json::json!({
                    "provider": pid, "status": status, "version": version,
                    "binary": binary_name,
                    "missingEnv": missing_env.names,
                    "auth": "not checked", "error": error,
                }));
            }
            if json_mode {
                print_json(true, &rows);
            } else {
                for (row, missing_total) in rows.iter().zip(&missing_env_totals) {
                    let missing: Vec<&str> = row["missingEnv"]
                        .as_array()
                        .map(|names| names.iter().filter_map(|n| n.as_str()).collect())
                        .unwrap_or_default();
                    outln!(
                        "{:<14}  {}{}{}",
                        display_field(row["provider"].as_str().unwrap_or("")),
                        display_field(row["status"].as_str().unwrap_or("")),
                        row["version"]
                            .as_str()
                            .map(|v| format!("  {}", display_field(v)))
                            .unwrap_or_default(),
                        if missing.is_empty() {
                            String::new()
                        } else {
                            format!(
                                "  missingEnv={}{}",
                                display_list(&missing),
                                if *missing_total > missing.len() {
                                    format!(", and {} more", missing_total - missing.len())
                                } else {
                                    String::new()
                                }
                            )
                        }
                    );
                }
                outln!(
                    "auth: not checked (binary presence/version and envPassThrough delivery only)"
                );
            }
            if id.is_some() && any_bad {
                // The report above is the one output document
                // (JSON array under --json); exit 1 without a
                // second error document. All-providers mode is
                // a survey: it exits 0 and each row carries its
                // own status (docs/development.md).
                std::process::exit(1);
            }
            Ok(())
        }
        Commands::Workspace(WorkspaceCommands::Archive { workspace_id }) => {
            if let Some(payload) = routed(
                &home,
                &daemon_url,
                "workspace.archive",
                serde_json::json!({"workspaceId": workspace_id}),
                600,
            )
            .await?
            {
                if json_mode {
                    print_json(true, &payload["workspace"]);
                } else {
                    outln!("{}  archived", display_field(&workspace_id));
                }
                return Ok(());
            }
            let core = build_core(home, StartMode::Secondary).await?;
            let ws = core.archive_workspace(&workspace_id).await?;
            if json_mode {
                print_json(true, &ws);
            } else {
                outln!("{}  archived", display_field(&ws.workspace_id));
            }
            Ok(())
        }
        Commands::Workspace(WorkspaceCommands::Restore { workspace_id }) => {
            if let Some(payload) = routed(
                &home,
                &daemon_url,
                "workspace.recovery.restore",
                serde_json::json!({"workspaceId": workspace_id}),
                600,
            )
            .await?
            {
                if json_mode {
                    print_json(true, &payload["workspace"]);
                } else {
                    outln!(
                        "{}  restored  {}",
                        display_field(&workspace_id),
                        display_field(payload["workspace"]["cwd"].as_str().unwrap_or_default())
                    );
                }
                return Ok(());
            }
            let core = build_core(home, StartMode::Secondary).await?;
            let ws = core.restore_workspace(&workspace_id).await?;
            if json_mode {
                print_json(true, &ws);
            } else {
                outln!(
                    "{}  restored  {}",
                    display_field(&ws.workspace_id),
                    display_field(&ws.cwd)
                );
            }
            Ok(())
        }
        Commands::Workspace(WorkspaceCommands::Inspect { workspace_id }) => {
            let core = build_core(home, StartMode::ReadOnly).await?;
            let state = core.workspace_recovery_inspect(&workspace_id).await?;
            print_json_always(&state);
            Ok(())
        }
        Commands::Workspace(WorkspaceCommands::Status { workspace_id }) => {
            if let Some(payload) = routed(
                &home,
                &daemon_url,
                "workspace.git.status",
                serde_json::json!({"workspaceId": workspace_id}),
                60,
            )
            .await?
            {
                let status = &payload["status"];
                if json_mode {
                    print_json(true, status);
                } else {
                    print_workspace_status(
                        status["workspaceId"].as_str().unwrap_or(&workspace_id),
                        status["cwd"].as_str().unwrap_or_default(),
                        status["isGitRepository"].as_bool().unwrap_or(false),
                        status["branch"].as_str(),
                        status["head"].as_str(),
                        status["modifiedFiles"].as_u64().unwrap_or(0),
                        status["untrackedFiles"].as_u64().unwrap_or(0),
                        status["clean"].as_bool().unwrap_or(false),
                    );
                }
                return Ok(());
            }
            let core = build_core(home, StartMode::ReadOnly).await?;
            let status = core.workspace_git_status(&workspace_id).await?;
            if json_mode {
                print_json(true, &status);
            } else {
                print_workspace_status(
                    status.workspace_id.as_deref().unwrap_or(&workspace_id),
                    &status.cwd,
                    status.is_git_repository,
                    status.branch.as_deref(),
                    status.head.as_deref(),
                    status.modified_files,
                    status.untracked_files,
                    status.clean,
                );
            }
            Ok(())
        }
        Commands::Workspace(WorkspaceCommands::RunScript {
            workspace_id,
            script,
        }) => {
            // Blank/oversize fields are usage errors before
            // routing, matching the daemon bound, so neither
            // path runs a manifest lookup on a malformed name.
            for (field, value) in [("workspace-id", &workspace_id), ("script", &script)] {
                if value.trim().is_empty()
                    || value.len() > 256
                    || value.chars().any(|c| c.is_control())
                {
                    return Err(agents_core::AgentsError::InvalidConfig(format!(
                        "workspace run-script {field} must be 1..=256 bytes without control characters"
                    )));
                }
            }
            // Routed when the daemon holds the home (its
            // workspace.write gate and eviction-cancel apply);
            // the routed deadline covers the core 120s script
            // bound plus admission. Locally the script runs
            // in a read-only core: it mutates workspace
            // files, never core state.
            let payload = if let Some(payload) = routed(
                &home,
                &daemon_url,
                "workspace.script.run",
                serde_json::json!({"workspaceId": workspace_id, "script": script}),
                180,
            )
            .await?
            {
                payload
            } else {
                let core = build_core(home, StartMode::ReadOnly).await?;
                let result = core
                    .run_workspace_script(&workspace_id, &script)
                    .await
                    .map_err(|error| local_operation_error(error, "workspace_script_run_failed"))?;
                let mut payload =
                    serde_json::to_value(&result).unwrap_or_else(|_| serde_json::json!({}));
                payload["workspaceId"] = serde_json::json!(workspace_id);
                payload
            };
            if json_mode {
                print_json(true, &payload);
            } else {
                // Script output is untrusted terminal text:
                // sanitized like final text, stdout to stdout
                // and stderr to stderr.
                let stdout = payload["stdout"].as_str().unwrap_or_default();
                if !stdout.is_empty() {
                    write_stdout(&display_text(stdout));
                    if !stdout.ends_with('\n') {
                        write_stdout("\n");
                    }
                }
                let stderr = payload["stderr"].as_str().unwrap_or_default();
                if !stderr.is_empty() {
                    eprint!("{}", display_text(stderr));
                    if !stderr.ends_with('\n') {
                        eprintln!();
                    }
                }
            }
            // A settled non-zero script exit is a failed
            // command (exit 1, like a turn that settled in
            // error), with the output above already printed
            // on both paths; the script's own code stays in
            // the --json `exitCode` field.
            if payload["success"].as_bool() != Some(true) {
                std::process::exit(1);
            }
            Ok(())
        }
        Commands::Workspace(WorkspaceCommands::Ls { all, background }) => {
            let core = build_core(home, StartMode::ReadOnly).await?;
            let workspaces = core.list_workspaces_filtered(all, background).await;
            if json_mode {
                print_json(true, &workspaces);
            } else if workspaces.is_empty() {
                outln!("No workspaces.");
            } else {
                for ws in workspaces {
                    outln!(
                        "{:<24}  {}  {}",
                        display_field(&ws.workspace_id),
                        display_field(&ws.cwd),
                        display_field(ws.name())
                    );
                }
            }
            Ok(())
        }
        Commands::Workspace(WorkspaceCommands::Create {
            path,
            kind,
            slug,
            ref_name,
            action,
            idempotency_key,
            background,
            project_id,
        }) => {
            // Resolve relative paths against the CLI caller's
            // cwd before routing: the daemon would otherwise
            // store "." (or resolve it against its own cwd),
            // and later status reads would follow the reader's
            // cwd instead of the workspace's.
            let path = agents_core::canonical_workspace_path(&path);
            if kind != "worktree" && (slug.is_some() || ref_name.is_some()) {
                return Err(agents_core::AgentsError::InvalidConfig(
                    "--slug/--ref-name require --kind worktree".into(),
                ));
            }
            // An explicit --action with nothing to act on was
            // silently dropped on both paths; reject before
            // routing so local and daemon-held homes agree
            // (exit 2 either way).
            if action.is_some()
                && (kind != "worktree" || slug.as_deref().is_none_or(|s| s.trim().is_empty()))
            {
                return Err(agents_core::AgentsError::InvalidConfig(
                    "--action requires --kind worktree and --slug".into(),
                ));
            }
            // Routed params carry only the explicit action
            // (null = daemon default); the local native path
            // defaults here. Sending the defaulted value for a
            // directory workspace would trip the daemon's
            // action-requires-worktree validation.
            let explicit_action = action.clone();
            let action = match action.as_deref() {
                Some("checkout-branch") => "checkout".to_string(),
                Some(other) => other.to_string(),
                None => "branch-off".to_string(),
            };
            if let Some(payload) = routed(
                &home,
                &daemon_url,
                "workspace.create",
                serde_json::json!({"cwd": path, "kind": kind, "worktreeSlug": slug,
                    "refName": ref_name, "action": explicit_action,
                    "background": background.then_some(true),
                    "projectId": project_id,
                    "idempotencyKey": idempotency_key}),
                600,
            )
            .await?
            {
                let ws = &payload["workspace"];
                if json_mode {
                    print_json(true, ws);
                } else {
                    outln!(
                        "{}  {}",
                        display_field(
                            ws["id"]
                                .as_str()
                                .or_else(|| ws["workspaceId"].as_str())
                                .unwrap_or_default()
                        ),
                        display_field(ws["cwd"].as_str().unwrap_or_default())
                    );
                }
                return Ok(());
            }
            let core = build_core(home, StartMode::Secondary).await?;
            let kind = match kind.as_str() {
                "worktree" => WorkspaceKind::Worktree,
                "local_checkout" | "localCheckout" => WorkspaceKind::LocalCheckout,
                "directory" => WorkspaceKind::Directory,
                _ => {
                    return Err(agents_core::AgentsError::InvalidConfig(
                        "unknown workspace kind (worktree|directory|localCheckout)".into(),
                    ))
                }
            };
            // Validate before any side effect, daemon parity:
            // an invalid slug/action or bogus --project-id
            // must not leave an orphan project behind.
            if kind == WorkspaceKind::Worktree {
                if let Some(slug) = &slug {
                    let action = if action == "checkout-branch" {
                        "checkout"
                    } else {
                        action.as_str()
                    };
                    agents_core::AgentsCore::validate_native_worktree_create(
                        slug,
                        ref_name.as_deref(),
                        action,
                    )?;
                } else if ref_name.is_some() {
                    return Err(agents_core::AgentsError::InvalidConfig(
                        "--ref-name requires --slug".into(),
                    ));
                }
            }
            core.preflight_workspace_create(project_id.as_deref())
                .await?;
            let project_id = match project_id {
                Some(id) => id,
                None => core.create_project(&path).await?.project_id,
            };
            // Local path honours the same receipt journal as
            // the daemon, so a key first used through one
            // returns the same workspace through the other.
            // Background is creation-time payload when keyed,
            // a set-after when not (daemon parity).
            let background_opt = background.then_some(true);
            let ws = match (kind, slug, &idempotency_key) {
                (WorkspaceKind::Worktree, Some(slug), Some(key)) => {
                    core.create_native_worktree_workspace_idempotent(
                        &project_id,
                        &path,
                        &slug,
                        ref_name.as_deref(),
                        &action,
                        background_opt,
                        None,
                        key,
                    )
                    .await?
                    .0
                }
                (WorkspaceKind::Worktree, Some(slug), None) => {
                    core.create_native_worktree_workspace_with_background(
                        &project_id,
                        &path,
                        &slug,
                        ref_name.as_deref(),
                        &action,
                        background_opt,
                        None,
                    )
                    .await?
                }
                (_, _, Some(key)) => {
                    core.create_workspace_detailed_idempotent(
                        &project_id,
                        path,
                        kind,
                        None,
                        std::collections::HashMap::new(),
                        background_opt,
                        None,
                        key,
                    )
                    .await?
                    .0
                }
                _ => {
                    core.create_workspace_detailed_with_background(
                        &project_id,
                        path,
                        kind,
                        None,
                        std::collections::HashMap::new(),
                        background_opt,
                        None,
                    )
                    .await?
                }
            };
            if json_mode {
                print_json(true, &ws);
            } else {
                outln!(
                    "{}  {}",
                    display_field(&ws.workspace_id),
                    display_field(&ws.cwd)
                );
            }
            Ok(())
        }
        Commands::Workspace(WorkspaceCommands::Pin { workspace_id }) => {
            // Routed when the daemon holds the home (it
            // publishes the change); `--json` keeps the bare
            // workspace shape on both paths, unwrapping the
            // RPC `{workspace}` payload.
            let local_workspace_id = workspace_id.clone();
            let payload = routed_or_local_workspace_payload(
                &home,
                &daemon_url,
                "workspace.pin.set",
                serde_json::json!({"workspaceId": &workspace_id, "pinned": true}),
                "workspace_pin_set_failed",
                |core| async move { core.set_workspace_pinned(&local_workspace_id, true).await },
            )
            .await?;
            if json_mode {
                print_json(true, &payload["workspace"]);
            } else {
                outln!("{}  pinned", display_field(&workspace_id));
            }
            Ok(())
        }
        Commands::Workspace(WorkspaceCommands::Unpin { workspace_id }) => {
            let local_workspace_id = workspace_id.clone();
            let payload = routed_or_local_workspace_payload(
                &home,
                &daemon_url,
                "workspace.pin.set",
                serde_json::json!({"workspaceId": &workspace_id, "pinned": false}),
                "workspace_pin_set_failed",
                |core| async move { core.set_workspace_pinned(&local_workspace_id, false).await },
            )
            .await?;
            if json_mode {
                print_json(true, &payload["workspace"]);
            } else {
                outln!("{}  unpinned", display_field(&workspace_id));
            }
            Ok(())
        }
        Commands::Workspace(WorkspaceCommands::Title {
            workspace_id,
            title,
            clear,
        }) => {
            // Exactly one of <title>/--clear before routing:
            // a blank title is never the daemon's null-clear
            // by accident (workspace.title.set refuses it).
            let title = match (title, clear) {
                (Some(title), false) if !title.trim().is_empty() => Some(title),
                (None, true) => None,
                (Some(_), false) => {
                    return Err(agents_core::AgentsError::InvalidConfig(
                        "workspace title requires a non-empty title (or --clear)".into(),
                    ));
                }
                _ => {
                    return Err(agents_core::AgentsError::InvalidConfig(
                        "workspace title requires a title or --clear".into(),
                    ));
                }
            };
            let (local_workspace_id, local_title) = (workspace_id.clone(), title.clone());
            let payload = routed_or_local_workspace_payload(
                &home,
                &daemon_url,
                "workspace.title.set",
                serde_json::json!({"workspaceId": &workspace_id, "title": &title}),
                "workspace_title_set_failed",
                |core| async move {
                    core.set_workspace_title(&local_workspace_id, local_title.as_deref())
                        .await
                },
            )
            .await?;
            if json_mode {
                print_json(true, &payload);
            } else if let Some(title) = payload["workspace"]["title"].as_str() {
                outln!(
                    "{}  title {}",
                    display_field(&workspace_id),
                    display_field(title)
                );
            } else {
                outln!("{}  title cleared", display_field(&workspace_id));
            }
            Ok(())
        }
        Commands::Workspace(WorkspaceCommands::Metadata {
            workspace_id,
            metadata,
        }) => {
            let metadata = parse_metadata_arg(&metadata)?;
            let key_count = metadata.len();
            let local_workspace_id = workspace_id.clone();
            let payload = routed_or_local_workspace_payload(
                &home,
                &daemon_url,
                "workspace.metadata.update",
                serde_json::json!({"workspaceId": &workspace_id, "metadata": &metadata}),
                "workspace_metadata_update_failed",
                |core| async move {
                    core.set_workspace_metadata(&local_workspace_id, metadata)
                        .await
                },
            )
            .await?;
            if json_mode {
                print_json(true, &payload);
            } else {
                outln!(
                    "{}  metadata updated ({key_count} keys)",
                    display_field(&workspace_id)
                );
            }
            Ok(())
        }
        Commands::Workspace(WorkspaceCommands::Labels { command }) => {
            match command {
                LabelCommands::Ls => {
                    let core = build_core(home, StartMode::ReadOnly).await?;
                    let labels = core.list_workspace_labels().await;
                    if json_mode {
                        print_json(true, &labels);
                    } else if labels.is_empty() {
                        outln!("No labels.");
                    } else {
                        for label in labels {
                            outln!(
                                "{:<24}  {}",
                                display_field(&label.name),
                                display_field(&label.color)
                            );
                        }
                    }
                }
                // Mutations route through the daemon when it
                // holds the home (title/metadata parity: the
                // daemon publishes and its catalog is live);
                // `--json` keeps the bare label/workspace
                // shape on both paths. `labels ls` above stays
                // an in-process read.
                LabelCommands::Create { name, color } => {
                    let (local_name, local_color) = (name.clone(), color.clone());
                    let label = routed_or_local_label_payload(
                        &home,
                        &daemon_url,
                        "workspace.labels.create",
                        serde_json::json!({"name": &name, "color": &color}),
                        "workspace_labels_create_failed",
                        |core| async move {
                            core.create_workspace_label(&local_name, &local_color).await
                        },
                    )
                    .await?;
                    if json_mode {
                        print_json(true, &label);
                    } else {
                        outln!(
                            "{}  {}",
                            display_field(label["name"].as_str().unwrap_or_default()),
                            display_field(label["color"].as_str().unwrap_or_default())
                        );
                    }
                }
                LabelCommands::Update {
                    name,
                    new_name,
                    color,
                } => {
                    let (local_name, local_new_name, local_color) =
                        (name.clone(), new_name.clone(), color.clone());
                    let label = routed_or_local_label_payload(
                        &home,
                        &daemon_url,
                        "workspace.labels.update",
                        serde_json::json!({
                            "name": &name,
                            "newName": &new_name,
                            "color": &color,
                        }),
                        "workspace_labels_update_failed",
                        |core| async move {
                            core.update_workspace_label(
                                &local_name,
                                local_new_name.as_deref(),
                                local_color.as_deref(),
                            )
                            .await
                        },
                    )
                    .await?;
                    if json_mode {
                        print_json(true, &label);
                    } else {
                        outln!(
                            "{}  {}",
                            display_field(label["name"].as_str().unwrap_or_default()),
                            display_field(label["color"].as_str().unwrap_or_default())
                        );
                    }
                }
                LabelCommands::Delete { name } => {
                    let local_name = name.clone();
                    let label = routed_or_local_label_payload(
                        &home,
                        &daemon_url,
                        "workspace.labels.delete",
                        serde_json::json!({"name": &name}),
                        "workspace_labels_delete_failed",
                        |core| async move { core.delete_workspace_label(&local_name).await },
                    )
                    .await?;
                    if json_mode {
                        print_json(true, &label);
                    } else {
                        outln!(
                            "{}  deleted",
                            display_field(label["name"].as_str().unwrap_or_default())
                        );
                    }
                }
                LabelCommands::Set {
                    workspace_id,
                    names,
                } => {
                    // The daemon caps one set at 1024 entries;
                    // refuse before routing so the local path
                    // gives the same usage error.
                    if names.len() > 1024 {
                        return Err(agents_core::AgentsError::InvalidConfig(
                            "workspace labels set accepts at most 1024 label names".into(),
                        ));
                    }
                    let (local_workspace_id, local_names) = (workspace_id.clone(), names.clone());
                    let payload = routed_or_local_workspace_payload(
                        &home,
                        &daemon_url,
                        "workspace.labels.set",
                        serde_json::json!({"workspaceId": &workspace_id, "labels": &names}),
                        "workspace_labels_set_failed",
                        |core| async move {
                            core.set_workspace_labels(&local_workspace_id, &local_names)
                                .await
                        },
                    )
                    .await?;
                    if json_mode {
                        print_json(true, &payload["workspace"]);
                    } else {
                        let labels: Vec<String> = payload["workspace"]["labels"]
                            .as_array()
                            .map(|items| {
                                items
                                    .iter()
                                    .filter_map(|item| item.as_str().map(str::to_string))
                                    .collect()
                            })
                            .unwrap_or_default();
                        outln!(
                            "{}  {}",
                            display_field(&workspace_id),
                            display_list(&labels)
                        );
                    }
                }
            }
            Ok(())
        }
        Commands::Schedule(ScheduleCommands::Create {
            prompt,
            cron,
            every_ms,
            timezone,
            name,
            max_runs,
            agent_id,
            provider,
            cwd,
            model,
            mode,
            thinking,
            title,
            provider_options,
            feature_values,
            system_prompt,
            mcp_servers,
        }) => {
            let target = match agent_id {
                Some(agent_id) => ScheduleTarget::Agent { agent_id },
                None => ScheduleTarget::NewAgent {
                    provider: provider.ok_or_else(|| {
                        agents_core::AgentsError::InvalidConfig(
                            "schedule create requires --agent-id or --provider with --cwd".into(),
                        )
                    })?,
                    // Blank --cwd refuses before absolutizing:
                    // canonicalizing " " yields "$PWD/ ", a
                    // non-blank path the core check can no
                    // longer see (MCP/RPC refuse the blank form).
                    cwd: {
                        let cwd = cwd.ok_or_else(|| {
                            agents_core::AgentsError::InvalidConfig(
                                "schedule create requires --agent-id or --provider with --cwd"
                                    .into(),
                            )
                        })?;
                        if cwd.trim().is_empty() {
                            return Err(agents_core::AgentsError::InvalidConfig(
                                "schedule target 'new-agent' requires a non-empty 'cwd'".into(),
                            ));
                        }
                        agents_core::canonical_workspace_path(&cwd)
                    },
                    model,
                    mode_id: mode,
                    thinking_option_id: thinking,
                    title,
                    provider_options: parse_provider_options(provider_options)?,
                    feature_values: parse_json_object_flag("--feature-values", feature_values)?,
                    system_prompt,
                    mcp_servers: parse_mcp_servers_flag(mcp_servers)?,
                },
            };
            let core = build_core(home, StartMode::Secondary).await?;
            let cadence = match (cron, every_ms) {
                (Some(expression), None) => ScheduleCadence::Cron {
                    expression,
                    timezone,
                },
                (None, Some(every_ms)) => ScheduleCadence::Every { every_ms },
                _ => {
                    return Err(agents_core::AgentsError::InvalidConfig(
                        "schedule create requires --cron or --every-ms".into(),
                    ))
                }
            };
            let s = core
                .create_schedule_detailed(prompt, cadence, target, name, max_runs)
                .await?;
            if json_mode {
                print_json(true, &s);
            } else {
                // Real status, never hardcoded: a schedule
                // created already at its cap is `completed`.
                outln!(
                    "{}  {}  {}",
                    display_field(&s.id),
                    format!("{:?}", s.status).to_lowercase(),
                    display_field(&s.prompt)
                );
            }
            Ok(())
        }
        Commands::Schedule(ScheduleCommands::Update {
            id,
            prompt,
            cron,
            every_ms,
            timezone,
            name,
            clear_name,
            max_runs,
            clear_max_runs,
        }) => {
            let core = build_core(home, StartMode::Secondary).await?;
            // Timezone alone retimes the existing cron
            // expression; on an interval schedule it is an
            // error, never a silent no-op.
            let cadence = match (cron, every_ms, timezone) {
                (Some(expression), None, timezone) => Some(ScheduleCadence::Cron {
                    expression,
                    timezone,
                }),
                (None, Some(every_ms), _) => Some(ScheduleCadence::Every { every_ms }),
                (None, None, Some(timezone)) => {
                    let existing = core
                        .get_schedule(&id)
                        .await
                        .ok_or_else(|| agents_core::AgentsError::ScheduleNotFound(id.clone()))?;
                    match existing.cadence {
                        ScheduleCadence::Cron { expression, .. } => Some(ScheduleCadence::Cron {
                            expression,
                            timezone: Some(timezone),
                        }),
                        ScheduleCadence::Every { .. } => {
                            return Err(agents_core::AgentsError::InvalidConfig(
                                "--timezone alone retimes a cron schedule; this schedule                                  uses an interval cadence"
                                    .into(),
                            ));
                        }
                    }
                }
                _ => None,
            };
            let s = core
                .update_schedule(
                    &id,
                    ScheduleUpdate {
                        name: if clear_name {
                            Some(None)
                        } else {
                            name.map(Some)
                        },
                        prompt,
                        cadence,
                        max_runs: if clear_max_runs {
                            Some(None)
                        } else {
                            max_runs.map(Some)
                        },
                    },
                )
                .await?;
            if json_mode {
                print_json(true, &s);
            } else {
                outln!(
                    "{}  updated  {}",
                    display_field(&s.id),
                    display_field(&s.prompt)
                );
            }
            Ok(())
        }
        Commands::Schedule(ScheduleCommands::Pause { id }) => {
            let core = build_core(home, StartMode::Secondary).await?;
            let s = core.pause_schedule(&id).await?;
            if json_mode {
                print_json(true, &s);
            } else {
                // Pausing a completed schedule leaves it
                // completed; print that, not `paused`.
                outln!(
                    "{}  {}",
                    display_field(&s.id),
                    format!("{:?}", s.status).to_lowercase()
                );
            }
            Ok(())
        }
        Commands::Schedule(ScheduleCommands::Resume { id }) => {
            let core = build_core(home, StartMode::Secondary).await?;
            let s = core.resume_schedule(&id).await?;
            if json_mode {
                print_json(true, &s);
            } else {
                // Resuming a completed schedule does not
                // reactivate it; print the real status.
                outln!(
                    "{}  {}",
                    display_field(&s.id),
                    format!("{:?}", s.status).to_lowercase()
                );
            }
            Ok(())
        }
        Commands::Schedule(ScheduleCommands::Delete { id }) => {
            let core = build_core(home, StartMode::Secondary).await?;
            core.delete_schedule(&id).await?;
            if json_mode {
                print_json(
                    true,
                    &serde_json::json!({ "scheduleId": id, "deleted": true }),
                );
            } else {
                outln!("{}  deleted", display_field(&id));
            }
            Ok(())
        }
        Commands::Forge { forge, command } => match (forge, command) {
            (Some(forge), Some(command)) => run_forge(forge, command, json_mode).await,
            _ => {
                print_forge_help();
                Ok(())
            }
        },
        Commands::Skills(command) => {
            // Path env vars via `var_os`: a non-UTF-8 path is
            // still a path, not an unset variable.
            let source = std::env::var_os("AGENTS_SKILLS_SOURCE")
                .map(PathBuf::from)
                .unwrap_or_else(|| home.join("skills-source"));
            let user_home = std::env::var_os("HOME")
                .map(PathBuf::from)
                .unwrap_or_else(|| home.clone());
            let controller = std::sync::Arc::new(agents_core::SkillsController::new(
                home.clone(),
                &user_home,
                &source,
            ));
            let print_snapshot = |snap: &agents_core::SkillsSnapshot| {
                if json_mode {
                    print_json(true, snap);
                } else {
                    outln!("state:     {}", display_field(&snap.state));
                    outln!("available: {}", display_list(&snap.available));
                    outln!("installed: {}", display_list(&snap.installed));
                    for op in &snap.operations {
                        outln!(
                            "plan:      {} {}",
                            display_field(op["type"].as_str().unwrap_or("")),
                            display_field(op["name"].as_str().unwrap_or(""))
                        );
                    }
                    if snap.requires_confirmation {
                        outln!("removals pending: re-run with --confirm");
                    }
                }
            };
            match command {
                SkillsCommands::Status => {
                    print_snapshot(&controller.status()?);
                    Ok(())
                }
                SkillsCommands::Select {
                    all,
                    custom,
                    confirm,
                } => {
                    let selection = match (all, custom) {
                        (true, None) => agents_core::SkillSelection::All,
                        (false, Some(names)) => agents_core::SkillSelection::Custom {
                            skills: names
                                .split(',')
                                .map(str::trim)
                                .filter(|n| !n.is_empty())
                                .map(str::to_string)
                                .collect(),
                        },
                        _ => {
                            return Err(agents_core::AgentsError::InvalidConfig(
                                "skills select requires --all or --custom a,b".into(),
                            ))
                        }
                    };
                    let snap = controller.save_selection(selection, confirm)?;
                    print_snapshot(&snap);
                    if snap.requires_confirmation {
                        // Snapshot already printed (pure JSON in
                        // --json mode); exit non-zero without a
                        // second error document.
                        std::process::exit(1);
                    }
                    Ok(())
                }
                SkillsCommands::Reconcile { confirm } => {
                    let snap = controller.reconcile(confirm)?;
                    print_snapshot(&snap);
                    if snap.requires_confirmation {
                        std::process::exit(1);
                    }
                    Ok(())
                }
                SkillsCommands::Uninstall => {
                    print_snapshot(&controller.uninstall()?);
                    Ok(())
                }
                SkillsCommands::ImportLegacy => {
                    let payload = skills_import_legacy_payload(controller.clone()).await?;
                    let imported = payload["imported"].as_bool().unwrap_or(false);
                    if json_mode {
                        print_json(true, &payload);
                    } else {
                        outln!(
                            "{}",
                            if imported {
                                "imported"
                            } else {
                                "nothing to import"
                            }
                        );
                    }
                    Ok(())
                }
            }
        }
        Commands::Schedule(ScheduleCommands::Ls) => {
            let core = build_core(home, StartMode::ReadOnly).await?;
            let schedules = core.list_schedules().await;
            if json_mode {
                print_json(true, &schedules);
            } else if schedules.is_empty() {
                outln!("No schedules.");
            } else {
                for s in schedules {
                    outln!(
                        "{:<10}  {:<10}  {}",
                        display_field(&s.id),
                        format!("{:?}", s.status).to_lowercase(),
                        display_field(&s.prompt)
                    );
                }
            }
            Ok(())
        }
    }
}

/// Forge CLI parity: same trust gate as the daemon dispatch
/// (repo shape, positive number, explicit host validated before
/// any forge CLI spawns; host pinning is GitHub-only today).
async fn run_forge(
    forge: String,
    command: ForgeCommands,
    json_mode: bool,
) -> Result<(), agents_core::AgentsError> {
    if !matches!(forge.as_str(), "github" | "gitlab" | "gitea") {
        return Err(agents_core::AgentsError::InvalidConfig(format!(
            "unknown forge '{forge}' (github|gitlab|gitea)"
        )));
    }
    let payload: serde_json::Value = tokio::task::spawn_blocking(move || {
        use serde_json::json;
        let gate = |repo: &str, number: Option<u64>, host: &Option<String>| {
            agents_core::forge::validate_forge_repo(&forge, repo)
                .map_err(agents_core::AgentsError::InvalidConfig)?;
            if number == Some(0) {
                return Err(agents_core::AgentsError::InvalidConfig(
                    "forge 'number' must be a positive integer".into(),
                ));
            }
            if let Some(host) = host {
                agents_core::forge::validate_forge_host(&forge, host)
                    .map_err(agents_core::AgentsError::InvalidConfig)?;
            }
            Ok::<(), agents_core::AgentsError>(())
        };
        match command {
            ForgeCommands::Pr(ForgePrCommands::View { repo, number, host }) => {
                gate(&repo, Some(number), &host)?;
                match forge.as_str() {
                    "github" => {
                        let c = match &host {
                            Some(h) => agents_core::forge_github::GitHubClient::with_host(
                                &agents_core::forge::normalize_host(h),
                            ),
                            None => agents_core::forge_github::GitHubClient::new(),
                        };
                        // Shared with the daemon RPC: a failed
                        // checks read is `checksError: "<msg>"`
                        // with `checks: []`, success is
                        // `checksError: null` — never silent.
                        c.pull_request_view(&repo, number)
                    }
                    "gitlab" => {
                        let mr = agents_core::forge_gitlab::GitLabClient::new()
                            .merge_request(&repo, number)?;
                        Ok(
                            json!({"number": mr.iid, "title": mr.title, "state": mr.state,
                            "url": mr.web_url, "sourceBranch": mr.source_branch,
                            "targetBranch": mr.target_branch}),
                        )
                    }
                    _ => {
                        let pr = agents_core::forge_gitea::GiteaClient::new()
                            .pull_request(&repo, number)?;
                        Ok(
                            json!({"number": pr.index, "title": pr.title, "state": pr.state,
                            "url": pr.html_url, "headRefName": pr.head.name,
                            "baseRefName": pr.base.name}),
                        )
                    }
                }
            }
            ForgeCommands::Pr(ForgePrCommands::Facts { repo, number, host }) => {
                gate(&repo, Some(number), &host)?;
                let facts = match forge.as_str() {
                    "github" => match &host {
                        Some(h) => agents_core::forge_github::GitHubClient::with_host(
                            &agents_core::forge::normalize_host(h),
                        ),
                        None => agents_core::forge_github::GitHubClient::new(),
                    }
                    .pull_request_facts(&repo, number)?,
                    "gitlab" => agents_core::forge_gitlab::GitLabClient::new()
                        .merge_request_facts(&repo, number)?,
                    _ => agents_core::forge_gitea::GiteaClient::new()
                        .pull_request_facts(&repo, number)?,
                };
                Ok(json!({ "forgeSpecific": facts }))
            }
            ForgeCommands::Pr(ForgePrCommands::Merge {
                repo,
                number,
                host,
                method,
                delete_branch,
            }) => {
                gate(&repo, Some(number), &host)?;
                if forge == "gitlab" && method == "rebase" {
                    return Err(agents_core::AgentsError::InvalidConfig(
                        "gitlab merge does not support --method rebase (merge|squash)".into(),
                    ));
                }
                match forge.as_str() {
                    "github" => match &host {
                        Some(h) => agents_core::forge_github::GitHubClient::with_host(
                            &agents_core::forge::normalize_host(h),
                        ),
                        None => agents_core::forge_github::GitHubClient::new(),
                    }
                    .merge_pull_request(
                        &repo,
                        number,
                        &method,
                        delete_branch,
                    )?,
                    "gitlab" => agents_core::forge_gitlab::GitLabClient::new()
                        .merge_merge_request(&repo, number, method == "squash", delete_branch)?,
                    _ => agents_core::forge_gitea::GiteaClient::new().merge_pull_request(
                        &repo,
                        number,
                        &method,
                        delete_branch,
                    )?,
                }
                Ok(json!({ "merged": true, "number": number }))
            }
            ForgeCommands::Pr(ForgePrCommands::Checkout {
                repo,
                number,
                host,
                cwd,
            }) => {
                gate(&repo, Some(number), &host)?;
                let path = std::path::Path::new(&cwd);
                match forge.as_str() {
                    "github" => match &host {
                        Some(h) => agents_core::forge_github::GitHubClient::with_host(
                            &agents_core::forge::normalize_host(h),
                        ),
                        None => agents_core::forge_github::GitHubClient::new(),
                    }
                    .checkout_pull_request(&repo, number, path)?,
                    "gitlab" => agents_core::forge_gitlab::GitLabClient::new()
                        .checkout_merge_request(&repo, number, path)?,
                    _ => agents_core::forge_gitea::GiteaClient::new()
                        .checkout_pull_request(&repo, number, path)?,
                }
                Ok(json!({ "checkedOut": true, "number": number, "cwd": cwd }))
            }
            ForgeCommands::Pr(ForgePrCommands::Poll { targets, host }) => {
                if forge != "github" {
                    return Err(agents_core::AgentsError::InvalidConfig(
                        "forge pr poll is GitHub-only".into(),
                    ));
                }
                let mut parsed = Vec::new();
                for raw in targets.split(',').map(str::trim).filter(|t| !t.is_empty()) {
                    // Errors never echo the target: it carries
                    // the caller-supplied repo, unbounded here.
                    let (repo, number) = raw.rsplit_once('#').ok_or_else(|| {
                        agents_core::AgentsError::InvalidConfig(
                            "poll target must be owner/repo#number".into(),
                        )
                    })?;
                    let number: u64 = number.parse().map_err(|_| {
                        agents_core::AgentsError::InvalidConfig(
                            "poll target number must be a positive integer".into(),
                        )
                    })?;
                    gate(repo, Some(number), &host)?;
                    parsed.push(agents_core::forge_github::PollTarget {
                        repo: repo.to_string(),
                        number,
                    });
                }
                // Empty after parsing (`--targets ",,,"`) and
                // the one 50-target cap refuse here, before any
                // forge CLI spawns — same `invalid_config` the
                // core/RPC give (docs/forge-providers.md).
                if parsed.is_empty() {
                    return Err(agents_core::AgentsError::InvalidConfig(
                        "forge pr poll requires at least one --targets entry".into(),
                    ));
                }
                if parsed.len() > agents_core::forge_github::MAX_POLL_TARGETS {
                    return Err(agents_core::AgentsError::InvalidConfig(format!(
                        "poll wave has {} targets, cap is {}",
                        parsed.len(),
                        agents_core::forge_github::MAX_POLL_TARGETS
                    )));
                }
                let client = match &host {
                    Some(h) => agents_core::forge_github::GitHubClient::with_host(
                        &agents_core::forge::normalize_host(h),
                    ),
                    None => agents_core::forge_github::GitHubClient::new(),
                };
                let mut budget = agents_core::forge_github::PollBudget::default();
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs() as i64)
                    .unwrap_or(0);
                client.poll_pull_requests(&parsed, &mut budget, now)
            }
            ForgeCommands::Issue(ForgeIssueCommands::Create {
                repo,
                title,
                body,
                host,
            }) => {
                gate(&repo, None, &host)?;
                agents_core::forge::validate_forge_field_cap(
                    "title",
                    &title,
                    agents_core::forge::MAX_FORGE_TITLE_BYTES,
                )
                .map_err(agents_core::AgentsError::InvalidConfig)?;
                agents_core::forge::validate_forge_field_cap(
                    "body",
                    &body,
                    agents_core::forge::MAX_FORGE_BODY_BYTES,
                )
                .map_err(agents_core::AgentsError::InvalidConfig)?;
                let url = match forge.as_str() {
                    "github" => match &host {
                        Some(h) => agents_core::forge_github::GitHubClient::with_host(
                            &agents_core::forge::normalize_host(h),
                        ),
                        None => agents_core::forge_github::GitHubClient::new(),
                    }
                    .create_issue(&repo, &title, &body)?,
                    "gitlab" => agents_core::forge_gitlab::GitLabClient::new()
                        .create_issue(&repo, &title, &body)?,
                    _ => agents_core::forge_gitea::GiteaClient::new()
                        .create_issue(&repo, &title, &body)?,
                };
                Ok(json!({ "url": url }))
            }
            ForgeCommands::Issue(ForgeIssueCommands::Close {
                repo,
                number,
                comment,
                host,
            }) => {
                gate(&repo, Some(number), &host)?;
                if let Some(comment) = &comment {
                    agents_core::forge::validate_forge_field_cap(
                        "comment",
                        comment,
                        agents_core::forge::MAX_FORGE_BODY_BYTES,
                    )
                    .map_err(agents_core::AgentsError::InvalidConfig)?;
                }
                if forge != "github" {
                    return Err(agents_core::AgentsError::InvalidConfig(
                        "forge issue close is GitHub-only (daemon parity)".into(),
                    ));
                }
                match &host {
                    Some(h) => agents_core::forge_github::GitHubClient::with_host(
                        &agents_core::forge::normalize_host(h),
                    ),
                    None => agents_core::forge_github::GitHubClient::new(),
                }
                .close_issue(&repo, number, comment.as_deref())?;
                Ok(json!({ "closed": true, "number": number }))
            }
        }
    })
    .await
    .map_err(|e| local_forge_error(agents_core::AgentsError::Other(format!("forge task: {e}"))))
    .and_then(|result| result.map_err(local_forge_error))?;
    if json_mode {
        print_json(true, &payload);
    } else {
        print_json_always(&payload);
    }
    Ok(())
}

/// Agent ids become pid-file names under `<home>/workers/`; only a
/// single safe path segment is acceptable (ids are UUIDs in
/// practice). Anything else is refused before touching the
/// filesystem, so `stop ../../x` cannot escape the workers dir.
fn worker_pid_file(home: &std::path::Path, agent_id: &str) -> Option<PathBuf> {
    let safe = !agent_id.is_empty()
        && agent_id.len() <= 128
        && !agent_id.starts_with('.')
        && agent_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
    safe.then(|| home.join("workers").join(format!("{agent_id}.pid")))
}

/// Parse a pid-file body: a plain pid > 1, nothing else. A
/// crafted file must not turn `stop` into signalling every
/// process (`kill(-1, …)`) or init. Pids past `i32::MAX` are
/// refused too: cast to `pid_t` they would wrap negative and
/// name a process group instead of one worker.
fn parse_worker_pid(text: &str) -> Option<u32> {
    let text = text.trim();
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    match text.parse::<u32>() {
        Ok(pid) if pid > 1 && pid <= i32::MAX as u32 => Some(pid),
        _ => None,
    }
}

/// SIGTERM one detached worker by pid, via `libc::kill`
/// directly — never a bare `kill` program resolved through
/// PATH/cwd. Refuses pids that are not a single process
/// (<= 1, or past `i32::MAX` where the `pid_t` cast wraps
/// into process-group territory). Off Unix there is no
/// signal path and the caller reports not-signalled.
fn signal_worker(pid: u32) -> bool {
    if pid <= 1 || pid > i32::MAX as u32 {
        return false;
    }
    #[cfg(unix)]
    {
        // SAFETY: pid is a validated single-process pid (> 1,
        // fits pid_t); kill only delivers SIGTERM to it.
        unsafe { libc::kill(pid as i32, libc::SIGTERM) == 0 }
    }
    #[cfg(not(unix))]
    {
        false
    }
}

/// On Linux, confirm the pid is still our detached worker for
/// this agent (pid reuse after a crash must not signal an
/// unrelated process). Where `/proc` is unavailable the parsed
/// pid is trusted, matching the previous behavior.
fn pid_is_worker(pid: u32, agent_id: &str) -> bool {
    // Capped read: another process's argv can be megabytes; the
    // `--worker <id>` pair sits in our own worker's first args.
    let cmdline = std::fs::File::open(format!("/proc/{pid}/cmdline")).and_then(|file| {
        use std::io::Read;
        let mut buf = Vec::new();
        file.take(64 * 1024).read_to_end(&mut buf)?;
        Ok(buf)
    });
    match cmdline {
        Ok(cmdline) => {
            let args: Vec<&[u8]> = cmdline.split(|b| *b == 0).collect();
            args.windows(2)
                .any(|pair| pair[0] == b"--worker" && pair[1] == agent_id.as_bytes())
        }
        Err(_) => !std::path::Path::new("/proc").exists(),
    }
}

/// Claim the worker pid file for `agent_id`: exclusive flock
/// held for the worker's lifetime, own pid as contents. A
/// second detached worker for the same agent is refused
/// instead of both running (and the pid file naming only
/// one). A stale file (dead pid, no lock) is reclaimed. A
/// live pre-flock worker named in the file also refuses.
fn claim_worker_pid_file(
    home: &std::path::Path,
    agent_id: &str,
) -> Result<(PathBuf, agents_fs::file_lock::FileLock), agents_core::AgentsError> {
    let pid_file = worker_pid_file(home, agent_id).ok_or_else(|| {
        agents_core::AgentsError::Other(format!("invalid agent id for worker: {agent_id}"))
    })?;
    if let Ok(text) = agents_core::read_to_string_capped(&pid_file, 4096) {
        if let Some(pid) = parse_worker_pid(&text) {
            if pid != std::process::id() && pid_is_worker(pid, agent_id) {
                return Err(agents_core::AgentsError::Other(format!(
                    "detached worker {pid} already running for agent {agent_id}"
                )));
            }
        }
    }
    let mut lock = agents_fs::file_lock::FileLock::try_acquire(&pid_file)?.ok_or_else(|| {
        agents_core::AgentsError::Other(format!(
            "detached worker already running for agent {agent_id}"
        ))
    })?;
    lock.write_contents(std::process::id().to_string().as_bytes())?;
    Ok((pid_file, lock))
}

/// Remove the pid file only when it still names this process:
/// a successor's claim must survive our exit.
fn release_worker_pid_file(pid_file: &std::path::Path) {
    let ours = agents_core::read_to_string_capped(pid_file, 4096)
        .ok()
        .and_then(|text| parse_worker_pid(&text))
        == Some(std::process::id());
    if ours {
        let _ = std::fs::remove_file(pid_file);
    }
}

/// Detached worker: run one turn for an existing agent, then exit.
async fn run_worker(
    home: PathBuf,
    agent_id: String,
    prompt: String,
) -> Result<(), agents_core::AgentsError> {
    agents_core::validate_prompt(&prompt)?;
    // Route through the 0700 home creation: a bare
    // create_dir_all here made a missing home (and workers/)
    // with the default loose mode before the core started.
    agents_core::config::ensure_core_home(&home)?;
    agents_core::config::ensure_core_home(&home.join("workers"))?;
    let (pid_file, _claim) = claim_worker_pid_file(&home, &agent_id)?;
    let core = build_core(home.clone(), StartMode::Secondary).await?;
    let result = core.run_agent(&agent_id, &prompt).await;
    release_worker_pid_file(&pid_file);
    match result {
        Ok(r) => match r.error {
            Some(e) => Err(agents_core::AgentsError::Other(e)),
            None => Ok(()),
        },
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod cli_taxonomy_tests {
    use super::*;

    #[test]
    fn worker_prompt_capped() {
        assert_eq!(read_worker_prompt(&b"hi"[..], 4).unwrap(), "hi");
        assert!(read_worker_prompt(&b"12345"[..], 4).is_err());
        assert!(read_worker_prompt(&[0xff][..], 4).is_err());
    }

    #[test]
    fn not_found_taxonomy_local_and_routed() {
        use agents_core::AgentsError as E;
        for (error, code) in [
            (
                E::WorkspaceLabelNotFound("x".into()),
                "workspace_label_not_found",
            ),
            (
                E::QueuedMessageNotFound {
                    agent_id: "a".into(),
                    message_id: "m".into(),
                },
                "queue_message_not_found",
            ),
            (
                E::RewindMessageNotFound {
                    message_id: "m".into(),
                },
                "message_not_found",
            ),
            (E::HostNotFound("h".into()), "host_not_found"),
            (E::PluginNotFound("p".into()), "plugin_not_found"),
            (E::AgentNotFound("a".into()), "agent_not_found"),
            (E::WorkspaceNotFound("w".into()), "workspace_not_found"),
            (E::ScheduleNotFound("s".into()), "schedule_not_found"),
        ] {
            assert_eq!(error_code_exit(&error), (code.to_string(), 3));
        }
        // Routed wrapper and direct daemon flattening both parse.
        for message in [
            "daemon holds this home but routing agent.queue.promote failed (queue_message_not_found: no queued message 'm'); check --daemon-url (ws://127.0.0.1:9) — refusing secondary fallback",
            "message_not_found: rewind target message not found: m",
            "workspace_label_not_found: workspace label not found: x",
            "daemon holds this home but routing host.update failed (host_not_found: no host registration 'h'); check --daemon-url (ws://127.0.0.1:9) — refusing secondary fallback",
            // Routed archive/delete/workspace/plugin/schedule
            // not-found: same code/exit as the local path.
            "daemon holds this home but routing agent.archive failed (agent_not_found: agent not found: a); check --daemon-url (ws://127.0.0.1:9) — refusing secondary fallback",
            "daemon holds this home but routing agent.delete failed (agent_not_found: agent not found: a); check --daemon-url (ws://127.0.0.1:9) — refusing secondary fallback",
            "daemon holds this home but routing workspace.archive failed (workspace_not_found: workspace not found: w); check --daemon-url (ws://127.0.0.1:9) — refusing secondary fallback",
            "daemon holds this home but routing host.probe failed (host_not_found: no host registration 'h'); check --daemon-url (ws://127.0.0.1:9) — refusing secondary fallback",
            "plugin_not_found: plugin 'p' not found",
            "schedule_not_found: schedule not found: s",
        ] {
            let (code, exit) = error_code_exit(&E::Other(message.into()));
            assert_eq!(exit, 3, "{message}");
            assert!(code.ends_with("_not_found"), "{code}");
        }
        assert_eq!(
            error_code_exit(&E::AgentArchived("a".into())),
            ("agent_archived".to_string(), 1)
        );
        assert_eq!(
            error_code_exit(&E::Other("agent_archived: agent a is archived".into())),
            ("agent_archived".to_string(), 1)
        );
        // Routed canonical `invalid_request` presents as the
        // documented CLI alias, same as local InvalidConfig.
        assert_eq!(
            error_code_exit(&E::Other("invalid_request: bad".into())),
            ("invalid_config".to_string(), 2)
        );
        assert_eq!(
            error_code_exit(&E::InvalidConfig("bad".into())),
            ("invalid_config".to_string(), 2)
        );
        assert_eq!(
            error_code_exit(&E::ProviderUnavailable("mock".into())),
            ("provider_unavailable".to_string(), 1)
        );
        // Prose mentioning a code is not that error.
        assert_eq!(
            error_code_exit(&E::Other("provider said agent_not_found: nope".into())),
            ("error".to_string(), 1)
        );
        // Routed session-open failure from an older/host-linked
        // daemon (`agent_run_failed` RPC error) is the settled
        // `turn_failed` code, exit 1 — not flattened `error`.
        assert_eq!(
            error_code_exit(&E::Other(
                "daemon holds this home but routing agent.run failed (agent_run_failed: provider unavailable: bad model); check --daemon-url (ws://127.0.0.1:9) — refusing secondary fallback"
                    .into()
            )),
            ("turn_failed".to_string(), 1)
        );
        // Daemon per-operation fallbacks are preserved, not
        // flattened to `error`: `*_failed`, `*_error`, and
        // `unknown_rpc`, in both parse positions, exit 1.
        for (message, code) in [
            (
                "daemon holds this home but routing agent.create failed (agent_create_failed: boom); check --daemon-url (ws://127.0.0.1:9) — refusing secondary fallback",
                "agent_create_failed",
            ),
            ("workspace_create_failed: boom", "workspace_create_failed"),
            ("plugin_error: boom", "plugin_error"),
            ("host_error: boom", "host_error"),
            ("rpc_error: boom", "rpc_error"),
            (
                "daemon holds this home but routing agent.nope failed (unknown_rpc: unknown rpc agent.nope); check --daemon-url (ws://127.0.0.1:9) — refusing secondary fallback",
                "unknown_rpc",
            ),
            ("unknown_rpc: unknown rpc agent.nope", "unknown_rpc"),
        ] {
            assert_eq!(
                error_code_exit(&E::Other(message.into())),
                (code.to_string(), 1),
                "{message}"
            );
        }
        // Bounded + parse-position only: prose embedding a
        // fallback, an over-long token, and non-snake_case
        // tokens all stay the generic bucket.
        for message in [
            "provider said failed (agent_create_failed: boom)",
            "provider said agent_create_failed: boom",
            "Agent_Create_Failed: boom",
            "agent-create-failed: boom",
            "9lives_failed: boom",
            "unknown_rpc_extra: boom",
        ] {
            assert_eq!(
                error_code_exit(&E::Other(message.into())),
                ("error".to_string(), 1),
                "{message}"
            );
        }
        let long = format!("{}_failed: boom", "a".repeat(64));
        assert_eq!(error_code_exit(&E::Other(long)), ("error".to_string(), 1));
    }

    /// A routed call whose daemon never answers within the
    /// response deadline is the typed timeout taxonomy
    /// (`timeout` / exit 124, like `wait --timeout-secs`), not
    /// exit 1 / `error` — and the message says the daemon may
    /// still complete the request, so the outcome is unknown.
    #[tokio::test]
    async fn routed_daemon_delay_is_timeout_124_outcome_unknown() {
        use futures_util::{SinkExt, StreamExt};
        let home =
            std::env::temp_dir().join(format!("agents-cli-routed-timeout-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join("local-credential"), "test-token").unwrap();
        // Hold the home flock so `routed` takes the daemon path.
        let _lock = agents_fs::file_lock::FileLock::try_acquire(&home.join("paseo.pid"))
            .unwrap()
            .expect("lock free");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        // Fake daemon: hello -> server_info, then swallow the
        // request and never answer it.
        let fake = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let _hello = ws.next().await;
            ws.send(tokio_tungstenite::tungstenite::Message::Text(
                serde_json::json!({
                    "type": "session",
                    "message": { "payload": {
                        "status": "server_info",
                        "features": { "cliAgentRouting": true },
                    }},
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
            let _request = ws.next().await;
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        });
        let error = routed(&home, &url, "agent.create", serde_json::json!({}), 1)
            .await
            .expect_err("delayed daemon must time out");
        fake.abort();
        assert!(
            matches!(error, agents_core::AgentsError::Timeout { .. }),
            "{error:?}"
        );
        assert_eq!(error_code_exit(&error), ("timeout".to_string(), 124));
        let message = error.to_string();
        assert!(message.contains("may still complete"), "{message}");
        assert!(message.contains("outcome unknown"), "{message}");
        drop(_lock);
        let _ = std::fs::remove_dir_all(&home);
    }

    /// Config/agent/workspace settings taxonomy: the daemon
    /// handlers' per-operation fallback codes survive routing
    /// at exit 1, the local generic bucket takes the same
    /// fallback, and typed errors keep their code/exit on
    /// both paths. Metadata/patch shape parsing is the
    /// pre-routing exit-2 gate.
    #[test]
    fn settings_fallback_codes_and_shape_parsing() {
        use agents_core::AgentsError as E;
        for (rpc, code) in [
            ("daemon.config.get", "daemon_config_get_failed"),
            ("daemon.config.update", "daemon_config_update_failed"),
            ("agent.metadata.update", "agent_metadata_update_failed"),
            ("agent.mode.set", "agent_lifecycle_failed"),
            ("workspace.title.set", "workspace_title_set_failed"),
            (
                "workspace.metadata.update",
                "workspace_metadata_update_failed",
            ),
            ("workspace.script.run", "workspace_script_run_failed"),
        ] {
            let routed = E::Other(format!(
                "daemon holds this home but routing {rpc} failed ({code}: boom); \
                 check --daemon-url (ws://127.0.0.1:9) — refusing secondary fallback"
            ));
            assert_eq!(error_code_exit(&routed), (code.to_string(), 1), "{rpc}");
            let local = local_operation_error(E::Other("boom".into()), code);
            assert_eq!(error_code_exit(&local), (code.to_string(), 1), "{rpc}");
        }
        // Typed errors are not flattened into the fallback.
        let local =
            local_operation_error(E::AgentNotFound("a".into()), "agent_metadata_update_failed");
        assert_eq!(error_code_exit(&local), ("agent_not_found".to_string(), 3));
        let local = local_operation_error(
            E::InvalidConfig("bad patch".into()),
            "daemon_config_update_failed",
        );
        assert_eq!(error_code_exit(&local), ("invalid_config".to_string(), 2));
        // Shape parsing: object required, metadata 64 KiB cap
        // on the reserialized object (daemon req_metadata).
        assert!(parse_json_object_arg("config patch", "{}").is_ok());
        for raw in ["[]", "{not json", "null", "42"] {
            assert!(
                matches!(
                    parse_json_object_arg("config patch", raw),
                    Err(E::InvalidConfig(_))
                ),
                "{raw}"
            );
            assert!(
                matches!(parse_metadata_arg(raw), Err(E::InvalidConfig(_))),
                "{raw}"
            );
        }
        let at_cap = format!(r#"{{"k":"{}"}}"#, "x".repeat(64 * 1024 - 8));
        assert!(parse_metadata_arg(&at_cap).is_ok());
        let over_cap = format!(r#"{{"k":"{}"}}"#, "x".repeat(64 * 1024));
        assert!(matches!(
            parse_metadata_arg(&over_cap),
            Err(E::InvalidConfig(_))
        ));
    }

    #[test]
    fn routed_daemon_auth_codes_keep_code_and_local_exit() {
        use agents_core::AgentsError as E;
        // Contract: `daemon password set|clear` against an
        // env-managed password. Local refuses as
        // InvalidConfig (`invalid_config`, exit 2); routed,
        // the daemon's `managed_by_env` is preserved at the
        // same exit, not flattened to `error`/1.
        assert_eq!(
            error_code_exit(&E::InvalidConfig(
                "password is managed by environment and cannot be changed here".into()
            )),
            ("invalid_config".to_string(), 2)
        );
        assert_eq!(
            error_code_exit(&E::Other(
                "daemon holds this home but routing daemon.auth.password.set failed \
                 (managed_by_env: password is managed by environment and cannot be \
                 changed here); check --daemon-url (ws://127.0.0.1:9) — refusing \
                 secondary fallback"
                    .into()
            )),
            ("managed_by_env".to_string(), 2)
        );
        // Every documented non-typed daemon code
        // (docs/rpc-index.md) survives routing at its mapped
        // exit, in both parse positions.
        for (code, exit) in [
            ("managed_by_env", 2),
            ("invalid_password", 2),
            ("current_password_required", 2),
            ("invalid_permission", 2),
            ("invalid_label", 2),
            ("invalid_external_subject", 2),
            ("invalid_channel", 2),
            ("invalid_json", 2),
            ("invalid_hello", 2),
            ("attachments_unsupported", 2),
            ("not_found", 3),
            ("incorrect_password", 1),
            ("invalid_credential", 1),
            ("invitation_expired", 1),
            ("invitation_used", 1),
            ("unauthorized", 1),
            ("password_required", 1),
            ("credential_required", 1),
            ("throttled", 1),
            ("rate_limited", 1),
            ("channel_limit", 1),
            ("too_many_invitations", 1),
            ("too_many_principals", 1),
            ("password_changed", 1),
        ] {
            assert_eq!(
                error_code_exit(&E::Other(format!("{code}: boom"))),
                (code.to_string(), exit),
                "{code}"
            );
            assert_eq!(
                error_code_exit(&E::Other(format!(
                    "daemon holds this home but routing x failed ({code}: boom); \
                     check --daemon-url (ws://127.0.0.1:9) — refusing secondary fallback"
                ))),
                (code.to_string(), exit),
                "routed {code}"
            );
        }
        // Allowlist only: an undocumented daemon code and
        // prose mentioning a listed code stay generic.
        for message in [
            "some_new_code: boom",
            "provider said managed_by_env: nope",
            "managed_by_env_extra: boom",
        ] {
            assert_eq!(
                error_code_exit(&E::Other(message.into())),
                ("error".to_string(), 1),
                "{message}"
            );
        }
    }

    fn config_test_home(tag: &str) -> PathBuf {
        let home =
            std::env::temp_dir().join(format!("agents-cli-config-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join("config.json"), r#"{"version":1}"#).unwrap();
        home
    }

    /// The local `daemon config update` path waits on the
    /// `config.json` flock (up to 10s) plus fsync. That wait
    /// must happen on the blocking pool: on a current-thread
    /// runtime a sibling timer can only fire while the update
    /// is queued if the worker thread is free. The external
    /// holder releases only after the sibling assert, so no
    /// elapsed bound is needed — the sibling completing at
    /// all while the update is still queued is the proof,
    /// however long load stretches it. The queued update
    /// still applies after the release — serialization is
    /// unchanged, only the waiting thread moves.
    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn local_config_update_waits_on_flock_without_pinning_worker() {
        use std::time::Duration;
        let home = config_test_home("flock");
        let held = agents_fs::file_lock::FileLock::acquire(
            &agents_fs::file_lock::lock_path_for(&home.join("config.json")),
            Duration::from_secs(1),
        )
        .unwrap();
        // Release the external flock from another thread, but
        // only once the test signals that the sibling assert
        // has run. The recv timeout is a deadlock failsafe
        // for the pinned-worker regression (the signal can
        // then never be sent), not part of the proof.
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let releaser = std::thread::spawn(move || {
            let _ = release_rx.recv_timeout(Duration::from_secs(30));
            drop(held);
        });
        // Entered signal: the update task announces itself
        // just before entering the payload, so the sibling
        // assert cannot pass vacuously because the update
        // was never scheduled. On a current-thread runtime
        // the task then runs that same poll until it yields
        // at the blocking-pool await — or pins the worker,
        // in which case this test task never resumes and
        // the timeout / unfinished asserts below fail.
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let update = {
            let home = home.clone();
            tokio::spawn(async move {
                let _ = entered_tx.send(());
                local_daemon_config_update_payload(
                    home,
                    serde_json::json!({"daemon": {"appendSystemPrompt": "queued"}}),
                )
                .await
            })
        };
        tokio::time::timeout(Duration::from_secs(30), entered_rx)
            .await
            .expect("update task must start while the flock is held")
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(30),
            tokio::time::sleep(Duration::from_millis(50)),
        )
        .await
        .expect("sibling timer must progress while the update waits on the flock");
        assert!(!update.is_finished(), "update must still wait on the flock");
        let _ = release_tx.send(());
        let payload = tokio::time::timeout(Duration::from_secs(30), update)
            .await
            .expect("update must apply once the flock is released")
            .unwrap()
            .unwrap();
        releaser.join().unwrap();
        assert_eq!(payload["config"]["daemon"]["appendSystemPrompt"], "queued");
        let stored: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(home.join("config.json")).unwrap())
                .unwrap();
        assert_eq!(stored["daemon"]["appendSystemPrompt"], "queued");
        let _ = std::fs::remove_dir_all(&home);
    }

    fn skills_test_dirs(tag: &str) -> (PathBuf, PathBuf, PathBuf) {
        let root =
            std::env::temp_dir().join(format!("agents-cli-skills-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let home = root.join("home");
        let user = root.join("user");
        let source = root.join("source");
        for dir in [&home, &user, &source] {
            std::fs::create_dir_all(dir).unwrap();
        }
        std::fs::write(
            home.join("config.json"),
            r#"{"skills":{"selection":{"mode":"custom","skills":["beta"]}}}"#,
        )
        .unwrap();
        (home, user, source)
    }

    /// The `skills import-legacy` path waits on the
    /// `skills.lock` flock (up to 60s) plus config IO. That
    /// wait must happen on the blocking pool: on a
    /// current-thread runtime a sibling timer can only fire
    /// while the import is queued if the worker thread is
    /// free. The external holder releases only after the
    /// sibling assert, so no elapsed bound is needed — the
    /// sibling completing at all while the import is still
    /// queued is the proof, however long load stretches it.
    /// The queued import still applies after the release —
    /// serialization is unchanged, only the waiting thread
    /// moves.
    #[cfg(unix)]
    #[tokio::test(flavor = "current_thread")]
    async fn skills_import_waits_on_flock_without_pinning_worker() {
        use std::time::Duration;
        let (home, user, source) = skills_test_dirs("flock");
        let controller = std::sync::Arc::new(agents_core::SkillsController::new(
            home.clone(),
            &user,
            &source,
        ));
        let held = agents_fs::file_lock::FileLock::acquire(
            &home.join("skills.lock"),
            Duration::from_secs(1),
        )
        .unwrap();
        // Release the external flock from another thread, but
        // only once the test signals that the sibling assert
        // has run. The recv timeout is a deadlock failsafe
        // for the pinned-worker regression (the signal can
        // then never be sent, and the import's own flock wait
        // runs to 60s), not part of the proof.
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let releaser = std::thread::spawn(move || {
            let _ = release_rx.recv_timeout(Duration::from_secs(30));
            drop(held);
        });
        // Entered signal: the import task announces itself
        // just before entering the payload, so the sibling
        // assert cannot pass vacuously because the import
        // was never scheduled. On a current-thread runtime
        // the task then runs that same poll until it yields
        // at the blocking-pool await — or pins the worker,
        // in which case this test task never resumes and
        // the timeout / unfinished asserts below fail.
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let import = {
            let controller = controller.clone();
            tokio::spawn(async move {
                let _ = entered_tx.send(());
                skills_import_legacy_payload(controller).await
            })
        };
        tokio::time::timeout(Duration::from_secs(30), entered_rx)
            .await
            .expect("import task must start while the flock is held")
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(30),
            tokio::time::sleep(Duration::from_millis(50)),
        )
        .await
        .expect("sibling timer must progress while the import waits on the flock");
        assert!(!import.is_finished(), "import must still wait on the flock");
        let _ = release_tx.send(());
        let payload = tokio::time::timeout(Duration::from_secs(30), import)
            .await
            .expect("import must apply once the flock is released")
            .unwrap()
            .unwrap();
        releaser.join().unwrap();
        assert_eq!(payload["imported"], true);
        let stored: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(home.join("config.json")).unwrap())
                .unwrap();
        assert_eq!(
            stored["agents"]["skills"]["selection"],
            serde_json::json!({"mode": "custom", "skills": ["beta"]})
        );
        assert!(stored.get("skills").is_none(), "legacy section dropped");
        let _ = std::fs::remove_dir_all(home.parent().unwrap());
    }

    /// Local config get/update round-trip: the update payload
    /// reports the applied path and the get payload reads the
    /// stored value back, same shapes as the routed RPCs.
    #[tokio::test(flavor = "current_thread")]
    async fn local_config_get_update_round_trip() {
        let home = config_test_home("roundtrip");
        let updated = local_daemon_config_update_payload(
            home.clone(),
            serde_json::json!({"daemon": {"appendSystemPrompt": "hello"}}),
        )
        .await
        .unwrap();
        assert_eq!(updated["config"]["daemon"]["appendSystemPrompt"], "hello");
        assert!(
            updated["applied"]
                .as_array()
                .unwrap()
                .iter()
                .any(|path| path == "daemon.appendSystemPrompt"),
            "{updated}"
        );
        let view = local_daemon_config_get_payload(home.clone()).await.unwrap();
        assert_eq!(view["config"]["daemon"]["appendSystemPrompt"], "hello");
        let _ = std::fs::remove_dir_all(&home);
    }

    /// Two concurrent local updates serialize on the store
    /// flock: neither field is lost.
    #[tokio::test(flavor = "current_thread")]
    async fn concurrent_local_config_updates_lose_no_fields() {
        let home = config_test_home("concurrent");
        let first = {
            let home = home.clone();
            tokio::spawn(async move {
                local_daemon_config_update_payload(
                    home,
                    serde_json::json!({"daemon": {"appendSystemPrompt": "one"}}),
                )
                .await
            })
        };
        let second = {
            let home = home.clone();
            tokio::spawn(async move {
                local_daemon_config_update_payload(
                    home,
                    serde_json::json!({"agents": {"idleRuntimeCleanup": false}}),
                )
                .await
            })
        };
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();
        let stored: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(home.join("config.json")).unwrap())
                .unwrap();
        assert_eq!(stored["daemon"]["appendSystemPrompt"], "one");
        assert_eq!(stored["agents"]["idleRuntimeCleanup"], false);
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn local_plugin_and_forge_errors_carry_routed_codes() {
        use agents_core::AgentsError as E;
        use agents_plugins::PluginError;
        // Generic plugin failure: `plugin_error`/1 like the
        // routed path, message in flattened routed form.
        let error = local_plugin_error(PluginError::Io {
            plugin: "p".into(),
            message: "boom".into(),
        });
        assert_eq!(error.to_string(), "plugin_error: plugin 'p' io error: boom");
        assert_eq!(error_code_exit(&error), ("plugin_error".to_string(), 1));
        // Typed plugin refusals keep their taxonomy.
        assert_eq!(
            error_code_exit(&local_plugin_error(PluginError::NotFound("p".into()))),
            ("plugin_not_found".to_string(), 3)
        );
        assert_eq!(
            error_code_exit(&local_plugin_error(PluginError::PermissionDenied {
                plugin: "p".into(),
                message: "no".into(),
            })),
            ("permission_denied".to_string(), 1)
        );
        assert_eq!(
            error_code_exit(&local_plugin_error(PluginError::Rpc {
                plugin: "p".into(),
                code: -32602,
                message: "bad params".into(),
            })),
            ("invalid_config".to_string(), 2)
        );
        // A plugin deadline is the typed timeout taxonomy
        // locally (`timeout`/124), matching the daemon's
        // `timeout` wire code routed — in both flattened
        // positions (direct plugin RPC and the routing
        // wrapper) — never `plugin_error`/1.
        let error = local_plugin_error(PluginError::Timeout {
            plugin: "p".into(),
            millis: 30_000,
        });
        assert!(
            matches!(
                error,
                E::Timeout {
                    waited_ms: 30_000,
                    ..
                }
            ),
            "{error:?}"
        );
        assert_eq!(error_code_exit(&error), ("timeout".to_string(), 124));
        for message in [
            "timeout: plugin 'p' timed out after 30000ms",
            "daemon holds this home but routing plugin.tool.call failed \
             (timeout: plugin 'p' timed out after 30000ms); \
             check --daemon-url (ws://127.0.0.1:9) — refusing secondary fallback",
        ] {
            assert_eq!(
                error_code_exit(&E::Other(message.into())),
                ("timeout".to_string(), 124),
                "{message}"
            );
        }
        // Generic forge failure: `forge_error`/1 like the
        // routed path; gate refusals stay exit 2.
        let error = local_forge_error(E::Other("gh exploded".into()));
        assert_eq!(error.to_string(), "forge_error: gh exploded");
        assert_eq!(error_code_exit(&error), ("forge_error".to_string(), 1));
        assert_eq!(
            error_code_exit(&local_forge_error(E::Io(std::io::Error::other("io")))),
            ("forge_error".to_string(), 1)
        );
        assert_eq!(
            error_code_exit(&local_forge_error(E::InvalidConfig("bad repo".into()))),
            ("invalid_config".to_string(), 2)
        );
    }

    #[test]
    fn routed_plugin_deadline_covers_respawn_worst_case() {
        // Every RPC that may respawn + request (or run the
        // 60s usage listing) outwaits the plugin manager's
        // own worst case; provider/worktree keep 600s;
        // answer-free RPCs keep the short deadline.
        for rpc in [
            "plugin.tool.call",
            "plugin.usage.check",
            "usage.list_reports",
            "plugin.tunnel.status",
            "plugin.tunnel.open",
            "plugin.tunnel.close",
            "plugin.provider.status",
            "plugin.provider.catalog",
            "plugin.restart",
            "plugin.reload",
        ] {
            let secs = plugin_routed_timeout_secs(rpc);
            assert!(
                std::time::Duration::from_secs(secs)
                    > agents_plugins::PLUGIN_RESPAWN_REQUEST_WORST_CASE,
                "{rpc}: {secs}s"
            );
            assert!(
                std::time::Duration::from_secs(secs) > agents_plugins::PLUGIN_USAGE_LIST_TIMEOUT,
                "{rpc}: {secs}s"
            );
        }
        for rpc in [
            "plugin.provider.session.run",
            "plugin.worktree.create",
            "plugin.worktree.remove",
            "plugin.worktree.restore",
        ] {
            assert_eq!(plugin_routed_timeout_secs(rpc), 600, "{rpc}");
            // The manager's long answer deadline plus a
            // respawn and both write stages fits inside it,
            // so the daemon's typed plugin timeout settles
            // these calls, not a premature CLI deadline.
            assert!(
                std::time::Duration::from_secs(plugin_routed_timeout_secs(rpc))
                    > agents_plugins::PLUGIN_RESPAWN_LONG_REQUEST_WORST_CASE,
                "{rpc}"
            );
        }
        for rpc in [
            "plugin.list",
            "plugin.logs",
            "plugin.settings.get",
            "plugin.settings.set",
            "plugin.stop",
        ] {
            assert_eq!(plugin_routed_timeout_secs(rpc), 40, "{rpc}");
        }
    }

    #[test]
    fn resolve_daemon_url_explicit_vs_config_derived() {
        let home = std::env::temp_dir().join(format!(
            "agents-cli-resolve-url-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&home).unwrap();
        // Explicit flag/env: blank and every invalid spelling
        // is invalid_config/2 at resolution, whatever the
        // command; a valid loopback URL resolves (trimmed).
        for flag in [
            "",
            "   ",
            "http://127.0.0.1:6767",
            "ws://192.168.1.5:6767",
            "ws://user:pass@127.0.0.1:6767",
            "ws://127.0.0.1:99999",
        ] {
            let error = resolve_daemon_url(&home, Some(flag.into())).unwrap_err();
            assert_eq!(
                error_code_exit(&error),
                ("invalid_config".to_string(), 2),
                "{flag:?}: {error}"
            );
        }
        assert_eq!(
            resolve_daemon_url(&home, Some(" ws://127.0.0.1:6767 ".into())).unwrap(),
            "ws://127.0.0.1:6767"
        );
        // No flag, no config: loopback default.
        assert_eq!(
            resolve_daemon_url(&home, None).unwrap(),
            "ws://127.0.0.1:6767"
        );
        // Config-derived non-loopback listen resolves as-is
        // (a legitimate bind; the connect gate refuses the
        // credential at exit 1, pinned in daemon_client) —
        // it is not a usage error at resolution.
        std::fs::write(
            home.join("config.json"),
            r#"{"version":1,"daemon":{"listen":"192.168.1.5:7001"}}"#,
        )
        .unwrap();
        assert_eq!(
            resolve_daemon_url(&home, None).unwrap(),
            "ws://192.168.1.5:7001"
        );
        // An explicit valid flag wins over the config listen.
        assert_eq!(
            resolve_daemon_url(&home, Some("ws://127.0.0.1:9".into())).unwrap(),
            "ws://127.0.0.1:9"
        );
        // Unparseable daemon.listen names the config as
        // invalid_config/2 instead of silently using the
        // default address.
        std::fs::write(
            home.join("config.json"),
            r#"{"version":1,"daemon":{"listen":"not-a-listen"}}"#,
        )
        .unwrap();
        let error = resolve_daemon_url(&home, None).unwrap_err();
        assert_eq!(
            error_code_exit(&error),
            ("invalid_config".to_string(), 2),
            "{error}"
        );
        assert!(error.to_string().contains("daemon.listen"), "{error}");
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn local_auth_errors_carry_machine_codes() {
        use agents_daemon::auth::AuthError as A;
        // Every auth failure keeps its daemon machine code
        // locally (pair/principals/revoke/password), at the
        // routed exit: `invalid_*` shape refusals 2,
        // `not_found` 3, capacity/store/credential refusals 1.
        for (error, code, exit) in [
            (A::InvalidPermission, "invalid_permission", 2),
            (A::EmptyPermissions, "invalid_permission", 2),
            (A::InvalidLabel, "invalid_label", 2),
            (A::InvalidExternalSubject, "invalid_external_subject", 2),
            (A::InvalidPassword, "invalid_password", 2),
            (A::NotFound, "not_found", 3),
            (A::InvalidCredential, "invalid_credential", 1),
            (A::InvitationExpired, "invitation_expired", 1),
            (A::InvitationUsed, "invitation_used", 1),
            (A::TooManyInvitations, "too_many_invitations", 1),
            (A::TooManyPrincipals, "too_many_principals", 1),
            (
                A::PermissionDenied(vec!["access.manage".into()]),
                "permission_denied",
                1,
            ),
            (A::AuthorityChanged, "permission_denied", 1),
            (A::PasswordChanged, "password_changed", 1),
            (
                A::Io(std::io::Error::other("disk gone")),
                "auth_store_error",
                1,
            ),
        ] {
            let error = local_auth_error(error);
            assert_eq!(error_code_exit(&error), (code.to_string(), exit), "{error}");
            // Flattened routed form: `code: message`.
            assert!(
                error.to_string().starts_with(&format!("{code}: ")),
                "{error}"
            );
        }
        // Documented exception: local env-managed password
        // refusal stays `invalid_config`/2 (routed keeps
        // `managed_by_env`/2, pinned above).
        let error = local_auth_error(A::ManagedByEnv);
        assert_eq!(error_code_exit(&error), ("invalid_config".to_string(), 2));
        assert!(
            error
                .to_string()
                .contains("password is managed by environment and cannot be changed here"),
            "{error}"
        );
        // CLI context rides after the code prefix.
        let error = local_auth_error_with_context(
            A::InvalidPermission,
            Some("bogus.perm (expected comma-separated permissions)".into()),
        );
        assert_eq!(
            error_code_exit(&error),
            ("invalid_permission".to_string(), 2)
        );
        assert!(error.to_string().contains("bogus.perm"), "{error}");
    }

    #[test]
    fn stdout_broken_pipe_exits_141_not_panic() {
        // Child-spawning commands ignore SIGPIPE, so a closed
        // stdout pipe arrives as EPIPE: exit 141 (128+SIGPIPE,
        // like the read-only signal death), other write
        // failures exit 1. Neither is println!'s panic (101).
        assert_eq!(
            stdout_error_exit(&std::io::Error::from(std::io::ErrorKind::BrokenPipe)),
            141
        );
        assert_eq!(
            stdout_error_exit(&std::io::Error::from(std::io::ErrorKind::StorageFull)),
            1
        );
        let mut buf: Vec<u8> = Vec::new();
        write_stdout_to(&mut buf, "hello\n");
        assert_eq!(buf, b"hello\n");
    }

    #[test]
    fn sigpipe_reignored_for_child_spawning_commands_only() {
        // Provider/forge/git/ssh/plugin/daemon children: death
        // mid-write is EPIPE, never exit 141. Read-only
        // commands keep SIG_DFL (`ls | head` dies quietly).
        for args in [
            vec!["agents", "run", "hi"],
            vec!["agents", "create"],
            vec!["agents", "switch", "a", "mock", "--prompt", "hi"],
            vec!["agents", "fork", "a"],
            vec!["agents", "rewind", "a", "m"],
            vec!["agents", "mode", "a", "plan"],
            vec!["agents", "model", "a", "some-model"],
            vec![
                "agents", "forge", "github", "pr", "view", "--repo", "o/r", "--number", "1",
            ],
            vec!["agents", "workspace", "ls"],
            vec!["agents", "host", "ls"],
            vec!["agents", "provider", "ls"],
            vec!["agents", "plugin", "ls"],
            vec!["agents", "daemon", "principals"],
        ] {
            let cli = Cli::try_parse_from(&args).unwrap();
            assert!(
                command_spawns_children(cli.command.as_ref().unwrap()),
                "{args:?}"
            );
        }
        for args in [
            vec!["agents", "ls"],
            vec!["agents", "logs", "a"],
            vec!["agents", "status"],
            vec!["agents", "inspect", "a"],
            vec!["agents", "archive", "a"],
            vec!["agents", "delete", "a"],
        ] {
            let cli = Cli::try_parse_from(&args).unwrap();
            assert!(
                !command_spawns_children(cli.command.as_ref().unwrap()),
                "{args:?}"
            );
        }
    }

    #[test]
    fn settled_exit_only_when_dispatched() {
        assert_eq!(settled_exit(false, false, Some("boom")), Some(1));
        assert_eq!(settled_exit(false, true, None), Some(130));
        assert_eq!(settled_exit(false, true, Some("boom")), Some(130));
        assert_eq!(settled_exit(false, false, None), None);
        // Still queued: the result is an earlier drain's.
        assert_eq!(settled_exit(true, false, Some("boom")), None);
        assert_eq!(
            payload_settled_exit(&serde_json::json!({
                "queued": false, "canceled": false, "error": "boom", "code": "turn_failed"
            })),
            Some(1)
        );
    }

    #[test]
    fn human_display_escapes_terminal_injection() {
        // ESC/OSC, CR row-forging, BEL/BS, C1, DEL, bidi: all
        // visible escapes, none reach the terminal raw.
        let hostile = "x\u{1b}[2J\u{1b}]8;;http://evil\u{7}link\rforged\u{8}\u{85}\u{7f}\u{202e}y";
        let field = display_field(hostile).to_string();
        assert!(!field.chars().any(|c| c.is_control()), "{field:?}");
        assert!(field.contains("\\x1b[2J"), "{field}");
        assert!(field.contains("\\rforged"), "{field}");
        // Single-line fields cannot forge rows; body text keeps
        // its newline/tab layout but still escapes ESC/CR.
        assert_eq!(display_field("a\nb\tc").to_string(), "a\\nb\\tc");
        assert_eq!(display_text("a\nb\tc\u{1b}[31m\r"), "a\nb\tc\\x1b[31m\\r");
        // Ordinary text (incl. unicode) is untouched.
        assert_eq!(display_field("título — ok").to_string(), "título — ok");
        assert_eq!(
            display_list(&["a\u{1b}b".to_string(), "c".to_string()]),
            "a\\x1bb, c"
        );
        // Fields cap at 8192 bytes plus the truncation
        // marker; exact fit is whole; body text is uncapped.
        assert_eq!(display_field(&"x".repeat(8192)).to_string().len(), 8192);
        let capped = display_field(&"x".repeat(100_000)).to_string();
        assert!(
            capped.len() <= 8192 + "…[truncated]".len(),
            "{}",
            capped.len()
        );
        assert!(capped.ends_with("…[truncated]"), "{capped}");
        assert_eq!(display_text(&"x".repeat(100_000)).len(), 100_000);
        // List count cap: 10k entries render the first 64
        // plus the `and N more` marker, never the tail;
        // exactly-at-cap and small lists are unchanged.
        let many: Vec<String> = (0..10_000).map(|i| format!("item-{i}")).collect();
        let listed = display_list(&many);
        assert!(listed.starts_with("item-0, item-1, "), "{listed}");
        assert!(listed.ends_with(", and 9936 more"), "{listed}");
        assert!(!listed.contains("item-64"), "{listed}");
        assert_eq!(listed.matches(", ").count(), MAX_DISPLAY_LIST_ITEMS);
        let at_cap: Vec<String> = (0..64).map(|i| format!("item-{i}")).collect();
        assert_eq!(display_list(&at_cap), at_cap.join(", "));
        assert_eq!(display_list(&["a".to_string()]), "a");
        // Borrowed &str items render the same, capped per item.
        assert_eq!(display_list(&["a\u{1b}b", "c"]), "a\\x1bb, c");
        assert_eq!(display_list::<String>(&[]), "");
    }

    #[test]
    fn argv_json_prescan_respects_terminator() {
        let scan = |args: &[&str]| argv_requests_json(args.iter().map(std::ffi::OsString::from));
        assert!(scan(&["--json", "ls"]));
        assert!(scan(&["ls", "--json"]));
        assert!(scan(&["--json=true", "ls"]));
        assert!(!scan(&["ls"]));
        // After `--` the token is positional data, not the flag.
        assert!(!scan(&["run", "--", "--json"]));
        assert!(!scan(&["run", "--", "--json", "--bogus"]));
        assert!(scan(&["--json", "run", "--", "prompt"]));
        // A value spelling is not the flag.
        assert!(!scan(&["run", "--prompt=--json"]));
        assert!(!scan(&["--jsonx", "ls"]));
    }

    #[test]
    fn cli_parity_plugin_status_doctor_logs_status_forge() {
        use agents_plugins::PluginStatus;
        // Local `plugin ls` human status is the daemon's
        // lowercase serde spelling, not Debug casing; pin it
        // against the serialized form so they cannot drift.
        for status in [
            PluginStatus::Running,
            PluginStatus::Stopped,
            PluginStatus::Crashed,
            PluginStatus::Failed,
        ] {
            assert_eq!(
                plugin_status_label(status),
                serde_json::to_value(status).unwrap().as_str().unwrap()
            );
        }
        // Doctor: empty/blank first --version line is null,
        // a real line is trimmed; broken exit renders once.
        assert_eq!(doctor_version(b""), None);
        assert_eq!(doctor_version(b"  \n1.2.3\n"), None);
        assert_eq!(
            doctor_version(b"  tool 1.2.3 \n"),
            Some("tool 1.2.3".into())
        );
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(
                doctor_broken_exit(std::process::ExitStatus::from_raw(1 << 8)),
                "broken (exit 1)"
            );
            assert_eq!(
                doctor_broken_exit(std::process::ExitStatus::from_raw(9)),
                "broken (signal 9)"
            );
        }
        // `logs --after-seq 0` is a clap usage error (exit 2),
        // never the tail page; >= 1 and --before-seq 0 parse.
        assert!(Cli::try_parse_from(["agents", "logs", "a", "--after-seq", "0"]).is_err());
        assert!(Cli::try_parse_from(["agents", "logs", "a", "--after-seq", "1"]).is_ok());
        assert!(Cli::try_parse_from(["agents", "logs", "a", "--before-seq", "0"]).is_ok());
        // Before-seq page: a malformed row/page errors instead
        // of being silently dropped to a shorter history.
        assert!(parse_logs_items(&serde_json::json!({"items": []}))
            .unwrap()
            .is_empty());
        let err = parse_logs_items(&serde_json::json!({"items": [{"bogus": 1}]})).unwrap_err();
        assert_eq!(err.cli_exit_code(), 1, "{err}");
        assert!(parse_logs_items(&serde_json::json!({})).is_err());
        assert!(parse_logs_items(&serde_json::json!({"items": {}})).is_err());
        // Bare forge (with/without a forge name) is the help
        // shape `run` answers before daemon-URL validation;
        // a real forge command is not.
        for args in [vec!["agents", "forge"], vec!["agents", "forge", "github"]] {
            let cli = Cli::try_parse_from(&args).unwrap();
            assert!(
                matches!(cli.command, Some(Commands::Forge { command: None, .. })),
                "{args:?}"
            );
        }
        let cli = Cli::try_parse_from([
            "agents", "forge", "github", "pr", "view", "--repo", "o/r", "--number", "1",
        ])
        .unwrap();
        assert!(!matches!(
            cli.command,
            Some(Commands::Forge { command: None, .. })
        ));
        // `run` answers bare forge help before daemon-URL
        // validation (is_bare_forge check precedes
        // resolve_daemon_url there): the same bad URL that
        // validation rejects for a real command cannot turn
        // bare forge help into an error.
        let cli = Cli::try_parse_from([
            "agents",
            "--daemon-url",
            "ws://example.com:6767",
            "forge",
            "github",
        ])
        .unwrap();
        assert!(is_bare_forge(&cli.command));
        assert!(resolve_daemon_url(
            std::path::Path::new("/tmp/agents-cli-parity-home"),
            cli.daemon_url.clone(),
        )
        .is_err());
        let cli =
            Cli::try_parse_from(["agents", "--daemon-url", "ws://example.com:6767", "status"])
                .unwrap();
        assert!(!is_bare_forge(&cli.command));
        // `status --json` home is always a JSON string: a
        // non-UTF-8 home renders lossy instead of panicking
        // in `json!`.
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt;
            let home = PathBuf::from(std::ffi::OsString::from_vec(vec![
                b'/', b'h', 0xff, b'/', b'x',
            ]));
            let daemon = DaemonStatus {
                running: true,
                listen: Some("127.0.0.1:6767".to_string()),
            };
            let doc = status_json(&home, 2, 1, &["mock".to_string()], &daemon);
            assert_eq!(doc["home"], serde_json::json!("/h\u{fffd}/x"));
            assert_eq!(doc["agents"], 2);
            assert_eq!(doc["running"], 1);
            assert_eq!(
                doc["daemon"],
                serde_json::json!({"running": true, "listen": "127.0.0.1:6767"})
            );
        }
        let doc = status_json(
            std::path::Path::new("/home/u"),
            0,
            0,
            &[],
            &DaemonStatus {
                running: false,
                listen: None,
            },
        );
        assert_eq!(doc["home"], serde_json::json!("/home/u"));
        assert_eq!(
            doc["daemon"],
            serde_json::json!({"running": false, "listen": null})
        );
        // Human daemon line spellings.
        assert_eq!(
            daemon_status_line(&DaemonStatus {
                running: true,
                listen: Some("127.0.0.1:6767".into())
            }),
            "running (127.0.0.1:6767)"
        );
        assert_eq!(
            daemon_status_line(&DaemonStatus {
                running: true,
                listen: None
            }),
            "running (listen unknown)"
        );
        assert_eq!(
            daemon_status_line(&DaemonStatus {
                running: false,
                listen: None
            }),
            "not running"
        );
    }

    #[test]
    fn workspace_create_rpc_aliases_parse() {
        // RPC/MCP spellings the handler already normalized
        // (`checkout-branch` -> `checkout`, `localCheckout` ->
        // LocalCheckout) must reach it: clap used to reject
        // both before dispatch, leaving those branches dead.
        let cli = Cli::try_parse_from([
            "agents",
            "workspace",
            "create",
            "/tmp/ws",
            "--kind",
            "localCheckout",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Some(Commands::Workspace(WorkspaceCommands::Create { kind, .. }))
                if kind == "localCheckout"
        ));
        let cli = Cli::try_parse_from([
            "agents",
            "workspace",
            "create",
            "/tmp/ws",
            "--kind",
            "worktree",
            "--slug",
            "feat-x",
            "--action",
            "checkout-branch",
            "--ref-name",
            "main",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Some(Commands::Workspace(WorkspaceCommands::Create { action, .. }))
                if action.as_deref() == Some("checkout-branch")
        ));
    }

    #[test]
    fn logs_fetch_params_cursor_whole_turns_and_envelope() {
        let fetch = |overrides: &dyn Fn(&mut LogsFetch<'_>)| {
            let mut fetch = LogsFetch {
                agent_id: "a1",
                limit: 200,
                after_seq: None,
                before_seq: None,
                direction: None,
                cursor: None,
                epoch: None,
                retirement_count: None,
                whole_turns: false,
                subagent_id: None,
            };
            overrides(&mut fetch);
            logs_fetch_params(&fetch)
        };
        // Subagent projection rides only when set (RPC shape);
        // an empty id is a usage error before routing.
        assert_eq!(
            fetch(&|f| f.subagent_id = Some("child1")).unwrap()["subagentId"],
            "child1"
        );
        assert!(fetch(&|f| f.subagent_id = Some("")).is_err());
        // Tail default; wholeTurns always rides (RPC shape).
        assert_eq!(
            fetch(&|_| {}).unwrap(),
            serde_json::json!({
                "agentId": "a1", "direction": "tail", "limit": 200, "wholeTurns": false,
            })
        );
        // Seq flags + epoch/retirement flags compose the cursor.
        assert_eq!(
            fetch(&|f| {
                f.after_seq = Some(7);
                f.epoch = Some("e1");
                f.retirement_count = Some(2);
                f.whole_turns = true;
            })
            .unwrap(),
            serde_json::json!({
                "agentId": "a1", "direction": "after", "limit": 200, "wholeTurns": true,
                "cursor": { "seq": 7, "epoch": "e1", "retirementCount": 2 },
            })
        );
        assert_eq!(
            fetch(&|f| f.before_seq = Some(0)).unwrap()["direction"],
            "before"
        );
        // --cursor JSON: alone pages after (seq 0 allowed, RPC
        // parity), explicit nulls strip, direction before flips.
        let cursor = r#"{"seq":0,"epoch":null,"retirementCount":null}"#;
        assert_eq!(
            fetch(&|f| f.cursor = Some(cursor)).unwrap(),
            serde_json::json!({
                "agentId": "a1", "direction": "after", "limit": 200, "wholeTurns": false,
                "cursor": { "seq": 0 },
            })
        );
        let cursor = r#"{"seq":9,"epoch":"e9","retirementCount":3}"#;
        let params = fetch(&|f| {
            f.cursor = Some(cursor);
            f.direction = Some("before");
            f.limit = 1;
            f.whole_turns = true;
        })
        .unwrap();
        assert_eq!(params["direction"], "before");
        assert_eq!(
            params["cursor"],
            serde_json::json!({ "seq": 9, "epoch": "e9", "retirementCount": 3 })
        );
        assert_eq!(params["wholeTurns"], true);
        // Every malformed combination is a usage error (exit 2)
        // before routing, never a reinterpreted page.
        for bad in [
            fetch(&|f| f.cursor = Some("nope")),
            fetch(&|f| f.cursor = Some(r#"{"epoch":"e"}"#)),
            fetch(&|f| f.cursor = Some(r#"{"seq":-1}"#)),
            fetch(&|f| f.cursor = Some(r#"{"seq":1.5}"#)),
            fetch(&|f| f.cursor = Some(r#"{"seq":1,"bogus":2}"#)),
            fetch(&|f| f.cursor = Some(r#"{"seq":1,"epoch":"  "}"#)),
            fetch(&|f| f.cursor = Some(r#"{"seq":1,"retirementCount":-1}"#)),
            fetch(&|f| {
                f.cursor = Some(r#"{"seq":1}"#);
                f.direction = Some("tail");
            }),
            fetch(&|f| f.direction = Some("after")),
            fetch(&|f| {
                f.direction = Some("before");
                f.after_seq = Some(1);
            }),
            fetch(&|f| {
                f.direction = Some("after");
                f.before_seq = Some(1);
            }),
            fetch(&|f| f.epoch = Some("e1")),
            fetch(&|f| f.retirement_count = Some(1)),
            fetch(&|f| {
                f.after_seq = Some(1);
                f.epoch = Some("");
            }),
            fetch(&|f| {
                f.cursor = Some(r#"{"seq":1}"#);
                f.after_seq = Some(1);
            }),
            fetch(&|f| f.after_seq = Some(i64::MAX as u64 + 1)),
            fetch(&|f| f.cursor = Some(r#"{"seq":9223372036854775808}"#)),
            fetch(&|f| f.limit = 0),
            fetch(&|f| f.limit = 1001),
            fetch(&|f| f.agent_id = ""),
        ] {
            let err = bad.unwrap_err();
            assert_eq!(err.cli_exit_code(), 2, "{err}");
        }
        // Clap conflicts/values: cursor vs seq/epoch flags,
        // direction spelling; whole-turns parses.
        for args in [
            vec![
                "agents",
                "logs",
                "a",
                "--cursor",
                r#"{"seq":1}"#,
                "--after-seq",
                "1",
            ],
            vec![
                "agents",
                "logs",
                "a",
                "--cursor",
                r#"{"seq":1}"#,
                "--epoch",
                "e",
            ],
            vec!["agents", "logs", "a", "--direction", "sideways"],
        ] {
            assert!(Cli::try_parse_from(&args).is_err(), "{args:?}");
        }
        assert!(Cli::try_parse_from([
            "agents",
            "logs",
            "a",
            "--whole-turns",
            "--direction",
            "before",
            "--cursor",
            r#"{"seq":1,"epoch":"e","retirementCount":0}"#,
        ])
        .is_ok());

        // Envelope: full wire payload, exact MCP key set,
        // transport keys dropped.
        let page = serde_json::json!({
            "agentId": "a1", "items": [], "rows": [], "retirements": [{"seq": 3}],
            "epoch": "e1", "direction": "after", "reset": true, "staleCursor": true,
            "gap": false, "window": {"minSeq": 1, "maxSeq": 9, "nextSeq": 10},
            "hasOlder": true, "hasNewer": false, "startSeq": 5, "endSeq": 9,
            "retirementCount": 2, "requestId": "cli-1-agent.logs",
        });
        let payload = logs_page_payload("a1", &page).unwrap();
        assert_eq!(payload["epoch"], "e1");
        assert_eq!(payload["reset"], true);
        assert_eq!(payload["staleCursor"], true);
        assert_eq!(payload["window"]["maxSeq"], 9);
        assert_eq!(payload["retirements"][0]["seq"], 3);
        assert!(payload.get("requestId").is_none(), "{payload}");
        let mut keys: Vec<&str> = payload
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "agentId",
                "direction",
                "endSeq",
                "epoch",
                "gap",
                "hasNewer",
                "hasOlder",
                "items",
                "reset",
                "retirementCount",
                "retirements",
                "rows",
                "staleCursor",
                "startSeq",
                // Additive with the projected child fetch
                // (loop 59 unit 7); null on root pages.
                "subagentId",
                "window",
            ]
        );
        // Omitted fields (JSONL fallback / older daemon) fill
        // null/false/[] with the same keys; agentId falls back
        // to the requested id.
        let payload = logs_page_payload("a9", &serde_json::json!({ "items": [] })).unwrap();
        assert_eq!(payload["agentId"], "a9");
        assert_eq!(payload["epoch"], serde_json::Value::Null);
        assert_eq!(payload["retirementCount"], serde_json::Value::Null);
        assert_eq!(payload["window"], serde_json::Value::Null);
        assert_eq!(payload["reset"], false);
        assert_eq!(payload["hasOlder"], false);
        assert_eq!(payload["rows"], serde_json::json!([]));
        assert_eq!(payload["retirements"], serde_json::json!([]));
        // Present-but-malformed arrays/rows error, never an
        // silently emptied page.
        for bad in [
            serde_json::json!({ "items": {} }),
            serde_json::json!({ "items": [], "rows": {} }),
            serde_json::json!({ "items": [], "retirements": 1 }),
            serde_json::json!({ "items": [{ "bogus": 1 }] }),
            serde_json::json!([]),
        ] {
            assert!(logs_page_payload("a1", &bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn routed_plugin_payload_unwraps_like_local() {
        // call/settings/tunnel unwrap to exactly what the
        // local manager path prints; no wrapper keys survive.
        for rpc in [
            "plugin.tool.call",
            "plugin.tunnel.status",
            "plugin.tunnel.open",
            "plugin.tunnel.close",
            "plugin.provider.status",
            "plugin.worktree.create",
        ] {
            let out = normalize_routed_plugin_payload(
                rpc,
                serde_json::json!({
                    "pluginId": "p", "tool": "echo", "providerId": "ssh",
                    "result": { "echo": { "a": 1 } },
                }),
                &[],
            );
            assert_eq!(out, serde_json::json!({ "echo": { "a": 1 } }), "{rpc}");
        }
        for rpc in ["plugin.settings.get", "plugin.settings.set"] {
            let out = normalize_routed_plugin_payload(
                rpc,
                serde_json::json!({ "pluginId": "p", "settings": { "theme": "dark" } }),
                &[],
            );
            assert_eq!(out, serde_json::json!({ "theme": "dark" }), "{rpc}");
        }
        let out = normalize_routed_plugin_payload(
            "plugin.usage.check",
            serde_json::json!({ "report": { "used": 1 } }),
            &[],
        );
        assert_eq!(out, serde_json::json!({ "used": 1 }));
        let out = normalize_routed_plugin_payload(
            "usage.list_reports",
            serde_json::json!({ "error": null }),
            &[
                serde_json::json!({ "report": { "used": 1 } }),
                serde_json::json!({ "report": { "used": 2 } }),
            ],
        );
        assert_eq!(
            out,
            serde_json::json!({ "reports": [{ "used": 1 }, { "used": 2 }] })
        );
        // Logs/list/lifecycle keep their payload shape.
        for rpc in [
            "plugin.logs",
            "plugin.list",
            "plugin.restart",
            "plugin.reload",
        ] {
            let payload = serde_json::json!({ "plugins": [] });
            assert_eq!(
                normalize_routed_plugin_payload(rpc, payload.clone(), &[]),
                payload,
                "{rpc}"
            );
        }
    }
}

#[cfg(test)]
mod worker_pid_tests {
    use super::*;

    #[test]
    fn pid_file_rejects_traversal_ids() {
        let home = std::path::Path::new("/home/x");
        assert!(worker_pid_file(home, "abc-123").is_some());
        for bad in [
            "../etc/passwd",
            "a/b",
            "a\\b",
            "..",
            ".hidden",
            "",
            "a b",
            "a\0b",
        ] {
            assert!(worker_pid_file(home, bad).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn pid_parse_rejects_signal_tricks() {
        assert_eq!(parse_worker_pid("1234\n"), Some(1234));
        // Past i32::MAX the pid_t cast wraps negative (process
        // group); a crafted pid file must not reach libc::kill.
        for bad in [
            "-1",
            "0",
            "1",
            "12x",
            "",
            "1 2",
            "+12",
            "2147483648",
            "4294967295",
        ] {
            assert_eq!(parse_worker_pid(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn signal_worker_refuses_non_single_pids() {
        // None of these may signal anything: init/every-process
        // and wrapped process-group pids are refused outright,
        // and a pid far past any live process just fails.
        for pid in [0, 1, i32::MAX as u32 + 1, u32::MAX] {
            assert!(!signal_worker(pid), "{pid}");
        }
        #[cfg(unix)]
        assert!(!signal_worker(i32::MAX as u32));
    }

    #[test]
    fn worker_claim_refuses_double_and_release_only_own() {
        let home = std::env::temp_dir().join(format!(
            "agents-worker-claim-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(home.join("workers")).unwrap();
        let (pid_file, claim) = claim_worker_pid_file(&home, "abc-123").unwrap();
        assert_eq!(
            parse_worker_pid(&std::fs::read_to_string(&pid_file).unwrap()),
            Some(std::process::id())
        );
        // Second claim while the flock is held: refused.
        assert!(claim_worker_pid_file(&home, "abc-123").is_err());
        // Release removes only our own record.
        std::fs::write(&pid_file, "424242").unwrap();
        release_worker_pid_file(&pid_file);
        assert!(pid_file.exists(), "successor record must survive");
        drop(claim);
        // Stale unlocked file is reclaimed.
        let (_pid_file, _claim2) = claim_worker_pid_file(&home, "abc-123").unwrap();
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn own_pid_is_not_a_worker_for_an_agent() {
        // This test process has no --worker argument.
        if std::path::Path::new("/proc").exists() {
            assert!(!pid_is_worker(std::process::id(), "abc-123"));
        }
    }
}

#[cfg(test)]
mod cli_doc_tests {
    use super::*;

    /// Drift test for docs/cli.md: the marker table must list
    /// exactly the leaf command paths in the clap tree (the forge
    /// positional is not a subcommand, so `forge pr view` covers
    /// all three forges), and each row's routing class must
    /// match `EXPECTED_ROUTING` beside the dispatch in `run`.
    #[test]
    fn cli_doc_table_matches_clap_tree() {
        fn walk(command: &clap::Command, prefix: &str, out: &mut Vec<String>) {
            let subcommands: Vec<&clap::Command> = command
                .get_subcommands()
                .filter(|sub| sub.get_name() != "help")
                .collect();
            if subcommands.is_empty() {
                if !prefix.is_empty() {
                    out.push(prefix.to_string());
                }
                return;
            }
            for sub in subcommands {
                let path = if prefix.is_empty() {
                    sub.get_name().to_string()
                } else {
                    format!("{prefix} {}", sub.get_name())
                };
                walk(sub, &path, out);
            }
        }
        let mut expected = Vec::new();
        walk(&Cli::command(), "", &mut expected);
        expected.sort();

        let doc = include_str!("../../../docs/cli.md");
        let begin = doc
            .find("<!-- cli-commands:begin -->")
            .expect("cli-commands:begin marker");
        let end = doc
            .find("<!-- cli-commands:end -->")
            .expect("cli-commands:end marker");
        assert!(begin < end, "cli-commands markers out of order");
        let rows: Vec<(String, String)> = doc[begin..end]
            .lines()
            .filter(|line| line.starts_with("| `"))
            .map(|line| {
                let cells: Vec<&str> = line.split('|').map(str::trim).collect();
                assert_eq!(cells.len(), 4, "malformed cli doc row: {line}");
                assert!(
                    matches!(
                        cells[2],
                        "in-process" | "daemon if it holds home" | "daemon required"
                    ),
                    "unknown routing class in cli doc row: {line}"
                );
                (cells[1].trim_matches('`').to_string(), cells[2].to_string())
            })
            .collect();
        let paths: Vec<String> = rows.iter().map(|(path, _)| path.clone()).collect();
        assert_eq!(paths, expected, "docs/cli.md table drifted from clap tree");
        let expected_routing: Vec<(String, String)> = EXPECTED_ROUTING
            .iter()
            .map(|(path, class)| (path.to_string(), class.to_string()))
            .collect();
        assert_eq!(
            rows, expected_routing,
            "docs/cli.md routing classes drifted from EXPECTED_ROUTING beside dispatch"
        );
    }

    /// Every visible subcommand and argument carries help text:
    /// a flag added without a doc comment shows up in `--help`
    /// as a bare name with no explanation. The hidden
    /// `--worker` flag (internal detached-worker mode) is the
    /// one exemption, via its hide flag.
    #[test]
    fn every_visible_command_and_arg_has_help() {
        fn walk(command: &clap::Command, path: &str, missing: &mut Vec<String>) {
            let about = command
                .get_long_about()
                .or_else(|| command.get_about())
                .map(|text| text.to_string())
                .unwrap_or_default();
            if about.trim().is_empty() {
                missing.push(format!("{path}: subcommand has no help"));
            }
            for arg in command.get_arguments() {
                if arg.is_hide_set() {
                    continue;
                }
                let help = arg
                    .get_long_help()
                    .or_else(|| arg.get_help())
                    .map(|text| text.to_string())
                    .unwrap_or_default();
                if help.trim().is_empty() {
                    missing.push(format!("{path}: arg `{}` has no help", arg.get_id()));
                }
            }
            for sub in command
                .get_subcommands()
                .filter(|sub| sub.get_name() != "help")
            {
                walk(sub, &format!("{path} {}", sub.get_name()), missing);
            }
        }
        let mut missing = Vec::new();
        walk(&Cli::command(), "agents", &mut missing);
        assert!(
            missing.is_empty(),
            "visible commands/args without help:\n{}",
            missing.join("\n")
        );
    }

    /// Aliases are consistent: every `ls` answers to `list`
    /// (and `queue list` to `ls`), every `delete` to `remove`
    /// and every `remove` to `delete`, all visible in help.
    #[test]
    fn list_remove_aliases_are_consistent() {
        fn walk(command: &clap::Command, path: &str, bad: &mut Vec<String>) {
            for sub in command
                .get_subcommands()
                .filter(|sub| sub.get_name() != "help")
            {
                let aliases: Vec<&str> = sub.get_visible_aliases().collect();
                let want = match sub.get_name() {
                    "ls" => Some("list"),
                    "list" => Some("ls"),
                    "delete" => Some("remove"),
                    "remove" => Some("delete"),
                    _ => None,
                };
                if let Some(want) = want {
                    if !aliases.contains(&want) {
                        bad.push(format!(
                            "{path} {}: missing visible alias {want}",
                            sub.get_name()
                        ));
                    }
                }
                walk(sub, &format!("{path} {}", sub.get_name()), bad);
            }
        }
        let mut bad = Vec::new();
        walk(&Cli::command(), "agents", &mut bad);
        assert!(bad.is_empty(), "alias drift:\n{}", bad.join("\n"));
        // The aliases parse to the canonical commands.
        for args in [
            vec!["agents", "list"],
            vec!["agents", "remove", "a1"],
            vec!["agents", "queue", "ls", "a1"],
            vec!["agents", "workspace", "list"],
            vec!["agents", "workspace", "labels", "list"],
            vec!["agents", "workspace", "labels", "remove", "bug"],
            vec!["agents", "schedule", "remove", "s1"],
            vec!["agents", "host", "delete", "h1"],
            vec!["agents", "provider", "list"],
            vec!["agents", "plugin", "list"],
            vec!["agents", "plugin", "worktree", "delete", "p", "{}"],
        ] {
            assert!(Cli::try_parse_from(&args).is_ok(), "{args:?}");
        }
    }

    /// Top-level and every group command carry an `Examples:`
    /// after-help block; a new group without one fails here.
    #[test]
    fn top_and_groups_have_examples() {
        fn walk(command: &clap::Command, path: &str, bad: &mut Vec<String>) {
            let is_group = command
                .get_subcommands()
                .any(|sub| sub.get_name() != "help");
            if is_group {
                let after = command
                    .get_after_long_help()
                    .or_else(|| command.get_after_help())
                    .map(|text| text.to_string())
                    .unwrap_or_default();
                if !after.contains("Examples:") || !after.contains("agents ") {
                    bad.push(format!("{path}: no Examples after_help"));
                }
            }
            for sub in command
                .get_subcommands()
                .filter(|sub| sub.get_name() != "help")
            {
                walk(sub, &format!("{path} {}", sub.get_name()), bad);
            }
        }
        let mut bad = Vec::new();
        walk(&Cli::command(), "agents", &mut bad);
        assert!(bad.is_empty(), "examples drift:\n{}", bad.join("\n"));
    }

    /// `completion <shell>` parses for every shell, rejects
    /// others, and generates a script naming the real tree.
    #[test]
    fn completion_shells_generate() {
        for shell in ["bash", "elvish", "fish", "powershell", "zsh"] {
            let cli = Cli::try_parse_from(["agents", "completion", shell]).unwrap();
            assert!(completion_shell(&cli.command).is_some(), "{shell}");
            let mut command = Cli::command();
            let mut script = Vec::new();
            clap_complete::generate(
                completion_shell(&cli.command).unwrap(),
                &mut command,
                "agents",
                &mut script,
            );
            let script = String::from_utf8(script).unwrap();
            assert!(script.contains("agents"), "{shell}");
            assert!(script.contains("workspace"), "{shell}: {script:.200}");
            assert!(script.contains("completion"), "{shell}");
        }
        assert!(Cli::try_parse_from(["agents", "completion", "tcsh"]).is_err());
        assert!(Cli::try_parse_from(["agents", "completion"]).is_err());
    }

    /// Daemon presence from flock + trusted discovery, and
    /// `daemon stop` identity refusals: stale records never
    /// read as running, a held flock with unverified records
    /// reads running/listen-unknown and refuses to signal.
    #[cfg(unix)]
    #[test]
    fn daemon_status_flock_discovery_and_stop_refusals() {
        let home = std::env::temp_dir().join(format!(
            "agents-cli-daemon-status-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&home).unwrap();
        let pid = std::process::id();
        let write_discovery = |record_pid: u32, server_id: &str| {
            std::fs::write(
                home.join("daemon-listen.json"),
                serde_json::json!({
                    "version": 1,
                    "pid": record_pid,
                    "listen": "127.0.0.1:6767",
                    "serverId": server_id,
                })
                .to_string(),
            )
            .unwrap();
        };
        // Stale discovery + pid record, no flock: not running,
        // stop is the no-op, never a signal to the named pid.
        write_discovery(pid, "srv-1");
        std::fs::write(
            home.join("agents-core.pid"),
            serde_json::json!({"pid": pid}).to_string(),
        )
        .unwrap();
        assert_eq!(
            daemon_status(&home),
            DaemonStatus {
                running: false,
                listen: None
            }
        );
        assert_eq!(verified_daemon(&home).unwrap(), None);

        // Hold the flock like a daemon, records agreeing:
        // running with the discovery listen.
        let mut lock = agents_fs::file_lock::FileLock::try_acquire(&home.join("agents-core.pid"))
            .unwrap()
            .unwrap();
        lock.write_contents(serde_json::json!({"pid": pid}).to_string().as_bytes())
            .unwrap();
        assert_eq!(
            daemon_status(&home),
            DaemonStatus {
                running: true,
                listen: Some("127.0.0.1:6767".to_string())
            }
        );
        // But stop still refuses: this test process is not an
        // agents-daemon and the server identity does not
        // verify — and nothing is signalled (we are alive).
        let err = verified_daemon(&home).unwrap_err();
        assert!(err.to_string().contains("refusing to signal"), "{err}");
        // Discovery pid mismatch: running, listen unknown.
        write_discovery(pid + 1, "srv-1");
        assert_eq!(
            daemon_status(&home),
            DaemonStatus {
                running: true,
                listen: None
            }
        );
        assert!(verified_daemon(&home).is_err());
        drop(lock);
        let _ = std::fs::remove_dir_all(&home);
    }

    /// Grep-level honesty pins for doc statements that were
    /// wrong against the code (loop 49 audit): each corrected
    /// claim stays, each false claim stays out. Behavioural
    /// coverage lives with the owning crates; this only stops
    /// the prose regressing.
    #[test]
    fn docs_honesty_pins() {
        let custom = include_str!("../../../docs/custom-providers.md");
        // Empty `command` on a built-in unregisters it (the
        // diagnostic path), it does not keep it registered.
        assert!(custom.contains("unregisters the built-in"));
        assert!(!custom.contains("keeps the built-in registered"));
        assert!(!custom.contains("the the"), "duplicated-word typo");
        assert!(custom.contains("so a core provider such as `ollama`"));
        assert!(!custom.contains("so a the core"));
        // Model/thinking labels are optional, falling back to id.
        assert!(custom.contains("Display name in the UI (falls back to `id`)"));
        assert!(custom.contains("legacy alias `paseoTools`"));
        assert!(custom.contains("Claude-only: tool names to disable"));

        let providers = include_str!("../../../docs/providers.md");
        assert!(providers.contains("unproven ACP specs"));
        assert!(providers.contains("are registered anyway"));
        assert!(!providers.contains("Copilot, Antigravity, Muse Code (catalog/library)"));

        let architecture = include_str!("../../../docs/architecture.md");
        assert!(architecture.contains("provider ls|catalog|doctor"));
        assert!(architecture.contains("workspace labels ls"));
        // Routing prose lives in cli.md#routing only;
        // architecture.md links there instead of restating the
        // per-command classes (the restatement drifted).
        assert!(!architecture.contains("workspace ls|inspect|status"));
        assert!(architecture.contains("[cli.md](cli.md#routing)"));
        for needle in [
            "Daemon-if-it-holds-home commands route",
            "Daemon-required commands act on state",
            "`plugin tunnel\nstatus|open|close`",
            "`workspace status`",
            "the `logs`\ntimeline fetch (`agent.logs`)",
            "`daemon password set|clear`",
            "`host probe|update`",
            "`plugin call|ls`",
            "list|promote|withdraw",
            "`permission respond`",
            "`plugin logs|reload|restart|stop`",
            "`plugin tunnel",
            "<home>/daemon-listen.json",
        ] {
            assert!(!architecture.contains(needle), "architecture: {needle}");
        }

        // Deliberate CLI gaps stay documented in cli.md:
        // plugin-managed worktree creation is RPC-only, and
        // `run` sends neither prompt field.
        let cli = include_str!("../../../docs/cli.md");
        assert!(cli.contains("Plugin-managed\nworktree creation is RPC-only"));
        assert!(cli.contains("`worktreeManagerPluginId` (plus optional `worktreeRequest`"));
        assert!(cli.contains("sends neither `activeTurnBehavior` nor a\nclient `messageId`"));
        // Loop 52 CLI parity claims stay in cli.md.
        for needle in [
            "`--after-seq 0` is a usage error (exit `2`)",
            "`logs --json` prints the full `agent.logs` wire payload",
            "replaces the previous bare `items` array",
            "`--whole-turns` extends the page to",
            "Human `plugin ls` prints the lowercase status spelling",
            "with empty output reports `null`, never",
            "`broken (exit 1)` for a nonzero",
            "`status --json` prints `{home, agents, running, providers,",
            "daemon: {running, listen}}`",
            "`daemon stop` (Unix) stops the daemon holding this home",
            "An unverified holder is",
            "`agents completion <bash|elvish|fish|powershell|zsh>` prints a",
            "every `ls` also answers to",
            "`workspace.pin.set` /",
            "bare",
            "`{name, color}` label",
            "a corrupt `server-id` / invalid `AGENTS_CORE_SERVER_ID`",
            "an OS bind",
            "forge` and `agents forge <name>` print forge help and exit",
            // Loop 55 CLI parity: workspace-create RPC aliases,
            // host ls selfServerId, skills source + flock.
            "`--kind localCheckout`",
            "`--action checkout-branch`",
            "`host ls --json` prints `{hosts, selfServerId}`",
            "`$AGENTS_SKILLS_SOURCE`",
            "`skills.lock` flock serializes",
        ] {
            assert!(cli.contains(needle), "cli.md: {needle}");
        }

        // Every plugin-example README that tells the reader to
        // reload must state the daemon prerequisite (reload is
        // daemon-required; without one it errors).
        for (name, readme) in [
            (
                "auto-check",
                include_str!("../../../plugin-examples/auto-check/README.md"),
            ),
            (
                "git-tools",
                include_str!("../../../plugin-examples/git-tools/README.md"),
            ),
            (
                "provider-template",
                include_str!("../../../plugin-examples/provider-template/README.md"),
            ),
            (
                "reference-python",
                include_str!("../../../plugin-examples/reference-python/README.md"),
            ),
            (
                "tunnel-ssh",
                include_str!("../../../plugin-examples/tunnel-ssh/README.md"),
            ),
            (
                "usage-quota",
                include_str!("../../../plugin-examples/usage-quota/README.md"),
            ),
            (
                "webhook-notify",
                include_str!("../../../plugin-examples/webhook-notify/README.md"),
            ),
            (
                "worktree-git",
                include_str!("../../../plugin-examples/worktree-git/README.md"),
            ),
            (
                "plugin-examples",
                include_str!("../../../plugin-examples/README.md"),
            ),
        ] {
            assert!(
                readme.contains("With the daemon running")
                    && readme.contains("reload needs the daemon"),
                "{name} README reload prerequisite"
            );
            assert!(
                !readme.contains("Run `agents plugin reload <id>` after editing config"),
                "{name} README bare reload instruction"
            );
        }
        let plugins = include_str!("../../../docs/plugins.md");
        assert!(plugins.contains("reload needs the daemon"));

        // Loop 56 CI/docs honesty: docs drift tests must be
        // triggered by any docs change, and the corrected
        // glossary/docker/schedule/OpenCode claims stay.
        let rust_yml = include_str!("../../../.github/workflows/rust.yml");
        assert_eq!(rust_yml.matches("- \"docs/**\"").count(), 2);
        // Root docs the drift tests pin must trigger the
        // workflow on both push and pull_request, or a
        // README/SECURITY/PORTING-only change merges
        // without the tests that read them ever running.
        for path in [
            "README.md",
            "SECURITY.md",
            "PORTING.md",
            "REMAINING.md",
            "PORTING_STATUS.md",
        ] {
            assert_eq!(
                rust_yml.matches(&format!("- \"{path}\"")).count(),
                2,
                "rust.yml trigger for {path}"
            );
        }
        let glossary = include_str!("../../../docs/glossary.md");
        assert!(!glossary.contains("source.kind"));
        assert!(glossary.contains("`workspace.create.request` `kind` field"));
        assert!(glossary.contains("`package.json` `scripts`"));
        assert!(glossary.contains("no supervised **Service** concept"));
        let docker = include_str!("../../../docs/docker.md");
        assert!(docker.contains("`python3` is not in the image"));
        let plugin_readme = include_str!("../../../plugin-examples/README.md");
        assert!(plugin_readme.contains("does not contain"));
        let data_model = include_str!("../../../docs/data-model.md");
        assert!(data_model.contains("`expiresAt` is legacy-only"));
        assert!(data_model.contains("the `target` is fixed at creation"));
        assert!(custom.contains("Not wired in the Rust build yet"));
        assert!(!custom.contains("installs its bridge package"));

        let providers_lib = include_str!("../../agents-providers/src/lib.rs");
        assert!(providers_lib.contains("opencode-acp"));
        assert!(providers_lib.contains("registered unproven"));
        assert!(!providers_lib.contains("CLI-based providers: Claude Code"));

        // Loop 57 docs honesty: plugin-example timeouts split
        // by kind (30s prompt vs 540s long vs 60s usage list),
        // connected-host tool count, daemon-client create/prompt,
        // glossary fork/hook, queue attachments/senderKind/
        // guidance/promote payload, schedule plugin provider,
        // architecture permission exceptions.
        assert!(plugin_readme.contains("provider session runs and worktree"));
        assert!(plugin_readme.contains("create/remove/restore after 540s"));
        assert!(plugin_readme.contains("one 60s total deadline"));
        assert!(!plugin_readme.contains("contribution calls after 30s"));
        let provider_template =
            include_str!("../../../plugin-examples/provider-template/README.md");
        assert!(provider_template.contains("540s session-run timeout"));
        assert!(!provider_template.contains("30s request timeout"));
        assert!(!provider_template.contains("inside the 30s host timeout"));
        let provider_template_py =
            include_str!("../../../plugin-examples/provider-template/plugin.py");
        assert!(provider_template_py.contains("540s session-run timeout"));
        assert!(!provider_template_py.contains("30s request timeout"));
        let worktree_readme = include_str!("../../../plugin-examples/worktree-git/README.md");
        assert!(worktree_readme.contains("540s"));
        let usage_readme = include_str!("../../../plugin-examples/usage-quota/README.md");
        assert!(usage_readme.contains("60s total"));
        assert!(usage_readme.contains("30s timeout"));

        let connected = include_str!("../../../docs/connected-hosts.md");
        assert!(connected.contains("the 25 `serverId` tools"));
        assert!(connected.contains("The 25 tools marked `serverId`"));
        assert!(!connected.contains("23 `serverId` tools"));
        // Loop 59: the forwarded-call deadline exemption list
        // in connected-hosts.md matches host-link
        // `call_timeout` (list reads + agent create/archive/
        // delete are long RPCs, labels.list exempt though not
        // forwardable today).
        assert!(connected
            .contains("`agent.list` and `workspace.list`, which refresh external state on"));
        assert!(connected.contains("`agent.create`, `agent.archive`, and `agent.delete`, which do"));
        assert!(connected.contains("`workspace.labels.list` is exempt in the deadline table"));

        let readme = include_str!("../../../README.md");
        assert!(readme.contains("With `--create` it instead"));
        assert!(readme.contains("adding `--prompt TEXT`"));
        assert!(readme.contains("--create --prompt \"Say hello\""));

        assert!(glossary.contains("at its current context"));
        assert!(glossary.contains("Native provider fork only"));
        assert!(!glossary.contains("conversation at a chosen point"));
        assert!(glossary.contains("`agent.state`, `agent.removed`,"));
        assert!(glossary.contains("no `before`/`after` position"));
        assert!(!glossary.contains("subject.operation.position"));
        assert!(!glossary.contains("declares whether the core waits"));

        let lifecycle = include_str!("../../../docs/agent-lifecycle.md");
        assert!(lifecycle.contains("there is no attachment upload or storage"));
        assert!(!lifecycle.contains("Inline images are first saved as uploads"));
        assert!(!lifecycle.contains("Attachments upload to the host before"));
        assert!(!lifecycle.contains("draft with its text and attachments"));
        assert!(lifecycle.contains("optional `senderKind` (`human` | `agent` | `system`"));
        assert!(lifecycle.contains("status, behavior,\nguidance}"));
        assert!(lifecycle.contains("queued, status, finalText, error, code, canceled}"));

        assert!(data_model.contains("A plugin-contributed provider never satisfies"));
        assert!(!data_model.contains("provider may register later (plugin providers"));

        assert!(architecture.contains("`agent.unsubscribe.request`"));
        assert!(architecture.contains("`daemon.auth.pairing.redeem.request`"));
        assert!(!architecture.contains("Every RPC and outbound fan-out is permission-gated"));

        // Loop 59 docs honesty: provider API keys do pass
        // through the core (inherited known vars, configured
        // `env` stored in config.json, `envPassThrough`), hub
        // agent.create's field is `prompt` not `initialPrompt`,
        // cli.md's child-spawning list includes mode/model, and
        // daemon-client exits 130 on turn_canceled.
        let security = include_str!("../../../SECURITY.md");
        assert!(security.contains("Provider API keys still pass through the core"));
        assert!(security.contains("stored as written in `<home>/config.json`"));
        assert!(!security.contains("never stores or transmits provider API keys"));
        for doc in [architecture, providers] {
            assert!(!doc.contains("never manages API keys"));
            assert!(!doc.contains("never manages provider API keys"));
        }
        assert!(architecture.contains("configured provider env (API keys included)"));
        assert!(providers.contains("API keys reach the adapter's child"));
        let development = include_str!("../../../docs/development.md");
        assert!(!development.contains("never manages provider API keys"));
        assert!(development.contains("provider `env`/`envPassThrough`"));
        let hub = include_str!("../../../docs/hub.md");
        assert!(hub.contains("omit\n`prompt` (the initial-prompt field"));
        assert!(hub.contains("`initialPrompt` is not an"));
        assert!(!hub.contains("omit\n`initialPrompt`"));
        assert!(cli.contains("`rewind`, `mode`, `model`, `forge`"));
        let daemon_client = include_str!("../../../examples/daemon-client.py");
        assert!(daemon_client.contains("a\ncanceled turn exits 130"));
        assert!(daemon_client.contains("if kind == \"turn_canceled\":\n                return 130"));
        // `plugin ls --help` states the routed shape, not the
        // local-only start/list/stop the old help claimed.
        let mut cmd = Cli::command();
        let plugin_ls_help = cmd
            .find_subcommand_mut("plugin")
            .and_then(|plugin| plugin.find_subcommand_mut("ls"))
            .map(|ls| ls.render_long_help().to_string())
            .expect("plugin ls subcommand");
        assert!(
            plugin_ls_help.contains("Routes through"),
            "{plugin_ls_help}"
        );
        assert!(
            !plugin_ls_help.contains("Start configured plugins"),
            "{plugin_ls_help}"
        );
    }

    #[test]
    fn status_docs_tails_not_stale() {
        // Loop 78: the present-tense tails of the status
        // docs (summary bullets, Next/Remaining sections,
        // owner list, working rules) kept claiming a
        // loop-63 main, loop 64 stacked, loop-59/63 test
        // counts, and backlog items that had since shipped,
        // while the chronology above them moved on. Pin
        // the stale markers out — phrased so legitimate
        // chronology mentions (a loop's own test count,
        // the main it stacked on) do not match — and pin
        // both files as rust.yml triggers so a
        // status-docs-only change runs this guard.
        let rust_yml = include_str!("../../../.github/workflows/rust.yml");
        for path in ["REMAINING.md", "PORTING_STATUS.md"] {
            assert_eq!(
                rust_yml.matches(&format!("- \"{path}\"")).count(),
                2,
                "rust.yml trigger for {path} (push + pull_request)"
            );
        }
        let stale = [
            "main is `8cb5ea0`",
            "Main is `8cb5ea0`",
            "loop 64 is stacked",
            "loop 64 — 9 units + docs — is stacked",
            "Tests: 2060 passed",
            "Tests: **2165 passed",
            "Real 4-provider gate NOT proven loops 45-64",
            "adds the `.paseo-managed-files.json` rename migration",
            "the `.paseo-managed-files.json` rename migration (separate unit",
            "96 files / 645 hits",
            "all 99 daemon",
            "merge if CI exact-head green",
            "provenance label `paseo.archived-by-workspace`",
            "daemon `paseo.pid` home",
            "stamps `paseo.parent-agent-id`",
        ];
        for (name, doc) in [
            ("REMAINING.md", include_str!("../../../REMAINING.md")),
            (
                "PORTING_STATUS.md",
                include_str!("../../../PORTING_STATUS.md"),
            ),
        ] {
            // Whitespace-normalized so a marker split
            // across wrapped lines still matches.
            let normalized = doc.split_whitespace().collect::<Vec<_>>().join(" ");
            for marker in stale {
                assert!(
                    !normalized.contains(marker),
                    "{name} stale tail marker: {marker}"
                );
            }
        }
    }
}
