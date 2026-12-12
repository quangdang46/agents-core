//! Port of `packages/protocol/src/agent-title-limits.ts`.
//!
//! The TS unit is a single constant with no functions, IO, or schema coupling.

/// Maximum length of an explicitly supplied agent title, in characters.
/// Mirrors `MAX_EXPLICIT_AGENT_TITLE_CHARS = 200` in TS exactly.
pub const MAX_EXPLICIT_AGENT_TITLE_CHARS: i64 = 200;
