//! Shared session boilerplate for provider adapters.
//!
//! Every adapter implements the same `AgentSession` surface with
//! small per-provider deltas; the identical pieces (timeline event
//! shape, turn-id minting, runtime info, persistence handle) live
//! here so a shape change lands once. Per-provider quirks stay at
//! the call sites: turn-id prefixes are NOT always the provider id
//! (custom-provider sessions keep the base prefix), and cancel /
//! error epilogues differ per provider, so those are not unified.

use agents_core::{
    AgentMode, AgentModelDefinition, AgentStreamEvent, PersistenceHandle, RuntimeInfo,
    TimelineItem, TimelineKind,
};
use std::sync::atomic::{AtomicU64, Ordering};

pub(crate) fn timeline_event(
    provider: &str,
    turn_id: &str,
    kind: TimelineKind,
) -> AgentStreamEvent {
    AgentStreamEvent::Timeline {
        item: TimelineItem::new(Some(turn_id.to_string()), kind),
        provider: provider.to_string(),
        turn_id: Some(turn_id.to_string()),
        timestamp: None,
        turn_metrics: None,
    }
}

/// Mint the next turn id. `prefix` is the base provider prefix,
/// which for custom-provider sessions deliberately differs from
/// the session's provider id.
pub(crate) fn mint_turn(counter: &AtomicU64, prefix: &str) -> String {
    let turn_no = counter.fetch_add(1, Ordering::SeqCst) + 1;
    crate::unique_turn_id(prefix, turn_no)
}

pub(crate) fn runtime_info(
    provider: String,
    session_id: Option<String>,
    model: Option<String>,
    thinking_option_id: Option<String>,
    mode_id: Option<String>,
) -> RuntimeInfo {
    RuntimeInfo {
        provider,
        session_id,
        model,
        thinking_option_id,
        mode_id,
        extra: None,
    }
}

pub(crate) fn persistence_handle(provider: String, session_id: String) -> PersistenceHandle {
    PersistenceHandle {
        provider,
        session_id,
        native_handle: None,
        metadata: None,
    }
}

pub(crate) fn mode(id: &str, label: &str) -> AgentMode {
    AgentMode {
        id: id.to_string(),
        label: label.to_string(),
        description: None,
        icon: None,
        color_tier: None,
        is_unattended: Some(false),
    }
}

pub(crate) fn model(provider: &str, id: &str, label: &str) -> AgentModelDefinition {
    AgentModelDefinition {
        provider: provider.to_string(),
        id: id.to_string(),
        aliases: None,
        is_selectable: Some(true),
        label: label.to_string(),
        description: None,
        is_default: Some(false),
        context_window_max_tokens: None,
        thinking_options: None,
        default_thinking_option_id: None,
        legacy: None,
    }
}

/// The catalog model flagged default, if any. Custom providers
/// flag their first configured model (registry), so a session
/// created without an explicit model uses it instead of falling
/// through to the CLI's own default — which for a custom endpoint
/// is usually a model the endpoint does not serve (dogfood
/// loop 8: claude-ultra without --model asked the endpoint for
/// the CLI-default model and failed). Built-in catalogs flag no
/// default, preserving CLI-default behaviour there.
pub(crate) fn default_model(models: &[AgentModelDefinition]) -> Option<String> {
    models
        .iter()
        .find(|m| m.is_default == Some(true))
        .map(|m| m.id.clone())
}
