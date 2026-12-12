//! Pure report-tracker state machine
//! (`packages/server/src/server/agent/finish-subscriptions/internal/report-tracker.ts`).
//! Reuses the existing `tool_name_normalization` port for `isSendAgentPromptTool`.

use std::collections::BTreeSet;

pub fn is_send_agent_prompt_tool(name: &str) -> bool {
    let normalized = agents_kernel_tools::tool_name_normalization::normalize_tool_name(name);
    if normalized == "send_agent_prompt" {
        return true;
    }
    if agents_kernel_tools::tool_name_normalization::get_paseo_tool_leaf_name(&normalized)
        .as_deref()
        == Some("send_agent_prompt")
    {
        return true;
    }
    normalized == "paseo_send_agent_prompt"
        || normalized == "mcp_paseo_send_agent_prompt"
        || normalized.ends_with("__send_agent_prompt")
        || normalized.ends_with(".send_agent_prompt")
}

#[derive(Debug, Clone)]
pub struct ReportTrackerState {
    pub reported: bool,
    pub worked_after_report: bool,
    pub turn_ended: bool,
    pub awaiting_send_tool: bool,
    pub active_tool_calls: BTreeSet<String>,
    pub active_send_calls: BTreeSet<String>,
    pub remote: bool,
}

impl ReportTrackerState {
    pub fn new(remote: bool) -> Self {
        Self {
            reported: false,
            worked_after_report: false,
            turn_ended: false,
            awaiting_send_tool: false,
            active_tool_calls: BTreeSet::new(),
            active_send_calls: BTreeSet::new(),
            remote,
        }
    }

    pub fn mark_reported(&mut self) {
        self.reported = true;
        self.worked_after_report = false;
        self.awaiting_send_tool = self.remote && self.active_send_calls.is_empty();
    }

    pub fn is_reported(&self) -> bool {
        self.reported && !self.worked_after_report
    }

    /// `event_type`: `turn_started` | `turn_completed` | `tool_call`;
    /// `status`: tool-call status (`running` vs terminal), ignored otherwise.
    pub fn on_activity(&mut self, event_type: &str, call_id: &str, name: &str, status: &str) {
        if event_type == "turn_completed" {
            self.turn_ended = true;
            return;
        }
        if event_type == "turn_started" {
            if !self.turn_ended {
                return;
            }
            self.turn_ended = false;
            self.reported = false;
            self.worked_after_report = false;
            self.awaiting_send_tool = false;
            self.active_tool_calls.clear();
            self.active_send_calls.clear();
            return;
        }
        if event_type != "tool_call" {
            return;
        }
        if is_send_agent_prompt_tool(name) {
            if status == "running" {
                self.active_send_calls.insert(call_id.to_string());
            } else {
                self.active_send_calls.remove(call_id);
            }
            if self.awaiting_send_tool {
                self.awaiting_send_tool = false;
                self.worked_after_report = false;
            }
            return;
        }
        if status == "running" {
            self.active_tool_calls.insert(call_id.to_string());
            if self.reported {
                self.worked_after_report = true;
            }
        } else {
            let was_active = self.active_tool_calls.remove(call_id);
            if !was_active && self.reported {
                self.worked_after_report = true;
            }
        }
    }
}
