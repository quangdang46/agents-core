//! Port of `describeAgentMessage` from
//! `packages/server/src/server/agent/agent-messages/guidance.ts`.

const DO_NOT_REPEAT: &str =
    "The follow-up carries this message ahead of it, so do not send this message again.";

/// `describeAgentMessage` over a JSON admission value.
pub fn describe_agent_message(admission: &serde_json::Value) -> String {
    let behavior = admission
        .get("activeTurnBehavior")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let running = admission
        .get("running")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let can_steer = admission
        .get("canSteer")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let immediate = admission
        .get("immediateWhenIdle")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    if behavior == "queue" {
        if !running {
            return if immediate {
                "The agent is idle, so your message starts a turn now.".to_string()
            } else {
                "Queued. The agent is idle, so your message starts a turn in about 2 seconds."
                    .to_string()
            };
        }
        let waiting =
            "Queued, not delivered yet. The agent is working and reads your message when its current turn ends.";
        let follow_up = if can_steer {
            "If the message cannot wait, send a short follow-up with activeTurnBehavior \"steer\" (it joins the running turn) or \"interrupt\" (it stops the turn and starts a new one)."
        } else {
            "If the message cannot wait, send a short follow-up with activeTurnBehavior \"interrupt\" (it stops the turn and starts a new one). This agent's provider cannot steer, so \"steer\" also waits until the current turn ends."
        };
        return format!("{waiting} {follow_up} {DO_NOT_REPEAT}");
    }
    if !running {
        return "The agent is idle, so your message starts a turn now.".to_string();
    }
    if behavior == "interrupt" {
        return "Interrupting the running turn. A new turn starts with your message.".to_string();
    }
    if can_steer {
        "Steering the running turn. The agent reads your message at its next step and keeps working."
            .to_string()
    } else {
        "This agent's provider cannot steer, so your message is queued until the running turn ends."
            .to_string()
    }
}
