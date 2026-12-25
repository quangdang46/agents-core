//! Pure planning for syncing provider history onto the timeline
//! (`packages/server/src/server/agent/timeline/internal/provider-history.ts`).

use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Prompt {
    id: Option<String>,
    text: String,
}

#[derive(Debug, Clone)]
struct ProviderPrompt {
    id: Option<String>,
    text: String,
    start: usize,
    client_message_id: Option<String>,
}

fn same_prompt(a: &Prompt, b: &Prompt) -> bool {
    a.id == b.id && a.text == b.text
}

fn get_str(v: &Value, key: &str) -> Option<String> {
    v.get(key).and_then(|x| x.as_str()).map(|s| s.to_string())
}

fn row_item_type(row: &Value) -> Option<String> {
    row.get("item")
        .and_then(|it| it.get("type"))
        .and_then(|t| t.as_str())
        .map(|s| s.to_string())
}

fn prompt_by_seq(prompts: &[Value]) -> std::collections::BTreeMap<i64, Value> {
    let mut m = std::collections::BTreeMap::new();
    for p in prompts {
        if let Some(seq) = p.get("seqStart").and_then(|v| v.as_i64()) {
            m.insert(seq, p.clone());
        }
    }
    m
}

fn owned_prompts(rows: &[Value], prompts: &[Value]) -> (Vec<Prompt>, bool) {
    let by_seq = prompt_by_seq(prompts);
    let mut acknowledged: Vec<Prompt> = Vec::new();
    let mut trailing_undelivered_prompt = false;
    for row in rows {
        if row_item_type(row).as_deref() != Some("user_message") {
            continue;
        }
        let Some(seq) = row.get("seqStart").and_then(|v| v.as_i64()) else {
            continue;
        };
        let Some(prompt) = by_seq.get(&seq) else {
            continue;
        };
        let submitted = prompt
            .get("submitted")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let provider_message_id = get_str(prompt, "providerMessageId");
        trailing_undelivered_prompt = submitted && provider_message_id.is_none();
        if !trailing_undelivered_prompt {
            let item_text = row
                .get("item")
                .and_then(|it| it.get("text"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .unwrap_or_default();
            let text = row
                .get("providerPromptText")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .unwrap_or(item_text);
            let message_id = get_str(prompt, "messageId");
            acknowledged.push(Prompt {
                id: provider_message_id.or(message_id),
                text,
            });
        }
    }
    (acknowledged, trailing_undelivered_prompt)
}

fn provider_prompts(entries: &[Value]) -> Vec<ProviderPrompt> {
    let mut prompts: Vec<ProviderPrompt> = Vec::new();
    for (start, entry) in entries.iter().enumerate() {
        let item = entry.get("item");
        if item.and_then(|it| it.get("type")).and_then(|v| v.as_str()) != Some("user_message") {
            continue;
        }
        let entry_provider_message_id = get_str(entry, "providerMessageId");
        let item_message_id = item.and_then(|it| get_str(it, "messageId"));
        let id = entry_provider_message_id.or(item_message_id);
        let text = item
            .and_then(|it| it.get("text"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let client_message_id = item.and_then(|it| get_str(it, "clientMessageId"));
        let prompt = ProviderPrompt {
            id: id.clone(),
            text: text.clone(),
            start,
            client_message_id: client_message_id.clone(),
        };
        if let Some(previous) = prompts.last() {
            let same = previous.id.is_some()
                && prompt.id.is_some()
                && prompt.client_message_id == previous.client_message_id
                && same_prompt(
                    &Prompt {
                        id: prompt.id.clone(),
                        text: prompt.text.clone(),
                    },
                    &Prompt {
                        id: previous.id.clone(),
                        text: previous.text.clone(),
                    },
                );
            if same {
                continue;
            }
        }
        prompts.push(prompt);
    }
    prompts
}

pub fn plan_provider_history(
    rows: &[Value],
    prompts: &[Value],
    provider: &[Value],
    active_segment_start_seq: i64,
) -> Value {
    let segment_rows: Vec<Value> = if active_segment_start_seq > 0 {
        rows.iter()
            .filter(|r| {
                r.get("seqStart").and_then(|v| v.as_i64()).unwrap_or(0) > active_segment_start_seq
            })
            .cloned()
            .collect()
    } else {
        rows.to_vec()
    };
    let segment_prompts: Vec<Value> = if active_segment_start_seq > 0 {
        prompts
            .iter()
            .filter(|p| {
                p.get("seqStart").and_then(|v| v.as_i64()).unwrap_or(0) > active_segment_start_seq
            })
            .cloned()
            .collect()
    } else {
        prompts.to_vec()
    };

    let (owned, trailing_undelivered_prompt) = owned_prompts(&segment_rows, &segment_prompts);
    let provider_prompts_list = provider_prompts(provider);

    if owned.iter().any(|p| p.id.is_none()) || provider_prompts_list.iter().any(|p| p.id.is_none())
    {
        return serde_json::json!({"kind":"diverged","reason":"A prompt has no provider id"});
    }
    if owned.len() > provider_prompts_list.len() {
        return serde_json::json!({"kind":"diverged","reason":"The provider history is missing turns agents-core shows"});
    }
    if provider_prompts_list
        .iter()
        .enumerate()
        .any(|(index, prompt)| {
            index > 0
                && prompt.id == provider_prompts_list[index - 1].id
                && prompt.client_message_id == provider_prompts_list[index - 1].client_message_id
        })
    {
        return serde_json::json!({"kind":"diverged","reason":"The provider history has two prompts with one id"});
    }
    for (index, owned_prompt) in owned.iter().enumerate() {
        let Some(p) = provider_prompts_list.get(index) else {
            continue;
        };
        let pp = Prompt {
            id: p.id.clone(),
            text: p.text.clone(),
        };
        if !same_prompt(owned_prompt, &pp) {
            return serde_json::json!({"kind":"diverged","reason":"The provider history has different prompts"});
        }
    }
    let next = provider_prompts_list.get(owned.len());
    let Some(next) = next else {
        return serde_json::json!({"kind":"unchanged"});
    };
    if trailing_undelivered_prompt {
        return serde_json::json!({"kind":"diverged","reason":"A prompt the provider did not receive is last"});
    }
    let entries: Vec<Value> = provider[next.start..].to_vec();
    serde_json::json!({"kind":"append","entries": entries})
}
