#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageRowInput {
    pub item_type: String,
    pub turn_id: Option<String>,
    pub message_id: Option<String>,
    pub text: Option<String>,
}

/// A turn or message ID change starts a new reply, including in replayed history.
pub fn continues_assistant_message(previous: &MessageRowInput, next: &MessageRowInput) -> bool {
    previous.item_type == "assistant_message"
        && next.item_type == "assistant_message"
        && previous.turn_id == next.turn_id
        && (next.message_id.is_none() || next.message_id == previous.message_id)
}

pub fn last_assistant_message_text(rows: &[MessageRowInput]) -> Option<String> {
    let mut chunks: Vec<String> = Vec::new();
    let mut next: Option<MessageRowInput> = None;

    for row in rows.iter().rev() {
        if let Some(next_row) = next.as_ref() {
            if !continues_assistant_message(row, next_row) {
                if row.item_type == "notification"
                    && next_row.message_id.is_some()
                    && (row.turn_id.is_none() || row.turn_id == next_row.turn_id)
                {
                    continue;
                }
                break;
            }
        }

        if row.item_type == "assistant_message" {
            chunks.push(row.text.clone().unwrap_or_default());
            next = Some(row.clone());
        }
    }

    if chunks.is_empty() {
        None
    } else {
        chunks.reverse();
        Some(chunks.join(""))
    }
}
