//! Pure port of `packages/server/src/server/agent/prompt-attachments.ts`
//! (selected subset) + forge label data from
//! `packages/protocol/src/forge-manifest.ts`.
//!
//! ponytail: seams/approximations
//! - Input/output cross NAPI as JSON/strings matching TS shapes
//!   (`AgentAttachment`, `WorkspaceNamingContext`/`FirstAgentContext`,
//!   `AgentPromptInput` blocks). TS keeps file IO and passes already-resolved
//!   images/attachments; this module does no fs/decode/preprocess.
//! - Forge manifest data is duplicated as a small constant table in Rust and
//!   must match `packages/protocol/src/forge-manifest.ts`. Neutral fallback for
//!   unknown forge ids matches `getForgeDefinitionOrNeutral`.
//! - Prompt/context trimming uses `js_text::js_trim` (JS String.prototype.trim
//!   whitespace set) to match JS semantics.
//! - `build_agent_prompt` returns `Either<String, Vec<Value>>` at the NAPI
//!   boundary in TS terms; here it returns a JSON value (string or array) so the
//!   JS harness sees the same shape as `buildAgentPrompt`.
//! - Attachment objects may carry extra fields; they are preserved where the TS
//!   preserves the original object (blocks) and ignored where the TS reads named
//!   fields.

use serde_json::{json, Value};

use agents_js::js_text::js_trim;

struct ForgeDef {
    id: &'static str,
    display_name: &'static str,
    change_request_abbrev: &'static str,
    change_request_number_prefix: &'static str,
    issue_number_prefix: &'static str,
}

const FORGE_DEFINITIONS: &[ForgeDef] = &[
    ForgeDef {
        id: "github",
        display_name: "GitHub",
        change_request_abbrev: "PR",
        change_request_number_prefix: "#",
        issue_number_prefix: "#",
    },
    ForgeDef {
        id: "gitlab",
        display_name: "GitLab",
        change_request_abbrev: "MR",
        change_request_number_prefix: "!",
        issue_number_prefix: "#",
    },
    ForgeDef {
        id: "gitea",
        display_name: "Gitea",
        change_request_abbrev: "PR",
        change_request_number_prefix: "#",
        issue_number_prefix: "#",
    },
    ForgeDef {
        id: "forgejo",
        display_name: "Forgejo",
        change_request_abbrev: "PR",
        change_request_number_prefix: "#",
        issue_number_prefix: "#",
    },
    ForgeDef {
        id: "codeberg",
        display_name: "Codeberg",
        change_request_abbrev: "PR",
        change_request_number_prefix: "#",
        issue_number_prefix: "#",
    },
];

struct NeutralForge {
    display_name: String,
    change_request_abbrev: &'static str,
    change_request_number_prefix: &'static str,
    issue_number_prefix: &'static str,
}

enum ForgeLookup<'a> {
    Known(&'a ForgeDef),
    Neutral(NeutralForge),
}

fn get_forge_definition_or_neutral(id: &str) -> ForgeLookup<'_> {
    if let Some(def) = FORGE_DEFINITIONS.iter().find(|d| d.id == id) {
        return ForgeLookup::Known(def);
    }
    ForgeLookup::Neutral(NeutralForge {
        display_name: id.to_string(),
        change_request_abbrev: "PR",
        change_request_number_prefix: "#",
        issue_number_prefix: "#",
    })
}

fn forge_display_name(forge: &str) -> String {
    match get_forge_definition_or_neutral(forge) {
        ForgeLookup::Known(d) => d.display_name.to_string(),
        ForgeLookup::Neutral(n) => n.display_name,
    }
}

fn forge_change_request_abbrev(forge: &str) -> &'static str {
    match get_forge_definition_or_neutral(forge) {
        ForgeLookup::Known(d) => d.change_request_abbrev,
        ForgeLookup::Neutral(n) => n.change_request_abbrev,
    }
}

fn forge_change_request_number_prefix(forge: &str) -> &'static str {
    match get_forge_definition_or_neutral(forge) {
        ForgeLookup::Known(d) => d.change_request_number_prefix,
        ForgeLookup::Neutral(n) => n.change_request_number_prefix,
    }
}

fn forge_issue_number_prefix(forge: &str) -> &'static str {
    match get_forge_definition_or_neutral(forge) {
        ForgeLookup::Known(d) => d.issue_number_prefix,
        ForgeLookup::Neutral(n) => n.issue_number_prefix,
    }
}

fn format_change_request_number(forge: &str, number: i64) -> String {
    format!("{}{}", forge_change_request_number_prefix(forge), number)
}

fn format_issue_number(forge: &str, number: i64) -> String {
    format!("{}{}", forge_issue_number_prefix(forge), number)
}

fn pad_line_number(line_number: Option<i64>) -> String {
    let s = match line_number {
        Some(n) => n.to_string(),
        None => "-".to_string(),
    };
    if s.chars().count() >= 2 {
        s
    } else {
        let mut out = String::with_capacity(2);
        for _ in 0..(2 - s.chars().count()) {
            out.push(' ');
        }
        out.push_str(&s);
        out
    }
}

fn as_str_field<'a>(obj: &'a Value, key: &str) -> Option<&'a str> {
    obj.get(key).and_then(Value::as_str)
}

fn as_i64_field(obj: &Value, key: &str) -> i64 {
    obj.get(key).and_then(Value::as_i64).unwrap_or(0)
}

fn review_line_marker(line_type: &str) -> &'static str {
    match line_type {
        "add" => "+",
        "remove" => "-",
        "context" => " ",
        _ => " ",
    }
}

// Ported TS signature.
#[allow(clippy::too_many_arguments)]
fn render_change_request_attachment(
    forge: &str,
    number: i64,
    title: &str,
    url: &str,
    body: Option<&str>,
    project_path: Option<&str>,
    base_ref_name: Option<&str>,
    head_ref_name: Option<&str>,
) -> String {
    let mut lines: Vec<String> = Vec::new();
    lines.push(format!(
        "{} {} {}: {}",
        forge_display_name(forge),
        forge_change_request_abbrev(forge),
        format_change_request_number(forge, number),
        title
    ));
    lines.push(url.to_string());
    if let Some(p) = project_path {
        lines.push(format!("Project: {}", p));
    }
    if let Some(b) = base_ref_name {
        lines.push(format!("Base: {}", b));
    }
    if let Some(h) = head_ref_name {
        lines.push(format!("Head: {}", h));
    }
    if let Some(body) = body {
        lines.push(String::new());
        lines.push(body.to_string());
    }
    lines.join("\n")
}

fn render_issue_attachment(
    forge: &str,
    number: i64,
    title: &str,
    url: &str,
    body: Option<&str>,
    project_path: Option<&str>,
) -> String {
    let mut lines: Vec<String> = Vec::new();
    lines.push(format!(
        "{} Issue {}: {}",
        forge_display_name(forge),
        format_issue_number(forge, number),
        title
    ));
    lines.push(url.to_string());
    if let Some(p) = project_path {
        lines.push(format!("Project: {}", p));
    }
    if let Some(body) = body {
        lines.push(String::new());
        lines.push(body.to_string());
    }
    lines.join("\n")
}

pub fn render_prompt_attachment_as_text(attachment: &Value) -> Result<String, String> {
    let t = as_str_field(attachment, "type").unwrap_or("");
    let out = match t {
        "forge_change_request" => render_change_request_attachment(
            as_str_field(attachment, "forge").unwrap_or(""),
            as_i64_field(attachment, "number"),
            as_str_field(attachment, "title").unwrap_or(""),
            as_str_field(attachment, "url").unwrap_or(""),
            as_str_field(attachment, "body"),
            as_str_field(attachment, "projectPath"),
            as_str_field(attachment, "baseRefName"),
            as_str_field(attachment, "headRefName"),
        ),
        "github_pr" => render_change_request_attachment(
            "github",
            as_i64_field(attachment, "number"),
            as_str_field(attachment, "title").unwrap_or(""),
            as_str_field(attachment, "url").unwrap_or(""),
            as_str_field(attachment, "body"),
            None,
            as_str_field(attachment, "baseRefName"),
            as_str_field(attachment, "headRefName"),
        ),
        "forge_issue" => render_issue_attachment(
            as_str_field(attachment, "forge").unwrap_or(""),
            as_i64_field(attachment, "number"),
            as_str_field(attachment, "title").unwrap_or(""),
            as_str_field(attachment, "url").unwrap_or(""),
            as_str_field(attachment, "body"),
            as_str_field(attachment, "projectPath"),
        ),
        "github_issue" => render_issue_attachment(
            "github",
            as_i64_field(attachment, "number"),
            as_str_field(attachment, "title").unwrap_or(""),
            as_str_field(attachment, "url").unwrap_or(""),
            as_str_field(attachment, "body"),
            None,
        ),
        "text" => as_str_field(attachment, "text").unwrap_or("").to_string(),
        "review" => {
            let mode = as_str_field(attachment, "mode").unwrap_or("");
            let cwd = as_str_field(attachment, "cwd").unwrap_or("");
            let mut lines: Vec<String> = Vec::new();
            lines.push(format!("agents-core review attachment ({})", mode));
            lines.push(format!("CWD: {}", cwd));
            if let Some(base_ref) = as_str_field(attachment, "baseRef") {
                lines.push(format!("Base: {}", base_ref));
            }
            let comments = attachment
                .get("comments")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            for (index, comment) in comments.iter().enumerate() {
                let file_path = as_str_field(comment, "filePath").unwrap_or("");
                let side = as_str_field(comment, "side").unwrap_or("");
                let line_number = as_i64_field(comment, "lineNumber");
                let body = as_str_field(comment, "body").unwrap_or("");
                let context = comment.get("context").cloned().unwrap_or(Value::Null);
                let hunk_header = as_str_field(&context, "hunkHeader").unwrap_or("");
                lines.push(String::new());
                lines.push(format!(
                    "Comment {}: {}:{}:{}",
                    index + 1,
                    file_path,
                    side,
                    line_number
                ));
                lines.push(body.to_string());
                lines.push(hunk_header.to_string());
                let target = context.get("targetLine").cloned().unwrap_or(Value::Null);
                let target_old = target.get("oldLineNumber").and_then(Value::as_i64);
                let target_new = target.get("newLineNumber").and_then(Value::as_i64);
                let target_type = as_str_field(&target, "type").unwrap_or("");
                let target_content = as_str_field(&target, "content").unwrap_or("");
                let context_lines = context
                    .get("lines")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                for line in &context_lines {
                    let old_ln = line.get("oldLineNumber").and_then(Value::as_i64);
                    let new_ln = line.get("newLineNumber").and_then(Value::as_i64);
                    let line_type = as_str_field(line, "type").unwrap_or("");
                    let content = as_str_field(line, "content").unwrap_or("");
                    let is_target = old_ln == target_old
                        && new_ln == target_new
                        && line_type == target_type
                        && content == target_content;
                    let prefix = if is_target { "> " } else { "  " };
                    let old_ln_s = pad_line_number(old_ln);
                    let new_ln_s = pad_line_number(new_ln);
                    lines.push(format!(
                        "{}{} {} {}{}",
                        prefix,
                        old_ln_s,
                        new_ln_s,
                        review_line_marker(line_type),
                        content
                    ));
                }
            }
            lines.join("\n")
        }
        "uploaded_file" => {
            let file_name = as_str_field(attachment, "fileName").unwrap_or("");
            let path = as_str_field(attachment, "path").unwrap_or("");
            let mime = as_str_field(attachment, "mimeType").unwrap_or("");
            let size = as_i64_field(attachment, "size");
            [
                format!("Uploaded file: {}", file_name),
                format!("Path: {}", path),
                format!("MIME: {}", mime),
                format!("Size: {} bytes", size),
            ]
            .join("\n")
        }
        _ => return Err("unreachable".to_string()),
    };
    Ok(out)
}

pub fn build_agent_prompt(
    text: &str,
    images: Option<&[Value]>,
    attachments: Option<&[Value]>,
) -> Value {
    let normalized = js_trim(text);
    let imgs = images.unwrap_or(&[]);
    let atts = attachments.unwrap_or(&[]);
    let has_images = !imgs.is_empty();
    let has_attachments = !atts.is_empty();
    if !has_images && !has_attachments {
        return Value::String(normalized.to_string());
    }

    let mut chat_history_attachments: Vec<Value> = Vec::new();
    let mut other_attachments: Vec<Value> = Vec::new();
    for attachment in atts.iter() {
        let is_chat_history = as_str_field(attachment, "type") == Some("text")
            && as_str_field(attachment, "contextKind") == Some("chat_history");
        if is_chat_history {
            chat_history_attachments.push(attachment.clone());
        } else {
            other_attachments.push(attachment.clone());
        }
    }

    let mut blocks: Vec<Value> = Vec::new();
    blocks.extend(chat_history_attachments);
    if !normalized.is_empty() {
        blocks.push(json!({"type": "text", "text": normalized}));
    }
    for image in imgs.iter() {
        let data = as_str_field(image, "data").unwrap_or("").to_string();
        let mime_type = as_str_field(image, "mimeType").unwrap_or("").to_string();
        blocks.push(json!({"type": "image", "data": data, "mimeType": mime_type}));
    }
    blocks.extend(other_attachments);
    Value::Array(blocks)
}

pub fn build_agent_branch_name_seed(
    first_agent_context: Option<&Value>,
) -> Result<Option<String>, String> {
    let ctx = match first_agent_context {
        Some(Value::Object(_)) => first_agent_context.unwrap(),
        _ => return Ok(None),
    };

    let mut parts: Vec<String> = Vec::new();
    let prompt = ctx
        .get("prompt")
        .and_then(Value::as_str)
        .map(js_trim)
        .filter(|s| !s.is_empty());
    if let Some(prompt) = prompt {
        parts.push(format!("<user-prompt>\n{}\n</user-prompt>", prompt));
    }

    let mut rendered_attachments: Vec<String> = Vec::new();
    let image_count = ctx.get("imageCount").and_then(Value::as_i64).unwrap_or(0);
    if image_count != 0 {
        if image_count == 1 {
            rendered_attachments.push("1 image attachment".to_string());
        } else {
            rendered_attachments.push(format!("{} image attachments", image_count));
        }
    }
    if let Some(atts) = ctx.get("attachments").and_then(Value::as_array) {
        for attachment in atts {
            let rendered = render_prompt_attachment_as_text(attachment)?;
            let rendered_trimmed = js_trim(&rendered);
            if !rendered_trimmed.is_empty() {
                rendered_attachments.push(rendered_trimmed.to_string());
            }
        }
    }

    if !rendered_attachments.is_empty() {
        parts.push(format!(
            "<attachments>\n{}\n</attachments>",
            rendered_attachments.join("\n\n")
        ));
    }

    if parts.is_empty() {
        Ok(None)
    } else {
        Ok(Some(parts.join("\n\n")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pad_line_number_width() {
        assert_eq!(pad_line_number(None), " -");
        assert_eq!(pad_line_number(Some(1)), " 1");
        assert_eq!(pad_line_number(Some(12)), "12");
        assert_eq!(pad_line_number(Some(123)), "123");
    }

    #[test]
    fn unreachable_type_errors() {
        assert_eq!(
            render_prompt_attachment_as_text(&json!({"type": "bogus"})).unwrap_err(),
            "unreachable"
        );
    }
}
