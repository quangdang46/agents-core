//! Port of `parseModelOption`/`resolveProviderAndModel` from
//! `packages/cli/src/utils/provider-model.ts`. TS throws plain
//! `CommandError` objects; here they are `Err(Value)` with the same shape.

use agents_kernel_js::js_text::js_trim;
use serde_json::{json, Value};

fn command_error(code: &str, message: &str, details: Option<String>) -> Value {
    let mut obj = serde_json::Map::new();
    obj.insert("code".to_string(), json!(code));
    obj.insert("message".to_string(), json!(message));
    if let Some(details) = details {
        obj.insert("details".to_string(), json!(details));
    }
    Value::Object(obj)
}

/// `parseModelOption(value)` → `Err({code,message})` when trimmed empty.
pub fn parse_model_option(value: &str) -> Result<String, Value> {
    let model = js_trim(value);
    if model.is_empty() {
        return Err(command_error(
            "INVALID_MODEL",
            "--model cannot be empty",
            None,
        ));
    }
    Ok(model.to_string())
}

/// `resolveProviderAndModel({ provider?, model?, defaultProvider? })`.
pub fn resolve_provider_and_model(
    provider: Option<&str>,
    model: Option<&str>,
    default_provider: Option<&str>,
) -> Result<Value, Value> {
    let provider_input = provider
        .map(js_trim)
        .filter(|p| !p.is_empty())
        .map(|p| p.to_string())
        .or_else(|| default_provider.map(str::to_string));
    let Some(provider_input) = provider_input else {
        return Err(command_error(
            "MISSING_PROVIDER",
            "Provider is required",
            Some(
                "Pass --provider <provider> or --provider <provider>/<model>. Use `paseo provider ls` to see providers and `paseo provider models <provider>` to see models."
                    .to_string(),
            ),
        ));
    };
    let model_input = match model {
        None => None,
        Some(raw) => Some(parse_model_option(raw)?),
    };
    let Some(slash) = provider_input.find('/') else {
        return Ok(json!({
            "provider": provider_input,
            "model": model_input,
        }));
    };
    let provider_part = js_trim(&provider_input[..slash]).to_string();
    let model_from_provider = js_trim(&provider_input[slash + 1..]).to_string();
    if provider_part.is_empty() || model_from_provider.is_empty() {
        return Err(command_error(
            "INVALID_PROVIDER",
            "Invalid --provider value",
            Some("Use --provider <provider> or --provider <provider>/<model>".to_string()),
        ));
    }
    if let Some(model_input) = &model_input {
        if *model_input != model_from_provider {
            return Err(command_error(
                "CONFLICTING_MODEL_OPTIONS",
                "Conflicting model values provided",
                Some(format!(
                    "--provider specifies model {model_from_provider}, but --model specifies {model_input}"
                )),
            ));
        }
    }
    Ok(json!({
        "provider": provider_part,
        "model": model_input.or(Some(model_from_provider)),
    }))
}
