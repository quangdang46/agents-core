//! `dispatchRender`/`dispatchRenderError` decision logic
//! (`packages/cli/src/output/render-async.ts`).
//! Handler callbacks (json/yaml/table/chalk rendering) stay TS — those
//! renderers are already ported; only the selection is ported here.

use serde_json::Value;

pub struct OutputOpts {
    pub format: String,
    pub quiet: bool,
    pub no_color: bool,
}

pub fn merged_opts(partial: &Value) -> OutputOpts {
    let get = |k: &str, default: &str| -> String {
        partial
            .get(k)
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| default.to_string())
    };
    OutputOpts {
        format: get("format", "table"),
        quiet: partial
            .get("quiet")
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
        no_color: partial
            .get("noColor")
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RenderDecision {
    Quiet,
    Json,
    Yaml,
    Table,
    Custom,
}

pub fn decide_render(result_schema_has_render_human: bool, opts: &OutputOpts) -> RenderDecision {
    if opts.quiet {
        return RenderDecision::Quiet;
    }
    match opts.format.as_str() {
        "json" => RenderDecision::Json,
        "yaml" => RenderDecision::Yaml,
        "table" | _ => {
            if result_schema_has_render_human {
                RenderDecision::Custom
            } else {
                RenderDecision::Table
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RenderErrorDecision {
    Json,
    Yaml,
    Human,
    RedPrefix,
}

pub fn decide_render_error(opts: &OutputOpts) -> RenderErrorDecision {
    if opts.format == "json" {
        return RenderErrorDecision::Json;
    }
    if opts.format == "yaml" {
        return RenderErrorDecision::Yaml;
    }
    if opts.no_color {
        return RenderErrorDecision::Human;
    }
    RenderErrorDecision::RedPrefix
}

pub fn format_human_error(prefix: &str, message: &str, details: Option<&str>) -> String {
    let has_details = details.is_some_and(|d| !d.is_empty());
    match details.filter(|_| has_details) {
        Some(d) => format!("{prefix}{message}\n{d}"),
        None => format!("{prefix}{message}"),
    }
}
