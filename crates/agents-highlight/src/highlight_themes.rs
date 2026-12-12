//! Port of pure data/resolve logic from `packages/highlight/src/themes.ts`.
//! `SyntaxThemeId` is a string seam at napi boundary.

use serde_json::{json, Value};

pub fn syntax_theme_ids() -> Vec<&'static str> {
    vec![
        "github",
        "catppuccin",
        "dracula",
        "tokyo-night",
        "one",
        "nord",
        "gruvbox",
        "solarized",
    ]
}

pub fn is_syntax_theme_id(value: &str) -> bool {
    syntax_theme_ids().contains(&value)
}

fn expand(r: &Value) -> Value {
    let b = |k: &str| r.get(k).and_then(Value::as_str).unwrap_or("");
    json!({
        "keyword": b("keyword"),
        "comment": b("comment"),
        "string": b("string"),
        "number": b("number"),
        "literal": b("number"),
        "function": b("function"),
        "definition": b("function"),
        "class": b("type"),
        "type": b("type"),
        "tag": b("tag"),
        "attribute": b("attribute"),
        "property": b("attribute"),
        "variable": b("base"),
        "operator": b("operator"),
        "punctuation": b("base"),
        "regexp": b("string"),
        "escape": b("number"),
        "meta": b("comment"),
        "heading": b("function"),
        "link": b("string"),
        "diffAddition": b("diffAddition"),
        "diffDeletion": b("diffDeletion")
    })
}

fn palette(name: &str) -> Option<Value> {
    Some(match name {
        "catppuccinLatte" => {
            json!({"base":"#4c4f69","keyword":"#8839ef","comment":"#8c8fa1","string":"#40a02b","number":"#fe640b","function":"#1e66f5","type":"#df8e1d","tag":"#8839ef","attribute":"#df8e1d","operator":"#04a5e5","diffAddition":"#348921","diffDeletion":"#d20f39"})
        }
        "catppuccinMocha" => {
            json!({"base":"#cdd6f4","keyword":"#cba6f7","comment":"#9399b2","string":"#a6e3a1","number":"#fab387","function":"#89b4fa","type":"#f9e2af","tag":"#cba6f7","attribute":"#f9e2af","operator":"#89dceb","diffAddition":"#a6e3a1","diffDeletion":"#e78284"})
        }
        "dracula" => {
            json!({"base":"#f8f8f2","keyword":"#ff79c6","comment":"#6272a4","string":"#f1fa8c","number":"#bd93f9","function":"#50fa7b","type":"#8be9fd","tag":"#ff79c6","attribute":"#50fa7b","operator":"#ff79c6","diffAddition":"#50fa7b","diffDeletion":"#ff5555"})
        }
        "tokyoDay" => {
            json!({"base":"#3760bf","keyword":"#9854f1","comment":"#848cb5","string":"#587539","number":"#b15c00","function":"#2e7de9","type":"#007197","tag":"#f52a65","attribute":"#8c6c3e","operator":"#006a83","diffAddition":"#4a6b2b","diffDeletion":"#d91c54"})
        }
        "tokyoNight" => {
            json!({"base":"#c0caf5","keyword":"#bb9af7","comment":"#565f89","string":"#9ece6a","number":"#ff9e64","function":"#7aa2f7","type":"#2ac3de","tag":"#f7768e","attribute":"#e0af68","operator":"#89ddff","diffAddition":"#9ece6a","diffDeletion":"#f7768e"})
        }
        "oneLight" => {
            json!({"base":"#383a42","keyword":"#a626a4","comment":"#a0a1a7","string":"#50a14f","number":"#986801","function":"#4078f2","type":"#c18401","tag":"#e45649","attribute":"#986801","operator":"#0184bc","diffAddition":"#348233","diffDeletion":"#d63b2f"})
        }
        "oneDark" => {
            json!({"base":"#abb2bf","keyword":"#c678dd","comment":"#5c6370","string":"#98c379","number":"#d19a66","function":"#61afef","type":"#e5c07b","tag":"#e06c75","attribute":"#d19a66","operator":"#56b6c2","diffAddition":"#98c379","diffDeletion":"#e06c75"})
        }
        "nordLight" => {
            json!({"base":"#2e3440","keyword":"#5e81ac","comment":"#6b7280","string":"#4f6f3a","number":"#8f5e91","function":"#2e6f8e","type":"#3b7f87","tag":"#5e81ac","attribute":"#8f5e91","operator":"#5e81ac","diffAddition":"#4f6f3a","diffDeletion":"#b54953"})
        }
        "nordDark" => {
            json!({"base":"#d8dee9","keyword":"#81a1c1","comment":"#616e88","string":"#a3be8c","number":"#b48ead","function":"#88c0d0","type":"#8fbcbb","tag":"#81a1c1","attribute":"#8fbcbb","operator":"#81a1c1","diffAddition":"#a3be8c","diffDeletion":"#bf616a"})
        }
        "gruvboxLight" => {
            json!({"base":"#3c3836","keyword":"#9d0006","comment":"#928374","string":"#79740e","number":"#8f3f71","function":"#427b58","type":"#b57614","tag":"#076678","attribute":"#b57614","operator":"#af3a03","diffAddition":"#79740e","diffDeletion":"#9d0006"})
        }
        "gruvboxDark" => {
            json!({"base":"#ebdbb2","keyword":"#fb4934","comment":"#928374","string":"#b8bb26","number":"#d3869b","function":"#8ec07c","type":"#fabd2f","tag":"#83a598","attribute":"#fabd2f","operator":"#fe8019","diffAddition":"#b8bb26","diffDeletion":"#fb4934"})
        }
        "solarizedLight" => {
            json!({"base":"#657b83","keyword":"#859900","comment":"#93a1a1","string":"#2aa198","number":"#d33682","function":"#268bd2","type":"#b58900","tag":"#268bd2","attribute":"#b58900","operator":"#859900","diffAddition":"#6c7c00","diffDeletion":"#dc322f"})
        }
        "solarizedDark" => {
            json!({"base":"#839496","keyword":"#859900","comment":"#586e75","string":"#2aa198","number":"#d33682","function":"#268bd2","type":"#b58900","tag":"#268bd2","attribute":"#b58900","operator":"#859900","diffAddition":"#859900","diffDeletion":"#dc322f"})
        }
        _ => return None,
    })
}

pub fn resolve_syntax_colors(id: &str, color_scheme: &str) -> Option<Value> {
    let dark = color_scheme == "dark";
    match id {
        "github" => Some(if dark {
            crate::highlight_colors::dark_highlight_colors()
        } else {
            crate::highlight_colors::light_highlight_colors()
        }),
        "catppuccin" => Some(expand(&palette(if dark {
            "catppuccinMocha"
        } else {
            "catppuccinLatte"
        })?)),
        "dracula" => Some(expand(&palette("dracula")?)),
        "tokyo-night" => Some(expand(&palette(if dark {
            "tokyoNight"
        } else {
            "tokyoDay"
        })?)),
        "one" => Some(expand(&palette(if dark { "oneDark" } else { "oneLight" })?)),
        "nord" => Some(expand(&palette(if dark {
            "nordDark"
        } else {
            "nordLight"
        })?)),
        "gruvbox" => Some(expand(&palette(if dark {
            "gruvboxDark"
        } else {
            "gruvboxLight"
        })?)),
        "solarized" => Some(expand(&palette(if dark {
            "solarizedDark"
        } else {
            "solarizedLight"
        })?)),
        _ => None,
    }
}
