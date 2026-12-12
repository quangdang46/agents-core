//! Port of `packages/server/src/terminal/terminal-palette.ts`: resolves
//! user-supplied default colors into the displayed palette (with alpha
//! compositing), OSC 10/11/12 replies, and the color-scheme reports.
//!
//! `resolveColor` in TS asks `parseHexColor` repeatedly per quality tier;
//! here each color is parsed once. `Math.round` is round-half-up.

use serde_json::{json, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RgbColor {
    pub red: i64,
    pub green: i64,
    pub blue: i64,
}

const DEFAULT_BG: RgbColor = RgbColor {
    red: 0x0b,
    green: 0x0b,
    blue: 0x0b,
};
const DEFAULT_FG: RgbColor = RgbColor {
    red: 0xe6,
    green: 0xe6,
    blue: 0xe6,
};

struct Parsed {
    color: RgbColor,
    alpha: i64,
}

fn parse_hex_color(value: Option<&str>) -> Option<Parsed> {
    let trimmed = value?.trim();
    let hex = trimmed.strip_prefix('#').unwrap_or(trimmed).to_lowercase();
    if hex.is_empty()
        || ![3usize, 4, 6, 8].contains(&hex.len())
        || !hex.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    let doubled = hex.len() <= 4;
    let rgb: String = if doubled {
        hex[..3].chars().map(|c| format!("{c}{c}")).collect()
    } else {
        hex[..6].to_string()
    };
    let channel = |s: &str| i64::from_str_radix(s, 16).unwrap_or(0);
    let alpha = if hex.len() == 4 {
        let d = &hex[3..4];
        channel(&format!("{d}{d}"))
    } else if hex.len() == 8 {
        channel(&hex[6..8])
    } else {
        0xff
    };
    Some(Parsed {
        color: RgbColor {
            red: channel(&rgb[0..2]),
            green: channel(&rgb[2..4]),
            blue: channel(&rgb[4..6]),
        },
        alpha,
    })
}

fn composite(foreground: Parsed, background: RgbColor) -> RgbColor {
    if foreground.alpha == 0xff {
        return foreground.color;
    }
    let opacity = foreground.alpha as f64 / 0xff as f64;
    let mix = |fg: i64, bg: i64| -> i64 {
        (bg as f64 + (fg as f64 - bg as f64) * opacity).round() as i64
    };
    RgbColor {
        red: mix(foreground.color.red, background.red),
        green: mix(foreground.color.green, background.green),
        blue: mix(foreground.color.blue, background.blue),
    }
}

fn resolve_color(value: Option<&str>, fallback: RgbColor, background: RgbColor) -> RgbColor {
    match parse_hex_color(value) {
        Some(parsed) => composite(parsed, background),
        None => fallback,
    }
}

fn to_osc_color(color: RgbColor) -> String {
    let channel = |v: i64| format!("{v:02x}").repeat(2);
    format!(
        "rgb:{}/{}/{}",
        channel(color.red),
        channel(color.green),
        channel(color.blue)
    )
}

fn rgb_json(c: RgbColor) -> Value {
    json!({"red": c.red, "green": c.green, "blue": c.blue})
}

/// `resolveTerminalPalette(defaultColors?)` as JSON (oscResponses keyed by
/// "10"/"11"/"12", matching how a JS Map serializes through the harness).
pub fn resolve_terminal_palette(default_colors: Option<&Value>) -> Value {
    let get = |key: &str| {
        default_colors
            .and_then(|v| v.get(key))
            .and_then(Value::as_str)
    };
    let background = resolve_color(get("background"), DEFAULT_BG, DEFAULT_BG);
    let foreground = resolve_color(get("foreground"), DEFAULT_FG, background);
    let cursor = resolve_color(
        get("cursor").or_else(|| get("foreground")),
        foreground,
        background,
    );
    let luma = (0.2126 * background.red as f64
        + 0.7152 * background.green as f64
        + 0.0722 * background.blue as f64)
        / 255.0;
    let light = luma >= 0.5;
    json!({
        "foreground": rgb_json(foreground),
        "background": rgb_json(background),
        "cursor": rgb_json(cursor),
        "oscResponses": {
            "10": to_osc_color(foreground),
            "11": to_osc_color(background),
            "12": to_osc_color(cursor),
        },
        "colorScheme": if light { "light" } else { "dark" },
        "colorFgBg": if light { "0;15" } else { "15;0" },
    })
}

/// `terminalPalettesEqual`: compares displayed fg/bg/cursor only.
pub fn terminal_palettes_equal(left: &Value, right: &Value) -> bool {
    ["foreground", "background", "cursor"]
        .iter()
        .all(|key| left.get(*key) == right.get(*key))
}

/// `formatColorSchemeReport`.
pub fn format_color_scheme_report(color_scheme: &str) -> String {
    if color_scheme == "light" {
        "\u{1b}[?997;2n".to_string()
    } else {
        "\u{1b}[?997;1n".to_string()
    }
}

/// `formatColorSchemeModeReport`.
pub fn format_color_scheme_mode_report(enabled: bool) -> String {
    format!("\u{1b}[?2031;{}$y", if enabled { 1 } else { 2 })
}
