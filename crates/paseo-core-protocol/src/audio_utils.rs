//! Port of `packages/server/src/server/agent/audio-utils.ts`.

const AUDIO_EXTENSIONS: &[(&[&str], &str)] = &[
    (&["webm"], "webm"),
    (&["ogg"], "ogg"),
    (&["mp3"], "mp3"),
    (&["wav"], "wav"),
    (&["m4a", "aac"], "m4a"),
    (&["mp4"], "mp4"),
    (&["flac"], "flac"),
];

/// `inferAudioExtension`: `(format || "webm").toLowerCase()`, first ordered
/// substring match wins, default `"webm"`.
pub fn infer_audio_extension(format: Option<&str>) -> String {
    let normalized = match format {
        Some(value) if !value.is_empty() => value.to_lowercase(),
        _ => "webm".to_string(),
    };
    for (needles, ext) in AUDIO_EXTENSIONS {
        if needles.iter().any(|needle| normalized.contains(needle)) {
            return (*ext).to_string();
        }
    }
    "webm".to_string()
}

/// `sanitizeForFilename`: each UTF-16 unit outside `[a-zA-Z0-9-_]` becomes
/// `_` (an astral char becomes two), capped at 64 units. The result is all
/// ASCII, so no lone surrogate can survive the slice.
pub fn sanitize_for_filename(segment: Option<&str>, fallback: &str) -> String {
    let value = match segment {
        Some(segment) if !segment.is_empty() => segment,
        _ => fallback,
    };
    value
        .encode_utf16()
        .take(64)
        .map(|unit| {
            if (b'a' as u16..=b'z' as u16).contains(&unit)
                || (b'A' as u16..=b'Z' as u16).contains(&unit)
                || (b'0' as u16..=b'9' as u16).contains(&unit)
                || unit == b'-' as u16
                || unit == b'_' as u16
            {
                unit as u8 as char
            } else {
                '_'
            }
        })
        .collect()
}
