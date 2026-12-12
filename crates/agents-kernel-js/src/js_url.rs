//! WHATWG URL path helpers shared by kernel ports that reimplement
//! pieces of the JS `URL` parser.

fn is_single_dot_segment(segment: &str) -> bool {
    segment == "." || segment.eq_ignore_ascii_case("%2e")
}

fn is_double_dot_segment(segment: &str) -> bool {
    matches!(
        segment.to_ascii_lowercase().as_str(),
        ".." | ".%2e" | "%2e." | "%2e%2e"
    )
}

/// WHATWG dot-segment resolution over `/`-split segments, on the raw
/// (still percent-encoded) pathname: single-dot segments (`.` or
/// `%2e`) drop out, double-dot segments (`..`, `.%2e`, `%2e.`,
/// `%2e%2e`) pop one segment, and a trailing dot segment leaves a
/// trailing slash. Empty segments are preserved.
///
/// Absolute paths resolve exactly as the URL parser does. Relative
/// paths keep the pairing-format port's historical behavior: a
/// double-dot segment with nothing to pop is dropped rather than
/// preserved.
pub fn resolve_dot_segments(path: &str) -> String {
    if path.is_empty() {
        return String::new();
    }
    let absolute = path.starts_with('/');
    let segments: Vec<&str> = path.split('/').collect();
    let last = segments.len() - 1;
    let mut out: Vec<&str> = Vec::new();
    for (i, segment) in segments.iter().enumerate() {
        if absolute && i == 0 {
            continue;
        }
        if is_double_dot_segment(segment) {
            out.pop();
            if i == last {
                out.push("");
            }
        } else if is_single_dot_segment(segment) {
            if i == last {
                out.push("");
            }
        } else {
            out.push(segment);
        }
    }
    let mut resolved = String::new();
    if absolute {
        resolved.push('/');
    }
    resolved.push_str(&out.join("/"));
    resolved
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dot_segments_whatwg_spellings() {
        for (path, expected) in [
            ("/a/b/../c", "/a/c"),
            ("/a/%2e%2e/b", "/b"),
            ("/a/.%2e/b", "/b"),
            ("/a/%2E./b", "/b"),
            ("/a/%2e/b", "/a/b"),
            ("/a/.", "/a/"),
            ("/a/%2e", "/a/"),
            ("/a/..", "/"),
            ("/a/%2e%2e", "/"),
            ("/..", "/"),
            ("/.", "/"),
            ("/", "/"),
            ("/a//b", "/a//b"),
            ("/a/b/", "/a/b/"),
            ("a/b/../c", "a/c"),
            ("a/%2e%2e/c", "c"),
            ("", ""),
        ] {
            assert_eq!(resolve_dot_segments(path), expected, "{path}");
        }
    }
}
