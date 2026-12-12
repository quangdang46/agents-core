//! Port of `packages/server/src/utils/git-rev-parse-path.ts` (POSIX
//! `path.resolve`/`path.normalize` semantics).

/// `parseGitRevParsePath`: strip one trailing record delimiter, reject
/// empty / multi-line / `--`-prefixed output. Path whitespace is preserved.
pub fn parse_git_rev_parse_path(stdout: &str) -> Option<String> {
    let path = if let Some(stripped) = stdout.strip_suffix("\r\n") {
        stripped
    } else if let Some(stripped) = stdout.strip_suffix('\n') {
        stripped
    } else {
        stdout
    };
    if path.is_empty() || path.contains(['\r', '\n']) || path.starts_with("--") {
        return None;
    }
    Some(path.to_string())
}

/// `resolveGitRevParsePath`.
pub fn resolve_git_rev_parse_path(cwd: &str, stdout: &str) -> Option<String> {
    let parsed = parse_git_rev_parse_path(stdout)?;
    Some(posix_resolve(cwd, &parsed))
}

/// `node:path` POSIX `resolve`: segments resolve right-to-left; an absolute
/// segment resets; `.` drops; `..` pops (clamped at root); empty → cwd.
pub(crate) fn posix_resolve(cwd: &str, target: &str) -> String {
    // Node `path.posix.resolve(...paths)`: scan right-to-left, prepend each
    // part with `/`; stop at the first absolute part. Empty parts skipped.
    let mut resolved = String::new();
    let mut absolute = false;
    for part in [cwd, target].iter().rev() {
        if part.is_empty() {
            continue;
        }
        if part.starts_with('/') {
            absolute = true;
        }
        resolved = format!("{part}/{resolved}");
        if absolute {
            break;
        }
    }
    // `path.posix.normalize`: collapse separators, drop `.`, pop on `..`
    // (clamped at root when absolute); empty result becomes `.`.
    let candidate = if resolved.is_empty() {
        ".".to_string()
    } else {
        resolved
    };
    let is_absolute = candidate.starts_with('/');
    let mut out: Vec<&str> = Vec::new();
    for segment in candidate.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                if out.last().is_some_and(|last| *last != "..") {
                    out.pop();
                } else if !is_absolute {
                    out.push("..");
                }
            }
            other => out.push(other),
        }
    }
    let mut result = if is_absolute {
        "/".to_string()
    } else {
        String::new()
    };
    result.push_str(&out.join("/"));
    if result.is_empty() {
        ".".to_string()
    } else {
        result
    }
}
