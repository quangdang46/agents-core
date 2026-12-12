//! Port of `packages/server/src/server/path-utils.ts`.
//!
//! `expandUserPath`/`resolvePathFromBase` use `path.resolve` (platform
//! flavor in TS; POSIX here) with `homedir()` made explicit. Trimming is
//! JS `String.trim` (the TS uses `.trim()`, not the regex trim).

fn is_absolute_posix(p: &str) -> bool {
    p.starts_with('/')
}

fn is_absolute_win32(p: &str) -> bool {
    // win32.isAbsolute: drive letter `C:\`/`C:/`, UNC `\\host`, rooted `\foo`.
    let b = p.as_bytes();
    if b.len() >= 3 && b[0].is_ascii_alphabetic() && b[1] == b':' && (b[2] == b'\\' || b[2] == b'/')
    {
        return true;
    }
    if p.starts_with("\\\\") || p.starts_with('\\') {
        return true;
    }
    false
}

/// `assertAbsolutePath` -> Err("cwd must be absolute path").
pub fn assert_absolute_path(cwd: &str) -> Result<(), String> {
    if !is_absolute_posix(cwd) && !is_absolute_win32(cwd) {
        return Err("cwd must be absolute path".to_string());
    }
    Ok(())
}

fn has_home_prefix(value: &str) -> bool {
    value == "~" || value.starts_with("~/")
}

fn resolve_one(base: &str, target: &str) -> String {
    agents_kernel_git::git_rev_parse_path::posix_resolve(base, target)
}

/// `expandUserPath(value, homedir)`.
pub fn expand_user_path(value: &str, homedir: &str) -> String {
    let trimmed = agents_kernel_js::js_text::js_trim(value);
    if has_home_prefix(trimmed) {
        // TS: resolve(homedir(), trimmed.slice(2)) — slice(2) drops "~/"
        // (or the lone "~"), so "~" -> resolve(home, ""). JS slice clamps.
        let rest = if trimmed.len() >= 2 {
            &trimmed[2..]
        } else {
            ""
        };
        resolve_one(homedir, rest)
    } else {
        resolve_one("", trimmed)
    }
}

/// `resolvePathFromBase(baseCwd, requestedPath, homedir)`.
pub fn resolve_path_from_base(base_cwd: &str, requested_path: &str, homedir: &str) -> String {
    let trimmed = agents_kernel_js::js_text::js_trim(requested_path);
    if has_home_prefix(trimmed) || is_absolute_posix(trimmed) || is_absolute_win32(trimmed) {
        expand_user_path(trimmed, homedir)
    } else {
        resolve_one(base_cwd, trimmed)
    }
}

/// `isSameOrDescendantPath`.
pub fn is_same_or_descendant_path(base_path: &str, candidate_path: &str) -> bool {
    let normalize = |p: &str| {
        let replaced = p.replace('\\', "/");
        replaced.strip_suffix('/').unwrap_or(&replaced).to_string()
    };
    let mut base = normalize(base_path);
    let mut candidate = normalize(candidate_path);
    let drive = |s: &str| {
        let b = s.as_bytes();
        b.len() >= 3 && b[0].is_ascii_alphabetic() && b[1] == b':' && b[2] == b'/'
    };
    if drive(&base) || drive(&candidate) {
        base = base.to_lowercase();
        candidate = candidate.to_lowercase();
    }
    candidate == base || candidate.starts_with(&format!("{base}/"))
}
