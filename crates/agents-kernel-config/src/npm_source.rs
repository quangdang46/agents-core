//! Pure npm-source identity helpers (`packages/server/src/server/plugins/managed-source/npm.ts` subset).
//! fetch/install stays TS.

pub const NPM_SOURCE_PATTERN_DESC: &str = "name(@spec)?";

pub fn is_npm_source(source: &str) -> bool {
    source.starts_with("npm:") || matches_npm_pattern(source)
}

fn is_name_first(c: char) -> bool {
    c.is_ascii_lowercase() || c.is_ascii_digit()
}
fn is_name_char(c: char) -> bool {
    c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '_' | '-')
}

fn parse_name(spec: &str) -> Option<(&str, Option<&str>)> {
    let (name, spec_part): (&str, Option<&str>) = if let Some(stripped) = spec.strip_prefix('@') {
        // scoped: @scope/name[@spec]
        let scope_end = stripped.find('/')?;
        let scope = &stripped[..scope_end];
        if scope.is_empty()
            || !scope.chars().next().is_some_and(is_name_first)
            || !scope.chars().all(is_name_char)
        {
            return None;
        }
        let rest = &stripped[scope_end + 1..];
        // name part up to optional @
        let (pkg, spec_opt) = match rest.rfind('@') {
            Some(at) => (&rest[..at], Some(&rest[at + 1..])),
            None => (rest, None),
        };
        if pkg.is_empty()
            || !pkg.chars().next().is_some_and(is_name_first)
            || !pkg.chars().all(is_name_char)
        {
            return None;
        }
        let _ = stripped;
        // reconstruct full name including @
        (spec, spec_opt)
    } else {
        match spec.rfind('@') {
            Some(at) => (&spec[..at], Some(&spec[at + 1..])),
            None => (spec, None),
        }
    };
    let name_part = match spec_part {
        Some(_) => name,
        None => name,
    };
    // validate the name portion (excluding spec)
    let bare_name = match spec_part {
        Some(_) => &name_part[..name_part.len() - (spec_part.unwrap().len() + 1)],
        None => name_part,
    };
    let validate = |n: &str| -> bool {
        if let Some(scoped) = n.strip_prefix('@') {
            let Some((scope, pkg)) = scoped.split_once('/') else {
                return false;
            };
            !scope.is_empty()
                && scope.chars().next().is_some_and(is_name_first)
                && scope.chars().all(is_name_char)
                && !pkg.is_empty()
                && pkg.chars().next().is_some_and(is_name_first)
                && pkg.chars().all(is_name_char)
                && !pkg.contains('/')
        } else {
            !n.is_empty()
                && n.chars().next().is_some_and(is_name_first)
                && n.chars().all(is_name_char)
        }
    };
    if !validate(bare_name) {
        return None;
    }
    if let Some(sp) = spec_part {
        if sp.is_empty()
            || sp.contains('@')
            || sp.contains(':')
            || sp.contains('/')
            || sp.contains('\\')
        {
            return None;
        }
    }
    Some((bare_name, spec_part))
}

pub fn matches_npm_pattern(spec: &str) -> bool {
    parse_name(spec).is_some()
}

pub fn parse_npm_source(source: &str) -> Result<(String, String), String> {
    let spec = source.strip_prefix("npm:").unwrap_or(source);
    let Some((name, requested)) = parse_name(spec) else {
        return Err(format!("Invalid npm plugin source: {source}. Use npm:package or npm:@scope/package@version, tag, or range."));
    };
    let requested_spec = requested.unwrap_or("latest");
    if requested_spec.is_empty() || requested_spec != requested_spec.trim() {
        return Err(
            "An npm version, tag, or range must be non-empty without surrounding spaces"
                .to_string(),
        );
    }
    Ok((name.to_string(), requested_spec.to_string()))
}

pub fn is_same_npm_artifact(
    installed_version: &str,
    installed_integrity: &str,
    target_version: &str,
    target_integrity: &str,
) -> bool {
    installed_version == target_version && installed_integrity == target_integrity
}
