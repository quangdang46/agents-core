//! Port of `packages/protocol/src/plugin-overview.ts`.

/// `pluginOverviewUrl`: validate decoded Markdown destinations.
pub fn plugin_overview_url(value: Option<&str>) -> Option<String> {
    let value = value?;
    if value.is_empty() {
        return None;
    }
    let bytes = value.as_bytes();
    // must start with https:// and have a hostname char after (not / ? #)
    let lower = value.to_ascii_lowercase();
    if !lower.starts_with("https://") {
        return None;
    }
    let after_scheme = &value[8..];
    let first = after_scheme.as_bytes().first().copied()?;
    if first == b'/' || first == b'?' || first == b'#' {
        return None;
    }
    // reject control chars (U+0000-U+0020, U+007F) and backslash
    for &b in bytes {
        if b <= 0x20 || b == 0x7f || b == b'\\' {
            return None;
        }
    }
    // basic URL parse: protocol https:, has hostname, no username/password
    // find authority end
    let authority_and_rest = &value[8..];
    let authority_end = authority_and_rest
        .find(|c| c == '/' || c == '?' || c == '#')
        .unwrap_or(authority_and_rest.len());
    let authority = &authority_and_rest[..authority_end];
    if authority.is_empty() {
        return None;
    }
    // reject userinfo
    if authority.contains('@') {
        return None;
    }
    // host may be host or host:port or [ipv6] or [ipv6]:port
    let host = if authority.starts_with('[') {
        let end = authority.find(']')?;
        &authority[1..end]
    } else {
        authority.split(':').next().unwrap_or("")
    };
    if host.is_empty() {
        return None;
    }
    // ensure it parsed as https URL by a conservative check: no spaces, has dot/colon/valid host chars
    // (we already rejected controls/backslash/userinfo)
    Some(value.to_string())
}
