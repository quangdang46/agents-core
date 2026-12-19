//! Secret redaction for operator-facing JSON views (CLI
//! `--json`, daemon config read, agent snapshots).
//!
//! Stored state legitimately carries secrets: provider `env`
//! values, MCP server `env`/`headers`, plugin settings, host
//! credentials, provider options like `apiKey`. A read view
//! must show the shape (which keys are set) without the
//! values, so `--json` output is safe to paste into logs and
//! issues. Redaction is by key name, recursively, plus whole
//! `env`/`headers` maps (every value is a potential secret
//! whatever the variable is called) and URL userinfo /
//! secret-named query parameters inside string values.
//!
//! Deliberately not redacted: identifiers (`credentialId`,
//! `principalId`), usage counters (`inputTokens`,
//! `tokenCount`), and the pairing `code` / issued credential
//! token a command exists to print once for the operator —
//! those call sites print explicit fields, not stored state.

use serde_json::Value;

/// Sentinel replacing secret values in read views.
pub const REDACTED: &str = "[redacted]";

fn normalized(key: &str) -> String {
    key.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

/// Word segments of a key, lowercased: split on
/// non-alphanumerics and camel humps (`dbPass` ->
/// `[db, pass]`, `DB_PASS` -> `[db, pass]`, `envPassThrough`
/// -> `[env, pass, through]`, `bypass` -> `[bypass]`). For
/// the short secret words (`pass`, `pin`) whose bare suffix
/// would swallow harmless keys (`compass`, `spin`,
/// `pinnedAt`), segment position is the careful match.
fn key_segments(key: &str) -> Vec<String> {
    let mut segments = Vec::new();
    let mut current = String::new();
    let mut prev: Option<char> = None;
    let chars: Vec<char> = key.chars().collect();
    for (index, ch) in chars.iter().enumerate() {
        if !ch.is_ascii_alphanumeric() {
            if !current.is_empty() {
                segments.push(std::mem::take(&mut current));
            }
            prev = None;
            continue;
        }
        let boundary = match prev {
            // lower/digit -> upper hump (`dbPass`).
            Some(p)
                if (p.is_ascii_lowercase() || p.is_ascii_digit()) && ch.is_ascii_uppercase() =>
            {
                true
            }
            // Acronym tail (`DBPass`: boundary before `P`).
            Some(p)
                if p.is_ascii_uppercase()
                    && ch.is_ascii_uppercase()
                    && chars
                        .get(index + 1)
                        .is_some_and(|next| next.is_ascii_lowercase()) =>
            {
                true
            }
            _ => false,
        };
        if boundary && !current.is_empty() {
            segments.push(std::mem::take(&mut current));
        }
        current.extend(ch.to_lowercase());
        prev = Some(*ch);
    }
    if !current.is_empty() {
        segments.push(current);
    }
    segments
}

/// Whether a JSON object key names a secret value. Suffix
/// matching catches `authToken`, `clientSecret`, `x-api-key`,
/// `databaseDsn`, `dbConnectionString`, `accessJwt`,
/// `webhookSignature`, `seedPhrase`, `walletMnemonic`,
/// `webhookUrl` (its path commonly carries the token), and
/// the named key kinds config files
/// actually carry (`sshKey`, `deployKey`, `licenseKey`,
/// `sharedKey`, `hmacKey`, `webhookKey` — a bare `key` or
/// `publicKey`/`sortKey` is not assumed secret); one-time-code
/// names (`otp`, `totp`, `hotp`, `otpCode`, `totpSecret`)
/// match by prefix/suffix. `tokenCount`/`maxTokens` (usage)
/// and `credentialId` (identifier) do not match. The short
/// words `pass`/`pin`/`seed` match by segment, not suffix:
/// `dbPass`/`userPin`/`pinCode`/`walletSeed` are secrets,
/// `compass`, `bypass`, `envPassThrough`, `spin`,
/// `pinnedAt`, and `seedCount` are not; a bare `pass`,
/// `pin`, or `seed` key is a secret exactly. `auth`
/// matches exactly only: `authKind` (a kind tag) and `author`
/// (a name) are not secrets, while a bare `auth` value is a
/// credential blob (`"auth": "Bearer …"`, a basic-auth
/// string, …).
pub fn is_secret_key(original_key: &str) -> bool {
    let key = normalized(original_key);
    // One-time codes: `otp`/`totp`/`hotp` alone or as the
    // tail (`backupOtp`), or leading a secret-shaped compound
    // (`otpCode`, `totpSeed`); `totpEnabled` (a flag) is not.
    if key.ends_with("otp")
        || ["otp", "totp", "hotp"].iter().any(|prefix| {
            key.strip_prefix(prefix).is_some_and(|rest| {
                matches!(
                    rest,
                    "code" | "secret" | "seed" | "key" | "token" | "auth" | "url" | "uri" | "value"
                )
            })
        })
    {
        return true;
    }
    // Segment-position short words (see `key_segments`):
    // a trailing `pass`/`pin`/`seed` segment, a leading
    // `pin` segment (`pinCode`), or a bare `pass`/`pin`/
    // `seed`. The raw key is needed here — `normalized` has
    // already erased the segment boundaries.
    let segments = key_segments(original_key);
    if segments
        .last()
        .is_some_and(|last| matches!(last.as_str(), "pass" | "pin" | "seed"))
        && segments.len() > 1
        || segments.first().is_some_and(|first| first == "pin")
            && segments.get(1).is_some_and(|second| second == "code")
        || matches!(key.as_str(), "pass" | "pin" | "seed")
    {
        return true;
    }
    if matches!(
        key.as_str(),
        "auth"
            | "authorization"
            | "authorizationheader"
            | "bearer"
            | "cookie"
            | "setcookie"
            | "sessioncookie"
            | "tokenhash"
            | "codehash"
    ) {
        return true;
    }
    [
        "password",
        "passwd",
        "passphrase",
        "secret",
        "credential",
        "credentials",
        "apikey",
        "privatekey",
        "accesskey",
        "sessionkey",
        "signingkey",
        "encryptionkey",
        "secretkey",
        "masterkey",
        "authkey",
        "sshkey",
        "deploykey",
        "licensekey",
        "sharedkey",
        "hmackey",
        "webhookkey",
        "token",
        "dsn",
        "connectionstring",
        "jwt",
        "signature",
        // Flat (segment-less) spellings of the short words
        // above, plus recovery phrases and webhook URLs
        // whose path carries the token.
        "dbpass",
        "passcode",
        "pincode",
        "seedphrase",
        "mnemonic",
        "mnemonicphrase",
        "webhookurl",
        "webhookuri",
    ]
    .iter()
    .any(|suffix| key.ends_with(suffix))
}

fn is_env_map_key(key: &str) -> bool {
    matches!(normalized(key).as_str(), "env" | "headers" | "environment")
}

/// Query/fragment parameter names that are secret only in
/// URL-parameter position (`?key=…`, `#access_token=…`):
/// a bare JSON `key`/`code` field is not a secret.
fn is_secret_param(name: &str) -> bool {
    is_secret_key(name)
        || matches!(
            normalized(name).as_str(),
            "key" | "code" | "sig" | "signature" | "accesstoken" | "idtoken"
        )
}

fn redact_params(params: &str) -> String {
    // `&` and `;` both separate params; a percent-encoded
    // name (`%74oken`) is decoded before the secret check.
    let mut out = String::with_capacity(params.len());
    let mut offset = 0;
    for (index, pair) in params.split(['&', ';']).enumerate() {
        if index > 0 {
            out.push(params.as_bytes()[offset - 1] as char);
        }
        offset += pair.len() + 1;
        match pair.split_once('=') {
            Some((name, _)) if is_secret_param(&percent_decode_name(name)) => {
                out.push_str(name);
                out.push('=');
                out.push_str(REDACTED);
            }
            _ => out.push_str(pair),
        }
    }
    out
}

fn percent_decode_name(name: &str) -> String {
    let bytes = name.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let decoded = if bytes[i] == b'%' && i + 2 < bytes.len() {
            std::str::from_utf8(&bytes[i + 1..i + 3])
                .ok()
                .and_then(|hex| u8::from_str_radix(hex, 16).ok())
        } else {
            None
        };
        if let Some(byte) = decoded {
            out.push(byte);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Redact token-bearing webhook URL paths: Discord
/// `/api/webhooks/<id>/<token>`, Slack
/// `hooks.slack.com/services/<team>/<channel>/<token>`
/// (the whole tail is the credential), and a generic
/// `/webhook/<long-token>` segment. Ordinary paths
/// (`/webhooks/github`, `/api/webhooks` listings) stay.
fn redact_webhook_paths(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(scheme_end) = rest.find("://") {
        let authority_start = scheme_end + 3;
        let tail = &rest[authority_start..];
        let authority_len = tail
            .find(['/', '?', '#', ' ', '\t', '"', '\''])
            .unwrap_or(tail.len());
        let authority = &tail[..authority_len];
        let after_authority = &tail[authority_len..];
        if !after_authority.starts_with('/') {
            out.push_str(&rest[..authority_start + authority_len]);
            rest = after_authority;
            continue;
        }
        let path_len = after_authority
            .find(['?', '#', ' ', '\t', '"', '\''])
            .unwrap_or(after_authority.len());
        let path = &after_authority[..path_len];
        let segments: Vec<&str> = path.split('/').collect();
        // Segment index ranges to replace, by shape.
        let mut redact_from: Option<usize> = None;
        let host = authority.rsplit('@').next().unwrap_or(authority);
        let host = host.split(':').next().unwrap_or(host);
        if host.eq_ignore_ascii_case("hooks.slack.com")
            && segments.get(1) == Some(&"services")
            && segments.len() > 2
        {
            redact_from = Some(2);
        } else if let Some(pos) = segments.iter().position(|seg| *seg == "webhooks") {
            // Discord shape only: `/api/webhooks/<id>/<token>`.
            if pos > 0 && segments[pos - 1] == "api" && segments.len() > pos + 2 {
                redact_from = Some(pos + 2);
            }
        } else if let Some(pos) = segments.iter().position(|seg| *seg == "webhook") {
            if let Some(token) = segments.get(pos + 1) {
                if token.len() >= 20
                    && token
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
                {
                    redact_from = Some(pos + 1);
                }
            }
        }
        out.push_str(&rest[..authority_start + authority_len]);
        match redact_from {
            Some(from) => {
                for (index, segment) in segments.iter().enumerate() {
                    if index > 0 {
                        out.push('/');
                    }
                    if index >= from && !segment.is_empty() {
                        out.push_str(REDACTED);
                    } else {
                        out.push_str(segment);
                    }
                }
            }
            None => out.push_str(path),
        }
        rest = &after_authority[path_len..];
    }
    out.push_str(rest);
    out
}

/// Redact URL userinfo and secret-named query/fragment
/// values inside a string, for every URL in it. Non-URL
/// strings pass through unchanged.
fn redact_url_secrets(text: &str) -> String {
    let text = &redact_webhook_paths(text);
    let mut out = text.to_string();
    // Userinfo for each `scheme://authority` occurrence.
    let mut search_from = 0;
    while let Some(rel) = out[search_from..].find("://") {
        let authority_start = search_from + rel + 3;
        let authority_end = out[authority_start..]
            .find(['/', '?', '#', ' ', '\t', '"', '\''])
            .map(|i| authority_start + i)
            .unwrap_or(out.len());
        if let Some(at) = out[authority_start..authority_end].rfind('@') {
            let at = authority_start + at;
            out.replace_range(authority_start..at, REDACTED);
            search_from = authority_start + REDACTED.len();
        } else {
            search_from = authority_end.max(authority_start);
        }
        if search_from >= out.len() {
            break;
        }
    }
    // Query and fragment params, each section once (a second
    // URL's params ride in the same `&`-joined tail and are
    // covered by the same pass).
    for marker in ['?', '#'] {
        if let Some(start) = out.find(marker) {
            let (head, rest) = out.split_at(start + 1);
            let (params, tail) = if marker == '?' {
                match rest.find('#') {
                    Some(hash) => rest.split_at(hash),
                    None => (rest, ""),
                }
            } else {
                (rest, "")
            };
            // Only treat as params when it looks like k=v pairs;
            // a bare fragment word stays.
            if params.contains('=') {
                out = format!("{head}{}{tail}", redact_params(params));
            }
        }
    }
    out
}

/// Redact credential-shaped substrings in free text from an
/// external process/service (provider stderr, upstream error
/// bodies): URL userinfo/params plus [`redact_secret_text`].
pub fn redact_free_text(text: &str) -> String {
    redact_secret_text(&redact_url_secrets(text))
}

/// Whether a `--flag` token names a secret value
/// (`--api-key`, `--token`, `--access-token`, `--password`,
/// `--dsn`, …). The flag name goes through [`is_secret_key`],
/// so `--token-count`, `--auth-kind`, and `--author` — usage
/// counters, kind tags, names — are not secret flags.
fn is_secret_flag(flag: &str) -> bool {
    let Some(name) = flag.strip_prefix("--") else {
        return false;
    };
    let name = name.split('=').next().unwrap_or(name);
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        && is_secret_key(name)
}

/// Length of the flag value starting at `value` (the text
/// right after `--flag=` or after the whitespace following
/// `--flag`): a quoted value runs to its closing quote, an
/// unquoted one to the next whitespace/quote/semicolon.
fn flag_value_len(value: &str) -> usize {
    let mut chars = value.char_indices();
    match chars.next() {
        Some((_, quote @ ('"' | '\''))) => {
            for (idx, c) in chars {
                if c == quote {
                    return idx + c.len_utf8();
                }
            }
            value.len()
        }
        _ => value
            .char_indices()
            .take_while(|(_, c)| !c.is_whitespace() && !matches!(c, '"' | '\'' | '`' | ';' | '&'))
            .map(|(idx, c)| idx + c.len_utf8())
            .last()
            .unwrap_or(0),
    }
}

/// Length of the whitespace run at the start of `text`.
/// Newlines count only where a value may sit on the line
/// after its separator (pretty-printed JSON/YAML, wrapped
/// headers); elsewhere a newline ends the value.
fn whitespace_len(text: &str, allow_newline: bool) -> usize {
    text.char_indices()
        .take_while(|(_, c)| matches!(c, ' ' | '\t') || allow_newline && matches!(c, '\r' | '\n'))
        .map(|(idx, c)| idx + c.len_utf8())
        .last()
        .unwrap_or(0)
}

/// Whether `value` (found after a newline following a
/// separator) is really the next key, not this key's value:
/// `password:` with an empty value followed by
/// `username: bob`, or `API_KEY=` followed by the next
/// `NEXT=visible` env assignment. Eating the next key as
/// the secret would mangle harmless fields; a genuine
/// value on the next line (quoted, or a bare scalar that
/// is not key-shaped) does not match.
fn looks_like_env_assignment(value: &str) -> bool {
    let name_len = value
        .char_indices()
        .take_while(|(_, c)| c.is_ascii_uppercase() || c.is_ascii_digit() || *c == '_')
        .map(|(idx, c)| idx + c.len_utf8())
        .last()
        .unwrap_or(0);
    name_len > 0
        && value[..name_len]
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_uppercase() || c == '_')
        && value[name_len..].starts_with('=')
}

fn looks_like_next_key(value: &str, separator: char) -> bool {
    if separator == '=' && looks_like_env_assignment(value) {
        return true;
    }
    let (quote, name_start) = match value.chars().next() {
        Some(q @ ('"' | '\'')) => (Some(q), q.len_utf8()),
        _ => (None, 0),
    };
    let name_rest = &value[name_start..];
    let name_len = name_rest
        .char_indices()
        .take_while(|(_, c)| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .map(|(idx, c)| idx + c.len_utf8())
        .last()
        .unwrap_or(0);
    if name_len == 0 {
        return false;
    }
    let mut cursor = name_start + name_len;
    if let Some(q) = quote {
        if value[cursor..].starts_with(q) {
            cursor += q.len_utf8();
        } else {
            return false;
        }
    }
    let after_name = &value[cursor..];
    let after_ws = &after_name[whitespace_len(after_name, false)..];
    after_ws
        .strip_prefix(':')
        .is_some_and(|rest| rest.is_empty() || rest.starts_with([' ', '\t', '\r', '\n']))
}

/// Length of an auth-scheme credential at the start of
/// `value`: `Bearer`/`Basic` (any case), a whitespace run
/// of any length (double spaces and tabs included, plus a
/// header-fold newline), and the token. `None` when the
/// scheme word stands alone or the next line is another
/// header, so the caller falls back to plain value
/// redaction instead of eating the following field.
fn auth_scheme_value_len(value: &str) -> Option<usize> {
    for scheme in ["bearer", "basic"] {
        let Some(head) = value.get(..scheme.len()) else {
            continue;
        };
        if !head.eq_ignore_ascii_case(scheme) {
            continue;
        }
        let after_scheme = &value[scheme.len()..];
        let ws = whitespace_len(after_scheme, true);
        if ws == 0 {
            return None;
        }
        let token = &after_scheme[ws..];
        if after_scheme[..ws].contains(['\r', '\n']) && looks_like_next_key(token, ':') {
            return None;
        }
        let token_len = flag_value_len(token);
        if token_len == 0 {
            return None;
        }
        return Some(scheme.len() + ws + token_len);
    }
    None
}

/// Redact every pair in a `Cookie:`/`Set-Cookie:` header
/// value, not just the first: `session=…; csrf=…` keeps
/// both names and replaces both values, bare attributes
/// (`HttpOnly`, `Secure`, `Partitioned`) stay, and any
/// other bare segment is treated as a token. The header
/// value runs to the end of the line (or a closing
/// quote/brace), so a following header on the next line
/// is untouched. Returns the redacted text and the number
/// of bytes consumed from `value`.
fn redact_cookie_header_value(value: &str) -> (String, usize) {
    let consumed = value
        .find(['\n', '\r', '"', '\'', '`', '}', ']', '<'])
        .unwrap_or(value.len());
    let header = &value[..consumed];
    let mut out = String::with_capacity(header.len());
    for (index, segment) in header.split(';').enumerate() {
        if index > 0 {
            out.push(';');
        }
        let leading = whitespace_len(segment, false);
        let rest = &segment[leading..];
        let trimmed = rest.trim_end_matches([' ', '\t']);
        let trailing = &rest[trimmed.len()..];
        match trimmed.split_once('=') {
            Some((name, _))
                if !name.trim().is_empty()
                    && !name
                        .trim()
                        .contains(|c: char| c.is_whitespace() || c == ':') =>
            {
                out.push_str(&segment[..leading]);
                out.push_str(name);
                out.push('=');
                out.push_str(REDACTED);
                out.push_str(trailing);
            }
            _ if trimmed.is_empty()
                || ["httponly", "secure", "partitioned"]
                    .iter()
                    .any(|attr| trimmed.eq_ignore_ascii_case(attr)) =>
            {
                out.push_str(segment);
            }
            _ => {
                out.push_str(&segment[..leading]);
                out.push_str(REDACTED);
                out.push_str(trailing);
            }
        }
    }
    (out, consumed)
}

/// Redact credential-shaped substrings inside free text
/// (error messages, stderr, log lines): `Bearer <token>`
/// (any case), `sk-`/`sk_`-style API keys, and secret flag
/// values (`--api-key=…`, `--token …`) wherever they
/// appear — not only under a secret-named JSON key. A bare
/// word `bearer` with no token after it is left alone, as is
/// a secret flag with no value (`--token` at end of text, or
/// followed by another flag).
pub fn redact_secret_text(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    'outer: while i < bytes.len() {
        let rest = &text[i..];
        // Secret flag values: `--api-key=…` / `--token …` at a
        // boundary (start, or a non-word, non-dash byte before).
        if rest.starts_with("--")
            && (i == 0
                || !bytes[i - 1].is_ascii_alphanumeric()
                    && bytes[i - 1] != b'_'
                    && bytes[i - 1] != b'-')
        {
            let name_len = rest[2..]
                .char_indices()
                .take_while(|(_, c)| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
                .map(|(idx, c)| idx + c.len_utf8())
                .last()
                .unwrap_or(0);
            let flag = &rest[..2 + name_len];
            if name_len > 0 && is_secret_flag(flag) {
                let after = &rest[flag.len()..];
                if let Some(after_eq) = after.strip_prefix('=') {
                    // The value may sit on the line after
                    // `--flag=` (wrapped command lines).
                    let ws_len = whitespace_len(after_eq, true);
                    let value = &after_eq[ws_len..];
                    let next_field = ws_len > 0 && looks_like_env_assignment(value)
                        || after_eq[..ws_len].contains(['\r', '\n'])
                            && (value.starts_with("--") || looks_like_next_key(value, '='));
                    if !next_field {
                        let value_len = flag_value_len(value);
                        if value_len > 0 {
                            out.push_str(&rest[..flag.len() + 1 + ws_len]);
                            out.push_str(REDACTED);
                            i += flag.len() + 1 + ws_len + value_len;
                            continue;
                        }
                    }
                } else if after.starts_with([' ', '\t', '\r', '\n']) {
                    let ws_len = whitespace_len(after, true);
                    let value = &after[ws_len..];
                    // Another flag (or end of text) means this
                    // flag carried no value; never eat the next
                    // flag as if it were the secret. A key on
                    // the next line is likewise not the value.
                    let next_field =
                        after[..ws_len].contains(['\r', '\n']) && looks_like_next_key(value, '=');
                    if !value.is_empty() && !value.starts_with("--") && !next_field {
                        let value_len = flag_value_len(value);
                        if value_len > 0 {
                            out.push_str(&rest[..flag.len() + ws_len]);
                            out.push_str(REDACTED);
                            i += flag.len() + ws_len + value_len;
                            continue;
                        }
                    }
                }
            }
        }
        let boundary = i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_';
        if boundary {
            // Known token prefixes (forge/chat tokens).
            for prefix in [
                "ghp_",
                "gho_",
                "ghu_",
                "ghs_",
                "ghr_",
                "github_pat_",
                "glpat-",
                "xoxb-",
                "xoxp-",
            ] {
                if rest.starts_with(prefix) {
                    let token_len = rest
                        .char_indices()
                        .take_while(|(_, c)| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
                        .map(|(idx, c)| idx + c.len_utf8())
                        .last()
                        .unwrap_or(0);
                    if token_len >= prefix.len() + 8 {
                        out.push_str(REDACTED);
                        i += token_len;
                        continue 'outer;
                    }
                }
            }
            // Secret-named assignment in JSON / header shape:
            // `{"apiKey": "…"}`, `{'password': '…'}`, `x-api-key: …`,
            // `Authorization: <raw>`, `Cookie: session=…`. The
            // name may be quoted and contain `-`/`_`; separator
            // is `:` or `=` with optional whitespace. Harmless
            // fields (`tokenCount: 5`, `authKind: oauth`,
            // `author: …`) do not match is_secret_key.
            {
                let (quote, name_start) = match rest.chars().next() {
                    Some(q @ ('"' | '\'')) => (Some(q), q.len_utf8()),
                    _ => (None, 0),
                };
                let name_rest = &rest[name_start..];
                let name_len = name_rest
                    .char_indices()
                    .take_while(|(_, c)| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
                    .map(|(idx, c)| idx + c.len_utf8())
                    .last()
                    .unwrap_or(0);
                if name_len >= 3 && is_secret_key(&name_rest[..name_len]) {
                    let mut cursor = name_start + name_len;
                    if let Some(q) = quote {
                        if rest[cursor..].starts_with(q) {
                            cursor += q.len_utf8();
                        } else {
                            cursor = usize::MAX;
                        }
                    }
                    if cursor != usize::MAX {
                        let after_name = &rest[cursor..];
                        // Whitespace around the separator may
                        // include a newline: pretty-printed
                        // JSON/YAML puts the value on the line
                        // after `:`/`=`.
                        let ws = whitespace_len(after_name, true);
                        let after_ws = &after_name[ws..];
                        if after_ws.starts_with([':', '=']) {
                            let separator = after_ws.as_bytes()[0] as char;
                            let after_sep = &after_ws[1..];
                            let ws2 = whitespace_len(after_sep, true);
                            let value = &after_sep[ws2..];
                            // An empty value followed by the
                            // next key on the next line is not
                            // a secret value; leave both fields
                            // for their own evaluation.
                            let next_field =
                                separator == '=' && ws2 > 0 && looks_like_env_assignment(value)
                                    || after_sep[..ws2].contains(['\r', '\n'])
                                        && looks_like_next_key(value, separator);
                            if !next_field {
                                let head_len = cursor + ws + 1 + ws2;
                                // `Cookie:`/`Set-Cookie:` header:
                                // every `name=value` pair in the
                                // value is a credential, not
                                // just the first. A quoted value
                                // is consumed whole below.
                                let name = &name_rest[..name_len];
                                if separator == ':'
                                    && matches!(normalized(name).as_str(), "cookie" | "setcookie")
                                    && !value.starts_with(['"', '\''])
                                {
                                    let (redacted, consumed) = redact_cookie_header_value(value);
                                    if consumed > 0 && !value[..consumed].trim().is_empty() {
                                        out.push_str(&rest[..head_len]);
                                        out.push_str(&redacted);
                                        i += head_len + consumed;
                                        continue;
                                    }
                                }
                                // `Authorization: Bearer  <token>`:
                                // consume scheme, its whitespace
                                // run, and the token, not just
                                // the scheme word.
                                let value_len = auth_scheme_value_len(value)
                                    .unwrap_or_else(|| flag_value_len(value));
                                if value_len > 0 {
                                    out.push_str(&rest[..head_len]);
                                    // Keep surrounding quotes on a
                                    // quoted value.
                                    if value.starts_with(['"', '\'']) {
                                        let q = &value[..1];
                                        out.push_str(q);
                                        out.push_str(REDACTED);
                                        out.push_str(q);
                                    } else {
                                        out.push_str(REDACTED);
                                    }
                                    i += head_len + value_len;
                                    continue;
                                }
                            }
                        }
                    }
                }
            }
            // Env assignment `NAME=value` with a secret-named
            // variable (argv elements, `env: ["K=V"]`, stderr).
            let name_len = rest
                .char_indices()
                .take_while(|(_, c)| c.is_ascii_alphanumeric() || *c == '_')
                .map(|(idx, c)| idx + c.len_utf8())
                .last()
                .unwrap_or(0);
            if name_len >= 3 && rest[name_len..].starts_with('=') {
                let name = &rest[..name_len];
                if is_secret_key(name)
                    || normalized(name).ends_with("apikey")
                    || normalized(name).contains("secret")
                    || normalized(name).contains("password")
                {
                    // The value may sit on the line after
                    // `NAME=`; the next env assignment on
                    // that line is not the value.
                    let after_eq = &rest[name_len + 1..];
                    let ws_len = whitespace_len(after_eq, true);
                    let value = &after_eq[ws_len..];
                    let next_field = ws_len > 0 && looks_like_env_assignment(value)
                        || after_eq[..ws_len].contains(['\r', '\n'])
                            && looks_like_next_key(value, '=');
                    if !next_field {
                        let value_len = flag_value_len(value);
                        if value_len > 0 {
                            out.push_str(&rest[..name_len + 1 + ws_len]);
                            out.push_str(REDACTED);
                            i += name_len + 1 + ws_len + value_len;
                            continue;
                        }
                    }
                }
            }
            // Basic <base64> credentials: scheme, a
            // space/tab run of any length (double spaces
            // included), then the token.
            if rest
                .get(..5)
                .is_some_and(|head| head.eq_ignore_ascii_case("basic"))
            {
                let after_scheme = &rest[5..];
                let ws_len = whitespace_len(after_scheme, false);
                if ws_len > 0 {
                    let after = &after_scheme[ws_len..];
                    let token_len = after
                        .char_indices()
                        .take_while(|(_, c)| {
                            c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '=' | '-' | '_')
                        })
                        .map(|(idx, c)| idx + c.len_utf8())
                        .last()
                        .unwrap_or(0);
                    if token_len >= 8 {
                        out.push_str(&rest[..5 + ws_len]);
                        out.push_str(REDACTED);
                        i += 5 + ws_len + token_len;
                        continue;
                    }
                }
            }
        }
        // Bearer <token>: word boundary before, a space/tab
        // run of any length, then the token.
        if rest
            .get(..6)
            .is_some_and(|head| head.eq_ignore_ascii_case("bearer"))
        {
            let boundary = i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_';
            if boundary {
                let after_scheme = &rest[6..];
                let ws_len = whitespace_len(after_scheme, false);
                if ws_len > 0 {
                    let after = &after_scheme[ws_len..];
                    let token_len = after
                        .char_indices()
                        .take_while(|(_, c)| {
                            c.is_ascii_alphanumeric()
                                || matches!(c, '.' | '_' | '~' | '+' | '/' | '=' | '-')
                        })
                        .map(|(idx, c)| idx + c.len_utf8())
                        .last()
                        .unwrap_or(0);
                    if token_len >= 4 {
                        out.push_str(&rest[..6 + ws_len]);
                        out.push_str(REDACTED);
                        i += 6 + ws_len + token_len;
                        continue;
                    }
                }
            }
        }
        // sk-... / sk_... API keys at a word boundary.
        if (rest.starts_with("sk-") || rest.starts_with("sk_"))
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_')
        {
            let token_len = rest
                .char_indices()
                .take_while(|(_, c)| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
                .map(|(idx, c)| idx + c.len_utf8())
                .last()
                .unwrap_or(0);
            if token_len >= 11 {
                out.push_str(REDACTED);
                i += token_len;
                continue;
            }
        }
        let ch_len = rest.chars().next().map(char::len_utf8).unwrap_or(1);
        out.push_str(&rest[..ch_len]);
        i += ch_len;
    }
    out
}

/// Redact every secret-named value in `value`, recursively.
/// Keys stay visible; values become [`REDACTED`]. `null`
/// stays `null` (unset is not a secret).
pub fn redact_secret_values(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (key, entry) in map.iter_mut() {
                // Null (unset) and booleans (`hasCredential`)
                // carry no secret value.
                if entry.is_null() || entry.is_boolean() {
                    continue;
                }
                if normalized(key) == "auth" && entry.is_object() {
                    // `daemon.auth` is a section, not a credential
                    // blob: recurse so its `password`/`token`
                    // subkeys redact while the section shape (and
                    // non-secret subfields) stays visible. A
                    // scalar/array `auth` is wholesale below.
                    redact_secret_values(entry);
                } else if is_secret_key(key) {
                    *entry = Value::String(REDACTED.to_string());
                } else if is_env_map_key(key) {
                    match entry {
                        Value::Object(env) => {
                            for env_value in env.values_mut() {
                                if !env_value.is_null() {
                                    *env_value = Value::String(REDACTED.to_string());
                                }
                            }
                        }
                        Value::Array(items) => {
                            // `env: ["K=V", …]` shape: every
                            // value is a potential secret.
                            for item in items.iter_mut() {
                                if let Some(text) = item.as_str() {
                                    if let Some((name, _)) = text.split_once('=') {
                                        *item = Value::String(format!("{name}={REDACTED}"));
                                        continue;
                                    }
                                }
                                if !item.is_null() && !item.is_boolean() {
                                    *item = Value::String(REDACTED.to_string());
                                }
                            }
                        }
                        other => redact_secret_values(other),
                    }
                } else {
                    redact_secret_values(entry);
                }
            }
        }
        Value::Array(items) => {
            // Argv shape: a bare secret flag (`"--token"`) makes
            // the next element its value. `--api-key=…` inside
            // one element is handled by the string redaction.
            let mut redact_next = false;
            for item in items {
                if redact_next {
                    redact_next = false;
                    let flag_shaped = item
                        .as_str()
                        .is_some_and(|s| s.starts_with("--") && s.len() > 2);
                    if !item.is_null() && !item.is_boolean() && !flag_shaped {
                        *item = Value::String(REDACTED.to_string());
                        continue;
                    }
                }
                if let Some(flag) = item.as_str() {
                    if !flag.contains('=') && is_secret_flag(flag) {
                        redact_next = true;
                    }
                }
                redact_secret_values(item);
            }
        }
        Value::String(text) => {
            *text = redact_secret_text(&redact_url_secrets(text));
        }
        _ => {}
    }
}

/// Owned convenience wrapper for print sites.
pub fn redacted_json<T: serde::Serialize>(value: &T) -> Value {
    let mut value = serde_json::to_value(value).unwrap_or(Value::Null);
    redact_secret_values(&mut value);
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn planted_secrets_never_survive_redaction() {
        let fake = concat!("PLA", "NTED");
        let mut value = json!({
            "daemon": { "auth": { "password": format!("{fake}-PASSWORD") } },
            "agents": { "providers": { "custom": {
                "env": { "CUSTOM_API_KEY": format!("{fake}-ENV"), "PLAIN": format!("{fake}-PLAIN-ENV") },
                "options": { "apiKey": format!("{fake}-OPTION"), "supportsMcpServers": false },
                "command": "custom-cli"
            }}},
            "mcpServers": { "srv": {
                "env": { "TOKEN": format!("{fake}-MCP-ENV") },
                "headers": { "Authorization": format!("Bearer {fake}-HEADER") },
                "url": format!("https://user:{fake}-URLPASS@example.com/mcp?api_key={fake}-QUERY&mode=fast")
            }},
            "plugins": { "p": { "settings": { "theme": "dark", "nested": { "clientSecret": format!("{fake}-PLUGIN") } } } },
            "host": { "credential": format!("{fake}-HOST"), "hasCredential": true, "authKind": "credential" },
            "principal": { "credentialId": "cred-1", "tokenHash": format!("{fake}-HASH") },
            "usage": { "inputTokens": 10, "tokenCount": 3, "maxTokens": 100 },
            "label": "nightly",
            "unset": { "password": null }
        });
        redact_secret_values(&mut value);
        let text = value.to_string();
        assert!(!text.contains(fake), "secret leaked: {text}");
        // Shape and non-secrets survive.
        assert_eq!(
            value["agents"]["providers"]["custom"]["command"],
            "custom-cli"
        );
        assert_eq!(
            value["agents"]["providers"]["custom"]["options"]["supportsMcpServers"],
            false
        );
        assert_eq!(value["plugins"]["p"]["settings"]["theme"], "dark");
        assert_eq!(value["host"]["hasCredential"], true);
        assert_eq!(value["host"]["authKind"], "credential");
        assert_eq!(value["principal"]["credentialId"], "cred-1");
        assert_eq!(value["usage"]["inputTokens"], 10);
        assert_eq!(value["usage"]["tokenCount"], 3);
        assert_eq!(value["unset"]["password"], Value::Null);
        assert!(value["mcpServers"]["srv"]["url"]
            .as_str()
            .unwrap()
            .contains("mode=fast"));
    }
    #[test]
    fn redaction_gaps_secretkey_urls_basic_env_prefixes() {
        let fake = concat!("PLA", "NTED");
        let mut value = json!({
            "secretKey": format!("{fake}-SK"),
            "masterKey": format!("{fake}-MK"),
            "authKey": format!("{fake}-AK"),
            "key": "plain-key-field",
            "author": "someone",
            "tokenCount": 3,
            "urls": format!(
                "https://u:{fake}-1@a.example/x?key={fake}-2&mode=fast and https://u:{fake}-3@b.example/y#access_token={fake}-4"
            ),
            "env": [format!("CUSTOM_API_KEY={fake}-ENVARR"), "PLAIN=visible-shape"],
            "note": format!(
                "Authorization: Basic {fake}base64== API_KEY={fake}-ASSIGN token {}{fake}12345678",
                concat!("gh", "p_")
            ),
        });
        redact_secret_values(&mut value);
        let text = value.to_string();
        assert!(!text.contains(fake), "secret leaked: {text}");
        assert_eq!(value["key"], "plain-key-field");
        assert_eq!(value["author"], "someone");
        assert_eq!(value["tokenCount"], 3);
        assert!(value["urls"].as_str().unwrap().contains("mode=fast"));
        assert!(value["env"][1].as_str().unwrap().starts_with("PLAIN="));
    }

    #[test]
    fn json_and_colon_assignments_redacted_in_free_text() {
        let fake = concat!("PLA", "NTED");
        for input in [
            format!(r#"{{"apiKey": "{fake}-JSON"}}"#),
            format!("{{'password': '{fake}-SINGLE'}}"),
            format!("x-api-key: {fake}-HEADER"),
            format!("Authorization: {fake}-RAW"),
            format!("Cookie: session={fake}-COOKIE; theme=dark"),
            format!("sessionCookie: {fake}-SC"),
            format!("https://example.com/?mode=fast;token={fake}-SEMI"),
            format!("https://example.com/?%74oken={fake}-PCT&mode=fast"),
        ] {
            let out = redact_free_text(&input);
            assert!(!out.contains(fake), "{input} -> {out}");
        }
        // Harmless fields survive.
        let out = redact_free_text("tokenCount: 5 authKind: oauth author: someone");
        assert_eq!(out, "tokenCount: 5 authKind: oauth author: someone");
    }

    #[test]
    fn bearer_and_sk_keys_redacted_in_free_text() {
        let tok = "abcdef123456";
        let key = format!("sk-{}", "1234567890abcdef");
        let input = format!(
            "Authorization: Bearer {tok} failed; key {key} and {} {}, {} {}, task-1234567890 stays",
            "BEARER", "xyz987654", "bear", "er,"
        );
        let out = redact_secret_text(&input);
        assert!(!out.contains(tok), "{out}");
        assert!(!out.contains(&key), "{out}");
        assert!(!out.contains("xyz987654"), "{out}");
        assert!(out.contains("er,"), "{out}");
        assert!(out.contains("task-1234567890"), "{out}");
        let mut value = json!({"note": format!("use Bearer {tok} or {key}")});
        redact_secret_values(&mut value);
        assert!(!value.to_string().contains(tok), "{value}");
    }

    #[test]
    fn auth_dsn_connection_string_jwt_signature_keys_redacted() {
        // Split marker: obviously fake test values, assembled
        // so no secret-shaped literal sits in source.
        let fake = concat!("PLA", "NTED");
        let mut value = json!({
            "auth": format!("{fake}-AUTH"),
            "daemon": { "auth": { "password": format!("{fake}-PW"), "method": "password" } },
            "db": {
                "dsn": format!("{fake}-DSN"),
                "databaseDsn": format!("{fake}-DBDSN"),
                "connectionString": format!("{fake}-CONN"),
                "dbConnectionString": format!("{fake}-DBCONN")
            },
            "session": { "jwt": format!("{fake}-JWT"), "accessJwt": format!("{fake}-ACCESSJWT") },
            "hook": { "signature": format!("{fake}-SIG"), "webhookSignature": format!("{fake}-WHSIG") },
            "host": { "authKind": "credential" },
            "meta": { "author": "someone", "signatureCount": 2, "jwtExpiry": 3600 }
        });
        redact_secret_values(&mut value);
        let text = value.to_string();
        assert!(!text.contains(fake), "secret leaked: {text}");
        // auth exact only: kind tags and names survive, and the
        // daemon.auth section keeps its shape.
        assert_eq!(value["host"]["authKind"], "credential");
        assert_eq!(value["meta"]["author"], "someone");
        assert_eq!(value["meta"]["signatureCount"], 2);
        assert_eq!(value["meta"]["jwtExpiry"], 3600);
        assert_eq!(value["daemon"]["auth"]["method"], "password");
        assert_eq!(value["daemon"]["auth"]["password"], REDACTED);
        assert!(!is_secret_key("authKind"));
        assert!(!is_secret_key("author"));
        assert!(is_secret_key("auth"));
    }

    #[test]
    fn secret_flag_values_redacted_in_strings_and_arrays() {
        // Command string: `--flag=value` and `--flag value`.
        let fake = concat!("PLA", "NTED");
        let out = redact_secret_text(&format!(
            "cli --api-key={fake}1 --token {fake}2 --model fast \
             --token-count 5 --auth-kind oauth --author someone --verbose"
        ));
        assert!(!out.contains(fake), "{out}");
        assert!(out.contains("--api-key=[redacted]"), "{out}");
        assert!(out.contains("--token [redacted]"), "{out}");
        assert!(out.contains("--model fast"), "{out}");
        assert!(out.contains("--token-count 5"), "{out}");
        assert!(out.contains("--auth-kind oauth"), "{out}");
        assert!(out.contains("--author someone"), "{out}");
        // Quoted values, case-insensitive flag names, and a
        // valueless flag never eats the next flag.
        let out = redact_secret_text(&format!(
            "cli --API-KEY=\"{fake}3\" --Token '{fake}4' --token --verbose --dsn={fake}5"
        ));
        assert!(!out.contains(fake), "{out}");
        assert!(out.contains("--token --verbose"), "{out}");
        assert_eq!(redact_secret_text("cli --token"), "cli --token");

        // Argv array: bare flag + next element, `--flag=value`
        // element, nested arrays, non-secret flags preserved.
        let mut value = json!({
            "command": ["cli", format!("--api-key={fake}6"), "--token", format!("{fake}7"),
                        "--model", "fast", "--author", "someone"],
            "nested": [["--password", format!("{fake}8")], "--token-count", "5"]
        });
        redact_secret_values(&mut value);
        let text = value.to_string();
        assert!(!text.contains(fake), "secret leaked: {text}");
        assert_eq!(value["command"][1], "--api-key=[redacted]");
        assert_eq!(value["command"][3], REDACTED);
        assert_eq!(value["command"][5], "fast");
        assert_eq!(value["command"][7], "someone");
        assert_eq!(value["nested"][1], "--token-count");
        assert_eq!(value["nested"][2], "5");
    }

    #[test]
    fn named_key_kinds_and_one_time_codes_redacted() {
        // Assembled fake marker, as above: no secret-shaped
        // literal sits in source. These are the key names a
        // config file carries that used to leak through the
        // `daemon.config.get` read view (`daemon.read`).
        let fake = concat!("PLA", "NTED");
        let mut value = json!({
            "future": {
                "sshKey": format!("{fake}-SSH"),
                "deploy_key": format!("{fake}-DEPLOY"),
                "licenseKey": format!("{fake}-LICENSE"),
                "sharedKey": format!("{fake}-SHARED"),
                "hmacKey": format!("{fake}-HMAC"),
                "webhookKey": format!("{fake}-WEBHOOK"),
                "nested": { "backupSshKey": format!("{fake}-NESTED") },
                "otp": format!("{fake}-OTP"),
                "totp": format!("{fake}-TOTP"),
                "otpCode": format!("{fake}-OTPCODE"),
                "totpSeed": format!("{fake}-SEED"),
                "publicKey": "visible-public",
                "sortKey": "visible-sort",
                "totpEnabled": true,
                "key": "visible-bare"
            },
            "note": format!("cli --ssh-key {fake}-FLAG --deploy-key={fake}-FLAG2")
        });
        redact_secret_values(&mut value);
        let text = value.to_string();
        assert!(!text.contains(fake), "secret leaked: {text}");
        assert_eq!(value["future"]["publicKey"], "visible-public");
        assert_eq!(value["future"]["sortKey"], "visible-sort");
        assert_eq!(value["future"]["totpEnabled"], true);
        assert_eq!(value["future"]["key"], "visible-bare");
        assert!(!is_secret_key("publicKey"));
        assert!(!is_secret_key("totpEnabled"));
        assert!(is_secret_key("ssh-key"));
        assert!(is_secret_key("TOTP"));
    }

    #[test]
    fn pass_pin_seed_mnemonic_webhook_url_keys_redacted() {
        // Assembled fake marker, as above.
        let fake = concat!("PLA", "NTED");
        let mut value = json!({
            "db": { "dbPass": format!("{fake}-DBPASS"), "db_pass": format!("{fake}-DBPASS2") },
            "account": {
                "pin": format!("{fake}-PIN"),
                "userPin": format!("{fake}-USERPIN"),
                "pinCode": format!("{fake}-PINCODE"),
                "seedPhrase": format!("{fake}-SEED"),
                "walletMnemonic": format!("{fake}-MNEMONIC"),
                "mnemonic": format!("{fake}-MNEMONIC2")
            },
            "hook": {
                "webhookUrl": format!("https://example.com/hook/{fake}-PATH"),
                "webhookUri": format!("https://example.com/hook/{fake}-PATH2")
            },
            "note": format!(
                "dbPass={fake}-ENV PIN={fake}-ENVPIN seedPhrase: {fake}-TEXT"
            ),
            "urls": format!(
                "https://discord.com/api/webhooks/123456/{fake}-DISCORD                  https://hooks.slack.com/services/T000/B000/{fake}-SLACK                  https://example.com/webhook/{fake}0123456789abcdef                  https://example.com/webhooks/github?mode=fast"
            ),
            "meta": {
                "compass": "north",
                "bypass": "visible-bypass",
                "envPassThrough": ["HOME"],
                "spin": "visible-spin",
                "pinnedAt": 123,
                "pinned": true,
                "webhookUrlConfigured": true,
                "seedCount": 12
            }
        });
        redact_secret_values(&mut value);
        let text = value.to_string();
        assert!(!text.contains(fake), "secret leaked: {text}");
        assert_eq!(value["meta"]["compass"], "north");
        assert_eq!(value["meta"]["bypass"], "visible-bypass");
        assert_eq!(value["meta"]["envPassThrough"][0], "HOME");
        assert_eq!(value["meta"]["spin"], "visible-spin");
        assert_eq!(value["meta"]["pinnedAt"], 123);
        assert_eq!(value["meta"]["seedCount"], 12);
        assert!(value["urls"].as_str().unwrap().contains("mode=fast"));
        assert!(
            value["urls"].as_str().unwrap().contains("/webhooks/github"),
            "{}",
            value["urls"]
        );
        assert!(is_secret_key("dbPass"));
        assert!(is_secret_key("pin"));
        assert!(!is_secret_key("compass"));
        assert!(!is_secret_key("envPassThrough"));
        assert!(!is_secret_key("pinnedAt"));
        assert!(!is_secret_key("spin"));
    }

    #[test]
    fn double_space_cookie_pairs_newline_and_bare_pass_seed_redacted() {
        // Assembled fake marker, as above: no secret-shaped
        // literal sits in source.
        let fake = concat!("PLA", "NTED");
        for input in [
            // Double-space / mixed-whitespace auth schemes,
            // standalone and after `Authorization:`.
            format!("Bearer  {fake}-BEARER failed"),
            format!("bearer \t {fake}-BEARER2 failed"),
            format!("Basic  {fake}BASIC123== failed"),
            format!("basic\t\t{fake}BASIC456== failed"),
            format!("Authorization: Bearer  {fake}-AUTHBEARER failed"),
            format!("Authorization: Basic  {fake}AUTHBASIC123== failed"),
            format!("Authorization:\n  Bearer  {fake}-FOLDED failed"),
            // Every cookie pair, not just the first.
            format!("Cookie: session={fake}-A; csrf={fake}-B; theme={fake}-C"),
            format!(
                "Set-Cookie: session={fake}-D; Path=/; HttpOnly; csrf={fake}-E\nX-Next: visible"
            ),
            format!("cookie: {fake}-BARE; other={fake}-F"),
            // Value on the line after the separator.
            format!("{{\"apiKey\":\n  \"{fake}-JSONNL\"}}"),
            format!("password:\n  {fake}-YAMLNL"),
            format!("apiKey=\n{fake}-EQNL"),
            format!("Cookie:\n  session={fake}-G; csrf={fake}-H"),
            format!("cli --token\n{fake}-FLAGNL --verbose"),
            format!("cli --token=\n{fake}-FLAGEQNL --verbose"),
            format!("MY_SECRET_VALUE=\n{fake}-ENVNL"),
            // Bare `pass`/`seed` keys and flags.
            format!("pass: {fake}-PASS seed={fake}-SEED"),
            format!("cli --pass {fake}-PASSFLAG --seed={fake}-SEEDFLAG"),
            format!("PASS={fake}-PASSENV SEED={fake}-SEEDENV"),
        ] {
            let out = redact_free_text(&input);
            assert!(!out.contains(fake), "{input} -> {out}");
        }
        // Standalone scheme shape survives; an
        // `Authorization:` value redacts whole, as before.
        // The header after a cookie line is untouched.
        let out = redact_free_text(&format!("Bearer  {fake}-A Basic  {fake}BASIC123=="));
        assert!(out.contains("Bearer  [redacted]"), "{out}");
        assert!(out.contains("Basic  [redacted]"), "{out}");
        let out = redact_free_text(&format!("Authorization: Bearer  {fake}-A failed"));
        assert_eq!(out, "Authorization: [redacted] failed");
        let out = redact_free_text(&format!(
            "Set-Cookie: session={fake}-A; Path=/; HttpOnly; csrf={fake}-B\nX-Next: visible"
        ));
        assert!(out.contains("session=[redacted]"), "{out}");
        assert!(out.contains("csrf=[redacted]"), "{out}");
        assert!(out.contains("HttpOnly"), "{out}");
        assert!(out.contains("X-Next: visible"), "{out}");
        // An empty value does not eat the next field.
        assert_eq!(
            redact_free_text("password:\nusername: bob"),
            "password:\nusername: bob"
        );
        assert_eq!(
            redact_free_text("apiKey=\nNEXT=visible"),
            "apiKey=\nNEXT=visible"
        );
        assert_eq!(
            redact_free_text("cli --token\n--verbose"),
            "cli --token\n--verbose"
        );
        // Bare pass/seed in JSON; lookalikes survive.
        let mut value = json!({
            "pass": format!("{fake}-JSONPASS"),
            "seed": format!("{fake}-JSONSEED"),
            "walletSeed": format!("{fake}-WALLETSEED"),
            "passage": "visible-passage",
            "seedling": "visible-seedling",
            "seedCount": 12
        });
        redact_secret_values(&mut value);
        let text = value.to_string();
        assert!(!text.contains(fake), "secret leaked: {text}");
        assert_eq!(value["passage"], "visible-passage");
        assert_eq!(value["seedling"], "visible-seedling");
        assert_eq!(value["seedCount"], 12);
        assert!(is_secret_key("pass"));
        assert!(is_secret_key("seed"));
        assert!(is_secret_key("walletSeed"));
        assert!(!is_secret_key("passage"));
        assert!(!is_secret_key("seedCount"));
    }
}
