//! Port of `packages/server/src/utils/git-quoted-path.ts`.
//!
//! Octal escapes become single bytes (mod 256, as `Buffer.from([byte])`
//! truncates); literal chunks are UTF-8 encoded; the concatenation decodes
//! as lossy UTF-8 (`Buffer.toString("utf8")` semantics: each maximal
//! invalid subsequence becomes one U+FFFD).

/// `unquoteGitPath`.
pub fn unquote_git_path(value: &str) -> String {
    if !value.starts_with('"') || !value.ends_with('"') || value.encode_utf16().count() < 2 {
        return value.to_string();
    }
    // JS slice(1, -1) is in UTF-16 units; astral chars at the edges would
    // split — git only quotes such paths as octal bytes, so the interior
    // is plain ASCII/BMP. Slicing by bytes keeps the same result there.
    let encoded = &value[1..value.len() - 1];
    let mut bytes: Vec<u8> = Vec::new();
    let mut rest = encoded;
    loop {
        match find_escape(rest) {
            None => {
                bytes.extend_from_slice(rest.as_bytes());
                break;
            }
            Some((index, escape_len, byte)) => {
                bytes.extend_from_slice(&rest.as_bytes()[..index]);
                bytes.push(byte);
                rest = &rest[index + escape_len..];
            }
        }
    }
    lossy_utf8(&bytes)
}

/// Next `/\\([0-7]{1,3}|[abfnrtv"\\])/` match: (byte index, match byte
/// length, decoded byte).
fn find_escape(s: &str) -> Option<(usize, usize, u8)> {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            let next = bytes[i + 1];
            if (b'0'..=b'7').contains(&next) {
                let mut j = i + 1;
                let mut value: u32 = 0;
                while j < bytes.len() && j - i - 1 < 3 && (b'0'..=b'7').contains(&bytes[j]) {
                    value = value * 8 + (bytes[j] - b'0') as u32;
                    j += 1;
                }
                return Some((i, j - i, value as u8)); // Buffer.from([byte]) wraps mod 256
            }
            let byte = match next {
                b'a' => Some(7),
                b'b' => Some(8),
                b't' => Some(9),
                b'n' => Some(10),
                b'v' => Some(11),
                b'f' => Some(12),
                b'r' => Some(13),
                b'"' => Some(34),
                b'\\' => Some(92),
                _ => None,
            };
            if let Some(byte) = byte {
                return Some((i, 2, byte));
            }
            i += 1;
        } else {
            i += 1;
        }
    }
    None
}

/// Node `Buffer.toString("utf8")`: WHATWG-style lossy decode — a maximal
/// invalid subsequence (truncated lead + following continuation bytes, or
/// an overlong/surrogate/out-of-range sequence) collapses to one U+FFFD.
fn lossy_utf8(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b < 0x80 {
            out.push(b as char);
            i += 1;
            continue;
        }
        let (width, mut code): (usize, u32) = if (0xC2..=0xDF).contains(&b) {
            (2, (b & 0x1F) as u32)
        } else if (0xE0..=0xEF).contains(&b) {
            (3, (b & 0x0F) as u32)
        } else if (0xF0..=0xF4).contains(&b) {
            (4, (b & 0x07) as u32)
        } else {
            out.push('\u{FFFD}');
            i += 1;
            continue;
        };
        let mut consumed = 1usize;
        let mut valid = true;
        for k in 1..width {
            match bytes.get(i + k) {
                Some(&cont) if (0x80..=0xBF).contains(&cont) => {
                    consumed += 1;
                    code = (code << 6) | (cont & 0x3F) as u32;
                }
                _ => {
                    valid = false;
                    break;
                }
            }
        }
        let min = match width {
            2 => 0x80,
            3 => 0x800,
            _ => 0x1_0000,
        };
        if valid && code >= min && !(0xD800..=0xDFFF).contains(&code) && code <= 0x10_FFFF {
            out.push(char::from_u32(code).unwrap_or('\u{FFFD}'));
            i += width;
        } else {
            out.push('\u{FFFD}');
            i += consumed;
        }
    }
    out
}
