//! Port of `packages/relay/src/base64.ts` (base64-js bug-compatible).
//!
//! Decoding mirrors the vendored `base64-js` algorithm exactly: the input
//! length must be a multiple of 4, everything from the first `=` on is
//! placeholder territory, and unknown characters coerce through the
//! reverse lookup to 0. A negative computed byte length (e.g. `"====",
//! `"===A"`) throws the RangeError `Invalid typed array length: -1`.

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// base64-js `fromByteArray`.
pub fn from_byte_array(bytes: &[u8]) -> String {
    let mut out = String::with_capacity((bytes.len() + 2) / 3 * 4);
    let mut chunks = bytes.chunks_exact(3);
    for chunk in &mut chunks {
        let tmp = ((chunk[0] as u32) << 16) | ((chunk[1] as u32) << 8) | chunk[2] as u32;
        out.push(ALPHABET[(tmp >> 18 & 0x3F) as usize] as char);
        out.push(ALPHABET[(tmp >> 12 & 0x3F) as usize] as char);
        out.push(ALPHABET[(tmp >> 6 & 0x3F) as usize] as char);
        out.push(ALPHABET[(tmp & 0x3F) as usize] as char);
    }
    let rem = chunks.remainder();
    if rem.len() == 1 {
        let tmp = rem[0] as u32;
        out.push(ALPHABET[(tmp >> 2) as usize] as char);
        out.push(ALPHABET[((tmp << 4) & 0x3F) as usize] as char);
        out.push('=');
        out.push('=');
    } else if rem.len() == 2 {
        let tmp = ((rem[0] as u32) << 8) | rem[1] as u32;
        out.push(ALPHABET[(tmp >> 10) as usize] as char);
        out.push(ALPHABET[(tmp >> 4 & 0x3F) as usize] as char);
        out.push(ALPHABET[(tmp << 2 & 0x3F) as usize] as char);
        out.push('=');
    }
    out
}

const URL_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// Base64url without padding (RFC 4648 section 5), as used for daemon
/// credentials and server ids. Exact inverse of the URL-safe alphabet
/// `to_byte_array` already accepts.
pub fn base64url_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity((data.len() * 4).div_ceil(3));
    for chunk in data.chunks(3) {
        let b = [
            chunk[0] as u32,
            *chunk.get(1).unwrap_or(&0) as u32,
            *chunk.get(2).unwrap_or(&0) as u32,
        ];
        let n = (b[0] << 16) | (b[1] << 8) | b[2];
        out.push(URL_ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(URL_ALPHABET[(n >> 12) as usize & 63] as char);
        if chunk.len() > 1 {
            out.push(URL_ALPHABET[(n >> 6) as usize & 63] as char);
        }
        if chunk.len() > 2 {
            out.push(URL_ALPHABET[n as usize & 63] as char);
        }
    }
    out
}

fn rev_lookup(unit: u16) -> i64 {
    match unit {
        65..=90 => (unit - 65) as i64,       // A-Z
        97..=122 => (unit - 97 + 26) as i64, // a-z
        48..=57 => (unit - 48 + 52) as i64,  // 0-9
        43 => 62,                            // +
        47 => 63,                            // /
        45 => 62,                            // - (URL-safe, per base64-js)
        95 => 63,                            // _ (URL-safe, per base64-js)
        _ => 0,                              // revLookup miss -> undefined -> 0 in bitwise ops
    }
}

fn lookup_at(units: &[u16], index: usize) -> i64 {
    units.get(index).map(|&u| rev_lookup(u)).unwrap_or(0)
}

/// base64-js `toByteArray`; `Err` carries the JS error message.
pub fn to_byte_array(b64: &str) -> Result<Vec<u8>, String> {
    let units: Vec<u16> = b64.encode_utf16().collect();
    let len = units.len();
    if len % 4 > 0 {
        return Err("Invalid string. Length must be a multiple of 4".to_string());
    }
    let valid_len = units.iter().position(|&u| u == b'=' as u16).unwrap_or(len);
    let placeholders = if valid_len == len {
        0
    } else {
        4 - (valid_len % 4)
    };
    let byte_length = ((valid_len + placeholders) * 3 / 4) as i64 - placeholders as i64;
    if byte_length < 0 {
        return Err(format!("Invalid typed array length: {byte_length}"));
    }
    let mut arr = vec![0u8; byte_length as usize];
    let mut cur = 0usize;
    let end = if placeholders > 0 {
        valid_len.saturating_sub(4)
    } else {
        valid_len
    };
    let mut i = 0usize;
    // A valid_len not divisible by 4 without placeholders cannot happen:
    // placeholders absorbs the tail whenever an `=` was found.
    while i < end {
        let tmp = (lookup_at(&units, i) << 18)
            | (lookup_at(&units, i + 1) << 12)
            | (lookup_at(&units, i + 2) << 6)
            | lookup_at(&units, i + 3);
        arr[cur] = (tmp >> 16) as u8;
        arr[cur + 1] = (tmp >> 8) as u8;
        arr[cur + 2] = tmp as u8;
        cur += 3;
        i += 4;
    }
    if placeholders == 2 {
        let tmp = (lookup_at(&units, i) << 2) | (lookup_at(&units, i + 1) >> 4);
        arr[cur] = tmp as u8;
    } else if placeholders == 1 {
        let tmp = (lookup_at(&units, i) << 10)
            | (lookup_at(&units, i + 1) << 4)
            | (lookup_at(&units, i + 2) >> 2);
        arr[cur] = (tmp >> 8) as u8;
        arr[cur + 1] = tmp as u8;
    }
    Ok(arr)
}

/// `arrayBufferToBase64`.
pub fn array_buffer_to_base64(bytes: &[u8]) -> String {
    from_byte_array(bytes)
}

/// `base64ToArrayBuffer`: trim, URL-safe → standard, pad to a multiple of 4
/// (by JS string length), then base64-js decode.
pub fn base64_to_array_buffer(base64: &str) -> Result<Vec<u8>, String> {
    let standard: String = agents_js::js_text::js_trim(base64)
        .chars()
        .map(|c| match c {
            '-' => '+',
            '_' => '/',
            other => other,
        })
        .collect();
    let pad = (4 - (agents_js::js_text::js_len(&standard) % 4)) % 4;
    let mut normalized = standard;
    for _ in 0..pad {
        normalized.push('=');
    }
    to_byte_array(&normalized)
}

/// Strict unpadded base64url decode: rejects padding, whitespace and
/// any character outside the alphabet, and a dangling single-char
/// remainder. `accept_standard` also admits `+`/`/` (connection-offer
/// wire compat); pagination cursors pass `false`. Unlike
/// `to_byte_array` (base64-js bug-compatible), nothing coerces.
pub fn base64url_decode_strict(input: &str, accept_standard: bool) -> Option<Vec<u8>> {
    fn val(c: u8, accept_standard: bool) -> Option<u32> {
        match c {
            b'A'..=b'Z' => Some((c - b'A') as u32),
            b'a'..=b'z' => Some((c - b'a' + 26) as u32),
            b'0'..=b'9' => Some((c - b'0' + 52) as u32),
            b'-' => Some(62),
            b'_' => Some(63),
            b'+' if accept_standard => Some(62),
            b'/' if accept_standard => Some(63),
            _ => None,
        }
    }
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() * 3 / 4);
    let mut chunks = bytes.chunks_exact(4);
    for chunk in &mut chunks {
        let n = (val(chunk[0], accept_standard)? << 18)
            | (val(chunk[1], accept_standard)? << 12)
            | (val(chunk[2], accept_standard)? << 6)
            | val(chunk[3], accept_standard)?;
        out.push((n >> 16) as u8);
        out.push((n >> 8) as u8);
        out.push(n as u8);
    }
    let rem = chunks.remainder();
    match rem.len() {
        0 => {}
        1 => return None,
        2 => {
            let a = val(rem[0], accept_standard)?;
            let b = val(rem[1], accept_standard)?;
            out.push(((a << 2) | (b >> 4)) as u8);
        }
        _ => {
            let a = val(rem[0], accept_standard)?;
            let b = val(rem[1], accept_standard)?;
            let c = val(rem[2], accept_standard)?;
            out.push(((a << 2) | (b >> 4)) as u8);
            out.push((((b & 15) << 4) | (c >> 2)) as u8);
        }
    }
    Some(out)
}

#[cfg(test)]
mod strict_tests {
    use super::*;

    #[test]
    fn strict_round_trip_and_rejections() {
        for data in [&b""[..], b"f", b"fo", b"foo", b"foob", b"\xfb\xff\xfe"] {
            assert_eq!(
                base64url_decode_strict(&base64url_encode(data), false).as_deref(),
                Some(data)
            );
        }
        assert_eq!(base64url_decode_strict("Zg==", false), None);
        assert_eq!(base64url_decode_strict("Z", false), None);
        assert_eq!(base64url_decode_strict("Z g", false), None);
        assert_eq!(base64url_decode_strict("+/8", false), None);
        assert_eq!(
            base64url_decode_strict("+/8", true),
            base64url_decode_strict("-_8", false)
        );
    }
}
