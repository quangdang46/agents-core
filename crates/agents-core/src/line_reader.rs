//! Bounded newline reader for stdio transports (plugin/provider
//! JSON-RPC, MCP stdin). `BufRead::lines` allocates without limit,
//! so one line with no `\n` from a child/client grows memory until
//! OOM. This reader caps stored bytes per line using
//! `fill_buf`/`consume`, so the cap is enforced before allocation.
//!
//! Semantics match `tokio::io::Lines`: `\n` and `\r\n` stripped, a
//! final partial line at EOF is delivered, invalid UTF-8 is an
//! error. On `TooLong` the remainder of the line is *not* consumed;
//! callers that keep the stream must call
//! [`discard_until_newline`] to resync, callers that kill the child
//! just stop.

use tokio::io::{AsyncBufRead, AsyncBufReadExt};

/// Cap for one JSON-RPC / stdio line: the settled 100 MiB message
/// limit (docs/connected-hosts.md). A larger line could never be
/// forwarded over the WebSocket anyway.
pub const MAX_STDIO_LINE_BYTES: usize = 100 * 1024 * 1024;

/// Cap for one auxiliary log line (plugin stderr).
pub const MAX_LOG_LINE_BYTES: usize = 64 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum BoundedLine {
    Line(String),
    /// Line exceeded the cap; stored prefix is dropped. The rest
    /// of the line is still in the reader.
    TooLong,
    Eof,
}

/// Not cancel-safe: bytes consumed toward a partial line live
/// in this future, so dropping it mid-line (a `timeout(..)`
/// wrapper, a losing `select!` branch that recreates the read)
/// loses that prefix and the next read starts mid-line.
/// Callers polling against a tick/deadline must pin one future
/// per line and re-poll that same future (see the OpenCode
/// listening-announcement scan).
pub async fn read_line_bounded<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    cap: usize,
) -> std::io::Result<BoundedLine> {
    let mut stored: Vec<u8> = Vec::new();
    loop {
        let buf = reader.fill_buf().await?;
        if buf.is_empty() {
            // EOF: deliver a final partial line if any.
            if stored.is_empty() {
                return Ok(BoundedLine::Eof);
            }
            return finish(stored);
        }
        match buf.iter().position(|b| *b == b'\n') {
            Some(pos) => {
                if stored.len() + pos > cap {
                    // Leave the newline for discard_until_newline.
                    reader.consume(pos);
                    return Ok(BoundedLine::TooLong);
                }
                stored.extend_from_slice(&buf[..pos]);
                reader.consume(pos + 1);
                return finish(stored);
            }
            None => {
                let take = buf.len();
                if stored.len() + take > cap {
                    // Consume what we inspected so the caller can
                    // resync by discarding to the next newline
                    // without re-scanning; memory stays bounded.
                    reader.consume(take);
                    return Ok(BoundedLine::TooLong);
                }
                stored.extend_from_slice(buf);
                reader.consume(take);
            }
        }
    }
}

fn finish(mut stored: Vec<u8>) -> std::io::Result<BoundedLine> {
    if stored.last() == Some(&b'\r') {
        stored.pop();
    }
    String::from_utf8(stored)
        .map(BoundedLine::Line)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

/// Discard bytes until after the next `\n` (or EOF), bounded
/// memory. Used to resync after `TooLong` when the stream stays
/// open (MCP stdin, plugin stderr log).
pub async fn discard_until_newline<R: AsyncBufRead + Unpin>(reader: &mut R) -> std::io::Result<()> {
    loop {
        let buf = reader.fill_buf().await?;
        if buf.is_empty() {
            return Ok(());
        }
        match buf.iter().position(|b| *b == b'\n') {
            Some(pos) => {
                reader.consume(pos + 1);
                return Ok(());
            }
            None => {
                let take = buf.len();
                reader.consume(take);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::BufReader;

    async fn read_all(input: &[u8], cap: usize) -> Vec<BoundedLine> {
        let mut reader = BufReader::new(input);
        let mut out = Vec::new();
        loop {
            match read_line_bounded(&mut reader, cap).await.unwrap() {
                BoundedLine::Eof => break,
                BoundedLine::TooLong => {
                    out.push(BoundedLine::TooLong);
                    discard_until_newline(&mut reader).await.unwrap();
                }
                line => out.push(line),
            }
        }
        out
    }

    #[tokio::test]
    async fn lines_crlf_and_eof_partial() {
        let lines = read_all(b"one\r\ntwo\nthree", 1024).await;
        assert_eq!(
            lines,
            vec![
                BoundedLine::Line("one".into()),
                BoundedLine::Line("two".into()),
                BoundedLine::Line("three".into()),
            ]
        );
    }

    #[tokio::test]
    async fn exact_cap_ok_over_cap_too_long_and_resync() {
        let lines = read_all(b"12345678\n123456789\nok\n", 8).await;
        assert_eq!(
            lines,
            vec![
                BoundedLine::Line("12345678".into()),
                BoundedLine::TooLong,
                BoundedLine::Line("ok".into()),
            ]
        );
    }

    #[tokio::test]
    async fn too_long_without_newline_at_eof() {
        let lines = read_all(b"123456789", 8).await;
        assert_eq!(lines, vec![BoundedLine::TooLong]);
    }

    #[tokio::test]
    async fn invalid_utf8_is_error() {
        let mut reader = BufReader::new(&b"\xff\xfe\n"[..]);
        assert!(read_line_bounded(&mut reader, 1024).await.is_err());
    }
}
