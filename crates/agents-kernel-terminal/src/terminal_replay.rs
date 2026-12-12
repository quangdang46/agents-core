//! Pure replay chunking helpers (`packages/server/src/terminal/terminal-replay.ts`).
//! The generator/async delivery stays TS (depends on session/FramedSocket).

pub const TERMINAL_REPLAY_CHUNK_BYTES: usize = 64 * 1024;

pub fn replay_chunk_offsets(data_len: usize) -> Vec<usize> {
    let mut out = Vec::new();
    let mut offset = 0usize;
    while offset < data_len {
        out.push(offset);
        offset += TERMINAL_REPLAY_CHUNK_BYTES;
    }
    out
}

pub fn replay_chunk_len(data_len: usize, offset: usize) -> usize {
    if offset >= data_len {
        return 0;
    }
    std::cmp::min(TERMINAL_REPLAY_CHUNK_BYTES, data_len - offset)
}

pub fn controller_buffer_stalled(writable_length: usize) -> bool {
    writable_length > 4 * 1024 * 1024
}
