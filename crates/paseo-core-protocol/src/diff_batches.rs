//! Port of the batching loop in
//! `packages/server/src/server/diff/batches.ts` (`packBodies`).
//!
//! The TS generator measures each file by encoding a single-file Bodies
//! frame; the port takes those byte sizes explicitly (`sizes[i]` is the
//! encoded length for `files[i]`), keeping the flush rules pure:
//! flush before exceeding 256 KiB, and flush as soon as a batch reaches
//! 256 KiB. Returns batches of indices into `file_count`.

pub const DIFF_BATCH_LIMIT_BYTES: i64 = 256 * 1024;

pub fn pack_body_batches(file_count: usize, sizes: &[i64]) -> Vec<Vec<i64>> {
    let mut batches = Vec::new();
    let mut batch: Vec<i64> = Vec::new();
    let mut size: i64 = 0;
    for i in 0..file_count {
        let bytes = sizes.get(i).copied().unwrap_or(0);
        if !batch.is_empty() && size + bytes > DIFF_BATCH_LIMIT_BYTES {
            batches.push(std::mem::take(&mut batch));
            size = 0;
        }
        batch.push(i as i64);
        size += bytes;
        if size >= DIFF_BATCH_LIMIT_BYTES {
            batches.push(std::mem::take(&mut batch));
            size = 0;
        }
    }
    if !batch.is_empty() {
        batches.push(batch);
    }
    batches
}
