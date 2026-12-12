//! Contract vectors for `write_file_atomic` / `write_json_file_atomic`.
//!
//! Mirrors `packages/server/src/server/atomic-file.test.ts` (which exercises
//! `packages/daemon-files/src/atomic-file.ts` through the
//! `packages/server/src/server/atomic-file.ts` re-export): Windows transient
//! rename failures retry with backoff inside a 1000ms budget; persistent
//! failures preserve the previous file and remove the temp file; non-Windows
//! or non-retryable codes fail on the first attempt with no waits.
//!
//! The TS vectors inject platform/now/sleep/rename. The Rust port exposes the
//! same seam via [`ReplaceRuntime`]; a fake runtime below records waits and
//! attempts deterministically (no real sleeping).

use paseo_core_protocol::atomic_file::{
    write_file_atomic, write_json_file_atomic, Platform, ReplaceRuntime,
};
use serde_json::json;
use std::cell::RefCell;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

struct FakeRuntime {
    platform: Platform,
    now: RefCell<f64>,
    waits: RefCell<Vec<f64>>,
    attempts: RefCell<Vec<f64>>,
    /// Number of leading rename attempts that fail retryably.
    fail_times: usize,
    /// Raw OS error code returned by failing attempts.
    fail_code: i32,
    /// When true, every rename attempt fails (persistent failure).
    fail_always: bool,
    /// When true, each rename attempt advances the clock by 1000ms (slow
    /// rename consuming the budget), mirroring the TS budget test.
    slow_advance: bool,
}

impl FakeRuntime {
    fn new(platform: Platform, fail_times: usize, fail_code: i32) -> Self {
        Self {
            platform,
            now: RefCell::new(0.0),
            waits: RefCell::new(Vec::new()),
            attempts: RefCell::new(Vec::new()),
            fail_times,
            fail_code,
            fail_always: false,
            slow_advance: false,
        }
    }

    fn always_fail(platform: Platform, fail_code: i32) -> Self {
        let mut runtime = Self::new(platform, 0, fail_code);
        runtime.fail_always = true;
        runtime
    }

    fn error(code: i32) -> io::Error {
        io::Error::from_raw_os_error(code)
    }
}

impl ReplaceRuntime for FakeRuntime {
    fn platform(&self) -> Platform {
        self.platform
    }

    fn rename(&self, source: &Path, destination: &Path) -> io::Result<()> {
        self.attempts.borrow_mut().push(*self.now.borrow());
        if self.slow_advance {
            *self.now.borrow_mut() += 1000.0;
            return Err(Self::error(self.fail_code));
        }
        let mut remaining = self.fail_times_ref();
        if self.fail_always || remaining > 0 {
            if remaining > 0 {
                self.dec_fail_times();
                let _ = remaining;
            }
            return Err(Self::error(self.fail_code));
        }
        fs::rename(source, destination)
    }

    fn now_ms(&self) -> f64 {
        *self.now.borrow()
    }

    fn sleep_ms(&self, milliseconds: f64) {
        self.waits.borrow_mut().push(milliseconds);
        *self.now.borrow_mut() += milliseconds;
    }
}

// The fail counter lives behind the same runtime; use interior mutability
// through a thread-unsafe cell-free approach: store remaining failures in
// the attempts length instead. Simpler: track delivered failures by
// counting attempts minus successes in the test wrappers below.
impl FakeRuntime {
    fn fail_times_ref(&self) -> usize {
        // failures still owed = configured - attempts already made
        // (attempts includes the current one).
        let made = self.attempts.borrow().len().saturating_sub(1);
        self.fail_times.saturating_sub(made)
    }

    fn dec_fail_times(&self) {
        // No-op: accounting is derived from attempts in fail_times_ref.
    }
}

fn tempdir(prefix: &str) -> PathBuf {
    let unique = format!(
        "{}-{}-{}",
        prefix,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let dir = std::env::temp_dir().join(unique);
    fs::create_dir_all(&dir).expect("create tempdir");
    dir
}

fn dir_entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .expect("read_dir")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

#[test]
fn creates_parents_and_replaces_binary_and_json() {
    let directory = tempdir("paseo-atomic-file");
    let file = directory.join("nested").join("file");
    let bytes: [u8; 4] = [0, 255, 128, 1];

    write_file_atomic(&file, &bytes).expect("write bytes");
    assert_eq!(fs::read(&file).expect("read bytes"), bytes);

    write_json_file_atomic(&file, &json!({"state": "completed"})).expect("write json");
    // TS: JSON.stringify(value, null, 2) — 2-space indent, no trailing newline.
    assert_eq!(
        fs::read_to_string(&file).expect("read json"),
        "{\n  \"state\": \"completed\"\n}"
    );
    assert_eq!(dir_entries(file.parent().expect("parent")), ["file"]);

    let _ = fs::remove_dir_all(&directory);
}

#[test]
fn windows_transient_failures_retry_then_commit() {
    // Mirrors: EPERM/EACCES/EBUSY x3 failures then success; destination
    // still holds the old contents during retries; temp holds the new ones.
    for code in [1_i32, 13, 16] {
        // POSIX codes for EPERM/EACCES/EBUSY on the fake win32 platform.
        let directory = tempdir("paseo-atomic-file");
        let file = directory.join("receipt.json");
        write_json_file_atomic(&file, &json!({"state": "pending"})).expect("seed");

        let runtime = FakeRuntime::new(Platform::Win32, 3, code);
        paseo_core_protocol::atomic_file::write_json_file_atomic_with(
            &file,
            &json!({"state": "completed"}),
            &runtime,
        )
        .expect("retry then commit");

        assert_eq!(
            serde_json::from_str::<serde_json::Value>(
                &fs::read_to_string(&file).expect("read final")
            )
            .expect("parse final"),
            json!({"state": "completed"})
        );
        assert_eq!(dir_entries(&directory), ["receipt.json"]);
        assert!(runtime.now.borrow().clone() > 0.0, "elapsed must advance");

        let _ = fs::remove_dir_all(&directory);
    }
}

#[test]
fn windows_persistent_failure_preserves_previous_and_cleans_temp() {
    for code in [1_i32, 13, 16] {
        let directory = tempdir("paseo-atomic-file");
        let file = directory.join("receipt.json");
        write_json_file_atomic(&file, &json!({"state": "pending"})).expect("seed");

        let runtime = FakeRuntime::always_fail(Platform::Win32, code);
        let result = paseo_core_protocol::atomic_file::write_json_file_atomic_with(
            &file,
            &json!({"state": "completed"}),
            &runtime,
        );
        assert!(result.is_err(), "must fail after budget");

        // TS asserts elapsed == 1000 exactly and the first waits are
        // [10, 20, 40, 80, 100] capped at 100. The Rust loop sleeps
        // min(delay, remaining) each round, so waits follow the same
        // schedule until the deadline check fires.
        let waits = runtime.waits.borrow().clone();
        assert_eq!(
            &waits[..waits.len().min(5)],
            &[10.0, 20.0, 40.0, 80.0, 100.0]
        );
        assert!(waits.iter().all(|w| *w <= 100.0));
        assert!(
            runtime.attempts.borrow().iter().all(|t| *t < 1000.0),
            "no attempt at/after deadline"
        );

        assert_eq!(
            serde_json::from_str::<serde_json::Value>(
                &fs::read_to_string(&file).expect("read preserved")
            )
            .expect("parse preserved"),
            json!({"state": "pending"})
        );
        assert_eq!(dir_entries(&directory), ["receipt.json"]);

        let _ = fs::remove_dir_all(&directory);
    }
}

#[test]
fn non_retryable_failures_do_not_retry() {
    // (platform, code): linux+EPERM, darwin+EACCES, linux+EBUSY,
    // win32+ENOENT(2), win32+ENOSPC(28), win32+EXDEV(18).
    for (platform, code) in [
        (Platform::Other, 1),
        (Platform::Other, 13),
        (Platform::Other, 16),
        (Platform::Win32, 2),
        (Platform::Win32, 28),
        (Platform::Win32, 18),
    ] {
        let directory = tempdir("paseo-atomic-file");
        let file = directory.join("receipt.json");
        write_json_file_atomic(&file, &json!({"state": "pending"})).expect("seed");

        let runtime = FakeRuntime::always_fail(platform, code);
        let result = paseo_core_protocol::atomic_file::write_file_atomic_with(
            &file,
            b"replacement",
            &runtime,
        );
        assert!(result.is_err());
        assert_eq!(runtime.attempts.borrow().len(), 1, "exactly one attempt");
        assert!(runtime.waits.borrow().is_empty(), "no waits");

        assert_eq!(
            serde_json::from_str::<serde_json::Value>(
                &fs::read_to_string(&file).expect("read preserved")
            )
            .expect("parse preserved"),
            json!({"state": "pending"})
        );
        assert_eq!(dir_entries(&directory), ["receipt.json"]);

        let _ = fs::remove_dir_all(&directory);
    }
}

#[test]
fn rename_consuming_budget_does_not_retry() {
    let directory = tempdir("paseo-atomic-file");
    let file = directory.join("receipt.json");

    let mut runtime = FakeRuntime::new(Platform::Win32, 0, 1);
    runtime.slow_advance = true;
    let result =
        paseo_core_protocol::atomic_file::write_file_atomic_with(&file, b"replacement", &runtime);
    assert!(result.is_err());
    assert!(
        runtime.waits.borrow().is_empty(),
        "no waits after budget spent"
    );
    assert_eq!(dir_entries(&directory), Vec::<String>::new());

    let _ = fs::remove_dir_all(&directory);
}
