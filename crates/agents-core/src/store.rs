//! SQLite timeline + queue wiring (feature `sqlite`).
//!
//! The default durable backend is SQLite (`$HOME/agents-core.db`; a
//! legacy `$HOME/paseo.db` migrates on first writable open — see
//! `docs/data-model.md`), provided by the
//! `agents-store` crate, which adapts the contract-tested kernel backends
//! in `crates/agents-protocol`. Homes that already have JSONL
//! timelines (`$HOME/timeline/*.jsonl`) get them imported once, when
//! `agents-core.db` is first created.
//!
//! What this module does — and does not do:
//!
//! * It opens the database, runs the one-time JSONL migration, and converts
//!   between `agents-core` types (`TimelineItem`, `QueuedMessage`) and the
//!   store's JSON-row types. The `SqliteTimeline` adapter below is the
//!   orchestrator's write path: raw stream entries go through it, and the
//!   kernel folds assistant continuations and tool-call updates on append
//!   — exactly once. Never pass an already-folded projection row to
//!   `SqliteTimeline::append_item`: the kernel would fold the folded text
//!   again (see `crate::orchestrator::append_timeline_item`).
//! * It does **not** own the JSONL fallback: the orchestrator writes to
//!   the JSONL store (`crate::timeline::TimelineStore`) only while
//!   `agents-core.db` cannot be opened for a process. Rows written there are not
//!   auto-migrated later — migration runs only when `agents-core.db` is first
//!   created — so a failed SQLite open is visible as a missing database,
//!   not silent divergence; import them explicitly with
//!   [`migrate_home_to_sqlite`].
//! * The `AgentsCore::start` hook is deliberately non-fatal: if SQLite
//!   cannot be opened, startup continues on JSONL and the migration can
//!   be retried later via [`ensure_sqlite_store`].

use std::path::{Path, PathBuf};

use agents_store::migrate::agents_core_item_to_kernel_item;
use agents_store::{
    EnqueueStoreInput, MigrationReport, PersistedQueuedMessage, QueuedMessageState,
    QueuedMessageUrgency, ReceiptClaim, ReceiptState, SqliteStore, TimelineEntry, TimelineError,
    TimelineHead, TimelineSeed,
};
use serde_json::{json, Value};

use crate::error::{AgentsError, Result};
#[cfg(test)]
use crate::tasks::{queue_store_fingerprint, queue_text_digest};
use crate::tasks::{
    ActiveTurnBehavior, MessageSenderKind, ProviderSwitch, QueuedMessage, QueuedPersistRow,
};
use crate::timeline::{
    is_known_timeline_item_type, TimelineItem, TimelineKind, KNOWN_TIMELINE_ITEM_TYPES,
};

pub use agents_store::MessageQueueStore as SqliteMessageQueueStore;
pub use agents_store::TimelineStore as SqliteTimelineStore;

/// `$HOME/agents-core.db`, migrating a legacy `paseo.db`.
/// Errors (lock/rename/ambiguous both-present) propagate:
/// callers must not create a fresh database orphaning legacy.
pub fn agents_db_path(home: &Path) -> Result<PathBuf> {
    Ok(agents_store::agents_db_path(home)?)
}

fn store_error(error: agents_store::StoreError) -> AgentsError {
    AgentsError::storage(error.to_string())
}

fn is_unknown_timeline(error: &agents_store::StoreError) -> bool {
    matches!(
        error,
        agents_store::StoreError::Timeline(TimelineError::UnknownTimeline(_))
    )
}

/// Open the home's `agents-core.db` (creating it, with both modules' schemas,
/// when missing). Does not migrate JSONL — see [`ensure_sqlite_store`].
pub fn open_sqlite_store(home: &Path) -> Result<SqliteStore> {
    // Ensure the 0700 home leaf before the store's generic
    // parent creation can make it with a default mode.
    crate::config::ensure_core_home(home)?;
    SqliteStore::open(&agents_db_path(home)?).map_err(store_error)
}

/// Open the home's existing `agents-core.db` read-only for a
/// `StartMode::ReadOnly` core: `Ok(None)` when the file is absent
/// (a missing home reads as empty and creates nothing), never
/// creates or migrates the database.
pub fn open_sqlite_store_read_only(home: &Path) -> Result<Option<SqliteStore>> {
    let db_path = agents_store::agents_db_path_read_only(home);
    if !db_path.is_file() {
        return Ok(None);
    }
    SqliteStore::open_read_only(&db_path)
        .map(Some)
        .map_err(store_error)
}

/// What [`ensure_sqlite_store`] did.
pub struct EnsuredStore {
    pub store: SqliteStore,
    /// True when `agents-core.db` did not exist before this call.
    pub created: bool,
    /// JSONL migration reports. Non-empty only when `created` and
    /// `$HOME/timeline/*.jsonl` files existed.
    pub migrated: Vec<MigrationReport>,
}

/// Marker written before a first-open JSONL migration starts
/// and removed only after it completes. Its presence on a
/// later start means the previous migration was interrupted
/// (crash/kill/failure after `agents-core.db` was created), so the
/// migration resumes instead of being skipped forever because
/// the database file now exists. Re-running is safe: migration
/// replaces each agent scope from its JSONL file, and the
/// store is never handed out until migration succeeds, so no
/// SQLite-only rows can exist for it to clobber (rows appended
/// on the JSONL fallback meanwhile are in the files it reads).
fn jsonl_migration_marker(home: &Path) -> PathBuf {
    home.join("timeline").join(".migration-pending")
}

fn has_jsonl_timelines(home: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(home.join("timeline")) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let path = entry.path();
        path.extension().and_then(|e| e.to_str()) == Some("jsonl")
            && path
                .file_stem()
                .and_then(|s| s.to_str())
                .is_some_and(|id| !id.is_empty())
    })
}

/// Open the home's `agents-core.db`; when the file is newly created, import any
/// existing `$HOME/timeline/*.jsonl` files into it, preserving sequence.
/// An interrupted first migration resumes via the pending
/// marker (see [`jsonl_migration_marker`]). Re-running against
/// a migrated database migrates nothing (re-migration is
/// available via [`migrate_home_to_sqlite`]). Concurrent
/// first-starts serialize on a home flock so two processes
/// cannot both decide the database is new and race the import.
pub fn ensure_sqlite_store(home: &Path) -> Result<EnsuredStore> {
    // As in `open_sqlite_store`: 0700 home before the flock
    // parent creation below can make it loose.
    crate::config::ensure_core_home(home)?;
    let _lock = agents_fs::file_lock::FileLock::acquire(
        &home.join(".jsonl-migration.lock"),
        std::time::Duration::from_secs(10),
    )?;
    let db_path = agents_db_path(home)?;
    // A zero-byte file is a fresh database (SQLite treats it
    // as empty; it can be left by a crash after pre-creation),
    // not an already-migrated one: JSONL import must still run.
    let created = match std::fs::metadata(&db_path) {
        Ok(metadata) => metadata.len() == 0,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
        Err(e) => return Err(e.into()),
    };
    let marker = jsonl_migration_marker(home);
    let resume = marker.exists();
    if created && !resume && has_jsonl_timelines(home) {
        agents_fs::atomic_file::write_file_atomic_private(&marker, b"pending\n")?;
    }
    let store = SqliteStore::open(&db_path).map_err(store_error)?;
    let migrated = if created || resume {
        let reports =
            agents_store::migrate::migrate_jsonl_timeline_dir(home, &store).map_err(store_error)?;
        // Only now is the migration complete. A removal failure
        // fails the ensure (store not handed out) so the next
        // start resumes rather than trusting a half state.
        match agents_fs::atomic_file::remove_file_durable(&marker) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        reports
    } else {
        Vec::new()
    };
    Ok(EnsuredStore {
        store,
        created,
        migrated,
    })
}

/// Re-import every `$HOME/timeline/*.jsonl` file into the store,
/// replacing each agent's SQLite timeline scope with the file's rows.
/// Idempotent: running it twice yields the same scopes.
pub fn migrate_home_to_sqlite(home: &Path, store: &SqliteStore) -> Result<Vec<MigrationReport>> {
    agents_store::migrate::migrate_jsonl_timeline_dir(home, store).map_err(store_error)
}

/// Convert a `TimelineItem` to a kernel append entry (opaque JSON item +
/// turn/timestamp metadata). The item JSON keeps its snake_case fields
/// and gains the kernel's camelCase aliases (`clientMessageId`,
/// `messageId`, `callId`).
pub fn timeline_item_to_entry(item: &TimelineItem) -> Result<TimelineEntry> {
    let value = serde_json::to_value(item)?;
    let timestamp = value
        .get("timestamp")
        .and_then(Value::as_str)
        .map(str::to_string);
    let turn_id = value
        .get("turnId")
        .and_then(Value::as_str)
        .map(str::to_string);
    Ok(TimelineEntry {
        item: agents_core_item_to_kernel_item(value),
        provider: None,
        timestamp,
        turn_id,
        provider_message_id: None,
        provider_prompt_text: None,
        rejected: false,
        turn_metrics: None,
    })
}

/// Convert a kernel timeline row back to a `TimelineItem`. Accepts both
/// projected rows (`seqStart`/`seqEnd`/`timestamp`/`turnId`/`item`) and
/// append source rows (`seq`/`timestamp`/`turnId`/`item`).
///
/// The kernel's fold rebuilds merged items from scratch with camelCase
/// ids only (`merge_assistant_entries`: a folded assistant row carries
/// `messageId`, not `message_id`), so the snake_case ids are restored
/// here — the reverse of `agents_core_item_to_kernel_item` — before
/// deserializing.
pub fn timeline_row_to_item(row: &Value) -> Result<TimelineItem> {
    let mut item = row
        .get("item")
        .and_then(Value::as_object)
        .cloned()
        .ok_or_else(|| AgentsError::storage("timeline row has no item object"))?;
    if !item.contains_key("message_id") {
        if let Some(id) = item
            .get("messageId")
            .or_else(|| item.get("clientMessageId"))
            .cloned()
        {
            item.insert("message_id".into(), id);
        }
    }
    if !item.contains_key("call_id") {
        if let Some(id) = item.get("callId").cloned() {
            item.insert("call_id".into(), id);
        }
    }
    let seq = row
        .get("seqStart")
        .or_else(|| row.get("seq"))
        .cloned()
        .unwrap_or(Value::Null);
    item.insert("seq".into(), seq);
    if let Some(timestamp) = row.get("timestamp") {
        item.insert("timestamp".into(), timestamp.clone());
    }
    if let Some(turn_id) = row.get("turnId") {
        item.insert("turnId".into(), turn_id.clone());
    }
    serde_json::from_value(Value::Object(item)).map_err(AgentsError::from)
}

/// Assigned source sequence of one appended source row,
/// read without cloning or deserializing the row's item.
fn appended_row_seq(row: &Value) -> Result<u64> {
    row.get("seq")
        .and_then(Value::as_i64)
        .and_then(|seq| u64::try_from(seq).ok())
        .filter(|seq| *seq >= 1)
        .ok_or_else(|| AgentsError::storage("sqlite append row has no valid seq"))
}

/// Unknown-type warning aggregation for the SQLite typed
/// fetch, mirroring the JSONL loader: the first skipped
/// row warns with its type sanitized (a planted type
/// carrying ESC/CR/newline or megabytes must not forge
/// log lines or flood stderr), later rows only count,
/// and a summary line reports the total. One warning per
/// row let a foreign writer's history spam a line per
/// fetch per row.
#[derive(Default)]
struct UnknownTypeWarnings {
    count: usize,
}

impl UnknownTypeWarnings {
    /// Record one skipped row; returns the warning to
    /// print, if this is the first.
    fn observe(&mut self, item_type: &str) -> Option<String> {
        self.count += 1;
        (self.count == 1).then(|| {
            format!(
                "warning: skipping timeline row with unknown type '{}'",
                agents_text::log_sanitize::sanitize_log_field(item_type)
            )
        })
    }

    /// The aggregate summary, when more than one row was
    /// skipped. Printed only on a successful fetch, like
    /// the JSONL loader's.
    fn summary(&self) -> Option<String> {
        (self.count > 1).then(|| {
            format!(
                "warning: skipped {} timeline rows with unknown types",
                self.count
            )
        })
    }
}

/// Convert stored rows to typed items, skipping (with a
/// warning) rows whose `type` this build does not understand —
/// a newer/foreign writer's row must not fail the whole fetch.
/// The raw row stays in SQLite and on the wire fetch; only the
/// typed view omits it. A malformed row of a known type is
/// corruption and still errors.
fn timeline_rows_to_items(rows: &[Value]) -> Result<Vec<TimelineItem>> {
    let mut items = Vec::with_capacity(rows.len());
    let mut unknown_warnings = UnknownTypeWarnings::default();
    for row in rows {
        match timeline_row_to_item(row) {
            Ok(item) => items.push(item),
            Err(e) => {
                let unknown_type = row
                    .get("item")
                    .and_then(|item| item.get("type"))
                    .and_then(Value::as_str)
                    .filter(|t| !is_known_timeline_item_type(t));
                match unknown_type {
                    Some(item_type) => {
                        if let Some(warning) = unknown_warnings.observe(item_type) {
                            eprintln!("{warning}");
                        }
                    }
                    None => return Err(e),
                }
            }
        }
    }
    if let Some(summary) = unknown_warnings.summary() {
        eprintln!("{summary}");
    }
    Ok(items)
}

/// Fingerprint for queue duplicate detection, for a message
/// without a cached descriptor: digest the text once here, then
/// derive in O(1) (see `queue_store_fingerprint` in tasks.rs for
/// the field coverage and the legacy-row rewrite-once rule).
/// Queued rows carry the derived fingerprint in their entry
/// descriptor, so the persist path never calls this per row;
/// it remains as the equivalence oracle for descriptor tests.
#[cfg(test)]
fn queue_fingerprint(message: &QueuedMessage) -> String {
    queue_store_fingerprint(
        &message.message_id,
        &queue_text_digest(&message.text),
        message.provider_switch.as_ref(),
        message.sender,
        message.behavior,
        message.has_receipt,
    )
}

/// Convert an in-memory queued message to a kernel enqueue input.
/// `enqueued_at` is an RFC 3339 timestamp (the in-memory queue does not
/// store one, so callers stamp `Utc::now()`).
pub fn queued_message_to_enqueue_input(
    message: &QueuedMessage,
    recipient_id: &str,
    enqueued_at: &str,
) -> EnqueueStoreInput {
    queued_persist_row_to_enqueue_input(
        &QueuedPersistRow::from_message(message),
        recipient_id,
        enqueued_at,
        false,
    )
}

/// Convert one light persist row to a kernel enqueue input: the
/// text is the row's shared `Arc<str>` (no byte copy), the
/// fingerprint is the descriptor's cached derivation, and the
/// remaining fields are small. The store encodes the text only
/// for rows its diff-sync finds new or changed.
pub(crate) fn queued_persist_row_to_enqueue_input(
    row: &QueuedPersistRow,
    recipient_id: &str,
    enqueued_at: &str,
    held: bool,
) -> EnqueueStoreInput {
    let urgency = match row.behavior {
        ActiveTurnBehavior::Steer => Some(QueuedMessageUrgency::Steer),
        ActiveTurnBehavior::Interrupt => Some(QueuedMessageUrgency::Interrupt),
        ActiveTurnBehavior::Queue => None,
    };
    EnqueueStoreInput {
        id: row.message_id.clone(),
        recipient_id: recipient_id.to_string(),
        enqueued_at: enqueued_at.to_string(),
        text: row.text.clone(),
        attachments: json!([]),
        source: Some(json!({
            "sender": serde_json::to_value(row.sender).unwrap_or(Value::Null),
            "behavior": serde_json::to_value(row.behavior).unwrap_or(Value::Null),
            "hasReceipt": row.has_receipt,
        })),
        session_mode: None,
        // Persisted as an object (`targetProvider` + settings); the
        // reader accepts the legacy bare-string form.
        provider_switch: row
            .provider_switch
            .as_ref()
            .and_then(|switch| serde_json::to_value(switch).ok()),
        unarchive: false,
        clear_pending_permissions: false,
        urgency,
        held,
        fingerprint: Some(row.store_fingerprint.clone()),
        insert_before_id: None,
    }
}

/// Convert a persisted queued message back to the in-memory shape.
pub fn persisted_to_queued(message: &PersistedQueuedMessage) -> Result<QueuedMessage> {
    let source = message.source.clone().unwrap_or(Value::Null);
    let sender = source
        .get("sender")
        .and_then(Value::as_str)
        .unwrap_or("human");
    let sender = match sender {
        "agent" => MessageSenderKind::Agent,
        "system" => MessageSenderKind::System,
        _ => MessageSenderKind::Human,
    };
    let behavior = source
        .get("behavior")
        .and_then(Value::as_str)
        .unwrap_or("queue");
    let behavior = match behavior {
        "steer" => ActiveTurnBehavior::Steer,
        "interrupt" => ActiveTurnBehavior::Interrupt,
        _ => ActiveTurnBehavior::Queue,
    };
    // Object form (`targetProvider` + settings) and the legacy
    // bare-string form both read through `ProviderSwitch`.
    let provider_switch = match &message.provider_switch {
        Some(value) => Some(
            serde_json::from_value::<ProviderSwitch>(value.clone()).map_err(AgentsError::from)?,
        ),
        None => None,
    };
    Ok(QueuedMessage {
        message_id: message.id.clone(),
        text: message.text.clone().into(),
        sender,
        behavior,
        seq: u64::try_from(message.seq).unwrap_or(0),
        provider_switch,
        dispatching: message.state == QueuedMessageState::Dispatching,
        has_receipt: source
            .get("hasReceipt")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    })
}

/// A resolved rewind cut from the targeted store query:
/// cut seq/timestamp (children spawned at/after `cut_at`
/// retire with it), the target user text and its ordinal
/// among user rows (the provider target), and how many
/// typed rows retire.
#[derive(Debug, Clone, PartialEq)]
pub struct RewindCutInfo {
    pub cut_seq: u64,
    pub cut_at: chrono::DateTime<chrono::Utc>,
    pub text: String,
    pub ordinal: usize,
    pub removed: usize,
}

/// Light stamp of one persisted queue row, retained beside
/// the loaded items so startup restore can verify the durable
/// mirror already matches the restored queue (fingerprint,
/// held, urgency, queued state, no dispatch attempt) without
/// re-reading the store or holding the row payloads twice.
/// A group that verifies clean skips its restore re-sync.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QueueRowStamp {
    pub(crate) message_id: String,
    pub(crate) fingerprint: Option<String>,
    pub(crate) held: bool,
    pub(crate) urgency: Option<&'static str>,
    pub(crate) dispatching: bool,
    pub(crate) dispatch_attempted: bool,
}

/// One recipient's persisted queue as loaded for restore:
/// items in dispatch order (dispatching rows read as queued,
/// see [`SqliteTimeline::load_queue`]), the group held flag
/// (any row held), and the per-row light stamps in the same
/// order as `items`.
#[derive(Debug)]
pub(crate) struct LoadedQueue {
    pub(crate) items: Vec<QueuedMessage>,
    pub(crate) held: bool,
    pub(crate) stamps: Vec<QueueRowStamp>,
}

/// `TimelineItem`-typed adapter over a `SqliteStore`: the orchestrator's
/// durable write path (issue #7). Append-only writes of raw stream
/// entries — the kernel folds assistant continuations and tool-call
/// updates on append; do not pass already-folded projection rows here
/// (see the module docs).
pub struct SqliteTimeline {
    store: SqliteStore,
}

impl SqliteTimeline {
    pub fn open(home: &Path) -> Result<Self> {
        Ok(SqliteTimeline {
            store: open_sqlite_store(home)?,
        })
    }

    pub fn from_store(store: SqliteStore) -> Self {
        SqliteTimeline { store }
    }

    pub fn store(&self) -> &SqliteStore {
        &self.store
    }

    /// Shared count of commits landed on the timeline
    /// connection since open; tests reset it around an
    /// operation to pin that operation's transaction count
    /// on the real connection.
    pub fn commit_counter(&self) -> std::sync::Arc<std::sync::atomic::AtomicUsize> {
        self.store.timeline_commit_counter()
    }

    /// Append one raw entry, returning the stored source row with its
    /// assigned source sequence. Creates the timeline scope on first
    /// append, like the JSONL store creates its file.
    ///
    /// The returned item is the *source* row, not the folded projected
    /// row: when the entry folds into an existing row, the returned item
    /// still carries the raw entry's text and the new source `seq` (the
    /// folded row keeps its `seqStart`). Read the projected row back with
    /// [`SqliteTimeline::load_items`] or [`SqliteTimeline::fetch_page`].
    pub fn append_item(&self, agent_id: &str, item: &TimelineItem) -> Result<TimelineItem> {
        let entry = timeline_item_to_entry(item)?;
        let appended = self.append_entries(agent_id, std::slice::from_ref(&entry))?;
        let row = appended
            .rows
            .into_iter()
            .next()
            .ok_or_else(|| AgentsError::storage("sqlite append returned no row"))?;
        timeline_row_to_item(&row)
    }

    /// Append one raw entry like [`SqliteTimeline::append_item`],
    /// returning only the assigned source sequence. The
    /// orchestrator's mirror fold needs nothing else, and
    /// converting the stored row back to a `TimelineItem`
    /// cloned and deserialized the whole item (text up to
    /// the 256 KiB content bound) on every streamed chunk
    /// just to read its `seq`.
    pub fn append_item_seq(&self, agent_id: &str, item: &TimelineItem) -> Result<u64> {
        let entry = timeline_item_to_entry(item)?;
        let appended = self.append_entries(agent_id, std::slice::from_ref(&entry))?;
        let row = appended
            .rows
            .first()
            .ok_or_else(|| AgentsError::storage("sqlite append returned no row"))?;
        appended_row_seq(row)
    }

    /// Append a chunk of raw entries in one backend
    /// transaction (the fork copy), returning each entry's
    /// assigned source sequence in order for the mirror fold.
    /// The backend folds entries sequentially inside the
    /// transaction, so assistant/tool-call/provider-segment
    /// folding matches repeated [`SqliteTimeline::append_item`]
    /// calls, including across the chunk boundary. An empty
    /// chunk writes nothing and creates no scope.
    pub fn append_items(&self, agent_id: &str, items: &[TimelineItem]) -> Result<Vec<u64>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let entries: Vec<TimelineEntry> = items
            .iter()
            .map(timeline_item_to_entry)
            .collect::<Result<_>>()?;
        let appended = self.append_entries(agent_id, &entries)?;
        if appended.rows.len() != items.len() {
            return Err(AgentsError::storage(format!(
                "sqlite batch append returned {} rows for {} entries",
                appended.rows.len(),
                items.len()
            )));
        }
        appended.rows.iter().map(appended_row_seq).collect()
    }

    /// Backend append with first-use scope creation, shared
    /// by the single and chunk appends.
    fn append_entries(
        &self,
        agent_id: &str,
        entries: &[TimelineEntry],
    ) -> Result<agents_store::AppendResult> {
        match self.store.append(agent_id, entries) {
            Ok(appended) => Ok(appended),
            Err(e) if is_unknown_timeline(&e) => {
                self.store
                    .create_timeline(agent_id, TimelineSeed::default())
                    .map_err(store_error)?;
                self.store.append(agent_id, entries).map_err(store_error)
            }
            Err(e) => Err(store_error(e)),
        }
    }

    /// Commit a provider-switch marker: appends the marker row and
    /// clears the scope's staged switch intent in one transaction
    /// (the store's `commit_provider_switch`), creating the scope on
    /// first use like [`SqliteTimeline::append_item`]. Returns the
    /// stored marker row with its assigned sequence.
    pub fn commit_provider_switch_marker(
        &self,
        agent_id: &str,
        item: &TimelineItem,
    ) -> Result<TimelineItem> {
        let row = self.commit_provider_switch_row(agent_id, item)?;
        timeline_row_to_item(&row)
    }

    /// Commit a provider-switch marker like
    /// [`SqliteTimeline::commit_provider_switch_marker`],
    /// returning only the marker's assigned sequence (the
    /// orchestrator's mirror fold needs nothing else; see
    /// [`SqliteTimeline::append_item_seq`]).
    pub fn commit_provider_switch_marker_seq(
        &self,
        agent_id: &str,
        item: &TimelineItem,
    ) -> Result<u64> {
        let row = self.commit_provider_switch_row(agent_id, item)?;
        appended_row_seq(&row)
    }

    fn commit_provider_switch_row(&self, agent_id: &str, item: &TimelineItem) -> Result<Value> {
        let entry = timeline_item_to_entry(item)?;
        let committed = match self.store.commit_provider_switch(agent_id, &entry, None) {
            Ok(committed) => committed,
            Err(e) if is_unknown_timeline(&e) => {
                self.store
                    .create_timeline(agent_id, TimelineSeed::default())
                    .map_err(store_error)?;
                self.store
                    .commit_provider_switch(agent_id, &entry, None)
                    .map_err(store_error)?
            }
            Err(e) => return Err(store_error(e)),
        };
        Ok(committed.row)
    }

    /// All active rows for the agent, oldest first. A timeline that was
    /// never created reads as empty, like a missing JSONL file.
    ///
    /// Deprecated: this materializes the whole history in one
    /// unbounded `Vec` and has no production caller. Page with
    /// [`Self::load_items_page_after`] or take a bounded tail
    /// with [`Self::load_tail_items`] instead. Removal (or a
    /// cfg gate) is an owner decision; the helper stays
    /// available, warning only.
    #[deprecated(
        note = "unbounded whole-history load with no production caller; use load_items_page_after or load_tail_items"
    )]
    pub fn load_items(&self, agent_id: &str) -> Result<Vec<TimelineItem>> {
        let rows = match self.store.read_rows(agent_id) {
            Ok(rows) => rows,
            Err(e) if is_unknown_timeline(&e) => return Ok(Vec::new()),
            Err(e) => return Err(store_error(e)),
        };
        timeline_rows_to_items(&rows)
    }

    /// One forward page of active typed rows past
    /// `after_seq_start` (`None` from the first row), plus
    /// the cursor for the next page: `Some(last raw
    /// seqStart)` when the raw page filled `limit` (more may
    /// follow), `None` when the history is exhausted. The
    /// cursor advances over raw rows, so unknown foreign
    /// rows the typed conversion skips are paged past exactly
    /// once and a page can return fewer than `limit` typed
    /// rows (or none) without ending the walk. A timeline
    /// that was never created reads as an empty final page.
    /// The fork copy pages a whole history through this
    /// instead of [`SqliteTimeline::load_items`].
    pub fn load_items_page_after(
        &self,
        agent_id: &str,
        after_seq_start: Option<i64>,
        limit: usize,
    ) -> Result<(Vec<TimelineItem>, Option<i64>)> {
        if limit == 0 {
            return Ok((Vec::new(), None));
        }
        let rows = match self
            .store
            .read_rows_page_after(agent_id, after_seq_start, limit)
        {
            Ok(rows) => rows,
            Err(e) if is_unknown_timeline(&e) => return Ok((Vec::new(), None)),
            Err(e) => return Err(store_error(e)),
        };
        let next_cursor = if rows.len() == limit {
            let last = rows.last().expect("full page is non-empty");
            let cursor = last
                .get("seqStart")
                .or_else(|| last.get("seq"))
                .and_then(Value::as_i64)
                .ok_or_else(|| AgentsError::storage("timeline page row has no seqStart cursor"))?;
            if after_seq_start.is_some_and(|after| cursor <= after) {
                return Err(AgentsError::storage("timeline page cursor did not advance"));
            }
            Some(cursor)
        } else {
            None
        };
        Ok((timeline_rows_to_items(&rows)?, next_cursor))
    }

    /// Targeted rewind cut for `message_id`: one indexed
    /// candidate query plus ordinal/removed counts, never a
    /// full timeline load. `Ok(None)` when no active user row
    /// carries the id (unknown or non-user), including a
    /// timeline that was never created.
    pub fn rewind_cut(&self, agent_id: &str, message_id: &str) -> Result<Option<RewindCutInfo>> {
        let cut = match self
            .store
            .rewind_cut(agent_id, message_id, KNOWN_TIMELINE_ITEM_TYPES)
        {
            Ok(cut) => cut,
            Err(e) if is_unknown_timeline(&e) => return Ok(None),
            Err(e) => return Err(store_error(e)),
        };
        let Some(cut) = cut else {
            return Ok(None);
        };
        // The target row converts through the same typed
        // reader as a full load, so a malformed target errors
        // instead of reading as not-found.
        let item = timeline_row_to_item(&cut.row)?;
        let TimelineKind::UserMessage {
            message_id: found,
            text,
            ..
        } = item.kind
        else {
            return Err(AgentsError::storage("rewind cut row is not a user message"));
        };
        if found != message_id {
            return Err(AgentsError::storage(
                "rewind cut row carries a different message id",
            ));
        }
        Ok(Some(RewindCutInfo {
            cut_seq: item.seq,
            cut_at: item.timestamp,
            // Batch head: fork resolution matches the joined
            // provider text (see `RewindCut::text`).
            text: cut.text.unwrap_or(text),
            ordinal: usize::try_from(cut.ordinal).unwrap_or(usize::MAX),
            removed: usize::try_from(cut.removed).unwrap_or(usize::MAX),
        }))
    }

    /// Whether any active typed row sits at/after `seq`
    /// (rewind journal reconcile). A timeline that was never
    /// created has nothing to retire.
    pub fn has_active_from(&self, agent_id: &str, seq: u64) -> Result<bool> {
        match self.store.has_active_from(
            agent_id,
            i64::try_from(seq).unwrap_or(i64::MAX),
            KNOWN_TIMELINE_ITEM_TYPES,
        ) {
            Ok(exists) => Ok(exists),
            Err(e) if is_unknown_timeline(&e) => Ok(false),
            Err(e) => Err(store_error(e)),
        }
    }

    /// The newest `limit` typed active rows, oldest first —
    /// the mirror tail after a retire, fetched as tail pages
    /// instead of loading the whole remaining history.
    /// Unknown foreign rows in a page do not count toward
    /// the limit: paging continues past them until the typed
    /// tail is full or the history is exhausted, so the
    /// result matches trimming a full load to its last
    /// `limit` typed rows.
    pub fn load_tail_items(&self, agent_id: &str, limit: usize) -> Result<Vec<TimelineItem>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut pages: Vec<Vec<TimelineItem>> = Vec::new();
        let mut typed = 0usize;
        let mut offset = 0usize;
        while typed < limit {
            let want = limit - typed;
            let rows = match self.store.read_rows_tail_page(agent_id, want, offset) {
                Ok(rows) => rows,
                Err(e) if is_unknown_timeline(&e) => return Ok(Vec::new()),
                Err(e) => return Err(store_error(e)),
            };
            let raw = rows.len();
            if raw == 0 {
                break;
            }
            offset += raw;
            let items = timeline_rows_to_items(&rows)?;
            typed += items.len();
            pages.push(items);
            if raw < want {
                break;
            }
        }
        let mut tail: Vec<TimelineItem> = pages.into_iter().rev().flatten().collect();
        if tail.len() > limit {
            tail.drain(..tail.len() - limit);
        }
        Ok(tail)
    }

    /// Authoritative catch-up page: rows after `after_seq`, oldest first.
    pub fn fetch_page(
        &self,
        agent_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<TimelineItem>> {
        Ok(self
            .fetch_page_with_retirements(agent_id, after_seq, limit)?
            .0)
    }

    /// [`SqliteTimeline::fetch_page`] plus the retirements whose
    /// `seq` lies inside the page span (`{seq, retireFromSeq}`,
    /// docs/timeline-sync.md target contract): a client applying
    /// the page drops held rows in each retired range.
    pub fn fetch_page_with_retirements(
        &self,
        agent_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<(Vec<TimelineItem>, Vec<Value>)> {
        let Some(head) = self.store.head(agent_id).map_err(store_error)? else {
            return Ok((Vec::new(), Vec::new()));
        };
        let options = if after_seq == 0 {
            json!({"direction": "tail", "limit": limit})
        } else {
            json!({
                "direction": "after",
                "cursor": {
                    "epoch": head.epoch,
                    "seq": after_seq,
                    "retirementCount": head.retirement_count,
                },
                "limit": limit,
            })
        };
        let page = self.store.fetch(agent_id, options).map_err(store_error)?;
        let items = match page.get("rows").and_then(Value::as_array) {
            Some(rows) => timeline_rows_to_items(rows)?,
            None => Vec::new(),
        };
        let retirements = page
            .get("retirements")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        Ok((items, retirements))
    }

    /// Wire fetch for `agent.logs`: pass `options` (`direction`
    /// `tail`/`after`/`before`, `cursor`, `limit`, `wholeTurns`)
    /// straight to the store backend fetch and return its page
    /// (`epoch`/`reset`/`staleCursor`/`gap`/`window`/`hasOlder`/
    /// `hasNewer`/`startSeq`/`endSeq`/`rows`/`retirements`) with
    /// `items` derived from `rows` for legacy clients. A cursor
    /// without `epoch`/`retirementCount` (legacy `afterSeq`
    /// callers) is completed from the current head, so only a
    /// cursor that actually names another epoch/retirement count
    /// reads as stale. `None` when the agent has no stored scope.
    pub fn fetch_wire(&self, agent_id: &str, options: Value) -> Result<Option<Value>> {
        self.fetch_wire_scoped(agent_id, None, options)
    }

    /// [`SqliteTimeline::fetch_wire`] for a child scope
    /// (loop 59 unit 7): `subagent_id` selects the provider
    /// subagent's projected page. `None` when the scope does
    /// not exist.
    pub fn fetch_wire_scoped(
        &self,
        agent_id: &str,
        subagent_id: Option<&str>,
        mut options: Value,
    ) -> Result<Option<Value>> {
        let scope = match subagent_id {
            Some(subagent_id) => agents_store::TimelineScope::child(agent_id, subagent_id),
            None => agents_store::TimelineScope::root(agent_id),
        };
        let backend = self.store.timeline_backend();
        let Some(head) = backend
            .head(&scope)
            .map_err(|e| AgentsError::storage(e.to_string()))?
        else {
            return Ok(None);
        };
        if let Some(cursor) = options.get_mut("cursor").and_then(Value::as_object_mut) {
            cursor
                .entry("epoch".to_string())
                .or_insert_with(|| json!(head.epoch));
            cursor
                .entry("retirementCount".to_string())
                .or_insert_with(|| json!(head.retirement_count));
        }
        let mut page = backend
            .fetch(&scope, options)
            .map_err(|e| AgentsError::storage(e.to_string()))?;
        let items: Vec<Value> = page
            .get("rows")
            .and_then(Value::as_array)
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| timeline_row_to_item(row).ok())
                    .filter_map(|item| serde_json::to_value(item).ok())
                    .collect()
            })
            .unwrap_or_default();
        if let Some(obj) = page.as_object_mut() {
            obj.insert("items".to_string(), Value::Array(items));
        }
        Ok(Some(page))
    }

    pub fn head(&self, agent_id: &str) -> Result<Option<TimelineHead>> {
        self.store.head(agent_id).map_err(store_error)
    }

    /// Append one sidechain item to a child scope (loop 59
    /// unit 7), creating the scope on first use. Returns the
    /// assigned source sequence.
    pub fn append_child_item(
        &self,
        agent_id: &str,
        subagent_id: &str,
        item: &TimelineItem,
    ) -> Result<u64> {
        let backend = self.store.timeline_backend();
        let scope = agents_store::TimelineScope::child(agent_id, subagent_id);
        if backend
            .child(&scope)
            .map_err(|e| AgentsError::storage(e.to_string()))?
            .is_none()
        {
            backend
                .set_child(&scope, json!({ "id": subagent_id }))
                .map_err(|e| AgentsError::storage(e.to_string()))?;
        }
        let entry = timeline_item_to_entry(item)?;
        let appended = backend
            .append(&scope, std::slice::from_ref(&entry))
            .map_err(|e| AgentsError::storage(e.to_string()))?;
        let row = appended
            .rows
            .first()
            .ok_or_else(|| AgentsError::storage("sqlite child append returned no row"))?;
        appended_row_seq(row)
    }

    /// Persist a provider subagent descriptor on its child
    /// scope (loop 59 unit 7), creating the scope on first
    /// use.
    pub fn set_child_descriptor(
        &self,
        agent_id: &str,
        subagent_id: &str,
        descriptor: Value,
    ) -> Result<()> {
        self.store
            .timeline_backend()
            .set_child(
                &agents_store::TimelineScope::child(agent_id, subagent_id),
                descriptor,
            )
            .map_err(|e| AgentsError::storage(e.to_string()))
    }

    /// Retire rows from `seq` on (rewind), flagging
    /// `retired_child_ids` subagent scopes retired in the same
    /// commit. Returns the new head.
    pub fn retire_from(
        &self,
        agent_id: &str,
        seq: u64,
        retired_child_ids: &[String],
    ) -> Result<TimelineHead> {
        self.store
            .retire_light(
                agent_id,
                i64::try_from(seq).unwrap_or(i64::MAX),
                retired_child_ids,
            )
            .map_err(store_error)
    }

    /// Mirror one recipient's in-memory queue into the durable
    /// queue store: replace the recipient's rows with `items` in
    /// dispatch order. The in-memory queue stays the runtime
    /// authority; this is its restart-recovery copy, written
    /// after every mutation so an admitted message is saved
    /// before its receipt is acknowledged (docs/agent-lifecycle.md).
    pub fn sync_queue(
        &self,
        recipient_id: &str,
        items: &[QueuedMessage],
        held: bool,
    ) -> Result<()> {
        let rows: Vec<QueuedPersistRow> =
            items.iter().map(QueuedPersistRow::from_message).collect();
        self.sync_queue_rows(recipient_id, &rows, held)
    }

    /// [`Self::sync_queue`] from light persist rows (the
    /// orchestrator's snapshot shape): no text bytes are copied
    /// building the store inputs, and unchanged rows are skipped
    /// by the store diff-sync on fingerprint equality.
    pub(crate) fn sync_queue_rows(
        &self,
        recipient_id: &str,
        rows: &[QueuedPersistRow],
        held: bool,
    ) -> Result<()> {
        let store = self.store.queue_store();
        let now = chrono::Utc::now().to_rfc3339();
        let inputs: Vec<_> = rows
            .iter()
            .map(|row| queued_persist_row_to_enqueue_input(row, recipient_id, &now, held))
            .collect();
        // One transaction: clear+enqueue used to lose the whole
        // admitted queue if the process died between the two.
        match store
            .replace_recipient(recipient_id, &inputs)
            .map_err(|e| store_error(e.into()))?
        {
            None
            | Some(agents_store::EnqueueStoreResult::Inserted(_))
            | Some(agents_store::EnqueueStoreResult::Duplicate(_)) => Ok(()),
            Some(agents_store::EnqueueStoreResult::Conflict) => Err(AgentsError::storage(format!(
                "queue sync conflict for recipient {recipient_id}"
            ))),
            Some(agents_store::EnqueueStoreResult::Full { limit }) => Err(AgentsError::QueueFull {
                agent_id: recipient_id.to_string(),
                max: usize::try_from(limit).unwrap_or(100),
            }),
        }
    }

    /// Light recipient list for startup restore (see
    /// `agents_store::QueueRecipientSummary`): enumerating who
    /// has persisted rows loads no row payloads, so restore
    /// can stream one recipient at a time via
    /// [`Self::load_queue`] instead of holding every queue in
    /// memory at once.
    pub fn queue_recipients(&self) -> Result<Vec<agents_store::QueueRecipientSummary>> {
        self.store
            .queue_store()
            .list_recipients()
            .map_err(|e| store_error(e.into()))
    }

    /// One keyset batch of [`Self::queue_recipients`] (see
    /// `agents_store::SqliteAgentMessageQueueStore::list_recipients_batch`):
    /// startup restore pages recipients in bounded batches
    /// instead of materializing every summary first.
    pub fn queue_recipients_batch(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<agents_store::QueueRecipientSummary>> {
        self.store
            .queue_store()
            .list_recipients_batch(after, limit)
            .map_err(|e| store_error(e.into()))
    }

    /// Remove a gone agent's queue recipient entirely:
    /// items and counter row. Live recipients keep their
    /// counter row for seq monotonicity; this is only for
    /// agent delete and restore of unknown recipients.
    pub(crate) fn delete_queue_recipient(&self, recipient_id: &str) -> Result<()> {
        self.store
            .queue_store()
            .delete_recipient(recipient_id)
            .map_err(|e| store_error(e.into()))
    }

    /// One recipient's persisted queue for restore. A corrupt
    /// row errors only this recipient's load, so the caller
    /// can freeze that agent alone and restore the rest.
    /// Dispatching rows are restored as queued: their turn did
    /// not settle before the restart, and the prompt receipt
    /// journal (not the queue) decides outcome-unknown for
    /// receipted ids, so a restored dispatching item whose
    /// receipt is `dispatching` from a previous process must
    /// not be resubmitted by the caller. The stamps keep the
    /// stored state, so a dispatching/attempted row reads as
    /// a dirty mirror the restore re-sync must rewrite.
    pub(crate) fn load_queue(&self, recipient_id: &str) -> Result<LoadedQueue> {
        let rows = self
            .store
            .queue_store()
            .list_by_recipient(recipient_id)
            .map_err(|e| store_error(e.into()))?;
        let mut items = Vec::with_capacity(rows.len());
        let mut stamps = Vec::with_capacity(rows.len());
        let mut held = false;
        for row in &rows {
            held = held || row.held;
            stamps.push(QueueRowStamp {
                message_id: row.id.clone(),
                fingerprint: row.fingerprint.clone(),
                held: row.held,
                urgency: row.urgency.map(|urgency| match urgency {
                    QueuedMessageUrgency::Steer => "steer",
                    QueuedMessageUrgency::Interrupt => "interrupt",
                }),
                dispatching: row.state == QueuedMessageState::Dispatching,
                dispatch_attempted: row.dispatch_attempted_at.is_some(),
            });
            let mut item = persisted_to_queued(row)?;
            item.dispatching = false;
            items.push(item);
        }
        Ok(LoadedQueue {
            items,
            held,
            stamps,
        })
    }

    /// All persisted queues, grouped by recipient:
    /// `(recipient_id, items in dispatch order, held)`.
    /// Startup restore does not use this — it streams via
    /// [`Self::queue_recipients`] + [`Self::load_queue`] so
    /// one corrupt recipient cannot fail every queue — but
    /// the grouped read remains for callers that genuinely
    /// want every queue at once. Dispatching rows read as
    /// queued, as in [`Self::load_queue`].
    ///
    /// Deprecated: this materializes every recipient's queue
    /// in one unbounded `Vec` and has no production caller.
    /// Stream via [`Self::queue_recipients`] +
    /// [`Self::load_queue`] (one recipient at a time)
    /// instead. Removal (or a cfg gate) is an owner
    /// decision; the helper stays available, warning only.
    #[deprecated(
        note = "unbounded all-queues load with no production caller; stream queue_recipients + load_queue instead"
    )]
    #[allow(deprecated)] // delegates to the deprecated list_all it wraps
    pub fn load_queues(&self) -> Result<Vec<(String, Vec<QueuedMessage>, bool)>> {
        let rows = self
            .store
            .queue_store()
            .list_all()
            .map_err(|e| store_error(e.into()))?;
        // `list_all` orders by recipient, then seq, so one
        // recipient's rows are contiguous and in dispatch
        // order: grouping only ever extends the last group,
        // keeping startup restore O(rows) instead of
        // O(rows x recipients) for the old linear group search.
        // A recipient that goes backwards would mean that
        // ordering broke; fail closed (the caller freezes queue
        // persistence) rather than splitting one queue into two
        // groups that overwrite each other on restore.
        let mut grouped: Vec<(String, Vec<QueuedMessage>, bool)> = Vec::new();
        for row in rows {
            let held = row.held;
            let mut item = persisted_to_queued(&row)?;
            item.dispatching = false;
            match grouped.last_mut() {
                Some((id, items, group_held)) if *id == row.recipient_id => {
                    items.push(item);
                    *group_held = *group_held || held;
                }
                Some((id, _, _)) if row.recipient_id < *id => {
                    return Err(AgentsError::storage(format!(
                        "persisted queue rows out of recipient order: {} after {id}",
                        row.recipient_id
                    )));
                }
                _ => grouped.push((row.recipient_id, vec![item], held)),
            }
        }
        Ok(grouped)
    }

    /// Delete the agent's timeline scope and all its rows. A scope that
    /// was never created is a no-op.
    pub fn delete_timeline(&self, agent_id: &str) -> Result<()> {
        self.store.delete_timeline(agent_id).map_err(store_error)
    }

    /// Atomically claim an idempotency receipt (see
    /// `agents_store::receipts`). The claim is the point of no
    /// return for a client-supplied `messageId`: it happens before
    /// dispatch, and a retry finds the stored row.
    pub fn claim_receipt(
        &self,
        namespace: &str,
        scope_id: &str,
        key: &str,
        request_hash: &str,
        result_json: Option<&str>,
        now: &str,
    ) -> Result<ReceiptClaim> {
        self.store
            .receipts()
            .claim(namespace, scope_id, key, request_hash, result_json, now)
            .map_err(store_error)
    }

    /// [`Self::claim_receipt`] landing directly in `state` (the
    /// direct/interrupt prompt path claims `dispatching`).
    #[allow(clippy::too_many_arguments)] // claim fields + landing state
    pub fn claim_receipt_in_state(
        &self,
        namespace: &str,
        scope_id: &str,
        key: &str,
        request_hash: &str,
        result_json: Option<&str>,
        now: &str,
        state: ReceiptState,
    ) -> Result<ReceiptClaim> {
        self.store
            .receipts()
            .claim_in_state(
                namespace,
                scope_id,
                key,
                request_hash,
                result_json,
                now,
                state,
            )
            .map_err(store_error)
    }

    /// Claim a prompt receipt and mirror the queue in one
    /// transaction (see
    /// `agents_store::SqliteStore::claim_receipt_and_replace_queue`):
    /// a crash can no longer leave an `admitted` receipt whose
    /// queue row never landed (retry acked duplicate, prompt
    /// lost), nor a queue row whose receipt never claimed.
    #[allow(clippy::too_many_arguments)] // receipt claim fields + queue mirror
    pub fn claim_receipt_and_sync_queue(
        &self,
        namespace: &str,
        scope_id: &str,
        key: &str,
        request_hash: &str,
        result_json: Option<&str>,
        now: &str,
        recipient_id: &str,
        items: &[QueuedMessage],
        held: bool,
    ) -> Result<ReceiptClaim> {
        let rows: Vec<QueuedPersistRow> =
            items.iter().map(QueuedPersistRow::from_message).collect();
        self.claim_receipt_and_sync_queue_rows(
            namespace,
            scope_id,
            key,
            request_hash,
            result_json,
            now,
            recipient_id,
            &rows,
            held,
        )
    }

    /// [`Self::claim_receipt_and_sync_queue`] from light persist
    /// rows (see [`Self::sync_queue_rows`]).
    #[allow(clippy::too_many_arguments)] // receipt claim fields + queue mirror
    pub(crate) fn claim_receipt_and_sync_queue_rows(
        &self,
        namespace: &str,
        scope_id: &str,
        key: &str,
        request_hash: &str,
        result_json: Option<&str>,
        now: &str,
        recipient_id: &str,
        rows: &[QueuedPersistRow],
        held: bool,
    ) -> Result<ReceiptClaim> {
        let inputs: Vec<_> = rows
            .iter()
            .map(|row| queued_persist_row_to_enqueue_input(row, recipient_id, now, held))
            .collect();
        match self.store.claim_receipt_and_replace_queue(
            namespace,
            scope_id,
            key,
            request_hash,
            result_json,
            now,
            recipient_id,
            &inputs,
        ) {
            Ok(claim) => Ok(claim),
            Err(agents_store::ClaimQueueError::Store(e)) => Err(store_error(e)),
            Err(agents_store::ClaimQueueError::Queue(outcome)) => match *outcome {
                agents_store::EnqueueStoreResult::Conflict => Err(AgentsError::storage(format!(
                    "queue sync conflict for recipient {recipient_id}"
                ))),
                agents_store::EnqueueStoreResult::Full { limit } => Err(AgentsError::QueueFull {
                    agent_id: recipient_id.to_string(),
                    max: usize::try_from(limit).unwrap_or(100),
                }),
                other => Err(AgentsError::storage(format!(
                    "queue sync refused for recipient {recipient_id}: {other:?}"
                ))),
            },
        }
    }

    /// Move a receipt between states (guarded; see
    /// `agents_store::receipts::ReceiptStore::transition`).
    #[allow(clippy::too_many_arguments)] // mirrors ReceiptStore::transition
    pub fn transition_receipt(
        &self,
        namespace: &str,
        scope_id: &str,
        key: &str,
        from: &[ReceiptState],
        to: ReceiptState,
        result_json: Option<&str>,
        now: &str,
    ) -> Result<bool> {
        self.store
            .receipts()
            .transition(namespace, scope_id, key, from, to, result_json, now)
            .map_err(store_error)
    }

    /// Move a batch of receipts all-or-none in one transaction
    /// (see `agents_store::receipts::ReceiptStore::transition_many`):
    /// `Ok(false)` means at least one item was not in its `from`
    /// state and none of them moved.
    pub fn transition_receipts(
        &self,
        namespace: &str,
        transitions: &[agents_store::ReceiptTransition],
        now: &str,
    ) -> Result<bool> {
        self.store
            .receipts()
            .transition_many(namespace, transitions, now)
            .map_err(store_error)
    }

    /// Read one receipt row, if present.
    pub fn get_receipt(
        &self,
        namespace: &str,
        scope_id: &str,
        key: &str,
    ) -> Result<Option<agents_store::ReceiptRecord>> {
        self.store
            .receipts()
            .get(namespace, scope_id, key)
            .map_err(store_error)
    }

    /// Batch-read receipt states for `(scope_id, key)` pairs,
    /// aligned with `keys` (see
    /// `agents_store::ReceiptStore::states_for`): startup queue
    /// restore checks every receipted item in a few chunked
    /// queries instead of one blocking hop per item.
    pub fn receipt_states(
        &self,
        namespace: &str,
        keys: &[(String, String)],
    ) -> Result<Vec<Option<ReceiptState>>> {
        self.store
            .receipts()
            .states_for(namespace, keys)
            .map_err(store_error)
    }

    /// Every receipt row in one namespace (see
    /// `ReceiptStore::list_namespace`): startup reconciliation
    /// enumerates the fork-journal namespace this way.
    pub fn list_receipt_namespace(
        &self,
        namespace: &str,
    ) -> Result<Vec<agents_store::ReceiptRecord>> {
        self.store
            .receipts()
            .list_namespace(namespace)
            .map_err(store_error)
    }

    /// One keyset page of distinct scope ids in a receipt
    /// namespace (see
    /// `ReceiptStore::list_namespace_scopes_batch`): fork
    /// journal reconciliation pages through scopes instead of
    /// loading every journal row at startup.
    pub fn list_receipt_namespace_scopes_batch(
        &self,
        namespace: &str,
        after_scope: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>> {
        self.store
            .receipts()
            .list_namespace_scopes_batch(namespace, after_scope, limit)
            .map_err(store_error)
    }

    /// Delete every receipt in one `(namespace, scope_id)`
    /// scope (agent deletion drops the agent's prompt
    /// receipts; see `ReceiptStore::delete_scope`).
    pub fn delete_receipt_scope(&self, namespace: &str, scope_id: &str) -> Result<usize> {
        self.store
            .receipts()
            .delete_scope(namespace, scope_id)
            .map_err(store_error)
    }

    /// Roll back a still-`admitted` receipt claim after a
    /// pre-handoff rejection, so the same key can retry.
    pub fn delete_admitted_receipt(
        &self,
        namespace: &str,
        scope_id: &str,
        key: &str,
    ) -> Result<bool> {
        self.store
            .receipts()
            .delete_admitted(namespace, scope_id, key)
            .map_err(store_error)
    }

    /// One batch of the completed-receipt retention sweep
    /// (see `ReceiptStore::sweep_completed_batch`): deletes
    /// up to `batch` completed receipts in `namespaces` older
    /// than `cutoff`.
    pub fn sweep_completed_receipts(
        &self,
        namespaces: &[&str],
        cutoff: &str,
        batch: usize,
    ) -> Result<usize> {
        self.store
            .receipts()
            .sweep_completed_batch(namespaces, cutoff, batch)
            .map_err(store_error)
    }
}

#[cfg(test)]
#[allow(deprecated)] // tests exercise the deprecated latent helpers as oracles
mod tests {
    use super::*;
    use crate::timeline::TimelineKind;
    use chrono::Utc;

    fn assistant(message_id: &str, text: &str, turn: &str) -> TimelineItem {
        TimelineItem::new(
            Some(turn.into()),
            TimelineKind::AssistantMessage {
                message_id: message_id.into(),
                text: text.into(),
            },
        )
    }

    #[test]
    fn item_entry_row_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let timeline = SqliteTimeline::open(dir.path()).unwrap();
        let stored = timeline
            .append_item("a1", &assistant("m1", "hello", "t1"))
            .unwrap();
        assert_eq!(stored.seq, 1);
        assert_eq!(stored.assistant_text(), Some("hello"));
        assert_eq!(stored.turn_id.as_deref(), Some("t1"));
        let loaded = timeline.load_items("a1").unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].seq, 1);
        let page = timeline.fetch_page("a1", 0, 10).unwrap();
        assert_eq!(page.len(), 1);
        let head = timeline.head("a1").unwrap().unwrap();
        assert_eq!(head.seq, 1);
        let head = timeline.retire_from("a1", 1, &[]).unwrap();
        assert_eq!(head.retirement_count, 1);
        assert!(timeline.load_items("a1").unwrap().is_empty());
    }

    #[test]
    fn append_returns_source_seq_for_folded_chunks() {
        // The orchestrator's mirror relies on this: each appended entry
        // consumes one source sequence even when it folds. Two assistant
        // chunks with the same message id return source seqs 2 and 3,
        // while the projected row keeps seqStart 2 with the merged text.
        let dir = tempfile::tempdir().unwrap();
        let timeline = SqliteTimeline::open(dir.path()).unwrap();
        let first = timeline
            .append_item("a1", &assistant("m1", "Hel", "t1"))
            .unwrap();
        assert_eq!(first.seq, 1);
        let second = timeline
            .append_item("a1", &assistant("m1", "lo", "t1"))
            .unwrap();
        assert_eq!(second.seq, 2);
        assert_eq!(second.assistant_text(), Some("lo"));
        let rows = timeline.load_items("a1").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].seq, 1);
        assert_eq!(rows[0].assistant_text(), Some("Hello"));
        let head = timeline.head("a1").unwrap().unwrap();
        assert_eq!(head.seq, 2);
        assert_eq!(head.size, 1);
    }

    #[test]
    fn append_item_seq_matches_append_item_and_marker_seq() {
        // Seq-only appends must assign exactly the sequences
        // the item-returning appends do — including folded
        // chunks (source seq still consumed), tool-call
        // updates, and the provider-switch marker — and
        // leave identical stored rows.
        let dir = tempfile::tempdir().unwrap();
        let timeline = SqliteTimeline::open(dir.path()).unwrap();
        let tool = |status: &str| {
            TimelineItem::new(
                Some("t1".into()),
                TimelineKind::ToolCall {
                    call_id: "c1".into(),
                    name: "bash".into(),
                    input: Some(json!({ "command": "ls" })),
                    status: Some(status.into()),
                    error: None,
                },
            )
        };
        let switch = TimelineItem::new(
            None,
            TimelineKind::ProviderSwitch {
                from_provider: "mock-a".into(),
                to_provider: "mock-b".into(),
                from_model: None,
                to_model: None,
                from_session_id: None,
                to_session_id: None,
                context: None,
            },
        );
        let items = [
            assistant("m1", "Hel", "t1"),
            assistant("m1", "lo", "t1"),
            tool("running"),
            tool("completed"),
        ];
        for (index, item) in items.iter().enumerate() {
            let seq_only = timeline.append_item_seq("seq-only", item).unwrap();
            let stored = timeline.append_item("item", item).unwrap();
            assert_eq!(seq_only, stored.seq, "item {index}");
            assert_eq!(seq_only, index as u64 + 1, "item {index}");
        }
        let marker_seq = timeline
            .commit_provider_switch_marker_seq("seq-only", &switch)
            .unwrap();
        let marker = timeline
            .commit_provider_switch_marker("item", &switch)
            .unwrap();
        assert_eq!(marker_seq, marker.seq);
        assert_eq!(marker_seq, 5);
        // Same call_id after the switch opens a new row on
        // both paths, with the same next source seq.
        let after = tool("completed");
        assert_eq!(
            timeline.append_item_seq("seq-only", &after).unwrap(),
            timeline.append_item("item", &after).unwrap().seq
        );
        assert_eq!(
            serde_json::to_string(&timeline.load_items("seq-only").unwrap()).unwrap(),
            serde_json::to_string(&timeline.load_items("item").unwrap()).unwrap()
        );
    }

    #[test]
    fn append_items_batch_fold_and_page_after_match_single_appends() {
        // One chunk transaction folds exactly like per-item
        // appends: assistant chunks merge, a tool-call update
        // merges within its provider segment, and the same
        // call_id after a provider switch opens a new row.
        // Stored seqs come back per entry for the mirror.
        let dir = tempfile::tempdir().unwrap();
        let timeline = SqliteTimeline::open(dir.path()).unwrap();
        let tool = |status: &str, command: &str| {
            TimelineItem::new(
                Some("t1".into()),
                TimelineKind::ToolCall {
                    call_id: "c1".into(),
                    name: "bash".into(),
                    input: Some(json!({ "command": command })),
                    status: Some(status.into()),
                    error: None,
                },
            )
        };
        let switch = TimelineItem::new(
            None,
            TimelineKind::ProviderSwitch {
                from_provider: "mock-a".into(),
                to_provider: "mock-b".into(),
                from_model: None,
                to_model: None,
                from_session_id: None,
                to_session_id: None,
                context: None,
            },
        );
        let items = vec![
            assistant("m1", "Hel", "t1"),
            assistant("m1", "lo", "t1"),
            tool("running", "ls"),
            tool("completed", "ls"),
            switch,
            tool("completed", "pwd"),
        ];
        // Empty chunk creates no scope.
        assert!(timeline.append_items("empty", &[]).unwrap().is_empty());
        assert!(timeline.head("empty").unwrap().is_none());

        let seqs = timeline.append_items("a1", &items).unwrap();
        assert_eq!(seqs, vec![1, 2, 3, 4, 5, 6]);
        let rows = timeline.load_items("a1").unwrap();
        assert_eq!(rows.len(), 4, "{rows:?}");
        assert_eq!(rows[0].seq, 1);
        assert_eq!(rows[0].assistant_text(), Some("Hello"));
        assert_eq!(rows[1].seq, 3);
        assert!(matches!(rows[2].kind, TimelineKind::ProviderSwitch { .. }));
        assert_eq!(rows[3].seq, 6);
        assert_eq!(rows[3].tool_call_id(), Some("c1"));

        // Forward pages walk the projected rows by cursor.
        let (page, cursor) = timeline.load_items_page_after("a1", None, 3).unwrap();
        assert_eq!(
            page.iter().map(|r| r.seq).collect::<Vec<_>>(),
            vec![1, 3, 5]
        );
        assert_eq!(cursor, Some(5));
        let (page, cursor) = timeline.load_items_page_after("a1", cursor, 3).unwrap();
        assert_eq!(page.iter().map(|r| r.seq).collect::<Vec<_>>(), vec![6]);
        assert_eq!(cursor, None);
        // Never-created timeline: empty final page.
        let (page, cursor) = timeline.load_items_page_after("missing", None, 3).unwrap();
        assert!(page.is_empty());
        assert_eq!(cursor, None);
    }

    #[test]
    fn ensure_migrates_jsonl_once() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let timeline_dir = home.join("timeline");
        std::fs::create_dir_all(&timeline_dir).unwrap();
        // Write a real agents-core JSONL file.
        let mut lines = String::new();
        for (seq, kind) in [
            (
                1,
                TimelineKind::UserMessage {
                    message_id: "m1".into(),
                    text: "do it".into(),
                    batch_id: None,
                },
            ),
            (
                2,
                TimelineKind::AssistantMessage {
                    message_id: "a1".into(),
                    text: "done".into(),
                },
            ),
        ] {
            let mut item = TimelineItem::new(Some("t1".into()), kind);
            item.seq = seq;
            lines.push_str(&serde_json::to_string(&item).unwrap());
            lines.push('\n');
        }
        std::fs::write(timeline_dir.join("agent-7.jsonl"), lines).unwrap();

        let ensured = ensure_sqlite_store(home).unwrap();
        assert!(ensured.created);
        assert_eq!(ensured.migrated.len(), 1);
        assert_eq!(ensured.migrated[0].agent_id, "agent-7");
        assert_eq!(ensured.migrated[0].rows_imported, 2);
        assert_eq!(ensured.migrated[0].next_seq, 3);

        let timeline = SqliteTimeline::from_store(ensured.store);
        let items = timeline.load_items("agent-7").unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].seq, 1);
        assert_eq!(items[1].seq, 2);
        assert_eq!(items[1].assistant_text(), Some("done"));
        // Appending continues the migrated sequence.
        let stored = timeline
            .append_item("agent-7", &assistant("a2", "more", "t2"))
            .unwrap();
        assert_eq!(stored.seq, 3);

        // Second ensure: database exists, no re-migration.
        let ensured = ensure_sqlite_store(home).unwrap();
        assert!(!ensured.created);
        assert!(ensured.migrated.is_empty());
        let timeline = SqliteTimeline::from_store(ensured.store);
        assert_eq!(timeline.load_items("agent-7").unwrap().len(), 3);
    }

    #[test]
    fn ensure_resumes_interrupted_jsonl_migration() {
        // Crash window: agents-core.db was created and the pending
        // marker written, but migration never completed. The
        // next ensure must import despite the database existing,
        // then clear the marker so it never re-imports over
        // SQLite-only rows.
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let timeline_dir = home.join("timeline");
        std::fs::create_dir_all(&timeline_dir).unwrap();
        let mut item = TimelineItem::new(
            Some("t1".into()),
            TimelineKind::UserMessage {
                message_id: "m1".into(),
                text: "do it".into(),
                batch_id: None,
            },
        );
        item.seq = 1;
        std::fs::write(
            timeline_dir.join("agent-9.jsonl"),
            format!("{}\n", serde_json::to_string(&item).unwrap()),
        )
        .unwrap();
        // Partial first start: database exists, marker pending,
        // nothing imported.
        drop(open_sqlite_store(home).unwrap());
        std::fs::write(jsonl_migration_marker(home), "pending\n").unwrap();

        let ensured = ensure_sqlite_store(home).unwrap();
        assert!(!ensured.created);
        assert_eq!(ensured.migrated.len(), 1);
        assert_eq!(ensured.migrated[0].agent_id, "agent-9");
        assert!(!jsonl_migration_marker(home).exists());
        let timeline = SqliteTimeline::from_store(ensured.store);
        assert_eq!(timeline.load_items("agent-9").unwrap().len(), 1);
        timeline
            .append_item("agent-9", &assistant("a2", "more", "t2"))
            .unwrap();

        // Marker cleared: later ensures never re-import.
        let ensured = ensure_sqlite_store(home).unwrap();
        assert!(ensured.migrated.is_empty());
        let timeline = SqliteTimeline::from_store(ensured.store);
        assert_eq!(timeline.load_items("agent-9").unwrap().len(), 2);
    }

    #[test]
    fn ensure_treats_zero_byte_db_as_fresh_for_jsonl_migration() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path();
        let timeline_dir = home.join("timeline");
        std::fs::create_dir_all(&timeline_dir).unwrap();
        let mut item = TimelineItem::new(
            Some("t1".into()),
            TimelineKind::UserMessage {
                message_id: "m1".into(),
                text: "do it".into(),
                batch_id: None,
            },
        );
        item.seq = 1;
        std::fs::write(
            timeline_dir.join("agent-5.jsonl"),
            format!("{}\n", serde_json::to_string(&item).unwrap()),
        )
        .unwrap();
        // Zero-byte database left by a crashed first start:
        // exists, but holds nothing and was never migrated.
        std::fs::write(home.join(agents_store::AGENTS_DB_FILE), b"").unwrap();

        let ensured = ensure_sqlite_store(home).unwrap();
        assert!(ensured.created);
        assert_eq!(ensured.migrated.len(), 1);
        assert_eq!(ensured.migrated[0].agent_id, "agent-5");
        assert_eq!(ensured.migrated[0].rows_imported, 1);
        let timeline = SqliteTimeline::from_store(ensured.store);
        assert_eq!(timeline.load_items("agent-5").unwrap().len(), 1);
    }

    #[test]
    fn queued_message_conversion_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let store = open_sqlite_store(dir.path()).unwrap();
        let switch = ProviderSwitch {
            target_provider: "codex".into(),
            model: Some("gpt-x".into()),
            mode_id: Some("plan".into()),
            thinking_option_id: Some("high".into()),
        };
        let message = QueuedMessage {
            message_id: "qm1".into(),
            text: "steer me".into(),
            sender: MessageSenderKind::Agent,
            behavior: ActiveTurnBehavior::Steer,
            seq: 0,
            provider_switch: Some(switch.clone()),
            dispatching: false,
            has_receipt: false,
        };
        let input = queued_message_to_enqueue_input(&message, "agent-1", &Utc::now().to_rfc3339());
        // Persisted as an object with targetProvider + settings.
        assert_eq!(
            input.provider_switch.as_ref().unwrap()["targetProvider"],
            "codex"
        );
        assert_eq!(input.provider_switch.as_ref().unwrap()["modeId"], "plan");
        let persisted = match store.enqueue(input).unwrap() {
            agents_store::EnqueueStoreResult::Inserted(m) => m,
            other => panic!("{other:?}"),
        };
        assert_eq!(persisted.seq, 1);
        let back = persisted_to_queued(&persisted).unwrap();
        assert_eq!(back.message_id, "qm1");
        assert_eq!(&*back.text, "steer me");
        assert_eq!(back.sender, MessageSenderKind::Agent);
        assert_eq!(back.behavior, ActiveTurnBehavior::Steer);
        assert_eq!(back.provider_switch, Some(switch));
        assert_eq!(back.seq, 1);
        assert!(!back.dispatching);

        // The fingerprint covers the switch: same id + text with a
        // different switch is a different fingerprint (conflict),
        // not an idempotent retry.
        let mut other = message.clone();
        other.provider_switch = Some(ProviderSwitch::new("pi"));
        assert_ne!(queue_fingerprint(&message), queue_fingerprint(&other));
        assert_eq!(queue_fingerprint(&message), queue_fingerprint(&message));
        // SHA-256 hex: fixed 64 chars however large the text, and
        // sender/behavior/has_receipt are covered, not just
        // id/text/switch.
        let fingerprint = queue_fingerprint(&message);
        assert_eq!(fingerprint.len(), 64);
        assert!(fingerprint.bytes().all(|b| b.is_ascii_hexdigit()));
        let mut large = message.clone();
        large.text = "x".repeat(1_000_000).into();
        assert_eq!(queue_fingerprint(&large).len(), 64);
        let mut variant = message.clone();
        variant.sender = MessageSenderKind::Human;
        assert_ne!(fingerprint, queue_fingerprint(&variant));
        variant = message.clone();
        variant.behavior = ActiveTurnBehavior::Queue;
        assert_ne!(fingerprint, queue_fingerprint(&variant));
        variant = message.clone();
        variant.has_receipt = true;
        assert_ne!(fingerprint, queue_fingerprint(&variant));

        // Legacy bare-string persisted form still reads.
        let mut legacy = persisted.clone();
        legacy.provider_switch = Some(Value::String("codex".into()));
        assert_eq!(
            persisted_to_queued(&legacy).unwrap().provider_switch,
            Some(ProviderSwitch::new("codex"))
        );
    }

    #[test]
    fn sync_queue_rows_unchanged_skips_and_legacy_fingerprint_rewrites_once() {
        let dir = tempfile::tempdir().unwrap();
        let timeline = SqliteTimeline::open(dir.path()).unwrap();
        let mut message = QueuedMessage {
            message_id: "m1".into(),
            text: "x".repeat(100_000).into(),
            sender: MessageSenderKind::Human,
            behavior: ActiveTurnBehavior::Queue,
            seq: 42,
            provider_switch: None,
            dispatching: true,
            has_receipt: false,
        };
        let row = QueuedPersistRow::from_message(&message);
        // Descriptor derivation agrees with the from-scratch
        // fingerprint, and seq/dispatching do not affect it.
        assert_eq!(row.store_fingerprint, queue_fingerprint(&message));
        message.seq = 1;
        message.dispatching = false;
        assert_eq!(row.store_fingerprint, queue_fingerprint(&message));
        // The enqueue input shares the text allocation.
        let input = queued_persist_row_to_enqueue_input(&row, "agent-1", "now", false);
        assert!(std::sync::Arc::ptr_eq(&input.text, &row.text));

        timeline
            .sync_queue_rows("agent-1", std::slice::from_ref(&row), false)
            .unwrap();
        let persisted = timeline
            .store
            .queue_store()
            .list_by_recipient("agent-1")
            .unwrap();
        assert_eq!(persisted.len(), 1);
        assert_eq!(
            persisted[0].fingerprint.as_deref(),
            Some(row.store_fingerprint.as_str())
        );
        let (seq, enqueued_at) = (persisted[0].seq, persisted[0].enqueued_at.clone());

        // Count row UPDATEs from here: an unchanged sync must
        // write nothing, a legacy fingerprint must rewrite the
        // row exactly once, and the next sync must skip again.
        timeline
            .store
            .queue_store()
            .connection()
            .execute_batch(
                "CREATE TABLE queue_update_counter (n INTEGER NOT NULL); \
                 INSERT INTO queue_update_counter VALUES (0); \
                 CREATE TRIGGER count_queue_updates AFTER UPDATE \
                 ON agent_message_queue_items BEGIN \
                   UPDATE queue_update_counter SET n = n + 1; \
                 END;",
            )
            .unwrap();
        let updates = |timeline: &SqliteTimeline| -> i64 {
            timeline
                .store
                .queue_store()
                .connection()
                .query_row("SELECT n FROM queue_update_counter", [], |row| row.get(0))
                .unwrap()
        };
        timeline
            .sync_queue_rows("agent-1", std::slice::from_ref(&row), false)
            .unwrap();
        assert_eq!(updates(&timeline), 0, "unchanged row must be skipped");

        timeline
            .store
            .queue_store()
            .connection()
            .execute(
                "UPDATE agent_message_queue_items SET fingerprint_json = '\"legacy\"'",
                [],
            )
            .unwrap();
        // The manual legacy stamp itself fired the trigger.
        let baseline = updates(&timeline);
        timeline
            .sync_queue_rows("agent-1", std::slice::from_ref(&row), false)
            .unwrap();
        assert_eq!(updates(&timeline), baseline + 1, "legacy row rewrites once");
        timeline
            .sync_queue_rows("agent-1", std::slice::from_ref(&row), false)
            .unwrap();
        assert_eq!(updates(&timeline), baseline + 1, "rewritten row then skips");
        let persisted = timeline
            .store
            .queue_store()
            .list_by_recipient("agent-1")
            .unwrap();
        assert_eq!(persisted[0].seq, seq);
        assert_eq!(persisted[0].enqueued_at, enqueued_at);
        assert_eq!(
            persisted[0].fingerprint.as_deref(),
            Some(row.store_fingerprint.as_str())
        );
        assert_eq!(persisted[0].text.len(), 100_000);
    }

    #[test]
    fn load_queues_groups_sorted_rows_preserving_order_and_held() {
        let dir = tempfile::tempdir().unwrap();
        let timeline = SqliteTimeline::open(dir.path()).unwrap();
        let queued = |id: &str| QueuedMessage {
            message_id: id.into(),
            text: format!("text {id}").into(),
            sender: MessageSenderKind::Human,
            behavior: ActiveTurnBehavior::Queue,
            seq: 0,
            provider_switch: None,
            dispatching: false,
            has_receipt: false,
        };
        // Insert recipients out of order; rows come back sorted
        // by recipient, then seq, and grouping must preserve
        // both orders plus each group's held flag.
        timeline
            .sync_queue("agent-c", &[queued("c1")], false)
            .unwrap();
        timeline
            .sync_queue("agent-a", &[queued("a1"), queued("a2"), queued("a3")], true)
            .unwrap();
        timeline
            .sync_queue("agent-b", &[queued("b1"), queued("b2")], false)
            .unwrap();
        let grouped = timeline.load_queues().unwrap();
        let summary: Vec<(&str, Vec<&str>, bool)> = grouped
            .iter()
            .map(|(id, items, held)| {
                (
                    id.as_str(),
                    items.iter().map(|i| i.message_id.as_str()).collect(),
                    *held,
                )
            })
            .collect();
        assert_eq!(
            summary,
            vec![
                ("agent-a", vec!["a1", "a2", "a3"], true),
                ("agent-b", vec!["b1", "b2"], false),
                ("agent-c", vec!["c1"], false),
            ]
        );
    }

    #[test]
    fn load_queue_stamps_and_corrupt_recipient_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let timeline = SqliteTimeline::open(dir.path()).unwrap();
        let queued = |id: &str| QueuedMessage {
            message_id: id.into(),
            text: format!("text {id}").into(),
            sender: MessageSenderKind::Human,
            behavior: ActiveTurnBehavior::Queue,
            seq: 0,
            provider_switch: None,
            dispatching: false,
            has_receipt: false,
        };
        timeline
            .sync_queue("agent-a", &[queued("a1")], true)
            .unwrap();
        timeline
            .sync_queue("agent-b", &[queued("b1")], false)
            .unwrap();
        // Corrupt only agent-b's row past deserialization.
        timeline
            .store
            .queue_store()
            .connection()
            .execute(
                "UPDATE agent_message_queue_items SET provider_switch_json = '123' \
                 WHERE recipient_id = 'agent-b'",
                [],
            )
            .unwrap();
        let recipients = timeline.queue_recipients().unwrap();
        assert_eq!(
            recipients
                .iter()
                .map(|r| (r.recipient_id.as_str(), r.row_count))
                .collect::<Vec<_>>(),
            vec![("agent-a", 1), ("agent-b", 1)],
            "light list enumerates both without loading payloads"
        );
        let loaded = timeline.load_queue("agent-a").unwrap();
        assert!(loaded.held);
        assert_eq!(loaded.items.len(), 1);
        assert_eq!(loaded.stamps.len(), 1);
        assert!(loaded.stamps[0].held);
        assert!(!loaded.stamps[0].dispatching);
        assert!(loaded.stamps[0].fingerprint.is_some());
        assert!(
            timeline.load_queue("agent-b").is_err(),
            "corrupt row errors only its own recipient's load"
        );
    }

    #[test]
    fn unknown_row_type_skipped_in_typed_fetch_kept_on_wire() {
        let dir = tempfile::tempdir().unwrap();
        let timeline = SqliteTimeline::open(dir.path()).unwrap();
        timeline
            .append_item("a1", &assistant("m1", "before", "t1"))
            .unwrap();
        // A newer writer's row kind, stored opaquely.
        timeline
            .store
            .append(
                "a1",
                &[TimelineEntry {
                    item: json!({"type": "future_kind", "payload": 1}),
                    provider: None,
                    timestamp: Some("2026-12-16T00:00:00Z".into()),
                    turn_id: None,
                    provider_message_id: None,
                    provider_prompt_text: None,
                    rejected: false,
                    turn_metrics: None,
                }],
            )
            .unwrap();
        timeline
            .append_item("a1", &assistant("m2", "after", "t1"))
            .unwrap();
        // Typed reads skip the unknown row, keep the rest.
        let loaded = timeline.load_items("a1").unwrap();
        assert_eq!(loaded.iter().map(|r| r.seq).collect::<Vec<_>>(), vec![1, 3]);
        let page = timeline.fetch_page("a1", 0, 10).unwrap();
        assert_eq!(page.iter().map(|r| r.seq).collect::<Vec<_>>(), vec![1, 3]);
        // The wire page preserves the raw unknown row; only the
        // derived typed `items` omit it.
        let wire = timeline
            .fetch_wire("a1", json!({"direction": "tail", "limit": 10}))
            .unwrap()
            .unwrap();
        assert_eq!(wire["rows"].as_array().unwrap().len(), 3);
        assert_eq!(wire["items"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn unknown_type_warnings_sanitize_and_aggregate() {
        // Mirror the JSONL loader: first row warns with a
        // sanitized, capped type; the rest only count into
        // one summary. A hostile type must not forge log
        // lines (ESC/CR/newline) or echo unbounded.
        let mut warnings = UnknownTypeWarnings::default();
        let hostile = format!("evil\u{1b}]8;;x\u{7}\r\n{}", "x".repeat(100_000));
        let first = warnings.observe(&hostile).expect("first warns");
        assert!(!first.contains('\u{1b}'), "{first}");
        assert!(!first.contains('\r') && !first.contains('\n'), "{first}");
        assert!(first.contains("\\x1b"), "{first}");
        assert!(first.len() < 700, "warning unbounded: {}", first.len());
        assert!(warnings.observe("future_kind").is_none());
        assert!(warnings.observe("other_kind").is_none());
        assert_eq!(
            warnings.summary().as_deref(),
            Some("warning: skipped 3 timeline rows with unknown types")
        );
        // One unknown row: first warning only, no summary.
        let mut single = UnknownTypeWarnings::default();
        assert!(single.observe("future_kind").is_some());
        assert!(single.summary().is_none());
        // None: silence.
        assert!(UnknownTypeWarnings::default().summary().is_none());
    }

    #[test]
    fn rewind_cut_and_tail_items_targeted() {
        let dir = tempfile::tempdir().unwrap();
        let timeline = SqliteTimeline::open(dir.path()).unwrap();
        let user = |id: &str, text: &str| {
            TimelineItem::new(
                Some("t1".into()),
                TimelineKind::UserMessage {
                    message_id: id.into(),
                    text: text.into(),
                    batch_id: None,
                },
            )
        };
        timeline.append_item("a1", &user("m1", "first")).unwrap();
        timeline
            .append_item("a1", &assistant("a1", "hi", "t1"))
            .unwrap();
        // Unknown foreign row between typed rows.
        timeline
            .store
            .append(
                "a1",
                &[TimelineEntry {
                    item: json!({"type": "future_kind", "payload": 1}),
                    provider: None,
                    timestamp: Some("2026-12-16T00:00:00Z".into()),
                    turn_id: None,
                    provider_message_id: None,
                    provider_prompt_text: None,
                    rejected: false,
                    turn_metrics: None,
                }],
            )
            .unwrap();
        timeline.append_item("a1", &user("m2", "second")).unwrap();
        timeline
            .append_item("a1", &user("m1", "duplicate"))
            .unwrap();

        // First duplicate wins; removed counts typed rows only
        // (the unknown row is not one).
        let cut = timeline.rewind_cut("a1", "m1").unwrap().unwrap();
        assert_eq!(cut.cut_seq, 1);
        assert_eq!(cut.text, "first");
        assert_eq!((cut.ordinal, cut.removed), (0, 4));
        let cut = timeline.rewind_cut("a1", "m2").unwrap().unwrap();
        assert_eq!((cut.cut_seq, cut.ordinal, cut.removed), (4, 1, 2));
        // Non-user / unknown / missing timeline: None, and the
        // EXISTS check agrees.
        assert!(timeline.rewind_cut("a1", "a1").unwrap().is_none());
        assert!(timeline.rewind_cut("a1", "nope").unwrap().is_none());
        assert!(timeline.rewind_cut("missing", "m1").unwrap().is_none());
        assert!(timeline.has_active_from("a1", 5).unwrap());
        assert!(!timeline.has_active_from("a1", 6).unwrap());
        assert!(!timeline.has_active_from("missing", 1).unwrap());
        // Tail pages past the unknown row: the newest 2 typed
        // rows are seq 4 and 5; the newest 3 reach seq 2.
        let seqs = |rows: &[TimelineItem]| rows.iter().map(|r| r.seq).collect::<Vec<_>>();
        assert_eq!(
            seqs(&timeline.load_tail_items("a1", 2).unwrap()),
            vec![4, 5]
        );
        assert_eq!(
            seqs(&timeline.load_tail_items("a1", 3).unwrap()),
            vec![2, 4, 5]
        );
        assert_eq!(
            seqs(&timeline.load_tail_items("a1", 100).unwrap()),
            vec![1, 2, 4, 5]
        );
        assert!(timeline.load_tail_items("missing", 3).unwrap().is_empty());
    }

    #[test]
    fn provider_switch_marker_store_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let timeline = SqliteTimeline::open(dir.path()).unwrap();
        timeline
            .append_item("a1", &assistant("m1", "hello", "t1"))
            .unwrap();
        let marker = TimelineItem::new(
            None,
            TimelineKind::ProviderSwitch {
                from_provider: "mock-a".into(),
                to_provider: "mock-b".into(),
                from_model: Some("a-1".into()),
                to_model: None,
                from_session_id: Some("sess-a".into()),
                to_session_id: Some("sess-b".into()),
                context: Some(json!({"includedItems": 1, "truncated": false})),
            },
        );
        let stored = timeline
            .commit_provider_switch_marker("a1", &marker)
            .unwrap();
        assert_eq!(stored.seq, 2);
        let loaded = timeline.load_items("a1").unwrap();
        assert_eq!(loaded.len(), 2);
        assert!(matches!(
            &loaded[1].kind,
            TimelineKind::ProviderSwitch {
                from_provider,
                to_provider,
                from_model,
                to_model: None,
                context,
                ..
            } if from_provider == "mock-a"
                && to_provider == "mock-b"
                && from_model.as_deref() == Some("a-1")
                && context.as_ref().unwrap()["includedItems"] == 1
        ));
        // The marker opens the new provider segment in the head.
        let head = timeline.head("a1").unwrap().unwrap();
        assert_eq!(head.active_segment_start_seq, 2);
        assert_eq!(head.provider_switch, None);
    }
}
