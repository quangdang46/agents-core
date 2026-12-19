//! Tasks and the per-agent message queue.
//!
//! Port from the TS daemon:
//! * agent message queue — `packages/server/src/server/agent/agent-messages/`
//!   and `docs/agent-lifecycle.md` ("The queue track"): one ordered queue
//!   per recipient, behaviours `queue` / `steer` / `interrupt`, Stop holds
//!   (never drops) queued messages, max 100 messages, a message is saved
//!   before its receipt is sent, `messageId` dedupe/conflict.

use crate::error::{AgentsError, Result};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::Arc;

/// Max queued messages per recipient (see `docs/agent-lifecycle.md`).
pub const MAX_QUEUE_DEPTH: usize = 100;

/// Aggregate serialized-byte cap per recipient queue. Derived
/// from the daemon's 64 MiB per-connection outbound budget: a
/// whole-queue snapshot fan-out/list frame must fit that budget
/// with headroom for the envelope and other queued frames, so
/// admission stops at half of it (32 MiB). The depth cap alone
/// allowed 100 arbitrarily large prompts. Restored queues over
/// the cap are grandfathered (never dropped); only new admissions
/// are refused until the queue drains below the cap, and an
/// idempotent retry of an already-queued message still acks.
pub const MAX_QUEUE_BYTES: usize = 32 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Message queue
// ---------------------------------------------------------------------------

/// How a message is delivered relative to a running turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActiveTurnBehavior {
    /// Wait for the running/starting turn to settle, then deliver.
    Queue,
    /// Enter the running turn without cutting it (falls back to `Queue`
    /// when the provider cannot steer).
    Steer,
    /// Replace the running turn.
    Interrupt,
}

impl ActiveTurnBehavior {
    /// Wire name (`queue` / `steer` / `interrupt`).
    pub fn as_str(self) -> &'static str {
        match self {
            ActiveTurnBehavior::Queue => "queue",
            ActiveTurnBehavior::Steer => "steer",
            ActiveTurnBehavior::Interrupt => "interrupt",
        }
    }
}

/// Who sent the message (decides the default behaviour; see
/// `docs/agent-lifecycle.md`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MessageSenderKind {
    /// Sent by another agent (default `steer`).
    Agent,
    /// Sent by a person / CLI / plugin / Hub (default `interrupt`).
    Human,
    /// System (finish notification, change-request update…).
    System,
}

impl MessageSenderKind {
    /// Wire name (`agent` / `human` / `system`).
    pub fn as_str(self) -> &'static str {
        match self {
            MessageSenderKind::Agent => "agent",
            MessageSenderKind::Human => "human",
            MessageSenderKind::System => "system",
        }
    }

    pub fn default_behavior(self) -> ActiveTurnBehavior {
        match self {
            MessageSenderKind::Agent => ActiveTurnBehavior::Steer,
            MessageSenderKind::Human => ActiveTurnBehavior::Interrupt,
            MessageSenderKind::System => ActiveTurnBehavior::Queue,
        }
    }
}

/// A provider switch staged on a queued message: the target provider
/// plus the session settings to apply on it. Settings are
/// provider-specific, so an absent field means "drop the current
/// provider's value", never "carry it across".
///
/// Persisted as an object (`{"targetProvider": …, "model": …}`); the
/// reader also accepts the legacy bare-string form (`"codex"`), which
/// is how the divider was first stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSwitch {
    pub target_provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_option_id: Option<String>,
}

impl ProviderSwitch {
    pub fn new(target_provider: impl Into<String>) -> Self {
        ProviderSwitch {
            target_provider: target_provider.into(),
            model: None,
            mode_id: None,
            thinking_option_id: None,
        }
    }
}

impl<'de> Deserialize<'de> for ProviderSwitch {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct ProviderSwitchObject {
            #[serde(alias = "provider")]
            target_provider: String,
            #[serde(default)]
            model: Option<String>,
            #[serde(default)]
            mode_id: Option<String>,
            #[serde(default)]
            thinking_option_id: Option<String>,
        }
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum ProviderSwitchWire {
            // COMPAT(provider-switch-string): added in v0.1 (Rust
            // port), remove after 2027-06-01. Rows persisted before
            // the switch carried settings stored the bare target id.
            Target(String),
            Object(ProviderSwitchObject),
        }
        Ok(match ProviderSwitchWire::deserialize(deserializer)? {
            ProviderSwitchWire::Target(target_provider) => ProviderSwitch::new(target_provider),
            ProviderSwitchWire::Object(object) => ProviderSwitch {
                target_provider: object.target_provider,
                model: object.model,
                mode_id: object.mode_id,
                thinking_option_id: object.thinking_option_id,
            },
        })
    }
}

/// Session settings for a provider switch, without the target.
/// Absent fields drop the current provider's value (see
/// [`ProviderSwitch`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSwitchSettings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_option_id: Option<String>,
}

impl ProviderSwitchSettings {
    pub fn into_switch(self, target_provider: impl Into<String>) -> ProviderSwitch {
        ProviderSwitch {
            target_provider: target_provider.into(),
            model: self.model,
            mode_id: self.mode_id,
            thinking_option_id: self.thinking_option_id,
        }
    }
}

/// How a provider switch is admitted to the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProviderSwitchBehavior {
    /// Append behind everything already queued.
    Queue,
    /// Insert right behind the items queued for the current
    /// provider (ahead of any staged switch and what follows it),
    /// so current-provider items dispatch first and the switch
    /// does not wait behind target-provider items.
    Direct,
}

/// One queued message.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueuedMessage {
    /// Client-supplied idempotency key; retries with the same id are
    /// acknowledged again, a different payload under the same id conflicts.
    pub message_id: String,
    /// Prompt text, shared (`Arc`) so queue snapshots, persist
    /// rows, and store inputs clone a pointer, never the bytes:
    /// a queue can hold 32 MiB of text and every mutation used to
    /// copy all of it on the way to the durable mirror.
    #[serde(
        serialize_with = "serialize_arc_str",
        deserialize_with = "deserialize_arc_str"
    )]
    pub text: Arc<str>,
    pub sender: MessageSenderKind,
    pub behavior: ActiveTurnBehavior,
    /// Monotonic sequence within the recipient's queue.
    pub seq: u64,
    /// A provider switch staged on this message. The message is the
    /// queue divider: it shares a prompt with nothing, items ahead
    /// of it go to the current provider, it and what follows go to
    /// the target.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_switch: Option<ProviderSwitch>,
    /// Set while the message is being dispatched to the provider.
    #[serde(default)]
    pub dispatching: bool,
    /// A durable idempotency receipt (`agent_request_receipts`)
    /// was claimed for this message id; dispatch transitions it
    /// `admitted -> dispatching -> completed`. Messages without a
    /// client-supplied id carry no receipt.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_receipt: bool,
}

fn serialized_message_bytes(message: &QueuedMessage) -> usize {
    // Capped counting measure, exact at or under the queue
    // byte cap (the descriptor's cached total and the
    // admission check need the exact figure there) and the
    // `cap + 1` sentinel past it: serialize-to-measure
    // allocated a full copy of a message that may be far
    // over the cap just to refuse it. A restored
    // grandfathered over-cap row therefore charges the
    // sentinel — already over the cap, so admission still
    // refuses and only the reported total understates.
    crate::provider::serialized_len_capped(message, MAX_QUEUE_BYTES)
}

fn serialize_arc_str<S>(text: &Arc<str>, serializer: S) -> std::result::Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    serializer.serialize_str(text)
}

fn deserialize_arc_str<'de, D>(deserializer: D) -> std::result::Result<Arc<str>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    // `Arc<str>` deserialize needs serde's `rc` feature; reading
    // through `String` keeps the wire form identical without it.
    String::deserialize(deserializer).map(Arc::from)
}

/// SHA-256 of the prompt text, computed once when a row enters
/// the queue (admit / restore / reinsert) and cached in its
/// descriptor. Every later fingerprint — the process-local
/// persist-skip hash and the durable store fingerprint — derives
/// from this digest plus the row's small fields, so persisting
/// is O(rows), never O(text bytes).
pub(crate) fn queue_text_digest(text: &str) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(text.as_bytes()).into()
}

/// Durable store fingerprint for one row, derived in O(1) in the
/// text size from its cached [`queue_text_digest`]: SHA-256 hex
/// over (id, text digest, staged switch, sender, behavior,
/// has_receipt) — every core-owned field the queue mirror
/// persists, so the store-level diff-sync can treat fingerprint
/// equality as "core-owned columns unchanged" and skip the row.
/// `seq` and `dispatching` are excluded on purpose: the mirror
/// derives row order from queue order (allocating its own seqs)
/// and always lands desired rows `state='queued'`, so neither
/// value is durable state a sync must chase.
///
/// Rows written before this digest-derived form carry a legacy
/// fingerprint (serde tuple embedding the full text) that never
/// matches: the first diff-sync after upgrade treats each as
/// changed and rewrites it once (seq/enqueued_at/unowned columns
/// preserved); a direct re-enqueue against a legacy row conflicts
/// instead of duplicating, which is the pre-existing
/// fingerprint-mismatch rule.
pub(crate) fn queue_store_fingerprint(
    message_id: &str,
    text_digest: &[u8; 32],
    provider_switch: Option<&ProviderSwitch>,
    sender: MessageSenderKind,
    behavior: ActiveTurnBehavior,
    has_receipt: bool,
) -> String {
    use sha2::{Digest, Sha256};
    fn field(hasher: &mut Sha256, bytes: &[u8]) {
        hasher.update((bytes.len() as u64).to_le_bytes());
        hasher.update(bytes);
    }
    fn opt_field(hasher: &mut Sha256, value: Option<&str>) {
        match value {
            None => hasher.update([0u8]),
            Some(value) => {
                hasher.update([1u8]);
                field(hasher, value.as_bytes());
            }
        }
    }
    let mut hasher = Sha256::new();
    hasher.update(b"agents-core queue fingerprint v2\0");
    field(&mut hasher, message_id.as_bytes());
    hasher.update(text_digest);
    match provider_switch {
        None => hasher.update([0u8]),
        Some(switch) => {
            hasher.update([1u8]);
            field(&mut hasher, switch.target_provider.as_bytes());
            opt_field(&mut hasher, switch.model.as_deref());
            opt_field(&mut hasher, switch.mode_id.as_deref());
            opt_field(&mut hasher, switch.thinking_option_id.as_deref());
        }
    }
    field(&mut hasher, sender.as_str().as_bytes());
    field(&mut hasher, behavior.as_str().as_bytes());
    hasher.update([u8::from(has_receipt)]);
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Per-entry cached descriptor: everything a persist or an
/// admission check needs about a queued row without touching its
/// text bytes again. Built once when the row enters the queue;
/// the only in-queue mutations (`seq` renumber, `dispatching`,
/// `behavior`) adjust `serialized_bytes` by the exact delta of
/// the changed field's JSON form, and `behavior` additionally
/// refreshes `store_fingerprint` from the cached digest. Text,
/// id, sender, switch, and receipt flag never change in-queue,
/// so `text_digest` stays valid for the row's whole stay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QueueEntryDescriptor {
    serialized_bytes: usize,
    text_digest: [u8; 32],
    store_fingerprint: String,
}

impl QueueEntryDescriptor {
    pub(crate) fn for_message(message: &QueuedMessage) -> Self {
        let text_digest = queue_text_digest(&message.text);
        QueueEntryDescriptor {
            serialized_bytes: serialized_message_bytes(message),
            store_fingerprint: queue_store_fingerprint(
                &message.message_id,
                &text_digest,
                message.provider_switch.as_ref(),
                message.sender,
                message.behavior,
                message.has_receipt,
            ),
            text_digest,
        }
    }

    fn refresh_store_fingerprint(&mut self, message: &QueuedMessage) {
        self.store_fingerprint = queue_store_fingerprint(
            &message.message_id,
            &self.text_digest,
            message.provider_switch.as_ref(),
            message.sender,
            message.behavior,
            message.has_receipt,
        );
    }

    /// Adjust the cached serialized size by a field-length delta
    /// (may be negative); returns the delta for the queue total.
    fn adjust_serialized(&mut self, delta: i64) -> i64 {
        self.serialized_bytes = apply_byte_delta(self.serialized_bytes, delta);
        delta
    }
}

fn apply_byte_delta(total: usize, delta: i64) -> usize {
    if delta >= 0 {
        total.saturating_add(delta as usize)
    } else {
        total.saturating_sub(delta.unsigned_abs() as usize)
    }
}

fn decimal_len(mut value: u64) -> i64 {
    let mut len = 1i64;
    while value >= 10 {
        value /= 10;
        len += 1;
    }
    len
}

/// One row of a persist snapshot: the light descriptor fields
/// plus the shared text pointer. Building a snapshot clones no
/// text bytes; the store encodes a row's text only when the
/// diff-sync decides that row is new or changed.
#[derive(Debug, Clone)]
pub(crate) struct QueuedPersistRow {
    pub(crate) message_id: String,
    pub(crate) text: Arc<str>,
    pub(crate) sender: MessageSenderKind,
    pub(crate) behavior: ActiveTurnBehavior,
    pub(crate) provider_switch: Option<ProviderSwitch>,
    pub(crate) has_receipt: bool,
    pub(crate) text_digest: [u8; 32],
    pub(crate) store_fingerprint: String,
}

impl QueuedPersistRow {
    /// Snapshot row for a message that is not in a queue (no
    /// cached descriptor): digest + fingerprint computed here,
    /// once, instead of per persist.
    pub(crate) fn from_message(message: &QueuedMessage) -> Self {
        // Digest + fingerprint only: no serialized-bytes pass
        // over the text (that is the queue entry's descriptor).
        let text_digest = queue_text_digest(&message.text);
        QueuedPersistRow {
            message_id: message.message_id.clone(),
            text: message.text.clone(),
            sender: message.sender,
            behavior: message.behavior,
            provider_switch: message.provider_switch.clone(),
            has_receipt: message.has_receipt,
            store_fingerprint: queue_store_fingerprint(
                &message.message_id,
                &text_digest,
                message.provider_switch.as_ref(),
                message.sender,
                message.behavior,
                message.has_receipt,
            ),
            text_digest,
        }
    }
}

fn hash_persist_row(
    hasher: &mut std::collections::hash_map::DefaultHasher,
    message_id: &str,
    text_digest: &[u8; 32],
    sender: MessageSenderKind,
    behavior: ActiveTurnBehavior,
    provider_switch: Option<&ProviderSwitch>,
    has_receipt: bool,
) {
    use std::hash::Hash;
    message_id.hash(hasher);
    text_digest.hash(hasher);
    sender.as_str().hash(hasher);
    behavior.as_str().hash(hasher);
    match provider_switch {
        None => false.hash(hasher),
        Some(switch) => {
            true.hash(hasher);
            switch.target_provider.hash(hasher);
            switch.model.hash(hasher);
            switch.mode_id.hash(hasher);
            switch.thinking_option_id.hash(hasher);
        }
    }
    has_receipt.hash(hasher);
}

/// Fingerprint of a persist snapshot + held flag for the
/// persist-skip check. O(rows) over cached text digests, never
/// O(text bytes). `seq`/`dispatching` are excluded (see
/// [`queue_store_fingerprint`]): queue order is hashed by
/// iteration order, and a dispatching flip or a seq renumber
/// alone leaves the durable mirror already correct, so it must
/// not force a whole-queue sync. Process-local only (never
/// persisted), so the std hasher's fixed keys are fine.
pub(crate) fn queue_persist_fingerprint(rows: &[QueuedPersistRow], held: bool) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    held.hash(&mut hasher);
    rows.len().hash(&mut hasher);
    for row in rows {
        hash_persist_row(
            &mut hasher,
            &row.message_id,
            &row.text_digest,
            row.sender,
            row.behavior,
            row.provider_switch.as_ref(),
            row.has_receipt,
        );
    }
    hasher.finish()
}

#[derive(Debug)]
struct QueueEntry {
    message: QueuedMessage,
    descriptor: QueueEntryDescriptor,
}

impl QueueEntry {
    fn new(message: QueuedMessage) -> Self {
        let descriptor = QueueEntryDescriptor::for_message(&message);
        QueueEntry {
            message,
            descriptor,
        }
    }

    fn persist_row(&self) -> QueuedPersistRow {
        QueuedPersistRow {
            message_id: self.message.message_id.clone(),
            text: self.message.text.clone(),
            sender: self.message.sender,
            behavior: self.message.behavior,
            provider_switch: self.message.provider_switch.clone(),
            has_receipt: self.message.has_receipt,
            text_digest: self.descriptor.text_digest,
            store_fingerprint: self.descriptor.store_fingerprint.clone(),
        }
    }
}

/// One recipient's ordered queue. Each entry carries its
/// cached [`QueueEntryDescriptor`], so admission, byte-cap
/// accounting, and persist snapshots never re-serialize or
/// re-hash a queued row's text.
#[derive(Debug, Default)]
pub struct MessageQueue {
    queue: VecDeque<QueueEntry>,
    next_seq: u64,
    /// Held after Stop (or a refused turn start) until a direct prompt
    /// reopens the queue. Held messages are never dropped.
    held: bool,
    /// Hold-episode counter: increments only on a
    /// not-held -> held transition, so a caller that held
    /// the queue for its own operation (rewind's interrupt)
    /// can tell its episode apart from a later Stop hold
    /// that landed after a reopen. `reopen` leaves it.
    hold_epoch: u64,
    /// Running serialized-byte total, maintained incrementally
    /// from entry descriptors on every mutation so admission
    /// never re-serializes the whole queue (quadratic when
    /// filling toward the byte cap).
    cached_bytes: usize,
}

impl MessageQueue {
    pub fn new() -> Self {
        MessageQueue::default()
    }

    pub fn len(&self) -> usize {
        self.queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub fn is_held(&self) -> bool {
        self.held
    }

    /// Current hold episode (see the field doc).
    pub fn hold_epoch(&self) -> u64 {
        self.hold_epoch
    }

    /// Admit a message. Empty text is refused; a duplicate `message_id`
    /// with different text or a different staged switch conflicts; the
    /// queue caps at 100.
    pub fn admit(&mut self, mut message: QueuedMessage) -> Result<()> {
        if !self.check_admissible(&message)? {
            return Ok(()); // idempotent retry: acknowledge again
        }
        self.next_seq = self.next_seq.checked_add(1).ok_or_else(|| {
            AgentsError::Other("queue sequence exhausted; refusing to wrap".into())
        })?;
        message.seq = self.next_seq;
        // Descriptor built once, with the final seq, and reused
        // for both the byte-cap check and the queued entry: the
        // old shape serialized the message twice per admit.
        let entry = QueueEntry::new(message);
        if let Err(error) = self.check_byte_cap(entry.descriptor.serialized_bytes) {
            self.next_seq -= 1;
            return Err(error);
        }
        self.cached_bytes = self
            .cached_bytes
            .saturating_add(entry.descriptor.serialized_bytes);
        self.queue.push_back(entry);
        Ok(())
    }

    /// Admit a direct provider switch: insert it right behind the
    /// items queued for the current provider — everything ahead of
    /// the first staged switch — so those items dispatch to the
    /// current provider first and the switch then runs alone.
    /// Items behind an earlier staged switch belong to that switch's
    /// target and stay behind the direct switch. Sequences of the
    /// shifted tail are renumbered so `seq` order stays queue order
    /// (the store's `insert_before_id` allocation does the same).
    pub fn admit_direct_switch(&mut self, mut message: QueuedMessage) -> Result<()> {
        if !self.check_admissible(&message)? {
            return Ok(()); // idempotent retry: acknowledge again
        }
        let pos = self
            .queue
            .iter()
            .position(|entry| entry.message.provider_switch.is_some())
            .unwrap_or(self.queue.len());
        // Pre-check the whole renumbering before mutating any
        // queued seq: overflow fails closed with the queue intact.
        {
            let mut probe = match self.queue.get(pos) {
                Some(next) => next.message.seq,
                None => self.next_seq.checked_add(1).ok_or_else(|| {
                    AgentsError::Other("queue sequence exhausted; refusing to wrap".into())
                })?,
            };
            for entry in self.queue.iter().skip(pos) {
                probe = probe.checked_add(1).ok_or_else(|| {
                    AgentsError::Other("queue sequence exhausted; refusing to wrap".into())
                })?;
                if entry.message.seq >= probe {
                    probe = entry.message.seq;
                }
            }
        }
        let mut seq = match self.queue.get(pos) {
            Some(next) => next.message.seq,
            None => self.next_seq + 1,
        };
        message.seq = seq;
        // Byte cap before any tail mutation, from the new row's
        // descriptor alone.
        let entry = QueueEntry::new(message);
        self.check_byte_cap(entry.descriptor.serialized_bytes)?;
        for queued in self.queue.iter_mut().skip(pos) {
            seq += 1;
            if queued.message.seq < seq {
                // Renumbered: adjust the cached sizes by the seq
                // digit-length delta instead of re-serializing
                // the whole queue after the insert.
                let delta = decimal_len(seq) - decimal_len(queued.message.seq);
                queued.message.seq = seq;
                let delta = queued.descriptor.adjust_serialized(delta);
                self.cached_bytes = apply_byte_delta(self.cached_bytes, delta);
            } else {
                seq = queued.message.seq;
            }
        }
        self.next_seq = self.next_seq.max(seq).max(entry.message.seq);
        self.cached_bytes = self
            .cached_bytes
            .saturating_add(entry.descriptor.serialized_bytes);
        self.queue.insert(pos, entry);
        Ok(())
    }

    /// Shared admission checks. `Ok(false)` is an idempotent retry
    /// of an already-queued message (same id, text, and switch).
    /// The byte cap is checked separately against the admitted
    /// row's descriptor (see [`Self::check_byte_cap`]), after the
    /// idempotent-retry ack here: a retry never re-charges, even
    /// in a grandfathered over-cap queue.
    fn check_admissible(&self, message: &QueuedMessage) -> Result<bool> {
        if message.text.trim().is_empty() {
            return Err(AgentsError::InvalidConfig(
                "prompt must be non-empty".into(),
            ));
        }
        if let Some(existing) = self
            .queue
            .iter()
            .map(|entry| &entry.message)
            .find(|m| m.message_id == message.message_id)
        {
            if existing.text != message.text || existing.provider_switch != message.provider_switch
            {
                return Err(AgentsError::DuplicateMessage(format!(
                    "messageId {} already queued with different text",
                    message.message_id
                )));
            }
            return Ok(false);
        }
        if self.queue.len() >= MAX_QUEUE_DEPTH {
            return Err(AgentsError::QueueFull {
                agent_id: String::new(),
                max: MAX_QUEUE_DEPTH,
            });
        }
        Ok(true)
    }

    fn check_byte_cap(&self, additional_serialized_bytes: usize) -> Result<()> {
        if self
            .serialized_bytes()
            .saturating_add(additional_serialized_bytes)
            > MAX_QUEUE_BYTES
        {
            return Err(AgentsError::QueueBytesExceeded {
                max_bytes: MAX_QUEUE_BYTES,
            });
        }
        Ok(())
    }

    /// Hold the queue (Stop): messages stay, dispatch pauses.
    pub fn hold(&mut self) {
        if !self.held {
            self.held = true;
            self.hold_epoch = self.hold_epoch.wrapping_add(1);
        }
    }

    /// Reopen a held queue (direct prompt, explicit Send now, new message).
    pub fn reopen(&mut self) {
        self.held = false;
    }

    /// Take the next batch to dispatch: everything up to (but excluding) a
    /// staged provider switch, or the whole queue when no switch is staged.
    /// Returns `None` while held or empty.
    pub fn take_dispatch_batch(&mut self) -> Option<Vec<QueuedMessage>> {
        self.take_dispatch_batch_sized().map(|(batch, _)| batch)
    }

    /// [`Self::take_dispatch_batch`] plus the batch's cached
    /// serialized row bytes as a queue snapshot carries them
    /// (rows flipped to `dispatching: true`, one byte shorter
    /// per row than the queued form). The batch leaves the
    /// queue's `cached_bytes` total, so the caller keeps this
    /// sum beside the dispatching batch: a snapshot descriptor
    /// can then size queue + dispatching rows without
    /// re-serializing any text.
    pub fn take_dispatch_batch_sized(&mut self) -> Option<(Vec<QueuedMessage>, usize)> {
        if self.held || self.queue.is_empty() {
            return None;
        }
        let mut batch = Vec::new();
        let mut batch_bytes = 0usize;
        while let Some(entry) = self.queue.front() {
            if entry.message.dispatching {
                // A steer attempt owns this row right now; it must
                // not also dispatch as a batch (and nothing behind
                // it overtakes it).
                break;
            }
            if entry.message.provider_switch.is_some() && !batch.is_empty() {
                break; // switch divides the queue: ahead goes to the current provider
            }
            let entry = self.queue.pop_front().unwrap();
            self.cached_bytes = self
                .cached_bytes
                .saturating_sub(entry.descriptor.serialized_bytes);
            // `dispatching: false` -> `true` shortens the
            // serialized row by one byte (see `set_dispatching`).
            batch_bytes =
                batch_bytes.saturating_add(entry.descriptor.serialized_bytes.saturating_sub(1));
            let mut msg = entry.message;
            msg.dispatching = true;
            let is_switch = msg.provider_switch.is_some();
            batch.push(msg);
            if is_switch {
                break;
            }
        }
        Some((batch, batch_bytes))
    }

    /// Return a failed batch to the front of the queue (transient failure:
    /// busy turn, run-start timeout, …). Order is preserved.
    /// Descriptors are rebuilt once per returned row (the batch
    /// left the queue, so its cached descriptors went with it).
    pub fn return_batch(&mut self, mut batch: Vec<QueuedMessage>) {
        batch.reverse();
        for mut msg in batch {
            msg.dispatching = false;
            let entry = QueueEntry::new(msg);
            self.cached_bytes = self
                .cached_bytes
                .saturating_add(entry.descriptor.serialized_bytes);
            self.queue.push_front(entry);
        }
    }

    /// Withdraw one message by id (edit/cancel from the queue track).
    pub fn withdraw(&mut self, message_id: &str) -> Option<QueuedMessage> {
        let pos = self
            .queue
            .iter()
            .position(|entry| entry.message.message_id == message_id)?;
        let removed = self.queue.remove(pos);
        if let Some(entry) = &removed {
            self.cached_bytes = self
                .cached_bytes
                .saturating_sub(entry.descriptor.serialized_bytes);
        }
        removed.map(|entry| entry.message)
    }

    /// Position of one message by id, for rollback reinsertion.
    pub fn position(&self, message_id: &str) -> Option<usize> {
        self.queue
            .iter()
            .position(|entry| entry.message.message_id == message_id)
    }

    /// Reinsert a withdrawn message at its old position (persist
    /// rollback). The position clamps to the current length.
    pub fn insert_at(&mut self, pos: usize, message: QueuedMessage) {
        let pos = pos.min(self.queue.len());
        let entry = QueueEntry::new(message);
        self.cached_bytes = self
            .cached_bytes
            .saturating_add(entry.descriptor.serialized_bytes);
        self.queue.insert(pos, entry);
    }

    /// Mark/unmark one row as dispatching (a steer attempt in
    /// flight). Returns false when the id is not queued. The
    /// cached sizes adjust by the `true`/`false` length delta;
    /// no re-serialization of the row's text.
    pub fn set_dispatching(&mut self, message_id: &str, dispatching: bool) -> bool {
        match self
            .queue
            .iter_mut()
            .find(|entry| entry.message.message_id == message_id)
        {
            Some(entry) => {
                if entry.message.dispatching != dispatching {
                    entry.message.dispatching = dispatching;
                    let delta = if dispatching { -1 } else { 1 };
                    let delta = entry.descriptor.adjust_serialized(delta);
                    self.cached_bytes = apply_byte_delta(self.cached_bytes, delta);
                }
                true
            }
            None => false,
        }
    }

    /// Restamp one row's behaviour (promote as steer/interrupt).
    /// Returns the previous behaviour, or `None` when not queued.
    /// Cached sizes adjust by the behaviour-name length delta and
    /// the store fingerprint refreshes from the cached digest.
    pub fn set_behavior(
        &mut self,
        message_id: &str,
        behavior: ActiveTurnBehavior,
    ) -> Option<ActiveTurnBehavior> {
        let entry = self
            .queue
            .iter_mut()
            .find(|entry| entry.message.message_id == message_id)?;
        let previous = std::mem::replace(&mut entry.message.behavior, behavior);
        if previous != behavior {
            let delta = behavior.as_str().len() as i64 - previous.as_str().len() as i64;
            let delta = entry.descriptor.adjust_serialized(delta);
            self.cached_bytes = apply_byte_delta(self.cached_bytes, delta);
            entry.descriptor.refresh_store_fingerprint(&entry.message);
        }
        Some(previous)
    }

    /// Restore a persisted queue (restart recovery): items in
    /// dispatch order, held state preserved, sequence continues
    /// past the restored maximum. Each row's descriptor (text
    /// digest + serialized bytes + store fingerprint) is built
    /// once here.
    pub fn restore(items: Vec<QueuedMessage>, held: bool) -> Self {
        let next_seq = items.iter().map(|m| m.seq).max().unwrap_or(0);
        let queue: VecDeque<QueueEntry> = items.into_iter().map(QueueEntry::new).collect();
        let cached_bytes = queue.iter().fold(0usize, |total, entry| {
            total.saturating_add(entry.descriptor.serialized_bytes)
        });
        MessageQueue {
            queue,
            next_seq,
            held,
            hold_epoch: 0,
            cached_bytes,
        }
    }

    pub fn peek_all(&self) -> Vec<&QueuedMessage> {
        self.queue.iter().map(|entry| &entry.message).collect()
    }

    /// Light persist snapshot: one [`QueuedPersistRow`] per
    /// queued row, cloning no text bytes (shared `Arc<str>`).
    pub(crate) fn persist_rows(&self) -> Vec<QueuedPersistRow> {
        self.queue.iter().map(QueueEntry::persist_row).collect()
    }

    /// Persist-skip fingerprint of the current queue + `held`,
    /// from cached descriptors in O(rows): an unchanged queue is
    /// recognized without cloning or hashing any text, so the
    /// caller can skip building a snapshot at all.
    pub(crate) fn persist_fingerprint(&self, held: bool) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        held.hash(&mut hasher);
        self.queue.len().hash(&mut hasher);
        for entry in &self.queue {
            hash_persist_row(
                &mut hasher,
                &entry.message.message_id,
                &entry.descriptor.text_digest,
                entry.message.sender,
                entry.message.behavior,
                entry.message.provider_switch.as_ref(),
                entry.message.has_receipt,
            );
        }
        hasher.finish()
    }

    /// Aggregate serialized size of the queued rows, the unit
    /// [`MAX_QUEUE_BYTES`] charges.
    pub fn serialized_bytes(&self) -> usize {
        self.cached_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(id: &str, text: &str) -> QueuedMessage {
        QueuedMessage {
            message_id: id.into(),
            text: text.into(),
            sender: MessageSenderKind::Human,
            behavior: ActiveTurnBehavior::Queue,
            seq: 0,
            provider_switch: None,
            dispatching: false,
            has_receipt: false,
        }
    }

    #[test]
    fn cached_bytes_track_mutations() {
        let mut q = MessageQueue::new();
        q.admit(msg("m1", "hello")).unwrap();
        q.admit(msg("m2", "world!")).unwrap();
        let sum = |q: &MessageQueue| {
            q.queue
                .iter()
                .map(|entry| serialized_message_bytes(&entry.message))
                .sum::<usize>()
        };
        assert_eq!(q.serialized_bytes(), sum(&q));
        let (batch, batch_bytes) = q.take_dispatch_batch_sized().unwrap();
        // The sized batch carries its rows' serialized bytes in
        // dispatching form, so queue + batch still sizes the
        // whole snapshot without re-serializing text.
        assert_eq!(
            batch_bytes,
            batch.iter().map(serialized_message_bytes).sum::<usize>()
        );
        assert_eq!(q.serialized_bytes(), sum(&q));
        q.return_batch(batch);
        assert_eq!(q.serialized_bytes(), sum(&q));
        q.set_dispatching("m1", true);
        q.set_behavior("m2", ActiveTurnBehavior::Steer);
        assert_eq!(q.serialized_bytes(), sum(&q));
        q.withdraw("m1").unwrap();
        assert_eq!(q.serialized_bytes(), sum(&q));
        q.insert_at(0, msg("m3", "again"));
        assert_eq!(q.serialized_bytes(), sum(&q));
    }

    #[test]
    fn queue_admit_dedupe_and_cap() {
        let mut q = MessageQueue::new();
        q.admit(msg("m1", "hello")).unwrap();
        q.admit(msg("m1", "hello")).unwrap(); // idempotent retry
        assert_eq!(q.len(), 1);
        assert!(matches!(
            q.admit(msg("m1", "different")),
            Err(AgentsError::DuplicateMessage(_))
        ));
        assert!(q.admit(msg("m2", "   ")).is_err()); // empty refused
    }

    #[test]
    fn queue_seq_exhaustion_fails_closed() {
        let mut q = MessageQueue::new();
        q.next_seq = u64::MAX;
        assert!(q.admit(msg("m1", "hello")).is_err());
        assert_eq!(q.len(), 0);
        assert_eq!(q.next_seq, u64::MAX);
    }

    #[test]
    fn queue_hold_and_reopen() {
        let mut q = MessageQueue::new();
        q.admit(msg("m1", "hello")).unwrap();
        q.hold();
        assert!(q.take_dispatch_batch().is_none());
        assert_eq!(q.len(), 1); // held, not dropped
        q.reopen();
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(batch.len(), 1);
        assert!(batch[0].dispatching);
    }

    #[test]
    fn queue_switch_divides_batch() {
        let mut q = MessageQueue::new();
        q.admit(msg("m1", "one")).unwrap();
        let mut sw = msg("m2", "switch to codex");
        sw.provider_switch = Some(ProviderSwitch::new("codex"));
        q.admit(sw).unwrap();
        q.admit(msg("m3", "after")).unwrap();
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(batch.len(), 1); // only m1: ahead of the switch
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(batch.len(), 1); // the switch, alone
        assert_eq!(
            batch[0]
                .provider_switch
                .as_ref()
                .map(|s| s.target_provider.as_str()),
            Some("codex")
        );
        // What follows the switch is its own batch, never joined
        // with the switch prompt.
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].message_id, "m3");
    }

    #[test]
    fn provider_switch_serde_object_and_string_compat() {
        let switch = ProviderSwitch {
            target_provider: "codex".into(),
            model: Some("gpt-x".into()),
            mode_id: Some("plan".into()),
            thinking_option_id: Some("high".into()),
        };
        let value = serde_json::to_value(&switch).unwrap();
        assert_eq!(value["targetProvider"], "codex");
        assert_eq!(value["model"], "gpt-x");
        assert_eq!(value["modeId"], "plan");
        assert_eq!(value["thinkingOptionId"], "high");
        assert_eq!(
            serde_json::from_value::<ProviderSwitch>(value).unwrap(),
            switch
        );
        // Legacy bare-string form reads as a target-only switch.
        assert_eq!(
            serde_json::from_value::<ProviderSwitch>(serde_json::json!("codex")).unwrap(),
            ProviderSwitch::new("codex")
        );
        // A queued message carrying the legacy form reads too.
        let queued: QueuedMessage = serde_json::from_value(serde_json::json!({
            "messageId": "m1",
            "text": "go",
            "sender": "human",
            "behavior": "queue",
            "seq": 1,
            "providerSwitch": "codex",
        }))
        .unwrap();
        assert_eq!(queued.provider_switch, Some(ProviderSwitch::new("codex")));
    }

    #[test]
    fn direct_switch_inserts_behind_current_provider_items() {
        let mut q = MessageQueue::new();
        q.admit(msg("m1", "one")).unwrap();
        q.admit(msg("m2", "two")).unwrap();
        let mut staged = msg("m3", "switch later");
        staged.provider_switch = Some(ProviderSwitch::new("codex"));
        q.admit(staged).unwrap();
        q.admit(msg("m4", "for codex")).unwrap();
        let mut direct = msg("m5", "switch now");
        direct.provider_switch = Some(ProviderSwitch::new("pi"));
        q.admit_direct_switch(direct).unwrap();
        let order: Vec<(&str, u64)> = q
            .peek_all()
            .iter()
            .map(|m| (m.message_id.as_str(), m.seq))
            .collect();
        assert_eq!(
            order.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec!["m1", "m2", "m5", "m3", "m4"]
        );
        // seq order is queue order after the insertion shift.
        assert!(order.windows(2).all(|w| w[0].1 < w[1].1), "{order:?}");
        // Dispatch: current-provider items first, then the direct
        // switch alone.
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(
            batch
                .iter()
                .map(|m| m.message_id.as_str())
                .collect::<Vec<_>>(),
            vec!["m1", "m2"]
        );
        let batch = q.take_dispatch_batch().unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].message_id, "m5");
    }

    #[test]
    fn duplicate_id_with_different_switch_conflicts() {
        let mut q = MessageQueue::new();
        let mut sw = msg("m1", "go");
        sw.provider_switch = Some(ProviderSwitch::new("codex"));
        q.admit(sw.clone()).unwrap();
        q.admit(sw).unwrap(); // idempotent retry
        let mut other = msg("m1", "go");
        other.provider_switch = Some(ProviderSwitch::new("pi"));
        assert!(matches!(
            q.admit(other),
            Err(AgentsError::DuplicateMessage(_))
        ));
    }

    #[test]
    fn queue_failed_batch_returns_in_order() {
        let mut q = MessageQueue::new();
        q.admit(msg("m1", "one")).unwrap();
        q.admit(msg("m2", "two")).unwrap();
        let batch = q.take_dispatch_batch().unwrap();
        q.return_batch(batch);
        assert_eq!(
            q.peek_all()
                .iter()
                .map(|m| m.message_id.as_str())
                .collect::<Vec<_>>(),
            vec!["m1", "m2"]
        );
    }

    #[test]
    fn sender_default_behaviors() {
        assert_eq!(
            MessageSenderKind::Agent.default_behavior(),
            ActiveTurnBehavior::Steer
        );
        assert_eq!(
            MessageSenderKind::Human.default_behavior(),
            ActiveTurnBehavior::Interrupt
        );
    }

    #[test]
    fn descriptor_fingerprint_equivalence_and_field_coverage() {
        // The cached descriptor derives the same store
        // fingerprint as a from-scratch row, and the fingerprint
        // covers text/id/switch/sender/behavior/receipt while
        // ignoring seq/dispatching (neither is mirrored durably).
        let mut message = msg("m1", "hello");
        message.seq = 7;
        let descriptor = QueueEntryDescriptor::for_message(&message);
        assert_eq!(descriptor.text_digest, queue_text_digest("hello"));
        assert_eq!(
            descriptor.serialized_bytes,
            serialized_message_bytes(&message)
        );
        assert_eq!(
            descriptor.store_fingerprint,
            QueuedPersistRow::from_message(&message).store_fingerprint
        );
        assert_eq!(descriptor.store_fingerprint.len(), 64);

        let mut variant = message.clone();
        variant.seq = 99;
        variant.dispatching = true;
        assert_eq!(
            descriptor.store_fingerprint,
            QueueEntryDescriptor::for_message(&variant).store_fingerprint,
            "seq/dispatching must not change the store fingerprint"
        );
        for mutate in [
            |m: &mut QueuedMessage| m.text = "hellp".into(),
            |m: &mut QueuedMessage| m.message_id = "m2".into(),
            |m: &mut QueuedMessage| m.sender = MessageSenderKind::Agent,
            |m: &mut QueuedMessage| m.behavior = ActiveTurnBehavior::Steer,
            |m: &mut QueuedMessage| m.has_receipt = true,
            |m: &mut QueuedMessage| m.provider_switch = Some(ProviderSwitch::new("codex")),
        ] {
            let mut variant = message.clone();
            mutate(&mut variant);
            assert_ne!(
                descriptor.store_fingerprint,
                QueueEntryDescriptor::for_message(&variant).store_fingerprint
            );
        }
        // Switch settings are covered, not just the target.
        let mut with_model = message.clone();
        with_model.provider_switch = Some(ProviderSwitch {
            model: Some("gpt-x".into()),
            ..ProviderSwitch::new("codex")
        });
        let mut other_model = with_model.clone();
        other_model.provider_switch.as_mut().unwrap().model = Some("gpt-y".into());
        assert_ne!(
            QueueEntryDescriptor::for_message(&with_model).store_fingerprint,
            QueueEntryDescriptor::for_message(&other_model).store_fingerprint
        );
    }

    #[test]
    fn persist_fingerprint_ignores_dispatching_and_seq_but_tracks_content() {
        let mut q = MessageQueue::new();
        q.admit(msg("m1", "one")).unwrap();
        q.admit(msg("m2", "two")).unwrap();
        let base = q.persist_fingerprint(false);
        // Snapshot-row fingerprint agrees with the in-queue one.
        assert_eq!(base, queue_persist_fingerprint(&q.persist_rows(), false));
        // Dispatching flip: durable mirror already correct.
        q.set_dispatching("m1", true);
        assert_eq!(q.persist_fingerprint(false), base);
        q.set_dispatching("m1", false);
        assert_eq!(q.persist_fingerprint(false), base);
        // Held, behavior, order, and content all count.
        assert_ne!(q.persist_fingerprint(true), base);
        q.set_behavior("m2", ActiveTurnBehavior::Interrupt);
        assert_ne!(q.persist_fingerprint(false), base);
        q.set_behavior("m2", ActiveTurnBehavior::Queue);
        assert_eq!(q.persist_fingerprint(false), base);
        let withdrawn = q.withdraw("m1").unwrap();
        q.insert_at(1, withdrawn);
        assert_ne!(q.persist_fingerprint(false), base, "order counts");
        // A restored queue with renumbered seqs fingerprints the
        // same as the original order/content.
        let restored = MessageQueue::restore(
            q.peek_all()
                .into_iter()
                .cloned()
                .enumerate()
                .map(|(i, mut m)| {
                    m.seq = 100 + i as u64;
                    m.dispatching = true;
                    m
                })
                .collect(),
            false,
        );
        assert_eq!(
            restored.persist_fingerprint(false),
            q.persist_fingerprint(false)
        );
    }

    #[test]
    fn persist_rows_share_text_and_track_behavior_fingerprint() {
        let mut q = MessageQueue::new();
        q.admit(msg("m1", "shared text")).unwrap();
        let rows = q.persist_rows();
        assert!(Arc::ptr_eq(&rows[0].text, &q.peek_all()[0].text));
        let before = rows[0].store_fingerprint.clone();
        q.set_behavior("m1", ActiveTurnBehavior::Steer);
        let rows = q.persist_rows();
        assert_ne!(rows[0].store_fingerprint, before);
        assert_eq!(
            rows[0].store_fingerprint,
            QueuedPersistRow::from_message(q.peek_all()[0]).store_fingerprint
        );
        // Cached bytes still equal a fresh serialization after
        // the incremental adjustments.
        assert_eq!(
            q.serialized_bytes(),
            serialized_message_bytes(q.peek_all()[0])
        );
    }

    #[test]
    fn direct_switch_renumber_adjusts_cached_bytes_across_digit_boundary() {
        // Tail seqs cross 9 -> 10 on renumber: cached bytes must
        // track the digit-length delta without re-serializing.
        let mut items = vec![msg("m1", "one")];
        let mut staged = msg("m2", "switch");
        staged.provider_switch = Some(ProviderSwitch::new("codex"));
        staged.seq = 9;
        items.push(staged);
        let mut tail = msg("m3", "tail");
        tail.seq = 10;
        items.push(tail);
        items[0].seq = 8;
        let mut q = MessageQueue::restore(items, false);
        let mut direct = msg("m4", "direct");
        direct.provider_switch = Some(ProviderSwitch::new("pi"));
        q.admit_direct_switch(direct).unwrap();
        let order: Vec<(&str, u64)> = q
            .peek_all()
            .iter()
            .map(|m| (m.message_id.as_str(), m.seq))
            .collect();
        assert_eq!(order, vec![("m1", 8), ("m4", 9), ("m2", 10), ("m3", 11)]);
        assert_eq!(
            q.serialized_bytes(),
            q.peek_all()
                .iter()
                .map(|m| serialized_message_bytes(m))
                .sum::<usize>()
        );
    }

    fn msg_of_serialized_len(id: &str, target: usize) -> QueuedMessage {
        let overhead = serialized_message_bytes(&msg(id, "x")) - 1;
        msg(id, &"x".repeat(target - overhead))
    }

    #[test]
    fn aggregate_byte_cap_refuses_past_32mib() {
        let mut q = MessageQueue::new();
        // Two rows that together fit exactly at the cap admit.
        q.admit(msg_of_serialized_len("a", MAX_QUEUE_BYTES / 2))
            .unwrap();
        q.admit(msg_of_serialized_len("b", MAX_QUEUE_BYTES / 2))
            .unwrap();
        assert_eq!(q.serialized_bytes(), MAX_QUEUE_BYTES);
        // One more byte of queue is refused, queue unchanged.
        let err = q.admit(msg("c", "x")).unwrap_err();
        assert!(
            matches!(err, AgentsError::QueueBytesExceeded { max_bytes } if max_bytes == MAX_QUEUE_BYTES),
            "unexpected: {err}"
        );
        assert_eq!(q.len(), 2);
        // A single message over the whole cap is refused too.
        // Its descriptor measure is the capped sentinel, not
        // an exact full-serialize length.
        let big = msg_of_serialized_len("big", MAX_QUEUE_BYTES + 1);
        assert_eq!(serialized_message_bytes(&big), MAX_QUEUE_BYTES + 1);
        let mut q2 = MessageQueue::new();
        assert!(q2.admit(big).is_err());
        assert!(q2.is_empty());
        // At the cap the measure stays exact.
        let exact = msg_of_serialized_len("exact", MAX_QUEUE_BYTES);
        assert_eq!(serialized_message_bytes(&exact), MAX_QUEUE_BYTES);
    }

    #[test]
    fn grandfathered_restore_acks_retry_but_refuses_new() {
        // Persisted before the cap (or by another writer): restore
        // keeps every row, an idempotent retry still acks, and
        // only new admissions are refused until it drains.
        let big = msg_of_serialized_len("a", MAX_QUEUE_BYTES + 1024);
        let mut q = MessageQueue::restore(vec![big.clone()], false);
        assert_eq!(q.len(), 1);
        q.admit(big).unwrap(); // retry ack, no double-charge
        assert_eq!(q.len(), 1);
        assert!(matches!(
            q.admit(msg("b", "x")).unwrap_err(),
            AgentsError::QueueBytesExceeded { .. }
        ));
        // Draining below the cap reopens admission.
        assert!(q.withdraw("a").is_some());
        q.admit(msg("b", "x")).unwrap();
    }
}
