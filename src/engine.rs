//! Internal replay engine: positional ID minting, wire ID hashing,
//! checkpoint-log pairing, and replay-mode detection.
//!
//! This module is a private engine concern: nothing here is part of the
//! public API surface.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use sha2::{Digest, Sha256};

/// A minted operation identity: the positional path and its SHA-256 wire
/// form, computed once at mint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OperationId {
    /// The human-readable positional path (e.g. `"1"`, `"2-1"`, `"2-1-3"`).
    positional: String,
    /// SHA-256 hex digest (64 chars) of the positional string, computed once.
    wire: String,
}

impl OperationId {
    /// Builds the identity of the positional ID `positional`, with its
    /// wire ID.
    pub(crate) fn new(positional: String) -> Self {
        let wire = compute_wire_id(&positional);
        Self { positional, wire }
    }

    /// Returns the positional string.
    pub(crate) fn positional(&self) -> &str {
        &self.positional
    }

    /// Returns the 64-hex-char wire ID (SHA-256 of the positional string).
    pub(crate) fn wire(&self) -> &str {
        &self.wire
    }
}

/// Computes the SHA-256 hex digest of the given positional ID string.
///
/// The hash input is the raw UTF-8 bytes of the formatted positional string.
fn compute_wire_id(positional: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(positional.as_bytes());
    let digest = hasher.finalize();
    // Full 64-char hex digest: fits the 64-char OperationId wire cap exactly.
    hex::encode_sha256(digest.as_slice())
}

/// Computes the wire ID from a positional string (crate-internal accessor).
///
/// Used by context.rs to look up checkpoint records by positional ID when the
/// log is keyed by wire ID.
pub(crate) fn compute_wire_id_public(positional: &str) -> String {
    compute_wire_id(positional)
}

/// Minimal hex encoder for a SHA-256 digest (32 bytes → 64 hex chars).
/// Avoids pulling in the `hex` crate: the encoding is trivial.
mod hex {
    const HEX_CHARS: &[u8; 16] = b"0123456789abcdef";

    pub(super) fn encode_sha256(bytes: &[u8]) -> String {
        let mut out = String::with_capacity(bytes.len() * 2);
        for &b in bytes {
            // SAFETY argument: (b >> 4) is in [0, 15] and (b & 0x0f) is in
            // [0, 15], both within HEX_CHARS' length of 16.
            #[expect(clippy::indexing_slicing)] // reason: index ≤ 15 for any u8 half-byte
            {
                out.push(HEX_CHARS[(b >> 4) as usize] as char);
                out.push(HEX_CHARS[(b & 0x0f) as usize] as char);
            }
        }
        out
    }
}

/// The per-context operation-ID counter.
///
/// Wrapped in `Arc` so that `DurableContext` clones (which share the same
/// operation namespace) share a single counter. The atomic provides interior
/// mutability without a lock: minting is a single `fetch_add(1, SeqCst)`.
///
/// `SeqCst` is deliberate: the spec's defining invariant is that ID
/// assignment follows program order. `SeqCst` is the only ordering that
/// prevents the compiler and CPU from reordering atomic operations with
/// respect to other memory accesses on the same thread, guaranteeing that
/// an ID is minted where the handler's control flow claims it: at the call
/// site for most operations, at a combinator's first poll or `.spawn()`,
/// and when a `with_retry` builder becomes its future.
#[derive(Debug)]
pub(crate) struct IdCounter {
    prefix: String,
    counter: AtomicU64,
}

impl IdCounter {
    /// Creates a new counter with the given prefix. Counter starts below 1
    /// so the first `mint()` yields position 1.
    pub(crate) fn new(prefix: String) -> Self {
        Self {
            prefix,
            counter: AtomicU64::new(0),
        }
    }

    /// Mints the next operation ID. Synchronous, lock-free.
    ///
    /// Every operation claims its ID through this. Most operations call it at
    /// their call site. A combinator calls it on its first poll or at
    /// `.spawn()`. A `with_retry` block calls it when the builder becomes its
    /// future (`.await`, `.future()` or `.spawn()`). Every invocation
    /// advances the counter by
    /// exactly one position and returns the operation identity.
    pub(crate) fn mint(&self) -> OperationId {
        let n = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
        OperationId::new(self.format(n))
    }

    /// Creates a child counter whose prefix is the given positional ID.
    /// Used when spawning child contexts.
    pub(crate) fn child(positional_id: &str) -> Self {
        Self::new(positional_id.to_owned())
    }

    fn format(&self, n: u64) -> String {
        if self.prefix.is_empty() {
            n.to_string()
        } else {
            format!("{}-{n}", self.prefix)
        }
    }

    /// Returns the prefix of this counter (empty string for root).
    pub(crate) fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Peeks at the positional ID that the next `mint()` will produce,
    /// without advancing the counter.
    pub(crate) fn peek_next(&self) -> String {
        let next_n = self.counter.load(Ordering::SeqCst) + 1;
        self.format(next_n)
    }
}

/// The status of a checkpointed operation, as recorded by the backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CheckpointStatus {
    /// Operation started but not yet resolved.
    Started,
    /// Operation is awaiting an external event.
    Pending,
    /// Operation result is ready to be consumed.
    Ready,
    /// Operation completed successfully.
    Succeeded,
    /// Operation failed.
    Failed,
    /// Operation was cancelled.
    Cancelled,
    /// Operation timed out.
    TimedOut,
    /// Operation was stopped.
    Stopped,
    /// A status this SDK version does not recognize, carrying the raw
    /// value the service reported.
    ///
    /// A status the SDK cannot interpret must never be *acted on*: replay
    /// reaching an `Unknown` record fails the execution naming the raw
    /// status (see `DurableContext::checkpoint_view_validated`), because
    /// guessing, treating a possibly-terminal outcome as re-runnable, or
    /// fabricating a terminal outcome from an unreadable record, corrupts
    /// the execution either way.
    Unknown(String),
}

impl CheckpointStatus {
    /// Returns true if this status represents a terminal (settled) outcome
    /// that replay can return without re-executing.
    ///
    /// `Unknown` reports terminal: a status this SDK does not recognize may
    /// well be a terminal status the service added, so nothing may re-run
    /// or overwrite the record. Every replay path that would need to
    /// *interpret* the record fails the execution first (see
    /// `DurableContext::checkpoint_view_validated`), so this answer only
    /// steers bookkeeping that must not touch the record.
    pub(crate) fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Succeeded
                | Self::Failed
                | Self::Cancelled
                | Self::TimedOut
                | Self::Stopped
                | Self::Unknown(_)
        )
    }

    /// The wire (`UPPER_CASE`) spelling of this status, as the backend
    /// reports it. `Unknown` yields the raw value verbatim.
    pub(crate) fn wire_str(&self) -> &str {
        match self {
            Self::Started => "STARTED",
            Self::Pending => "PENDING",
            Self::Ready => "READY",
            Self::Succeeded => "SUCCEEDED",
            Self::Failed => "FAILED",
            Self::Cancelled => "CANCELLED",
            Self::TimedOut => "TIMED_OUT",
            Self::Stopped => "STOPPED",
            Self::Unknown(raw) => raw,
        }
    }
}

/// A stored operation record from the checkpoint log.
///
/// Models the checkpoint API response shape. Fields are added as the engine
/// consumes them in later slices.
#[derive(Debug, Clone)]
pub(crate) struct CheckpointRecord {
    /// The wire operation ID (SHA-256 hex) used as the map key.
    ///
    /// The log keys records by this same ID, so no code path needs to read
    /// it back off the record; it is kept on the record so `Debug` output
    /// of a record identifies the operation it belongs to.
    #[expect(dead_code)]
    // reason: never read back: the log keys records by this ID; retained for Debug diagnostics
    pub(crate) id: String,
    /// The operation's status.
    pub(crate) status: CheckpointStatus,
    /// The serialized result payload (for succeeded step operations).
    pub(crate) result: Option<String>,
    /// Error type identifier (for failed/timed-out operations).
    pub(crate) error_type: Option<String>,
    /// Error message (for failed/timed-out operations).
    pub(crate) error_message: Option<String>,
    /// Opaque error payload (for failed/timed-out operations). Written
    /// and passed through verbatim; never deserialized except for the
    /// SDK-authored `select_ok` `AllFailed` losers payload, which
    /// combinator replay decodes defensively.
    pub(crate) error_data: Option<String>,
    /// Recorded stack trace frames (for failed/timed-out operations).
    pub(crate) stack_trace: Option<Vec<String>>,
    /// The attempt number from the backend's step details (0 if unavailable).
    pub(crate) attempt: u32,
    /// The serialized result payload from a succeeded chained invoke.
    pub(crate) invoke_result: Option<String>,
    /// Error type from a failed chained invoke.
    pub(crate) invoke_error_type: Option<String>,
    /// Error message from a failed chained invoke.
    pub(crate) invoke_error_message: Option<String>,
    /// Opaque error payload from a failed chained invoke. Written and
    /// passed through verbatim, never deserialized.
    pub(crate) invoke_error_data: Option<String>,
    /// Recorded stack trace frames from a failed chained invoke.
    pub(crate) invoke_stack_trace: Option<Vec<String>>,
    /// Whether the child context result was too large and must be
    /// reconstructed by re-executing the child body (`ReplayChildren` mode).
    pub(crate) replay_children: bool,
    /// The callback ID assigned by the backend (for callback operations).
    pub(crate) callback_id: Option<String>,
    /// The operation type from the backend (e.g. `Step`, `Wait`, `Context`,
    /// `ChainedInvoke`, `Callback`). Used for non-determinism detection.
    pub(crate) op_type: Option<String>,
    /// The operation sub-type from the backend (e.g. `Step`, `Wait`, `Map`,
    /// `Parallel`). Used for non-determinism detection.
    pub(crate) sub_type: Option<String>,
    /// The operation name assigned by the user (if any). Used for
    /// non-determinism detection.
    pub(crate) op_name: Option<String>,
    /// When the operation is next due: a wait's scheduled end, or a
    /// step's next attempt. `None` when the service sent neither, or sent
    /// a value that does not convert. The refresh scheduler
    /// ([`crate::coordinator`]) arms a waiting operation's first refresh
    /// at this time.
    pub(crate) due_at: Option<std::time::SystemTime>,
    /// The wire `ParentId` of the operation, as the service reports it.
    /// No replay path reads it; plugins see it in their operation infos.
    pub(crate) parent_id: Option<String>,
    /// When the operation started, from the wire `StartTimestamp`. `None`
    /// when the service sent none, or sent a value that does not convert.
    /// No replay path reads it.
    pub(crate) start_timestamp: Option<std::time::SystemTime>,
    /// When the operation ended, from the wire `EndTimestamp`. `None` when
    /// the service sent none, or sent a value that does not convert. No
    /// replay path reads it.
    pub(crate) end_timestamp: Option<std::time::SystemTime>,
}

#[cfg(test)]
impl CheckpointRecord {
    /// A record of `id` with `status` and every other field empty.
    pub(crate) fn with_status(id: &str, status: CheckpointStatus) -> Self {
        Self {
            id: id.to_owned(),
            status,
            result: None,
            error_type: None,
            error_message: None,
            error_data: None,
            stack_trace: None,
            attempt: 0,
            invoke_result: None,
            invoke_error_type: None,
            invoke_error_message: None,
            invoke_error_data: None,
            invoke_stack_trace: None,
            replay_children: false,
            callback_id: None,
            op_type: None,
            sub_type: None,
            op_name: None,
            due_at: None,
            parent_id: None,
            start_timestamp: None,
            end_timestamp: None,
        }
    }
}

/// A compact, copyable view of a checkpoint record.
///
/// Carries the fields that nearly every operation reads at the start of its
/// replay check, the status, the attempt counter, and the
/// `replay_children` marker, without cloning any of the record's owned
/// strings. Use `CheckpointLog::status_view` (or the context-level
/// `checkpoint_status_view`) instead of `CheckpointLog::get` when the
/// caller consumes only these fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CheckpointStatusView {
    /// The operation's status.
    pub(crate) status: CheckpointStatus,
    /// The attempt number from the backend's step details (0 if unavailable).
    pub(crate) attempt: u32,
    /// Whether the child context result was too large and must be
    /// reconstructed by re-executing the child body (`ReplayChildren` mode).
    pub(crate) replay_children: bool,
}

/// The terminal-replay projection of a checkpoint record.
///
/// Carries exactly the fields the map/parallel replay helpers consume when
/// reconstructing a terminal batch or child item from the log, the status,
/// the `replay_children` marker, and the payload/error strings, so terminal
/// replay clones at most three optional strings instead of the whole record
/// (which also carries invoke, callback, ID, and identity fields those
/// helpers never read). Built via the context-level
/// `checkpoint_terminal_replay` accessor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TerminalReplaySnapshot {
    /// The operation's status.
    pub(crate) status: CheckpointStatus,
    /// Whether the result was too large to store and must be reconstructed
    /// by re-executing the children (`ReplayChildren` mode).
    pub(crate) replay_children: bool,
    /// The serialized result payload (for succeeded operations).
    pub(crate) result: Option<String>,
    /// Error message (for failed operations).
    pub(crate) error_message: Option<String>,
    /// Error type identifier (for failed operations).
    pub(crate) error_type: Option<String>,
    /// Opaque error payload (for failed operations), passed through
    /// verbatim so a replayed batch item carries the same wire failure
    /// record its live counterpart did.
    pub(crate) error_data: Option<String>,
    /// Recorded stack trace frames (for failed operations).
    pub(crate) stack_trace: Option<Vec<String>>,
}

/// The checkpoint log: maps positional operation IDs to stored records.
///
/// The log is populated from the backend on invocation start, then updated
/// during execution as checkpoint responses merge backend-assigned fields
/// (e.g. `callback_id`) into the live log via [`Self::insert`]. Every merged
/// response also carries the operations the service changed since the last
/// one, so an operation that an external caller or a timer completed
/// becomes visible in this invocation when the next checkpoint response
/// arrives. While an operation waits beside other SDK work, the refresh
/// scheduler (see [`crate::coordinator`]) sends checkpoints with no updates
/// to get such a response. Without one, the result becomes visible when the
/// next invocation reloads the log from the backend.
#[derive(Debug)]
pub(crate) struct CheckpointLog {
    /// Records keyed by wire operation ID for fast lookup during replay.
    /// Uses interior mutability so that checkpoint responses can merge
    /// backend-assigned fields (e.g. `callback_id`) into the live log.
    records: RwLock<Records>,
    /// Written while a checkpoint response is merged and its change set is
    /// queued (see [`Self::publish`]), and read by
    /// [`Self::published_status_view`].
    publication: RwLock<()>,
}

/// The records of a [`CheckpointLog`], each with its sequence.
///
/// The map has no order, and a wire ID is a hash that carries none. The
/// log receives records in the order the service reports them. So each
/// wire ID gets the next sequence when the log first stores a record of
/// it, and keeps that sequence when a later record replaces the first.
/// The sequences order operations as they ran only if the service reports
/// operations in the order it created them, which the log assumes.
#[derive(Debug, Default)]
struct Records {
    by_wire_id: HashMap<String, SequencedRecord>,
    /// The sequence of the last wire ID added. The first one gets 1.
    last_sequence: u64,
}

#[derive(Debug)]
struct SequencedRecord {
    sequence: u64,
    record: CheckpointRecord,
}

impl Records {
    /// Stores `record` under `wire_id` and returns the record it replaced.
    fn insert(&mut self, wire_id: String, record: CheckpointRecord) -> Option<CheckpointRecord> {
        match self.by_wire_id.entry(wire_id) {
            Entry::Occupied(mut stored) => {
                Some(std::mem::replace(&mut stored.get_mut().record, record))
            }
            Entry::Vacant(vacant) => {
                self.last_sequence += 1;
                vacant.insert(SequencedRecord {
                    sequence: self.last_sequence,
                    record,
                });
                None
            }
        }
    }
}

impl CheckpointLog {
    /// Creates an empty checkpoint log (first-ever invocation).
    #[cfg(test)]
    pub(crate) fn empty() -> Self {
        Self {
            records: RwLock::new(Records::default()),
            publication: RwLock::new(()),
        }
    }

    /// Creates a checkpoint log from a list of records.
    ///
    /// Records are stored keyed by their wire ID. The caller must provide
    /// the wire-ID → record mapping (the inline parser uses the `Id` field
    /// from the backend directly as the key). The sequences follow the
    /// order of `records`.
    pub(crate) fn from_records(records: Vec<(String, CheckpointRecord)>) -> Self {
        let mut stored = Records::default();
        for (wire_id, record) in records {
            stored.insert(wire_id, record);
        }
        Self {
            records: RwLock::new(stored),
            publication: RwLock::new(()),
        }
    }

    /// Looks up a stored record by wire operation ID.
    ///
    /// Returns `Some` with the frozen result for replayed operations;
    /// `None` for live (not-yet-checkpointed) operations.
    ///
    /// This deep-clones the whole record (up to seven owned strings), so no
    /// production path uses it anymore: they read through
    /// [`Self::with_record`], [`Self::status_view`], or [`Self::contains`]
    /// instead. Retained for tests, which assert on whole stored records.
    #[cfg(test)]
    pub(crate) fn get(&self, wire_id: &str) -> Option<CheckpointRecord> {
        self.with_record(wire_id, Clone::clone)
    }

    /// Reads a stored record under the lock's read guard, applying `f` to
    /// it in place.
    ///
    /// Returns `None` when no record exists for `wire_id`. This is the
    /// zero-clone primitive behind the targeted accessors: `f` borrows the
    /// record and returns only what the caller consumes, so nothing is
    /// cloned that the caller does not take. `f` must not touch the
    /// checkpoint log (the read guard is held while it runs).
    pub(crate) fn with_record<R>(
        &self,
        wire_id: &str,
        f: impl FnOnce(&CheckpointRecord) -> R,
    ) -> Option<R> {
        self.with_sequenced_record(wire_id, |_sequence, record| f(record))
    }

    /// [`Self::with_record`], where `f` also gets the record's sequence:
    /// the position of its wire ID among the wire IDs in the order the log
    /// first stored them, from 1.
    pub(crate) fn with_sequenced_record<R>(
        &self,
        wire_id: &str,
        f: impl FnOnce(u64, &CheckpointRecord) -> R,
    ) -> Option<R> {
        let guard = self
            .records
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .by_wire_id
            .get(wire_id)
            .map(|stored| f(stored.sequence, &stored.record))
    }

    /// Returns a compact view (status, attempt, `replay_children`) of the
    /// stored record, cloning only the status (a payload string on
    /// `Unknown`, nothing otherwise) and none of the record's owned
    /// payload strings.
    pub(crate) fn status_view(&self, wire_id: &str) -> Option<CheckpointStatusView> {
        self.with_record(wire_id, |record| CheckpointStatusView {
            status: record.status.clone(),
            attempt: record.attempt,
            replay_children: record.replay_children,
        })
    }

    /// Holds back [`Self::published_status_view`] until the returned guard
    /// drops. The write path holds it from the first merge of a checkpoint
    /// response until the response's change set is queued, and never
    /// across an `.await`.
    pub(crate) fn publish(&self) -> std::sync::RwLockWriteGuard<'_, ()> {
        self.publication
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// [`Self::status_view`], read when no checkpoint response is being
    /// published (see [`Self::publish`]). So a status that a response
    /// changed is read only after the response's change set was queued.
    pub(crate) fn published_status_view(&self, wire_id: &str) -> Option<CheckpointStatusView> {
        let _published = self
            .publication
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.status_view(wire_id)
    }

    /// Returns whether a record exists for the given wire ID, without
    /// cloning anything.
    pub(crate) fn contains(&self, wire_id: &str) -> bool {
        let guard = self
            .records
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.by_wire_id.contains_key(wire_id)
    }

    /// Applies `f` to the stored record of `wire_id` under the write guard.
    /// Does nothing when no record exists. `f` must not touch the log.
    pub(crate) fn update(&self, wire_id: &str, f: impl FnOnce(&mut CheckpointRecord)) {
        let mut guard = self
            .records
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(stored) = guard.by_wire_id.get_mut(wire_id) {
            f(&mut stored.record);
        }
    }

    /// Inserts or replaces a record in the log.
    ///
    /// Used to merge backend-assigned fields (e.g. `callback_id`) from
    /// checkpoint responses into the live log so that subsequent reads
    /// in the same invocation observe the updated state.
    ///
    /// Returns the status of the record it replaced, or `None` when the log
    /// held no record of `wire_id`. The new record keeps the sequence of
    /// the one it replaced. A wire ID the log did not hold gets the next
    /// sequence.
    pub(crate) fn insert(
        &self,
        wire_id: String,
        record: CheckpointRecord,
    ) -> Option<CheckpointStatus> {
        let mut guard = self
            .records
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .insert(wire_id, record)
            .map(|previous| previous.status)
    }

    /// Applies `f` to every record and its sequence (see
    /// [`Self::with_sequenced_record`]) under one read guard and returns
    /// the results, in no particular order.
    ///
    /// `f` borrows each record, so no record is cloned. Plugin hooks build
    /// their operations maps with this one call per hook event, which keeps
    /// full-record clones off every path that builds such a map. `f` must
    /// not touch the checkpoint log, because the read guard is held while
    /// it runs.
    pub(crate) fn project_records<R>(
        &self,
        mut f: impl FnMut(&str, u64, &CheckpointRecord) -> R,
    ) -> Vec<R> {
        #[cfg(test)]
        PROJECTIONS.with(|count| count.set(count.get() + 1));
        let guard = self
            .records
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .by_wire_id
            .iter()
            .map(|(id, stored)| f(id, stored.sequence, &stored.record))
            .collect()
    }

    /// Returns true if the log has any records at all.
    pub(crate) fn has_records(&self) -> bool {
        let guard = self
            .records
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        !guard.by_wire_id.is_empty()
    }

    /// Returns the wire IDs of the explicit-ID records directly under a
    /// namespace.
    ///
    /// A record is direct when its parent is `parent_wire_id` (`None` for
    /// the root). A direct record is counter-derived when its logical ID is
    /// a counter ID of the namespace or starts with a counter ID followed by
    /// `-`. Counter-derived records belong to the namespace's counter
    /// operations or to virtual and flat children: a virtual or flat child
    /// writes no record at its own counter ID, and its operations report
    /// this namespace's parent, so they are direct records here. Every
    /// other direct record is explicit.
    ///
    /// The log stores wire IDs, so the scan hashes the logical IDs of the
    /// counter paths that can produce direct records. It starts at the
    /// namespace's counter IDs. A counter ID with no direct record may be a
    /// virtual or flat child, so the scan continues with that child's
    /// counter IDs. A counter ID with a direct record is a normal
    /// operation, and its children report its own wire ID as their parent,
    /// so the scan does not continue there. The scan stops when it has
    /// removed every direct record, when it reaches the counter or depth
    /// bounds, or when it has hashed `DESCENDANT_SCAN_LIMIT` candidates.
    fn explicit_record_ids(&self, prefix: &str, parent_wire_id: Option<&str>) -> HashSet<String> {
        /// Counter positions the scan visits for one namespace.
        const COUNTER_SCAN_LIMIT: usize = 4096;
        /// Child counter positions the scan visits beyond the direct
        /// records, to cover virtual children that wrote no record.
        const CHILD_SCAN_SLACK: usize = 128;
        /// Candidate IDs the scan hashes for one namespace.
        const DESCENDANT_SCAN_LIMIT: usize = 50_000;
        /// Direct records above which an unfinished scan keeps the
        /// previous behavior instead of a partly classified set.
        const PARTIAL_SCAN_FALLBACK: usize = 32;
        /// Virtual or flat nesting levels the scan follows.
        const DESCENDANT_DEPTH_LIMIT: usize = 8;

        let guard = self
            .records
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut direct: HashSet<String> = guard
            .by_wire_id
            .iter()
            .filter(|(_, stored)| stored.record.parent_id.as_deref() == parent_wire_id)
            .map(|(wire_id, _)| wire_id.clone())
            .collect();
        let counter = IdCounter::new(prefix.to_owned());
        for _ in 0..direct.len() {
            if direct.is_empty() {
                break;
            }
            direct.remove(counter.mint().wire());
        }
        if direct.is_empty() {
            return direct;
        }

        let before_scan = direct.clone();
        let child_scan = direct.len().saturating_add(CHILD_SCAN_SLACK);
        let mut budget = DESCENDANT_SCAN_LIMIT;
        let mut pending = std::collections::VecDeque::from([(prefix.to_owned(), 0usize)]);
        while let Some((parent, depth)) = pending.pop_front() {
            if direct.is_empty() {
                break;
            }
            if budget == 0 {
                // A large namespace keeps the previous behavior when the
                // scan does not finish, rather than a partly classified
                // set. A small set can keep the records the scan proved
                // counter-derived removed.
                return if before_scan.len() > PARTIAL_SCAN_FALLBACK {
                    before_scan
                } else {
                    direct
                };
            }
            if depth >= DESCENDANT_DEPTH_LIMIT {
                continue;
            }
            let counter = IdCounter::new(parent);
            let limit = if depth == 0 {
                COUNTER_SCAN_LIMIT
            } else {
                child_scan
            };
            for _ in 0..limit {
                if direct.is_empty() {
                    break;
                }
                if budget == 0 {
                    return if before_scan.len() > PARTIAL_SCAN_FALLBACK {
                        before_scan
                    } else {
                        direct
                    };
                }
                budget -= 1;
                let id = counter.mint();
                if direct.remove(id.wire()) {
                    // A counter operation writes its own record. Its
                    // children report its wire ID as their parent, so they
                    // are not direct records of this namespace.
                    continue;
                }
                // No record at this counter ID. It may be a virtual or
                // flat child, whose operations are direct records here.
                pending.push_back((id.positional().to_owned(), depth + 1));
            }
        }
        direct
    }
}

#[cfg(test)]
thread_local! {
    /// How many times [`CheckpointLog::project_records`] ran on this
    /// thread. A `#[tokio::test]` runs every SDK task on the test's own
    /// thread, so a test reads how many operations maps its invocations
    /// built, and tests on other threads do not change the count.
    static PROJECTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The number of [`CheckpointLog::project_records`] calls on this thread.
#[cfg(test)]
pub(crate) fn projections() -> usize {
    PROJECTIONS.with(std::cell::Cell::get)
}

/// The shared engine state carried by every `DurableContext` clone.
///
/// The `Arc<EngineState>` is what makes `DurableContext` cheap to clone and
/// share across async boundaries. The `IdCounter` uses interior mutability
/// (atomic) so minting works through a shared reference.
#[derive(Debug)]
pub(crate) struct EngineState {
    /// The ID counter for this context's namespace.
    pub(crate) id_counter: IdCounter,
    /// The checkpoint log for replay pairing.
    pub(crate) checkpoint_log: Arc<CheckpointLog>,
    /// Direct records this namespace had not claimed when it was created.
    ///
    /// An explicit-ID operation does not advance the counter, so the next
    /// counter ID cannot show whether the execution already replayed it.
    /// This set holds the direct records that existed when the namespace
    /// started. Each claim removes its own record.
    unclaimed_replay_records: Arc<Mutex<HashSet<String>>>,
    /// The set a virtual or flat child's claims also remove from: the set
    /// of the nearest enclosing context with its own record parent. `None`
    /// for every other context.
    forward_claims_to: Option<Arc<Mutex<HashSet<String>>>>,
}

impl EngineState {
    /// Creates engine state for a root context.
    pub(crate) fn new_root(checkpoint_log: Arc<CheckpointLog>) -> Self {
        Self::new_with_replay_parent(String::new(), checkpoint_log, None)
    }

    /// Creates engine state for a child context whose prefix is the parent
    /// operation's positional ID.
    pub(crate) fn new_child(
        parent_positional_id: &str,
        checkpoint_log: Arc<CheckpointLog>,
    ) -> Self {
        let parent_wire_id = compute_wire_id(parent_positional_id);
        Self::new_with_replay_parent(
            parent_positional_id.to_owned(),
            checkpoint_log,
            Some(&parent_wire_id),
        )
    }

    /// Creates engine state for a virtual or flat child of `parent`.
    ///
    /// Such a child reports a parent other than its own operation. So its
    /// records are direct records of the nearest enclosing context that
    /// writes records under its own ID, and they cannot be told apart from
    /// that context's other records. So the child's own replay mode uses
    /// only its counter, and its claims remove their records from the
    /// enclosing context's set. An explicit-ID operation directly inside
    /// such a child therefore does not turn the child's own replay mode on.
    pub(crate) fn new_forwarding_claims(parent_positional_id: &str, parent: &Self) -> Self {
        let forward = parent
            .forward_claims_to
            .clone()
            .unwrap_or_else(|| Arc::clone(&parent.unclaimed_replay_records));
        Self {
            id_counter: IdCounter::child(parent_positional_id),
            checkpoint_log: Arc::clone(&parent.checkpoint_log),
            unclaimed_replay_records: Arc::new(Mutex::new(HashSet::new())),
            forward_claims_to: Some(forward),
        }
    }

    /// Creates engine state whose direct records report `replay_parent_wire`
    /// as their parent. `None` selects the root's direct records.
    fn new_with_replay_parent(
        parent_positional_id: String,
        checkpoint_log: Arc<CheckpointLog>,
        replay_parent_wire: Option<&str>,
    ) -> Self {
        let unclaimed =
            checkpoint_log.explicit_record_ids(&parent_positional_id, replay_parent_wire);
        Self {
            id_counter: IdCounter::new(parent_positional_id),
            checkpoint_log,
            unclaimed_replay_records: Arc::new(Mutex::new(unclaimed)),
            forward_claims_to: None,
        }
    }

    /// Mints the next operation ID for this context.
    pub(crate) fn mint_id(&self) -> OperationId {
        let id = self.id_counter.mint();
        self.note_claimed(id.wire());
        id
    }

    /// Claims an explicit operation ID without advancing the counter.
    pub(crate) fn claim_explicit_id(&self, positional_id: &str) -> OperationId {
        let id = OperationId::new(positional_id.to_owned());
        self.note_claimed(id.wire());
        id
    }

    /// Removes a claimed operation's record from the replay high-water set.
    fn note_claimed(&self, wire_id: &str) {
        for set in std::iter::once(&self.unclaimed_replay_records).chain(&self.forward_claims_to) {
            set.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(wire_id);
        }
    }

    /// Determines whether the context is in replay mode for the given
    /// positional operation ID.
    ///
    /// An operation is replaying if the checkpoint log contains a terminal
    /// record for it: meaning the result was frozen in a prior invocation.
    /// Production operation paths make this check through
    /// [`crate::context::DurableContext::checkpoint_view_validated`]; this
    /// direct form is retained for engine unit tests.
    #[cfg(test)]
    pub(crate) fn is_replaying_at(&self, positional_id: &str) -> bool {
        let wire_id = compute_wire_id(positional_id);
        self.checkpoint_log
            .status_view(&wire_id)
            .is_some_and(|view| view.status.is_terminal())
    }

    /// Returns whether the context is currently in replay mode (there are
    /// checkpointed records and we have not yet passed the high-water mark).
    ///
    /// The counter check covers operations that advance the counter: the
    /// context replays while the NEXT operation to be claimed has a
    /// checkpoint record of ANY status. A `Started` composite counts
    /// because the resumed invocation re-enters it to replay its nested
    /// operations. The context transitions to live mode when the next ID
    /// to be minted has no record at all.
    ///
    /// An explicit-ID operation does not advance the counter, so its record
    /// is absent from that check. The direct-record set covers it. The
    /// namespace starts with the direct records that already existed, and
    /// each claim removes its own record. Any remaining record means the
    /// prior invocation reached an operation this invocation has not
    /// claimed yet. Records first written by this invocation are not in
    /// the set, so live work never turns replay mode on.
    pub(crate) fn is_replaying(&self) -> bool {
        let has_unclaimed = !self
            .unclaimed_replay_records
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty();
        if has_unclaimed {
            return true;
        }
        if !self.checkpoint_log.has_records() {
            return false;
        }
        let next_positional = self.id_counter.peek_next();
        let next_wire = compute_wire_id(&next_positional);
        self.checkpoint_log.contains(&next_wire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // CheckpointStatus (issue #45)

    /// `Unknown` reports terminal: a status the SDK does not recognize may
    /// be a terminal status the service added, so bookkeeping must never
    /// treat the record as re-runnable or overwrite it. (Replay paths that
    /// would interpret the record fail the execution before this answer
    /// matters: see `checkpoint_view_validated`.)
    #[test]
    fn unknown_status_is_terminal_and_keeps_raw_wire_value() {
        let unknown = CheckpointStatus::Unknown("PAUSED".to_owned());
        assert!(unknown.is_terminal());
        assert_eq!(unknown.wire_str(), "PAUSED");
    }

    #[test]
    fn known_status_wire_spellings_are_upper_case() {
        assert_eq!(CheckpointStatus::TimedOut.wire_str(), "TIMED_OUT");
        assert_eq!(CheckpointStatus::Started.wire_str(), "STARTED");
        assert!(!CheckpointStatus::Started.is_terminal());
        assert!(CheckpointStatus::TimedOut.is_terminal());
    }

    /// `insert` returns `None` for a new record, and the replaced record's
    /// status for a replacement.
    #[test]
    fn insert_returns_previous_status() {
        let log = CheckpointLog::empty();
        assert_eq!(
            log.insert(
                "op".to_owned(),
                CheckpointRecord::with_status("op", CheckpointStatus::Started),
            ),
            None
        );
        assert_eq!(
            log.insert(
                "op".to_owned(),
                CheckpointRecord::with_status("op", CheckpointStatus::Succeeded),
            ),
            Some(CheckpointStatus::Started)
        );
    }

    /// The sequence the log holds for `wire_id`.
    fn sequence_of(log: &CheckpointLog, wire_id: &str) -> Option<u64> {
        log.with_sequenced_record(wire_id, |sequence, _| sequence)
    }

    fn started(wire_id: &str) -> (String, CheckpointRecord) {
        (
            wire_id.to_owned(),
            CheckpointRecord::with_status(wire_id, CheckpointStatus::Started),
        )
    }

    /// `from_records` numbers the records from 1 in the order of the list,
    /// which is not the order of the wire IDs.
    #[test]
    fn from_records_numbers_records_in_list_order() {
        let log = CheckpointLog::from_records(vec![started("c"), started("a"), started("b")]);
        assert_eq!(sequence_of(&log, "c"), Some(1));
        assert_eq!(sequence_of(&log, "a"), Some(2));
        assert_eq!(sequence_of(&log, "b"), Some(3));
        assert_eq!(sequence_of(&log, "absent"), None);
    }

    /// A wire ID the log does not hold gets the next sequence. A record
    /// that replaces another keeps the sequence, and does not advance the
    /// sequence the next new wire ID gets.
    #[test]
    fn insert_keeps_sequence_of_replaced_record() {
        let log = CheckpointLog::from_records(vec![started("c"), started("a")]);
        log.insert(
            "c".to_owned(),
            CheckpointRecord::with_status("c", CheckpointStatus::Succeeded),
        );
        assert_eq!(sequence_of(&log, "c"), Some(1));
        let (id, record) = started("b");
        log.insert(id, record);
        assert_eq!(sequence_of(&log, "b"), Some(3));
    }

    /// `project_records` passes each record's sequence to the closure.
    #[test]
    fn project_records_passes_each_sequence() {
        let log = CheckpointLog::from_records(vec![started("c"), started("a")]);
        let mut projected = log.project_records(|id, sequence, _| (id.to_owned(), sequence));
        projected.sort();
        assert_eq!(projected, [("a".to_owned(), 2), ("c".to_owned(), 1)]);
    }

    // Counter basics

    #[test]
    fn counter_starts_at_one() {
        let counter = IdCounter::new(String::new());
        let id = counter.mint();
        assert_eq!(id.positional(), "1");
    }

    #[test]
    fn counter_increments_per_call() {
        let counter = IdCounter::new(String::new());
        let id1 = counter.mint();
        let id2 = counter.mint();
        let id3 = counter.mint();
        assert_eq!(id1.positional(), "1");
        assert_eq!(id2.positional(), "2");
        assert_eq!(id3.positional(), "3");
    }

    #[test]
    fn counter_with_prefix() {
        let counter = IdCounter::new("2".to_owned());
        let id1 = counter.mint();
        let id2 = counter.mint();
        assert_eq!(id1.positional(), "2-1");
        assert_eq!(id2.positional(), "2-2");
    }

    // Child prefix chaining produces full positional paths

    #[test]
    fn child_prefix_chaining() {
        // Root mints "1", "2"; child of "2" mints "2-1", "2-2";
        // grandchild of "2-1" mints "2-1-1", "2-1-2".
        let root = IdCounter::new(String::new());
        let _id1 = root.mint(); // "1"
        let id2 = root.mint(); // "2"
        assert_eq!(id2.positional(), "2");

        let child = IdCounter::child(id2.positional());
        let child_id1 = child.mint();
        let child_id2 = child.mint();
        assert_eq!(child_id1.positional(), "2-1");
        assert_eq!(child_id2.positional(), "2-2");

        let grandchild = IdCounter::child(child_id1.positional());
        let gc_id1 = grandchild.mint();
        let gc_id2 = grandchild.mint();
        assert_eq!(gc_id1.positional(), "2-1-1");
        assert_eq!(gc_id2.positional(), "2-1-2");
    }

    // SHA-256 wire ID: known-answer tests

    #[test]
    fn wire_id_known_answer_simple() {
        // SHA-256 of "1" (the string, UTF-8 bytes)
        // Independently computed: echo -n "1" | sha256sum
        // = 6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b
        let id = compute_wire_id("1");
        assert_eq!(
            id,
            "6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b"
        );
    }

    #[test]
    fn wire_id_known_answer_prefixed() {
        // SHA-256 of "2-1" (positional string for first child of op 2)
        // echo -n "2-1" | sha256sum
        // = e2433ac3278279ac90b51abed3d4dd9057d9e1f66541ad9cdfd13762a30e5a43
        let id = compute_wire_id("2-1");
        assert_eq!(
            id,
            "e2433ac3278279ac90b51abed3d4dd9057d9e1f66541ad9cdfd13762a30e5a43"
        );
    }

    #[test]
    fn wire_id_known_answer_deep_path() {
        // SHA-256 of "2-1-3"
        // echo -n "2-1-3" | sha256sum
        // = c00876d4d917a061ad5a377270e059994251eea9818733e6abfef69c6080625b
        let id = compute_wire_id("2-1-3");
        assert_eq!(
            id,
            "c00876d4d917a061ad5a377270e059994251eea9818733e6abfef69c6080625b"
        );
    }

    #[test]
    fn wire_id_length_and_charset() {
        let counter = IdCounter::new(String::new());
        for _ in 0..20 {
            let id = counter.mint();
            let wire = id.wire();
            // Must be exactly 64 hex characters.
            assert_eq!(wire.len(), 64);
            assert!(
                wire.chars().all(|c| c.is_ascii_hexdigit()),
                "wire ID contains non-hex character: {wire}"
            );
            // All lowercase hex per SHA-256 convention.
            assert!(
                wire.chars().all(|c| !c.is_ascii_uppercase()),
                "wire ID should be lowercase: {wire}"
            );
        }
    }

    #[test]
    fn wire_id_at_mint_matches_standalone() {
        // Verify the wire ID carried in OperationId matches compute_wire_id.
        let counter = IdCounter::new("prefix".to_owned());
        let id = counter.mint();
        assert_eq!(id.wire(), compute_wire_id(id.positional()));
    }

    // IDs minted at call site (creation order, not await order)

    #[tokio::test]
    async fn ids_minted_at_creation_not_await() {
        // The defining test: creating two builders claims IDs in CREATION
        // order. Awaiting in reverse order does not change the IDs.
        let counter = Arc::new(IdCounter::new(String::new()));

        // Simulate two builder creations by minting synchronously.
        let id_first = counter.mint();
        let id_second = counter.mint();

        // Assert creation order is preserved regardless of "await" order.
        assert_eq!(id_first.positional(), "1");
        assert_eq!(id_second.positional(), "2");
    }

    #[tokio::test]
    async fn ids_stable_under_interleaved_join() {
        // join! over builder creations: IDs are trivially ordered because
        // mint is synchronous and executes within the owning task.
        let counter = Arc::new(IdCounter::new(String::new()));

        let c1 = Arc::clone(&counter);
        let c2 = Arc::clone(&counter);

        // tokio::join! polls futures but mint happens before any poll.
        let (id_a, id_b) = tokio::join!(async move { c1.mint() }, async move { c2.mint() },);

        // Both mints happened in the single task running this test (tokio
        // join! does not spawn). The first branch mints first.
        assert_eq!(id_a.positional(), "1");
        assert_eq!(id_b.positional(), "2");
    }

    // Checkpoint-log pairing

    #[test]
    fn checkpoint_log_returns_stored_result() {
        let log = CheckpointLog::from_records(vec![(
            "1".to_owned(),
            CheckpointRecord {
                id: "wire-1".to_owned(),
                status: CheckpointStatus::Succeeded,
                result: Some(r#""hello""#.to_owned()),
                error_type: None,
                error_message: None,
                error_data: None,
                stack_trace: None,
                attempt: 0,
                invoke_result: None,
                invoke_error_type: None,
                invoke_error_message: None,
                invoke_error_data: None,
                invoke_stack_trace: None,
                replay_children: false,
                callback_id: None,
                op_type: None,
                sub_type: None,
                due_at: None,
                op_name: None,
                parent_id: None,
                start_timestamp: None,
                end_timestamp: None,
            },
        )]);

        let record = log.get("1");
        assert!(record.is_some());
        let record = record.unwrap();
        assert_eq!(record.status, CheckpointStatus::Succeeded);
        assert_eq!(record.result.as_deref(), Some(r#""hello""#));
    }

    #[test]
    fn checkpoint_log_miss_for_unknown_id() {
        let log = CheckpointLog::from_records(vec![(
            "1".to_owned(),
            CheckpointRecord {
                id: "wire-1".to_owned(),
                status: CheckpointStatus::Succeeded,
                result: Some(r"42".to_owned()),
                error_type: None,
                error_message: None,
                error_data: None,
                stack_trace: None,
                attempt: 0,
                invoke_result: None,
                invoke_error_type: None,
                invoke_error_message: None,
                invoke_error_data: None,
                invoke_stack_trace: None,
                replay_children: false,
                callback_id: None,
                op_type: None,
                sub_type: None,
                due_at: None,
                op_name: None,
                parent_id: None,
                start_timestamp: None,
                end_timestamp: None,
            },
        )]);

        assert!(log.get("2").is_none());
        assert!(log.get("unknown").is_none());
    }

    #[test]
    fn checkpoint_log_empty_always_miss() {
        let log = CheckpointLog::empty();
        assert!(log.get("1").is_none());
        assert!(log.get("anything").is_none());
    }

    // Targeted accessors (clone-free lookups)

    /// Builds a record with every string field populated, so the tests can
    /// assert the targeted accessors surface the right values without
    /// needing the full-record clone that `get` performs.
    fn full_record() -> CheckpointRecord {
        CheckpointRecord {
            id: "wire-1".to_owned(),
            status: CheckpointStatus::Failed,
            result: Some(r#""payload""#.to_owned()),
            error_type: Some("SomeError".to_owned()),
            error_message: Some("it broke".to_owned()),
            error_data: None,
            stack_trace: None,
            attempt: 3,
            invoke_result: Some(r#""invoke-payload""#.to_owned()),
            invoke_error_type: Some("InvokeError".to_owned()),
            invoke_error_message: Some("invoke broke".to_owned()),
            invoke_error_data: None,
            invoke_stack_trace: None,
            replay_children: true,
            callback_id: Some("cb-123".to_owned()),
            op_type: Some("Step".to_owned()),
            sub_type: Some("Step".to_owned()),
            due_at: None,
            op_name: Some("my-step".to_owned()),
            parent_id: None,
            start_timestamp: None,
            end_timestamp: None,
        }
    }

    #[test]
    fn status_view_carries_status_attempt_and_replay_children() {
        let log = CheckpointLog::from_records(vec![("1".to_owned(), full_record())]);

        let view = log.status_view("1");
        assert!(view.is_some());
        let view = view.unwrap();
        assert_eq!(view.status, CheckpointStatus::Failed);
        assert_eq!(view.attempt, 3);
        assert!(view.replay_children);

        // The view clones cheaply: only an `Unknown` status carries an
        // owned string.
        let clone = view.clone();
        assert_eq!(clone, view);

        assert!(log.status_view("missing").is_none());
    }

    #[test]
    fn contains_reports_existence_without_cloning() {
        let log = CheckpointLog::from_records(vec![("1".to_owned(), full_record())]);
        assert!(log.contains("1"));
        assert!(!log.contains("2"));
        assert!(!CheckpointLog::empty().contains("1"));
    }

    #[test]
    fn with_record_projects_only_what_the_closure_takes() {
        let log = CheckpointLog::from_records(vec![("1".to_owned(), full_record())]);

        // Project a single owned field.
        let callback_id = log.with_record("1", |r| r.callback_id.clone()).flatten();
        assert_eq!(callback_id.as_deref(), Some("cb-123"));

        // Project a borrowed comparison: nothing cloned at all.
        let is_failed = log.with_record("1", |r| r.status == CheckpointStatus::Failed);
        assert_eq!(is_failed, Some(true));

        // Miss: the closure never runs.
        let ran = log.with_record("missing", |_| true);
        assert!(ran.is_none());
    }

    #[test]
    fn get_still_returns_the_full_record() {
        let log = CheckpointLog::from_records(vec![("1".to_owned(), full_record())]);
        let record = log.get("1");
        assert!(record.is_some());
        let record = record.unwrap();
        assert_eq!(record.result.as_deref(), Some(r#""payload""#));
        assert_eq!(record.invoke_error_message.as_deref(), Some("invoke broke"));
        assert_eq!(record.op_name.as_deref(), Some("my-step"));
    }

    // Replay-mode detection

    #[test]
    fn replay_mode_with_checkpointed_operations() {
        // Log has records keyed by wire IDs (hashes) for positions 1 and 2.
        let wire1 = compute_wire_id("1");
        let wire2 = compute_wire_id("2");
        let log = Arc::new(CheckpointLog::from_records(vec![
            (
                wire1.clone(),
                CheckpointRecord {
                    id: wire1,
                    status: CheckpointStatus::Succeeded,
                    result: Some("a".to_owned()),
                    error_type: None,
                    error_message: None,
                    error_data: None,
                    stack_trace: None,
                    attempt: 0,
                    invoke_result: None,
                    invoke_error_type: None,
                    invoke_error_message: None,
                    invoke_error_data: None,
                    invoke_stack_trace: None,
                    replay_children: false,
                    callback_id: None,
                    op_type: None,
                    sub_type: None,
                    due_at: None,
                    op_name: None,
                    parent_id: None,
                    start_timestamp: None,
                    end_timestamp: None,
                },
            ),
            (
                wire2.clone(),
                CheckpointRecord {
                    id: wire2,
                    status: CheckpointStatus::Succeeded,
                    result: Some("b".to_owned()),
                    error_type: None,
                    error_message: None,
                    error_data: None,
                    stack_trace: None,
                    attempt: 0,
                    invoke_result: None,
                    invoke_error_type: None,
                    invoke_error_message: None,
                    invoke_error_data: None,
                    invoke_stack_trace: None,
                    replay_children: false,
                    callback_id: None,
                    op_type: None,
                    sub_type: None,
                    due_at: None,
                    op_name: None,
                    parent_id: None,
                    start_timestamp: None,
                    end_timestamp: None,
                },
            ),
        ]));

        let engine = EngineState::new_root(Arc::clone(&log));

        // Before any mint, next is "1" which has a record → replaying.
        assert!(engine.is_replaying());

        // Mint "1" → the record for "1" is terminal → replaying at "1".
        let id1 = engine.mint_id();
        assert_eq!(id1.positional(), "1");
        assert!(engine.is_replaying_at(id1.positional()));

        // Next would be "2" → still replaying.
        assert!(engine.is_replaying());

        // Mint "2" → replaying at "2".
        let id2 = engine.mint_id();
        assert_eq!(id2.positional(), "2");
        assert!(engine.is_replaying_at(id2.positional()));

        // Next would be "3" → no record → NOT replaying (live mode).
        assert!(!engine.is_replaying());
    }

    #[test]
    fn replay_mode_empty_log_never_replaying() {
        let log = Arc::new(CheckpointLog::empty());
        let engine = EngineState::new_root(log);

        assert!(!engine.is_replaying());
        let id = engine.mint_id();
        assert!(!engine.is_replaying_at(id.positional()));
    }

    #[test]
    fn replay_mode_non_terminal_record_still_replaying() {
        // A "Started" status is non-terminal: the operation re-executes.
        // But its record proves a prior invocation already claimed it, so
        // the code path leading to it is a re-run: the context reports
        // replaying until the claim (a started child context, map, or
        // parallel parent is re-entered to replay its nested operations).
        let wire1 = compute_wire_id("1");
        let log = Arc::new(CheckpointLog::from_records(vec![(
            wire1.clone(),
            CheckpointRecord {
                id: wire1,
                status: CheckpointStatus::Started,
                result: None,
                error_type: None,
                error_message: None,
                error_data: None,
                stack_trace: None,
                attempt: 0,
                invoke_result: None,
                invoke_error_type: None,
                invoke_error_message: None,
                invoke_error_data: None,
                invoke_stack_trace: None,
                replay_children: false,
                callback_id: None,
                op_type: None,
                sub_type: None,
                due_at: None,
                op_name: None,
                parent_id: None,
                start_timestamp: None,
                end_timestamp: None,
            },
        )]));

        let engine = EngineState::new_root(log);
        // Non-terminal record: STILL replaying: a prior invocation reached
        // this claim, so the code before it re-ran.
        assert!(engine.is_replaying());
        // The record is not terminal, so the operation itself re-executes.
        assert!(!engine.is_replaying_at("1"));
        // Past the started record: live.
        let _ = engine.mint_id();
        assert!(!engine.is_replaying());
    }

    #[test]
    fn replay_mode_child_context() {
        // Child context "2" has operations "2-1" and "2-2" checkpointed.
        let wire_2_1 = compute_wire_id("2-1");
        let wire_2_2 = compute_wire_id("2-2");
        let log = Arc::new(CheckpointLog::from_records(vec![
            (
                wire_2_1.clone(),
                CheckpointRecord {
                    id: wire_2_1,
                    status: CheckpointStatus::Succeeded,
                    result: Some("x".to_owned()),
                    error_type: None,
                    error_message: None,
                    error_data: None,
                    stack_trace: None,
                    attempt: 0,
                    invoke_result: None,
                    invoke_error_type: None,
                    invoke_error_message: None,
                    invoke_error_data: None,
                    invoke_stack_trace: None,
                    replay_children: false,
                    callback_id: None,
                    op_type: None,
                    sub_type: None,
                    due_at: None,
                    op_name: None,
                    parent_id: None,
                    start_timestamp: None,
                    end_timestamp: None,
                },
            ),
            (
                wire_2_2.clone(),
                CheckpointRecord {
                    id: wire_2_2,
                    status: CheckpointStatus::Failed,
                    result: None,
                    error_type: Some("StepError".to_owned()),
                    error_message: Some("oops".to_owned()),
                    error_data: None,
                    stack_trace: None,
                    attempt: 0,
                    invoke_result: None,
                    invoke_error_type: None,
                    invoke_error_message: None,
                    invoke_error_data: None,
                    invoke_stack_trace: None,
                    replay_children: false,
                    callback_id: None,
                    op_type: None,
                    sub_type: None,
                    due_at: None,
                    op_name: None,
                    parent_id: None,
                    start_timestamp: None,
                    end_timestamp: None,
                },
            ),
        ]));

        let engine = EngineState::new_child("2", log);

        // "2-1" is next → replaying.
        assert!(engine.is_replaying());

        let id1 = engine.mint_id();
        assert_eq!(id1.positional(), "2-1");
        assert!(engine.is_replaying_at(id1.positional()));

        // "2-2" next → still replaying (Failed is terminal).
        assert!(engine.is_replaying());

        let id2 = engine.mint_id();
        assert_eq!(id2.positional(), "2-2");
        assert!(engine.is_replaying_at(id2.positional()));

        // "2-3" next → no record → live.
        assert!(!engine.is_replaying());
    }

    /// A virtual child writes no record at its own counter ID. Its inner
    /// operations report the enclosing context as their parent, so they
    /// are direct records of the root. The replay scan must exclude them,
    /// or a handler that uses only native operations enters replay mode
    /// where the counter-only check stays live.
    #[test]
    fn replay_mode_ignores_virtual_child_records() {
        let log = Arc::new(CheckpointLog::from_records(vec![
            (compute_wire_id("1-1"), full_record()),
            (compute_wire_id("2"), full_record()),
        ]));

        let engine = EngineState::new_root(Arc::clone(&log));
        assert!(!engine.is_replaying());

        let id = engine.mint_id();
        assert_eq!(id.positional(), "1");
        assert!(engine.is_replaying());
    }

    /// An explicit-ID record is not counter-derived, so it keeps the
    /// context in replay mode until its claim.
    #[test]
    fn replay_mode_tracks_explicit_records_beside_virtual_children() {
        let log = Arc::new(CheckpointLog::from_records(vec![
            (compute_wire_id("1-1"), full_record()),
            (compute_wire_id("order-1"), full_record()),
        ]));

        let engine = EngineState::new_root(Arc::clone(&log));
        assert!(engine.is_replaying());

        let id = engine.claim_explicit_id("order-1");
        assert_eq!(id.positional(), "order-1");
        assert!(!engine.is_replaying());
    }
}
