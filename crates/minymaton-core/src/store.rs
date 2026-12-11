//! Durable state in SQLite: one writer connection in WAL mode with
//! `synchronous=FULL` and no busy timeout, plus a dedicated read-only WAL
//! connection for lock-free discovery queries.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::time::Duration;

use rmcp::model::{ReadResourceResult, RequestId};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Row, Transaction, TransactionBehavior,
    config::DbConfig, params,
};
use serde_json::{Value, json};

use crate::api::{
    AckOutcome, AckResult, DEFAULT_STREAM, EventDelivery, EventEnvelope, InboxRead, NextReceive,
    PublishResult, ReceiveResult, StartAt, StreamResult, SubscriptionEntry, SubscriptionResult,
    WaitReport,
};
use crate::error::{ErrorCode, ToolError};
use crate::ids::{
    BATCH_PREFIX, HANDLE_PREFIX, MESSAGE_PREFIX, monotonic_now, now, random_id, timestamp_key,
};
use crate::policy::{
    self, Access, Claim, Limits, MemberWrite, Members, Membership, ProvisionWrite,
};
use crate::wire::{
    RESULT_LIMIT, discovery_bytes, inbox_bytes, inbox_result, widest_batch_bytes, wire_bytes,
};

const SCHEMA: &str = "
CREATE TABLE streams (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    last_sequence INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    last_published_at TEXT
) STRICT;
CREATE TABLE events (
    stream_id INTEGER NOT NULL REFERENCES streams (id),
    sequence INTEGER NOT NULL,
    message_id TEXT NOT NULL UNIQUE,
    published_at TEXT NOT NULL,
    payload TEXT NOT NULL,
    sender_label TEXT,
    recipient_label TEXT,
    PRIMARY KEY (stream_id, sequence)
) STRICT, WITHOUT ROWID;
CREATE TABLE publishes (
    stream_id INTEGER NOT NULL REFERENCES streams (id),
    idempotency_key TEXT NOT NULL,
    request_digest BLOB NOT NULL,
    sequence INTEGER NOT NULL,
    PRIMARY KEY (stream_id, idempotency_key)
) STRICT, WITHOUT ROWID;
CREATE TABLE subscriptions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    handle TEXT NOT NULL UNIQUE,
    stream_id INTEGER NOT NULL REFERENCES streams (id),
    label TEXT NOT NULL,
    committed_sequence INTEGER NOT NULL,
    owner_generation INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    last_active_at TEXT NOT NULL,
    metadata TEXT,
    UNIQUE (stream_id, label)
) STRICT;
CREATE TABLE batches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL UNIQUE,
    subscription_id INTEGER NOT NULL REFERENCES subscriptions (id),
    first_sequence INTEGER NOT NULL,
    last_sequence INTEGER NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    sealed_at TEXT NOT NULL,
    acked_at TEXT
) STRICT;
CREATE UNIQUE INDEX batches_one_pending
    ON batches (subscription_id) WHERE acked_at IS NULL;
CREATE TABLE batch_aliases (
    batch_id TEXT PRIMARY KEY,
    batch_row INTEGER NOT NULL REFERENCES batches (id),
    last_sequence INTEGER NOT NULL
) STRICT, WITHOUT ROWID;
CREATE TABLE agents (
    name TEXT PRIMARY KEY,
    subscription_id INTEGER NOT NULL REFERENCES subscriptions (id)
) STRICT, WITHOUT ROWID;
CREATE TABLE agent_subscriptions (
    subscription_id INTEGER PRIMARY KEY REFERENCES subscriptions (id),
    agent TEXT NOT NULL
) STRICT, WITHOUT ROWID;
CREATE TABLE stream_members (
    stream_id INTEGER NOT NULL REFERENCES streams (id),
    caller TEXT NOT NULL,
    PRIMARY KEY (stream_id, caller)
) STRICT, WITHOUT ROWID;
CREATE TABLE publishers (
    stream_id INTEGER NOT NULL,
    sequence INTEGER NOT NULL,
    publisher TEXT NOT NULL,
    PRIMARY KEY (stream_id, sequence),
    FOREIGN KEY (stream_id, sequence) REFERENCES events (stream_id, sequence)
) STRICT, WITHOUT ROWID;
CREATE TABLE claims (
    claimed_message_id TEXT PRIMARY KEY REFERENCES events (message_id),
    stream_id INTEGER NOT NULL REFERENCES streams (id),
    claim_message_id TEXT NOT NULL REFERENCES events (message_id),
    claimed_by TEXT NOT NULL,
    publisher TEXT
) STRICT, WITHOUT ROWID;
CREATE TABLE enrollment (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    digest BLOB NOT NULL
) STRICT, WITHOUT ROWID;
";

/// Summary of a deleted stream for waking parked waiters and bound sessions.
#[derive(Clone, Debug)]
pub struct DeletedStream {
    pub stream_id: i64,
    pub subscription_ids: Vec<i64>,
    pub agent_keys: Vec<String>,
}

/// Summary of a deleted subscription for waking parked waiters and clearing bindings.
#[derive(Clone, Debug)]
pub struct DeletedSubscription {
    pub subscription_id: i64,
    pub label: String,
    pub bound_agent: Option<String>,
}

#[derive(Clone, Debug)]
pub struct PurgedStream {
    pub stream_id: i64,
    pub stream: String,
    pub deleted_count: u64,
    pub invalidated_batches: u64,
}

/// The queue's writes at the atomic queue-command boundary. Each method is one
/// all-or-nothing queue command; a backend decides how it stores and orders
/// them. [`crate::Queue`] owns argument validation, wake-up signals and the
/// receive wait, and reaches durable state only through this trait.
pub trait QueueStore: Send {
    /// Creates an empty stream; `stream_exists` if the name is taken. With
    /// `members` the stream is private to them and the creating `caller`.
    fn create_stream(
        &mut self,
        name: &str,
        access: &Access,
        members: Option<&[String]>,
    ) -> Result<StreamResult, ToolError>;

    /// Grants or revokes `member` on a private stream `access` belongs to,
    /// returning the result and the `stream_id` when membership changed.
    fn change_member(
        &mut self,
        name: &str,
        access: &Access,
        member: &str,
        change: Membership,
    ) -> Result<(StreamResult, Option<i64>), ToolError>;

    /// Opens a subscription labelled `label`, or the smallest free `agent-N`
    /// when `label` is `None`. `start_at` defaults to earliest for an explicit
    /// label and latest for a claimed one.
    fn claim_subscription(
        &mut self,
        stream: &str,
        access: &Access,
        label: Option<&str>,
        start_at: Option<StartAt>,
        metadata: Option<BTreeMap<String, Value>>,
    ) -> Result<(SubscriptionResult, i64, i64), ToolError>;

    /// Returns an existing subscription's handle, replacing its stored
    /// metadata when `metadata` is given.
    fn recover_subscription(
        &mut self,
        stream: &str,
        access: &Access,
        label: &str,
        metadata: Option<BTreeMap<String, Value>>,
    ) -> Result<(SubscriptionResult, i64, i64), ToolError>;

    /// Removes a subscription with its batches and bindings, returning the
    /// result, the removed subscription's id, and any unbound `agent_key`.
    fn delete_subscription(
        &mut self,
        stream: &str,
        access: &Access,
        label: &str,
    ) -> Result<(SubscriptionResult, i64, Option<String>), ToolError>;

    /// Ensures `stream` exists (when unbound) and binds `agent_key` to its own
    /// subscription labelled `label`, returning `(stream_id, subscription_id, handle)`.
    fn follow_stream(
        &mut self,
        agent_key: &str,
        label: &str,
        access: &Access,
        stream: &str,
    ) -> Result<(i64, i64, String), ToolError>;

    /// The `(stream_id, subscription_id, handle)` of the stream's subscription
    /// labelled `label`, creating the stream and subscription if missing.
    fn ensure_subscription(
        &mut self,
        stream: &str,
        label: &str,
        access: &Access,
    ) -> Result<(i64, i64, String), ToolError>;

    /// Atomically provisions a bound private channel with its reserved marker,
    /// refusing to overwrite any open or other-member stream.
    fn provision_channel(&mut self, channel: &str) -> Result<(), ToolError>;

    /// Whether this store enforces single-process `Signals` ownership so
    /// state-driven `sweep_idle` can safely consult in-memory wait guards.
    fn supports_idle_sweep(&self) -> bool {
        false
    }

    /// Deletes a stream and all of its durable state (events, publishes,
    /// publishers, claims, batches, batch_aliases, subscriptions, agent
    /// bindings, and stream_members).
    fn delete_stream(&mut self, name: &str) -> Result<DeletedStream, ToolError>;

    /// Deletes an explicit user-requested stream if permitted by policy,
    /// failing with `stream_not_found` if absent.
    fn delete_stream_for_access(
        &mut self,
        name: &str,
        access: &Access,
        pinned_stream: Option<&str>,
    ) -> Result<DeletedStream, ToolError>;

    /// Atomically deletes the named streams permitted by policy, skipping absent
    /// names and aborting without changes if any named stream is forbidden or invalid.
    fn delete_streams(
        &mut self,
        names: &[String],
        access: &Access,
        pinned_stream: Option<&str>,
    ) -> Result<(Vec<String>, Vec<DeletedStream>), ToolError>;

    /// State-driven sweep of idle accessible streams (never time-based).
    fn sweep_idle_streams(
        &mut self,
        access: &Access,
        keep: &[String],
        waiting: &HashSet<i64>,
        pinned_stream: Option<&str>,
    ) -> Result<(Vec<String>, Vec<DeletedStream>), ToolError>;

    /// Atomically deletes multiple subscriptions on `stream`, skipping absent
    /// labels and aborting without changes if any named label is pinned.
    fn delete_subscriptions_bulk(
        &mut self,
        stream: &str,
        access: &Access,
        labels: &[String],
        pinned_label: Option<&str>,
    ) -> Result<(String, Vec<DeletedSubscription>), ToolError>;

    /// State-driven sweep of idle subscriptions on `stream` (never time-based).
    fn sweep_idle_subscriptions(
        &mut self,
        stream: &str,
        access: &Access,
        keep: &[String],
        waiting: &HashSet<i64>,
        pinned_label: Option<&str>,
    ) -> Result<(String, Vec<DeletedSubscription>), ToolError>;

    /// Deletes events published at or before `cutoff`, retaining streams and
    /// subscriptions. Pending batches that intersect deleted history are
    /// invalidated and their IDs become unacknowledgeable.
    fn purge_events(
        &mut self,
        streams: &[String],
        cutoff_key: &str,
        access: &Access,
    ) -> Result<Vec<PurgedStream>, ToolError>;

    /// Atomically verifies the expected active enrollment digest, provisions
    /// every bound channel in `channels`, and records `digest` as the active
    /// enrollment digest. Returns `true` when the stored digest changed.
    fn activate_enrollment(
        &mut self,
        channels: &[String],
        digest: [u8; 32],
        expected: Option<[u8; 32]>,
    ) -> Result<bool, ToolError>;

    /// Commits one event, or returns the original result for a retry with the
    /// same key and digest, applying `publication.ack` in the same commit.
    fn publish(&mut self, publication: Publication<'_>) -> Result<Published, ToolError>;

    /// Applies any ACK and, for a receiving call, takes a new ownership
    /// generation. A refused ACK changes nothing.
    fn admit(
        &mut self,
        handle: &str,
        access: &Access,
        ack: Option<&str>,
        take_ownership: bool,
    ) -> Result<Admission, ToolError>;

    /// What this receive delivers: superseded if it no longer owns the
    /// subscription, else the pending batch, else a batch sealed from the
    /// backlog under `bounds`.
    fn select(
        &mut self,
        admission: &Admission,
        bounds: &Bounds,
        id: &RequestId,
    ) -> Result<Selection, ToolError>;

    /// Snapshots `batch` for sending and records the delivery attempt in one
    /// commit, unless ownership moved, the batch was acknowledged meanwhile,
    /// or the result does not fit `bounds`.
    fn release(
        &mut self,
        admission: &Admission,
        batch: &Batch,
        wait: WaitReport,
        bounds: &Bounds,
        id: &RequestId,
        modern: bool,
    ) -> Result<ReceiveResult, ToolError>;

    /// `resources/read` of an inbox: the pending batch, or one sealed from the
    /// backlog, with its attempt recorded. Acknowledges nothing.
    fn read_inbox(
        &mut self,
        handle: &str,
        access: &Access,
        uri: &str,
        id: &RequestId,
        modern: bool,
    ) -> Result<ReadResourceResult, ToolError>;

    /// The description's pending batch, sealing one up to `max_bytes` when none
    /// is pending; with `extend`, a pending batch grows to take newer backlog.
    fn read_description(
        &mut self,
        handle: &str,
        access: &Access,
        id: &RequestId,
        max_bytes: u64,
        extend: bool,
    ) -> Result<Value, ToolError>;

    /// The pending batch exactly as the description shows it, or
    /// `{"status":"empty"}`. Seals nothing and records no attempt.
    fn pending_description(&mut self, handle: &str, access: &Access) -> Result<Value, ToolError>;
}

/// The queue's read-only discovery, served beside [`QueueStore`] so listings
/// never wait behind a write.
pub trait QueueReader: Send {
    /// One page of the streams `access` may use.
    fn list_streams(
        &self,
        access: &Access,
        after: Option<&str>,
        limit: u64,
    ) -> Result<StreamResult, ToolError>;

    /// One page of the stream's subscriptions; `waiting` holds the ids of
    /// subscriptions with a receive parked in this process.
    fn list_subscriptions(
        &self,
        stream: &str,
        access: &Access,
        after: Option<&str>,
        limit: u64,
        waiting: &HashSet<i64>,
    ) -> Result<SubscriptionResult, ToolError>;

    /// The `(stream_id, subscription_id, stream, label, handle)` the `agent_key`
    /// follows, if it follows one.
    fn agent_binding(&self, agent_key: &str) -> Result<Option<AgentBindingRow>, ToolError>;

    /// Whether the subscription has a pending batch or undelivered backlog.
    fn inbox_unread(&self, subscription_id: i64) -> Result<bool, ToolError>;

    /// Whether the subscription has at least one visible event with
    /// `sequence > after_sequence`.
    fn has_visible_after(
        &self,
        subscription_id: i64,
        after_sequence: u64,
    ) -> Result<bool, ToolError>;

    /// The subscription id and stream id behind an inbox handle.
    fn inbox(&self, handle: &str) -> Result<(i64, i64), ToolError>;

    /// `stream_forbidden` unless `access` may use the stream.
    fn check_access(&self, stream_id: i64, access: &Access) -> Result<(), ToolError>;

    /// The active cluster enrollment digest, if one has been activated.
    fn enrollment_digest(&self) -> Result<Option<[u8; 32]>, ToolError>;
}

/// One `publish` command. `digest` identifies the request for idempotent
/// retries: the same `key` with a different digest is a conflict.
#[derive(Clone, Copy, Debug)]
pub struct Publication<'a> {
    pub stream: &'a str,
    pub key: &'a str,
    /// The payload as JSON text.
    pub payload: &'a str,
    pub sender_label: Option<&'a str>,
    pub recipient_label: Option<&'a str>,
    pub ack: Option<&'a str>,
    /// The caller access publishing; `access.caller` is recorded on the event.
    pub access: &'a Access,
    /// The `message_id` this publish claims for `sender_label`.
    pub claims: Option<&'a str>,
    pub digest: &'a [u8],
}

/// The SQLite [`QueueStore`]: one writer connection.
pub struct Store {
    conn: Connection,
    limits: Limits,
    _lock: Option<std::fs::File>,
}

/// The SQLite [`QueueReader`]: one read-only WAL connection.
pub struct Reader {
    conn: Connection,
}

/// A receive admitted to a subscription, with any ACK it applied.
#[derive(Clone, Debug)]
pub struct Admission {
    pub subscription_id: i64,
    pub stream_id: i64,
    pub handle: String,
    /// The ownership generation this receive took; ACK-only calls take none.
    pub generation: i64,
    pub ack: Option<AckResult>,
    /// The subscription's new committed sequence if `ack` committed a batch.
    pub acked_sequence: Option<u64>,
    /// The caller access the receive runs for; its access is checked again
    /// before anything is delivered.
    pub access: Access,
}

/// One receive's effective bounds.
#[derive(Clone, Debug)]
pub struct Bounds {
    pub max_events: u64,
    /// The caller's `max_bytes`, capped at the result limit.
    pub max_bytes: u64,
    pub wait: bool,
}

impl Bounds {
    pub fn next_receive(&self, handle: &str) -> NextReceive {
        NextReceive {
            handle: handle.to_owned(),
            max_events: self.max_events,
            max_bytes: self.max_bytes,
            wait: self.wait,
        }
    }
}

/// A sealed batch: `row_id` is the backend's own key for it and `batch_id`
/// the ID clients acknowledge.
#[derive(Clone, Debug)]
pub struct Batch {
    pub row_id: i64,
    pub batch_id: String,
}

pub enum Selection {
    /// A newer receive owns the subscription, or the subscription was deleted.
    Superseded,
    /// The subscription's unacknowledged batch.
    Pending(Batch),
    /// A batch sealed just now from the backlog.
    Sealed(Batch),
    /// Nothing to deliver.
    Empty,
}

pub struct Published {
    pub result: PublishResult,
    /// The stream and sequence committed, or `None` for an idempotent retry.
    pub commit: Option<(i64, u64)>,
    /// The subscription handle whose pending batch was committed by `ack`.
    pub acked_handle: Option<String>,
    /// The subscription id and committed sequence when `ack` committed a batch.
    pub acked_subscription: Option<(i64, u64)>,
}

impl Reader {
    pub fn open(path: &Path) -> Result<Self, String> {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(path, flags)
            .map_err(|error| format!("cannot open reader {}: {error}", path.display()))?;
        conn.busy_timeout(Duration::ZERO)
            .map_err(|error| format!("cannot configure reader {}: {error}", path.display()))?;
        Ok(Self { conn })
    }
}

impl QueueReader for Reader {
    fn list_streams(
        &self,
        access: &Access,
        after: Option<&str>,
        limit: u64,
    ) -> Result<StreamResult, ToolError> {
        list_streams_on(&self.conn, access, after, limit)
    }

    fn list_subscriptions(
        &self,
        stream: &str,
        access: &Access,
        after: Option<&str>,
        limit: u64,
        waiting: &HashSet<i64>,
    ) -> Result<SubscriptionResult, ToolError> {
        list_subscriptions_on(&self.conn, stream, access, after, limit, waiting)
    }

    fn agent_binding(&self, agent_key: &str) -> Result<Option<AgentBindingRow>, ToolError> {
        agent_binding_on(&self.conn, agent_key)
    }

    fn inbox_unread(&self, subscription_id: i64) -> Result<bool, ToolError> {
        inbox_unread_on(&self.conn, subscription_id)
    }

    fn has_visible_after(
        &self,
        subscription_id: i64,
        after_sequence: u64,
    ) -> Result<bool, ToolError> {
        has_visible_after_on(&self.conn, subscription_id, after_sequence)
    }

    fn inbox(&self, handle: &str) -> Result<(i64, i64), ToolError> {
        inbox_on(&self.conn, handle)
    }

    fn check_access(&self, stream_id: i64, access: &Access) -> Result<(), ToolError> {
        check_access(&self.conn, stream_id, access)
    }

    fn enrollment_digest(&self) -> Result<Option<[u8; 32]>, ToolError> {
        enrollment_digest_on(&self.conn)
    }
}

impl Store {
    pub fn open(path: &Path) -> Result<Self, String> {
        Self::open_with_limits(path, Limits::default())
    }

    /// Opens the queue database at `path`, creating and laying out a new one
    /// when `path` is missing or holds an empty database, in one transaction.
    /// An existing database must hold exactly the objects [`SCHEMA`] lays
    /// out, each laid out the same way: one laid out
    /// otherwise, partly or in an older form, is refused before anything
    /// locks, lays out, prepares or checkpoints it, as
    /// [`Self::open_existing_with_limits`] refuses it. A correctly laid out
    /// queue still missing its default stream opens, so that enrollment can
    /// finish it.
    pub fn open_with_limits(path: &Path, limits: Limits) -> Result<Self, String> {
        Self::open_checked(path, limits, false)
    }

    /// Opens the queue database at `path` only if it already holds the whole
    /// queue, laid out as [`SCHEMA`], and the default stream. A missing, empty,
    /// partial or malformed database is refused before anything creates,
    /// locks, prepares or checkpoints it: the check reads it through
    /// [`open_untouched`], and the store's own connection opens without create
    /// and only once the check has passed.
    pub fn open_existing_with_limits(path: &Path, limits: Limits) -> Result<Self, String> {
        Self::open_checked(path, limits, true)
    }

    fn open_checked(path: &Path, limits: Limits, existing: bool) -> Result<Self, String> {
        let layout = |conn: &Connection| {
            queue_layout(conn).map_err(|error| format!("cannot read {}: {error}", path.display()))
        };
        let admitted = |layout: Layout| match layout {
            Layout::Queue { default_stream } => default_stream || !existing,
            Layout::Empty => !existing,
            Layout::Other => false,
        };
        let refused = || format!("{} holds no Minymaton queue", path.display());
        let fresh = !existing && !path.exists();
        if !fresh {
            // A write-ahead log without its shared-memory index cannot be
            // read without rebuilding the index, and a writable connection
            // would fold the log into the database when it closes.
            if sidecar_exists(path, "-wal") && !sidecar_exists(path, "-shm") {
                return Err(format!(
                    "{} has a write-ahead log without its -shm index",
                    path.display()
                ));
            }
            if !admitted(layout(&open_untouched(path)?)?) {
                return Err(refused());
            }
        }
        let lock = lock_queue(path)?;
        let mut flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        if !existing {
            flags |= OpenFlags::SQLITE_OPEN_CREATE;
        }
        let mut conn = Connection::open_with_flags(path, flags)
            .map_err(|error| format!("cannot open {}: {error}", path.display()))?;
        let checkpoint_on_close = |conn: &Connection, checkpoint: bool| {
            conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, !checkpoint)
                .map_err(|error| format!("cannot prepare {}: {error}", path.display()))
        };
        // Under the lock, the connection the store keeps must see the same
        // queue; until it does, closing it must not checkpoint the log.
        checkpoint_on_close(&conn, false)?;
        let found = layout(&conn)?;
        if !admitted(found) {
            return Err(refused());
        }
        checkpoint_on_close(&conn, true)?;
        configure_connection(&conn)
            .map_err(|error| format!("cannot prepare {}: {error}", path.display()))?;
        if matches!(found, Layout::Empty) {
            // One transaction lays out the whole schema, so no crash can
            // leave a partial queue behind.
            let prepare =
                |error: rusqlite::Error| format!("cannot prepare {}: {error}", path.display());
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(prepare)?;
            tx.execute_batch(SCHEMA).map_err(prepare)?;
            tx.commit().map_err(prepare)?;
        }
        Ok(Self {
            conn,
            limits,
            _lock: Some(lock),
        })
    }

    pub fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    fn create_subscription(
        &mut self,
        stream: &str,
        label: &str,
        access: &Access,
    ) -> Result<(SubscriptionResult, i64, i64), ToolError> {
        self.claim_subscription(stream, access, Some(label), Some(StartAt::Earliest), None)
    }
}

impl QueueStore for Store {
    fn create_stream(
        &mut self,
        name: &str,
        access: &Access,
        members: Option<&[String]>,
    ) -> Result<StreamResult, ToolError> {
        let initial = policy::initial_members(access, members)?;
        let tx = self.write()?;
        check_enrollment(&tx, access)?;
        let exists = tx
            .query_row("SELECT 1 FROM streams WHERE name = ?1", [name], |_| Ok(()))
            .optional()?
            .is_some();
        if exists {
            return Err(ToolError::new(
                ErrorCode::StreamExists,
                format!("a stream named {name:?} already exists"),
            ));
        }
        tx.execute(
            "INSERT INTO streams (name, created_at) VALUES (?1, ?2)",
            params![name, now()],
        )?;
        let stream_id = tx.last_insert_rowid();
        for member in initial {
            tx.execute(
                "INSERT INTO stream_members (stream_id, caller) VALUES (?1, ?2)",
                params![stream_id, member],
            )?;
        }
        tx.commit()?;
        Ok(StreamResult::Created {
            stream: name.to_owned(),
        })
    }

    fn change_member(
        &mut self,
        name: &str,
        access: &Access,
        member: &str,
        change: Membership,
    ) -> Result<(StreamResult, Option<i64>), ToolError> {
        let tx = self.write()?;
        check_enrollment(&tx, access)?;
        let stream_id = stream_id(&tx, name)?;
        let target_is_member = members(&tx, stream_id, Some(member))?.includes_caller;
        let (write, result) = policy::change_member(
            name,
            members(&tx, stream_id, policy::member_key(access).as_deref())?,
            access,
            member,
            target_is_member,
            change,
        )?;
        let changed_stream = match write {
            MemberWrite::Insert => {
                tx.execute(
                    "INSERT INTO stream_members (stream_id, caller) VALUES (?1, ?2)",
                    params![stream_id, member],
                )?;
                Some(stream_id)
            }
            MemberWrite::Delete => {
                tx.execute(
                    "DELETE FROM stream_members WHERE stream_id = ?1 AND caller = ?2",
                    params![stream_id, member],
                )?;
                Some(stream_id)
            }
            MemberWrite::Nothing => None,
        };
        tx.commit()?;
        Ok((result, changed_stream))
    }

    fn claim_subscription(
        &mut self,
        stream: &str,
        access: &Access,
        label: Option<&str>,
        start_at: Option<StartAt>,
        metadata: Option<BTreeMap<String, Value>>,
    ) -> Result<(SubscriptionResult, i64, i64), ToolError> {
        let limits = self.limits;
        let tx = self.write()?;
        let stream_id = stream_id(&tx, stream)?;
        check_access(&tx, stream_id, access)?;
        let effective_start = start_at.unwrap_or(match label {
            Some(_) => StartAt::Earliest,
            None => StartAt::Latest,
        });
        let assigned;
        let label = match label {
            Some(label) => label,
            None => {
                let mut statement =
                    tx.prepare("SELECT label FROM subscriptions WHERE stream_id = ?1")?;
                let labels = statement
                    .query_map([stream_id], |row| row.get::<_, String>(0))?
                    .collect::<Result<std::collections::HashSet<_>, _>>()?;
                assigned = (1..)
                    .map(|number: u64| format!("agent-{number}"))
                    .find(|label| !labels.contains(label))
                    .ok_or_else(|| ToolError::internal("no free agent label"))?;
                &assigned
            }
        };
        let taken = tx
            .query_row(
                "SELECT 1 FROM subscriptions WHERE stream_id = ?1 AND label = ?2",
                params![stream_id, label],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if taken {
            return Err(ToolError::new(
                ErrorCode::SubscriptionExists,
                format!(
                    "stream {stream:?} already has a subscription labelled {label:?}; recover it only if this is your own earlier subscription"
                ),
            ));
        }
        let sub_count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM subscriptions WHERE stream_id = ?1",
            [stream_id],
            |row| row.get(0),
        )?;
        policy::check_subscription_budget(
            stream,
            access,
            usize::try_from(sub_count).unwrap_or(usize::MAX),
            limits,
        )?;
        let start_sequence: i64 = match effective_start {
            StartAt::Earliest => tx.query_row(
                "SELECT COALESCE(
                     (SELECT MIN(sequence) - 1 FROM events WHERE stream_id = ?1),
                     last_sequence)
                 FROM streams WHERE id = ?1",
                [stream_id],
                |row| row.get(0),
            )?,
            StartAt::Latest => tx.query_row(
                "SELECT last_sequence FROM streams WHERE id = ?1",
                [stream_id],
                |row| row.get(0),
            )?,
        };
        let handle = random_id(HANDLE_PREFIX)?;
        let timestamp = now();
        let metadata_json = metadata
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|error| ToolError::internal(format!("cannot serialize metadata: {error}")))?;
        tx.execute(
            "INSERT INTO subscriptions (handle, stream_id, label, committed_sequence, created_at, last_active_at, metadata)
             VALUES (?1, ?2, ?3, ?4, ?5, ?5, ?6)",
            params![handle, stream_id, label, start_sequence, timestamp, metadata_json],
        )?;
        let subscription_id = tx.last_insert_rowid();
        tx.commit()?;
        Ok((
            SubscriptionResult::Created {
                handle,
                stream: stream.to_owned(),
                label: label.to_owned(),
                metadata,
            },
            stream_id,
            subscription_id,
        ))
    }

    fn recover_subscription(
        &mut self,
        stream: &str,
        access: &Access,
        label: &str,
        metadata: Option<BTreeMap<String, Value>>,
    ) -> Result<(SubscriptionResult, i64, i64), ToolError> {
        let tx = self.write()?;
        let stream_id = stream_id(&tx, stream)?;
        check_access(&tx, stream_id, access)?;
        let (subscription_id, handle, stored_metadata): (i64, String, Option<String>) = tx
            .query_row(
                "SELECT id, handle, metadata FROM subscriptions WHERE stream_id = ?1 AND label = ?2",
                params![stream_id, label],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?
            .ok_or_else(|| {
                ToolError::new(
                    ErrorCode::SubscriptionNotFound,
                    format!("stream {stream:?} has no subscription labelled {label:?}"),
                )
            })?;
        let effective_metadata = match metadata {
            Some(updated) => {
                let metadata_json = serde_json::to_string(&updated).map_err(|error| {
                    ToolError::internal(format!("cannot serialize metadata: {error}"))
                })?;
                tx.execute(
                    "UPDATE subscriptions SET last_active_at = ?3, metadata = ?4 WHERE stream_id = ?1 AND label = ?2",
                    params![stream_id, label, now(), metadata_json],
                )?;
                Some(updated)
            }
            None => {
                tx.execute(
                    "UPDATE subscriptions SET last_active_at = ?3 WHERE stream_id = ?1 AND label = ?2",
                    params![stream_id, label, now()],
                )?;
                parse_metadata(stored_metadata)?
            }
        };
        tx.commit()?;
        Ok((
            SubscriptionResult::Recovered {
                handle,
                stream: stream.to_owned(),
                label: label.to_owned(),
                metadata: effective_metadata,
            },
            stream_id,
            subscription_id,
        ))
    }

    fn supports_idle_sweep(&self) -> bool {
        true
    }

    fn delete_subscription(
        &mut self,
        stream: &str,
        access: &Access,
        label: &str,
    ) -> Result<(SubscriptionResult, i64, Option<String>), ToolError> {
        let tx = self.write()?;
        let stream_id = stream_id(&tx, stream)?;
        check_access(&tx, stream_id, access)?;
        let subscription_id: i64 = tx
            .query_row(
                "SELECT id FROM subscriptions WHERE stream_id = ?1 AND label = ?2",
                params![stream_id, label],
                |row| row.get(0),
            )
            .optional()?
            .ok_or_else(|| {
                ToolError::new(
                    ErrorCode::SubscriptionNotFound,
                    format!("stream {stream:?} has no subscription labelled {label:?}"),
                )
            })?;
        let bound_agent = delete_subscription_row_tx(&tx, subscription_id)?;
        tx.commit()?;
        Ok((
            SubscriptionResult::Deleted {
                stream: stream.to_owned(),
                label: label.to_owned(),
            },
            subscription_id,
            bound_agent,
        ))
    }

    fn delete_subscriptions_bulk(
        &mut self,
        stream: &str,
        access: &Access,
        labels: &[String],
        pinned_label: Option<&str>,
    ) -> Result<(String, Vec<DeletedSubscription>), ToolError> {
        let mut unique = Vec::new();
        let mut seen = HashSet::new();
        for label in labels {
            if seen.insert(label.as_str()) {
                unique.push(label.as_str());
            }
        }
        let tx = self.write()?;
        check_enrollment(&tx, access)?;
        let stream_id = stream_id(&tx, stream)?;
        check_access(&tx, stream_id, access)?;
        let mut targets = Vec::new();
        for label in unique {
            policy::check_delete_subscription(stream, label, pinned_label)?;
            let sub_id: Option<i64> = tx
                .query_row(
                    "SELECT id FROM subscriptions WHERE stream_id = ?1 AND label = ?2",
                    params![stream_id, label],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(subscription_id) = sub_id {
                targets.push((subscription_id, label.to_owned()));
            }
        }
        let mut deleted = Vec::with_capacity(targets.len());
        for (subscription_id, label) in targets {
            let bound_agent = delete_subscription_row_tx(&tx, subscription_id)?;
            deleted.push(DeletedSubscription {
                subscription_id,
                label,
                bound_agent,
            });
        }
        tx.commit()?;
        Ok((stream.to_owned(), deleted))
    }

    fn sweep_idle_subscriptions(
        &mut self,
        stream: &str,
        access: &Access,
        keep: &[String],
        waiting: &HashSet<i64>,
        pinned_label: Option<&str>,
    ) -> Result<(String, Vec<DeletedSubscription>), ToolError> {
        let tx = self.write()?;
        check_enrollment(&tx, access)?;
        let stream_id = stream_id(&tx, stream)?;
        check_access(&tx, stream_id, access)?;
        let rows = {
            let mut stmt = tx.prepare(
                "SELECT s.id, s.label, a.agent
                 FROM subscriptions s
                 LEFT JOIN agent_subscriptions a ON a.subscription_id = s.id
                 WHERE s.stream_id = ?1
                 ORDER BY s.label ASC",
            )?;
            stmt.query_map([stream_id], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        let mut deleted = Vec::new();
        for (subscription_id, label, bound_agent) in rows {
            let is_waiting = waiting.contains(&subscription_id);
            let is_followed = bound_agent.is_some();
            if policy::is_subscription_sweepable(
                &label,
                is_waiting,
                is_followed,
                keep,
                pinned_label,
            ) {
                let bound_agent = delete_subscription_row_tx(&tx, subscription_id)?;
                deleted.push(DeletedSubscription {
                    subscription_id,
                    label,
                    bound_agent,
                });
            }
        }
        tx.commit()?;
        Ok((stream.to_owned(), deleted))
    }

    /// Ensures `stream` exists (when unbound) and binds `agent_key` to its own
    /// subscription labelled `label` on `stream` in one transaction, reusing an
    /// earlier `follow`-created subscription for `agent_key` and refusing to
    /// hijack an unbound subscription claimed by another client.
    fn follow_stream(
        &mut self,
        agent_key: &str,
        label: &str,
        access: &Access,
        stream: &str,
    ) -> Result<(i64, i64, String), ToolError> {
        let limits = self.limits;
        let tx = self.write()?;
        check_enrollment(&tx, access)?;
        if access.channel.is_none() {
            tx.execute(
                "INSERT INTO streams (name, created_at) VALUES (?1, ?2)
                 ON CONFLICT (name) DO NOTHING",
                params![stream, now()],
            )?;
        }
        let stream_id = stream_id(&tx, stream)?;
        check_access(&tx, stream_id, access)?;
        let existing: Option<(i64, String, bool)> = tx
            .query_row(
                "SELECT subscriptions.id,
                        subscriptions.handle,
                        EXISTS (
                            SELECT 1 FROM agent_subscriptions
                            WHERE subscription_id = subscriptions.id AND agent = ?2
                        )
                 FROM subscriptions
                 WHERE subscriptions.stream_id = ?1 AND subscriptions.label = ?3",
                params![stream_id, agent_key, label],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let (subscription_id, handle) = match existing {
            Some((subscription_id, handle, true)) => {
                tx.execute(
                    "UPDATE subscriptions SET last_active_at = ?2 WHERE id = ?1",
                    params![subscription_id, now()],
                )?;
                (subscription_id, handle)
            }
            Some((_, _, false)) => {
                return Err(ToolError::new(
                    ErrorCode::SubscriptionExists,
                    format!(
                        "stream {stream:?} already has an unbound subscription labelled {label:?}; choose another stream or agent endpoint"
                    ),
                ));
            }
            None => {
                let sub_count: i64 = tx.query_row(
                    "SELECT COUNT(*) FROM subscriptions WHERE stream_id = ?1",
                    [stream_id],
                    |row| row.get(0),
                )?;
                policy::check_subscription_budget(
                    stream,
                    access,
                    usize::try_from(sub_count).unwrap_or(usize::MAX),
                    limits,
                )?;
                let floor: i64 = tx.query_row(
                    "SELECT COALESCE(
                         (SELECT MIN(sequence) - 1 FROM events WHERE stream_id = ?1),
                         last_sequence)
                     FROM streams WHERE id = ?1",
                    [stream_id],
                    |row| row.get(0),
                )?;
                let handle = random_id(HANDLE_PREFIX)?;
                let timestamp = now();
                tx.execute(
                    "INSERT INTO subscriptions (handle, stream_id, label, committed_sequence, created_at, last_active_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?5)",
                    params![handle, stream_id, label, floor, timestamp],
                )?;
                (tx.last_insert_rowid(), handle)
            }
        };
        tx.execute(
            "INSERT INTO agent_subscriptions (subscription_id, agent)
             VALUES (?1, ?2)
             ON CONFLICT (subscription_id) DO NOTHING",
            params![subscription_id, agent_key],
        )?;
        tx.execute(
            "INSERT INTO agents (name, subscription_id)
             VALUES (?1, ?2)
             ON CONFLICT (name) DO UPDATE SET subscription_id = excluded.subscription_id",
            params![agent_key, subscription_id],
        )?;
        tx.commit()?;
        Ok((stream_id, subscription_id, handle))
    }

    fn ensure_subscription(
        &mut self,
        stream: &str,
        label: &str,
        access: &Access,
    ) -> Result<(i64, i64, String), ToolError> {
        if access.channel.as_deref() == Some(stream) {
            self.provision_channel(stream)?;
        } else {
            match self.create_stream(stream, access, None) {
                Ok(_) => {}
                Err(error) if error.code == ErrorCode::StreamExists => {}
                Err(error) => return Err(error),
            }
        }
        let (subscription, stream_id, subscription_id) =
            match self.create_subscription(stream, label, access) {
                Ok(created) => created,
                Err(error) if error.code == ErrorCode::SubscriptionExists => {
                    self.recover_subscription(stream, access, label, None)?
                }
                Err(error) => return Err(error),
            };
        match subscription {
            SubscriptionResult::Created { handle, .. }
            | SubscriptionResult::Recovered { handle, .. } => {
                Ok((stream_id, subscription_id, handle))
            }
            SubscriptionResult::Deleted { .. }
            | SubscriptionResult::DeletedBulk { .. }
            | SubscriptionResult::Swept { .. }
            | SubscriptionResult::Listed { .. } => Err(ToolError::internal(
                "subscription creation returned an unexpected status",
            )),
        }
    }

    fn provision_channel(&mut self, channel: &str) -> Result<(), ToolError> {
        let limits = self.limits;
        let tx = self.write()?;
        provision_channel_tx(&tx, channel, limits)?;
        tx.commit()?;
        Ok(())
    }

    fn delete_stream(&mut self, name: &str) -> Result<DeletedStream, ToolError> {
        let tx = self.write()?;
        let stream_id = match stream_id(&tx, name) {
            Err(error) if error.code == ErrorCode::StreamNotFound => {
                return Err(match stream_id(&tx, DEFAULT_STREAM) {
                    Ok(_) => error,
                    Err(missing) if missing.code == ErrorCode::StreamNotFound => {
                        queue_not_initialized("the database")
                    }
                    Err(other) => other,
                });
            }
            found => found?,
        };
        let existing_members = stream_members_on(&tx, stream_id)?;
        policy::check_retire_channel(name, &existing_members)?;
        let deleted = delete_stream_row_tx(&tx, stream_id)?;
        tx.commit()?;
        Ok(deleted)
    }

    fn delete_stream_for_access(
        &mut self,
        name: &str,
        access: &Access,
        pinned_stream: Option<&str>,
    ) -> Result<DeletedStream, ToolError> {
        let tx = self.write()?;
        check_enrollment(&tx, access)?;
        policy::check_delete_stream_name(name, access, pinned_stream)?;
        let stream_id = stream_id(&tx, name)?;
        let raw_members = stream_members_on(&tx, stream_id)?;
        let (has_channel_marker, members) = summarize_members(&raw_members, access);
        policy::check_delete_stream(name, members, has_channel_marker, access, pinned_stream)?;
        let deleted = delete_stream_row_tx(&tx, stream_id)?;
        tx.commit()?;
        Ok(deleted)
    }

    fn delete_streams(
        &mut self,
        names: &[String],
        access: &Access,
        pinned_stream: Option<&str>,
    ) -> Result<(Vec<String>, Vec<DeletedStream>), ToolError> {
        let mut unique = Vec::new();
        let mut seen = HashSet::new();
        for name in names {
            if seen.insert(name.as_str()) {
                unique.push(name.as_str());
            }
        }
        let tx = self.write()?;
        check_enrollment(&tx, access)?;
        if !access.is_valid() || access.channel.is_some() {
            return Err(policy::stream_forbidden(access));
        }
        let mut targets = Vec::new();
        for name in unique {
            policy::check_delete_stream_name(name, access, pinned_stream)?;
            let sid: Option<i64> = tx
                .query_row("SELECT id FROM streams WHERE name = ?1", [name], |row| {
                    row.get(0)
                })
                .optional()?;
            let Some(sid) = sid else {
                continue;
            };
            let raw_members = stream_members_on(&tx, sid)?;
            let (has_channel_marker, members) = summarize_members(&raw_members, access);
            policy::check_delete_stream(name, members, has_channel_marker, access, pinned_stream)?;
            targets.push((sid, name.to_owned()));
        }
        let mut deleted_names = Vec::with_capacity(targets.len());
        let mut deleted_streams = Vec::with_capacity(targets.len());
        for (sid, name) in targets {
            deleted_streams.push(delete_stream_row_tx(&tx, sid)?);
            deleted_names.push(name);
        }
        tx.commit()?;
        Ok((deleted_names, deleted_streams))
    }

    fn sweep_idle_streams(
        &mut self,
        access: &Access,
        keep: &[String],
        waiting: &HashSet<i64>,
        pinned_stream: Option<&str>,
    ) -> Result<(Vec<String>, Vec<DeletedStream>), ToolError> {
        let tx = self.write()?;
        check_enrollment(&tx, access)?;
        if !access.is_valid() {
            return Err(policy::stream_forbidden(access));
        }
        let streams = {
            let mut stmt = tx.prepare("SELECT id, name FROM streams ORDER BY name ASC")?;
            stmt.query_map([], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };
        let mut deleted_names = Vec::new();
        let mut deleted_streams = Vec::new();
        for (sid, name) in streams {
            if name == DEFAULT_STREAM || pinned_stream == Some(name.as_str()) {
                continue;
            }
            let raw_members = stream_members_on(&tx, sid)?;
            let (has_channel_marker, members) = summarize_members(&raw_members, access);
            let subs = {
                let mut stmt = tx.prepare(
                    "SELECT s.id, a.subscription_id IS NOT NULL
                     FROM subscriptions s
                     LEFT JOIN agent_subscriptions a ON a.subscription_id = s.id
                     WHERE s.stream_id = ?1",
                )?;
                stmt.query_map([sid], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, bool>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?
            };
            let has_active_subscription = subs
                .iter()
                .any(|(sub_id, is_followed)| *is_followed || waiting.contains(sub_id));
            if policy::is_stream_sweepable(
                &name,
                members,
                has_channel_marker,
                has_active_subscription,
                access,
                keep,
                pinned_stream,
            ) {
                deleted_streams.push(delete_stream_row_tx(&tx, sid)?);
                deleted_names.push(name);
            }
        }
        tx.commit()?;
        Ok((deleted_names, deleted_streams))
    }

    fn purge_events(
        &mut self,
        streams: &[String],
        cutoff_key: &str,
        access: &Access,
    ) -> Result<Vec<PurgedStream>, ToolError> {
        let tx = self.write()?;
        let mut purged = Vec::with_capacity(streams.len());
        for stream in streams {
            purged.push(purge_stream(&tx, stream, cutoff_key, access)?);
        }
        tx.commit()?;
        Ok(purged)
    }

    fn activate_enrollment(
        &mut self,
        channels: &[String],
        digest: [u8; 32],
        expected: Option<[u8; 32]>,
    ) -> Result<bool, ToolError> {
        let limits = self.limits;
        let tx = self.write()?;
        let stored = enrollment_digest_on(&tx)?;
        let changed = policy::check_enrollment_transition(stored, expected, digest)?;
        for channel in channels {
            provision_channel_tx(&tx, channel, limits)?;
        }
        if changed {
            tx.execute(
                "INSERT INTO enrollment (singleton, digest) VALUES (1, ?1)
                 ON CONFLICT (singleton) DO UPDATE SET digest = excluded.digest",
                params![digest.as_slice()],
            )?;
        }
        tx.commit()?;
        Ok(changed)
    }

    fn publish(&mut self, publication: Publication<'_>) -> Result<Published, ToolError> {
        let Publication {
            stream,
            key,
            payload,
            sender_label,
            recipient_label,
            ack,
            access,
            claims,
            digest,
        } = publication;
        let publisher = access.caller.as_deref();
        let limits = self.limits;
        let tx = self.write()?;
        let (stream_id, last_sequence, previous_published_at): (i64, i64, Option<String>) = tx
            .query_row(
                "SELECT id, last_sequence, last_published_at FROM streams WHERE name = ?1",
                [stream],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?
            .ok_or_else(|| stream_not_found(stream))?;
        check_access(&tx, stream_id, access)?;
        let prior: Option<(Vec<u8>, i64)> = tx
            .query_row(
                "SELECT request_digest, sequence FROM publishes
                 WHERE stream_id = ?1 AND idempotency_key = ?2",
                params![stream_id, key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((prior_digest, _)) = &prior
            && prior_digest != digest
        {
            return Err(ToolError::new(
                ErrorCode::IdempotencyConflict,
                format!(
                    "the idempotency key {key:?} was already used on stream {stream:?} for a different payload"
                ),
            ));
        }
        let mut acked_handle = None;
        let mut acked_subscription = None;
        let ack_result = match ack {
            None => None,
            Some(batch_id) => {
                let owner: Option<(i64, String, String)> = tx
                    .query_row(
                        "SELECT s.id, s.label, s.handle
                         FROM subscriptions s
                         WHERE s.stream_id = ?1
                           AND s.id = COALESCE(
                               (SELECT subscription_id FROM batches WHERE batch_id = ?2),
                               (SELECT b.subscription_id
                                FROM batch_aliases a
                                JOIN batches b ON b.id = a.batch_row
                                WHERE a.batch_id = ?2)
                           )",
                        params![stream_id, batch_id],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .optional()?;
                let Some((subscription_id, owner_label, owner_handle)) = owner else {
                    return Err(ToolError::new(
                        ErrorCode::InvalidAck,
                        format!(
                            "{batch_id:?} is not a batch on stream {stream:?}; nothing was published or acknowledged"
                        ),
                    ));
                };
                if let Some(sender) = sender_label
                    && sender != owner_label
                {
                    return Err(ToolError::new(
                        ErrorCode::InvalidAck,
                        format!(
                            "{batch_id:?} belongs to subscription {owner_label:?}, not sender {sender:?}; nothing was published or acknowledged"
                        ),
                    ));
                }
                let (ack_result, committed_seq) = acknowledge(&tx, subscription_id, batch_id)?;
                tx.execute(
                    "UPDATE subscriptions SET last_active_at = ?2 WHERE id = ?1",
                    params![subscription_id, now()],
                )?;
                if let Some(seq) = committed_seq {
                    acked_handle = Some(owner_handle);
                    acked_subscription = Some((subscription_id, seq));
                }
                Some(ack_result)
            }
        };
        if let Some((_, sequence)) = prior {
            let (message_id, published_at): (String, String) = tx.query_row(
                "SELECT message_id, published_at FROM events WHERE stream_id = ?1 AND sequence = ?2",
                params![stream_id, sequence],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            tx.commit()?;
            return Ok(Published {
                result: PublishResult::Published {
                    stream: stream.to_owned(),
                    message_id,
                    sequence: to_u64(sequence),
                    published_at,
                    ack_result,
                },
                commit: None,
                acked_handle,
                acked_subscription,
            });
        }
        let event_count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM events WHERE stream_id = ?1",
            [stream_id],
            |row| row.get(0),
        )?;
        policy::check_event_budget(
            stream,
            access,
            usize::try_from(event_count).unwrap_or(usize::MAX),
            limits,
        )?;
        let claim = match claims {
            None => None,
            Some(claimed) => {
                let target_exists = tx
                    .query_row(
                        "SELECT 1 FROM events WHERE stream_id = ?1 AND message_id = ?2",
                        params![stream_id, claimed],
                        |_| Ok(()),
                    )
                    .optional()?
                    .is_some();
                let winner = tx
                    .query_row(
                        "SELECT claim_message_id, claimed_by, publisher FROM claims
                         WHERE claimed_message_id = ?1",
                        [claimed],
                        |row| {
                            Ok(Claim {
                                claim_message_id: row.get(0)?,
                                claimed_by: row.get(1)?,
                                publisher: row.get(2)?,
                            })
                        },
                    )
                    .optional()?;
                let claimed_by =
                    policy::claim(claimed, stream, target_exists, winner, sender_label)?;
                Some((claimed, claimed_by))
            }
        };
        let sequence = last_sequence + 1;
        let message_id = random_id(MESSAGE_PREFIX)?;
        let published_at = monotonic_now(previous_published_at.as_deref())?;
        tx.execute(
            "INSERT INTO events (stream_id, sequence, message_id, published_at, payload, sender_label, recipient_label)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                stream_id,
                sequence,
                message_id,
                published_at,
                payload,
                sender_label,
                recipient_label
            ],
        )?;
        if let Some(publisher) = publisher {
            tx.execute(
                "INSERT INTO publishers (stream_id, sequence, publisher) VALUES (?1, ?2, ?3)",
                params![stream_id, sequence, publisher],
            )?;
        }
        if let Some((claimed, claimed_by)) = claim {
            tx.execute(
                "INSERT INTO claims (claimed_message_id, stream_id, claim_message_id, claimed_by, publisher)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![claimed, stream_id, message_id, claimed_by, publisher],
            )?;
        }
        tx.execute(
            "UPDATE streams SET last_sequence = ?2, last_published_at = ?3 WHERE id = ?1",
            params![stream_id, sequence, published_at],
        )?;
        tx.execute(
            "INSERT INTO publishes (stream_id, idempotency_key, request_digest, sequence)
             VALUES (?1, ?2, ?3, ?4)",
            params![stream_id, key, digest, sequence],
        )?;
        tx.commit()?;
        Ok(Published {
            result: PublishResult::Published {
                stream: stream.to_owned(),
                message_id,
                sequence: to_u64(sequence),
                published_at,
                ack_result,
            },
            commit: Some((stream_id, to_u64(sequence))),
            acked_handle,
            acked_subscription,
        })
    }

    /// Applies any ACK and, for a receiving call, takes a new ownership
    /// generation. A refused ACK changes nothing.
    fn admit(
        &mut self,
        handle: &str,
        access: &Access,
        ack: Option<&str>,
        take_ownership: bool,
    ) -> Result<Admission, ToolError> {
        let tx = self.write()?;
        let (subscription_id, stream_id): (i64, i64) = tx
            .query_row(
                "SELECT id, stream_id FROM subscriptions WHERE handle = ?1",
                [handle],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?
            .ok_or_else(|| {
                ToolError::new(
                    ErrorCode::SubscriptionNotFound,
                    "no subscription has that handle; recover it by stream and label",
                )
            })?;
        check_access(&tx, stream_id, access)?;
        let (ack, acked_sequence) = match ack {
            None => (None, None),
            Some(batch_id) => {
                let (res, seq) = acknowledge(&tx, subscription_id, batch_id)?;
                (Some(res), seq)
            }
        };
        let timestamp = now();
        let generation: i64 = if take_ownership {
            tx.query_row(
                "UPDATE subscriptions
                 SET owner_generation = owner_generation + 1, last_active_at = ?2
                 WHERE id = ?1 RETURNING owner_generation",
                params![subscription_id, timestamp],
                |row| row.get(0),
            )?
        } else {
            tx.query_row(
                "UPDATE subscriptions SET last_active_at = ?2
                 WHERE id = ?1 RETURNING owner_generation",
                params![subscription_id, timestamp],
                |row| row.get(0),
            )?
        };
        tx.commit()?;
        Ok(Admission {
            subscription_id,
            stream_id,
            handle: handle.to_owned(),
            generation,
            ack,
            acked_sequence,
            access: access.clone(),
        })
    }

    /// Finds what this receive delivers: nothing if it no longer owns the
    /// subscription, else the pending batch, else a batch sealed from the
    /// backlog under `bounds`.
    fn select(
        &mut self,
        admission: &Admission,
        bounds: &Bounds,
        id: &RequestId,
    ) -> Result<Selection, ToolError> {
        let tx = self.write()?;
        check_access(&tx, admission.stream_id, &admission.access)?;
        let row: Option<(i64, i64, String)> = tx
            .query_row(
                "SELECT committed_sequence, owner_generation, label FROM subscriptions WHERE id = ?1",
                [admission.subscription_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let Some((committed, generation, label)) = row else {
            return Ok(Selection::Superseded);
        };
        if generation != admission.generation {
            return Ok(Selection::Superseded);
        }
        if let Some(batch) = pending_batch(&tx, admission.subscription_id)? {
            return Ok(Selection::Pending(batch));
        }
        let backlog = Backlog {
            subscription_id: admission.subscription_id,
            stream_id: admission.stream_id,
            committed,
            handle: &admission.handle,
            label: &label,
        };
        let Some(batch) = seal(&tx, &backlog, bounds.max_events, bounds.max_bytes, id)
            .map_err(|error| error.tool_error(bounds.max_bytes, admission.ack.as_ref()))?
        else {
            advance_skipped(&tx, &backlog)?;
            tx.commit()?;
            return Ok(Selection::Empty);
        };
        tx.commit()?;
        Ok(Selection::Sealed(batch))
    }

    /// Snapshots the batch for sending and records the delivery attempt, in
    /// one transaction. A batch that was acknowledged meanwhile, or that does
    /// not fit this call's bounds, is not released and not counted.
    fn release(
        &mut self,
        admission: &Admission,
        batch: &Batch,
        wait: WaitReport,
        bounds: &Bounds,
        id: &RequestId,
        modern: bool,
    ) -> Result<ReceiveResult, ToolError> {
        let tx = self.write()?;
        check_access(&tx, admission.stream_id, &admission.access)?;
        let owner: Option<(String, i64)> = tx
            .query_row(
                "SELECT label, owner_generation FROM subscriptions WHERE id = ?1",
                [admission.subscription_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((label, _)) = owner.filter(|(_, generation)| *generation == admission.generation)
        else {
            return Ok(ReceiveResult::Superseded {
                ack_result: admission.ack.clone(),
                wait: WaitReport {
                    ended_by: crate::api::WaitEnd::Superseded,
                },
            });
        };
        let Some(contents) = batch_contents(&tx, admission.stream_id, &label, batch)? else {
            return Err(ToolError::new(
                ErrorCode::BatchNoLongerPending,
                "the batch was acknowledged by another call before it could be sent",
            ));
        };
        let result = ReceiveResult::Events {
            batch_id: batch.batch_id.clone(),
            delivery_attempt: contents.attempt,
            events: contents.events,
            has_more: contents.has_more,
            ack_result: admission.ack.clone(),
            wait,
            ack_after_handling: batch.batch_id.clone(),
            next_receive: bounds.next_receive(&admission.handle),
        };
        let needed = wire_bytes(&crate::json(&result), id, modern);
        if needed > bounds.max_bytes {
            return Err(exceeds_bounds(
                needed,
                bounds.max_bytes,
                admission.ack.as_ref(),
            ));
        }
        record_attempt(&tx, batch, contents.attempt)?;
        tx.commit()?;
        Ok(result)
    }

    /// Reads an inbox (decision 17) in one transaction: the pending batch is
    /// delivered again, or a new one is sealed from the backlog under the
    /// receive size rule, with its attempt recorded. Takes no ownership and
    /// acknowledges nothing.
    fn read_inbox(
        &mut self,
        handle: &str,
        access: &Access,
        uri: &str,
        id: &RequestId,
        modern: bool,
    ) -> Result<ReadResourceResult, ToolError> {
        self.read_batch(
            handle,
            access,
            id,
            Delivery::Deliver,
            RESULT_LIMIT,
            |read| {
                let result = inbox_result(uri, &read, modern);
                let needed = inbox_bytes(&result, id, modern);
                if needed > RESULT_LIMIT {
                    return Err(exceeds_bounds(needed, RESULT_LIMIT, None));
                }
                Ok(result)
            },
        )
    }

    /// The description's pending batch, sealing a new one from the backlog
    /// up to `max_bytes` when none is pending. With `extend`, a pending batch
    /// that has room for newer backlog grows to take it under a new batch id;
    /// its old id stays acknowledgeable for the events it carried.
    fn read_description(
        &mut self,
        handle: &str,
        access: &Access,
        id: &RequestId,
        max_bytes: u64,
        extend: bool,
    ) -> Result<Value, ToolError> {
        let delivery = if extend {
            Delivery::Extend
        } else {
            Delivery::Deliver
        };
        self.read_batch(handle, access, id, delivery, max_bytes, without_attempt)
    }

    /// The pending batch exactly as the description shows it, or
    /// `{"status":"empty"}` when none is pending. Seals nothing from the
    /// backlog and records no delivery attempt: it reads only what a listing
    /// has already shown.
    fn pending_description(&mut self, handle: &str, access: &Access) -> Result<Value, ToolError> {
        self.read_batch(
            handle,
            access,
            &RequestId::Number(0),
            Delivery::Peek,
            RESULT_LIMIT,
            without_attempt,
        )
    }
}

impl Store {
    fn read_batch<T>(
        &mut self,
        handle: &str,
        access: &Access,
        id: &RequestId,
        delivery: Delivery,
        max_bytes: u64,
        render: impl FnOnce(serde_json::Value) -> Result<T, ToolError>,
    ) -> Result<T, ToolError> {
        let tx = self.write()?;
        let (subscription_id, stream_id, committed, label): (i64, i64, i64, String) = tx
            .query_row(
                "SELECT id, stream_id, committed_sequence, label FROM subscriptions WHERE handle = ?1",
                [handle],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?
            .ok_or_else(inbox_not_found)?;
        check_access(&tx, stream_id, access)?;
        let backlog = Backlog {
            subscription_id,
            stream_id,
            committed,
            handle,
            label: &label,
        };
        let batch = match (pending_batch(&tx, subscription_id)?, delivery) {
            (Some(batch), Delivery::Extend) => Some(
                extend(&tx, &backlog, batch, max_bytes, id)
                    .map_err(|error| error.tool_error(max_bytes, None))?,
            ),
            (Some(batch), _) => Some(batch),
            (None, Delivery::Peek) => None,
            (None, _) => seal(&tx, &backlog, u64::MAX, max_bytes, id)
                .map_err(|error| error.tool_error(max_bytes, None))?,
        };
        let Some(batch) = batch else {
            if delivery != Delivery::Peek {
                advance_skipped(&tx, &backlog)?;
                tx.commit()?;
            }
            return render(crate::json(&InboxRead::Empty));
        };
        let contents = batch_contents(&tx, stream_id, &label, &batch)?.ok_or_else(|| {
            ToolError::internal("the pending batch vanished inside its transaction")
        })?;
        let read = InboxRead::Events {
            batch_id: batch.batch_id.clone(),
            delivery_attempt: contents.attempt,
            events: contents.events,
            has_more: contents.has_more,
            ack_after_handling: batch.batch_id.clone(),
        };
        let result = render(crate::json(&read))?;
        if delivery != Delivery::Peek {
            record_attempt(&tx, &batch, contents.attempt)?;
            tx.commit()?;
        }
        Ok(result)
    }

    fn write(&mut self) -> Result<Transaction<'_>, ToolError> {
        Ok(self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?)
    }
}

fn provision_channel_tx(
    tx: &Transaction<'_>,
    channel: &str,
    limits: Limits,
) -> Result<(), ToolError> {
    let existing_id: Option<i64> = tx
        .query_row("SELECT id FROM streams WHERE name = ?1", [channel], |row| {
            row.get(0)
        })
        .optional()?;
    let existing_members = match existing_id {
        Some(stream_id) => {
            let mut stmt = tx.prepare("SELECT caller FROM stream_members WHERE stream_id = ?1")?;
            let rows = stmt
                .query_map([stream_id], |row| row.get::<_, String>(0))?
                .collect::<Result<Vec<_>, _>>()?;
            Some(rows)
        }
        None => None,
    };
    let prefix = policy::CHANNEL_MARKER_PREFIX.to_string();
    let bound_count: i64 = tx.query_row(
        "SELECT COUNT(DISTINCT stream_id) FROM stream_members WHERE substr(caller, 1, 1) = ?1",
        [prefix],
        |row| row.get(0),
    )?;
    match policy::provision(
        channel,
        existing_members.as_deref(),
        usize::try_from(bound_count).unwrap_or(usize::MAX),
        limits,
    )? {
        ProvisionWrite::Nothing => Ok(()),
        ProvisionWrite::Create { marker } => {
            tx.execute(
                "INSERT INTO streams (name, created_at) VALUES (?1, ?2)",
                params![channel, now()],
            )?;
            let stream_id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO stream_members (stream_id, caller) VALUES (?1, ?2)",
                params![stream_id, marker],
            )?;
            Ok(())
        }
    }
}

fn enrollment_digest_on(conn: &Connection) -> Result<Option<[u8; 32]>, ToolError> {
    let raw: Option<Vec<u8>> = conn
        .query_row(
            "SELECT digest FROM enrollment WHERE singleton = 1",
            [],
            |row| row.get(0),
        )
        .optional()?;
    raw.map(|bytes| {
        <[u8; 32]>::try_from(bytes.as_slice())
            .map_err(|_| ToolError::internal("stored enrollment digest is not 32 bytes"))
    })
    .transpose()
}

fn list_streams_on(
    conn: &Connection,
    access: &Access,
    after: Option<&str>,
    limit: u64,
) -> Result<StreamResult, ToolError> {
    check_enrollment(conn, access)?;
    let mut statement =
        conn.prepare("SELECT id, name FROM streams WHERE (?1 IS NULL OR name > ?1) ORDER BY name")?;
    let mut rows = statement.query(params![after])?;
    let mut streams = Vec::new();
    let key = policy::member_key(access);
    while (streams.len() as u64) <= limit {
        let Some(row) = rows.next()? else {
            break;
        };
        if policy::listed(members(conn, row.get(0)?, key.as_deref())?, access) {
            streams.push(row.get::<_, String>(1)?);
        }
    }
    stream_page(streams, limit)
}

/// One page of stream names from up to `limit + 1` names in order, trimmed to
/// fit the result byte limit.
fn stream_page(mut streams: Vec<String>, limit: u64) -> Result<StreamResult, ToolError> {
    let mut more = streams.len() > limit as usize;
    if more {
        streams.pop();
    }
    loop {
        let next_after = more.then(|| streams.last().cloned()).flatten();
        let result = StreamResult::Listed {
            streams: streams.clone(),
            next_after,
        };
        if discovery_bytes(&result) <= RESULT_LIMIT {
            return Ok(result);
        }
        if streams.len() <= 1 {
            return Err(ToolError::internal(
                "a stream discovery entry exceeds the result byte limit",
            ));
        }
        streams.pop();
        more = true;
    }
}

fn list_subscriptions_on(
    conn: &Connection,
    stream: &str,
    access: &Access,
    after: Option<&str>,
    limit: u64,
    waiting: &HashSet<i64>,
) -> Result<SubscriptionResult, ToolError> {
    let stream_id = stream_id(conn, stream)?;
    check_access(conn, stream_id, access)?;
    let mut statement = conn.prepare(
        "SELECT id, label, handle, last_active_at, metadata FROM subscriptions
         WHERE stream_id = ?1 AND (?2 IS NULL OR label > ?2) ORDER BY label LIMIT ?3",
    )?;
    let raw_rows = statement
        .query_map(params![stream_id, after, limit + 1], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, Option<String>>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut subscriptions = Vec::with_capacity(raw_rows.len());
    for (id, label, handle, last_active_at, metadata) in raw_rows {
        subscriptions.push(SubscriptionEntry {
            label,
            handle,
            waiting: waiting.contains(&id),
            last_active_at,
            metadata: parse_metadata(metadata)?,
        });
    }
    let mut more = subscriptions.len() > limit as usize;
    if more {
        subscriptions.pop();
    }
    loop {
        let next_after = more
            .then(|| subscriptions.last().map(|entry| entry.label.clone()))
            .flatten();
        let result = SubscriptionResult::Listed {
            stream: stream.to_owned(),
            subscriptions: subscriptions.clone(),
            next_after,
        };
        if discovery_bytes(&result) <= RESULT_LIMIT {
            return Ok(result);
        }
        if subscriptions.len() <= 1 {
            return Err(ToolError::internal(
                "a subscription discovery entry exceeds the result byte limit",
            ));
        }
        subscriptions.pop();
        more = true;
    }
}

fn parse_metadata(raw: Option<String>) -> Result<Option<BTreeMap<String, Value>>, ToolError> {
    raw.map(|text| {
        serde_json::from_str(&text).map_err(|error| {
            ToolError::internal(format!("stored subscription metadata is not JSON: {error}"))
        })
    })
    .transpose()
}

/// `(stream_id, subscription_id, stream_name, subscription_label, subscription_handle)`.
pub type AgentBindingRow = (i64, i64, String, String, String);

fn agent_binding_on(
    conn: &Connection,
    agent_key: &str,
) -> Result<Option<AgentBindingRow>, ToolError> {
    Ok(conn
        .query_row(
            "SELECT streams.id, subscriptions.id, streams.name, subscriptions.label, subscriptions.handle
             FROM agents
             JOIN subscriptions ON subscriptions.id = agents.subscription_id
             JOIN streams ON streams.id = subscriptions.stream_id
             WHERE agents.name = ?1",
            [agent_key],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional()?)
}

fn inbox_unread_on(conn: &Connection, subscription_id: i64) -> Result<bool, ToolError> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM batches WHERE subscription_id = ?1 AND acked_at IS NULL)
             OR EXISTS (
                 SELECT 1 FROM events e
                 JOIN subscriptions s ON s.stream_id = e.stream_id
                 WHERE s.id = ?1
                   AND e.sequence > s.committed_sequence
                   AND (e.sender_label IS NULL OR e.sender_label != s.label)
                   AND (e.recipient_label IS NULL OR e.recipient_label = s.label)
             )",
        [subscription_id],
        |row| row.get(0),
    )?)
}

fn has_visible_after_on(
    conn: &Connection,
    subscription_id: i64,
    after_sequence: u64,
) -> Result<bool, ToolError> {
    Ok(conn.query_row(
        "SELECT EXISTS (
             SELECT 1 FROM events e
             JOIN subscriptions s ON s.stream_id = e.stream_id
             WHERE s.id = ?1
               AND e.sequence > ?2
               AND (e.sender_label IS NULL OR e.sender_label != s.label)
               AND (e.recipient_label IS NULL OR e.recipient_label = s.label)
         )",
        params![subscription_id, to_i64(after_sequence)],
        |row| row.get(0),
    )?)
}

fn inbox_on(conn: &Connection, handle: &str) -> Result<(i64, i64), ToolError> {
    conn.query_row(
        "SELECT id, stream_id FROM subscriptions WHERE handle = ?1",
        [handle],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()?
    .ok_or_else(inbox_not_found)
}

/// What reading a subscription's batch may do.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Delivery {
    /// Show only an already-pending batch; record nothing.
    Peek,
    /// Deliver the pending batch, or seal one from the backlog.
    Deliver,
    /// As `Deliver`, and grow a pending batch to take newer backlog.
    Extend,
}

/// A batch as the description slot shows it: the attempt count stays out.
fn without_attempt(mut read: serde_json::Value) -> Result<serde_json::Value, ToolError> {
    read.as_object_mut()
        .expect("InboxRead serializes as an object")
        .remove("delivery_attempt");
    Ok(read)
}

/// Takes the exclusive `<path>-lock` that keeps one process on a database.
fn lock_queue(path: &Path) -> Result<std::fs::File, String> {
    let mut lock_os = path.as_os_str().to_os_string();
    lock_os.push("-lock");
    let lock_path = std::path::PathBuf::from(lock_os);
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)
        .map_err(|error| format!("cannot open lock {}: {error}", lock_path.display()))?;
    lock.try_lock().map_err(|error| match error {
        std::fs::TryLockError::WouldBlock => format!(
            "SQLite database {} is locked by a running server; stop the server before running this command",
            path.display()
        ),
        std::fs::TryLockError::Error(io_err) => {
            format!("cannot lock {}: {io_err}", lock_path.display())
        }
    })?;
    Ok(lock)
}

/// Opens `path` read-only so that reading it changes no byte of the database
/// or its `-wal` and `-shm` files. With both WAL files present it reads them
/// without writing the shared memory; otherwise it reads the main file alone
/// as immutable, which creates no file. Callers refuse a WAL file left
/// without its shared memory before calling this.
fn open_untouched(path: &Path) -> Result<Connection, String> {
    let mode = if sidecar_exists(path, "-wal") && sidecar_exists(path, "-shm") {
        "mode=ro&readonly_shm=1"
    } else {
        "mode=ro&immutable=1"
    };
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
        | OpenFlags::SQLITE_OPEN_URI
        | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    Connection::open_with_flags(format!("{}?{mode}", file_uri(path)?), flags)
        .map_err(|error| format!("cannot open {}: {error}", path.display()))
}

/// Whether the file SQLite names `path` followed by `suffix` exists.
fn sidecar_exists(path: &Path, suffix: &str) -> bool {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    std::path::PathBuf::from(name).exists()
}

/// `path` as an SQLite `file:` URI.
fn file_uri(path: &Path) -> Result<String, String> {
    let text = path
        .to_str()
        .ok_or_else(|| format!("{} is not a UTF-8 path", path.display()))?;
    let mut uri = String::from("file:");
    if cfg!(windows) && text.as_bytes().get(1) == Some(&b':') {
        uri.push('/');
    }
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' | b'/' | b':' => {
                uri.push(char::from(byte));
            }
            b'\\' if cfg!(windows) => uri.push('/'),
            _ => uri.push_str(&format!("%{byte:02X}")),
        }
    }
    Ok(uri)
}

/// What a database holds, as far as opening it as a queue is concerned.
#[derive(Clone, Copy)]
enum Layout {
    /// No schema objects at all: a new database, ready to be laid out.
    Empty,
    /// Every table [`SCHEMA`] defines, with the same columns, keys, indexes
    /// and foreign keys, and whether the default stream exists yet.
    Queue { default_stream: bool },
    /// Anything else: a partial, older or foreign layout.
    Other,
}

/// The [`Layout`] of `conn`, read without writing to it.
fn queue_layout(conn: &Connection) -> rusqlite::Result<Layout> {
    let objects: i64 =
        conn.query_row("SELECT count(*) FROM sqlite_master", [], |row| row.get(0))?;
    if objects == 0 {
        return Ok(Layout::Empty);
    }
    let expected = Connection::open_in_memory()?;
    expected.execute_batch(SCHEMA)?;
    if inventory(conn)? != inventory(&expected)? {
        return Ok(Layout::Other);
    }
    let tables = expected
        .prepare(
            "SELECT name FROM sqlite_master \
             WHERE type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'",
        )?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for table in tables {
        if table_shape(conn, &table)? != table_shape(&expected, &table)? {
            return Ok(Layout::Other);
        }
    }
    let default_stream = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM streams WHERE name = ?1)",
        [DEFAULT_STREAM],
        |row| row.get(0),
    )?;
    Ok(Layout::Queue { default_stream })
}

/// Every schema object `conn` holds beyond SQLite's own, by kind, name and
/// table: an extra table, index, view or trigger sets a database apart from
/// the queue as surely as a missing one.
fn inventory(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    conn.prepare(
        "SELECT type, name, tbl_name FROM sqlite_master \
         WHERE name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY type, name",
    )?
    .query_map([], |row| {
        Ok(format!(
            "{}|{}|{}",
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?
        ))
    })?
    .collect()
}

/// The layout of `table` in `conn`: its kind, columns, indexes with their
/// columns, and foreign keys. Empty when `conn` has no such table.
fn table_shape(conn: &Connection, table: &str) -> rusqlite::Result<Vec<String>> {
    let mut shape = Vec::new();
    for query in [
        "SELECT type, ncol, wr, strict FROM pragma_table_list(?1) WHERE schema = 'main'",
        "SELECT cid, name, type, \"notnull\", dflt_value, pk FROM pragma_table_info(?1) ORDER BY cid",
        "SELECT id, seq, \"table\", \"from\", \"to\", on_update, on_delete, \"match\" \
         FROM pragma_foreign_key_list(?1) ORDER BY id, seq",
    ] {
        shape.extend(shape_rows(conn, query, table)?);
    }
    shape.extend(shape_rows(
        conn,
        "SELECT name, \"unique\", origin, partial FROM pragma_index_list(?1) ORDER BY name",
        table,
    )?);
    let indexes = conn
        .prepare("SELECT name FROM pragma_index_list(?1) ORDER BY name")?
        .query_map([table], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for index in indexes {
        shape.extend(shape_rows(
            conn,
            "SELECT seqno, cid, name FROM pragma_index_info(?1) ORDER BY seqno",
            &index,
        )?);
    }
    Ok(shape)
}

/// Every row `query`, given `argument`, returns, each as one string.
fn shape_rows(conn: &Connection, query: &str, argument: &str) -> rusqlite::Result<Vec<String>> {
    let mut statement = conn.prepare(query)?;
    let width = statement.column_count();
    statement
        .query_map([argument], |row| {
            (0..width)
                .map(|column| row.get_ref(column).map(|value| format!("{value:?}")))
                .collect::<rusqlite::Result<Vec<_>>>()
                .map(|values| values.join("|"))
        })?
        .collect()
}

fn configure_connection(conn: &Connection) -> Result<(), String> {
    conn.busy_timeout(Duration::ZERO)
        .map_err(|error| error.to_string())?;
    let mode: String = conn
        .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
        .map_err(|error| error.to_string())?;
    if !mode.eq_ignore_ascii_case("wal") {
        return Err(format!("SQLite kept journal mode {mode} instead of WAL"));
    }
    conn.pragma_update(None, "synchronous", "FULL")
        .map_err(|error| error.to_string())?;
    let synchronous: i64 = conn
        .query_row("PRAGMA synchronous", [], |row| row.get(0))
        .map_err(|error| error.to_string())?;
    if synchronous != 2 {
        return Err(format!(
            "SQLite kept synchronous={synchronous} instead of FULL (2)"
        ));
    }
    conn.pragma_update(None, "foreign_keys", "ON")
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// The part of a stream a subscription has not yet committed past.
struct Backlog<'a> {
    subscription_id: i64,
    stream_id: i64,
    committed: i64,
    handle: &'a str,
    label: &'a str,
}

/// Advances `committed_sequence` past any events that were all filtered out
/// for this subscription's label (self-echo or addressed to another recipient).
fn advance_skipped(tx: &Transaction<'_>, backlog: &Backlog<'_>) -> Result<(), ToolError> {
    let head: i64 = tx.query_row(
        "SELECT last_sequence FROM streams WHERE id = ?1",
        [backlog.stream_id],
        |row| row.get(0),
    )?;
    if head > backlog.committed {
        tx.execute(
            "UPDATE subscriptions SET committed_sequence = ?2 WHERE id = ?1",
            params![backlog.subscription_id, head],
        )?;
    }
    Ok(())
}

/// A pending batch loaded for release.
struct Contents {
    events: Vec<EventEnvelope>,
    has_more: bool,
    /// The attempt this release records.
    attempt: u64,
}

enum SealError {
    Storage(ToolError),
    /// Even the next event alone needs this many bytes.
    TooLarge(u64),
}

impl SealError {
    fn tool_error(self, max_bytes: u64, ack: Option<&AckResult>) -> ToolError {
        match self {
            Self::Storage(error) => error,
            Self::TooLarge(needed) => exceeds_bounds(needed, max_bytes, ack),
        }
    }
}

impl From<ToolError> for SealError {
    fn from(error: ToolError) -> Self {
        Self::Storage(error)
    }
}

impl From<rusqlite::Error> for SealError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Storage(error.into())
    }
}

fn pending_batch(tx: &Transaction<'_>, subscription_id: i64) -> Result<Option<Batch>, ToolError> {
    Ok(tx
        .query_row(
            "SELECT id, batch_id FROM batches WHERE subscription_id = ?1 AND acked_at IS NULL",
            [subscription_id],
            |row| {
                Ok(Batch {
                    row_id: row.get(0)?,
                    batch_id: row.get(1)?,
                })
            },
        )
        .optional()?)
}

/// Seals the next batch from the backlog: as many events as fit in
/// `max_events` and, at their widest on any later delivery, in `max_bytes`.
/// Returns `None` when there is no backlog. The caller commits.
fn seal(
    tx: &Transaction<'_>,
    backlog: &Backlog<'_>,
    max_events: u64,
    max_bytes: u64,
    id: &RequestId,
) -> Result<Option<Batch>, SealError> {
    let batch_id = random_id(BATCH_PREFIX)?;
    let events = fit(
        tx,
        backlog,
        backlog.committed,
        max_events,
        max_bytes,
        &batch_id,
        id,
    )?;
    let (Some(first), Some(last)) = (events.first(), events.last()) else {
        return Ok(None);
    };
    tx.execute(
        "INSERT INTO batches (batch_id, subscription_id, first_sequence, last_sequence, sealed_at)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            batch_id,
            backlog.subscription_id,
            to_i64(first.sequence),
            to_i64(last.sequence),
            now()
        ],
    )?;
    Ok(Some(Batch {
        row_id: tx.last_insert_rowid(),
        batch_id,
    }))
}

/// Grows the pending batch to take as much newer backlog as fits in
/// `max_bytes`. A grown batch gets a new batch id; the old id becomes an
/// alias that acknowledges only the events it carried. The caller commits.
fn extend(
    tx: &Transaction<'_>,
    backlog: &Backlog<'_>,
    batch: Batch,
    max_bytes: u64,
    id: &RequestId,
) -> Result<Batch, SealError> {
    let (first, last): (i64, i64) = tx.query_row(
        "SELECT first_sequence, last_sequence FROM batches WHERE id = ?1",
        [batch.row_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let batch_id = random_id(BATCH_PREFIX)?;
    let events = fit(tx, backlog, first - 1, u64::MAX, max_bytes, &batch_id, id)?;
    let grown = events
        .last()
        .map(|event| to_i64(event.sequence))
        .filter(|&grown| grown > last);
    let Some(grown) = grown else {
        return Ok(batch);
    };
    tx.execute(
        "INSERT INTO batch_aliases (batch_id, batch_row, last_sequence) VALUES (?1, ?2, ?3)",
        params![batch.batch_id, batch.row_id, last],
    )?;
    tx.execute(
        "UPDATE batches SET batch_id = ?2, last_sequence = ?3 WHERE id = ?1",
        params![batch.row_id, batch_id, grown],
    )?;
    Ok(Batch {
        row_id: batch.row_id,
        batch_id,
    })
}

/// The events after `after` that are visible to `backlog.label`, fit in
/// `max_events` and, at their widest on any later delivery under `batch_id`,
/// in `max_bytes`.
fn fit(
    tx: &Transaction<'_>,
    backlog: &Backlog<'_>,
    after: i64,
    max_events: u64,
    max_bytes: u64,
    batch_id: &str,
    id: &RequestId,
) -> Result<Vec<EventEnvelope>, SealError> {
    let mut statement = tx.prepare(
        "SELECT e.sequence, e.message_id, e.published_at, e.payload, p.publisher, e.recipient_label, e.sender_label FROM events e
         LEFT JOIN publishers p ON p.stream_id = e.stream_id AND p.sequence = e.sequence
         WHERE e.stream_id = ?1
           AND e.sequence > ?2
           AND (e.sender_label IS NULL OR e.sender_label != ?3)
           AND (e.recipient_label IS NULL OR e.recipient_label = ?3)
         ORDER BY e.sequence",
    )?;
    let mut rows = statement.query(params![backlog.stream_id, after, backlog.label])?;
    let mut events = Vec::new();
    while u64::try_from(events.len()).unwrap_or(u64::MAX) < max_events {
        let Some(row) = rows.next()? else {
            break;
        };
        events.push(event(row)?);
        let needed = widest_batch_bytes(batch_id, &events, backlog.handle, id);
        if needed > max_bytes {
            events.pop();
            if events.is_empty() {
                return Err(SealError::TooLarge(needed));
            }
            break;
        }
    }
    Ok(events)
}

/// The batch's visible events and the attempt a release would record, or
/// `None` if the batch has been acknowledged.
fn batch_contents(
    tx: &Transaction<'_>,
    stream_id: i64,
    label: &str,
    batch: &Batch,
) -> Result<Option<Contents>, ToolError> {
    let (first, last, attempts, acked_at): (i64, i64, i64, Option<String>) = tx.query_row(
        "SELECT first_sequence, last_sequence, attempts, acked_at FROM batches WHERE id = ?1",
        [batch.row_id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    if acked_at.is_some() {
        return Ok(None);
    }
    let events = {
        let mut statement = tx.prepare(
            "SELECT e.sequence, e.message_id, e.published_at, e.payload, p.publisher, e.recipient_label, e.sender_label FROM events e
             LEFT JOIN publishers p ON p.stream_id = e.stream_id AND p.sequence = e.sequence
             WHERE e.stream_id = ?1
               AND e.sequence BETWEEN ?2 AND ?3
               AND (e.sender_label IS NULL OR e.sender_label != ?4)
               AND (e.recipient_label IS NULL OR e.recipient_label = ?4)
             ORDER BY e.sequence",
        )?;
        let mut rows = statement.query(params![stream_id, first, last, label])?;
        let mut events = Vec::new();
        while let Some(row) = rows.next()? {
            events.push(event(row)?);
        }
        events
    };
    let has_more: bool = tx.query_row(
        "SELECT EXISTS (
             SELECT 1 FROM events
             WHERE stream_id = ?1
               AND sequence > ?2
               AND (sender_label IS NULL OR sender_label != ?3)
               AND (recipient_label IS NULL OR recipient_label = ?3)
         )",
        params![stream_id, last, label],
        |row| row.get(0),
    )?;
    Ok(Some(Contents {
        events,
        has_more,
        attempt: to_u64(attempts + 1),
    }))
}

fn record_attempt(tx: &Transaction<'_>, batch: &Batch, attempt: u64) -> Result<(), ToolError> {
    tx.execute(
        "UPDATE batches SET attempts = ?2 WHERE id = ?1",
        params![batch.row_id, to_i64(attempt)],
    )?;
    Ok(())
}

pub(crate) fn inbox_not_found() -> ToolError {
    ToolError::new(
        ErrorCode::SubscriptionNotFound,
        "no subscription has an inbox at that address",
    )
}

fn acknowledge(
    tx: &Transaction<'_>,
    subscription_id: i64,
    batch_id: &str,
) -> Result<(AckResult, Option<u64>), ToolError> {
    let batch: Option<(i64, i64, Option<String>)> = tx
        .query_row(
            "SELECT id, last_sequence, acked_at FROM batches WHERE batch_id = ?1 AND subscription_id = ?2",
            params![batch_id, subscription_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((row_id, last_sequence, acked_at)) = batch else {
        return acknowledge_alias(tx, subscription_id, batch_id);
    };
    let (outcome, committed_seq) = if acked_at.is_some() {
        (AckOutcome::AlreadyAcked, None)
    } else {
        tx.execute(
            "UPDATE batches SET acked_at = ?2 WHERE id = ?1",
            params![row_id, now()],
        )?;
        tx.execute(
            "UPDATE subscriptions SET committed_sequence = ?2 WHERE id = ?1",
            params![subscription_id, last_sequence],
        )?;
        (AckOutcome::Committed, Some(to_u64(last_sequence)))
    };
    Ok((
        AckResult {
            batch_id: batch_id.to_owned(),
            outcome,
        },
        committed_seq,
    ))
}

/// Acknowledges a name a batch had before it grew: commits only through the
/// last event that name carried, and the batch keeps the rest pending under
/// its current name.
fn acknowledge_alias(
    tx: &Transaction<'_>,
    subscription_id: i64,
    batch_id: &str,
) -> Result<(AckResult, Option<u64>), ToolError> {
    let alias: Option<(i64, i64, i64)> = tx
        .query_row(
            "SELECT a.batch_row, a.last_sequence, s.committed_sequence
             FROM batch_aliases a
             JOIN batches b ON b.id = a.batch_row
             JOIN subscriptions s ON s.id = b.subscription_id
             WHERE a.batch_id = ?1 AND b.subscription_id = ?2",
            params![batch_id, subscription_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((batch_row, last_sequence, committed)) = alias else {
        return Err(ToolError::new(
            ErrorCode::InvalidAck,
            format!("{batch_id:?} is not a batch of this subscription; nothing was acknowledged"),
        ));
    };
    let (outcome, committed_seq) = if last_sequence <= committed {
        (AckOutcome::AlreadyAcked, None)
    } else {
        tx.execute(
            "UPDATE batches SET first_sequence = ?2 WHERE id = ?1",
            params![batch_row, last_sequence + 1],
        )?;
        tx.execute(
            "UPDATE subscriptions SET committed_sequence = ?2 WHERE id = ?1",
            params![subscription_id, last_sequence],
        )?;
        (AckOutcome::Committed, Some(to_u64(last_sequence)))
    };
    Ok((
        AckResult {
            batch_id: batch_id.to_owned(),
            outcome,
        },
        committed_seq,
    ))
}

fn stream_members_on(conn: &Connection, stream_id: i64) -> Result<Vec<String>, ToolError> {
    let mut stmt = conn.prepare("SELECT caller FROM stream_members WHERE stream_id = ?1")?;
    Ok(stmt
        .query_map([stream_id], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?)
}

fn summarize_members(raw_members: &[String], access: &Access) -> (bool, Members) {
    let has_channel_marker = raw_members.iter().any(|m| policy::is_channel_marker(m));
    let key = policy::member_key(access);
    let includes_caller = key
        .as_deref()
        .is_some_and(|caller| raw_members.iter().any(|m| m == caller));
    (
        has_channel_marker,
        Members {
            count: raw_members.len(),
            includes_caller,
        },
    )
}

fn delete_subscription_row_tx(
    tx: &Transaction<'_>,
    subscription_id: i64,
) -> Result<Option<String>, ToolError> {
    let bound_agent: Option<String> = tx
        .query_row(
            "SELECT agent FROM agent_subscriptions WHERE subscription_id = ?1",
            [subscription_id],
            |row| row.get(0),
        )
        .optional()?;
    tx.execute(
        "DELETE FROM batch_aliases WHERE batch_row IN (
             SELECT id FROM batches WHERE subscription_id = ?1
         )",
        [subscription_id],
    )?;
    tx.execute(
        "DELETE FROM batches WHERE subscription_id = ?1",
        [subscription_id],
    )?;
    tx.execute(
        "DELETE FROM agents WHERE subscription_id = ?1",
        [subscription_id],
    )?;
    tx.execute(
        "DELETE FROM agent_subscriptions WHERE subscription_id = ?1",
        [subscription_id],
    )?;
    tx.execute("DELETE FROM subscriptions WHERE id = ?1", [subscription_id])?;
    Ok(bound_agent)
}

fn delete_stream_row_tx(tx: &Transaction<'_>, stream_id: i64) -> Result<DeletedStream, ToolError> {
    let subscription_ids = {
        let mut stmt = tx.prepare("SELECT id FROM subscriptions WHERE stream_id = ?1")?;
        stmt.query_map([stream_id], |row| row.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    let agent_keys = {
        let mut stmt = tx.prepare(
            "SELECT agent FROM agent_subscriptions
             WHERE subscription_id IN (SELECT id FROM subscriptions WHERE stream_id = ?1)",
        )?;
        stmt.query_map([stream_id], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    tx.execute(
        "DELETE FROM batch_aliases WHERE batch_row IN (
             SELECT id FROM batches WHERE subscription_id IN (
                 SELECT id FROM subscriptions WHERE stream_id = ?1
             )
         )",
        [stream_id],
    )?;
    tx.execute(
        "DELETE FROM batches WHERE subscription_id IN (
             SELECT id FROM subscriptions WHERE stream_id = ?1
         )",
        [stream_id],
    )?;
    tx.execute(
        "DELETE FROM agents WHERE subscription_id IN (
             SELECT id FROM subscriptions WHERE stream_id = ?1
         )",
        [stream_id],
    )?;
    tx.execute(
        "DELETE FROM agent_subscriptions WHERE subscription_id IN (
             SELECT id FROM subscriptions WHERE stream_id = ?1
         )",
        [stream_id],
    )?;
    tx.execute(
        "DELETE FROM subscriptions WHERE stream_id = ?1",
        [stream_id],
    )?;
    tx.execute("DELETE FROM claims WHERE stream_id = ?1", [stream_id])?;
    tx.execute("DELETE FROM publishers WHERE stream_id = ?1", [stream_id])?;
    tx.execute("DELETE FROM publishes WHERE stream_id = ?1", [stream_id])?;
    tx.execute("DELETE FROM events WHERE stream_id = ?1", [stream_id])?;
    tx.execute(
        "DELETE FROM stream_members WHERE stream_id = ?1",
        [stream_id],
    )?;
    tx.execute("DELETE FROM streams WHERE id = ?1", [stream_id])?;
    Ok(DeletedStream {
        stream_id,
        subscription_ids,
        agent_keys,
    })
}

fn purge_stream(
    tx: &Transaction<'_>,
    stream: &str,
    cutoff_key: &str,
    access: &Access,
) -> Result<PurgedStream, ToolError> {
    let stream_id = stream_id(tx, stream)?;
    check_access(tx, stream_id, access)?;
    let stored_events = {
        let mut statement = tx.prepare(
            "SELECT sequence, message_id, published_at FROM events
             WHERE stream_id = ?1 ORDER BY sequence",
        )?;
        statement
            .query_map([stream_id], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut events = Vec::new();
    let mut previous: Option<String> = None;
    for (sequence, message_id, published_at) in stored_events {
        let stored = timestamp_key(&published_at)
            .map_err(|_| ToolError::internal("a stored event timestamp is not valid RFC 3339"))?;
        if previous
            .as_deref()
            .is_some_and(|previous| stored.as_str() < previous)
        {
            return Err(
                ToolError::invalid(format!(
                    "stream {stream:?} has non-monotonic published_at values; purge refused before deleting anything"
                ))
                .with_details(json!({
                    "stream": stream,
                    "deleted_count": 0,
                    "cutoff": cutoff_key,
                    "reason": "eligible_message_follows_newer_message"
                })),
            );
        }
        if stored.as_str() <= cutoff_key {
            events.push((sequence, message_id, published_at));
        }
        previous = Some(stored);
    }
    let deleted_count = u64::try_from(events.len()).unwrap_or(u64::MAX);
    if events.is_empty() {
        return Ok(PurgedStream {
            stream_id,
            stream: stream.to_owned(),
            deleted_count: 0,
            invalidated_batches: 0,
        });
    }

    let sequences: HashSet<i64> = events.iter().map(|(sequence, _, _)| *sequence).collect();
    let batches = {
        let mut statement = tx.prepare(
            "SELECT b.id, b.first_sequence, b.last_sequence, b.acked_at
             FROM batches b
             JOIN subscriptions s ON s.id = b.subscription_id
             WHERE s.stream_id = ?1 AND b.acked_at IS NULL",
        )?;
        statement
            .query_map([stream_id], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, Option<String>>(3)?.is_some(),
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
    let invalidated = batches
        .iter()
        .filter(|(_, first, last, _)| {
            sequences
                .iter()
                .any(|sequence| first <= sequence && sequence <= last)
        })
        .count();
    let invalidated_batches = u64::try_from(invalidated).unwrap_or(u64::MAX);
    for (batch_id, first, last, _) in batches {
        if !sequences
            .iter()
            .any(|sequence| first <= *sequence && *sequence <= last)
        {
            continue;
        }
        tx.execute("DELETE FROM batch_aliases WHERE batch_row = ?1", [batch_id])?;
        tx.execute("DELETE FROM batches WHERE id = ?1", [batch_id])?;
    }
    for (sequence, message_id, _) in events {
        tx.execute(
            "DELETE FROM claims WHERE claimed_message_id = ?1 OR claim_message_id = ?1",
            [&message_id],
        )?;
        tx.execute(
            "DELETE FROM publishers WHERE stream_id = ?1 AND sequence = ?2",
            params![stream_id, sequence],
        )?;
        tx.execute(
            "DELETE FROM publishes WHERE stream_id = ?1 AND sequence = ?2",
            params![stream_id, sequence],
        )?;
        tx.execute(
            "DELETE FROM events WHERE stream_id = ?1 AND sequence = ?2",
            params![stream_id, sequence],
        )?;
    }
    Ok(PurgedStream {
        stream_id,
        stream: stream.to_owned(),
        deleted_count,
        invalidated_batches,
    })
}

fn stream_id(conn: &Connection, name: &str) -> Result<i64, ToolError> {
    conn.query_row("SELECT id FROM streams WHERE name = ?1", [name], |row| {
        row.get(0)
    })
    .optional()?
    .ok_or_else(|| stream_not_found(name))
}

/// Storage without the default stream every served or enrolled queue creates
/// holds no queue, so a channel missing from it is not reported as absent.
fn queue_not_initialized(storage: &str) -> ToolError {
    ToolError::invalid(format!(
        "{storage} holds no Minymaton queue: its default stream {DEFAULT_STREAM:?} is missing"
    ))
}

fn stream_not_found(name: &str) -> ToolError {
    ToolError::new(
        ErrorCode::StreamNotFound,
        format!("no stream is named {name:?}"),
    )
}

/// The stream's members as this connection sees them.
fn members(conn: &Connection, stream_id: i64, caller: Option<&str>) -> Result<Members, ToolError> {
    let (count, includes_caller): (i64, bool) = conn.query_row(
        "SELECT COUNT(*), COALESCE(SUM(caller = ?2), 0) > 0
         FROM stream_members WHERE stream_id = ?1",
        params![stream_id, caller],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    Ok(Members {
        count: usize::try_from(count).unwrap_or(usize::MAX),
        includes_caller,
    })
}

fn check_enrollment(conn: &Connection, access: &Access) -> Result<(), ToolError> {
    if access.enrollment_digest.is_some() {
        let stored = enrollment_digest_on(conn)?;
        policy::check_active_enrollment(stored, access)?;
    }
    Ok(())
}

fn check_access(conn: &Connection, stream_id: i64, access: &Access) -> Result<(), ToolError> {
    check_enrollment(conn, access)?;
    let key = policy::member_key(access);
    policy::admit(members(conn, stream_id, key.as_deref())?, access)
}

fn exceeds_bounds(required: u64, max_bytes: u64, ack: Option<&AckResult>) -> ToolError {
    let mut details = json!({"max_bytes": max_bytes, "required_bytes": required});
    if let Some(ack) = ack {
        details["ack_result"] = crate::json(ack);
    }
    ToolError::new(
        ErrorCode::BatchExceedsBounds,
        format!("the next batch needs {required} bytes but this receive allows {max_bytes}; nothing was delivered or acknowledged beyond any ack_result shown"),
    )
    .with_details(details)
}

fn event(row: &Row<'_>) -> Result<EventEnvelope, ToolError> {
    let sequence: i64 = row.get(0)?;
    let payload: String = row.get(3)?;
    let recipient: Option<String> = row.get(5)?;
    let sender: Option<String> = row.get(6)?;
    Ok(EventEnvelope {
        message_id: row.get(1)?,
        sequence: to_u64(sequence),
        published_at: row.get(2)?,
        delivery: EventDelivery::from_recipient(recipient.as_deref()),
        sender,
        recipient,
        payload: serde_json::from_str(&payload).map_err(|error| {
            ToolError::internal(format!("a stored payload is not JSON: {error}"))
        })?,
        publisher: row.get(4)?,
    })
}

/// Sequences, attempts and generations are positive SQLite integers.
fn to_u64(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

fn to_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::WaitEnd;

    #[test]
    fn release_rechecks_ownership_before_recording_a_delivery() {
        for delete in [false, true] {
            let conn = Connection::open_in_memory().unwrap();
            conn.pragma_update(None, "foreign_keys", "ON").unwrap();
            conn.execute_batch(SCHEMA).unwrap();
            let mut store = Store {
                conn,
                _lock: None,
                limits: Limits::default(),
            };
            let access = Access::default();
            store.create_stream("orders", &access, None).unwrap();
            let (SubscriptionResult::Created { handle, .. }, _, _) = store
                .create_subscription("orders", "reader", &access)
                .unwrap()
            else {
                panic!("created subscription");
            };
            store
                .publish(Publication {
                    stream: "orders",
                    key: "first",
                    payload: "\"hello\"",
                    sender_label: None,
                    recipient_label: None,
                    ack: None,
                    access: &access,
                    claims: None,
                    digest: b"first",
                })
                .unwrap();
            let admission = store.admit(&handle, &access, None, true).unwrap();
            let bounds = Bounds {
                max_events: 10,
                max_bytes: RESULT_LIMIT,
                wait: true,
            };
            let id = RequestId::Number(1);
            let Selection::Sealed(batch) = store.select(&admission, &bounds, &id).unwrap() else {
                panic!("sealed batch");
            };
            if delete {
                store
                    .delete_subscription("orders", &access, "reader")
                    .unwrap();
            } else {
                store.admit(&handle, &access, None, true).unwrap();
            }
            let result = store
                .release(
                    &admission,
                    &batch,
                    WaitReport {
                        ended_by: WaitEnd::Backlog,
                    },
                    &bounds,
                    &id,
                    false,
                )
                .unwrap();
            assert!(matches!(result, ReceiveResult::Superseded { .. }));
            if !delete {
                let attempts: i64 = store
                    .conn
                    .query_row(
                        "SELECT attempts FROM batches WHERE id = ?1",
                        [batch.row_id],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert_eq!(attempts, 0);
            }
        }
    }
}
