"""Control-plane SQLite schema and connections.

The control database (``state.db``) is the single authority for routing:
``tenants.current_gen`` is read on *admission* of every HTTP request and is
durable, so no web process keeps the routing generation only in memory.

It also holds durable request records (one row per admitted request), snapshot
and restore metadata, the workspace registry, and debug pause points.

Journal mode is deliberately NOT WAL: note writes commit atomically across the
control DB and the per-generation workspace DB via a single SQLite transaction
using ATTACH, and SQLite only guarantees atomic multi-database commits when
none of the databases uses WAL.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

SCHEMA_VERSION = 4

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tenants (
    tenant       TEXT PRIMARY KEY,
    current_gen  INTEGER NOT NULL,
    current_dir  TEXT NOT NULL,
    next_gen     INTEGER NOT NULL,
    status       TEXT NOT NULL DEFAULT 'ok',   -- ok | corrupt
    created_at   REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS workspaces (
    tenant       TEXT NOT NULL,
    gen          INTEGER NOT NULL,
    dir_name     TEXT NOT NULL,
    status       TEXT NOT NULL,   -- current | candidate | retired | discarded | reclaimed | corrupt
    source       TEXT NOT NULL,   -- initial | snapshot:<id>
    note_count   INTEGER NOT NULL DEFAULT 0,
    created_at   REAL NOT NULL,
    retired_at   REAL,
    reclaimed_at REAL,
    PRIMARY KEY (tenant, gen)
);

CREATE TABLE IF NOT EXISTS snapshots (
    snapshot_id      TEXT PRIMARY KEY,
    tenant           TEXT NOT NULL,
    source_gen       INTEGER NOT NULL,
    dir_name         TEXT NOT NULL,
    note_count       INTEGER NOT NULL,
    content_sha256   TEXT NOT NULL,
    created_at       REAL NOT NULL,
    status           TEXT NOT NULL DEFAULT 'ready',  -- ready | reclaimed | missing
    reclaimed_at     REAL
);

CREATE TABLE IF NOT EXISTS restores (
    restore_id       TEXT PRIMARY KEY,
    tenant           TEXT NOT NULL,
    snapshot_id      TEXT NOT NULL,
    status           TEXT NOT NULL,   -- preparing | prepared | switched | discarded | failed | interrupted
    base_gen         INTEGER,
    candidate_gen    INTEGER,
    candidate_dir    TEXT,
    note_count       INTEGER,
    prepare_result_json TEXT,
    result_json      TEXT,
    error            TEXT,
    owner_boot       TEXT,
    created_at       REAL NOT NULL,
    prepared_at      REAL,
    switched_at      REAL,
    discarded_at     REAL
);

-- One row per admitted HTTP request (read or write).  Used for idempotent
-- retries, for the write commit's generation fence, and to know when a read
-- response is still streaming (so its workspace cannot be reclaimed).
CREATE TABLE IF NOT EXISTS request_log (
    request_id     TEXT PRIMARY KEY,
    tenant         TEXT NOT NULL,
    gen            INTEGER NOT NULL,
    kind           TEXT NOT NULL,    -- read | write | internal-read
    operation      TEXT NOT NULL,
    state          TEXT NOT NULL,    -- accepted | streaming | committed | finished | rejected | abandoned
    http_status    INTEGER,
    result_json    TEXT,
    error          TEXT,
    owner_boot     TEXT,
    accepted_at    REAL NOT NULL,
    finished_at    REAL
);

-- Debug pause gates.  Kept in the DB (not process memory) so a request paused
-- in one web process can be released through another, and a restart can
-- abandon gates whose request is gone.
CREATE TABLE IF NOT EXISTS pause_points (
    token        TEXT PRIMARY KEY,
    point        TEXT NOT NULL,
    tenant       TEXT,
    request_id   TEXT,
    state        TEXT NOT NULL,    -- waiting | released | timeout | abandoned
    detail       TEXT,
    owner_boot   TEXT,
    created_at   REAL NOT NULL,
    released_at  REAL
);

-- Liveness leases.  A starting process may only abandon in-flight requests
-- that belong to a boot which is provably gone, so routing and request state
-- can safely live in SQLite even with several web processes.
CREATE TABLE IF NOT EXISTS boots (
    boot_id       TEXT PRIMARY KEY,
    pid           INTEGER NOT NULL,
    hostname      TEXT NOT NULL,
    started_at    REAL NOT NULL,
    heartbeat_at  REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_request_log_tenant ON request_log(tenant, gen, state);
CREATE INDEX IF NOT EXISTS idx_workspaces_tenant ON workspaces(tenant, status);
CREATE INDEX IF NOT EXISTS idx_restores_tenant ON restores(tenant, status);

-- ------------------------------------------------------------ attachments
-- Per-tenant quota overrides.  The default limit comes from deployment
-- configuration (NOTES_TENANT_QUOTA_BYTES); a row here wins for one tenant.
CREATE TABLE IF NOT EXISTS tenant_limits (
    tenant       TEXT PRIMARY KEY,
    quota_bytes  INTEGER NOT NULL,
    updated_at   REAL NOT NULL
);

-- One row per distinct (tenant, sha256) content blob.  A blob is counted once
-- against the tenant's quota regardless of how many uploads/notes/snapshots
-- reference it.  Rows are inserted on verification and deleted when the last
-- retention source disappears (the on-disk file is unlinked just after).
CREATE TABLE IF NOT EXISTS blobs (
    tenant       TEXT NOT NULL,
    sha256       TEXT NOT NULL,
    size_bytes   INTEGER NOT NULL,
    status       TEXT NOT NULL DEFAULT 'present',  -- present | orphaned (transient)
    created_at   REAL NOT NULL,
    reclaimed_at REAL,
    PRIMARY KEY (tenant, sha256)
);

-- Client-issued upload credentials.  An upload reserves quota the moment it is
-- created, before any byte is received.  States:
--   open       credential valid, bytes may be (re)sent until expires_at
--   completed  bytes verified against the declared sha256/length; referenceable
--   cancelled  client cancelled; no completion or new references allowed
--   expired    credential past its expiry; terminal, reservation released
--   failed     terminal rejection (e.g. never recoverable); reservation released
CREATE TABLE IF NOT EXISTS uploads (
    upload_id    TEXT PRIMARY KEY,
    tenant       TEXT NOT NULL,
    sha256       TEXT NOT NULL,
    size_bytes   INTEGER NOT NULL,
    status       TEXT NOT NULL,    -- open | completed | cancelled | expired | failed
    expires_at   REAL NOT NULL,
    created_at   REAL NOT NULL,
    completed_at REAL,
    cancelled_at REAL,
    error        TEXT,
    owner_boot   TEXT,             -- boot currently streaming bytes (PUT in flight)
    UNIQUE (tenant, upload_id)
);

-- Attachment association of a note in one workspace generation.  Stored in the
-- control DB (not the per-generation workspace file) so quota and retention
-- bookkeeping stays in one transaction.  A row is a retention source for the
-- blob it names.  Snapshots fix exactly this set at snapshot time.
CREATE TABLE IF NOT EXISTS note_attachments (
    tenant       TEXT NOT NULL,
    gen          INTEGER NOT NULL,
    note_id      TEXT NOT NULL,
    attachment_id TEXT NOT NULL,
    sha256       TEXT NOT NULL,
    size_bytes   INTEGER NOT NULL,
    filename     TEXT,
    media_type   TEXT,
    added_at     REAL NOT NULL,
    PRIMARY KEY (tenant, gen, note_id, attachment_id)
);

-- Blob references retained by a snapshot.  Rows are written while the snapshot
-- is being made and hold the blobs until the snapshot is reclaimed, so removing
-- an attachment from the live note never breaks downloads from an old snapshot.
CREATE TABLE IF NOT EXISTS snapshot_attachments (
    snapshot_id  TEXT NOT NULL,
    tenant       TEXT NOT NULL,
    note_id      TEXT NOT NULL,
    sha256       TEXT NOT NULL,
    size_bytes   INTEGER NOT NULL,
    attachment_id TEXT NOT NULL,
    filename     TEXT,
    media_type   TEXT,
    PRIMARY KEY (snapshot_id, attachment_id)
);

-- In-flight downloads pin their blobs for the response lifetime, mirroring how
-- a streaming read pins its workspace generation.  The pin is taken in the same
-- transaction that validates the live note->blob association, before any byte.
CREATE TABLE IF NOT EXISTS attachment_downloads (
    download_id  TEXT PRIMARY KEY,
    tenant       TEXT NOT NULL,
    sha256       TEXT NOT NULL,
    owner_boot   TEXT,
    started_at   REAL NOT NULL,
    finished_at  REAL
);

CREATE INDEX IF NOT EXISTS idx_uploads_tenant ON uploads(tenant, status, expires_at);
CREATE INDEX IF NOT EXISTS idx_note_att_lookup ON note_attachments(tenant, gen, note_id);
CREATE INDEX IF NOT EXISTS idx_note_att_blob ON note_attachments(tenant, sha256);
CREATE INDEX IF NOT EXISTS idx_snap_att ON snapshot_attachments(tenant, sha256);
CREATE INDEX IF NOT EXISTS idx_downloads_blob ON attachment_downloads(tenant, sha256, finished_at);
"""


def _configure(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=30000")


class Database:
    """Opens short-lived control-database connections."""

    def __init__(self, path: Path):
        self.path = Path(path)

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.path,
            timeout=30.0,
            isolation_level=None,  # explicit transactions
        )
        conn.row_factory = sqlite3.Row
        _configure(conn)
        return conn

    def initialize(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = self.connect()
        try:
            conn.executescript(SCHEMA)
            conn.execute(
                "INSERT OR IGNORE INTO meta(key, value) VALUES ('schema_version', ?)",
                (str(SCHEMA_VERSION),),
            )
        finally:
            conn.close()
