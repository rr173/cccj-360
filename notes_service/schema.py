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

SCHEMA_VERSION = 6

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
    owner_id     TEXT,                          -- deployment-configured owner user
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
    actor_id       TEXT,             -- verified X-User-ID of the admitting caller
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

-- ----------------------------------------------------------- offline sync
-- One row per *text version ever issued* of a note in a workspace generation.
-- The opaque ``credential`` is what an offline client later presents to prove
-- which (tenant, workspace, note, version) text it edited from.  Rows are
-- retained independently of the change log below, so a credential stays
-- verifiable even after its change record has been pruned.  The unique
-- (tenant, gen, note_id, version) constraint makes backfilling the
-- pre-sync-era versions of existing notes idempotent.
CREATE TABLE IF NOT EXISTS note_versions (
    tenant      TEXT NOT NULL,
    gen         INTEGER NOT NULL,
    note_id     TEXT NOT NULL,
    version     INTEGER NOT NULL,
    title       TEXT NOT NULL,
    body        TEXT NOT NULL,
    credential  TEXT NOT NULL,
    created_at  REAL NOT NULL,
    PRIMARY KEY (tenant, gen, note_id, version)
);

-- Durable, append-only change log for one workspace generation.  Every write
-- that produced a text version lands one row in commit order (a monotonically
-- increasing per-(tenant, gen) ``seq``): both ordinary note create/update
-- versions and versions produced by an offline-draft merge.  Each row stores
-- the full post-write title/body, so a client replaying the log sees the exact
-- content at that write even if the note is edited again later.  Only the most
-- recent configured number of rows per generation is retained; pruning old
-- rows invalidates cursors that have not delivered them (the client is told to
-- re-sync from a full snapshot).
CREATE TABLE IF NOT EXISTS note_changes (
    tenant      TEXT NOT NULL,
    gen         INTEGER NOT NULL,
    seq         INTEGER NOT NULL,
    note_id     TEXT NOT NULL,
    title       TEXT NOT NULL,
    body        TEXT NOT NULL,
    version     INTEGER NOT NULL,
    credential  TEXT NOT NULL,
    origin      TEXT NOT NULL,           -- api | draft
    created_at  REAL NOT NULL,
    PRIMARY KEY (tenant, gen, seq)
);

-- Idempotent offline-draft submissions.  The first outcome of a
-- (tenant, draft_id) -- applied, no-op, or a conflict with its conflict
-- fields -- is stored durably and returned unchanged on every retry, even
-- across restores and restarts.  A re-send carrying different content is
-- rejected deterministically.
CREATE TABLE IF NOT EXISTS draft_submissions (
    tenant        TEXT NOT NULL,
    draft_id      TEXT NOT NULL,
    note_id       TEXT NOT NULL,
    base_gen      INTEGER NOT NULL,
    base_version  INTEGER NOT NULL,
    credential    TEXT NOT NULL,
    content_hash  TEXT NOT NULL,
    status        TEXT NOT NULL,         -- applied | no_change | conflict | error
    result_json   TEXT NOT NULL,
    http_status   INTEGER NOT NULL,
    created_at    REAL NOT NULL,
    PRIMARY KEY (tenant, draft_id)
);

CREATE INDEX IF NOT EXISTS idx_note_versions_lookup
    ON note_versions(tenant, gen, note_id, version);
CREATE INDEX IF NOT EXISTS idx_note_versions_credential
    ON note_versions(tenant, credential);
CREATE INDEX IF NOT EXISTS idx_note_changes_cursor
    ON note_changes(tenant, gen, seq);
CREATE INDEX IF NOT EXISTS idx_drafts_tenant ON draft_submissions(tenant, draft_id);

-- ------------------------------------------------------------- member sharing
-- Per-note member grants.  A row is one (tenant, note, user) authorization:
--   reader -> may read/sync/download the note and its current attachments;
--   editor -> reader rights plus text edits through the update/draft APIs.
-- Grants are keyed by note id only, not workspace generation: when a workspace
-- is restored into a new generation the same note ids keep their current
-- grants, and snapshot contents never restore old grants.  Every grant change
-- (insert, role change, revoke) bumps ``grant_epoch`` for that member's note,
-- which invalidates the member's sync cursor and any outstanding draft
-- credentials for the note.
CREATE TABLE IF NOT EXISTS note_grants (
    tenant       TEXT NOT NULL,
    note_id      TEXT NOT NULL,
    user_id      TEXT NOT NULL,
    role         TEXT NOT NULL,            -- reader | editor
    grant_epoch  INTEGER NOT NULL DEFAULT 1,
    created_at   REAL NOT NULL,
    updated_at   REAL NOT NULL,
    PRIMARY KEY (tenant, note_id, user_id)
);

-- Per-(tenant, user) view of the change log.  Each member has an independent
-- watermark: full sync stamps the highest seq at delivery time, and a change
-- row becomes the member's next delivery only once it is visible to them, so
-- a member can never skip over a not-yet-delivered visible change.  The row
-- also carries the ``grant_epoch`` the cursor was issued under; any grant
-- change for the member invalidates the cursor (the row is deleted, and the
-- next changes call demands a fresh full sync).
CREATE TABLE IF NOT EXISTS sync_cursors (
    tenant       TEXT NOT NULL,
    user_id      TEXT NOT NULL,
    gen          INTEGER NOT NULL,
    seq          INTEGER NOT NULL,
    grant_epoch  INTEGER NOT NULL,
    issued_at    REAL NOT NULL,
    PRIMARY KEY (tenant, user_id)
);

CREATE INDEX IF NOT EXISTS idx_note_grants_user ON note_grants(tenant, user_id);
CREATE INDEX IF NOT EXISTS idx_note_grants_note ON note_grants(tenant, note_id);

-- Per-member high-water mark of grant epochs.  Grant rows are deleted on
-- revoke, but the watermark survives, so a re-grant (even of the same role)
-- always starts a strictly higher epoch and can never resurrect a cursor or
-- credential claim from before the revoke.
CREATE TABLE IF NOT EXISTS grant_epochs (
    tenant       TEXT NOT NULL,
    user_id      TEXT NOT NULL,
    next_epoch   INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (tenant, user_id)
);

-- Per-member claims on version credentials delivered through read/sync.  A
-- draft from a member is only accepted with a credential the member claimed
-- while their *current* continuous grant was in force: the claim's
-- grant_epoch must equal the grant row's current epoch.  Any permission
-- change bumps the epoch, so credentials obtained before it must be
-- re-claimed via a fresh read/sync.  The owner is identity-based and needs
-- no claims.
CREATE TABLE IF NOT EXISTS credential_claims (
    tenant       TEXT NOT NULL,
    user_id      TEXT NOT NULL,
    gen          INTEGER NOT NULL,
    note_id      TEXT NOT NULL,
    credential   TEXT NOT NULL,
    grant_epoch  INTEGER NOT NULL,
    claimed_at   REAL NOT NULL,
    PRIMARY KEY (tenant, user_id, credential)
);

CREATE INDEX IF NOT EXISTS idx_credential_claims_user
    ON credential_claims(tenant, user_id, note_id);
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
            # In-place migrations for control databases created before the
            # member-sharing schema (their CREATE TABLE statements lack the
            # new columns).
            self._add_column_if_missing(conn, "tenants", "owner_id", "TEXT")
            self._add_column_if_missing(
                conn, "draft_submissions", "submitter_id", "TEXT"
            )
            self._add_column_if_missing(conn, "request_log", "actor_id", "TEXT")
            conn.execute(
                "INSERT OR IGNORE INTO meta(key, value) VALUES ('schema_version', ?)",
                (str(SCHEMA_VERSION),),
            )
            conn.execute(
                "UPDATE meta SET value=? WHERE key='schema_version'",
                (str(SCHEMA_VERSION),),
            )
        finally:
            conn.close()

    @staticmethod
    def _add_column_if_missing(
        conn: sqlite3.Connection, table: str, column: str, decl: str
    ) -> None:
        cols = {r["name"] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
        if column not in cols:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {decl}")
