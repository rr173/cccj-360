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

SCHEMA_VERSION = 3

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
