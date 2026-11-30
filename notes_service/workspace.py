"""Workspace storage: one SQLite database file per generation (no WAL).

Each workspace is a single self-contained file ``<tenant_root>/ws-<gen>.db``.
A new generation is materialized as ``.building-...`` then atomically renamed to
``ws-<gen>.db`` before the control DB is told about it.  Publishing a switch is
a control-DB transaction that adds the workspace row and flips
``tenants.current_gen`` / ``current_dir`` to the already-complete file, so a
crash leaves the control DB pointing at one complete workspace and nothing
else.  Because workspace files never use WAL, a note write can be committed
atomically together with its request-log row and its generation fence using a
single SQLite transaction with ATTACH on the control DB.
"""

from __future__ import annotations

import os
import sqlite3
import time
from pathlib import Path

WORKSPACE_SCHEMA = """
CREATE TABLE IF NOT EXISTS notes (
    note_id     TEXT PRIMARY KEY,
    title       TEXT NOT NULL,
    body        TEXT NOT NULL,
    version     INTEGER NOT NULL,
    updated_at  REAL NOT NULL
);
"""

SCHEMA_MARKER = "note-workspace/1"

WORKSPACE_SCHEMA = WORKSPACE_SCHEMA + """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


def workspace_path(tenant_root: Path, gen: int) -> Path:
    return Path(tenant_root) / f"ws-{gen}.db"


def _fsync_file(path: Path) -> None:
    with open(path, "rb+") as f:
        os.fsync(f.fileno())


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def configure(conn: sqlite3.Connection) -> None:
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA busy_timeout=30000")


def connect(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(path), timeout=30.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    configure(conn)
    return conn


def _write_db(dest: Path, notes: list[dict] | None) -> None:
    if dest.exists():
        dest.unlink()
    conn = connect(dest)
    try:
        conn.executescript(WORKSPACE_SCHEMA)
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES ('format', ?)",
            (SCHEMA_MARKER,),
        )
        if notes:
            for note in notes:
                conn.execute(
                    "INSERT INTO notes(note_id, title, body, version, updated_at) "
                    "VALUES (?,?,?,?,?)",
                    (
                        note["note_id"],
                        note["title"],
                        note["body"],
                        int(note["version"]),
                        float(note["updated_at"]),
                    ),
                )
        conn.execute("COMMIT")
    finally:
        conn.close()
    _fsync_file(dest)


def build_workspace(
    tenant_root: Path, gen: int, notes: list[dict] | None, fault_hook=None
) -> Path:
    """Build a complete workspace file for ``gen`` and atomically place it."""
    tenant_root = Path(tenant_root)
    tenant_root.mkdir(parents=True, exist_ok=True)
    final = workspace_path(tenant_root, gen)
    building = tenant_root / f".building-ws-{gen}.db"
    if final.exists():
        raise ValueError("workspace generation already exists")
    _write_db(building, notes)
    if fault_hook:
        # Pause between writing the temp file and the atomic rename, so a crash
        # here leaves only a ``.building-`` artifact -- never a workspace file
        # the control DB could point at.
        fault_hook("materialize_before_rename", {"gen": gen, "building": building.name})
    os.replace(building, final)
    _fsync_dir(tenant_root)
    return final


def delete_workspace(tenant_root: Path, gen: int) -> None:
    p = workspace_path(tenant_root, gen)
    try:
        p.unlink()
    except FileNotFoundError:
        pass
    _fsync_dir(Path(tenant_root))


def get_note(path: Path, note_id: str) -> dict | None:
    conn = connect(path)
    try:
        row = conn.execute(
            "SELECT note_id, title, body, version, updated_at FROM notes WHERE note_id = ?",
            (note_id,),
        ).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()
