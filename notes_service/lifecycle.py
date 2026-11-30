"""Process liveness leases and restart recovery.

Two pieces of shared state must survive a crash *and* work with several web
processes sharing one data directory:

* in-flight requests (admitted but not committed) and streaming reads (their
  workspace must not be reclaimed underneath them),
* pause gates.

Both are rows in the control DB tagged with the owning process ``boot_id``.
Each process heartbeats its own ``boots`` row.  On startup a process abandons
records owned by a boot on the same host that is provably gone: either its PID
no longer exists, or its heartbeat is older than a generous stale threshold.
Records whose owner cannot be proven dead are left alone -- the owning process
will finish them, or fail closed if the workspace moved on.
"""

from __future__ import annotations

import os
import socket
import time
import uuid

from .schema import Database

STALE_AFTER_SECONDS = 15.0


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def register_boot(db: Database) -> str:
    boot_id = uuid.uuid4().hex
    now = time.time()
    conn = db.connect()
    try:
        conn.execute(
            "INSERT INTO boots(boot_id, pid, hostname, started_at, heartbeat_at) "
            "VALUES (?,?,?,?,?)",
            (boot_id, os.getpid(), socket.gethostname(), now, now),
        )
    finally:
        conn.close()
    return boot_id


def heartbeat(db: Database, boot_id: str) -> None:
    conn = db.connect()
    try:
        conn.execute(
            "UPDATE boots SET heartbeat_at=? WHERE boot_id=?", (time.time(), boot_id)
        )
    finally:
        conn.close()


def unregister_boot(db: Database, boot_id: str) -> None:
    conn = db.connect()
    try:
        conn.execute("DELETE FROM boots WHERE boot_id=?", (boot_id,))
    finally:
        conn.close()


def _dead_boots(db: Database, boot_id: str, stale_after: float) -> list[str]:
    now = time.time()
    conn = db.connect()
    try:
        rows = conn.execute(
            "SELECT boot_id, pid, heartbeat_at FROM boots WHERE hostname=? AND boot_id<>?",
            (socket.gethostname(), boot_id),
        ).fetchall()
    finally:
        conn.close()
    dead = []
    for r in rows:
        if not _pid_alive(int(r["pid"])) or (now - r["heartbeat_at"]) > stale_after:
            dead.append(r["boot_id"])
    return dead


def recover_from_dead_processes(db: Database, boot_id: str, stale_after: float = STALE_AFTER_SECONDS) -> dict:
    """Abandon orphaned records owned by provably-dead boots on this host."""
    now = time.time()
    dead = _dead_boots(db, boot_id, stale_after)
    result = {
        "abandoned_requests": 0,
        "abandoned_gates": 0,
        "dead_boots": dead,
    }
    conn = db.connect()
    try:
        for dead_boot in dead:
            cur = conn.execute(
                "UPDATE request_log SET state='abandoned', finished_at=?, "
                "error='owner process died before finishing' "
                "WHERE owner_boot=? AND state IN ('accepted','streaming')",
                (now, dead_boot),
            )
            result["abandoned_requests"] += cur.rowcount
            cur = conn.execute(
                "UPDATE pause_points SET state='abandoned', released_at=? "
                "WHERE owner_boot=? AND state='waiting'",
                (now, dead_boot),
            )
            result["abandoned_gates"] += cur.rowcount
            conn.execute("DELETE FROM boots WHERE boot_id=?", (dead_boot,))
    finally:
        conn.close()
    return result


def counts(db: Database) -> dict:
    conn = db.connect()
    try:
        out = {}
        for table in ("tenants", "workspaces", "snapshots", "restores", "request_log"):
            out[table] = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        return out
    finally:
        conn.close()
