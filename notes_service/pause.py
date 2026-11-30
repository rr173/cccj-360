"""Debug pause points.

The task requires *controllable* request pause points so a demo/test can stop a
request between admission and commit (or mid-stream) and observe switch
semantics.  Gates are rows in the control DB, not process memory, so

* a request paused in one worker can be released by an HTTP call handled by
  another worker, and
* a restart marks gates abandoned instead of stranding waiters forever.

Endpoints are only mounted when debug mode is enabled.
"""

from __future__ import annotations

import json
import time
import uuid

from .schema import Database

VALID_POINTS = {
    "after_admission",
    "before_write_commit",
    "read_before_stream",
    "read_mid_stream",
    "snapshot_before_publish",
    "prepare_after_verify",
    "materialize_before_rename",
    "prepare_before_publish",
    "switch_before_commit",
    "switch_after_commit",
    "attachment_download_start",
}


class PausedAbandoned(Exception):
    """The gate was abandoned (e.g. process restarted) while waiting."""


def create_gate(
    db: Database,
    point: str,
    tenant: str | None,
    request_id: str | None,
    detail: dict | None = None,
    owner_boot: str | None = None,
) -> str:
    if point not in VALID_POINTS:
        raise ValueError(f"unknown pause point {point!r}")
    token = uuid.uuid4().hex
    conn = db.connect()
    try:
        conn.execute(
            "INSERT INTO pause_points(token, point, tenant, request_id, state, detail, "
            "owner_boot, created_at) VALUES (?,?,?,?,'waiting',?,?,?)",
            (
                token,
                point,
                tenant,
                request_id,
                json.dumps(detail or {}, sort_keys=True),
                owner_boot,
                time.time(),
            ),
        )
    finally:
        conn.close()
    return token


def release_gate(db: Database, token: str) -> bool:
    conn = db.connect()
    try:
        cur = conn.execute(
            "UPDATE pause_points SET state='released', released_at=? "
            "WHERE token=? AND state='waiting'",
            (time.time(), token),
        )
        return cur.rowcount > 0
    finally:
        conn.close()


def release_all(db: Database, point: str | None = None) -> int:
    conn = db.connect()
    try:
        n = 0
        rows = conn.execute(
            "SELECT token FROM pause_points WHERE state='waiting'"
            + (" AND point=?" if point else ""),
            ((point,) if point else ()),
        ).fetchall()
        for row in rows:
            n += release_gate(db, row["token"])
        return n
    finally:
        conn.close()


def abandon_stale_gates(db: Database) -> int:
    """Mark every waiting gate abandoned; called once at startup."""
    conn = db.connect()
    try:
        cur = conn.execute(
            "UPDATE pause_points SET state='abandoned', released_at=? WHERE state='waiting'",
            (time.time(),),
        )
        return cur.rowcount
    finally:
        conn.close()


def wait_gate(db: Database, token: str, timeout: float = 30.0) -> None:
    """Block until the gate is released.  Raises PausedAbandoned on abandon/timeout."""
    deadline = time.monotonic() + timeout
    delay = 0.005
    while True:
        conn = db.connect()
        try:
            row = conn.execute(
                "SELECT state FROM pause_points WHERE token=?", (token,)
            ).fetchone()
        finally:
            conn.close()
        state = row["state"] if row else "abandoned"
        if state == "released":
            return
        if state in ("abandoned", "timeout"):
            raise PausedAbandoned(token)
        if time.monotonic() >= deadline:
            conn = db.connect()
            try:
                conn.execute(
                    "UPDATE pause_points SET state='timeout', released_at=? WHERE token=?",
                    (time.time(), token),
                )
            finally:
                conn.close()
            raise PausedAbandoned(token)
        time.sleep(delay)
        delay = min(delay * 1.5, 0.05)
