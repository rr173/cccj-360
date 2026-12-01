"""Offline sync: full snapshots, a durable change log, and draft merging.

Three pieces live in the control SQLite database so they survive process
interruption and stay consistent under the same serialized write lock the rest
of the service uses:

1. ``note_versions`` -- one row per *text version ever issued* of a note in a
   workspace generation, each carrying an opaque ``credential``.  A credential
   proves that an offline edit started from a real (tenant, workspace, note,
   version) text.  These rows are never pruned, so a credential stays
   verifiable even after the change record that introduced it is gone.

2. ``note_changes`` -- an append-only, per-generation log.  Every write that
   produced a text version (ordinary API write *or* merged offline draft) gets
   one row with a monotonically increasing ``seq`` and the full post-write
   content.  Cursors name a ``(gen, seq)`` position, and pages are served by a
   primary-key range scan -- never a full-workspace scan.  Only the most
   recent configured number of rows per active workspace is retained; a cursor
   whose rows were pruned yields an explicit "re-run a full sync" error.

3. ``draft_submissions`` -- the durable idempotency record for one client
   draft id.  Its first terminal outcome (merged, no-op, conflict, or a
   terminal validation error) is returned unchanged on every retry with the
   same id; a re-send carrying different content is rejected deterministically.

A restore/switch gives the tenant a new workspace generation.  Credentials and
cursors are generation-scoped, so old cursors demand a fresh full sync and an
unprocessed draft from the old generation can never write into the restored
workspace -- even when note ids and version numbers coincide -- while an
already-processed draft still replays its original stored outcome.
"""

from __future__ import annotations

import base64
import hashlib
import json
import sqlite3
import time
import uuid

from .config import NOTE_ID_RE, Settings
from .schema import Database


class SyncError(Exception):
    def __init__(self, status: int, code: str, message: str, **extra):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = extra


def _now() -> float:
    return time.time()


def new_credential() -> str:
    """Opaque, unguessable token naming one issued note text version."""
    return "ver-" + uuid.uuid4().hex


# --------------------------------------------------------------------- cursors
def encode_cursor(gen: int, seq: int) -> str:
    raw = json.dumps({"g": int(gen), "s": int(seq)}, sort_keys=True).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(token: str) -> tuple[int, int]:
    try:
        padded = token + "=" * (-len(token) % 4)
        raw = base64.urlsafe_b64decode(padded.encode())
        data = json.loads(raw.decode())
        gen = int(data["g"])
        seq = int(data["s"])
    except (ValueError, TypeError, KeyError, json.JSONDecodeError) as exc:
        raise SyncError(400, "invalid_cursor", "cursor is malformed; start from a full sync") from exc
    if gen < 1 or seq < 0:
        raise SyncError(400, "invalid_cursor", "cursor is malformed; start from a full sync")
    return gen, seq


def content_hash(note_id: str, base_version: int, credential: str, fields: dict) -> str:
    """Stable hash of everything that defines a draft submission's content.

    Two submissions with the same draft id and the same hash are retries; the
    same id with a different hash is a deterministic conflict.
    """
    payload = json.dumps(
        {
            "note_id": note_id,
            "base_version": int(base_version),
            "credential": credential,
            "title": fields.get("title"),
            "body": fields.get("body"),
        },
        sort_keys=True,
    )
    return hashlib.sha256(payload.encode()).hexdigest()


class SyncManager:
    def __init__(self, settings: Settings, db: Database):
        self.s = settings
        self.db = db

    # ----------------------------------------------------------- write hooks
    def record_write(
        self,
        conn: sqlite3.Connection,
        *,
        tenant: str,
        gen: int,
        note: dict,
        origin: str = "api",
    ) -> str:
        """Record a freshly committed text version inside the write transaction.

        Called from the fenced note-write transaction, so the note row, its
        version credential, the change-log row and the request log commit
        atomically and are visible together (or not at all) after a crash.
        Returns the issued credential.
        """
        credential = new_credential()
        now = _now()
        conn.execute(
            "INSERT INTO note_versions(tenant, gen, note_id, version, title, body, credential, created_at) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (
                tenant,
                gen,
                note["note_id"],
                int(note["version"]),
                note["title"],
                note["body"],
                credential,
                now,
            ),
        )
        row = conn.execute(
            "SELECT COALESCE(MAX(seq), 0) AS max_seq FROM note_changes WHERE tenant=? AND gen=?",
            (tenant, gen),
        ).fetchone()
        next_seq = int(row["max_seq"]) + 1
        conn.execute(
            "INSERT INTO note_changes(tenant, gen, seq, note_id, title, body, version, credential, "
            "origin, created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                tenant,
                gen,
                next_seq,
                note["note_id"],
                note["title"],
                note["body"],
                int(note["version"]),
                credential,
                origin,
                now,
            ),
        )
        self._prune_locked(conn, tenant, gen)
        return credential

    def _prune_locked(self, conn: sqlite3.Connection, tenant: str, gen: int) -> None:
        """Keep only the most recent ``sync_change_retention`` change rows.

        Version credentials are retained independently and never pruned here.
        """
        keep = max(1, int(self.s.sync_change_retention))
        row = conn.execute(
            "SELECT COALESCE(MAX(seq), 0) AS max_seq FROM note_changes WHERE tenant=? AND gen=?",
            (tenant, gen),
        ).fetchone()
        cutoff = int(row["max_seq"]) - keep
        if cutoff > 0:
            conn.execute(
                "DELETE FROM note_changes WHERE tenant=? AND gen=? AND seq<=?",
                (tenant, gen, cutoff),
            )

    def _change_view(self, row: sqlite3.Row) -> dict:
        return {
            "note_id": row["note_id"],
            "title": row["title"],
            "body": row["body"],
            "version": int(row["version"]),
            "credential": row["credential"],
            "origin": row["origin"],
        }

    def _note_with_credential(self, conn, tenant: str, gen: int, note_row: sqlite3.Row) -> dict:
        note = dict(note_row)
        note["version"] = int(note["version"])
        v = conn.execute(
            "SELECT credential FROM note_versions "
            "WHERE tenant=? AND gen=? AND note_id=? AND version=?",
            (tenant, gen, note["note_id"], note["version"]),
        ).fetchone()
        if v is None:
            # Backfill credentials for note versions that existed before the
            # sync tables did (or any version missed by a write path).  The
            # unique key makes this safe under any ordering.
            credential = new_credential()
            conn.execute(
                "INSERT OR IGNORE INTO note_versions(tenant, gen, note_id, version, title, body, "
                "credential, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (
                    tenant,
                    gen,
                    note["note_id"],
                    note["version"],
                    note["title"],
                    note["body"],
                    credential,
                    _now(),
                ),
            )
            v = conn.execute(
                "SELECT credential FROM note_versions "
                "WHERE tenant=? AND gen=? AND note_id=? AND version=?",
                (tenant, gen, note["note_id"], note["version"]),
            ).fetchone()
        note["credential"] = v["credential"]
        return note

    # ------------------------------------------------------------- full sync
    def full_sync(self, adm) -> tuple[dict, bool]:
        """Return every note of the current workspace plus a matching cursor.

        The read, the credential backfill and the generation fence happen in
        one transaction, so the cursor's watermark always corresponds exactly
        to the content delivered in the notes array.
        """
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            logrow = conn.execute(
                "SELECT state, result_json, error, http_status FROM request_log WHERE request_id=?",
                (adm.request_id,),
            ).fetchone()
            if logrow is not None and logrow["state"] == "finished" and logrow["result_json"]:
                conn.execute("ROLLBACK")
                return json.loads(logrow["result_json"]), True
            if logrow is not None and logrow["state"] == "rejected":
                conn.execute("ROLLBACK")
                self._raise_stored_rejection(adm, logrow)
            trow = conn.execute(
                "SELECT current_gen FROM tenants WHERE tenant=?", (adm.tenant,)
            ).fetchone()
            current = int(trow["current_gen"]) if trow else -1
            if current != adm.gen:
                conn.execute("ROLLBACK")
                self._reject(adm.request_id, 409, "workspace_changed")
                raise SyncError(
                    409,
                    "workspace_changed",
                    "the workspace changed before this sync read; retry against the current workspace",
                    admitted_gen=adm.gen,
                    current_gen=current,
                )
            conn.execute("ATTACH DATABASE ? AS ws", (str(adm.path),))
            try:
                note_rows = conn.execute(
                    "SELECT note_id, title, body, version, updated_at FROM ws.notes ORDER BY note_id"
                ).fetchall()
            except sqlite3.Error as exc:
                conn.execute("ROLLBACK")
                raise SyncError(503, "workspace_unavailable", "could not read workspace") from exc
            notes = [
                self._note_with_credential(conn, adm.tenant, adm.gen, r) for r in note_rows
            ]
            watermark = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) AS max_seq FROM note_changes WHERE tenant=? AND gen=?",
                (adm.tenant, adm.gen),
            ).fetchone()["max_seq"]
            result = {
                "workspace_gen": adm.gen,
                "cursor": encode_cursor(adm.gen, int(watermark)),
                "page_limit": int(self.s.sync_page_limit),
                "notes": notes,
            }
            conn.execute(
                "UPDATE request_log SET state='finished', http_status=200, result_json=?, "
                "finished_at=? WHERE request_id=?",
                (json.dumps(result, sort_keys=True), _now(), adm.request_id),
            )
            conn.execute("COMMIT")
            return result, False
        except SyncError:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    # --------------------------------------------------------- change paging
    def fetch_changes(self, adm, cursor_token: str, page_limit: int | None = None) -> tuple[dict, bool]:
        """Deliver one page of changes strictly after the cursor's position."""
        cursor_gen, after_seq = decode_cursor(cursor_token)
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            logrow = conn.execute(
                "SELECT state, result_json, error, http_status FROM request_log WHERE request_id=?",
                (adm.request_id,),
            ).fetchone()
            if logrow is not None and logrow["state"] == "finished" and logrow["result_json"]:
                conn.execute("ROLLBACK")
                return json.loads(logrow["result_json"]), True
            if logrow is not None and logrow["state"] == "rejected":
                conn.execute("ROLLBACK")
                self._raise_stored_rejection(adm, logrow)
            trow = conn.execute(
                "SELECT current_gen FROM tenants WHERE tenant=?", (adm.tenant,)
            ).fetchone()
            current = int(trow["current_gen"]) if trow else -1
            if current != adm.gen:
                conn.execute("ROLLBACK")
                self._reject(adm.request_id, 409, "workspace_changed")
                raise SyncError(
                    409,
                    "workspace_changed",
                    "the workspace changed before this sync read; retry against the current workspace",
                    admitted_gen=adm.gen,
                    current_gen=current,
                )
            if cursor_gen != adm.gen:
                conn.execute("ROLLBACK")
                self._reject(adm.request_id, 409, "resync_required")
                raise SyncError(
                    409,
                    "resync_required",
                    "the cursor belongs to an older workspace generation; run a full sync",
                    cursor_gen=cursor_gen,
                    current_gen=adm.gen,
                )
            # A cursor that names a position below the oldest retained row has
            # missed pruned changes and cannot be continued.
            oldest = conn.execute(
                "SELECT MIN(seq) AS min_seq, COALESCE(MAX(seq), 0) AS max_seq "
                "FROM note_changes WHERE tenant=? AND gen=?",
                (adm.tenant, adm.gen),
            ).fetchone()
            min_seq = int(oldest["min_seq"]) if oldest["min_seq"] is not None else 0
            max_seq = int(oldest["max_seq"])
            if after_seq > 0 and after_seq < min_seq:
                conn.execute("ROLLBACK")
                self._reject(adm.request_id, 409, "resync_required")
                raise SyncError(
                    409,
                    "resync_required",
                    "change history before this cursor was trimmed; run a full sync",
                    oldest_available_seq=min_seq,
                    current_gen=adm.gen,
                )
            limit = max(1, int(page_limit or self.s.sync_page_limit))
            # Fetch one extra row to decide has_more without a second scan.
            rows = conn.execute(
                "SELECT note_id, title, body, version, credential, origin, seq "
                "FROM note_changes WHERE tenant=? AND gen=? AND seq>? "
                "ORDER BY seq ASC LIMIT ?",
                (adm.tenant, adm.gen, after_seq, limit + 1),
            ).fetchall()
            has_more = len(rows) > limit
            page = rows[:limit]
            last_seq = int(page[-1]["seq"]) if page else after_seq
            result = {
                "workspace_gen": adm.gen,
                "changes": [self._change_view(r) for r in page],
                "next_cursor": encode_cursor(adm.gen, last_seq),
                "has_more": has_more,
            }
            conn.execute(
                "UPDATE request_log SET state='finished', http_status=200, result_json=?, "
                "finished_at=? WHERE request_id=?",
                (json.dumps(result, sort_keys=True), _now(), adm.request_id),
            )
            conn.execute("COMMIT")
            return result, False
        except SyncError:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    # ----------------------------------------------------------- drafts
    def submit_draft(
        self,
        adm,
        *,
        draft_id: str,
        note_id: str,
        base_version: int,
        credential: str,
        fields: dict,
    ) -> tuple[dict, int, bool]:
        """Verify a draft's base credential and three-way merge it.

        The whole decision -- credential verification, base/current/draft
        comparison, the workspace write, the change-log append and the durable
        draft outcome -- is one fenced transaction.  Re-sending a draft id
        returns its first stored outcome without touching the workspace.
        """
        if not NOTE_ID_RE.match(draft_id):
            raise SyncError(400, "invalid_draft_id", "draft id is malformed")
        if not NOTE_ID_RE.match(note_id):
            raise SyncError(400, "invalid_note_id", "note id is malformed")
        if isinstance(base_version, bool) or not isinstance(base_version, int) or base_version < 1:
            raise SyncError(400, "invalid_base_version", "base_version must be a positive integer")
        if not isinstance(credential, str) or not credential:
            raise SyncError(400, "invalid_credential", "credential is required")
        title = fields.get("title")
        body = fields.get("body")
        if title is not None and not isinstance(title, str):
            raise SyncError(400, "invalid_body", "title must be a string")
        if body is not None and not isinstance(body, str):
            raise SyncError(400, "invalid_body", "body must be a string")
        if title is None and body is None:
            raise SyncError(400, "missing_fields", "a draft must provide title and/or body")

        digest = content_hash(note_id, base_version, credential, fields)
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            # Idempotency first: a processed draft id always returns its first
            # outcome, even after a workspace switch or a restart.
            prior = conn.execute(
                "SELECT content_hash, result_json, http_status FROM draft_submissions "
                "WHERE tenant=? AND draft_id=?",
                (adm.tenant, draft_id),
            ).fetchone()
            if prior is not None:
                conn.execute("ROLLBACK")
                if prior["content_hash"] != digest:
                    raise SyncError(
                        409,
                        "draft_id_conflict",
                        "draft id was already submitted with different content",
                        draft_id=draft_id,
                    )
                stored = json.loads(prior["result_json"])
                return stored, int(prior["http_status"]), True

            # Replayed HTTP request whose original attempt already finished:
            # mirror the recorded outcome via the normal request log.
            logrow = conn.execute(
                "SELECT state, result_json, error, http_status FROM request_log WHERE request_id=?",
                (adm.request_id,),
            ).fetchone()
            if logrow is not None and logrow["state"] in ("committed", "finished"):
                conn.execute("ROLLBACK")
                return json.loads(logrow["result_json"]), int(logrow["http_status"] or 200), True
            if logrow is not None and logrow["state"] == "rejected":
                conn.execute("ROLLBACK")
                self._raise_stored_rejection(adm, logrow)

            trow = conn.execute(
                "SELECT current_gen FROM tenants WHERE tenant=?", (adm.tenant,)
            ).fetchone()
            current_gen = int(trow["current_gen"]) if trow else -1
            if current_gen != adm.gen:
                conn.execute("ROLLBACK")
                self._reject(adm.request_id, 409, "workspace_changed")
                raise SyncError(
                    409,
                    "workspace_changed",
                    "the workspace changed before this draft committed; retry against the current workspace",
                    admitted_gen=adm.gen,
                    current_gen=current_gen,
                )

            def store_terminal(status: str, result: dict, http_status: int) -> None:
                conn.execute(
                    "INSERT INTO draft_submissions(tenant, draft_id, note_id, base_gen, base_version, "
                    "credential, content_hash, status, result_json, http_status, created_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        adm.tenant,
                        draft_id,
                        note_id,
                        adm.gen,
                        int(base_version),
                        credential,
                        digest,
                        status,
                        json.dumps(result, sort_keys=True),
                        http_status,
                        _now(),
                    ),
                )
                conn.execute(
                    "UPDATE request_log SET state='committed', http_status=?, result_json=?, "
                    "finished_at=? WHERE request_id=?",
                    (http_status, json.dumps(result, sort_keys=True), _now(), adm.request_id),
                )

            try:
                result, http_status = self._apply_draft_locked(
                    conn,
                    adm=adm,
                    draft_id=draft_id,
                    note_id=note_id,
                    base_version=base_version,
                    credential=credential,
                    fields=fields,
                    digest=digest,
                    store_terminal=store_terminal,
                )
            except SyncError as exc:
                # Terminal validation failures are part of the draft's durable
                # outcome, so a retry reports the same rejection.
                if exc.code in ("invalid_credential", "note_not_found"):
                    err_view = {
                        "status": "error",
                        "error": {"code": exc.code, "message": exc.message, **exc.extra},
                        "workspace_gen": adm.gen,
                    }
                    store_terminal("error", err_view, exc.status)
                    conn.execute("COMMIT")
                else:
                    try:
                        conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                raise
            conn.execute("COMMIT")
            return result, http_status, False
        except SyncError:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def _apply_draft_locked(
        self,
        conn,
        *,
        adm,
        draft_id: str,
        note_id: str,
        base_version: int,
        credential: str,
        fields: dict,
        digest: str,
        store_terminal,
    ) -> tuple[dict, int]:
        tenant, gen = adm.tenant, adm.gen
        # The credential must name a text version actually issued for *this*
        # tenant, workspace generation and note.  Rows survive change-log
        # pruning and restarts, so old credentials remain verifiable.
        base = conn.execute(
            "SELECT version, title, body, credential FROM note_versions "
            "WHERE tenant=? AND gen=? AND note_id=? AND version=?",
            (tenant, gen, note_id, int(base_version)),
        ).fetchone()
        if base is None or base["credential"] != credential:
            raise SyncError(
                409,
                "invalid_credential",
                "the credential does not match an issued text version of this note in this workspace",
                note_id=note_id,
                base_version=int(base_version),
            )

        conn.execute("ATTACH DATABASE ? AS ws", (str(adm.path),))
        cur = conn.execute(
            "SELECT note_id, title, body, version, updated_at FROM ws.notes WHERE note_id=?",
            (note_id,),
        ).fetchone()
        if cur is None:
            raise SyncError(404, "note_not_found", "note does not exist in the current workspace")

        # Three-way merge per field against (base, current, draft).
        merged_title, title_conflict = self._merge_field(
            "title", base["title"], cur["title"], fields.get("title")
        )
        merged_body, body_conflict = self._merge_field(
            "body", base["body"], cur["body"], fields.get("body")
        )
        conflicts = [c for c in (title_conflict, body_conflict) if c is not None]
        if conflicts:
            # Whole draft is rejected: no row is written anywhere.
            result = {
                "status": "conflict",
                "draft_id": draft_id,
                "note_id": note_id,
                "workspace_gen": gen,
                "conflicts": conflicts,
            }
            store_terminal("conflict", result, 409)
            return result, 409

        text_changed = merged_title != cur["title"] or merged_body != cur["body"]
        if not text_changed:
            # Every edited field already matches the current value: the draft is
            # fully merged but produced no new text version.
            result = {
                "status": "no_change",
                "draft_id": draft_id,
                "note": {
                    "note_id": note_id,
                    "title": cur["title"],
                    "body": cur["body"],
                    "version": int(cur["version"]),
                    "updated_at": cur["updated_at"],
                },
                "workspace_gen": gen,
            }
            store_terminal("no_change", result, 200)
            return result, 200

        now = _now()
        new_version = int(cur["version"]) + 1
        conn.execute(
            "UPDATE ws.notes SET title=?, body=?, version=?, updated_at=? WHERE note_id=?",
            (merged_title, merged_body, new_version, now, note_id),
        )
        note = {
            "note_id": note_id,
            "title": merged_title,
            "body": merged_body,
            "version": new_version,
            "updated_at": now,
        }
        issued = self.record_write(
            conn, tenant=tenant, gen=gen, note=note, origin="draft"
        )
        note["credential"] = issued
        result = {
            "status": "applied",
            "draft_id": draft_id,
            "note": note,
            "workspace_gen": gen,
        }
        store_terminal("applied", result, 200)
        return result, 200

    @staticmethod
    def _merge_field(name: str, base_value, current_value, draft_value):
        """Return (merged_value, conflict_descriptor_or_None) for one field.

        Rules, applied per field:
          * draft omits the field           -> keep the current value;
          * current still equals the base   -> the draft value may be applied;
          * current already equals draft    -> treat the field as merged;
          * otherwise                        -> conflict, report current value.
        """
        if draft_value is None:
            return current_value, None
        if current_value == base_value:
            return draft_value, None
        if current_value == draft_value:
            return current_value, None
        return None, {"field": name, "current_value": current_value}

    # ------------------------------------------------------------- plumbing
    def _reject(self, request_id: str, http_status: int, error: str) -> None:
        conn = self.db.connect()
        try:
            conn.execute(
                "UPDATE request_log SET state='rejected', http_status=COALESCE(?, http_status), "
                "error=COALESCE(?, error), finished_at=? WHERE request_id=?",
                (http_status, error, _now(), request_id),
            )
        finally:
            conn.close()

    def _raise_stored_rejection(self, adm, logrow) -> None:
        code = logrow["error"] or "request_rejected"
        if code == "workspace_changed":
            current = self._current_gen(adm.tenant)
            raise SyncError(
                409,
                "workspace_changed",
                "the workspace changed before this sync request completed; retry against the current workspace",
                admitted_gen=adm.gen,
                current_gen=current,
            )
        if code == "resync_required":
            raise SyncError(
                409,
                "resync_required",
                "the sync position is no longer available; run a full sync",
                current_gen=self._current_gen(adm.tenant),
            )
        raise SyncError(
            int(logrow["http_status"] or 409),
            code,
            "sync request was already rejected",
        )

    def _current_gen(self, tenant: str) -> int:
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT current_gen FROM tenants WHERE tenant=?", (tenant,)
            ).fetchone()
            return int(row["current_gen"]) if row else -1
        finally:
            conn.close()
