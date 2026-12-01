"""Core engine: routing state, admission, fenced writes, snapshots, restores.

Design invariants (each maps to a requirement):

1. Routing is durable.  ``tenants.current_gen`` in the control SQLite DB is the
   only source of truth for which workspace a request should use; every HTTP
   request is *admitted* by reading it in a transaction.  No web process keeps
   ``tenant -> gen`` only in memory.

2. A request's generation is fixed at admission and recorded in ``request_log``.

3. Writes are fenced atomically.  A write applies its note mutation in one
   control-DB transaction that ATTACHes its admitted workspace file and also
   re-reads ``tenants.current_gen``.  If the tenant has since switched, the
   whole transaction rolls back and the request is rejected with
   ``workspace_changed``.  It can therefore never land in a newer workspace, and
   it never reports success for an edit that was not durably applied.

4. Restore preparation is isolated.  The snapshot is fully re-verified (tenant,
   manifest hash, every file's length and sha256) and materialized into a fresh
   ``ws-<gen>.db`` that is not referenced by ``tenants.current_gen`` until the
   admin explicitly confirms the switch.  Preparing never blocks the live
   workspace, so edits keep landing on the old generation while it runs.

5. Switch is one control-DB transaction (plus a pre-published file).  The
   candidate file is fsync'd and renamed into place *before* the DB transaction
   flips ``current_gen``.  After a crash the DB therefore points either fully at
   the old complete workspace or fully at the new complete workspace, never at a
   half-built directory.

6. Idempotency.  A switch re-sent after success returns the stored original
   result.  A failed switch leaves the tenant on the old generation, unmodified.

7. Reclamation respects readers.  A retired workspace can only be deleted while
   no admitted read request for it is still streaming.  Prepared-without-switch
   candidates can be discarded, but never while still referenced by an active
   switch or a streaming read.
"""

from __future__ import annotations

import json
import sqlite3
import time
import uuid

from . import snapshots as snapmod
from . import workspace as wsmod
from .attachments import AttachmentError, AttachmentManager
from .config import Settings, validate_tenant
from .schema import Database
from .sharing import SharingError, SharingManager
from .sync import SyncError, SyncManager


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str, **extra):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = extra


class WorkspaceChanged(ApiError):
    def __init__(self, gen: int, current_gen: int):
        super().__init__(
            409,
            "workspace_changed",
            "the tenant workspace changed before this request committed; retry against "
            "the current workspace",
            admitted_gen=gen,
            current_gen=current_gen,
        )


class Admission:
    """Result of admitting a request: fixed (tenant, gen, workspace path, dir)."""

    __slots__ = ("tenant", "gen", "path", "request_id", "kind", "replayed", "actor_id")

    def __init__(self, tenant: str, gen: int, path, request_id: str, kind: str,
                 replayed: bool = False, actor_id: str | None = None):
        self.tenant = tenant
        self.gen = gen
        self.path = path
        self.request_id = request_id
        self.kind = kind
        self.replayed = replayed
        self.actor_id = actor_id

    def as_dict(self) -> dict:
        return {"tenant": self.tenant, "gen": self.gen, "request_id": self.request_id}


def _now() -> float:
    return time.time()


class Engine:
    def __init__(self, settings: Settings):
        self.s = settings
        self.db = Database(settings.state_db)
        self.attachments = AttachmentManager(settings, self.db)
        self.sync = SyncManager(settings, self.db)
        self.sharing = SharingManager(settings, self.db)
        self.sync.sharing = self.sharing
        self.boot_id = "unregistered"

    # ------------------------------------------------------------------ setup
    def initialize(self) -> None:
        self.s.state_db.parent.mkdir(parents=True, exist_ok=True)
        self.s.tenants_root.mkdir(parents=True, exist_ok=True)
        self.s.snapshots_root.mkdir(parents=True, exist_ok=True)
        self.s.attachments_root.mkdir(parents=True, exist_ok=True)
        self.db.initialize()
        # Deployment-configured tenant owners: the same mapping is applied to
        # existing tenants at every startup, and to new tenants on first use.
        self.sharing.seed_all_configured_owners()
        # Deployment-time per-tenant quota seeds (data/tenant_quotas.json).
        self.attachments.seed_quotas(self.s.load_seed_quotas())
        # clean up any half-written build artifacts from a previous crash
        for tenant_dir in self.s.tenants_root.iterdir() if self.s.tenants_root.exists() else []:
            if not tenant_dir.is_dir():
                continue
            for p in tenant_dir.iterdir():
                if p.name.startswith(".building-") or p.name.startswith(".tmp-"):
                    try:
                        p.unlink()
                    except OSError:
                        pass
        for p in self.s.snapshots_root.iterdir() if self.s.snapshots_root.exists() else []:
            if p.name.startswith(".building-"):
                import shutil

                shutil.rmtree(p, ignore_errors=True)
        # Partial upload bodies from a dead process cannot be resumed in place;
        # the client re-sends bytes when the credential is still valid.
        self.attachments.store.clean_stale_temps()

    def attach_boot(self, boot_id: str) -> None:
        self.boot_id = boot_id
        self.attachments.attach_boot(boot_id)

    # ---------------------------------------------------------------- tenants
    def sync_tenant(self, tenant: str, autovivify: bool = True) -> dict:
        """Return tenant routing row; create a fresh initial workspace if enabled.

        Also re-applies the deployment-configured owner on every call, so both
        pre-existing and newly provisioned tenants follow the same ownership
        rule without any request being able to influence it.
        """
        validate_tenant(tenant)
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT tenant, current_gen, current_dir, next_gen, status, owner_id, created_at "
                "FROM tenants WHERE tenant=?",
                (tenant,),
            ).fetchone()
        finally:
            conn.close()
        if row is not None:
            self.sharing.apply_configured_owner(tenant)
            return dict(row)
        if not autovivify:
            raise ApiError(404, "tenant_not_found", "tenant does not exist")
        return self._create_tenant(tenant)

    def _create_tenant(self, tenant: str) -> dict:
        root = self.s.tenant_root(tenant)
        root.mkdir(parents=True, exist_ok=True)
        gen = 1
        name = self.s.workspace_name(gen)
        if not (root / name).exists():
            wsmod.build_workspace(root, gen, [])
        now = _now()
        owner_id = self.s.load_tenant_owners().get(tenant)
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute(
                "SELECT tenant FROM tenants WHERE tenant=?", (tenant,)
            ).fetchone()
            if existing is not None:
                conn.execute("ROLLBACK")
                return self.sync_tenant(tenant, autovivify=False)
            conn.execute(
                "INSERT INTO tenants(tenant, current_gen, current_dir, next_gen, status, "
                "owner_id, created_at) VALUES (?,?,?,?, 'ok', ?,?)",
                (tenant, gen, name, gen + 1, owner_id, now),
            )
            conn.execute(
                "INSERT INTO workspaces(tenant, gen, dir_name, status, source, note_count, created_at) "
                "VALUES (?,?,?,'current','initial',0,?)",
                (tenant, gen, name, now),
            )
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        return {
            "tenant": tenant,
            "current_gen": gen,
            "current_dir": name,
            "next_gen": gen + 1,
            "status": "ok",
            "owner_id": owner_id,
            "created_at": now,
        }

    def current_gen(self, tenant: str) -> tuple[int, str]:
        row = self.sync_tenant(tenant, autovivify=False) if self._tenant_exists(tenant) else None
        if row is None:
            raise ApiError(404, "tenant_not_found", "tenant does not exist")
        return int(row["current_gen"]), row["current_dir"]

    def _tenant_exists(self, tenant: str) -> bool:
        conn = self.db.connect()
        try:
            return (
                conn.execute("SELECT 1 FROM tenants WHERE tenant=?", (tenant,)).fetchone()
                is not None
            )
        finally:
            conn.close()

    def list_tenants(self) -> list[dict]:
        conn = self.db.connect()
        try:
            rows = conn.execute(
                "SELECT tenant, current_gen, current_dir, next_gen, status, owner_id, created_at "
                "FROM tenants ORDER BY tenant"
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def require_tenant_owner(self, tenant: str, actor_id: str) -> None:
        """Owner-only guard for management endpoints (uploads, quota, snapshots,
        restores, workspace reclamation, tenant status)."""
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self.sharing.require_owner(conn, tenant, actor_id)
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    # -------------------------------------------------------------- admission
    def admit(self, tenant: str, operation: str, request_id: str, kind: str,
              actor_id: str) -> Admission:
        """Fix the tenant's current generation for one request, durably.

        Returns an existing admission for a replayed request id rather than
        re-routing it (a retried write must stay on its original generation and
        therefore be rejected after a switch, not silently re-admitted).

        Identity/tenancy gate: the tenant must have a deployment-configured
        owner, and the caller (the gateway-verified ``actor_id``) must be the
        owner or hold at least one grant.  The check runs inside the admission
        write transaction, so unauthenticated/unauthorized callers never reach
        any resource.
        """
        validate_tenant(tenant)
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            prior = conn.execute(
                "SELECT tenant, gen, kind, operation, actor_id FROM request_log WHERE request_id=?",
                (request_id,),
            ).fetchone()
            if prior is not None:
                conn.execute("COMMIT")
                if prior["tenant"] != tenant:
                    raise ApiError(409, "request_id_conflict", "request id used by another tenant")
                if prior["actor_id"] != actor_id:
                    raise ApiError(
                        409,
                        "request_id_conflict",
                        "request id was first used by a different caller",
                    )
                path = self.s.workspace_path(tenant, int(prior["gen"]))
                return Admission(
                    tenant, int(prior["gen"]), path, request_id, prior["kind"],
                    replayed=True, actor_id=actor_id,
                )
            trow = conn.execute(
                "SELECT current_gen, current_dir, owner_id FROM tenants WHERE tenant=?", (tenant,)
            ).fetchone()
            if trow is None:
                conn.execute("ROLLBACK")
                raise ApiError(404, "tenant_not_found", "tenant does not exist")
            if not trow["owner_id"]:
                conn.execute("ROLLBACK")
                raise ApiError(
                    403,
                    "tenant_owner_not_configured",
                    "the tenant has no configured owner; its resources are not accessible",
                )
            if actor_id != trow["owner_id"]:
                member = conn.execute(
                    "SELECT 1 FROM note_grants WHERE tenant=? AND user_id=? LIMIT 1",
                    (tenant, actor_id),
                ).fetchone()
                if member is None:
                    # A member whose grants were all revoked may still replay a
                    # draft they already submitted: the draft endpoint's
                    # idempotency record is authoritative for that case, and it
                    # never performs another write.  Everything else is refused.
                    if operation == "submit_draft":
                        prior_draft = conn.execute(
                            "SELECT 1 FROM draft_submissions "
                            "WHERE tenant=? AND submitter_id=? LIMIT 1",
                            (tenant, actor_id),
                        ).fetchone()
                        if prior_draft is not None:
                            gen = int(trow["current_gen"])
                            path = self.s.workspace_path(tenant, gen)
                            if not path.exists():
                                conn.execute("ROLLBACK")
                                raise ApiError(
                                    503, "workspace_unavailable", "workspace file is missing"
                                )
                            conn.execute(
                                "INSERT INTO request_log(request_id, tenant, gen, kind, operation, "
                                "state, owner_boot, actor_id, accepted_at) "
                                "VALUES (?,?,?,?,?,'accepted',?,?,?)",
                                (request_id, tenant, gen, kind, operation,
                                 self.boot_id, actor_id, _now()),
                            )
                            conn.execute("COMMIT")
                            return Admission(
                                tenant, gen, path, request_id, kind,
                                replayed=False, actor_id=actor_id,
                            )
                    conn.execute("ROLLBACK")
                    raise ApiError(
                        403, "access_denied", "the caller has no access to this tenant"
                    )
            gen = int(trow["current_gen"])
            path = self.s.workspace_path(tenant, gen)
            if not path.exists():
                conn.execute("ROLLBACK")
                raise ApiError(503, "workspace_unavailable", "workspace file is missing")
            conn.execute(
                "INSERT INTO request_log(request_id, tenant, gen, kind, operation, state, "
                "owner_boot, actor_id, accepted_at) VALUES (?,?,?,?,?,'accepted',?,?,?)",
                (request_id, tenant, gen, kind, operation, self.boot_id, actor_id, _now()),
            )
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        return Admission(tenant, gen, path, request_id, kind, replayed=False, actor_id=actor_id)

    def _log_state(
        self,
        request_id: str,
        state: str,
        *,
        http_status: int | None = None,
        result: dict | None = None,
        error: str | None = None,
        finish: bool = False,
    ) -> None:
        conn = self.db.connect()
        try:
            conn.execute(
                "UPDATE request_log SET state=?, http_status=COALESCE(?, http_status), "
                "result_json=COALESCE(?, result_json), error=COALESCE(?, error), "
                "finished_at=CASE WHEN ? THEN ? ELSE finished_at END "
                "WHERE request_id=?",
                (
                    state,
                    http_status,
                    None if result is None else json.dumps(result, sort_keys=True),
                    error,
                    1 if finish else 0,
                    _now(),
                    request_id,
                ),
            )
        finally:
            conn.close()

    def _current_gen(self, tenant: str) -> int:
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT current_gen FROM tenants WHERE tenant=?", (tenant,)
            ).fetchone()
            return int(row["current_gen"]) if row else -1
        finally:
            conn.close()

    @staticmethod
    def _attachments_in_txn(conn, tenant: str, gen: int, note_id: str) -> list[dict]:
        rows = conn.execute(
            "SELECT attachment_id, sha256, size_bytes, filename, media_type, added_at "
            "FROM note_attachments WHERE tenant=? AND gen=? AND note_id=? ORDER BY attachment_id",
            (tenant, gen, note_id),
        ).fetchall()
        return [dict(r) for r in rows]

    def _replay_read_outcome(self, adm: Admission, logrow):
        """Return (result, replayed) for a finished read, or raise its stored
        rejection.  Returns None to mean "not yet decided, proceed"."""
        if logrow is None:
            raise ApiError(409, "request_not_pending", "read request is no longer pending")
        if logrow["state"] == "finished" and logrow["result_json"]:
            return json.loads(logrow["result_json"]), True
        if logrow["state"] == "rejected":
            if logrow["error"] == "workspace_changed":
                raise WorkspaceChanged(adm.gen, self._current_gen(adm.tenant))
            raise ApiError(
                int(logrow["http_status"] or 409),
                logrow["error"] or "request_rejected",
                "read request was already rejected",
            )
        if logrow["state"] != "accepted":
            raise ApiError(409, "request_not_pending", "read request is no longer pending")
        return None

    # ----------------------------------------------------------- read requests
    def read_note(self, adm: Admission, note_id: str) -> tuple[dict, bool]:
        """Non-streaming read, fenced at the moment output would begin.

        The response is a single atomic body, so we check the generation and
        serve the note inside one transaction: if the tenant has switched since
        admission the read is rejected with ``workspace_changed`` rather than
        returning content the client would take as current.
        """
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            logrow = conn.execute(
                "SELECT state, result_json, error, http_status FROM request_log WHERE request_id=?",
                (adm.request_id,),
            ).fetchone()
            replay = self._replay_read_outcome(adm, logrow)
            if replay is not None:
                conn.execute("ROLLBACK")
                return replay
            trow = conn.execute(
                "SELECT current_gen FROM tenants WHERE tenant=?", (adm.tenant,)
            ).fetchone()
            current = int(trow["current_gen"]) if trow else -1
            if current != adm.gen:
                conn.execute("ROLLBACK")
                self._log_state(
                    adm.request_id, "rejected", http_status=409,
                    error="workspace_changed", finish=True,
                )
                raise WorkspaceChanged(adm.gen, current)
            try:
                note = wsmod.get_note(adm.path, note_id)
            except sqlite3.Error as exc:
                conn.execute("ROLLBACK")
                raise ApiError(503, "workspace_unavailable", "could not read workspace") from exc
            if note is None:
                conn.execute("ROLLBACK")
                self._log_state(
                    adm.request_id, "finished", http_status=404,
                    error="note_not_found", finish=True,
                )
                raise ApiError(404, "note_not_found", "note does not exist")
            # Visibility gate inside the same transaction, before any content is
            # serialized: a non-reader gets no note body and no attachment data.
            self.sharing.require_note_read(conn, adm.tenant, adm.actor_id, note_id)
            note["attachments"] = self._attachments_in_txn(conn, adm.tenant, adm.gen, note_id)
            result = {"note": note, "workspace_gen": adm.gen}
            conn.execute(
                "UPDATE request_log SET state='finished', http_status=200, result_json=?, "
                "finished_at=? WHERE request_id=?",
                (json.dumps(result, sort_keys=True), _now(), adm.request_id),
            )
            conn.execute("COMMIT")
            return result, False
        except (ApiError, WorkspaceChanged):
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def open_stream(self, adm: Admission, note_id: str) -> dict:
        """Atomically begin streaming: fence the generation, load the note, and
        mark the request ``streaming`` -- all under the control-DB write lock.

        This must happen before the first response byte.  Doing the generation
        check together with the note read and the streaming mark means that a
        concurrent switch cannot change routing *and* a concurrent reclaim of
        this (possibly retired) workspace cannot delete the file between the
        check and the read.  Returns the note; raises ``WorkspaceChanged`` if the
        tenant switched first (defensively, a non-current generation is also
        refused).  Once this returns the row is ``streaming``, which pins the
        workspace until the response finishes.
        """
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            logrow = conn.execute(
                "SELECT state, result_json, error, http_status FROM request_log WHERE request_id=?",
                (adm.request_id,),
            ).fetchone()
            if logrow is not None and logrow["state"] == "rejected":
                # A retried streaming read whose first attempt was rejected
                # returns the same rejection instead of being re-routed.
                conn.execute("ROLLBACK")
                if logrow["error"] == "workspace_changed":
                    raise WorkspaceChanged(adm.gen, self._current_gen(adm.tenant))
                if logrow["error"] == "note_not_found":
                    raise ApiError(404, "note_not_found", "note does not exist")
                raise ApiError(
                    int(logrow["http_status"] or 409),
                    logrow["error"] or "request_rejected",
                    "read request was already rejected",
                )
            if logrow is None or logrow["state"] != "accepted":
                conn.execute("ROLLBACK")
                raise ApiError(409, "request_not_pending", "read request is no longer pending")
            trow = conn.execute(
                "SELECT current_gen FROM tenants WHERE tenant=?", (adm.tenant,)
            ).fetchone()
            current = int(trow["current_gen"]) if trow else -1
            if current != adm.gen:
                conn.execute("ROLLBACK")
                self._log_state(
                    adm.request_id, "rejected", http_status=409,
                    error="workspace_changed", finish=True,
                )
                raise WorkspaceChanged(adm.gen, current)
            conn.execute("ATTACH DATABASE ? AS ws", (str(adm.path),))
            try:
                row = conn.execute(
                    "SELECT note_id, title, body, version, updated_at FROM ws.notes "
                    "WHERE note_id=?",
                    (note_id,),
                ).fetchone()
            except sqlite3.Error as exc:
                conn.execute("ROLLBACK")
                raise ApiError(503, "workspace_unavailable", "could not read workspace") from exc
            if row is None:
                conn.execute("ROLLBACK")
                self._log_state(
                    adm.request_id, "rejected", http_status=404,
                    error="note_not_found", finish=True,
                )
                raise ApiError(404, "note_not_found", "note does not exist")
            # Must be visible before the streaming mark and the first byte.
            self.sharing.require_note_read(conn, adm.tenant, adm.actor_id, note_id)
            note = dict(row)
            note["attachments"] = self._attachments_in_txn(conn, adm.tenant, adm.gen, note_id)
            conn.execute(
                "UPDATE request_log SET state='streaming' WHERE request_id=?", (adm.request_id,)
            )
            conn.execute("COMMIT")
            return note
        except (ApiError, WorkspaceChanged):
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def list_notes_read(self, adm: Admission) -> tuple[dict, bool]:
        """List notes as a single atomic read fenced at the admitted generation."""
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            logrow = conn.execute(
                "SELECT state, result_json, error, http_status FROM request_log WHERE request_id=?",
                (adm.request_id,),
            ).fetchone()
            replay = self._replay_read_outcome(adm, logrow)
            if replay is not None:
                conn.execute("ROLLBACK")
                return replay
            trow = conn.execute(
                "SELECT current_gen FROM tenants WHERE tenant=?", (adm.tenant,)
            ).fetchone()
            current = int(trow["current_gen"]) if trow else -1
            if current != adm.gen:
                conn.execute("ROLLBACK")
                self._log_state(
                    adm.request_id, "rejected", http_status=409,
                    error="workspace_changed", finish=True,
                )
                raise WorkspaceChanged(adm.gen, current)
            conn.execute("ATTACH DATABASE ? AS ws", (str(adm.path),))
            try:
                rows = conn.execute(
                    "SELECT note_id, title, body, version, updated_at FROM ws.notes ORDER BY note_id"
                ).fetchall()
                notes = [dict(r) for r in rows]
                att_rows = conn.execute(
                    "SELECT note_id, attachment_id, sha256, size_bytes, filename, media_type, added_at "
                    "FROM note_attachments WHERE tenant=? AND gen=? ORDER BY note_id, attachment_id",
                    (adm.tenant, adm.gen),
                ).fetchall()
            finally:
                pass  # connection close detaches
            # Same visibility rule as single-note reads: members only see the
            # notes they hold a grant on; the owner sees everything.
            visible = self.sharing.visible_note_ids(conn, adm.tenant, adm.actor_id)
            if visible is not None:
                notes = [n for n in notes if n["note_id"] in visible]
            by_note: dict[str, list[dict]] = {}
            for a in att_rows:
                d = dict(a)
                nid = d.pop("note_id")
                if visible is not None and nid not in visible:
                    continue
                by_note.setdefault(nid, []).append(d)
            for note in notes:
                note["attachments"] = by_note.get(note["note_id"], [])
            result = {"notes": notes, "workspace_gen": adm.gen}
            conn.execute(
                "UPDATE request_log SET state='finished', http_status=200, result_json=?, "
                "finished_at=? WHERE request_id=?",
                (json.dumps(result, sort_keys=True), _now(), adm.request_id),
            )
            conn.execute("COMMIT")
            return result, False
        except (ApiError, WorkspaceChanged):
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def finish_read(self, request_id: str, *, ok: bool, status: int = 200) -> None:
        conn = self.db.connect()
        try:
            conn.execute(
                "UPDATE request_log SET state='finished', http_status=?, finished_at=? "
                "WHERE request_id=?",
                (status if ok else 499, _now(), request_id),
            )
        finally:
            conn.close()

    # ---------------------------------------------------------- write requests
    def _fenced_apply(self, adm: Admission, apply_fn) -> tuple[dict, int, bool]:
        """Run a note mutation atomically with its generation fence.

        The control DB transaction holds the write lock on request_log and
        tenants; it ATTACHes the admitted workspace file and re-checks the
        tenant's current generation.  A concurrent switch also needs the write
        lock, so exactly one of {write commit, switch} wins the race.  Returns
        (result, status, replayed).
        """
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            logrow = conn.execute(
                "SELECT state, result_json, error, http_status FROM request_log WHERE request_id=?",
                (adm.request_id,),
            ).fetchone()
            if logrow is None:
                conn.execute("ROLLBACK")
                raise ApiError(409, "request_not_pending", "request is no longer pending")
            if logrow["state"] in ("committed", "finished"):
                conn.execute("ROLLBACK")
                stored = json.loads(logrow["result_json"]) if logrow["result_json"] else {}
                return stored, int(logrow["http_status"] or 201), True
            if logrow["state"] == "rejected":
                conn.execute("ROLLBACK")
                raise ApiError(
                    int(logrow["http_status"] or 409),
                    "request_rejected",
                    "request was already rejected",
                    reason=logrow["error"],
                )
            if logrow["state"] != "accepted":
                conn.execute("ROLLBACK")
                raise ApiError(409, "request_not_pending", "request is no longer pending")
            trow = conn.execute(
                "SELECT current_gen FROM tenants WHERE tenant=?", (adm.tenant,)
            ).fetchone()
            current = int(trow["current_gen"]) if trow else -1
            if current != adm.gen:
                conn.execute("ROLLBACK")
                self._log_state(
                    adm.request_id, "rejected", http_status=409,
                    error="workspace_changed", finish=True,
                )
                raise WorkspaceChanged(adm.gen, current)
            conn.execute("ATTACH DATABASE ? AS ws", (str(adm.path),))
            try:
                result = apply_fn(conn)
                result = dict(result)
                result["workspace_gen"] = adm.gen
                status = 201 if "created" in result else 200
                conn.execute(
                    "UPDATE request_log SET state='committed', http_status=?, result_json=?, "
                    "finished_at=? WHERE request_id=?",
                    (status, json.dumps(result, sort_keys=True), _now(), adm.request_id),
                )
                conn.execute("COMMIT")
            except BaseException:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            return result, status, False
        except (WorkspaceChanged, ApiError):
            raise
        except AttachmentError as exc:
            self._log_state(
                adm.request_id, "rejected", http_status=exc.status,
                error=exc.code, finish=True,
            )
            raise
        except SharingError as exc:
            self._log_state(
                adm.request_id, "rejected", http_status=exc.status,
                error=exc.code, finish=True,
            )
            raise ApiError(exc.status, exc.code, exc.message, **exc.extra) from exc
        except _Abort as abort:
            self._log_state(
                adm.request_id, "rejected", http_status=abort.status,
                error=abort.code, finish=True,
            )
            raise ApiError(abort.status, abort.code, abort.message, **abort.extra) from None
        except sqlite3.IntegrityError as exc:
            self._log_state(adm.request_id, "rejected", http_status=409, error=str(exc), finish=True)
            raise ApiError(409, "note_conflict", "note already exists or violates a constraint") from exc
        except Exception:
            self._log_state(adm.request_id, "rejected", http_status=500, error="internal", finish=True)
            raise
        finally:
            conn.close()

    def create_note(self, adm: Admission, note_id: str, title: str, body: str, attachments=None):
        now = _now()

        def apply(conn):
            # Note creation (and any attachment write it carries) is owner-only.
            self.sharing.require_owner(conn, adm.tenant, adm.actor_id)
            conn.execute(
                "INSERT INTO ws.notes(note_id, title, body, version, updated_at) VALUES (?,?,?,1,?)",
                (note_id, title, body, now),
            )
            if attachments is not None:
                self.attachments.replace_note_attachments(
                    conn, adm.tenant, adm.gen, note_id, attachments
                )
            atts = self._attachments_in_txn(conn, adm.tenant, adm.gen, note_id)
            note = {
                "note_id": note_id,
                "title": title,
                "body": body,
                "version": 1,
                "updated_at": now,
            }
            # The version credential and the change-log row commit in the same
            # fenced transaction as the note itself.
            note["credential"] = self.sync.record_write(
                conn, tenant=adm.tenant, gen=adm.gen, note=note, origin="api"
            )
            note["attachments"] = atts
            return {"created": True, "note": note}

        result, status, replayed = self._fenced_apply(adm, apply)
        result.pop("created", None)
        return result, status, replayed

    def update_note(
        self,
        adm: Admission,
        note_id: str,
        expected_version: int,
        title,
        body,
        attachments=None,
    ):
        now = _now()

        def apply(conn):
            row = conn.execute(
                "SELECT note_id, title, body, version, updated_at FROM ws.notes WHERE note_id=?",
                (note_id,),
            ).fetchone()
            if row is None:
                raise _Abort(404, "note_not_found", "note does not exist")
            # Text edits require the editor role (the owner is implicitly an
            # editor).  Checked inside the fenced transaction, so a write whose
            # grant is revoked before it commits is rejected rather than applied.
            try:
                self.sharing.require_note_edit(conn, adm.tenant, adm.actor_id, note_id)
            except SharingError as exc:
                raise _Abort(exc.status, exc.code, exc.message, **exc.extra) from exc
            if int(row["version"]) != int(expected_version):
                raise _Abort(
                    409,
                    "version_conflict",
                    "note version changed",
                    current_version=int(row["version"]),
                )
            new_title = row["title"] if title is None else title
            new_body = row["body"] if body is None else body
            conn.execute(
                "UPDATE ws.notes SET title=?, body=?, version=version+1, updated_at=? WHERE note_id=?",
                (new_title, new_body, now, note_id),
            )
            # attachments=None -> field omitted -> keep the existing list.
            self.attachments.replace_note_attachments(
                conn, adm.tenant, adm.gen, note_id, attachments
            )
            atts = self._attachments_in_txn(conn, adm.tenant, adm.gen, note_id)
            note = {
                "note_id": note_id,
                "title": new_title,
                "body": new_body,
                "version": int(row["version"]) + 1,
                "updated_at": now,
            }
            note["credential"] = self.sync.record_write(
                conn, tenant=adm.tenant, gen=adm.gen, note=note, origin="api"
            )
            note["attachments"] = atts
            return {"note": note}

        return self._fenced_apply(adm, apply)

    # --------------------------------------------------------------- snapshots
    def create_snapshot(self, tenant: str, fault_hook=None, snapshot_id=None) -> dict:
        # Read a consistent view of the current workspace generation.  Holding
        # the control-DB write lock blocks write commits and switches for the
        # duration of the read, so the snapshot is a single coherent generation
        # (and its workspace file cannot be reclaimed underneath us).  The
        # attachment associations are copied into snapshot_attachments in the
        # same transaction, pinning every blob before the lock is released.
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            trow = conn.execute(
                "SELECT current_gen FROM tenants WHERE tenant=?", (tenant,)
            ).fetchone()
            if trow is None:
                conn.execute("ROLLBACK")
                raise ApiError(404, "tenant_not_found", "tenant does not exist")
            gen = int(trow["current_gen"])
            path = self.s.workspace_path(tenant, gen)
            if snapshot_id is None:
                snapshot_id = "snap-" + uuid.uuid4().hex
            dup = conn.execute(
                "SELECT 1 FROM snapshots WHERE snapshot_id=?", (snapshot_id,)
            ).fetchone()
            if dup is not None:
                conn.execute("ROLLBACK")
                raise ApiError(409, "snapshot_exists", "snapshot id already exists")
            conn.execute("ATTACH DATABASE ? AS ws", (str(path),))
            try:
                rows = conn.execute(
                    "SELECT note_id, title, body, version, updated_at FROM ws.notes ORDER BY note_id"
                ).fetchall()
                notes = [dict(r) for r in rows]
            except sqlite3.Error as exc:
                conn.execute("ROLLBACK")
                raise ApiError(503, "workspace_unavailable", "could not read workspace") from exc
            attachments = self.attachments.reserve_snapshot_attachments(
                conn, tenant, gen, snapshot_id
            )
            conn.execute("COMMIT")
        except ApiError:
            raise
        except sqlite3.Error as exc:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise ApiError(503, "workspace_unavailable", "could not read workspace") from exc
        finally:
            conn.close()

        try:
            info = snapmod.create_snapshot(
                self.s.snapshots_root,
                tenant,
                gen,
                notes,
                snapshot_id=snapshot_id,
                fault_hook=fault_hook,
                attachments=attachments,
            )
        except BaseException:
            # Crash/failure between the DB reservation and the directory publish:
            # the dangling retention rows are cleaned at startup (and harmless
            # until then since they only add retention, never remove it).
            self.attachments.release_snapshot_attachments(snapshot_id)
            raise
        conn = self.db.connect()
        try:
            conn.execute(
                "INSERT INTO snapshots(snapshot_id, tenant, source_gen, dir_name, note_count, "
                "content_sha256, created_at, status) VALUES (?,?,?,?,?,?,?,'ready')",
                (
                    info["snapshot_id"],
                    tenant,
                    info["source_gen"],
                    info["dir_name"],
                    info["note_count"],
                    info["content_sha256"],
                    info["created_at"],
                ),
            )
        except Exception:
            self.attachments.release_snapshot_attachments(snapshot_id)
            snapmod.delete_snapshot(self.s.snapshots_root, snapshot_id)
            raise
        finally:
            conn.close()
        return info

    def list_snapshots(self, tenant: str) -> list[dict]:
        conn = self.db.connect()
        try:
            rows = conn.execute(
                "SELECT * FROM snapshots WHERE tenant=? ORDER BY created_at", (tenant,)
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    # ---------------------------------------------------------------- restores
    def prepare_restore(
        self,
        tenant: str,
        snapshot_id: str,
        restore_id: str,
        fault_hook=None,
    ) -> dict:
        """Verify a snapshot and materialize a candidate workspace (no switch).

        Sequence:
          1. Validate snapshot existence/registration cheaply.
          2. Atomically reserve a candidate generation and mark the snapshot row
             as claimed by an active (preparing) restore.  Reclaim of the
             snapshot checks that same flag under the same DB lock, so the file
             cannot be deleted while we verify it.
          3. Full manifest/length/hash/tenant verification.
          4. Materialize the candidate file.
          5. Flip the restore to ``prepared``.
        """
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT * FROM restores WHERE restore_id=?", (restore_id,)
            ).fetchone()
        finally:
            conn.close()
        if row is not None:
            if row["tenant"] != tenant:
                raise ApiError(409, "restore_id_conflict", "restore id used by another tenant")
            return self._restore_view(row)

        snap_row = self._snapshot_row(snapshot_id)
        if snap_row is None or snap_row["tenant"] != tenant:
            detail = (
                "snapshot belongs to a different tenant"
                if snap_row is not None
                else "snapshot is not registered for this tenant"
            )
            self._record_failed_restore(tenant, snapshot_id, restore_id, detail)
            raise ApiError(422, "snapshot_invalid", detail, detail=detail)
        snap_dir = snapmod.snapshot_dir(self.s.snapshots_root, snapshot_id)
        if snap_row["status"] == "reclaimed" or not snap_dir.exists():
            self._record_failed_restore(tenant, snapshot_id, restore_id, "snapshot_missing")
            raise ApiError(422, "snapshot_invalid", "snapshot files are missing")

        # Reserve candidate generation + record the restore atomically, and
        # re-check that the snapshot is still registered/ready under the lock.
        now = _now()
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            dup = conn.execute(
                "SELECT * FROM restores WHERE restore_id=?", (restore_id,)
            ).fetchone()
            if dup is not None:
                conn.execute("ROLLBACK")
                return self._restore_view(dup)
            srow = conn.execute(
                "SELECT status FROM snapshots WHERE snapshot_id=?", (snapshot_id,)
            ).fetchone()
            if srow is None or srow["status"] != "ready":
                conn.execute("ROLLBACK")
                self._record_failed_restore(tenant, snapshot_id, restore_id, "snapshot_not_ready")
                raise ApiError(422, "snapshot_invalid", "snapshot is not available")
            trow = conn.execute(
                "SELECT current_gen, next_gen FROM tenants WHERE tenant=?", (tenant,)
            ).fetchone()
            if trow is None:
                conn.execute("ROLLBACK")
                raise ApiError(404, "tenant_not_found", "tenant does not exist")
            base_gen = int(trow["current_gen"])
            cand_gen = int(trow["next_gen"])
            cand_name = self.s.workspace_name(cand_gen)
            conn.execute("UPDATE tenants SET next_gen=? WHERE tenant=?", (cand_gen + 1, tenant))
            conn.execute(
                "INSERT INTO restores(restore_id, tenant, snapshot_id, status, base_gen, "
                "candidate_gen, candidate_dir, owner_boot, created_at) "
                "VALUES (?,?,?,'preparing',?,?,?,?,?)",
                (restore_id, tenant, snapshot_id, base_gen, cand_gen, cand_name, self.boot_id, now),
            )
            conn.execute(
                "INSERT INTO workspaces(tenant, gen, dir_name, status, source, note_count, created_at) "
                "VALUES (?,?,?,'candidate',?,?,?)",
                (tenant, cand_gen, cand_name, f"snapshot:{snapshot_id}", snap_row["note_count"], now),
            )
            conn.execute("COMMIT")
        except ApiError:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

        # Full integrity verification (manifest hash, per-file length+sha256,
        # tenant match).  A failure marks the restore failed and frees the
        # candidate generation.
        try:
            data = snapmod.load_snapshot(self.s.snapshots_root, snapshot_id, tenant)
        except snapmod.SnapshotInvalid as exc:
            self.db_mark_restore_failed(restore_id, f"snapshot_invalid: {exc}")
            self._discard_candidate_row(tenant, cand_gen)
            raise ApiError(
                422,
                "snapshot_invalid",
                "snapshot failed manifest/length/hash verification",
                detail=str(exc),
            ) from exc

        if fault_hook:
            fault_hook("prepare_after_verify", {"snapshot_id": snapshot_id, "restore_id": restore_id})

        # Materialize the candidate file (can be slow; does not block the tenant).
        try:
            wsmod.build_workspace(
                self.s.tenant_root(tenant), cand_gen, data["notes"], fault_hook=fault_hook
            )
            # Rebuild the snapshot's attachment associations on the candidate
            # generation.  Prefer the control-DB retention rows (source of
            # truth); fall back to the verified manifest for older data dirs.
            retained = self.attachments.snapshot_attachments(snapshot_id)
            if not retained and data.get("attachments"):
                retained = data["attachments"]
                conn = self.db.connect()
                try:
                    for r in retained:
                        conn.execute(
                            "INSERT OR IGNORE INTO snapshot_attachments(snapshot_id, tenant, note_id, "
                            "sha256, size_bytes, attachment_id, filename, media_type) "
                            "VALUES (?,?,?,?,?,?,?,?)",
                            (
                                snapshot_id, tenant, r["note_id"], r["sha256"], int(r["size_bytes"]),
                                r["attachment_id"], r.get("filename"), r.get("media_type"),
                            ),
                        )
                finally:
                    conn.close()
            restored_atts = self.attachments.restore_generation_attachments(
                tenant, snapshot_id, cand_gen
            ) if retained else []
            if fault_hook:
                fault_hook("prepare_before_publish", {"restore_id": restore_id, "candidate_gen": cand_gen})
            self._finish_prepare(restore_id, len(data["notes"]))
        except AttachmentError:
            self.db_mark_restore_failed(restore_id, "snapshot attachment unavailable")
            self._discard_candidate_row(tenant, cand_gen)
            raise
        except Exception as exc:
            self.db_mark_restore_failed(restore_id, f"prepare_failed: {exc}")
            self._discard_candidate_row(tenant, cand_gen)
            raise ApiError(500, "prepare_failed", "failed to materialize candidate") from exc

        conn = self.db.connect()
        try:
            row = conn.execute("SELECT * FROM restores WHERE restore_id=?", (restore_id,)).fetchone()
        finally:
            conn.close()
        return self._restore_view(row)

    def _finish_prepare(self, restore_id: str, note_count: int) -> None:
        conn = self.db.connect()
        try:
            conn.execute(
                "UPDATE restores SET status='prepared', prepared_at=?, note_count=? "
                "WHERE restore_id=? AND status='preparing'",
                (_now(), note_count, restore_id),
            )
        finally:
            conn.close()

    def db_mark_restore_failed(self, restore_id: str, error: str) -> None:
        conn = self.db.connect()
        try:
            conn.execute(
                "UPDATE restores SET status='failed', error=? WHERE restore_id=? "
                "AND status IN ('preparing','prepared')",
                (error[:1000], restore_id),
            )
        finally:
            conn.close()

    def switch_restore(self, tenant: str, restore_id: str, fault_hook=None) -> dict:
        """Atomically make a prepared candidate the tenant's current workspace."""
        conn = self.db.connect()
        try:
            row = conn.execute("SELECT * FROM restores WHERE restore_id=?", (restore_id,)).fetchone()
        finally:
            conn.close()
        if row is None or row["tenant"] != tenant:
            raise ApiError(404, "restore_not_found", "restore does not exist")
        # Idempotent replay: already switched -> return the original result.
        if row["status"] == "switched":
            return self._restore_view(row, replay=True)
        if row["status"] != "prepared":
            raise ApiError(
                409,
                "restore_not_prepared",
                f"restore is {row['status']}, not prepared",
            )
        cand_gen = int(row["candidate_gen"])
        cand_name = row["candidate_dir"]
        cand_path = self.s.tenant_root(tenant) / cand_name
        if not cand_path.exists():
            self.db_mark_restore_failed(restore_id, "candidate file missing at switch")
            raise ApiError(409, "candidate_missing", "prepared candidate file is missing")

        if fault_hook:
            fault_hook("switch_before_commit", {"restore_id": restore_id, "candidate_gen": cand_gen})

        now = _now()
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "SELECT * FROM restores WHERE restore_id=?", (restore_id,)
            ).fetchone()
            if cur["status"] == "switched":
                conn.execute("ROLLBACK")
                return self._restore_view(cur, replay=True)
            if cur["status"] != "prepared":
                conn.execute("ROLLBACK")
                raise ApiError(409, "restore_not_prepared", f"restore is {cur['status']}")
            trow = conn.execute(
                "SELECT current_gen, current_dir FROM tenants WHERE tenant=?", (tenant,)
            ).fetchone()
            if trow is None:
                conn.execute("ROLLBACK")
                raise ApiError(404, "tenant_not_found", "tenant does not exist")
            prev_gen = int(trow["current_gen"])
            if prev_gen == cand_gen:
                conn.execute("ROLLBACK")
                raise ApiError(409, "restore_already_current", "candidate is already the current workspace")
            result = {
                "restore_id": restore_id,
                "tenant": tenant,
                "snapshot_id": cur["snapshot_id"],
                "status": "switched",
                "previous_gen": prev_gen,
                "current_gen": cand_gen,
                "note_count": int(cur["note_count"] or 0),
                "switched_at": now,
            }
            # Retire the previously-current workspace; flip routing atomically.
            # Only act if the candidate is still a candidate and is complete on
            # disk: the file was fsync'd and renamed before this transaction, so
            # the DB can never end up pointing at a half-built workspace.
            promoted = conn.execute(
                "UPDATE workspaces SET status='current' WHERE tenant=? AND gen=? AND status='candidate'",
                (tenant, cand_gen),
            )
            if promoted.rowcount != 1:
                conn.execute("ROLLBACK")
                raise ApiError(409, "candidate_not_switchable", "candidate is no longer a candidate")
            conn.execute(
                "UPDATE workspaces SET status='retired', retired_at=? "
                "WHERE tenant=? AND gen=? AND status='current'",
                (now, tenant, prev_gen),
            )
            conn.execute(
                "UPDATE tenants SET current_gen=?, current_dir=? WHERE tenant=?",
                (cand_gen, cand_name, tenant),
            )
            conn.execute(
                "UPDATE restores SET status='switched', switched_at=?, result_json=? "
                "WHERE restore_id=? AND status='prepared'",
                (now, json.dumps(result, sort_keys=True), restore_id),
            )
            conn.execute("COMMIT")
        except ApiError:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

        if fault_hook:
            fault_hook("switch_after_commit", {"restore_id": restore_id, "current_gen": cand_gen})
        return result

    def _restore_view(self, row, replay: bool = False) -> dict:
        if row is None:
            raise ApiError(404, "restore_not_found", "restore does not exist")
        view = {
            "restore_id": row["restore_id"],
            "tenant": row["tenant"],
            "snapshot_id": row["snapshot_id"],
            "status": row["status"],
            "base_gen": row["base_gen"],
            "candidate_gen": row["candidate_gen"],
            "note_count": row["note_count"],
            "created_at": row["created_at"],
            "prepared_at": row["prepared_at"],
            "switched_at": row["switched_at"],
            "discarded_at": row["discarded_at"],
            "error": row["error"],
        }
        if replay and row["result_json"]:
            stored = json.loads(row["result_json"])
            stored["replayed"] = True
            return stored
        if row["status"] == "switched" and row["result_json"]:
            return json.loads(row["result_json"])
        return view

    def get_restore(self, tenant: str, restore_id: str) -> dict:
        conn = self.db.connect()
        try:
            row = conn.execute("SELECT * FROM restores WHERE restore_id=?", (restore_id,)).fetchone()
        finally:
            conn.close()
        if row is None or row["tenant"] != tenant:
            raise ApiError(404, "restore_not_found", "restore does not exist")
        return self._restore_view(row)

    def discard_restore(self, tenant: str, restore_id: str) -> dict:
        """Discard a prepared-but-not-switched candidate.

        The candidate file is deleted while holding the DB write lock, and only
        if its workspace row is still a candidate.  A candidate already promoted
        to ``current`` by a racing switch is never touched, and a candidate with
        streaming readers is refused.
        """
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM restores WHERE restore_id=?", (restore_id,)).fetchone()
            if row is None or row["tenant"] != tenant:
                conn.execute("ROLLBACK")
                raise ApiError(404, "restore_not_found", "restore does not exist")
            if row["status"] == "discarded":
                conn.execute("ROLLBACK")
                return self._restore_view(row)
            if row["status"] == "switched":
                conn.execute("ROLLBACK")
                raise ApiError(409, "restore_already_switched", "restore already switched; cannot discard")
            if row["status"] in ("interrupted", "failed"):
                # Candidate was already discarded when the restore failed or was
                # interrupted; just record the terminal "discarded" state.
                conn.execute(
                    "UPDATE restores SET status='discarded', discarded_at=? WHERE restore_id=?",
                    (_now(), restore_id),
                )
                conn.execute("COMMIT")
                conn.close()
                return self.get_restore(tenant, restore_id)
            if row["status"] != "prepared":
                conn.execute("ROLLBACK")
                raise ApiError(409, "restore_not_prepared", f"restore is {row['status']}; cannot discard")
            cand_gen = int(row["candidate_gen"])
            streaming = int(
                conn.execute(
                    "SELECT COUNT(*) FROM request_log WHERE tenant=? AND gen=? AND state='streaming'",
                    (tenant, cand_gen),
                ).fetchone()[0]
            )
            if streaming:
                conn.execute("ROLLBACK")
                raise ApiError(409, "workspace_in_use", "candidate is being read", active_readers=streaming)
            cur = conn.execute(
                "UPDATE workspaces SET status='discarded' WHERE tenant=? AND gen=? AND status='candidate'",
                (tenant, cand_gen),
            )
            if cur.rowcount != 1:
                conn.execute("ROLLBACK")
                raise ApiError(409, "candidate_not_discardable", "candidate is no longer a candidate")
            conn.execute(
                "DELETE FROM note_attachments WHERE tenant=? AND gen=?", (tenant, cand_gen)
            )
            conn.execute(
                "UPDATE restores SET status='discarded', discarded_at=? "
                "WHERE restore_id=? AND status='prepared'",
                (_now(), restore_id),
            )
            wsmod.delete_workspace(self.s.tenant_root(tenant), cand_gen)
            conn.execute("COMMIT")
        except ApiError:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        self.attachments.reclaim_orphans(tenant)
        return self.get_restore(tenant, restore_id)

    def _record_failed_restore(self, tenant, snapshot_id, restore_id, error) -> None:
        conn = self.db.connect()
        try:
            conn.execute(
                "INSERT OR IGNORE INTO restores(restore_id, tenant, snapshot_id, status, error, "
                "owner_boot, created_at) VALUES (?,?,?,'failed',?,?,?)",
                (restore_id, tenant, snapshot_id, error[:1000], self.boot_id, _now()),
            )
        finally:
            conn.close()

    def _snapshot_row(self, snapshot_id: str):
        conn = self.db.connect()
        try:
            return conn.execute(
                "SELECT * FROM snapshots WHERE snapshot_id=?", (snapshot_id,)
            ).fetchone()
        finally:
            conn.close()

    def _discard_candidate_row(self, tenant: str, gen: int) -> None:
        conn = self.db.connect()
        try:
            conn.execute(
                "UPDATE workspaces SET status='discarded' WHERE tenant=? AND gen=? AND status='candidate'",
                (tenant, gen),
            )
            conn.execute(
                "DELETE FROM note_attachments WHERE tenant=? AND gen=?", (tenant, gen)
            )
        finally:
            conn.close()
        try:
            wsmod.delete_workspace(self.s.tenant_root(tenant), gen)
        except Exception:
            pass
        self.attachments.reclaim_orphans(tenant)

    # -------------------------------------------------------------- reclamation
    def reclaim_workspace(self, tenant: str, gen: int, force: bool = False) -> dict:
        """Delete a retired/discarded workspace, unless readers are still active.

        Once a generation is retired it can never become current again, and
        admission only admits the current generation, so no *new* streaming
        reader can begin against it.  Any row already in ``streaming`` state
        pins the file.  The status flip and reader check happen in one
        transaction; only after they succeed is the file unlinked.
        """
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT status FROM workspaces WHERE tenant=? AND gen=?", (tenant, gen)
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                raise ApiError(404, "workspace_not_found", "workspace does not exist")
            status = row["status"]
            if status == "reclaimed":
                conn.execute("ROLLBACK")
                return {"tenant": tenant, "gen": gen, "status": "reclaimed", "already": True}
            if status == "current":
                conn.execute("ROLLBACK")
                raise ApiError(409, "workspace_current", "cannot reclaim the current workspace")
            if status == "candidate":
                conn.execute("ROLLBACK")
                raise ApiError(
                    409, "workspace_candidate",
                    "candidate is owned by an in-flight restore; discard it first",
                )
            if status not in ("retired", "discarded"):
                conn.execute("ROLLBACK")
                raise ApiError(409, "workspace_not_reclaimable", f"workspace is {status}")
            streaming = int(
                conn.execute(
                    "SELECT COUNT(*) FROM request_log WHERE tenant=? AND gen=? AND state='streaming'",
                    (tenant, gen),
                ).fetchone()[0]
            )
            if streaming:
                conn.execute("ROLLBACK")
                raise ApiError(
                    409,
                    "workspace_in_use",
                    "a read response is still streaming from this workspace",
                    active_readers=streaming,
                )
            conn.execute(
                "UPDATE workspaces SET status='reclaimed', reclaimed_at=? "
                "WHERE tenant=? AND gen=? AND status IN ('retired','discarded')",
                (_now(), tenant, gen),
            )
            # This generation's note associations no longer retain any blob.
            conn.execute(
                "DELETE FROM note_attachments WHERE tenant=? AND gen=?", (tenant, gen)
            )
            # Delete the file while still holding the write lock so no admission
            # or reader can observe a half-reclaimed generation.
            wsmod.delete_workspace(self.s.tenant_root(tenant), gen)
            conn.execute("COMMIT")
        except (ApiError,):
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        # Release any blob whose last retention source was this generation.
        self.attachments.reclaim_orphans(tenant)
        return {"tenant": tenant, "gen": gen, "status": "reclaimed", "already": False}

    def reclaim_snapshot(self, tenant: str, snapshot_id: str) -> dict:
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM snapshots WHERE snapshot_id=?", (snapshot_id,)
            ).fetchone()
            if row is None or row["tenant"] != tenant:
                conn.execute("ROLLBACK")
                raise ApiError(404, "snapshot_not_found", "snapshot does not exist")
            if row["status"] == "reclaimed":
                conn.execute("ROLLBACK")
                return {"snapshot_id": snapshot_id, "status": "reclaimed", "already": True}
            # Never reclaim a snapshot an in-flight restore is using.  The
            # `preparing` restore row was written (and the snapshot checked
            # ready) under this same DB lock in prepare_restore, so the two
            # operations cannot interleave.
            active = conn.execute(
                "SELECT COUNT(*) FROM restores WHERE snapshot_id=? AND status IN ('preparing','prepared')",
                (snapshot_id,),
            ).fetchone()[0]
            if active:
                conn.execute("ROLLBACK")
                raise ApiError(409, "snapshot_in_use", "a restore is using this snapshot")
            conn.execute(
                "UPDATE snapshots SET status='reclaimed', reclaimed_at=? WHERE snapshot_id=?",
                (_now(), snapshot_id),
            )
            # Snapshot retention rows disappear with the snapshot directory.
            conn.execute(
                "DELETE FROM snapshot_attachments WHERE snapshot_id=?", (snapshot_id,)
            )
            snapmod.delete_snapshot(self.s.snapshots_root, snapshot_id)
            conn.execute("COMMIT")
        except ApiError:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        self.attachments.reclaim_orphans(tenant)
        return {"snapshot_id": snapshot_id, "status": "reclaimed", "already": False}

    # ---------------------------------------------------------------- recovery
    def recover_after_restart(self, boot_id: str | None = None) -> dict:
        """Reconcile DB metadata with files after a crash.

        A restore left ``preparing`` by a process that is gone can never be
        switched (its candidate may be incomplete); it becomes ``interrupted``
        and its candidate is discarded.  A restore left ``prepared`` is fine:
        its candidate file was fsync'd before the row said 'prepared', so it is
        safe to switch.

        The critical invariant checked here is that every tenant's
        ``current_gen`` points at a complete, valid workspace file.  The publish
        ordering (file rename+fsync *then* DB flip) guarantees this; if the
        invariant is ever violated we mark the tenant corrupt rather than serve
        from a broken workspace.
        """
        result = {"interrupted_restores": 0, "missing_candidates": 0, "broken_tenants": 0}
        conn = self.db.connect()
        try:
            rows = conn.execute("SELECT * FROM restores WHERE status='preparing'").fetchall()
        finally:
            conn.close()
        for row in rows:
            if row["owner_boot"] and row["owner_boot"] != boot_id and self._boot_alive(row["owner_boot"]):
                continue  # a live sibling is still preparing it
            conn = self.db.connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "UPDATE restores SET status='interrupted', "
                    "error='process died during prepare' WHERE restore_id=? AND status='preparing'",
                    (row["restore_id"],),
                )
                conn.execute(
                    "UPDATE workspaces SET status='discarded' WHERE tenant=? AND gen=? "
                    "AND status='candidate'",
                    (row["tenant"], row["candidate_gen"]),
                )
                conn.execute("COMMIT")
            except Exception:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            finally:
                conn.close()
            result["interrupted_restores"] += 1

        # Every tenant's current workspace file must exist and be a valid DB.
        conn = self.db.connect()
        try:
            tenants = conn.execute(
                "SELECT tenant, current_gen, current_dir FROM tenants"
            ).fetchall()
        finally:
            conn.close()
        for t in tenants:
            path = self.s.workspace_path(t["tenant"], int(t["current_gen"]))
            ok = path.exists()
            if ok:
                try:
                    conn = wsmod.connect(path)
                    conn.execute("SELECT COUNT(*) FROM notes").fetchone()
                    conn.close()
                except sqlite3.Error:
                    ok = False
            if not ok:
                conn = self.db.connect()
                try:
                    conn.execute(
                        "UPDATE tenants SET status='corrupt' WHERE tenant=?", (t["tenant"],)
                    )
                finally:
                    conn.close()
                result["broken_tenants"] += 1

        # Attachment housekeeping: expire dead credentials, finish downloads
        # orphaned by the crash, sweep garbage files, and reclaim blob files
        # that lost every retention source.
        conn = self.db.connect()
        try:
            live_boots = {r["boot_id"] for r in conn.execute("SELECT boot_id FROM boots").fetchall()}
        finally:
            conn.close()
        att_rec = self.attachments.startup_recover(live_boots)
        result["attachments"] = att_rec
        return result

    def _boot_alive(self, boot_id) -> bool:
        if not boot_id:
            return False
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT heartbeat_at FROM boots WHERE boot_id=?", (boot_id,)
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return False
        return (_now() - row["heartbeat_at"]) < self.s.stale_after

    # ------------------------------------------------------------------ views
    def tenant_status(self, tenant: str) -> dict:
        trow = self.sync_tenant(tenant, autovivify=False)
        conn = self.db.connect()
        try:
            wss = conn.execute(
                "SELECT gen, dir_name, status, source, note_count, created_at, retired_at, "
                "reclaimed_at FROM workspaces WHERE tenant=? ORDER BY gen",
                (tenant,),
            ).fetchall()
            stream = conn.execute(
                "SELECT gen, COUNT(*) AS n FROM request_log "
                "WHERE tenant=? AND state='streaming' GROUP BY gen",
                (tenant,),
            ).fetchall()
        finally:
            conn.close()
        view = {
            "tenant": tenant,
            "current_gen": trow["current_gen"],
            "current_dir": trow["current_dir"],
            "status": trow["status"],
            "owner_id": trow["owner_id"],
            "workspaces": [dict(r) for r in wss],
            "streaming_by_gen": {int(r["gen"]): int(r["n"]) for r in stream},
        }
        try:
            view["quota"] = self.attachments.usage(tenant)
        except Exception:  # pragma: no cover - status stays readable if bookkeeping lags
            pass
        return view

    def health(self) -> dict:
        try:
            conn = self.db.connect()
            try:
                n = conn.execute("SELECT COUNT(*) FROM tenants").fetchone()[0]
            finally:
                conn.close()
            return {"ok": True, "boot_id": self.boot_id, "tenants": int(n)}
        except Exception as exc:  # pragma: no cover - operational
            return {"ok": False, "error": str(exc)}


class _Abort(Exception):
    def __init__(self, status: int, code: str, message: str, **extra):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = extra
