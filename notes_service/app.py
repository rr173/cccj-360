"""FastAPI application: notes API, restore control plane, debug pause points."""

from __future__ import annotations

import asyncio
import json
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

from . import lifecycle, pause
from .attachments import AttachmentError
from .config import (
    NOTE_ID_RE,
    REQUEST_ID_RE,
    SHA256_RE,
    UPLOAD_ID_RE,
    Settings,
    validate_tenant,
    validate_user_id,
)
from .engine import Admission, ApiError, Engine
from .sharing import SharingError
from .sync import SyncError

TENANT = "tenant"


def _err(exc: ApiError) -> JSONResponse:
    body = {"error": {"code": exc.code, "message": exc.message}}
    body["error"].update(exc.extra)
    return JSONResponse(body, status_code=exc.status)


def _actor(request: Request) -> str:
    """Return the gateway-verified operator identity from ``X-User-ID``.

    The service runs behind a trusted entry point that authenticates callers and
    overwrites this header, so it is treated as authoritative here.  A missing
    or malformed identity is rejected before any tenant resource is touched.
    """
    raw = request.headers.get("x-user-id")
    if raw is None or not raw.strip():
        raise ApiError(401, "identity_required", "the X-User-ID header is required")
    raw = raw.strip()
    try:
        return validate_user_id(raw)
    except ValueError:
        raise ApiError(401, "invalid_identity", "X-User-ID is malformed")


def _tenant_from(request: Request) -> str:
    t = request.path_params.get(TENANT)
    try:
        return validate_tenant(t)
    except ValueError:
        raise ApiError(400, "invalid_tenant", "tenant id is malformed")


def _request_id(request: Request) -> str:
    rid = request.headers.get("x-request-id")
    if rid is None:
        rid = "srv-" + uuid.uuid4().hex
    if not REQUEST_ID_RE.match(rid):
        raise ApiError(400, "invalid_request_id", "request id is malformed")
    return rid


def _body_fields(body: dict, allowed: set[str]) -> None:
    unknown = set(body) - allowed
    if unknown:
        raise ApiError(400, "unknown_fields", f"unsupported fields: {sorted(unknown)}")


def _attachment_specs(body: dict) -> list[dict] | None:
    """Validate the optional ``attachments`` field.

    Absent -> None (keep current list on update).  An explicit list (possibly
    empty) -> replace the list.  Each entry names a completed upload and may
    pin its own attachment id / display metadata.
    """
    if "attachments" not in body:
        return None
    specs = body["attachments"]
    if specs is None:
        return []
    if not isinstance(specs, list):
        raise ApiError(400, "invalid_attachments", "attachments must be an array")
    clean: list[dict] = []
    seen: set[str] = set()
    for i, spec in enumerate(specs):
        if not isinstance(spec, dict):
            raise ApiError(400, "invalid_attachment", f"attachments[{i}] must be an object")
        unknown = set(spec) - {"upload_id", "attachment_id", "filename", "media_type"}
        if unknown:
            raise ApiError(400, "unknown_fields", f"unsupported attachment fields: {sorted(unknown)}")
        upload_id = spec.get("upload_id")
        if not isinstance(upload_id, str) or not UPLOAD_ID_RE.match(upload_id):
            raise ApiError(400, "invalid_attachment", f"attachments[{i}].upload_id is malformed")
        attachment_id = spec.get("attachment_id")
        if attachment_id is not None and (
            not isinstance(attachment_id, str) or not NOTE_ID_RE.match(attachment_id)
        ):
            raise ApiError(400, "invalid_attachment_id", f"attachments[{i}].attachment_id is malformed")
        if attachment_id:
            if attachment_id in seen:
                raise ApiError(
                    400, "duplicate_attachment_id",
                    f"attachment_id {attachment_id} appears more than once",
                )
            seen.add(attachment_id)
        filename = spec.get("filename")
        if filename is not None and not isinstance(filename, str):
            raise ApiError(400, "invalid_attachment", f"attachments[{i}].filename must be a string")
        media_type = spec.get("media_type")
        if media_type is not None and not isinstance(media_type, str):
            raise ApiError(400, "invalid_attachment", f"attachments[{i}].media_type must be a string")
        clean.append(
            {
                "upload_id": upload_id,
                "attachment_id": attachment_id,
                "filename": filename,
                "media_type": media_type,
            }
        )
    return clean


def _maybe_pause(engine: Engine, request: Request, point: str, adm: Admission | None, detail=None):
    """If debug mode and the caller asked to pause here, gate this request."""
    if not engine.s.debug:
        return None
    want = request.query_params.get("pause")
    if not want or want != point:
        return None
    token = pause.create_gate(
        engine.db,
        point,
        adm.tenant if adm else None,
        adm.request_id if adm else None,
        detail=detail,
        owner_boot=engine.boot_id,
    )
    return token


async def _run_gate(engine: Engine, token: str | None) -> None:
    if token is None:
        return
    try:
        await asyncio.to_thread(pause.wait_gate, engine.db, token, engine.s.pause_timeout)
    except pause.PausedAbandoned as exc:
        raise ApiError(409, "pause_abandoned", "pause gate was released as abandoned") from exc


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    engine = Engine(settings)
    heartbeat_task: dict = {}

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        engine.initialize()
        boot_id = lifecycle.register_boot(engine.db)
        engine.attach_boot(boot_id)

        async def heartbeat_loop():
            while True:
                await asyncio.sleep(settings.heartbeat_interval)
                try:
                    await asyncio.to_thread(lifecycle.heartbeat, engine.db, boot_id)
                    # Expired upload credentials must release their reservation
                    # even if no client touches them again.
                    await asyncio.to_thread(engine.attachments.sweep_expired)
                except Exception:
                    pass

        task = asyncio.create_task(heartbeat_loop())
        heartbeat_task["task"] = task
        # Recover state orphaned by dead processes, then reconcile restore rows.
        await asyncio.to_thread(
            lifecycle.recover_from_dead_processes, engine.db, boot_id, settings.stale_after
        )
        await asyncio.to_thread(engine.recover_after_restart, boot_id)
        yield
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        await asyncio.to_thread(lifecycle.unregister_boot, engine.db, boot_id)

    app = FastAPI(title="Multi-tenant Notes with Online Restore", lifespan=lifespan)
    app.state.engine = engine

    @app.exception_handler(ApiError)
    async def api_error_handler(request: Request, exc: ApiError):
        return _err(exc)

    @app.exception_handler(AttachmentError)
    async def attachment_error_handler(request: Request, exc: AttachmentError):
        body = {"error": {"code": exc.code, "message": exc.message}}
        body["error"].update(exc.extra)
        return JSONResponse(body, status_code=exc.status)

    @app.exception_handler(SyncError)
    async def sync_error_handler(request: Request, exc: SyncError):
        body = {"error": {"code": exc.code, "message": exc.message}}
        body["error"].update(exc.extra)
        return JSONResponse(body, status_code=exc.status)

    @app.exception_handler(SharingError)
    async def sharing_error_handler(request: Request, exc: SharingError):
        body = {"error": {"code": exc.code, "message": exc.message}}
        body["error"].update(exc.extra)
        return JSONResponse(body, status_code=exc.status)

    # ------------------------------------------------------------------ notes
    @app.post("/v1/tenants/{tenant}/notes")
    async def create_note(request: Request):
        tenant = _tenant_from(request)
        actor = _actor(request)
        rid = _request_id(request)
        body = await _read_json(request)
        _body_fields(body, {"note_id", "title", "body", "attachments"})
        note_id = body.get("note_id") or "note-" + uuid.uuid4().hex
        if not NOTE_ID_RE.match(note_id):
            raise ApiError(400, "invalid_note_id", "note id is malformed")
        title = body.get("title", "")
        text = body.get("body", "")
        if not isinstance(title, str) or not isinstance(text, str):
            raise ApiError(400, "invalid_body", "title and body must be strings")
        attachments = _attachment_specs(body)
        engine.sync_tenant(tenant)  # ensure the tenant exists (auto-provision)
        adm = await asyncio.to_thread(engine.admit, tenant, "create_note", rid, "write", actor)
        token = _maybe_pause(engine, request, "after_admission", adm)
        await _run_gate(engine, token)
        result, status, replayed = await asyncio.to_thread(
            engine.create_note, adm, note_id, title, text, attachments
        )
        return JSONResponse(
            _with_meta(result, adm, replayed),
            status_code=status,
            headers=_routing_headers(adm),
        )

    @app.put("/v1/tenants/{tenant}/notes/{note_id}")
    async def update_note(request: Request, note_id: str):
        tenant = _tenant_from(request)
        actor = _actor(request)
        rid = _request_id(request)
        if not NOTE_ID_RE.match(note_id):
            raise ApiError(400, "invalid_note_id", "note id is malformed")
        body = await _read_json(request)
        _body_fields(body, {"version", "title", "body", "expected_version", "attachments"})
        expected = body.get("version", body.get("expected_version"))
        if not isinstance(expected, int):
            raise ApiError(400, "missing_version", "integer version is required")
        title = body.get("title")
        text = body.get("body")
        if title is not None and not isinstance(title, str):
            raise ApiError(400, "invalid_body", "title must be a string")
        if text is not None and not isinstance(text, str):
            raise ApiError(400, "invalid_body", "body must be a string")
        attachments = _attachment_specs(body)
        engine.sync_tenant(tenant)
        adm = await asyncio.to_thread(engine.admit, tenant, "update_note", rid, "write", actor)
        token = _maybe_pause(engine, request, "after_admission", adm)
        await _run_gate(engine, token)
        token2 = _maybe_pause(engine, request, "before_write_commit", adm)
        await _run_gate(engine, token2)
        result, status, replayed = await asyncio.to_thread(
            engine.update_note, adm, note_id, expected, title, text, attachments
        )
        return JSONResponse(
            _with_meta(result, adm, replayed),
            status_code=status,
            headers=_routing_headers(adm),
        )

    async def _read_note_impl(request: Request, note_id: str, stream: bool):
        tenant = _tenant_from(request)
        actor = _actor(request)
        rid = _request_id(request)
        engine.sync_tenant(tenant)
        adm = await asyncio.to_thread(engine.admit, tenant, "read_note", rid, "read", actor)
        token = _maybe_pause(engine, request, "after_admission", adm)
        await _run_gate(engine, token)
        if not stream:
            result, replayed = await asyncio.to_thread(engine.read_note, adm, note_id)
            return JSONResponse(
                _with_meta(result, adm, replayed),
                headers=_routing_headers(adm),
            )

        # Streaming read.  Fetch the note at the admitted generation first: a
        # read that cannot start output fails with an explicit error, and the
        # streaming mark (which blocks reclamation) is taken atomically with a
        # "still current?" check so a switched tenant never streams stale bytes
        # into a response the client believes is current.
        pre = _maybe_pause(engine, request, "read_before_stream", adm)
        await _run_gate(engine, pre)
        # open_stream fences the generation, reads the note, and marks the
        # request streaming in one transaction.  If a switch beat us it raises
        # WorkspaceChanged, so no bytes are ever written for a stale read.
        note = await asyncio.to_thread(engine.open_stream, adm, note_id)
        mid = _maybe_pause(engine, request, "read_mid_stream", adm)
        delay = float(request.query_params.get("stream_delay", "0"))

        async def gen():
            finished = False
            try:
                yield _stream_head(adm, note)
                if mid:
                    await _run_gate(engine, mid)
                if delay > 0:
                    await asyncio.sleep(delay)
                yield _stream_tail(note)
                finished = True
            finally:
                await asyncio.to_thread(
                    engine.finish_read, adm.request_id, ok=finished, status=200
                )

        return StreamingResponse(
            gen(),
            media_type="application/json",
            headers=_routing_headers(adm, stream=True),
        )

    @app.get("/v1/tenants/{tenant}/notes/{note_id}")
    async def read_note(request: Request, note_id: str):
        if not NOTE_ID_RE.match(note_id):
            raise ApiError(400, "invalid_note_id", "note id is malformed")
        stream = request.query_params.get("stream") in ("1", "true", "yes")
        return await _read_note_impl(request, note_id, stream)

    @app.get("/v1/tenants/{tenant}/notes")
    async def list_notes(request: Request):
        tenant = _tenant_from(request)
        actor = _actor(request)
        rid = _request_id(request)
        engine.sync_tenant(tenant)
        adm = await asyncio.to_thread(engine.admit, tenant, "list_notes", rid, "read", actor)
        result, replayed = await asyncio.to_thread(engine.list_notes_read, adm)
        return JSONResponse(
            _with_meta(result, adm, replayed), headers=_routing_headers(adm)
        )

    # ------------------------------------------------------------- member sharing
    @app.put("/v1/tenants/{tenant}/notes/{note_id}/members/{user_id}")
    async def put_note_member(request: Request, note_id: str, user_id: str):
        """Owner grants/changes a reader or editor role for one note.

        Re-submitting the identical setting is idempotent (``changed: false``);
        a new grant or a role change invalidates the member's sync cursor.
        """
        tenant = _tenant_from(request)
        actor = _actor(request)
        if not NOTE_ID_RE.match(note_id):
            raise ApiError(400, "invalid_note_id", "note id is malformed")
        body = await _read_json(request, optional=True)
        _body_fields(body, {"role"})
        role = body.get("role")
        if role not in ("reader", "editor"):
            raise ApiError(400, "invalid_role", "role must be 'reader' or 'editor'")
        engine.sync_tenant(tenant)
        view = await asyncio.to_thread(
            engine.sharing.put_grant, tenant, actor, note_id, user_id, role
        )
        return JSONResponse(view, status_code=200)

    @app.delete("/v1/tenants/{tenant}/notes/{note_id}/members/{user_id}")
    async def remove_note_member(request: Request, note_id: str, user_id: str):
        """Owner revokes a member's grant on one note (idempotent)."""
        tenant = _tenant_from(request)
        actor = _actor(request)
        if not NOTE_ID_RE.match(note_id):
            raise ApiError(400, "invalid_note_id", "note id is malformed")
        engine.sync_tenant(tenant)
        view = await asyncio.to_thread(
            engine.sharing.revoke_grant, tenant, actor, note_id, user_id
        )
        return JSONResponse(view, status_code=200)

    @app.get("/v1/tenants/{tenant}/notes/{note_id}/members")
    async def list_note_members(request: Request, note_id: str):
        """Owner lists the member grants on one note."""
        tenant = _tenant_from(request)
        actor = _actor(request)
        if not NOTE_ID_RE.match(note_id):
            raise ApiError(400, "invalid_note_id", "note id is malformed")
        engine.sync_tenant(tenant)
        grants = await asyncio.to_thread(
            engine.sharing.list_note_grants, tenant, actor, note_id
        )
        return {"note_id": note_id, "members": grants}

    @app.get("/v1/tenants/{tenant}/members")
    async def list_tenant_members(request: Request):
        """Owner lists every member grant in the tenant."""
        tenant = _tenant_from(request)
        actor = _actor(request)
        engine.sync_tenant(tenant)
        grants = await asyncio.to_thread(
            engine.sharing.list_tenant_grants, tenant, actor
        )
        return {"members": grants}

    # ----------------------------------------------------------- offline sync
    @app.get("/v1/tenants/{tenant}/sync/full")
    async def sync_full(request: Request):
        """First sync / resync: every note of the current workspace with its
        current version credential, plus the cursor matching this snapshot."""
        tenant = _tenant_from(request)
        actor = _actor(request)
        rid = _request_id(request)
        engine.sync_tenant(tenant)
        adm = await asyncio.to_thread(engine.admit, tenant, "sync_full", rid, "read", actor)
        result, replayed = await asyncio.to_thread(engine.sync.full_sync, adm)
        return JSONResponse(_with_meta(result, adm, replayed), headers=_routing_headers(adm))

    @app.get("/v1/tenants/{tenant}/sync/changes")
    async def sync_changes(request: Request):
        """One page of change-log rows strictly after ``?cursor=``.

        A cursor that has missed pruned history (or belongs to an old workspace
        generation) fails with ``409 resync_required`` so the client restarts
        from a full sync.
        """
        tenant = _tenant_from(request)
        actor = _actor(request)
        rid = _request_id(request)
        cursor = request.query_params.get("cursor")
        if not cursor:
            raise ApiError(
                400,
                "missing_cursor",
                "a cursor from a full sync (or the previous changes page) is required",
            )
        limit = request.query_params.get("limit")
        page_limit = None
        if limit is not None:
            try:
                page_limit = int(limit)
            except ValueError:
                raise ApiError(400, "invalid_limit", "limit must be an integer")
            if page_limit < 1:
                raise ApiError(400, "invalid_limit", "limit must be a positive integer")
        engine.sync_tenant(tenant)
        adm = await asyncio.to_thread(engine.admit, tenant, "sync_changes", rid, "read", actor)
        result, replayed = await asyncio.to_thread(
            engine.sync.fetch_changes, adm, cursor, page_limit
        )
        return JSONResponse(_with_meta(result, adm, replayed), headers=_routing_headers(adm))

    @app.post("/v1/tenants/{tenant}/sync/drafts")
    async def submit_draft(request: Request):
        """Merge one offline draft against its base/current/draft values."""
        tenant = _tenant_from(request)
        actor = _actor(request)
        rid = _request_id(request)
        body = await _read_json(request)
        _body_fields(
            body,
            {"draft_id", "note_id", "base_version", "credential", "title", "body"},
        )
        draft_id = body.get("draft_id")
        if not isinstance(draft_id, str) or not NOTE_ID_RE.match(draft_id):
            raise ApiError(400, "invalid_draft_id", "draft_id is malformed")
        note_id = body.get("note_id")
        if not isinstance(note_id, str) or not NOTE_ID_RE.match(note_id):
            raise ApiError(400, "invalid_note_id", "note_id is malformed")
        base_version = body.get("base_version")
        if (
            isinstance(base_version, bool)
            or not isinstance(base_version, int)
            or base_version < 1
        ):
            raise ApiError(400, "invalid_base_version", "base_version must be a positive integer")
        credential = body.get("credential")
        if not isinstance(credential, str) or not credential:
            raise ApiError(400, "invalid_credential", "credential is required")
        title = body.get("title")
        text = body.get("body")
        if title is not None and not isinstance(title, str):
            raise ApiError(400, "invalid_body", "title must be a string")
        if text is not None and not isinstance(text, str):
            raise ApiError(400, "invalid_body", "body must be a string")
        if title is None and text is None:
            raise ApiError(400, "missing_fields", "a draft must provide title and/or body")
        fields: dict = {}
        if title is not None:
            fields["title"] = title
        if text is not None:
            fields["body"] = text
        engine.sync_tenant(tenant)
        adm = await asyncio.to_thread(engine.admit, tenant, "submit_draft", rid, "write", actor)
        token = _maybe_pause(engine, request, "after_admission", adm)
        await _run_gate(engine, token)
        result, status, replayed = await asyncio.to_thread(
            engine.sync.submit_draft,
            adm,
            draft_id=draft_id,
            note_id=note_id,
            base_version=base_version,
            credential=credential,
            fields=fields,
        )
        return JSONResponse(
            _with_meta(result, adm, replayed),
            status_code=status,
            headers=_routing_headers(adm),
        )

    # -------------------------------------------------------------- snapshots
    def _control_hook(request: Request, tenant: str):
        """Fault/pause hook for snapshot & restore operations.

        In debug mode, ``?pause=<point>`` (or ``?pause_after=<op>:<point>``)
        makes the worker stop at that point until released via /debug/pauses,
        so an operator can interleave edits or kill the process mid-operation.
        """

        def hook(point: str, detail):
            if not engine.s.debug:
                return
            want = request.query_params.get("pause")
            if not want:
                return
            want = want.split(":", 1)[-1]
            if want not in (point, "all"):
                return
            tok = pause.create_gate(engine.db, point, tenant, None, detail, engine.boot_id)
            try:
                pause.wait_gate(engine.db, tok, engine.s.pause_timeout)
            except pause.PausedAbandoned as exc:
                raise ApiError(409, "pause_abandoned", "pause gate was abandoned") from exc

        return hook

    @app.post("/v1/tenants/{tenant}/snapshots")
    async def create_snapshot(request: Request):
        tenant = _tenant_from(request)
        actor = _actor(request)
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        body = await _read_json(request, optional=True)
        _body_fields(body, {"snapshot_id"})
        hook = _control_hook(request, tenant)
        info = await asyncio.to_thread(
            engine.create_snapshot, tenant, hook, body.get("snapshot_id")
        )
        return JSONResponse(info, status_code=201)

    @app.get("/v1/tenants/{tenant}/snapshots")
    async def list_snapshots(request: Request):
        tenant = _tenant_from(request)
        actor = _actor(request)
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        return {"snapshots": await asyncio.to_thread(engine.list_snapshots, tenant)}

    @app.delete("/v1/tenants/{tenant}/snapshots/{snapshot_id}")
    async def reclaim_snapshot(request: Request, snapshot_id: str):
        tenant = _tenant_from(request)
        actor = _actor(request)
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        return await asyncio.to_thread(engine.reclaim_snapshot, tenant, snapshot_id)

    # --------------------------------------------------------------- restores
    @app.post("/v1/tenants/{tenant}/restores")
    async def prepare_restore(request: Request):
        tenant = _tenant_from(request)
        actor = _actor(request)
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        body = await _read_json(request)
        _body_fields(body, {"snapshot_id", "restore_id"})
        snapshot_id = body.get("snapshot_id")
        if not isinstance(snapshot_id, str):
            raise ApiError(400, "missing_snapshot", "snapshot_id is required")
        restore_id = body.get("restore_id") or "restore-" + uuid.uuid4().hex
        if not NOTE_ID_RE.match(restore_id):
            raise ApiError(400, "invalid_restore_id", "restore id is malformed")
        hook = _control_hook(request, tenant)
        view = await asyncio.to_thread(
            engine.prepare_restore, tenant, snapshot_id, restore_id, hook
        )
        status = 201 if view.get("status") in ("preparing", "prepared") else 200
        return JSONResponse(view, status_code=status)

    @app.get("/v1/tenants/{tenant}/restores/{restore_id}")
    async def get_restore(request: Request, restore_id: str):
        tenant = _tenant_from(request)
        actor = _actor(request)
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        return await asyncio.to_thread(engine.get_restore, tenant, restore_id)

    @app.post("/v1/tenants/{tenant}/restores/{restore_id}/switch")
    async def switch_restore(request: Request, restore_id: str):
        tenant = _tenant_from(request)
        actor = _actor(request)
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        hook = _control_hook(request, tenant)
        result = await asyncio.to_thread(engine.switch_restore, tenant, restore_id, hook)
        return JSONResponse(result, status_code=200)

    @app.delete("/v1/tenants/{tenant}/restores/{restore_id}")
    async def discard_restore(request: Request, restore_id: str):
        tenant = _tenant_from(request)
        actor = _actor(request)
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        return await asyncio.to_thread(engine.discard_restore, tenant, restore_id)

    # -------------------------------------------------------------- management
    @app.get("/v1/tenants/{tenant}")
    async def tenant_status(request: Request):
        tenant = _tenant_from(request)
        actor = _actor(request)
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        return await asyncio.to_thread(engine.tenant_status, tenant)

    # -------------------------------------------------------------- attachments
    @app.post("/v1/tenants/{tenant}/uploads")
    async def create_upload(request: Request):
        """Declare (client upload id, byte length, sha256) and reserve quota."""
        tenant = _tenant_from(request)
        actor = _actor(request)
        body = await _read_json(request)
        _body_fields(body, {"upload_id", "size_bytes", "sha256", "filename", "media_type"})
        upload_id = body.get("upload_id")
        if not isinstance(upload_id, str) or not UPLOAD_ID_RE.match(upload_id):
            raise ApiError(400, "invalid_upload_id", "upload_id is malformed")
        size_bytes = body.get("size_bytes")
        if isinstance(size_bytes, bool) or not isinstance(size_bytes, int) or size_bytes < 0:
            raise ApiError(400, "invalid_size", "size_bytes must be a non-negative integer")
        sha256 = body.get("sha256")
        if not isinstance(sha256, str) or not SHA256_RE.match(sha256):
            raise ApiError(400, "invalid_sha256", "sha256 must be 64 lowercase hex characters")
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        view = await asyncio.to_thread(
            engine.attachments.create_upload, tenant, upload_id, size_bytes, sha256
        )
        return JSONResponse(view, status_code=201)

    @app.get("/v1/tenants/{tenant}/uploads/{upload_id}")
    async def get_upload(request: Request, upload_id: str):
        tenant = _tenant_from(request)
        actor = _actor(request)
        if not UPLOAD_ID_RE.match(upload_id):
            raise ApiError(400, "invalid_upload_id", "upload id is malformed")
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        return await asyncio.to_thread(engine.attachments.get_upload, tenant, upload_id)

    @app.put("/v1/tenants/{tenant}/uploads/{upload_id}/content")
    async def upload_content(request: Request, upload_id: str):
        """Stream the bytes of an open credential.  Fully streamed: a slow or
        stalled client never blocks other note requests (all disk/DB work runs
        in worker threads)."""
        tenant = _tenant_from(request)
        actor = _actor(request)
        if not UPLOAD_ID_RE.match(upload_id):
            raise ApiError(400, "invalid_upload_id", "upload id is malformed")
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        # Cheap pre-check so an unusable credential is rejected before bytes.
        view = await asyncio.to_thread(engine.attachments.get_upload, tenant, upload_id)
        if view["status"] == "cancelled":
            raise ApiError(409, "upload_cancelled", "upload was cancelled and cannot complete")
        if view["status"] == "expired" or (
            view["status"] == "open" and view["expires_in"] <= 0
        ):
            raise ApiError(410, "upload_expired", "upload credential is no longer valid")
        if view["status"] == "failed":
            raise ApiError(410, "upload_failed", "upload credential is no longer valid")
        if view["status"] == "completed":
            # Nothing more to do; report the already-verified credential.
            return JSONResponse(view, status_code=200)
        declared_size = view["size_bytes"]
        content_length = request.headers.get("content-length")
        if content_length is not None:
            try:
                if int(content_length) != declared_size:
                    raise ApiError(
                        400, "size_mismatch",
                        "Content-Length does not match the declared size_bytes",
                        declared_size_bytes=declared_size,
                        content_length=int(content_length),
                    )
            except ValueError:
                raise ApiError(400, "invalid_content_length", "Content-Length header is malformed")

        tmp_path = await asyncio.to_thread(
            engine.attachments.store.new_temp_path, tenant, upload_id
        )
        loop = asyncio.get_running_loop()

        async def _spool():
            import hashlib

            h = hashlib.sha256()
            written = 0
            f = await loop.run_in_executor(None, open, tmp_path, "wb")
            try:
                async for chunk in request.stream():
                    if not chunk:
                        continue
                    written += len(chunk)
                    if written > declared_size:
                        raise ApiError(
                            400, "size_mismatch",
                            "more bytes received than the declared size_bytes",
                            declared_size_bytes=declared_size,
                            received_bytes=written,
                        )
                    h.update(chunk)
                    await loop.run_in_executor(None, f.write, chunk)
            finally:
                await loop.run_in_executor(None, f.close)
            return written, h.hexdigest()

        try:
            written, client_hash = await _spool()
        except ApiError:
            await asyncio.to_thread(engine.attachments.store.remove_temp, tmp_path)
            raise
        except Exception as exc:  # client disconnect / transport error
            await asyncio.to_thread(engine.attachments.store.remove_temp, tmp_path)
            raise ApiError(499, "upload_interrupted", "upload stream was interrupted; retry with the same credential") from exc

        if written != declared_size:
            await asyncio.to_thread(engine.attachments.store.remove_temp, tmp_path)
            raise ApiError(
                400, "size_mismatch",
                "fewer bytes received than the declared size_bytes; credential remains retryable",
                declared_size_bytes=declared_size,
                received_bytes=written,
            )
        # The manager re-hashes the file itself; client_hash is sanity only.
        _ = client_hash
        result = await asyncio.to_thread(
            engine.attachments.complete_from_temp, tenant, upload_id, tmp_path
        )
        return JSONResponse(result, status_code=200)

    @app.post("/v1/tenants/{tenant}/uploads/{upload_id}/cancel")
    async def cancel_upload(request: Request, upload_id: str):
        tenant = _tenant_from(request)
        actor = _actor(request)
        if not UPLOAD_ID_RE.match(upload_id):
            raise ApiError(400, "invalid_upload_id", "upload id is malformed")
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        return await asyncio.to_thread(engine.attachments.cancel_upload, tenant, upload_id)

    @app.get("/v1/tenants/{tenant}/quota")
    async def get_quota(request: Request):
        tenant = _tenant_from(request)
        actor = _actor(request)
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        return await asyncio.to_thread(engine.attachments.usage, tenant)

    @app.put("/v1/tenants/{tenant}/quota")
    async def set_quota(request: Request):
        tenant = _tenant_from(request)
        actor = _actor(request)
        body = await _read_json(request)
        _body_fields(body, {"quota_bytes"})
        quota = body.get("quota_bytes")
        if isinstance(quota, bool) or not isinstance(quota, int) or quota < 0:
            raise ApiError(400, "invalid_quota", "quota_bytes must be a non-negative integer")
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        return await asyncio.to_thread(engine.attachments.set_quota, tenant, quota)

    @app.post("/v1/tenants/{tenant}/reclaim-attachments")
    async def reclaim_attachments(request: Request):
        tenant = _tenant_from(request)
        actor = _actor(request)
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        return await asyncio.to_thread(engine.attachments.reclaim_orphans, tenant)

    @app.get("/v1/tenants/{tenant}/notes/{note_id}/attachments/{attachment_id}/download")
    async def download_attachment(request: Request, note_id: str, attachment_id: str):
        """Serve blob bytes through a *current* note association; the blob is
        pinned for the response lifetime so concurrent reclamation cannot unlink
        it mid-download.  The caller must currently be able to read the note,
        and that check commits before any byte is sent."""
        tenant = _tenant_from(request)
        actor = _actor(request)
        if not NOTE_ID_RE.match(note_id) or not NOTE_ID_RE.match(attachment_id):
            raise ApiError(400, "invalid_attachment_id", "note or attachment id is malformed")
        info = await asyncio.to_thread(
            engine.attachments.open_download, tenant, note_id, attachment_id, actor
        )
        # Optional debug gate: the download pin is already taken atomically with
        # the association check, so pausing here keeps the blob pinned while the
        # test removes the note association / reclaims blobs concurrently.
        if engine.s.debug and request.query_params.get("pause") == "attachment_download_start":
            token = pause.create_gate(
                engine.db,
                "attachment_download_start",
                tenant,
                None,
                detail={"attachment_id": attachment_id, "download_id": info["download_id"]},
                owner_boot=engine.boot_id,
            )
            await _run_gate(engine, token)

        async def stream_file():
            try:
                with open(info["path"], "rb") as f:
                    while True:
                        chunk = await asyncio.to_thread(f.read, 1024 * 1024)
                        if not chunk:
                            break
                        yield chunk
            finally:
                await asyncio.to_thread(engine.attachments.finish_download, info["download_id"])

        filename = info.get("filename") or attachment_id
        media_type = info.get("media_type") or "application/octet-stream"
        # RFC 6266/5987 token fallback for non-ASCII filenames.
        from urllib.parse import quote

        headers = {
            "Content-Length": str(info["size_bytes"]),
            "Content-Disposition": (
                f"attachment; filename=\"{filename.encode('ascii', 'replace').decode().replace(chr(0x3f), '_')}\"; "
                f"filename*=UTF-8''{quote(filename)}"
            ),
            "x-attachment-sha256": info["sha256"],
            "x-attachment-id": attachment_id,
            "x-workspace-gen": str(info["gen"]),
        }
        return StreamingResponse(
            stream_file(),
            media_type=media_type,
            headers=headers,
            background=None,
        )

    @app.post("/v1/tenants/{tenant}/workspaces/{gen}/reclaim")
    async def reclaim_workspace(request: Request, gen: int):
        tenant = _tenant_from(request)
        actor = _actor(request)
        body = await _read_json(request, optional=True)
        force = bool(body.get("force", False))
        engine.sync_tenant(tenant)
        await asyncio.to_thread(engine.require_tenant_owner, tenant, actor)
        return await asyncio.to_thread(engine.reclaim_workspace, tenant, gen, force)

    @app.get("/v1/tenants")
    async def list_tenants():
        return {"tenants": await asyncio.to_thread(engine.list_tenants)}

    @app.get("/healthz")
    async def healthz():
        return await asyncio.to_thread(engine.health)

    # ------------------------------------------------------------- debug gates
    if settings.debug:

        @app.get("/debug/pauses")
        async def list_pauses():
            def read():
                conn = engine.db.connect()
                try:
                    rows = conn.execute(
                        "SELECT token, point, tenant, request_id, state, detail, created_at "
                        "FROM pause_points WHERE state='waiting' ORDER BY created_at"
                    ).fetchall()
                    return [dict(r) for r in rows]
                finally:
                    conn.close()

            return {"pauses": await asyncio.to_thread(read)}

        @app.post("/debug/pauses/release")
        async def release_pause(request: Request):
            body = await _read_json(request, optional=True)
            token = body.get("token")
            point = body.get("point")
            if token:
                ok = await asyncio.to_thread(pause.release_gate, engine.db, token)
                return {"released": 1 if ok else 0, "token": token}
            n = await asyncio.to_thread(pause.release_all, engine.db, point)
            return {"released": n, "point": point}

    return app


# --------------------------------------------------------------------- helpers
async def _read_json(request: Request, optional: bool = False) -> dict:
    raw = await request.body()
    if not raw:
        if optional:
            return {}
        raise ApiError(400, "missing_body", "JSON body is required")
    try:
        data = json.loads(raw)
    except ValueError:
        raise ApiError(400, "invalid_json", "body is not valid JSON")
    if not isinstance(data, dict):
        raise ApiError(400, "invalid_json", "body must be a JSON object")
    return data


def _routing_headers(adm: Admission, stream: bool = False) -> dict:
    headers = {
        "x-workspace-gen": str(adm.gen),
        "x-request-id": adm.request_id,
    }
    if stream:
        headers["x-streaming"] = "1"
    return headers


def _with_meta(result: dict, adm: Admission, replayed: bool) -> dict:
    out = dict(result)
    out.setdefault("workspace_gen", adm.gen)
    out["request_id"] = adm.request_id
    if replayed:
        out["replayed"] = True
    return out


def _stream_head(adm: Admission, note: dict) -> bytes:
    """First chunk: envelope plus the note body, keeping the JSON object open."""
    chunk = {
        "tenant": adm.tenant,
        "workspace_gen": adm.gen,
        "request_id": adm.request_id,
        "streaming": True,
        "note": note,
    }
    text = json.dumps(chunk)
    assert text.endswith("}")
    # Open a sibling ``trailer`` object that the tail chunk closes.
    return (text[:-1] + ',"trailer":{').encode()


def _stream_tail(note: dict) -> bytes:
    """Final chunk: close the trailer object and the envelope."""
    return b'"complete":true}}'
