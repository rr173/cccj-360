"""FastAPI application: notes API, restore control plane, debug pause points."""

from __future__ import annotations

import asyncio
import json
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

from . import lifecycle, pause
from .config import NOTE_ID_RE, REQUEST_ID_RE, Settings, validate_tenant
from .engine import Admission, ApiError, Engine

TENANT = "tenant"


def _err(exc: ApiError) -> JSONResponse:
    body = {"error": {"code": exc.code, "message": exc.message}}
    body["error"].update(exc.extra)
    return JSONResponse(body, status_code=exc.status)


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

    # ------------------------------------------------------------------ notes
    @app.post("/v1/tenants/{tenant}/notes")
    async def create_note(request: Request):
        tenant = _tenant_from(request)
        rid = _request_id(request)
        body = await _read_json(request)
        _body_fields(body, {"note_id", "title", "body"})
        note_id = body.get("note_id") or "note-" + uuid.uuid4().hex
        if not NOTE_ID_RE.match(note_id):
            raise ApiError(400, "invalid_note_id", "note id is malformed")
        title = body.get("title", "")
        text = body.get("body", "")
        if not isinstance(title, str) or not isinstance(text, str):
            raise ApiError(400, "invalid_body", "title and body must be strings")
        engine.sync_tenant(tenant)  # ensure the tenant exists (auto-provision)
        adm = await asyncio.to_thread(engine.admit, tenant, "create_note", rid, "write")
        token = _maybe_pause(engine, request, "after_admission", adm)
        await _run_gate(engine, token)
        result, status, replayed = await asyncio.to_thread(
            engine.create_note, adm, note_id, title, text
        )
        return JSONResponse(
            _with_meta(result, adm, replayed),
            status_code=status,
            headers=_routing_headers(adm),
        )

    @app.put("/v1/tenants/{tenant}/notes/{note_id}")
    async def update_note(request: Request, note_id: str):
        tenant = _tenant_from(request)
        rid = _request_id(request)
        if not NOTE_ID_RE.match(note_id):
            raise ApiError(400, "invalid_note_id", "note id is malformed")
        body = await _read_json(request)
        _body_fields(body, {"version", "title", "body", "expected_version"})
        expected = body.get("version", body.get("expected_version"))
        if not isinstance(expected, int):
            raise ApiError(400, "missing_version", "integer version is required")
        title = body.get("title")
        text = body.get("body")
        if title is not None and not isinstance(title, str):
            raise ApiError(400, "invalid_body", "title must be a string")
        if text is not None and not isinstance(text, str):
            raise ApiError(400, "invalid_body", "body must be a string")
        engine.sync_tenant(tenant)
        adm = await asyncio.to_thread(engine.admit, tenant, "update_note", rid, "write")
        token = _maybe_pause(engine, request, "after_admission", adm)
        await _run_gate(engine, token)
        token2 = _maybe_pause(engine, request, "before_write_commit", adm)
        await _run_gate(engine, token2)
        result, status, replayed = await asyncio.to_thread(
            engine.update_note, adm, note_id, expected, title, text
        )
        return JSONResponse(
            _with_meta(result, adm, replayed),
            status_code=status,
            headers=_routing_headers(adm),
        )

    async def _read_note_impl(request: Request, note_id: str, stream: bool):
        tenant = _tenant_from(request)
        rid = _request_id(request)
        engine.sync_tenant(tenant)
        adm = await asyncio.to_thread(engine.admit, tenant, "read_note", rid, "read")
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
        rid = _request_id(request)
        engine.sync_tenant(tenant)
        adm = await asyncio.to_thread(engine.admit, tenant, "list_notes", rid, "read")
        result, replayed = await asyncio.to_thread(engine.list_notes_read, adm)
        return JSONResponse(
            _with_meta(result, adm, replayed), headers=_routing_headers(adm)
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
        engine.sync_tenant(tenant)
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
        engine.sync_tenant(tenant)
        return {"snapshots": await asyncio.to_thread(engine.list_snapshots, tenant)}

    @app.delete("/v1/tenants/{tenant}/snapshots/{snapshot_id}")
    async def reclaim_snapshot(request: Request, snapshot_id: str):
        tenant = _tenant_from(request)
        return await asyncio.to_thread(engine.reclaim_snapshot, tenant, snapshot_id)

    # --------------------------------------------------------------- restores
    @app.post("/v1/tenants/{tenant}/restores")
    async def prepare_restore(request: Request):
        tenant = _tenant_from(request)
        engine.sync_tenant(tenant)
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
        return await asyncio.to_thread(engine.get_restore, tenant, restore_id)

    @app.post("/v1/tenants/{tenant}/restores/{restore_id}/switch")
    async def switch_restore(request: Request, restore_id: str):
        tenant = _tenant_from(request)
        engine.sync_tenant(tenant)
        hook = _control_hook(request, tenant)
        result = await asyncio.to_thread(engine.switch_restore, tenant, restore_id, hook)
        return JSONResponse(result, status_code=200)

    @app.delete("/v1/tenants/{tenant}/restores/{restore_id}")
    async def discard_restore(request: Request, restore_id: str):
        tenant = _tenant_from(request)
        return await asyncio.to_thread(engine.discard_restore, tenant, restore_id)

    # -------------------------------------------------------------- management
    @app.get("/v1/tenants/{tenant}")
    async def tenant_status(request: Request):
        tenant = _tenant_from(request)
        engine.sync_tenant(tenant)
        return await asyncio.to_thread(engine.tenant_status, tenant)

    @app.post("/v1/tenants/{tenant}/workspaces/{gen}/reclaim")
    async def reclaim_workspace(request: Request, gen: int):
        tenant = _tenant_from(request)
        body = await _read_json(request, optional=True)
        force = bool(body.get("force", False))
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
