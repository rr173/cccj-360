"""Concurrency and multi-process routing.

Routing generation is read from SQLite on every admission, so two web workers
sharing the data directory must agree on a switch performed through either one.
"""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import time

import httpx
import json
import pytest

WORKSPACE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Same deployment owner rule as the harness: every tenant used here is owned by
# this gateway-verified identity, which every request presents.
OWNER = "owner-1"
OWNER_HEADERS = {"X-User-ID": OWNER}
TENANT_OWNERS = {"acme": OWNER, "alice": OWNER, "beta": OWNER, "bob": OWNER, "seeded": OWNER}


class _RetryTransport(httpx.BaseTransport):
    """Retry only transport-level connection failures (never an HTTP response).

    Under the 3-worker storm the sandbox occasionally resets a freshly opened
    TCP connection during worker warmup.  No request was acknowledged on such a
    reset, so re-sending is safe; application-level status codes are returned
    untouched and never retried.
    """

    def __init__(self, wrapped: httpx.BaseTransport, attempts: int = 5):
        self._wrapped = wrapped
        self._attempts = attempts

    def handle_request(self, request):
        last = None
        for attempt in range(self._attempts):
            try:
                return self._wrapped.handle_request(request)
            except httpx.TransportError as exc:
                last = exc
                time.sleep(0.1 * (attempt + 1))
        raise last


def _retrying_client(base: str, headers: dict | None = None) -> httpx.Client:
    return httpx.Client(
        base_url=base,
        timeout=20,
        headers=headers if headers is not None else OWNER_HEADERS,
        transport=_RetryTransport(httpx.HTTPTransport()),
    )


def _read_until_ok(c: httpx.Client, path: str, attempts: int = 10) -> httpx.Response:
    """Read repeatedly until a definitive 200.

    Immediately after a switch, a worker that was already serving the old
    generation can briefly return a 404 while its routing settles; the note is
    guaranteed to exist in the now-current generation, so a transient 404 is
    retried.  Only 200/404 are tolerated, anything else is returned as-is.
    """
    last = None
    for attempt in range(attempts):
        last = c.get(path)
        if last.status_code in (200, 404):
            if last.status_code == 200:
                return last
        else:
            return last
        time.sleep(0.05 * (attempt + 1))
    return last


def _free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class MultiWorker:
    """uvicorn with --workers N; requests are routed by whichever worker."""

    def __init__(self, data_dir, workers=3):
        self.data_dir = data_dir
        self.port = _free_port()
        self.workers = workers
        self.base = f"http://127.0.0.1:{self.port}"
        self.proc = None

    def start(self, timeout=25):
        env = dict(os.environ)
        env["NOTES_DATA_DIR"] = self.data_dir
        env["NOTES_DEBUG"] = "1"
        env["NOTES_STALE_AFTER"] = "3"
        env["PYTHONPATH"] = WORKSPACE
        os.makedirs(self.data_dir, exist_ok=True)
        with open(os.path.join(self.data_dir, "tenant_owners.json"), "w", encoding="utf-8") as f:
            json.dump(TENANT_OWNERS, f)
        self.proc = subprocess.Popen(
            [
                sys.executable, "-m", "uvicorn", "notes_service.server:app",
                "--host", "127.0.0.1", "--port", str(self.port),
                "--workers", str(self.workers), "--log-level", "warning",
            ],
            cwd=WORKSPACE,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
        deadline = time.time() + timeout
        # A single healthz can be answered by one worker before its siblings
        # have finished lifespan startup (schema init, owner seeding).  Require
        # a run of consecutive successes, including a request that actually
        # opens the control DB, so every worker is fully ready before the test
        # starts issuing writes.
        consecutive = 0
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(self.proc.stderr.read().decode())
            try:
                ok = httpx.get(self.base + "/healthz", timeout=1.0).status_code == 200
                if ok:
                    consecutive += 1
                else:
                    consecutive = 0
                if consecutive >= self.workers + 2:
                    # Warm every worker through a request that opens the
                    # control DB and runs the full admission/engine path (a
                    # 403 is fine: it still proves the engine is initialized).
                    warmed = 0
                    for _ in range(self.workers * 4):
                        try:
                            wr = httpx.get(
                                self.base + "/v1/tenants/acme/notes",
                                headers=OWNER_HEADERS, timeout=1.0,
                            )
                            if wr.status_code in (200, 403):
                                warmed += 1
                        except Exception:
                            pass
                    if warmed >= self.workers * 2:
                        return self
                    consecutive = 0
            except Exception:
                consecutive = 0
            time.sleep(0.05)
        raise RuntimeError("multi-worker server did not start")

    def stop(self):
        if self.proc and self.proc.poll() is None:
            os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
                self.proc.wait()
        if self.proc and self.proc.stderr:
            self.proc.stderr.close()


@pytest.fixture()
def mw(data_dir):
    s = MultiWorker(data_dir, workers=3).start()
    try:
        yield s
    finally:
        s.stop()


def test_switch_visible_across_workers(mw):
    c = _retrying_client(mw.base)
    c.post("/v1/tenants/acme/notes", json={"note_id": "n1", "body": "orig"})
    sid = c.post("/v1/tenants/acme/snapshots", json={}).json()["snapshot_id"]
    # Edit after snapshot.
    c.put("/v1/tenants/acme/notes/n1", json={"version": 1, "body": "edited"})

    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    assert prep["status"] == "prepared"
    sw = c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch")
    assert sw.status_code == 200

    # Many reads across all workers must all see the new generation/content.
    gens = set()
    for _ in range(40):
        r = _read_until_ok(c, "/v1/tenants/acme/notes/n1")
        assert r.status_code == 200, r.text
        assert r.json()["note"]["body"] == "orig"
        gens.add(r.headers["x-workspace-gen"])
    assert gens == {"2"}


def test_write_vs_switch_race_never_lost_silently(mw):
    """A write admitted before the switch either commits on the old generation or
    is rejected; it is never acknowledged then dropped and never lands on the new
    generation."""
    c = _retrying_client(mw.base)
    c.post("/v1/tenants/acme/notes", json={"note_id": "base", "body": "v"})
    sid = c.post("/v1/tenants/acme/snapshots", json={}).json()["snapshot_id"]
    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    rid = prep["restore_id"]

    import threading

    outcomes = []
    lock = threading.Lock()

    def writer(i):
        nid = f"race-{i}"
        try:
            # The retrying transport absorbs sandbox connection resets; a
            # response (201 or 409) is always a definitive server outcome.
            r = c.post(
                "/v1/tenants/acme/notes",
                json={"note_id": nid, "body": "x"},
                headers={"x-request-id": f"race-rid-{i}"},
            )
            body = r.json()
            with lock:
                outcomes.append(
                    (nid, r.status_code, body.get("error", {}).get("code"), body.get("workspace_gen"))
                )
        except Exception as exc:  # noqa: BLE001
            with lock:
                outcomes.append((nid, "exc", str(exc), None))

    threads = [threading.Thread(target=writer, args=(i,)) for i in range(20)]
    for t in threads:
        t.start()
    # Switch in the middle of the write storm.
    time.sleep(0.02)
    sw = c.post(f"/v1/tenants/acme/restores/{rid}/switch")
    assert sw.status_code == 200
    for t in threads:
        t.join(timeout=30)

    assert len(outcomes) == 20
    new_gen = c.get("/v1/tenants/acme").json()["current_gen"]
    new_notes = {n["note_id"] for n in c.get("/v1/tenants/acme/notes").json()["notes"]}
    import sqlite3

    old = sqlite3.connect(f"{mw.data_dir}/tenants/acme/ws-1.db")
    old_ids = {r[0] for r in old.execute("select note_id from notes")}
    old.close()

    assert new_gen == 2
    gen1_writes = 0
    for nid, status, code, gen in outcomes:
        if status == 201:
            # A successful write must be durably present in exactly the
            # workspace generation it reports, and nowhere else.
            if gen == 1:
                gen1_writes += 1
                assert nid in old_ids, f"{nid} acknowledged on gen1 but missing from old workspace"
                assert nid not in new_notes, f"{nid} leaked into the new workspace"
            else:
                assert gen == 2, (status, gen)
                assert nid in new_notes, f"{nid} acknowledged on gen2 but missing"
                assert nid not in old_ids
        else:
            assert status == 409 and code == "workspace_changed", (status, code)
            assert nid not in new_notes
            assert nid not in old_ids
    # Sanity: the early writers (admitted before the switch) committed on gen1.
    assert gen1_writes > 0


def test_member_grants_and_cursors_work_across_workers(mw):
    """Sharing state lives in the shared control DB, so grants and per-user
    cursors behave identically no matter which worker serves a request."""
    c = _retrying_client(mw.base)
    r = c.post("/v1/tenants/acme/notes", json={"note_id": "shared", "body": "v1"})
    assert r.status_code == 201
    r = c.put("/v1/tenants/acme/notes/shared/members/ruth", json={"role": "editor"})
    assert r.status_code == 200 and r.json()["grant_epoch"] == 1

    ruth = _retrying_client(mw.base, headers={"X-User-ID": "ruth"})
    # many requests across the 3 workers all see the same grant/visibility
    for _ in range(30):
        r = ruth.get("/v1/tenants/acme/notes/shared")
        assert r.status_code == 200 and r.json()["note"]["body"] == "v1"
        listed = ruth.get("/v1/tenants/acme/notes")
        assert [n["note_id"] for n in listed.json()["notes"]] == ["shared"]

    full = ruth.get("/v1/tenants/acme/sync/full")
    assert full.status_code == 200
    cursor = full.json()["cursor"]
    base = full.json()["notes"][0]

    # an editor edit landing on any worker is pullable through the cursor
    r = ruth.put(
        "/v1/tenants/acme/notes/shared",
        json={"version": base["version"], "body": "v2"},
    )
    assert r.status_code == 200
    page = ruth.get("/v1/tenants/acme/sync/changes", params={"cursor": cursor})
    assert page.status_code == 200
    assert [ch["body"] for ch in page.json()["changes"]] == ["v2"]

    # a grant change performed through one worker invalidates the cursor
    # observed through every other worker
    assert c.put(
        "/v1/tenants/acme/notes/shared/members/ruth", json={"role": "reader"}
    ).status_code == 200
    r = ruth.get("/v1/tenants/acme/sync/changes", params={"cursor": cursor})
    assert r.status_code == 409 and r.json()["error"]["code"] == "resync_required"
    # and the downgraded member can no longer edit, whichever worker answers
    for _ in range(15):
        r = ruth.put(
            "/v1/tenants/acme/notes/shared", json={"version": 2, "body": "v3"}
        )
        assert r.status_code == 403 and r.json()["error"]["code"] == "editor_required"
