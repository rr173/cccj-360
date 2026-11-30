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
import pytest

WORKSPACE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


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
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(self.proc.stderr.read().decode())
            try:
                if httpx.get(self.base + "/healthz", timeout=0.5).status_code == 200:
                    return self
            except Exception:
                pass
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
    c = httpx.Client(base_url=mw.base, timeout=20)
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
        r = c.get("/v1/tenants/acme/notes/n1")
        assert r.status_code == 200, r.text
        assert r.json()["note"]["body"] == "orig"
        gens.add(r.headers["x-workspace-gen"])
    assert gens == {"2"}


def test_write_vs_switch_race_never_lost_silently(mw):
    """A write admitted before the switch either commits on the old generation or
    is rejected; it is never acknowledged then dropped and never lands on the new
    generation."""
    c = httpx.Client(base_url=mw.base, timeout=20)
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
