"""Core restore semantics.

* edits keep landing on the live workspace while a restore is prepared;
* after a switch, new requests see the restored content and the replaced edits
  are explicitly gone (still present only in the retired old workspace);
* old writes admitted before the switch are rejected, never silently dropped;
* old reads that already began may finish; old reads that had not started are
  rejected with an explicit retryable error.
"""

from __future__ import annotations

import threading
import time

import httpx


def _setup_snapshot(c, tenant="acme"):
    c.post(f"/v1/tenants/{tenant}/notes", json={"note_id": "n1", "title": "t1", "body": "v1"})
    c.post(f"/v1/tenants/{tenant}/notes", json={"note_id": "n2", "title": "t2", "body": "v1"})
    r = c.post(f"/v1/tenants/{tenant}/snapshots", json={})
    assert r.status_code == 201, r.text
    return r.json()["snapshot_id"]


def test_edit_during_prepare_then_switch(server):
    c = server.client()
    sid = _setup_snapshot(c)

    # Start prepare, pause it after verification.
    result = {}

    def do_prepare():
        result["r"] = c.post(
            f"/v1/tenants/acme/restores?pause=prepare_after_verify",
            json={"snapshot_id": sid},
        )

    t = threading.Thread(target=do_prepare)
    t.start()
    token = server.wait_for_pause("prepare_after_verify", tenant="acme")

    # While prepare is paused the live workspace must still serve and accept edits.
    r = c.post("/v1/tenants/acme/notes", json={"note_id": "n3", "title": "during", "body": "live"})
    assert r.status_code == 201, r.text
    assert r.headers["x-workspace-gen"] == "1"
    r = c.put("/v1/tenants/acme/notes/n1", json={"version": 1, "body": "edited-during-prepare"})
    assert r.status_code == 200
    r = c.get("/v1/tenants/acme/notes/n1")
    assert r.json()["note"]["body"] == "edited-during-prepare"

    server.release(token)
    t.join(timeout=15)
    prep = result["r"]
    assert prep.status_code == 201, prep.text
    rid = prep.json()["restore_id"]
    assert prep.json()["status"] == "prepared"

    # Live workspace still current after prepare (no switch yet).
    assert c.get("/v1/tenants/acme").json()["current_gen"] == 1
    assert c.get("/v1/tenants/acme/notes/n1").json()["note"]["body"] == "edited-during-prepare"

    # Confirm switch.
    sw = c.post(f"/v1/tenants/acme/restores/{rid}/switch")
    assert sw.status_code == 200, sw.text
    assert sw.json()["previous_gen"] == 1
    assert sw.json()["current_gen"] == 2

    # New requests now see snapshot content: n1 back to v1, n3 absent.
    r = c.get("/v1/tenants/acme/notes/n1")
    assert r.json()["note"]["body"] == "v1"
    assert r.headers["x-workspace-gen"] == "2"
    assert c.get("/v1/tenants/acme/notes/n3").status_code == 404

    # The old workspace is retired, and its edits are still there (recoverable),
    # explicitly not merged.
    status = c.get("/v1/tenants/acme").json()
    gens = {w["gen"]: w for w in status["workspaces"]}
    assert gens[1]["status"] == "retired"
    assert gens[2]["status"] == "current"


def test_stale_write_rejected_after_switch(server):
    c = server.client()
    sid = _setup_snapshot(c)

    # Admit a write, pause it after admission (before it commits).
    out = {}

    def do_write():
        out["r"] = c.post(
            "/v1/tenants/acme/notes?pause=after_admission",
            json={"note_id": "late", "body": "should-not-land"},
        )

    t = threading.Thread(target=do_write)
    t.start()
    token = server.wait_for_pause("after_admission", tenant="acme")

    # Switch while the write is paused after admission on gen 1.
    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    assert prep["status"] == "prepared"
    sw = c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch")
    assert sw.status_code == 200

    # Release the old write. It must be rejected as workspace_changed.
    server.release(token)
    t.join(timeout=15)
    r = out["r"]
    assert r.status_code == 409, r.text
    assert r.json()["error"]["code"] == "workspace_changed"

    # And it must not have landed in the new workspace.
    assert c.get("/v1/tenants/acme/notes/late").status_code == 404
    # Nor in the old (retired) workspace.
    import sqlite3

    old = sqlite3.connect(f"{server.data_dir}/tenants/acme/ws-1.db")
    rows = old.execute("select * from notes where note_id='late'").fetchall()
    old.close()
    assert rows == []


def test_committed_old_write_survives_switch(server):
    """A write that commits before the switch is allowed to succeed and stays
    in the retired workspace (not merged into the new one)."""
    c = server.client()
    sid = _setup_snapshot(c)

    # Commit a fresh edit on gen 1 normally.
    r = c.post("/v1/tenants/acme/notes", json={"note_id": "before", "body": "committed"})
    assert r.status_code == 201

    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch")

    assert c.get("/v1/tenants/acme/notes/before").status_code == 404
    import sqlite3

    old = sqlite3.connect(f"{server.data_dir}/tenants/acme/ws-1.db")
    assert old.execute("select body from notes where note_id='before'").fetchone()[0] == "committed"
    old.close()


def test_streaming_reader_finishes_then_reclaim(server):
    c = server.client()
    sid = _setup_snapshot(c)

    # Begin a streaming read on gen 1 and pause it mid-stream.
    chunks = {}
    started = threading.Event()

    def do_read():
        with c.stream(
            "GET", "/v1/tenants/acme/notes/n1?stream=1&pause=read_mid_stream"
        ) as resp:
            chunks["status"] = resp.status_code
            chunks["gen"] = resp.headers.get("x-workspace-gen")
            started.set()
            chunks["body"] = b"".join(resp.iter_bytes())

    t = threading.Thread(target=do_read)
    t.start()
    token = server.wait_for_pause("read_mid_stream", tenant="acme")
    started.wait(timeout=5)

    # Switch while the reader is mid-stream.
    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    assert prep["status"] == "prepared"
    sw = c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch")
    assert sw.status_code == 200

    # Try to reclaim the now-retired gen 1 while the reader is still streaming.
    rc = c.post("/v1/tenants/acme/workspaces/1/reclaim")
    assert rc.status_code == 409, rc.text
    assert rc.json()["error"]["code"] == "workspace_in_use"

    # Release, the reader finishes reading the *original* snapshot.
    server.release(token)
    t.join(timeout=15)
    assert chunks["status"] == 200
    assert chunks["gen"] == "1"
    import json

    body = json.loads(chunks["body"])
    assert body["note"]["body"] == "v1"  # original content, not the new gen
    assert body["workspace_gen"] == 1

    # Now reclamation succeeds.
    rc = c.post("/v1/tenants/acme/workspaces/1/reclaim")
    assert rc.status_code == 200, rc.text
    assert rc.json()["status"] == "reclaimed"
    import os

    assert not os.path.exists(f"{server.data_dir}/tenants/acme/ws-1.db")
    # New workspace unaffected.
    assert c.get("/v1/tenants/acme/notes/n1").json()["workspace_gen"] == 2


def test_unstarted_old_read_rejected_after_switch(server):
    c = server.client()
    sid = _setup_snapshot(c)

    out = {}

    def do_read():
        # Paused after admission but before any byte is emitted.
        out["r"] = c.get("/v1/tenants/acme/notes/n1?stream=1&pause=read_before_stream")

    t = threading.Thread(target=do_read)
    t.start()
    token = server.wait_for_pause("read_before_stream", tenant="acme")

    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch")

    server.release(token)
    t.join(timeout=15)
    r = out["r"]
    assert r.status_code == 409, r.text
    assert r.json()["error"]["code"] == "workspace_changed"
    assert r.json()["error"]["admitted_gen"] == 1
    assert r.json()["error"]["current_gen"] == 2


def test_plain_read_after_switch_sees_new(server):
    c = server.client()
    sid = _setup_snapshot(c)
    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch")
    r = c.get("/v1/tenants/acme/notes/n2")
    assert r.status_code == 200
    assert r.headers["x-workspace-gen"] == "2"


def test_admitted_read_then_switch_then_reclaim_is_rejected_not_500(server):
    """A read admitted on gen 1, delayed before it starts output, whose gen 1 is
    switched away and reclaimed, must be rejected with a clear retry error -- not
    a 404 from a deleted file and not a 500."""
    c = server.client()
    sid = _setup_snapshot(c)
    out = {}

    def do_read():
        out["r"] = c.get("/v1/tenants/acme/notes/n1?stream=1&pause=read_before_stream")

    t = threading.Thread(target=do_read)
    t.start()
    token = server.wait_for_pause("read_before_stream", tenant="acme")

    # Switch and reclaim the old generation while the read waits to start.
    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch")
    rc = c.post("/v1/tenants/acme/workspaces/1/reclaim")
    assert rc.status_code == 200, rc.text

    server.release(token)
    t.join(timeout=15)
    r = out["r"]
    assert r.status_code == 409, r.text
    assert r.json()["error"]["code"] == "workspace_changed"


def test_retried_unfinished_old_read_rejected_after_switch(server):
    """A read that was admitted but never completed, retried with the same
    request id after a switch, must be rejected -- not served from the old
    generation and not re-routed into the new one."""
    c = server.client()
    sid = _setup_snapshot(c)
    rid_read = "read-rid-old"

    # Admit a read and abandon it before it produces output (simulate a dropped
    # request by pausing then... we instead use a request that we know is
    # accepted without committing: admit via a paused stream then switch).
    out = {}

    def do_read():
        out["r"] = c.get(
            "/v1/tenants/acme/notes/n1?stream=1&pause=read_before_stream",
            headers={"x-request-id": rid_read},
        )

    t = threading.Thread(target=do_read)
    t.start()
    token = server.wait_for_pause("read_before_stream", tenant="acme")
    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch")
    server.release(token)
    t.join(timeout=15)
    assert out["r"].status_code == 409

    # Retrying the same id must not now serve gen-1 or gen-2 content as if fine.
    r = c.get("/v1/tenants/acme/notes/n1", headers={"x-request-id": rid_read})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "workspace_changed"
