"""Snapshot integrity, corruption and cross-tenant rejection; reclamation rules."""

from __future__ import annotations

import json
import os
import sqlite3

import httpx


def _snapshot(c, tenant="acme"):
    c.post(f"/v1/tenants/{tenant}/notes", json={"note_id": "n1", "body": "v1"})
    c.post(f"/v1/tenants/{tenant}/notes", json={"note_id": "n2", "body": "v2"})
    r = c.post(f"/v1/tenants/{tenant}/snapshots", json={})
    assert r.status_code == 201
    return r.json()["snapshot_id"]


def _snap_dir(server, sid):
    return os.path.join(server.data_dir, "snapshots", sid)


def test_manifest_covers_every_note(server):
    c = server.client()
    sid = _snapshot(c)
    with open(os.path.join(_snap_dir(server, sid), "manifest.json")) as f:
        m = json.load(f)
    assert m["note_count"] == 2
    for entry in m["notes"]:
        path = os.path.join(_snap_dir(server, sid), entry["file"])
        raw = open(path, "rb").read()
        assert len(raw) == entry["length"]
        import hashlib

        assert hashlib.sha256(raw).hexdigest() == entry["sha256"]


def test_corrupt_snapshot_rejected(server):
    c = server.client()
    sid = _snapshot(c)
    # Flip a byte in one note file -> length/hash mismatch.
    notes_dir = os.path.join(_snap_dir(server, sid), "notes")
    victim = os.path.join(notes_dir, sorted(os.listdir(notes_dir))[0])
    raw = bytearray(open(victim, "rb").read())
    raw[-2] ^= 0x01
    open(victim, "wb").write(bytes(raw))

    r = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid})
    assert r.status_code == 422, r.text
    assert r.json()["error"]["code"] == "snapshot_invalid"
    # No candidate workspace was created and the tenant is still on gen 1.
    assert c.get("/v1/tenants/acme").json()["current_gen"] == 1


def test_truncated_snapshot_rejected(server):
    c = server.client()
    sid = _snapshot(c)
    notes_dir = os.path.join(_snap_dir(server, sid), "notes")
    victim = os.path.join(notes_dir, sorted(os.listdir(notes_dir))[0])
    open(victim, "wb").write(b"{}")  # wrong length
    r = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid})
    assert r.status_code == 422
    assert "length" in r.json()["error"]["detail"]


def test_tampered_manifest_rejected(server):
    c = server.client()
    sid = _snapshot(c)
    mpath = os.path.join(_snap_dir(server, sid), "manifest.json")
    m = json.load(open(mpath))
    m["source_gen"] = 999  # change body without updating content hash
    open(mpath, "w").write(json.dumps(m))
    r = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid})
    assert r.status_code == 422
    assert "manifest" in r.json()["error"]["detail"]


def test_other_tenant_snapshot_rejected(server):
    c = server.client()
    sid = _snapshot(c, tenant="alice")  # snapshot owned by alice
    # bob tries to restore alice's snapshot
    c.post("/v1/tenants/bob/notes", json={"note_id": "b1", "body": "b"})
    r = c.post("/v1/tenants/bob/restores", json={"snapshot_id": sid})
    assert r.status_code == 422, r.text
    assert r.json()["error"]["code"] == "snapshot_invalid"
    assert "different tenant" in r.json()["error"]["detail"]
    assert c.get("/v1/tenants/bob").json()["current_gen"] == 1


def test_discard_prepared_candidate(server):
    c = server.client()
    sid = _snapshot(c)
    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    rid = prep["restore_id"]
    cand_gen = prep["candidate_gen"]
    cand_file = f"{server.data_dir}/tenants/acme/ws-{cand_gen}.db"
    assert os.path.exists(cand_file)
    d = c.delete(f"/v1/tenants/acme/restores/{rid}")
    assert d.status_code == 200, d.text
    assert d.json()["status"] == "discarded"
    assert not os.path.exists(cand_file)
    # still on the old generation, and switch now fails
    assert c.get("/v1/tenants/acme").json()["current_gen"] == 1
    sw = c.post(f"/v1/tenants/acme/restores/{rid}/switch")
    assert sw.status_code == 409


def test_candidate_cannot_be_reclaimed_while_restore_active(server):
    c = server.client()
    sid = _snapshot(c)
    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    cand_gen = prep["candidate_gen"]
    r = c.post(f"/v1/tenants/acme/workspaces/{cand_gen}/reclaim")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "workspace_candidate"


def test_snapshot_reclaim_blocked_while_restore_uses_it(server):
    c = server.client()
    sid = _snapshot(c)
    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    r = c.delete(f"/v1/tenants/acme/snapshots/{sid}")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "snapshot_in_use"
    # after discarding the restore the snapshot can be reclaimed
    c.delete(f"/v1/tenants/acme/restores/{prep['restore_id']}")
    r = c.delete(f"/v1/tenants/acme/snapshots/{sid}")
    assert r.status_code == 200
    assert not os.path.exists(_snap_dir(server, sid))


def test_current_workspace_cannot_be_reclaimed(server):
    c = server.client()
    c.post("/v1/tenants/acme/notes", json={"note_id": "n1", "body": "x"})
    r = c.post("/v1/tenants/acme/workspaces/1/reclaim")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "workspace_current"


def test_retired_workspace_reclaim(server):
    c = server.client()
    sid = _snapshot(c)
    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch")
    old = f"{server.data_dir}/tenants/acme/ws-1.db"
    assert os.path.exists(old)
    r = c.post("/v1/tenants/acme/workspaces/1/reclaim")
    assert r.status_code == 200, r.text
    assert not os.path.exists(old)
    # idempotent
    r = c.post("/v1/tenants/acme/workspaces/1/reclaim")
    assert r.status_code == 200 and r.json()["already"] is True
