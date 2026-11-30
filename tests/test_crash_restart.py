"""Crash / restart durability.

* Killing the process while a switch is paused before its DB commit must leave
  exactly one complete workspace as current (the old one), and a subsequent
  restart must serve that workspace.
* Killing the process after the switch commit must leave exactly the new
  workspace as current, with the retired old one intact.
* Killing a prepare mid-flight leaves the tenant on the old generation and the
  half-built candidate can never be switched.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time

import httpx
import pytest

from harness import Server


def _notes(c, tenant="acme"):
    c.post(f"/v1/tenants/{tenant}/notes", json={"note_id": "n1", "body": "old-body"})
    r = c.post(f"/v1/tenants/{tenant}/snapshots", json={})
    return r.json()["snapshot_id"]


def _candidate_files(server):
    d = os.path.join(server.data_dir, "tenants", "acme")
    return sorted(f for f in os.listdir(d) if f.endswith(".db"))


def _current_gen_from_db(server):
    conn = sqlite3.connect(os.path.join(server.data_dir, "state.db"))
    try:
        return conn.execute("select current_gen from tenants where tenant='acme'").fetchone()[0]
    finally:
        conn.close()


def test_kill_before_switch_commit_keeps_old(data_dir):
    srv = Server(data_dir, debug=True).start()
    try:
        c = srv.client()
        sid = _notes(c)
        prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
        assert prep["status"] == "prepared"
        rid = prep["restore_id"]
        cand_gen = prep["candidate_gen"]

        # Pause the switch inside the transaction, before commit, then kill.
        result = {}

        def do_switch():
            try:
                result["r"] = c.post(
                    f"/v1/tenants/acme/restores/{rid}/switch?pause=switch_before_commit",
                    timeout=30,
                )
            except Exception as exc:  # noqa: BLE001
                result["e"] = exc

        t = threading.Thread(target=do_switch)
        t.start()
        srv.wait_for_pause("switch_before_commit", tenant="acme")
        # DB still points at gen 1 at this moment.
        assert _current_gen_from_db(srv) == 1
        srv.kill()
        t.join(timeout=10)
    finally:
        srv.stop()

    # Restart against the same data dir.
    srv2 = Server(data_dir, debug=True).start()
    try:
        c2 = srv2.client()
        st = c2.get("/v1/tenants/acme").json()
        assert st["current_gen"] == 1, st
        # Old content served, new note absent.
        assert c2.get("/v1/tenants/acme/notes/n1").json()["note"]["body"] == "old-body"
        # The prepared candidate exists on disk but is NOT current.
        gens = {w["gen"]: w["status"] for w in st["workspaces"]}
        assert gens[1] == "current"
        assert gens[cand_gen] in ("candidate", "discarded")
        # Switching the prepared candidate is still possible and consistent.
        sw = c2.post(f"/v1/tenants/acme/restores/{rid}/switch")
        assert sw.status_code == 200, sw.text
        assert c2.get("/v1/tenants/acme").json()["current_gen"] == cand_gen
    finally:
        srv2.stop()


def test_kill_after_switch_commit_keeps_new(data_dir):
    srv = Server(data_dir, debug=True).start()
    try:
        c = srv.client()
        sid = _notes(c)
        prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
        rid = prep["restore_id"]
        cand_gen = prep["candidate_gen"]

        def do_switch():
            try:
                c.post(
                    f"/v1/tenants/acme/restores/{rid}/switch?pause=switch_after_commit",
                    timeout=30,
                )
            except Exception:  # noqa: BLE001
                pass

        t = threading.Thread(target=do_switch)
        t.start()
        srv.wait_for_pause("switch_after_commit", tenant="acme")
        # Commit has happened.
        assert _current_gen_from_db(srv) == cand_gen
        srv.kill()
        t.join(timeout=10)
    finally:
        srv.stop()

    srv2 = Server(data_dir, debug=True).start()
    try:
        c2 = srv2.client()
        st = c2.get("/v1/tenants/acme").json()
        assert st["current_gen"] == cand_gen
        assert c2.get("/v1/tenants/acme/notes/n1").status_code == 200
        # Retired old workspace still exists and is intact.
        gens = {w["gen"]: w["status"] for w in st["workspaces"]}
        assert gens[1] == "retired"
        old = sqlite3.connect(f"{data_dir}/tenants/acme/ws-1.db")
        assert old.execute("select body from notes where note_id='n1'").fetchone()[0] == "old-body"
        old.close()
        # Idempotent re-send of the switch after restart.
        sw = c2.post(f"/v1/tenants/acme/restores/{rid}/switch")
        assert sw.status_code == 200
        assert sw.json()["status"] == "switched"
    finally:
        srv2.stop()


def test_kill_during_prepare_leaves_old(data_dir):
    srv = Server(data_dir, debug=True).start()
    try:
        c = srv.client()
        sid = _notes(c)

        def do_prepare():
            try:
                c.post(
                    f"/v1/tenants/acme/restores?pause=prepare_before_publish",
                    json={"snapshot_id": sid},
                    timeout=30,
                )
            except Exception:  # noqa: BLE001
                pass

        t = threading.Thread(target=do_prepare)
        t.start()
        srv.wait_for_pause("prepare_before_publish", tenant="acme")
        srv.kill()
        t.join(timeout=10)
    finally:
        srv.stop()

    srv2 = Server(data_dir, debug=True).start()
    try:
        c2 = srv2.client()
        st = c2.get("/v1/tenants/acme").json()
        assert st["current_gen"] == 1
        assert c2.get("/v1/tenants/acme/notes/n1").json()["note"]["body"] == "old-body"
        # No half-built candidate remains as a switchable workspace.
        statuses = [w["status"] for w in st["workspaces"]]
        assert "preparing" not in statuses
        # Every existing workspace DB is complete/valid.
        for f in _candidate_files(srv2):
            if f.startswith("."):
                continue  # building artifact should have been cleaned up
            conn = sqlite3.connect(os.path.join(srv2.data_dir, "tenants", "acme", f))
            conn.execute("select count(*) from notes").fetchone()
            conn.close()
    finally:
        srv2.stop()


def test_stale_streaming_reader_abandoned_after_crash(data_dir):
    """A reader killed mid-stream must not permanently pin reclamation."""
    srv = Server(data_dir, debug=True).start()
    try:
        c = srv.client()
        sid = _notes(c)
        prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
        reader = {}

        def do_read():
            try:
                with c.stream("GET", "/v1/tenants/acme/notes/n1?stream=1&pause=read_mid_stream") as resp:
                    reader["status"] = resp.status_code
                    reader["body"] = b"".join(resp.iter_bytes())
            except Exception:  # noqa: BLE001
                pass

        t = threading.Thread(target=do_read)
        t.start()
        srv.wait_for_pause("read_mid_stream", tenant="acme")
        # Switch while reader is mid-stream, in the same process.
        c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch")
        # reclaim is blocked while reader alive
        assert c.post("/v1/tenants/acme/workspaces/1/reclaim").status_code == 409
        srv.kill()
        t.join(timeout=10)
    finally:
        srv.stop()

    srv2 = Server(data_dir, debug=True).start()
    try:
        c2 = srv2.client()
        # After restart the abandoned streaming row no longer pins gen 1.
        r = c2.post("/v1/tenants/acme/workspaces/1/reclaim")
        assert r.status_code == 200, r.text
        assert r.json()["status"] == "reclaimed"
    finally:
        srv2.stop()


def test_kill_during_file_landing_leaves_old(data_dir):
    """Kill the process between writing the candidate file and renaming it into
    place.  The control DB never pointed at it; after restart the tenant is on
    the old workspace and the partial ``.building-`` file is gone."""
    srv = Server(data_dir, debug=True).start()
    try:
        c = srv.client()
        sid = _notes(c)

        def do_prepare():
            try:
                c.post(
                    f"/v1/tenants/acme/restores?pause=materialize_before_rename",
                    json={"snapshot_id": sid},
                    timeout=30,
                )
            except Exception:  # noqa: BLE001
                pass

        t = threading.Thread(target=do_prepare)
        t.start()
        srv.wait_for_pause("materialize_before_rename", tenant="acme")
        # A .building- artifact exists now but is not a workspace file.
        d = os.path.join(data_dir, "tenants", "acme")
        assert any(f.startswith(".building-") for f in os.listdir(d))
        srv.kill()
        t.join(timeout=10)
    finally:
        srv.stop()

    srv2 = Server(data_dir, debug=True).start()
    try:
        c2 = srv2.client()
        st = c2.get("/v1/tenants/acme").json()
        assert st["current_gen"] == 1
        assert c2.get("/v1/tenants/acme/notes/n1").json()["note"]["body"] == "old-body"
        d = os.path.join(data_dir, "tenants", "acme")
        # startup cleanup removed the half-written artifact
        assert not any(f.startswith(".building-") for f in os.listdir(d))
        # The current workspace DB is complete.
        conn = sqlite3.connect(os.path.join(d, "ws-1.db"))
        conn.execute("select count(*) from notes").fetchone()
        conn.close()
    finally:
        srv2.stop()


def test_prepared_restore_survives_restart(data_dir):
    """A fully prepared restore that was not switched must still be switchable
    after a clean-ish crash/restart, and its candidate file is complete."""
    srv = Server(data_dir, debug=True).start()
    try:
        c = srv.client()
        sid = _notes(c)
        prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
        assert prep["status"] == "prepared"
        rid = prep["restore_id"]
        cand_gen = prep["candidate_gen"]
        srv.kill()
    finally:
        srv.stop()

    srv2 = Server(data_dir, debug=True).start()
    try:
        c2 = srv2.client()
        # Candidate is intact and the restore is still prepared.
        import sqlite3 as s3

        conn = s3.connect(f"{data_dir}/tenants/acme/ws-{cand_gen}.db")
        count = conn.execute("select count(*) from notes").fetchone()[0]
        conn.close()
        assert count == prep["note_count"] == 1
        st = c2.get(f"/v1/tenants/acme/restores/{rid}").json()
        assert st["status"] == "prepared"
        sw = c2.post(f"/v1/tenants/acme/restores/{rid}/switch")
        assert sw.status_code == 200, sw.text
        assert sw.json()["current_gen"] == cand_gen
    finally:
        srv2.stop()


def test_only_one_complete_workspace_after_crash_loop(data_dir):
    """Repeated crash/restart never leaves the DB pointing at a missing file."""
    for _ in range(3):
        srv = Server(data_dir, debug=True).start()
        try:
            c = srv.client()
            c.post("/v1/tenants/acme/notes", json={"note_id": "n1", "body": "x"})
            sid = c.post("/v1/tenants/acme/snapshots", json={}).json()["snapshot_id"]
            prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
            if prep.get("status") == "prepared":
                c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch")
            srv.kill()
        finally:
            srv.stop()
        srv2 = Server(data_dir, debug=True).start()
        try:
            c2 = srv2.client()
            gen = c2.get("/v1/tenants/acme").json()["current_gen"]
            path = os.path.join(data_dir, "tenants", "acme", f"ws-{gen}.db")
            assert os.path.exists(path)
            assert c2.get("/v1/tenants/acme/notes/n1").status_code == 200
        finally:
            srv2.stop()
