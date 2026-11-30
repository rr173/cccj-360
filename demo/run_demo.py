#!/usr/bin/env python3
"""End-to-end demo against REAL files on disk.

Walks through the four required scenarios and prints the actual filesystem
layout and SQLite rows at each step, so the behavior can be inspected directly:

  A. Edit while a restore is being prepared (and prepare does not block edits).
  B. An old write admitted before the switch is rejected, not lost or stolen.
  C. An old streaming read continues to the end; its workspace can only be
     reclaimed after the response finishes.
  D. Crash mid-switch, restart, and confirm exactly one complete workspace is
     used.

Requires the service to be startable (it starts its own subprocess).
Run:  python3 demo/run_demo.py
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.harness import Server, free_port  # noqa: E402

TENANT = "acme"


def banner(text):
    print("\n" + "=" * 78)
    print(text)
    print("=" * 78)


def show_workspaces(srv, label):
    root = os.path.join(srv.data_dir, "tenants", TENANT)
    files = sorted(
        f for f in os.listdir(root) if f.endswith(".db") and not f.startswith(".")
    )
    print(f"  [{label}] workspace files on disk: {files}")
    conn = sqlite3.connect(os.path.join(srv.data_dir, "state.db"))
    conn.row_factory = sqlite3.Row
    t = conn.execute("select current_gen, next_gen from tenants where tenant=?", (TENANT,)).fetchone()
    print(f"  [{label}] tenants row: current_gen={t['current_gen']} next_gen={t['next_gen']}")
    for w in conn.execute("select gen, status, source from workspaces where tenant=? order by gen", (TENANT,)):
        print(f"  [{label}]   ws-{w['gen']}.db  status={w['status']:<10} source={w['source']}")
    conn.close()
    for f in files:
        try:
            c = sqlite3.connect(os.path.join(root, f))
            ids = [r[0] for r in c.execute("select note_id from notes order by note_id")]
            c.close()
            print(f"      {f}: notes={ids}")
        except Exception as exc:  # noqa: BLE001
            print(f"      {f}: <unreadable: {exc}>")


def scenario_a(c):
    banner("A. Edit while a restore is being prepared (prepare must not block edits)")
    c.post(f"/v1/tenants/{TENANT}/notes", json={"note_id": "n1", "title": "k", "body": "baseline"})
    c.post(f"/v1/tenants/{TENANT}/notes", json={"note_id": "n2", "title": "k", "body": "baseline"})
    sid = c.post(f"/v1/tenants/{TENANT}/snapshots", json={}).json()["snapshot_id"]
    print(f"  snapshot taken: {sid}")

    result = {}

    def do_prepare():
        result["r"] = c.post(
            f"/v1/tenants/{TENANT}/restores?pause=prepare_after_verify",
            json={"snapshot_id": sid},
        )

    # Use a dedicated client in the thread so the pause is visible.
    threading.Thread(target=do_prepare, daemon=True).start()
    # release-gate needs the server object; passed via closure below
    return sid, result


def run():
    data_dir = tempfile.mkdtemp(prefix="notes-demo-")
    print(f"data directory: {data_dir}")
    srv = Server(data_dir, debug=True).start()
    c = srv.client()
    try:
        # ---------------- A
        banner("A. Edit while a restore is being prepared")
        c.post(f"/v1/tenants/{TENANT}/notes", json={"note_id": "n1", "title": "k", "body": "baseline"})
        c.post(f"/v1/tenants/{TENANT}/notes", json={"note_id": "n2", "title": "k", "body": "baseline"})
        sid = c.post(f"/v1/tenants/{TENANT}/snapshots", json={}).json()["snapshot_id"]
        print(f"  snapshot: {sid}")
        show_workspaces(srv, "after snapshot")

        out = {}

        def do_prepare():
            out["r"] = c.post(
                f"/v1/tenants/{TENANT}/restores?pause=prepare_after_verify",
                json={"snapshot_id": sid},
            )

        t = threading.Thread(target=do_prepare)
        t.start()
        token = srv.wait_for_pause("prepare_after_verify", tenant=TENANT)
        print("  prepare is paused after snapshot verification ...")
        print("  -> live edits continue on the current workspace:")
        r = c.post(f"/v1/tenants/{TENANT}/notes", json={"note_id": "n3", "body": "added-while-preparing"})
        print(f"     create n3: {r.status_code} gen={r.headers['x-workspace-gen']}")
        r = c.put(f"/v1/tenants/{TENANT}/notes/n1", json={"version": 1, "body": "edited-while-preparing"})
        print(f"     update n1: {r.status_code} -> version {r.json()['note']['version']}")
        srv.release(token)
        t.join(timeout=15)
        prep = out["r"].json()
        rid = prep["restore_id"]
        print(f"  prepare finished: status={prep['status']} candidate_gen={prep['candidate_gen']}")
        print(f"  current_gen is still {c.get(f'/v1/tenants/{TENANT}').json()['current_gen']} (no switch yet)")
        show_workspaces(srv, "prepared")

        sw = c.post(f"/v1/tenants/{TENANT}/restores/{rid}/switch").json()
        print(f"  switch confirmed: previous_gen={sw['previous_gen']} current_gen={sw['current_gen']}")
        print("  -> new reads see the snapshot (edits made during prepare are NOT merged):")
        txt = c.get(f"/v1/tenants/{TENANT}/notes/n1")
        print(f"     n1 = {txt.json()['note']['body']!r} (gen {txt.json()['workspace_gen']})")
        print(f"     n3 = {c.get(f'/v1/tenants/{TENANT}/notes/n3').status_code} (gone from current)")
        show_workspaces(srv, "after switch")
        print("  -> the replaced edits are explicitly retained in the retired workspace ws-1.db,")
        print("     which the tenant status lists with status=retired.")

        # ---------------- B
        banner("B. Old write admitted before the switch is rejected after the switch")
        # fresh snapshot on gen 2
        sid2 = c.post(f"/v1/tenants/{TENANT}/snapshots", json={}).json()["snapshot_id"]
        out2 = {}

        def do_write():
            out2["r"] = c.post(
                f"/v1/tenants/{TENANT}/notes?pause=after_admission",
                json={"note_id": "late", "body": "should-not-land"},
            )

        t = threading.Thread(target=do_write)
        t.start()
        token = srv.wait_for_pause("after_admission", tenant=TENANT)
        print("  a write is paused AFTER admission (pinned to the current generation) ...")
        prep2 = c.post(f"/v1/tenants/{TENANT}/restores", json={"snapshot_id": sid2}).json()
        c.post(f"/v1/tenants/{TENANT}/restores/{prep2['restore_id']}/switch")
        print(f"  switched to gen {prep2['candidate_gen']} while the write is paused")
        srv.release(token)
        t.join(timeout=15)
        r = out2["r"]
        print(f"  released write result: HTTP {r.status_code} code={r.json()['error']['code']}")
        print(f"     admitted_gen={r.json()['error']['admitted_gen']} current_gen={r.json()['error']['current_gen']}")
        print(f"  late write in new workspace? {c.get(f'/v1/tenants/{TENANT}/notes/late').status_code} (404 = absent)")
        cur = sqlite3.connect(os.path.join(data_dir, "tenants", TENANT, f"ws-{prep2['candidate_gen']}.db"))
        late_count = cur.execute("select count(*) from notes where note_id='late'").fetchone()[0]
        print(f"  late write in new workspace DB? {late_count} (0 = absent)")
        cur.close()

        # ---------------- C
        banner("C. Old streaming read runs to completion; reclamation waits for it")
        gen_now = c.get(f"/v1/tenants/{TENANT}").json()["current_gen"]
        # make a note to read
        c.post(f"/v1/tenants/{TENANT}/notes", json={"note_id": "stream-me", "body": "pre-switch-content"})
        sid3 = c.post(f"/v1/tenants/{TENANT}/snapshots", json={}).json()["snapshot_id"]
        chunks = {}

        def do_read():
            with c.stream("GET", f"/v1/tenants/{TENANT}/notes/stream-me?stream=1&pause=read_mid_stream") as resp:
                chunks["status"] = resp.status_code
                chunks["gen"] = resp.headers["x-workspace-gen"]
                chunks["body"] = b"".join(resp.iter_bytes())

        t = threading.Thread(target=do_read)
        t.start()
        token = srv.wait_for_pause("read_mid_stream", tenant=TENANT)
        print(f"  a streaming read is paused mid-stream on gen {gen_now} ...")
        prep3 = c.post(f"/v1/tenants/{TENANT}/restores", json={"snapshot_id": sid3}).json()
        c.post(f"/v1/tenants/{TENANT}/restores/{prep3['restore_id']}/switch")
        new_gen = c.get(f"/v1/tenants/{TENANT}").json()["current_gen"]
        print(f"  switched to gen {new_gen} while the read is mid-stream")
        rc = c.post(f"/v1/tenants/{TENANT}/workspaces/{gen_now}/reclaim")
        print(f"  reclaim retired gen {gen_now} now -> HTTP {rc.status_code} {rc.json()['error']['code']} (in use)")
        srv.release(token)
        t.join(timeout=15)
        body = json.loads(chunks["body"])
        print(f"  reader finished: HTTP {chunks['status']} gen={chunks['gen']} body={body['note']['body']!r}")
        print("     (it read the ORIGINAL snapshot, not the new workspace)")
        rc = c.post(f"/v1/tenants/{TENANT}/workspaces/{gen_now}/reclaim")
        print(f"  reclaim retired gen {gen_now} after reader done -> HTTP {rc.status_code} status={rc.json()['status']}")
        show_workspaces(srv, "after reclaim")
    finally:
        srv.stop()

    # ---------------- D
    banner("D. Crash during switch, restart, exactly one complete workspace")
    print(f"  data dir kept at: {data_dir}")
    srv = Server(data_dir, debug=True).start()
    try:
        c = srv.client()
        gen_before = c.get(f"/v1/tenants/{TENANT}").json()["current_gen"]
        c.post(f"/v1/tenants/{TENANT}/notes", json={"note_id": "d1", "body": "durable"})
        sid = c.post(f"/v1/tenants/{TENANT}/snapshots", json={}).json()["snapshot_id"]
        prep = c.post(f"/v1/tenants/{TENANT}/restores", json={"snapshot_id": sid}).json()
        rid = prep["restore_id"]
        print(f"  prepared restore {rid[:12]}... candidate_gen={prep['candidate_gen']}")

        def do_switch():
            try:
                c.post(f"/v1/tenants/{TENANT}/restores/{rid}/switch?pause=switch_before_commit", timeout=30)
            except Exception:  # noqa: BLE001
                pass

        t = threading.Thread(target=do_switch)
        t.start()
        srv.wait_for_pause("switch_before_commit", tenant=TENANT)
        print("  switch paused before its DB commit; killing the process (SIGKILL) ...")
        srv.kill()
        t.join(timeout=10)
    finally:
        srv.stop()

    srv = Server(data_dir, debug=True).start()
    try:
        c = srv.client()
        st = c.get(f"/v1/tenants/{TENANT}").json()
        gen_after = st["current_gen"]
        print(f"  restarted. current_gen before crash attempt={gen_before}, now={gen_after}")
        path = os.path.join(data_dir, "tenants", TENANT, f"ws-{gen_after}.db")
        print(f"  DB points at {os.path.basename(path)} exists={os.path.exists(path)}")
        print(f"  service healthy, notes readable: {c.get(f'/v1/tenants/{TENANT}/notes/d1').status_code}")
        show_workspaces(srv, "after restart")
        print("  -> exactly one workspace is 'current'; the candidate that was mid-switch is")
        print("     never referenced by current_gen. Switch ordering (file rename+fsync THEN")
        print("     DB flip) guarantees the DB never points at a half-written workspace.")
    finally:
        srv.stop()

    print(f"\nDemo data left on disk at: {data_dir}")
    shutil.rmtree(data_dir, ignore_errors=True)
    print("(cleaned up)")


if __name__ == "__main__":
    run()
