#!/usr/bin/env python3
"""End-to-end demo of attachments, quota and snapshot retention.

Uses a REAL server subprocess and real files on disk, and walks through:

  1. declare -> quota reserved before bytes -> stream -> verify -> attach ->
     download, with identical content counted once;
  2. a snapshot retaining a blob after it is removed from the live note, and
     how that shows up in the tenant's available quota;
  3. parallel uploads racing for a small quota: exactly as many fit as the
     limit allows, the total never exceeds it;
  4. an interrupted upload retried on the same credential;
  5. reclamation returning bytes to the available quota once every retention
     source is gone.

Run:  python3 demo/run_attachment_demo.py
"""

from __future__ import annotations

import hashlib
import os
import sqlite3
import sys
import tempfile
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.harness import Server  # noqa: E402
import httpx  # noqa: E402

TENANT = "acme"
QUOTA = 1000


def banner(text):
    print("\n" + "=" * 78)
    print(text)
    print("=" * 78)


def data(n: int, seed: int = 0) -> bytes:
    return bytes((i * 7 + seed) % 251 for i in range(n))


def digest(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def show_quota(c, label):
    q = c.get(f"/v1/tenants/{TENANT}/quota").json()
    print(
        f"  [{label}] quota={q['quota_bytes']} used={q['used_bytes']} "
        f"available={q['available_bytes']} blobs={q['retained_blobs']} "
        f"open_uploads={q['open_uploads']}"
    )
    return q


def show_blobs(data_dir):
    root = os.path.join(data_dir, "attachments", TENANT)
    if not os.path.isdir(root):
        print("  (no attachment store yet)")
        return
    for dp, _, names in os.walk(root):
        for name in names:
            if not name.startswith("."):
                p = os.path.join(dp, name)
                print(f"      blob {name[:12]}...  {os.path.getsize(p)} bytes  ({p})")


def run():
    data_dir = tempfile.mkdtemp(prefix="notes-att-demo-")
    print(f"data directory: {data_dir}")
    srv = Server(
        data_dir,
        debug=True,
        extra_env={"NOTES_TENANT_QUOTA_BYTES": str(QUOTA), "NOTES_UPLOAD_TTL_SECONDS": "600"},
    ).start()
    c = srv.client()
    try:
        # ------------------------------------------------- 1. upload + verify
        banner("1. Declare reserves quota before any byte; verification gates the blob")
        show_quota(c, "start")
        blob = data(220)
        r = c.post(
            f"/v1/tenants/{TENANT}/uploads",
            json={"upload_id": "doc-1", "size_bytes": len(blob), "sha256": digest(blob)},
        )
        cred = r.json()
        print(f"  credential issued: status={cred['status']} expires_in={cred['expires_in']:.0f}s")
        show_quota(c, "after declare (bytes not yet sent)")

        # bad content first: nothing is published, credential stays retryable
        bad = c.put(f"/v1/tenants/{TENANT}/uploads/doc-1/content", content=b"!" * len(blob))
        print(f"  wrong bytes -> HTTP {bad.status_code} {bad.json()['error']['code']} (retryable)")
        print("  upload still:", c.get(f"/v1/tenants/{TENANT}/uploads/doc-1").json()["status"])
        good = c.put(f"/v1/tenants/{TENANT}/uploads/doc-1/content", content=blob)
        print("  correct bytes ->", good.json()["status"])

        # identical content through a second credential: still one blob/one charge
        c.post(
            f"/v1/tenants/{TENANT}/uploads",
            json={"upload_id": "doc-1-dup", "size_bytes": len(blob), "sha256": digest(blob)},
        )
        c.put(f"/v1/tenants/{TENANT}/uploads/doc-1-dup/content", content=blob)
        q = show_quota(c, "duplicate content uploaded")
        assert q["used_bytes"] == 220 and q["retained_blobs"] == 1
        show_blobs(data_dir)

        # ------------------------------------------------- attach + download
        r = c.post(
            f"/v1/tenants/{TENANT}/notes",
            json={
                "note_id": "report",
                "body": "quarterly report",
                "attachments": [
                    {"upload_id": "doc-1", "attachment_id": "report.pdf", "filename": "report.pdf"}
                ],
            },
        )
        print("  note created with attachment:", [a["attachment_id"] for a in r.json()["note"]["attachments"]])
        dl = c.get(f"/v1/tenants/{TENANT}/notes/report/attachments/report.pdf/download")
        print(f"  download through live note: HTTP {dl.status_code} bytes_match={dl.content == blob}")

        # ----------------------------------------- 2. snapshot retention effect
        banner("2. Snapshot keeps the blob (and its quota charge) after the note drops it")
        sid = c.post(f"/v1/tenants/{TENANT}/snapshots", json={}).json()["snapshot_id"]
        print(f"  snapshot {sid} fixed the attachment association")
        # expire the credentials so only note/snapshot retention remains
        with sqlite3.connect(os.path.join(data_dir, "state.db")) as conn:
            conn.execute("UPDATE uploads SET status='expired' WHERE tenant=?", (TENANT,))
        c.put(f"/v1/tenants/{TENANT}/notes/report", json={"version": 1, "attachments": []})
        c.post(f"/v1/tenants/{TENANT}/reclaim-attachments")
        q = show_quota(c, "attachment removed from live note")
        print(f"  -> 220 bytes still billed: the retained snapshot holds them (available={q['available_bytes']})")
        print("  live download now:", c.get(
            f"/v1/tenants/{TENANT}/notes/report/attachments/report.pdf/download").status_code)

        # restore brings the original file back
        prep = c.post(f"/v1/tenants/{TENANT}/restores", json={"snapshot_id": sid}).json()
        c.post(f"/v1/tenants/{TENANT}/restores/{prep['restore_id']}/switch")
        note = c.get(f"/v1/tenants/{TENANT}/notes/report").json()["note"]
        print("  after restore, note attachments:", [a["attachment_id"] for a in note["attachments"]])
        dl = c.get(f"/v1/tenants/{TENANT}/notes/report/attachments/report.pdf/download")
        print(f"  original file downloadable again: HTTP {dl.status_code} bytes_match={dl.content == blob}")

        # delete the snapshot AND the live association -> quota returns
        c.delete(f"/v1/tenants/{TENANT}/snapshots/{sid}")
        c.put(f"/v1/tenants/{TENANT}/notes/report", json={"version": note["version"], "attachments": []})
        rec = c.post(f"/v1/tenants/{TENANT}/reclaim-attachments").json()
        print(f"  last retention source removed; reclaimed {rec['reclaimed_blobs']} blob(s)")
        show_quota(c, "after reclamation")
        show_blobs(data_dir)

        # ----------------------------------------------- 3. concurrent quota race
        banner("3. Parallel declarations grab a small quota without ever exceeding it")
        size = 250  # quota 1000 -> exactly four fit
        outcomes = []
        lock = threading.Lock()

        def worker(i):
            cc = httpx.Client(base_url=srv.base, timeout=20)
            payload = data(size, seed=i)
            r = cc.post(
                f"/v1/tenants/{TENANT}/uploads",
                json={"upload_id": f"race-{i}", "size_bytes": size, "sha256": digest(payload)},
            )
            with lock:
                outcomes.append((i, r.status_code))
            cc.close()

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        accepted = sorted(i for i, st in outcomes if st == 201)
        rejected = sorted(i for i, st in outcomes if st == 413)
        print(f"  accepted upload ids: {accepted}")
        print(f"  rejected (413 quota_exceeded) ids: {rejected}")
        q = show_quota(c, "after the race")
        assert q["used_bytes"] == QUOTA and q["available_bytes"] == 0

        # ------------------------------------------------- 4. interrupted upload
        banner("4. An interrupted upload is retried on the same credential")
        # free room first by cancelling the race reservations
        for i in range(8):
            c.post(f"/v1/tenants/{TENANT}/uploads/race-{i}/cancel")
        show_quota(c, "race reservations cancelled")
        payload = data(120, seed=42)
        c.post(
            f"/v1/tenants/{TENANT}/uploads",
            json={"upload_id": "resume-me", "size_bytes": len(payload), "sha256": digest(payload)},
        )

        def half_send():
            # A client that stalls/disconnects after half the bytes.
            cc = httpx.Client(base_url=srv.base, timeout=20)
            try:
                cc.put(
                    f"/v1/tenants/{TENANT}/uploads/resume-me/content",
                    content=payload[:60],
                )
            except Exception:
                pass
            cc.close()

        t = threading.Thread(target=half_send)
        t.start()
        t.join()
        state = c.get(f"/v1/tenants/{TENANT}/uploads/resume-me").json()["status"]
        print(f"  after a half-send/drop, credential is still: {state} (no blob published)")
        r = c.put(f"/v1/tenants/{TENANT}/uploads/resume-me/content", content=payload)
        print(f"  re-sending the full body -> HTTP {r.status_code} {r.json()['status']}")
        r = c.post(
            f"/v1/tenants/{TENANT}/notes",
            json={"note_id": "n2", "attachments": [{"upload_id": "resume-me", "attachment_id": "a2"}]},
        )
        print("  attachable after retry:", r.status_code == 201)
        show_quota(c, "end")
    finally:
        srv.stop()
    print(f"\nDemo data left at: {data_dir}")


if __name__ == "__main__":
    run()
