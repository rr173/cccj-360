"""Attachment upload, association, download, quota and retention tests.

Covers the required scenarios explicitly:

* snapshot retention's effect on available quota (test_snapshot_retains_blob...);
* concurrent quota grabbing (test_concurrent_quota_race...);
* upload interruption followed by retry (test_upload_interrupted_then_retry,
  and a real server kill/restart in test_restart_keeps_completed_upload...);
plus the full credential/declaration/idempotency/tenant-isolation contract.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time

import httpx
import pytest

from harness import Server

TENANT = "acme"


# --------------------------------------------------------------------- helpers
@pytest.fixture()
def srv(data_dir):
    server = Server(
        data_dir,
        debug=True,
        extra_env={
            "NOTES_TENANT_QUOTA_BYTES": "1000",
            "NOTES_UPLOAD_TTL_SECONDS": "300",
        },
    ).start()
    try:
        yield server
    finally:
        server.stop()


@pytest.fixture()
def short_ttl_srv(data_dir):
    server = Server(
        data_dir,
        debug=True,
        extra_env={
            "NOTES_TENANT_QUOTA_BYTES": "1000",
            "NOTES_UPLOAD_TTL_SECONDS": "1",
        },
    ).start()
    try:
        yield server
    finally:
        server.stop()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def make_data(n: int, seed: int = 0) -> bytes:
    return bytes((i + seed) % 251 for i in range(n))


def declare(c: httpx.Client, upload_id: str, data: bytes, tenant=TENANT):
    r = c.post(
        f"/v1/tenants/{tenant}/uploads",
        json={"upload_id": upload_id, "size_bytes": len(data), "sha256": sha(data)},
    )
    return r


def complete(c: httpx.Client, upload_id: str, data: bytes, tenant=TENANT):
    return c.put(f"/v1/tenants/{tenant}/uploads/{upload_id}/content", content=data)


def quota(c: httpx.Client, tenant=TENANT) -> dict:
    return c.get(f"/v1/tenants/{tenant}/quota").json()


def attach_note(c: httpx.Client, note_id: str, upload_id: str, att_id: str, tenant=TENANT):
    return c.post(
        f"/v1/tenants/{tenant}/notes",
        json={
            "note_id": note_id,
            "body": "x",
            "attachments": [
                {"upload_id": upload_id, "attachment_id": att_id, "filename": "f.bin"}
            ],
        },
    )


def expire_credentials(server: Server, tenant: str = TENANT, upload_ids=None):
    """Force credential expiry in the control DB (simulates TTL elapsing)."""
    conn = sqlite3.connect(os.path.join(server.data_dir, "state.db"))
    if upload_ids is None:
        conn.execute("UPDATE uploads SET status='expired' WHERE tenant=?", (tenant,))
    else:
        conn.executemany(
            "UPDATE uploads SET status='expired' WHERE tenant=? AND upload_id=?",
            [(tenant, u) for u in upload_ids],
        )
    conn.commit()
    conn.close()


# --------------------------------------------------------------- declarations
def test_upload_declaration_reserves_quota_before_bytes(srv):
    c = srv.client()
    data = make_data(200)
    assert quota(c)["used_bytes"] == 0
    r = declare(c, "u1", data)
    assert r.status_code == 201, r.text
    view = r.json()
    assert view["status"] == "open"
    assert view["size_bytes"] == 200
    assert view["sha256"] == sha(data)
    assert view["expires_at"] > time.time()
    assert view["expires_in"] > 0
    q = quota(c)
    assert q["used_bytes"] == 200
    assert q["available_bytes"] == 800
    assert q["open_uploads"] == 1
    assert q["reserved_by_open_uploads_bytes"] == 200


def test_quota_exceeded_is_rejected(srv):
    c = srv.client()
    big = make_data(1200)
    r = declare(c, "big", big)
    assert r.status_code == 413
    err = r.json()["error"]
    assert err["code"] == "quota_exceeded"
    assert err["quota_bytes"] == 1000
    assert err["available_bytes"] == 1000
    assert err["requested_bytes"] == 1200
    # Nothing was reserved.
    assert quota(c)["used_bytes"] == 0


def test_same_upload_id_same_declaration_reuses_credential(srv):
    c = srv.client()
    data = make_data(100)
    r1 = declare(c, "u1", data)
    r2 = declare(c, "u1", data)  # exact re-send
    assert r1.status_code == r2.status_code == 201
    assert r1.json()["upload_id"] == r2.json()["upload_id"]
    assert r1.json()["created_at"] == r2.json()["created_at"]
    # reservation counted once
    assert quota(c)["used_bytes"] == 100


def test_same_upload_id_different_declaration_rejected(srv):
    c = srv.client()
    data = make_data(100)
    declare(c, "u1", data)
    other = make_data(100, seed=7)
    r = c.post(
        f"/v1/tenants/{TENANT}/uploads",
        json={"upload_id": "u1", "size_bytes": len(other), "sha256": sha(other)},
    )
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "upload_declaration_conflict"
    # same id, different length only
    r = c.post(
        f"/v1/tenants/{TENANT}/uploads",
        json={"upload_id": "u1", "size_bytes": 101, "sha256": sha(data)},
    )
    assert r.status_code == 409
    assert quota(c)["used_bytes"] == 100


def test_same_digest_different_length_rejected_while_occupied(srv):
    c = srv.client()
    data = make_data(100)
    declare(c, "u1", data)
    r = c.post(
        f"/v1/tenants/{TENANT}/uploads",
        json={"upload_id": "u2", "size_bytes": 101, "sha256": sha(data)},
    )
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "digest_length_conflict"
    assert r.json()["error"]["existing_size_bytes"] == 100


def test_identical_content_counts_once_including_open_uploads(srv):
    c = srv.client()
    data = make_data(150)
    declare(c, "u1", data)
    declare(c, "u2", data)  # same digest, still open
    assert quota(c)["used_bytes"] == 150
    complete(c, "u1", data)
    complete(c, "u2", data)
    assert quota(c)["retained_blobs"] == 1
    assert quota(c)["used_bytes"] == 150
    # only one physical file
    blob_dir = os.path.join(srv.data_dir, "attachments", TENANT)
    files = [
        os.path.join(dp, f)
        for dp, _, names in os.walk(blob_dir)
        for f in names
        if not f.startswith(".")
    ]
    assert len(files) == 1


def test_invalid_declaration_fields(srv):
    c = srv.client()
    base = f"/v1/tenants/{TENANT}/uploads"
    assert c.post(base, json={"upload_id": "u", "size_bytes": -1, "sha256": "a" * 64}).status_code == 400
    assert c.post(base, json={"upload_id": "u", "size_bytes": 10, "sha256": "XYZ"}).status_code == 400
    assert c.post(base, json={"upload_id": "bad id", "size_bytes": 10, "sha256": "a" * 64}).status_code == 400
    assert c.post(base, json={"upload_id": "u", "size_bytes": "10", "sha256": "a" * 64}).status_code == 400
    assert quota(c)["used_bytes"] == 0


# ------------------------------------------------------------- verification
def test_verification_failure_keeps_credential_retryable(srv):
    c = srv.client()
    data = make_data(120)
    declare(c, "u1", data)
    bad = b"x" * len(data)
    r = complete(c, "u1", bad)
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "verification_failed"
    # No blob published.
    assert quota(c)["retained_blobs"] == 0
    assert c.get(f"/v1/tenants/{TENANT}/uploads/u1").json()["status"] == "open"
    # retry with correct bytes succeeds
    r = complete(c, "u1", data)
    assert r.status_code == 200
    assert r.json()["status"] == "completed"


def test_wrong_length_stream_rejected_and_retryable(srv):
    c = srv.client()
    data = make_data(120)
    declare(c, "u1", data)
    r = c.put(f"/v1/tenants/{TENANT}/uploads/u1/content", content=data[:60])
    assert r.status_code == 400
    assert r.json()["error"]["code"] == "size_mismatch"
    r = c.put(
        f"/v1/tenants/{TENANT}/uploads/u1/content",
        content=data + b"extra",
        headers={"content-length": str(len(data) + 5)},
    )
    assert r.status_code == 400
    assert complete(c, "u1", data).status_code == 200


def test_completed_upload_duplicate_completion_is_idempotent(srv):
    c = srv.client()
    data = make_data(80)
    declare(c, "u1", data)
    assert complete(c, "u1", data).status_code == 200
    # Re-sending the same bytes just returns the stored credential.
    r = complete(c, "u1", data)
    assert r.status_code == 200
    assert r.json()["status"] == "completed"
    assert quota(c)["used_bytes"] == 80


def test_cancelled_credential_cannot_complete_or_reference(srv):
    c = srv.client()
    data = make_data(90)
    declare(c, "u1", data)
    r = c.post(f"/v1/tenants/{TENANT}/uploads/u1/cancel")
    assert r.status_code == 200
    assert r.json()["status"] == "cancelled"
    # reservation released
    assert quota(c)["used_bytes"] == 0
    # cannot complete
    assert complete(c, "u1", data).status_code == 409
    # cannot be referenced by a note
    r = attach_note(c, "n1", "u1", "a1")
    assert r.status_code in (409, 410)
    # cancel is idempotent
    assert c.post(f"/v1/tenants/{TENANT}/uploads/u1/cancel").json()["status"] == "cancelled"


def test_completed_credential_cannot_be_cancelled(srv):
    c = srv.client()
    data = make_data(70)
    declare(c, "u1", data)
    complete(c, "u1", data)
    r = c.post(f"/v1/tenants/{TENANT}/uploads/u1/cancel")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "upload_already_completed"


def test_expired_credential_is_terminal(short_ttl_srv):
    c = short_ttl_srv.client()
    data = make_data(90)
    r = declare(c, "u1", data)
    assert r.status_code == 201
    time.sleep(1.4)
    # quota view sweeps the expired credential and frees the reservation
    assert quota(c)["used_bytes"] == 0
    assert c.get(f"/v1/tenants/{TENANT}/uploads/u1").json()["status"] == "expired"
    assert complete(c, "u1", data).status_code == 410
    r = attach_note(c, "n1", "u1", "a1")
    assert r.status_code in (409, 410)


def test_unfinished_upload_restartable_within_ttl_after_interruption(srv):
    c = srv.client()
    data = make_data(140)
    declare(c, "u1", data)
    # Simulate a stalled client: open the stream, send half, then drop it.
    with c.stream("PUT", f"/v1/tenants/{TENANT}/uploads/u1/content", content=data[:70]) as resp:
        # httpx raises on broken streams; even a normal half-send leaves no blob.
        _ = resp.status_code
    assert quota(c)["retained_blobs"] == 0
    assert c.get(f"/v1/tenants/{TENANT}/uploads/u1").json()["status"] == "open"
    # retry with full correct body on the same credential
    assert complete(c, "u1", data).status_code == 200
    assert quota(c)["retained_blobs"] == 1


# ------------------------------------------------------------- note associations
def test_note_create_with_attachment_and_read(srv):
    c = srv.client()
    data = make_data(110)
    declare(c, "u1", data)
    complete(c, "u1", data)
    r = attach_note(c, "n1", "u1", "a1")
    assert r.status_code == 201, r.text
    atts = r.json()["note"]["attachments"]
    assert [a["attachment_id"] for a in atts] == ["a1"]
    assert atts[0]["size_bytes"] == 110
    assert atts[0]["sha256"] == sha(data)
    # read returns attachment id and size
    note = c.get(f"/v1/tenants/{TENANT}/notes/n1").json()["note"]
    assert note["attachments"][0]["attachment_id"] == "a1"
    assert note["attachments"][0]["size_bytes"] == 110
    # list includes attachments too
    listed = c.get(f"/v1/tenants/{TENANT}/notes").json()["notes"]
    assert listed[0]["attachments"][0]["attachment_id"] == "a1"


def test_only_completed_credentials_can_be_attached(srv):
    c = srv.client()
    data = make_data(60)
    declare(c, "u1", data)  # left open
    r = attach_note(c, "n1", "u1", "a1")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "upload_not_completed"
    # unknown upload
    r = c.post(
        f"/v1/tenants/{TENANT}/notes",
        json={"note_id": "n2", "attachments": [{"upload_id": "ghost", "attachment_id": "a"}]},
    )
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "upload_not_found"


def test_update_keep_replace_omit_semantics(srv):
    c = srv.client()
    d1, d2 = make_data(50, 1), make_data(60, 2)
    declare(c, "u1", d1)
    complete(c, "u1", d1)
    declare(c, "u2", d2)
    complete(c, "u2", d2)
    attach_note(c, "n1", "u1", "a1")
    # explicit new list replaces
    r = c.put(
        f"/v1/tenants/{TENANT}/notes/n1",
        json={"version": 1, "attachments": [{"upload_id": "u2", "attachment_id": "a2"}]},
    )
    assert r.status_code == 200
    assert [a["attachment_id"] for a in r.json()["note"]["attachments"]] == ["a2"]
    # omitted attachments field keeps the current list
    r = c.put(f"/v1/tenants/{TENANT}/notes/n1", json={"version": 2, "body": "edited"})
    assert r.status_code == 200
    assert [a["attachment_id"] for a in r.json()["note"]["attachments"]] == ["a2"]
    # explicit empty list removes all
    r = c.put(f"/v1/tenants/{TENANT}/notes/n1", json={"version": 3, "attachments": []})
    assert r.status_code == 200
    assert r.json()["note"]["attachments"] == []
    # version check still enforced
    r = c.put(f"/v1/tenants/{TENANT}/notes/n1", json={"version": 3, "body": "stale"})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "version_conflict"


# ------------------------------------------------------------------ downloads
def test_download_through_live_association(srv):
    c = srv.client()
    data = make_data(130)
    declare(c, "u1", data)
    complete(c, "u1", data)
    attach_note(c, "n1", "u1", "a1")
    r = c.get(f"/v1/tenants/{TENANT}/notes/n1/attachments/a1/download")
    assert r.status_code == 200
    assert r.content == data
    assert r.headers["x-attachment-sha256"] == sha(data)
    assert r.headers["content-length"] == "130"
    assert "f.bin" in r.headers["content-disposition"]
    # association removed -> not downloadable even if the blob is retained
    c.put(f"/v1/tenants/{TENANT}/notes/n1", json={"version": 1, "attachments": []})
    r = c.get(f"/v1/tenants/{TENANT}/notes/n1/attachments/a1/download")
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "attachment_not_found"


def test_download_pins_blob_against_reclamation(srv):
    c = srv.client()
    data = make_data(170)
    declare(c, "u1", data)
    complete(c, "u1", data)
    attach_note(c, "n1", "u1", "a1")

    out = {}

    def do_download():
        try:
            with c.stream(
                "GET",
                f"/v1/tenants/{TENANT}/notes/n1/attachments/a1/download?pause=attachment_download_start",
            ) as resp:
                out["status"] = resp.status_code
                out["body"] = b"".join(resp.iter_bytes())
        except Exception as exc:  # noqa: BLE001
            out["error"] = str(exc)

    t = threading.Thread(target=do_download)
    t.start()
    token = srv.wait_for_pause("attachment_download_start", tenant=TENANT)
    # Remove the only note reference and try to reclaim while the download is pinned.
    c.put(f"/v1/tenants/{TENANT}/notes/n1", json={"version": 1, "attachments": []})
    rec = c.post(f"/v1/tenants/{TENANT}/reclaim-attachments").json()
    assert rec["reclaimed_blobs"] == 0  # pinned by the in-flight download
    assert quota(c)["used_bytes"] == 170
    srv.release(token)
    t.join(timeout=15)
    assert out["status"] == 200
    assert out["body"] == data
    # The completed credential itself still retains the blob until it expires.
    rec = c.post(f"/v1/tenants/{TENANT}/reclaim-attachments").json()
    assert rec["reclaimed_blobs"] == 0
    # Once the credential also expires, the finished download is no longer a
    # pin and the last retention source is gone -> quota is reusable again.
    expire_credentials(srv, upload_ids=["u1"])
    rec = c.post(f"/v1/tenants/{TENANT}/reclaim-attachments").json()
    assert rec["reclaimed_blobs"] == 1
    assert quota(c)["used_bytes"] == 0
    assert not os.path.exists(
        os.path.join(srv.data_dir, "attachments", TENANT, sha(data)[:2], sha(data))
    )


# ------------------------------------------------------------- snapshot retention
def test_snapshot_retains_blob_and_quota_after_attachment_removed(srv):
    c = srv.client()
    data = make_data(220)
    declare(c, "u1", data)
    complete(c, "u1", data)
    attach_note(c, "n1", "u1", "a1")
    sid = c.post(f"/v1/tenants/{TENANT}/snapshots", json={}).json()["snapshot_id"]

    # remove attachment from the live note, then drop the upload's retention too
    c.put(f"/v1/tenants/{TENANT}/notes/n1", json={"version": 1, "attachments": []})
    expire_credentials(srv, upload_ids=["u1"])
    # A new open upload for different content shows quota accounting separately.
    other = make_data(30, 9)
    declare(c, "u2", other)
    q = quota(c)
    assert q["used_bytes"] == 220 + 30  # snapshot still retains the 220 blob
    # snapshot cannot be deleted while a restore uses it later; reclaim leaves it
    rec = c.post(f"/v1/tenants/{TENANT}/reclaim-attachments").json()
    assert rec["reclaimed_blobs"] == 0

    # restore the snapshot: original file is downloadable again
    prep = c.post(f"/v1/tenants/{TENANT}/restores", json={"snapshot_id": sid}).json()
    assert prep["status"] == "prepared"
    c.post(f"/v1/tenants/{TENANT}/restores/{prep['restore_id']}/switch")
    note = c.get(f"/v1/tenants/{TENANT}/notes/n1").json()["note"]
    assert [a["attachment_id"] for a in note["attachments"]] == ["a1"]
    r = c.get(f"/v1/tenants/{TENANT}/notes/n1/attachments/a1/download")
    assert r.status_code == 200
    assert r.content == data

    # deleting the snapshot removes *its* retention, but the restored note on
    # the current generation now references the blob through its own association.
    assert c.delete(f"/v1/tenants/{TENANT}/snapshots/{sid}").status_code == 200
    c.post(f"/v1/tenants/{TENANT}/reclaim-attachments")
    assert quota(c)["used_bytes"] == 220 + 30  # live note association keeps the blob
    r = c.get(f"/v1/tenants/{TENANT}/notes/n1/attachments/a1/download")
    assert r.status_code == 200 and r.content == data

    # remove the live association too: the last retention source disappears and
    # the 220 bytes become available again (the 30-byte open upload remains).
    cur_version = c.get(f"/v1/tenants/{TENANT}/notes/n1").json()["note"]["version"]
    c.put(
        f"/v1/tenants/{TENANT}/notes/n1",
        json={"version": cur_version, "attachments": []},
    )
    rec = c.post(f"/v1/tenants/{TENANT}/reclaim-attachments").json()
    assert rec["reclaimed_blobs"] == 1
    assert quota(c)["used_bytes"] == 30
    r = c.get(f"/v1/tenants/{TENANT}/notes/n1/attachments/a1/download")
    assert r.status_code == 404  # no live association anymore


def test_old_snapshot_without_attachments_still_restores(srv):
    c = srv.client()
    # A plain note snapshot with no attachments at all.
    c.post(f"/v1/tenants/{TENANT}/notes", json={"note_id": "plain", "body": "v1"})
    sid = c.post(f"/v1/tenants/{TENANT}/snapshots", json={}).json()["snapshot_id"]
    c.put(f"/v1/tenants/{TENANT}/notes/plain", json={"version": 1, "body": "v2"})
    prep = c.post(f"/v1/tenants/{TENANT}/restores", json={"snapshot_id": sid}).json()
    assert prep["status"] == "prepared"
    c.post(f"/v1/tenants/{TENANT}/restores/{prep['restore_id']}/switch")
    note = c.get(f"/v1/tenants/{TENANT}/notes/plain").json()["note"]
    assert note["body"] == "v1"
    assert note["attachments"] == []


def test_snapshot_manifest_lists_attachment_associations(srv):
    c = srv.client()
    data = make_data(64)
    declare(c, "u1", data)
    complete(c, "u1", data)
    attach_note(c, "n1", "u1", "a1")
    sid = c.post(f"/v1/tenants/{TENANT}/snapshots", json={}).json()["snapshot_id"]
    with open(os.path.join(srv.data_dir, "snapshots", sid, "manifest.json")) as f:
        manifest = json.load(f)
    atts = manifest["attachments"]
    assert len(atts) == 1
    assert atts[0]["attachment_id"] == "a1"
    assert atts[0]["sha256"] == sha(data)
    assert atts[0]["size_bytes"] == 64


# ------------------------------------------------------------- concurrency quota
def test_concurrent_quota_race_exactly_fits(srv):
    """Parallel declarations for distinct blobs: exactly as many fit as the
    quota allows, and the sum never exceeds the limit."""
    c = srv.client()
    size = 250
    outcomes = []
    lock = threading.Lock()

    def worker(i):
        data = make_data(size, seed=i)
        cc = httpx.Client(base_url=srv.base, timeout=20)
        r = declare(cc, f"race-{i}", data)
        with lock:
            outcomes.append((i, r.status_code))
        cc.close()

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    accepted = [i for i, st in outcomes if st == 201]
    rejected = [i for i, st in outcomes if st == 413]
    assert len(accepted) == 4  # 4 * 250 = 1000
    assert len(rejected) == 4
    q = quota(c)
    assert q["used_bytes"] == 1000
    assert q["available_bytes"] == 0
    # one more must fail
    extra = make_data(size, seed=99)
    assert declare(c, "race-extra", extra).status_code == 413
    # distinct blobs physically retained once each after completion
    for i in accepted:
        complete(c, f"race-{i}", make_data(size, seed=i))
    assert quota(c)["retained_blobs"] == 4


def test_concurrent_identical_uploads_reserve_once(srv):
    c = srv.client()
    data = make_data(300)
    barrier = threading.Barrier(5)
    results = []
    lock = threading.Lock()

    def worker(i):
        cc = httpx.Client(base_url=srv.base, timeout=20)
        barrier.wait()
        r = declare(cc, f"same-{i}", data)
        with lock:
            results.append(r.status_code)
        cc.close()

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    assert results == [201] * 5
    assert quota(c)["used_bytes"] == 300


def test_slow_upload_does_not_block_other_note_requests(srv):
    c = srv.client()
    data = make_data(400)
    declare(c, "slow", data)

    def slow_upload():
        def chunks():
            for i in range(4):
                time.sleep(0.6)
                yield data[i * 100:(i + 1) * 100]

        c.put(f"/v1/tenants/{TENANT}/uploads/slow/content", content=chunks())

    t = threading.Thread(target=slow_upload)
    t.start()
    time.sleep(0.4)
    # While the upload trickles, ordinary note traffic must keep flowing.
    for i in range(3):
        r = c.post(f"/v1/tenants/{TENANT}/notes", json={"note_id": f"live-{i}", "body": "b"})
        assert r.status_code == 201
        assert c.get(f"/v1/tenants/{TENANT}/notes/live-{i}").status_code == 200
    t.join(timeout=20)
    assert c.get(f"/v1/tenants/{TENANT}/uploads/slow").json()["status"] == "completed"


# ------------------------------------------------------------- crash / restart
def test_restart_keeps_completed_upload_and_releases_stale_download(data_dir):
    srv = Server(
        data_dir,
        debug=True,
        extra_env={"NOTES_TENANT_QUOTA_BYTES": "1000", "NOTES_UPLOAD_TTL_SECONDS": "300"},
    ).start()
    try:
        c = srv.client()
        data = make_data(240)
        declare(c, "u1", data)
        complete(c, "u1", data)
        attach_note(c, "n1", "u1", "a1")
        # an unfinished upload whose credential is still valid
        unfinished = make_data(120, 5)
        declare(c, "u2", unfinished)
        # a download in flight when the process dies
        out = {}

        def do_download():
            try:
                with c.stream(
                    "GET",
                    f"/v1/tenants/{TENANT}/notes/n1/attachments/a1/download"
                    "?pause=attachment_download_start",
                ) as resp:
                    out["status"] = resp.status_code
                    b"".join(resp.iter_bytes())
            except Exception:  # noqa: BLE001
                pass

        th = threading.Thread(target=do_download)
        th.start()
        srv.wait_for_pause("attachment_download_start", tenant=TENANT)
        srv.kill()
        th.join(timeout=10)
    finally:
        srv.stop()

    srv2 = Server(
        data_dir,
        debug=True,
        extra_env={"NOTES_TENANT_QUOTA_BYTES": "1000", "NOTES_UPLOAD_TTL_SECONDS": "300"},
    ).start()
    try:
        c2 = srv2.client()
        # completed upload survives and the blob is still downloadable
        assert c2.get(f"/v1/tenants/{TENANT}/uploads/u1").json()["status"] == "completed"
        r = c2.get(f"/v1/tenants/{TENANT}/notes/n1/attachments/a1/download")
        assert r.status_code == 200
        assert r.content == data
        # the unfinished credential is still open and can be re-sent
        assert c2.get(f"/v1/tenants/{TENANT}/uploads/u2").json()["status"] == "open"
        assert complete(c2, "u2", unfinished).status_code == 200
        # quota stays consistent: 240 (blob+note) + 120 (completed u2, same
        # accounting) and no stale download pin remains.
        q = quota(c2)
        assert q["used_bytes"] == 240 + 120
        # the stale download pin was finalized at startup
        conn = sqlite3.connect(os.path.join(data_dir, "state.db"))
        open_dl = conn.execute(
            "SELECT COUNT(*) FROM attachment_downloads WHERE finished_at IS NULL"
        ).fetchone()[0]
        conn.close()
        assert open_dl == 0
        # no leftover .part temp files
        tmp = os.path.join(data_dir, "attachments", TENANT, "tmp")
        if os.path.isdir(tmp):
            assert not [f for f in os.listdir(tmp) if f.endswith(".part")]
    finally:
        srv2.stop()


def test_restart_sweeps_orphaned_blob_files(data_dir):
    srv = Server(
        data_dir,
        debug=True,
        extra_env={"NOTES_TENANT_QUOTA_BYTES": "1000", "NOTES_UPLOAD_TTL_SECONDS": "300"},
    ).start()
    try:
        c = srv.client()
        data = make_data(100)
        declare(c, "u1", data)
        complete(c, "u1", data)
        attach_note(c, "n1", "u1", "a1")
        blob = os.path.join(
            data_dir, "attachments", TENANT, sha(data)[:2], sha(data)
        )
        assert os.path.exists(blob)
    finally:
        srv.stop()

    # Simulate a crash between DB delete and file unlink: remove the blob row
    # while leaving the file on disk.
    conn = sqlite3.connect(os.path.join(data_dir, "state.db"))
    conn.execute("DELETE FROM blobs")
    conn.execute("DELETE FROM note_attachments")
    conn.execute("DELETE FROM uploads")
    conn.commit()
    conn.close()

    srv2 = Server(
        data_dir,
        debug=True,
        extra_env={"NOTES_TENANT_QUOTA_BYTES": "1000"},
    ).start()
    try:
        c2 = srv2.client()
        # garbage file swept at startup; quota reads zero.
        assert not os.path.exists(blob)
        assert quota(c2)["used_bytes"] == 0
    finally:
        srv2.stop()


# ------------------------------------------------------------- tenant isolation
def test_attachments_are_tenant_scoped(srv):
    c = srv.client()
    data = make_data(95)
    declare(c, "u1", data, tenant="alice")
    complete(c, "u1", data, tenant="alice")
    attach_note(c, "n1", "u1", "a1", tenant="alice")
    # bob cannot see alice's upload, attach it, or download through it
    r = c.post(
        "/v1/tenants/bob/notes",
        json={"note_id": "b1", "attachments": [{"upload_id": "u1", "attachment_id": "x"}]},
    )
    assert r.status_code == 404
    r = c.get("/v1/tenants/bob/notes/n1/attachments/a1/download")
    assert r.status_code == 404
    # bob uploading identical content gets his own physical blob and quota
    declare(c, "bu1", data, tenant="bob")
    complete(c, "bu1", data, tenant="bob")
    attach_note(c, "bn1", "bu1", "ba1", tenant="bob")
    assert quota(c, "alice")["used_bytes"] == 95
    assert quota(c, "bob")["used_bytes"] == 95
    r = c.get("/v1/tenants/bob/notes/bn1/attachments/ba1/download")
    assert r.status_code == 200 and r.content == data
    r = c.get("/v1/tenants/alice/notes/n1/attachments/a1/download")
    assert r.status_code == 200 and r.content == data
    # two physical files, one per tenant
    assert os.path.exists(os.path.join(srv.data_dir, "attachments", "alice", sha(data)[:2], sha(data)))
    assert os.path.exists(os.path.join(srv.data_dir, "attachments", "bob", sha(data)[:2], sha(data)))


# ------------------------------------------------------------- quota management
def test_quota_override_endpoint_and_seed_file(data_dir):
    # deployment-time seed via tenant_quotas.json
    os.makedirs(data_dir, exist_ok=True)
    with open(os.path.join(data_dir, "tenant_quotas.json"), "w") as f:
        json.dump({"seeded": 500}, f)
    srv = Server(data_dir, debug=True, extra_env={"NOTES_TENANT_QUOTA_BYTES": "1000"}).start()
    try:
        c = srv.client()
        assert quota(c, "seeded")["quota_bytes"] == 500
        assert quota(c, "acme")["quota_bytes"] == 1000
        # runtime override
        r = c.put("/v1/tenants/acme/quota", json={"quota_bytes": 2000})
        assert r.status_code == 200
        assert r.json()["quota_bytes"] == 2000
        assert c.put("/v1/tenants/acme/quota", json={"quota_bytes": -1}).status_code == 400
        # survives restart
    finally:
        srv.stop()
    srv2 = Server(data_dir, debug=True, extra_env={"NOTES_TENANT_QUOTA_BYTES": "1000"}).start()
    try:
        c2 = srv2.client()
        assert quota(c2, "acme")["quota_bytes"] == 2000
        assert quota(c2, "seeded")["quota_bytes"] == 500
    finally:
        srv2.stop()
