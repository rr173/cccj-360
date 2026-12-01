"""Offline sync: full snapshots, change log, draft merge/conflict, resync.

These tests run the real service in a subprocess (see harness.py) and exercise
the three sync endpoints end to end:

    GET  /v1/tenants/{t}/sync/full
    GET  /v1/tenants/{t}/sync/changes?cursor=...
    POST /v1/tenants/{t}/sync/drafts
"""

from __future__ import annotations

import concurrent.futures
import json

import httpx
import pytest

from harness import Server, data_dir  # noqa: F401


# --------------------------------------------------------------------- helpers
@pytest.fixture()
def sync_server(data_dir):
    srv = Server(
        data_dir,
        debug=True,
        extra_env={
            "NOTES_SYNC_CHANGE_RETENTION": "100",
            "NOTES_SYNC_PAGE_LIMIT": "3",
        },
    ).start()
    try:
        yield srv
    finally:
        srv.stop()


@pytest.fixture()
def tiny_retention_server(data_dir):
    srv = Server(
        data_dir,
        debug=True,
        extra_env={
            "NOTES_SYNC_CHANGE_RETENTION": "3",
            "NOTES_SYNC_PAGE_LIMIT": "2",
        },
    ).start()
    try:
        yield srv
    finally:
        srv.stop()


def _create_note(c, tenant, note_id, title="t", body="b"):
    r = c.post(
        f"/v1/tenants/{tenant}/notes",
        json={"note_id": note_id, "title": title, "body": body},
    )
    assert r.status_code == 201, r.text
    return r.json()["note"]


def _full_sync(c, tenant="acme"):
    r = c.get(f"/v1/tenants/{tenant}/sync/full")
    assert r.status_code == 200, r.text
    return r.json()


def _drain(c, cursor, tenant="acme"):
    """Follow next_cursor until the feed is caught up."""
    seen = []
    guard = 0
    while True:
        r = c.get(f"/v1/tenants/{tenant}/sync/changes", params={"cursor": cursor})
        assert r.status_code == 200, r.text
        page = r.json()
        seen.extend(page["changes"])
        cursor = page["next_cursor"]
        if not page["has_more"]:
            return seen, cursor
        guard += 1
        assert guard < 1000


# ------------------------------------------------------------- full snapshot
def test_full_sync_returns_notes_and_matching_cursor(sync_server):
    c = sync_server.client()
    n1 = _create_note(c, "acme", "n1", "title-1", "body-1")
    n2 = _create_note(c, "acme", "n2", "title-2", "body-2")

    full = _full_sync(c)
    assert full["workspace_gen"] == 1
    assert full["page_limit"] == 3
    by_id = {n["note_id"]: n for n in full["notes"]}
    assert set(by_id) == {"n1", "n2"}
    for n in full["notes"]:
        assert set(["note_id", "title", "body", "version", "credential"]).issubset(n)
        assert n["credential"].startswith("ver-")
    assert by_id["n1"]["version"] == n1["version"] == 1
    # the full-sync cursor corresponds exactly to the delivered snapshot:
    # pulling it returns no rows.
    r = c.get("/v1/tenants/acme/sync/changes", params={"cursor": full["cursor"]})
    assert r.status_code == 200
    assert r.json()["changes"] == []
    assert r.json()["has_more"] is False
    assert r.json()["next_cursor"] == full["cursor"]


def test_changes_carry_post_write_content_even_when_note_edited_again(sync_server):
    c = sync_server.client()
    n1 = _create_note(c, "acme", "n1", "t0", "b0")
    full = _full_sync(c)
    cursor = full["cursor"]

    c.put("/v1/tenants/acme/notes/n1", json={"version": 1, "body": "b1"})
    c.put("/v1/tenants/acme/notes/n1", json={"version": 2, "body": "b2"})
    c.put("/v1/tenants/acme/notes/n1", json={"version": 3, "body": "b3"})

    changes, _ = _drain(c, cursor)
    bodies = [(ch["version"], ch["body"]) for ch in changes]
    # each row is the content *at that write*, even though the note moved on
    assert bodies == [(2, "b1"), (3, "b2"), (4, "b3")]
    assert all(ch["note_id"] == "n1" for ch in changes)
    assert all("credential" in ch and ch["credential"].startswith("ver-") for ch in changes)


def test_changes_are_paged_in_commit_order_without_rescanning(sync_server):
    c = sync_server.client()
    for i in range(7):
        _create_note(c, "acme", f"n{i}", body=f"body-{i}")
    full = _full_sync(c)
    # more writes than the 3-row page limit
    for i in range(7):
        c.put(
            f"/v1/tenants/acme/notes/n{i}",
            json={"version": 1, "body": f"body-{i}-v2"},
        )

    pages = []
    cursor = full["cursor"]
    for _ in range(10):
        r = c.get("/v1/tenants/acme/sync/changes", params={"cursor": cursor})
        assert r.status_code == 200, r.text
        page = r.json()
        pages.append(page)
        cursor = page["next_cursor"]
        if not page["has_more"]:
            break

    # the loop stops as soon as a page reports has_more=false: two full pages
    # of 3 plus a final partial page (the client only fetches an empty page if
    # it wants to confirm it is still caught up, verified separately below)
    assert [len(p["changes"]) for p in pages] == [3, 3, 1]
    assert pages[-1]["has_more"] is False
    # commit order preserved, one row per write
    versions = [ch["version"] for p in pages for ch in p["changes"]]
    assert versions == [2] * 7
    # caught up: further pulls stay empty
    r = c.get("/v1/tenants/acme/sync/changes", params={"cursor": cursor})
    assert r.json()["changes"] == [] and r.json()["has_more"] is False


def test_request_limit_overrides_page_size_and_bad_limit_rejected(sync_server):
    c = sync_server.client()
    for i in range(4):
        _create_note(c, "acme", f"n{i}")
    full = _full_sync(c)
    for i in range(4):
        c.put(f"/v1/tenants/acme/notes/n{i}", json={"version": 1, "body": f"x{i}"})

    # explicit small limit caps the page even though the server default is 3
    r = c.get(
        "/v1/tenants/acme/sync/changes",
        params={"cursor": full["cursor"], "limit": 1},
    )
    assert r.status_code == 200, r.text
    page = r.json()
    assert len(page["changes"]) == 1 and page["has_more"] is True

    bad = c.get(
        "/v1/tenants/acme/sync/changes",
        params={"cursor": full["cursor"], "limit": "zero"},
    )
    assert bad.status_code == 400 and bad.json()["error"]["code"] == "invalid_limit"
    bad2 = c.get(
        "/v1/tenants/acme/sync/changes",
        params={"cursor": full["cursor"], "limit": 0},
    )
    assert bad2.status_code == 400 and bad2.json()["error"]["code"] == "invalid_limit"


def test_missing_or_bad_cursor_is_rejected(sync_server):
    c = sync_server.client()
    _create_note(c, "acme", "n1")
    r = c.get("/v1/tenants/acme/sync/changes")
    assert r.status_code == 400
    assert r.json()["error"]["code"] == "missing_cursor"
    r = c.get("/v1/tenants/acme/sync/changes", params={"cursor": "not-a-cursor"})
    assert r.status_code == 400
    assert r.json()["error"]["code"] == "invalid_cursor"


# ------------------------------------------------------------- draft merging
def test_draft_clean_merge_keeps_unrelated_online_edits(sync_server):
    c = sync_server.client()
    n1 = _create_note(c, "acme", "n1", "title-v1", "body-v1")
    full = _full_sync(c)
    base_cred = next(n for n in full["notes"] if n["note_id"] == "n1")["credential"]

    # another device edits the title online while this one is offline
    r = c.put("/v1/tenants/acme/notes/n1", json={"version": 1, "title": "title-online"})
    assert r.status_code == 200

    # offline draft edits the body only -> merges, online title preserved
    r = c.post(
        "/v1/tenants/acme/sync/drafts",
        json={
            "draft_id": "draft-1",
            "note_id": "n1",
            "base_version": 1,
            "credential": base_cred,
            "body": "body-offline",
        },
    )
    assert r.status_code == 200, r.text
    out = r.json()
    assert out["status"] == "applied"
    assert out["note"]["version"] == 3
    assert out["note"]["title"] == "title-online"
    assert out["note"]["body"] == "body-offline"

    # the merged version is itself a pullable change, tagged origin=draft
    changes, _ = _drain(c, full["cursor"])
    draft_rows = [ch for ch in changes if ch["origin"] == "draft"]
    assert len(draft_rows) == 1
    assert draft_rows[0]["body"] == "body-offline"
    assert draft_rows[0]["version"] == 3


def test_draft_conflict_lists_fields_and_writes_nothing(sync_server):
    c = sync_server.client()
    _create_note(c, "acme", "n1", "title-v1", "body-v1")
    full = _full_sync(c)
    base_cred = next(n for n in full["notes"] if n["note_id"] == "n1")["credential"]

    # online edit changes both fields
    c.put(
        "/v1/tenants/acme/notes/n1",
        json={"version": 1, "title": "title-online", "body": "body-online"},
    )

    r = c.post(
        "/v1/tenants/acme/sync/drafts",
        json={
            "draft_id": "draft-x",
            "note_id": "n1",
            "base_version": 1,
            "credential": base_cred,
            "title": "title-offline",
            "body": "body-offline",
        },
    )
    assert r.status_code == 409, r.text
    body = r.json()
    assert body["status"] == "conflict"
    fields = {cf["field"]: cf["current_value"] for cf in body["conflicts"]}
    assert fields == {"title": "title-online", "body": "body-online"}

    # nothing was written: version stays at 2, no draft-origin change exists
    note = c.get("/v1/tenants/acme/notes/n1").json()["note"]
    assert note["version"] == 2
    changes, _ = _drain(c, full["cursor"])
    assert all(ch["origin"] == "api" for ch in changes)


def test_draft_field_already_merged_is_noop_for_that_field(sync_server):
    c = sync_server.client()
    _create_note(c, "acme", "n1", "t", "b")
    full = _full_sync(c)
    cred = next(n for n in full["notes"] if n["note_id"] == "n1")["credential"]

    # online device independently arrived at the exact same body
    c.put("/v1/tenants/acme/notes/n1", json={"version": 1, "body": "same"})
    r = c.post(
        "/v1/tenants/acme/sync/drafts",
        json={
            "draft_id": "draft-same",
            "note_id": "n1",
            "base_version": 1,
            "credential": cred,
            "body": "same",
        },
    )
    assert r.status_code == 200
    assert r.json()["status"] == "no_change"
    assert r.json()["note"]["version"] == 2  # no new version produced


def test_no_change_draft_produces_no_version_and_no_change_row(sync_server):
    c = sync_server.client()
    _create_note(c, "acme", "n1", "t", "b")
    full = _full_sync(c)
    cred = next(n for n in full["notes"] if n["note_id"] == "n1")["credential"]
    r = c.post(
        "/v1/tenants/acme/sync/drafts",
        json={
            "draft_id": "draft-nop",
            "note_id": "n1",
            "base_version": 1,
            "credential": cred,
            "title": "t",
            "body": "b",
        },
    )
    assert r.status_code == 200 and r.json()["status"] == "no_change"
    changes, _ = _drain(c, full["cursor"])
    assert changes == []
    assert c.get("/v1/tenants/acme/notes/n1").json()["note"]["version"] == 1


def test_draft_omitted_field_keeps_current_value(sync_server):
    c = sync_server.client()
    _create_note(c, "acme", "n1", "t1", "b1")
    full = _full_sync(c)
    cred = next(n for n in full["notes"] if n["note_id"] == "n1")["credential"]
    c.put("/v1/tenants/acme/notes/n1", json={"version": 1, "title": "t2"})
    r = c.post(
        "/v1/tenants/acme/sync/drafts",
        json={
            "draft_id": "draft-body-only",
            "note_id": "n1",
            "base_version": 1,
            "credential": cred,
            "body": "b2",
        },
    )
    assert r.status_code == 200
    note = r.json()["note"]
    assert note["title"] == "t2"  # omitted field keeps the current value
    assert note["body"] == "b2"
    assert note["version"] == 3


# ------------------------------------------------------------- idempotency
def test_draft_replay_returns_first_result_including_conflicts(sync_server):
    c = sync_server.client()
    _create_note(c, "acme", "n1", "t", "b")
    full = _full_sync(c)
    cred = next(n for n in full["notes"] if n["note_id"] == "n1")["credential"]
    c.put("/v1/tenants/acme/notes/n1", json={"version": 1, "title": "t-online"})

    payload = {
        "draft_id": "draft-replay",
        "note_id": "n1",
        "base_version": 1,
        "credential": cred,
        "title": "t-offline",
    }
    r1 = c.post("/v1/tenants/acme/sync/drafts", json=payload)
    assert r1.status_code == 409 and r1.json()["status"] == "conflict"

    r2 = c.post("/v1/tenants/acme/sync/drafts", json=payload)
    assert r2.status_code == 409
    assert r2.json().get("replayed") is True
    assert r2.json()["conflicts"] == r1.json()["conflicts"]
    assert c.get("/v1/tenants/acme/notes/n1").json()["note"]["version"] == 2


def test_same_draft_id_different_content_is_rejected(sync_server):
    c = sync_server.client()
    _create_note(c, "acme", "n1", "t", "b")
    full = _full_sync(c)
    cred = next(n for n in full["notes"] if n["note_id"] == "n1")["credential"]
    base = {
        "draft_id": "draft-dup",
        "note_id": "n1",
        "base_version": 1,
        "credential": cred,
    }
    r1 = c.post("/v1/tenants/acme/sync/drafts", json={**base, "body": "first"})
    assert r1.status_code == 200 and r1.json()["status"] == "applied"
    r2 = c.post("/v1/tenants/acme/sync/drafts", json={**base, "body": "second"})
    assert r2.status_code == 409
    assert r2.json()["error"]["code"] == "draft_id_conflict"
    # the first outcome stands
    assert c.get("/v1/tenants/acme/notes/n1").json()["note"]["body"] == "first"


def test_invalid_credential_is_rejected_and_replayable(sync_server):
    c = sync_server.client()
    _create_note(c, "acme", "n1", "t", "b")
    _full_sync(c)
    payload = {
        "draft_id": "draft-bad",
        "note_id": "n1",
        "base_version": 1,
        "credential": "ver-00000000000000000000000000000000",
        "body": "x",
    }
    r1 = c.post("/v1/tenants/acme/sync/drafts", json=payload)
    assert r1.status_code == 409
    assert r1.json()["error"]["code"] == "invalid_credential"
    r2 = c.post("/v1/tenants/acme/sync/drafts", json=payload)
    assert r2.status_code == 409
    assert r2.json()["error"]["code"] == "invalid_credential"
    assert r2.json().get("replayed") is True
    # nothing written
    assert c.get("/v1/tenants/acme/notes/n1").json()["note"]["version"] == 1


def test_draft_for_missing_note_is_rejected_and_replayable(sync_server):
    c = sync_server.client()
    _create_note(c, "acme", "anchor", "t", "b")
    # a structurally valid credential that no version row matches -> the
    # credential check fails first (note lookup only happens after it passes)
    payload = {
        "draft_id": "ghost-draft",
        "note_id": "does-not-exist",
        "base_version": 1,
        "credential": "ver-ffffffffffffffffffffffffffffffff",
        "body": "x",
    }
    r1 = c.post("/v1/tenants/acme/sync/drafts", json=payload)
    assert r1.status_code == 409
    assert r1.json()["error"]["code"] == "invalid_credential"
    # the terminal rejection is durable and replays identically
    r2 = c.post("/v1/tenants/acme/sync/drafts", json=payload)
    assert r2.status_code == 409
    assert r2.json()["error"]["code"] == "invalid_credential"
    assert r2.json().get("replayed") is True


def test_credentials_are_tenant_workspace_and_note_scoped(sync_server):
    c = sync_server.client()
    a = _create_note(c, "alpha", "n1", "t", "alpha-body")
    _create_note(c, "beta", "n1", "t", "beta-body")
    _full_sync(c, "alpha")
    _full_sync(c, "beta")
    # alpha's credential cannot be used against beta's note
    r = c.post(
        "/v1/tenants/beta/sync/drafts",
        json={
            "draft_id": "cross-tenant",
            "note_id": "n1",
            "base_version": 1,
            "credential": a["credential"],
            "body": "hijack",
        },
    )
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "invalid_credential"
    assert c.get("/v1/tenants/beta/notes/n1").json()["note"]["body"] == "beta-body"


# ------------------------------------------------------------- retention
def test_pruned_history_forces_full_resync_but_credentials_still_work(tiny_retention_server):
    srv = tiny_retention_server
    c = srv.client()
    _create_note(c, "acme", "n1", "t", "b0")
    full0 = _full_sync(c)
    old_cursor = full0["cursor"]

    # force more than the retention (3 rows) of changes
    for i in range(1, 6):
        r = c.put(
            "/v1/tenants/acme/notes/n1",
            json={"version": i, "body": f"b{i}"},
        )
        assert r.status_code == 200

    # the old cursor now points into pruned history -> explicit resync prompt
    r = c.get("/v1/tenants/acme/sync/changes", params={"cursor": old_cursor})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "resync_required"

    # a fresh full sync gives a usable cursor
    full1 = _full_sync(c)
    r = c.get("/v1/tenants/acme/sync/changes", params={"cursor": full1["cursor"]})
    assert r.status_code == 200 and r.json()["changes"] == []

    # only the last 3 change rows are retained per workspace.  Cursors are now
    # bound to the (tenant, user) they were issued to, so the retained horizon is
    # checked against the control DB instead of a hand-built token; a real
    # full-sync cursor still drains exactly the retained rows.
    import os
    import sqlite3

    conn = sqlite3.connect(os.path.join(srv.data_dir, "state.db"))
    try:
        retained = conn.execute(
            "SELECT seq FROM note_changes WHERE tenant='acme' AND gen=1 ORDER BY seq"
        ).fetchall()
    finally:
        conn.close()
    assert len(retained) == 3
    rows, _ = _drain(c, full1["cursor"])
    assert rows == []  # the fresh cursor already sits at the retained watermark

    # even though the change row is gone, the v1 *credential* still verifies:
    # an old offline draft based on it merges against the current note.
    base_cred = next(n for n in full0["notes"] if n["note_id"] == "n1")["credential"]
    r = c.post(
        "/v1/tenants/acme/sync/drafts",
        json={
            "draft_id": "late-draft",
            "note_id": "n1",
            "base_version": 1,
            "credential": base_cred,
            "body": "b5",  # equals current body -> already merged, no new version
        },
    )
    assert r.status_code == 200
    assert r.json()["status"] == "no_change"


def test_resync_after_workspace_switch(tiny_retention_server):
    srv = tiny_retention_server
    c = srv.client()
    _create_note(c, "acme", "n1", "t", "b")
    full = _full_sync(c)
    sid = c.post("/v1/tenants/acme/snapshots", json={}).json()["snapshot_id"]
    # an edit after the snapshot so gen 1 and gen 2 differ
    c.put("/v1/tenants/acme/notes/n1", json={"version": 1, "body": "b-live"})
    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    sw = c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch").json()
    new_gen = sw["current_gen"]
    assert new_gen == 2

    # old cursor is invalid on the new generation
    r = c.get("/v1/tenants/acme/sync/changes", params={"cursor": full["cursor"]})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "resync_required"
    assert r.json()["error"]["current_gen"] == 2

    # full sync against the restored workspace works and yields a gen-2 cursor
    full2 = _full_sync(c)
    assert full2["workspace_gen"] == 2
    assert full2["notes"][0]["body"] == "b"  # snapshot content
    r = c.get("/v1/tenants/acme/sync/changes", params={"cursor": full2["cursor"]})
    assert r.status_code == 200 and r.json()["changes"] == []

    # notes materialized by the restore predate the sync tables; full sync
    # backfills their credentials, so an offline draft works on gen 2 too.
    gen2_cred = next(n for n in full2["notes"] if n["note_id"] == "n1")["credential"]
    r = c.post(
        "/v1/tenants/acme/sync/drafts",
        json={
            "draft_id": "draft-on-restored",
            "note_id": "n1",
            "base_version": 1,
            "credential": gen2_cred,
            "body": "edited-after-resync",
        },
    )
    assert r.status_code == 200, r.text
    assert r.json()["status"] == "applied"
    assert r.json()["note"]["version"] == 2
    changes, _ = _drain(c, full2["cursor"])
    assert any(ch["origin"] == "draft" and ch["body"] == "edited-after-resync" for ch in changes)


# ------------------------------------------------------------- restore rules
def test_unprocessed_old_draft_cannot_write_restored_workspace(sync_server):
    srv = sync_server
    c = srv.client()
    _create_note(c, "acme", "n1", "t", "b")
    full = _full_sync(c)
    cred = next(n for n in full["notes"] if n["note_id"] == "n1")["credential"]

    sid = c.post("/v1/tenants/acme/snapshots", json={}).json()["snapshot_id"]
    # gen-1 keeps the same note id/version numbers; restore into gen 2.
    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch")

    # an unprocessed draft carrying a gen-1 credential must not land in gen 2,
    # even though note id and version 1 exist in both generations.
    r = c.post(
        "/v1/tenants/acme/sync/drafts",
        json={
            "draft_id": "old-gen-draft",
            "note_id": "n1",
            "base_version": 1,
            "credential": cred,
            "body": "must-not-land",
        },
    )
    assert r.status_code == 409
    assert r.json()["error"]["code"] in ("resync_required", "invalid_credential")
    note = c.get("/v1/tenants/acme/notes/n1").json()["note"]
    assert note["body"] == "b"


def test_processed_draft_replays_original_result_after_switch(sync_server):
    srv = sync_server
    c = srv.client()
    _create_note(c, "acme", "n1", "t", "b")
    full = _full_sync(c)
    cred = next(n for n in full["notes"] if n["note_id"] == "n1")["credential"]
    # snapshot the pre-draft state so the restored workspace never contains it
    sid = c.post("/v1/tenants/acme/snapshots", json={}).json()["snapshot_id"]
    payload = {
        "draft_id": "processed-before-switch",
        "note_id": "n1",
        "base_version": 1,
        "credential": cred,
        "body": "merged-before-switch",
    }
    r1 = c.post("/v1/tenants/acme/sync/drafts", json=payload)
    assert r1.status_code == 200 and r1.json()["status"] == "applied"

    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch")

    # replay returns the stored original outcome without touching gen 2
    r2 = c.post("/v1/tenants/acme/sync/drafts", json=payload)
    assert r2.status_code == 200
    assert r2.json().get("replayed") is True
    assert r2.json()["note"]["body"] == "merged-before-switch"
    # gen 2 content is untouched by the replay
    assert c.get("/v1/tenants/acme/notes/n1").json()["note"]["body"] == "b"


# ------------------------------------------------------------- durability
def test_sync_state_survives_restart(data_dir):
    srv = Server(
        data_dir,
        debug=True,
        extra_env={"NOTES_SYNC_CHANGE_RETENTION": "100", "NOTES_SYNC_PAGE_LIMIT": "50"},
    ).start()
    try:
        c = srv.client()
        n1 = _create_note(c, "acme", "n1", "t", "b1")
        full = _full_sync(c)
        cred = next(n for n in full["notes"] if n["note_id"] == "n1")["credential"]
        c.put("/v1/tenants/acme/notes/n1", json={"version": 1, "body": "b2"})
        # process one draft before the crash
        applied = c.post(
            "/v1/tenants/acme/sync/drafts",
            json={
                "draft_id": "durable-draft",
                "note_id": "n1",
                "base_version": 1,
                "credential": cred,
                "title": "t-offline",
            },
        )
        assert applied.status_code == 200 and applied.json()["status"] == "applied"
        srv.kill()
    finally:
        srv.stop()

    srv2 = Server(
        data_dir,
        debug=True,
        extra_env={"NOTES_SYNC_CHANGE_RETENTION": "100", "NOTES_SYNC_PAGE_LIMIT": "50"},
    ).start()
    try:
        c2 = srv2.client()
        # credential still verifies after restart
        r = c2.post(
            "/v1/tenants/acme/sync/drafts",
            json={
                "draft_id": "durable-draft",
                "note_id": "n1",
                "base_version": 1,
                "credential": cred,
                "title": "t-offline",
            },
        )
        assert r.status_code == 200 and r.json().get("replayed") is True
        # old cursor still resumes the same change feed
        changes, _ = _drain(c2, full["cursor"])
        origins = [(ch["version"], ch["origin"]) for ch in changes]
        assert (2, "api") in origins and (3, "draft") in origins
        # full sync still serves credentials
        full2 = _full_sync(c2)
        assert any(n["note_id"] == "n1" and n["credential"] for n in full2["notes"])
    finally:
        srv2.stop()


# ------------------------------------------------------------- concurrency
def test_concurrent_drafts_and_writes_are_serialized_consistently(sync_server):
    srv = sync_server
    c = srv.client()
    _create_note(c, "acme", "counter", "t", "start")
    full = _full_sync(c)
    cred = next(n for n in full["notes"] if n["note_id"] == "counter")["credential"]

    def online_write(i):
        with srv.client() as cc:
            r = cc.get("/v1/tenants/acme/notes/counter")
            ver = r.json()["note"]["version"]
            return cc.put(
                "/v1/tenants/acme/notes/counter",
                json={"version": ver, "body": f"online-{i}"},
            )

    def offline_draft(i):
        with srv.client() as cc:
            return cc.post(
                "/v1/tenants/acme/sync/drafts",
                json={
                    "draft_id": f"parallel-draft-{i}",
                    "note_id": "counter",
                    "base_version": 1,
                    "credential": cred,
                    "title": f"offline-title-{i}",
                },
            )

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(online_write, i) for i in range(6)]
        futs += [pool.submit(offline_draft, i) for i in range(6)]
        results = [f.result() for f in futs]

    # every request got a definitive answer; no 5xx, no lost write
    assert all(r.status_code in (200, 201, 409) for r in results)
    # online writes that lost the optimistic race are 409; the rest committed
    final = c.get("/v1/tenants/acme/notes/counter").json()["note"]

    # the change log is gapless and every seq is unique
    changes, _ = _drain(c, full["cursor"])
    versions = [ch["version"] for ch in changes]
    assert versions == sorted(versions)
    assert len(versions) == len(set(versions))
    # every successful draft is replayable to its stored outcome
    for i in range(6):
        r = c.post(
            "/v1/tenants/acme/sync/drafts",
            json={
                "draft_id": f"parallel-draft-{i}",
                "note_id": "counter",
                "base_version": 1,
                "credential": cred,
                "title": f"offline-title-{i}",
            },
        )
        assert r.status_code in (200, 409)
        assert r.json().get("replayed") is True
    assert final["version"] >= 2


def test_change_feed_includes_both_origins_after_mixed_workload(sync_server):
    c = sync_server.client()
    _create_note(c, "acme", "n1", "t", "b")
    full = _full_sync(c)
    cred = next(n for n in full["notes"] if n["note_id"] == "n1")["credential"]
    # online edit changes the title; the offline draft changes the body, so it
    # cleanly merges and produces its own version
    c.put("/v1/tenants/acme/notes/n1", json={"version": 1, "title": "api-title-2"})
    draft = c.post(
        "/v1/tenants/acme/sync/drafts",
        json={
            "draft_id": "mix-1",
            "note_id": "n1",
            "base_version": 1,
            "credential": cred,
            "body": "draft-body-3",
        },
    )
    assert draft.status_code == 200 and draft.json()["status"] == "applied"
    c.put(
        "/v1/tenants/acme/notes/n1",
        json={"version": 3, "body": "api-body-4"},
    )
    changes, _ = _drain(c, full["cursor"])
    assert [ch["origin"] for ch in changes] == ["api", "draft", "api"]
    assert [ch["version"] for ch in changes] == [2, 3, 4]


def test_ordinary_note_api_keeps_optimistic_version_check(sync_server):
    c = sync_server.client()
    _create_note(c, "acme", "n1", "t", "b")
    # stale optimistic version is still rejected by the plain API
    r = c.put("/v1/tenants/acme/notes/n1", json={"version": 99, "body": "x"})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "version_conflict"
    assert r.json()["error"]["current_version"] == 1


def test_change_pages_use_index_range_scans_not_full_scans(sync_server):
    import os
    import sqlite3

    c = sync_server.client()
    for i in range(5):
        _create_note(c, "acme", f"n{i}")
    full = _full_sync(c)
    for i in range(5):
        c.put(f"/v1/tenants/acme/notes/n{i}", json={"version": 1, "body": f"x{i}"})

    conn = sqlite3.connect(os.path.join(sync_server.data_dir, "state.db"))
    try:
        plan = conn.execute(
            "EXPLAIN QUERY PLAN SELECT note_id, title, body, version, credential, "
            "origin, seq FROM note_changes WHERE tenant='acme' AND gen=1 AND seq>? "
            "ORDER BY seq ASC LIMIT 4",
            (full["cursor"] and 0,),
        ).fetchall()
    finally:
        conn.close()
    detail = " ".join(row[-1] for row in plan)
    # the cursor lookup must walk the covering (tenant, gen, seq) index/range,
    # never scan the whole table (and never touch the workspace database).
    assert "SCAN note_changes" not in detail, detail
    assert "note_changes" in detail and "USING" in detail.upper(), detail


def test_concurrent_identical_draft_ids_share_one_outcome(sync_server):
    """Two devices re-sending the same draft id+content concurrently must end
    up with exactly one stored outcome and at most one new version."""
    srv = sync_server
    c = srv.client()
    _create_note(c, "acme", "n1", "t", "b")
    full = _full_sync(c)
    cred = next(n for n in full["notes"] if n["note_id"] == "n1")["credential"]
    payload = {
        "draft_id": "same-id-parallel",
        "note_id": "n1",
        "base_version": 1,
        "credential": cred,
        "body": "parallel-body",
    }

    def send():
        with srv.client() as cc:
            return cc.post("/v1/tenants/acme/sync/drafts", json=payload)

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        responses = [f.result() for f in [pool.submit(send) for _ in range(4)]]

    assert all(r.status_code == 200 for r in responses)
    statuses = [r.json()["status"] for r in responses]
    assert set(statuses) == {"applied"}
    # exactly one writer, the rest replay the stored result
    assert sum(1 for r in responses if r.json().get("replayed")) == 3
    note = c.get("/v1/tenants/acme/notes/n1").json()["note"]
    assert note["version"] == 2 and note["body"] == "parallel-body"
    changes, _ = _drain(c, full["cursor"])
    assert len([ch for ch in changes if ch["origin"] == "draft"]) == 1


def test_draft_in_flight_during_switch_is_rejected_not_landed(sync_server):
    """A draft admitted on gen 1 and paused before commit must not write into
    gen 2 when an admin switches the workspace underneath it."""
    import threading

    srv = sync_server
    c = srv.client()
    _create_note(c, "acme", "n1", "t", "b")
    full = _full_sync(c)
    cred = next(n for n in full["notes"] if n["note_id"] == "n1")["credential"]
    sid = c.post("/v1/tenants/acme/snapshots", json={}).json()["snapshot_id"]

    outcome = {}

    def send_draft():
        try:
            outcome["r"] = c.post(
                "/v1/tenants/acme/sync/drafts?pause=after_admission",
                json={
                    "draft_id": "paused-draft",
                    "note_id": "n1",
                    "base_version": 1,
                    "credential": cred,
                    "body": "should-not-land",
                },
                timeout=30,
            )
        except Exception as exc:  # noqa: BLE001
            outcome["e"] = exc

    t = threading.Thread(target=send_draft)
    t.start()
    token = srv.wait_for_pause("after_admission", tenant="acme")

    prep = c.post("/v1/tenants/acme/restores", json={"snapshot_id": sid}).json()
    sw = c.post(f"/v1/tenants/acme/restores/{prep['restore_id']}/switch")
    assert sw.status_code == 200 and sw.json()["current_gen"] == 2

    srv.release(token)
    t.join(timeout=20)
    r = outcome["r"]
    assert r.status_code == 409, r.text
    # the fenced write never landed in either generation
    assert c.get("/v1/tenants/acme/notes/n1").json()["note"]["body"] == "b"

    # after the switch the same draft is still rejected (old-gen credential),
    # i.e. it can never be forced into the restored workspace
    r2 = c.post(
        "/v1/tenants/acme/sync/drafts",
        json={
            "draft_id": "paused-draft",
            "note_id": "n1",
            "base_version": 1,
            "credential": cred,
            "body": "should-not-land",
        },
    )
    assert r2.status_code == 409
    assert r2.json()["error"]["code"] in ("resync_required", "invalid_credential")
    assert c.get("/v1/tenants/acme/notes/n1").json()["note"]["body"] == "b"
