"""Member sharing: per-tenant owners, per-note grants, visibility and sync.

The service runs behind a trusted gateway that presents ``X-User-ID``.  These
end-to-end tests (real server subprocesses, real SQLite files) cover:

* identity requirements and deployment-configured owners;
* reader/editor grant, role change, revoke and idempotent re-submission;
* the same visibility rule on list, single read, streaming read and download;
* owner-only note creation, attachment writes and tenant administration;
* per-member full sync / change paging in commit order, never skipping a
  not-yet-delivered visible change, and bound (tenant, user) cursors;
* cursor invalidation on grant add/change/revoke, including revoke followed by
* an identical re-grant, while other members keep following their feed;
* draft credential claims: first draft needs current editor rights, a
  permission change forces re-claim, and processed drafts only replay for the
  original submitter with identical content (also after a revoke);
* commit-order races between revoke and text write, and a revocation landing
  before a read/download starts;
* durability across a process restart;
* workspace restore: grants keep applying by note id, snapshot grants are not
  restored, and old-workspace cursors/unprocessed drafts stay invalid.
"""

from __future__ import annotations

import os
import threading

import httpx
import pytest

from harness import Server  # noqa: F401  (data_dir fixture comes via conftest)

OWNER = "owner-1"
TENANT = "acme"
READER = "ruth"
EDITOR = "edith"
OUTSIDER = "oscar"


# --------------------------------------------------------------------- fixtures
@pytest.fixture()
def srv(data_dir):
    server = Server(data_dir, debug=True).start()
    try:
        yield server
    finally:
        server.stop()


@pytest.fixture()
def page_srv(data_dir):
    # Small change page so multi-page member feeds are exercised.
    server = Server(
        data_dir,
        debug=True,
        extra_env={"NOTES_SYNC_PAGE_LIMIT": "2", "NOTES_SYNC_CHANGE_RETENTION": "1000"},
    ).start()
    try:
        yield server
    finally:
        server.stop()


# --------------------------------------------------------------------- helpers
def member_url(note_id: str, user_id: str) -> str:
    return f"/v1/tenants/{TENANT}/notes/{note_id}/members/{user_id}"


def grant(c: httpx.Client, note_id: str, user_id: str, role: str):
    r = c.put(member_url(note_id, user_id), json={"role": role})
    assert r.status_code == 200, r.text
    return r.json()


def revoke(c: httpx.Client, note_id: str, user_id: str):
    r = c.delete(member_url(note_id, user_id))
    assert r.status_code == 200, r.text
    return r.json()


def create_note(c: httpx.Client, note_id: str, body: str = "seed", title: str = "t"):
    r = c.post(
        f"/v1/tenants/{TENANT}/notes",
        json={"note_id": note_id, "title": title, "body": body},
    )
    assert r.status_code == 201, r.text
    return r.json()["note"]


def update(c: httpx.Client, note_id: str, version: int, body: str):
    return c.put(
        f"/v1/tenants/{TENANT}/notes/{note_id}",
        json={"version": version, "body": body},
    )


def full_sync(c: httpx.Client):
    r = c.get(f"/v1/tenants/{TENANT}/sync/full")
    assert r.status_code == 200, r.text
    return r.json()


def drain(c: httpx.Client, cursor: str):
    """Follow next_cursor until caught up; return all delivered changes."""
    seen = []
    for _ in range(1000):
        r = c.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": cursor})
        assert r.status_code == 200, r.text
        page = r.json()
        seen.extend(page["changes"])
        cursor = page["next_cursor"]
        if not page["has_more"]:
            return seen, cursor
    raise AssertionError("change feed never caught up")


# ------------------------------------------------------------- identity/owners
def test_missing_identity_is_rejected_for_every_resource(srv):
    c = srv.client(user=None)
    # No X-User-ID: rejected before any tenant resource is touched, no content.
    for path, method in [
        (f"/v1/tenants/{TENANT}/notes", "GET"),
        (f"/v1/tenants/{TENANT}/sync/full", "GET"),
        (f"/v1/tenants/{TENANT}/quota", "GET"),
        (f"/v1/tenants/{TENANT}", "GET"),
    ]:
        r = c.request(method, path)
        assert r.status_code == 401, (path, r.text)
        assert r.json()["error"]["code"] == "identity_required"
    r = c.post(f"/v1/tenants/{TENANT}/notes", json={"note_id": "x"})
    assert r.status_code == 401
    # health and the tenant directory stay usable without identity
    assert httpx.get(srv.base + "/healthz", timeout=5).status_code == 200


def test_tenant_without_configured_owner_is_closed(data_dir):
    # A tenant absent from the deployment owner mapping is never accessible.
    srv = Server(data_dir, debug=True).start()
    try:
        c = srv.client()
        r = c.get("/v1/tenants/unowned/notes")
        assert r.status_code == 403
        assert r.json()["error"]["code"] == "tenant_owner_not_configured"
        r = c.post("/v1/tenants/unowned/notes", json={"note_id": "n1"})
        assert r.status_code == 403
        # the workspace row may be auto-provisioned but it carries no owner
        import sqlite3

        conn = sqlite3.connect(os.path.join(data_dir, "state.db"))
        try:
            owner = conn.execute(
                "SELECT owner_id FROM tenants WHERE tenant='unowned'"
            ).fetchone()[0]
        finally:
            conn.close()
        assert owner is None
    finally:
        srv.stop()


def test_owner_rule_reapplied_to_existing_tenant_after_config_change(data_dir):
    # First deployment: no owner for 'acme' yet.  Start with an empty mapping.
    srv = Server(data_dir, debug=True, tenant_owners={}).start()
    try:
        c = srv.client()
        assert c.get(f"/v1/tenants/{TENANT}/notes").status_code == 403
    finally:
        srv.stop()
    # Redeploy with an owner mapping: the same (existing) tenant now opens.
    srv2 = Server(data_dir, debug=True, tenant_owners={TENANT: OWNER}).start()
    try:
        c = srv2.client()
        r = c.post(f"/v1/tenants/{TENANT}/notes", json={"note_id": "n1", "body": "b"})
        assert r.status_code == 201, r.text
    finally:
        srv2.stop()


def test_outsider_without_grant_cannot_access_tenant(srv):
    c = srv.client()
    create_note(c, "n1")
    other = srv.client(OUTSIDER)
    r = other.get(f"/v1/tenants/{TENANT}/notes")
    assert r.status_code == 403
    assert r.json()["error"]["code"] == "access_denied"
    assert r.json().get("notes") is None
    r = other.get(f"/v1/tenants/{TENANT}/notes/n1")
    assert r.status_code == 403 and "body" not in r.text


# ----------------------------------------------------------------- grant CRUD
def test_grant_idempotent_then_role_change_and_revoke(srv):
    c = srv.client()
    n1 = create_note(c, "n1")
    first = grant(c, "n1", READER, "reader")
    assert first["status"] == "granted" and first["grant_epoch"] == 1 and first["changed"] is True

    # identical re-submission: no new permission change.
    again = grant(c, "n1", READER, "reader")
    assert again["status"] == "unchanged" and again["changed"] is False
    assert again["grant_epoch"] == 1

    changed = grant(c, "n1", READER, "editor")
    assert changed["status"] == "role_changed" and changed["grant_epoch"] == 2

    back = grant(c, "n1", READER, "reader")
    assert back["grant_epoch"] == 3

    gone = revoke(c, "n1", READER)
    assert gone["status"] == "revoked" and gone["previous_role"] == "reader"
    # revoking again is idempotent
    assert revoke(c, "n1", READER)["status"] == "absent"

    # owner can inspect the membership
    r = c.get(f"/v1/tenants/{TENANT}/notes/n1/members")
    assert r.status_code == 200 and r.json()["members"] == []
    assert n1["note_id"] == "n1"


def test_grant_requires_existing_note_and_owner_caller(srv):
    c = srv.client()
    create_note(c, "n1")
    grant(c, "n1", READER, "reader")
    member = srv.client(READER)
    # members cannot manage grants
    r = member.put(member_url("n1", "x"), json={"role": "reader"})
    assert r.status_code == 403 and r.json()["error"]["code"] == "owner_required"
    r = member.delete(member_url("n1", READER))
    assert r.status_code == 403
    # owner cannot be granted a role (already has full access)
    r = c.put(member_url("n1", OWNER), json={"role": "reader"})
    assert r.status_code == 409 and r.json()["error"]["code"] == "grant_to_owner"
    # grant on a missing note
    r = c.put(member_url("missing", READER), json={"role": "reader"})
    assert r.status_code == 404 and r.json()["error"]["code"] == "note_not_found"
    # bad role
    r = c.put(member_url("n1", READER), json={"role": "admin"})
    assert r.status_code == 400 and r.json()["error"]["code"] == "invalid_role"


# -------------------------------------------------------------- read visibility
def test_reader_visibility_identical_on_list_single_stream(srv):
    c = srv.client()
    create_note(c, "n1", "body-1")
    create_note(c, "n2", "body-2")
    grant(c, "n1", READER, "reader")
    r = srv.client(READER)

    listed = r.get(f"/v1/tenants/{TENANT}/notes")
    assert listed.status_code == 200
    ids = {n["note_id"] for n in listed.json()["notes"]}
    assert ids == {"n1"}  # n2 never appears, no bodies leak

    assert r.get(f"/v1/tenants/{TENANT}/notes/n1").json()["note"]["body"] == "body-1"
    denied = r.get(f"/v1/tenants/{TENANT}/notes/n2")
    assert denied.status_code == 403 and "body-2" not in denied.text

    # streaming read obeys the same visibility rule and streams the content
    streamed = r.get(f"/v1/tenants/{TENANT}/notes/n1", params={"stream": 1})
    assert streamed.status_code == 200
    assert "body-1" in streamed.text
    denied_stream = r.get(f"/v1/tenants/{TENANT}/notes/n2", params={"stream": 1})
    assert denied_stream.status_code == 403

    # owner still sees everything
    owner_ids = {n["note_id"] for n in c.get(f"/v1/tenants/{TENANT}/notes").json()["notes"]}
    assert owner_ids == {"n1", "n2"}


def test_reader_can_download_current_attachment_only(srv):
    import hashlib

    c = srv.client()
    data = b"shared-pdf-bytes"
    digest = hashlib.sha256(data).hexdigest()
    r = c.post(
        f"/v1/tenants/{TENANT}/uploads",
        json={"upload_id": "up1", "size_bytes": len(data), "sha256": digest},
    )
    assert r.status_code == 201, r.text
    r = c.put(f"/v1/tenants/{TENANT}/uploads/up1/content", content=data)
    assert r.status_code == 200
    create_note(c, "n1")
    r = c.put(
        f"/v1/tenants/{TENANT}/notes/n1",
        json={
            "version": 1,
            "attachments": [{"upload_id": "up1", "attachment_id": "a1", "filename": "f.bin"}],
        },
    )
    assert r.status_code == 200
    grant(c, "n1", READER, "reader")
    member = srv.client(READER)

    got = member.get(
        f"/v1/tenants/{TENANT}/notes/n1/attachments/a1/download"
    )
    assert got.status_code == 200 and got.content == data

    # an attachment of a note the member cannot see is not downloadable
    create_note(c, "n2")
    r = c.put(
        f"/v1/tenants/{TENANT}/notes/n2",
        json={
            "version": 1,
            "attachments": [{"upload_id": "up1", "attachment_id": "a2", "filename": "g.bin"}],
        },
    )
    assert r.status_code == 200
    denied = member.get(
        f"/v1/tenants/{TENANT}/notes/n2/attachments/a2/download"
    )
    assert denied.status_code == 403
    # an error envelope, never blob bytes
    assert denied.headers["content-type"].startswith("application/json")
    assert data not in denied.content


def test_management_and_writes_are_owner_only(srv):
    c = srv.client()
    create_note(c, "n1")
    grant(c, "n1", READER, "reader")
    member = srv.client(READER)

    # reader cannot create notes, upload, change quota, snapshot or restore
    assert member.post(f"/v1/tenants/{TENANT}/notes", json={"note_id": "n9"}).status_code == 403
    assert member.get(f"/v1/tenants/{TENANT}/quota").status_code == 403
    assert member.put(f"/v1/tenants/{TENANT}/quota", json={"quota_bytes": 1}).status_code == 403
    assert member.post(f"/v1/tenants/{TENANT}/snapshots", json={}).status_code == 403
    assert member.get(f"/v1/tenants/{TENANT}/snapshots").status_code == 403
    assert member.get(f"/v1/tenants/{TENANT}").status_code == 403
    assert member.post(
        f"/v1/tenants/{TENANT}/uploads",
        json={"upload_id": "u", "size_bytes": 1, "sha256": "0" * 64},
    ).status_code == 403


# ------------------------------------------------------------- editor abilities
def test_editor_can_edit_reader_cannot(srv):
    c = srv.client()
    create_note(c, "n1")
    grant(c, "n1", READER, "reader")
    grant(c, "n1", EDITOR, "editor")
    ruth = srv.client(READER)
    edith = srv.client(EDITOR)

    r = ruth.put(f"/v1/tenants/{TENANT}/notes/n1", json={"version": 1, "body": "ruth-edit"})
    assert r.status_code == 403 and r.json()["error"]["code"] == "editor_required"

    r = edith.put(f"/v1/tenants/{TENANT}/notes/n1", json={"version": 1, "body": "edith-edit"})
    assert r.status_code == 200, r.text
    assert r.json()["note"]["version"] == 2
    # the reader observes the committed content
    assert ruth.get(f"/v1/tenants/{TENANT}/notes/n1").json()["note"]["body"] == "edith-edit"


# ------------------------------------------------------------- member sync feed
def test_full_sync_delivers_only_visible_notes(srv):
    c = srv.client()
    create_note(c, "n1", "one")
    create_note(c, "n2", "two")
    create_note(c, "n3", "three")
    grant(c, "n2", READER, "reader")
    member = srv.client(READER)

    full = full_sync(member)
    assert {n["note_id"] for n in full["notes"]} == {"n2"}
    assert full["notes"][0]["body"] == "two"

    # owner's full sync still contains all notes and a different (owner) cursor
    owner_full = full_sync(c)
    assert {n["note_id"] for n in owner_full["notes"]} == {"n1", "n2", "n3"}
    assert owner_full["cursor"] != full["cursor"]


def test_change_feed_commit_order_visibility_and_no_skips(page_srv):
    srv = page_srv
    c = srv.client()
    create_note(c, "n1")
    grant(c, "n1", READER, "reader")
    member = srv.client(READER)
    full = full_sync(member)
    cursor = full["cursor"]

    # Owner writes alternate between a visible note (n1) and hidden ones; pages
    # are capped at 2 rows by the deployment config.
    for i in range(1, 7):
        note = "n1" if i % 2 == 1 else f"hidden-{i}"
        if note != "n1":
            create_note(c, note, f"hidden body {i}")
        else:
            cur = c.get(f"/v1/tenants/{TENANT}/notes/n1").json()["note"]
            r = update(c, "n1", cur["version"], f"n1 rev {i}")
            assert r.status_code == 200

    changes, _ = drain(member, cursor)
    # Only the three n1 edits are delivered, in global commit order, and none
    # of the hidden note changes were skipped past.
    assert [ch["note_id"] for ch in changes] == ["n1", "n1", "n1"]
    assert [ch["body"] for ch in changes] == ["n1 rev 1", "n1 rev 3", "n1 rev 5"]
    # seqs are strictly increasing despite hidden rows between them
    seqs = [ch["version"] for ch in changes]
    assert seqs == sorted(seqs) and len(seqs) == len(set(seqs))


def test_cursor_is_bound_to_tenant_and_user(srv):
    c = srv.client()
    create_note(c, "n1")
    grant(c, "n1", READER, "reader")
    grant(c, "n1", "neighbour", "reader")
    ruth = srv.client(READER)
    neighbour = srv.client("neighbour")
    token = full_sync(ruth)["cursor"]

    # an outsider without any grant is rejected at admission, before the cursor
    oscar = srv.client(OUTSIDER)
    r = oscar.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": token})
    assert r.status_code == 403
    assert r.json()["error"]["code"] == "access_denied"

    # another member of the same tenant cannot present ruth's bound cursor
    r = neighbour.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": token})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "resync_required"

    # the owner cannot use the member's token either (no owner cursor row)
    r = c.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": token})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "resync_required"

    # a tampered/foreign token is a malformed cursor
    r = ruth.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": token[:-2] + "xx"})
    assert r.status_code == 400 and r.json()["error"]["code"] == "invalid_cursor"


# ------------------------------------------------- grant changes invalidate sync
def test_grant_change_invalidates_member_cursor_but_not_others(srv):
    c = srv.client()
    create_note(c, "n1")
    create_note(c, "n2")
    grant(c, "n1", READER, "reader")
    grant(c, "n2", READER, "reader")
    ruth = srv.client(READER)
    # edith holds both notes so she can observe n1's change on her own cursor
    grant(c, "n1", EDITOR, "reader")
    grant(c, "n2", EDITOR, "editor")
    edith = srv.client(EDITOR)
    r_cursor = full_sync(ruth)["cursor"]
    e_cursor = full_sync(edith)["cursor"]

    # a write happens, then ruth's role on n1 changes -> her cursor is dead
    update(c, "n1", 1, "after-grant")
    grant(c, "n1", READER, "editor")

    r = ruth.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": r_cursor})
    assert r.status_code == 409 and r.json()["error"]["code"] == "resync_required"

    # edith's unrelated grants keep a perfectly usable cursor and get the change
    r = edith.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": e_cursor})
    assert r.status_code == 200, r.text
    assert [ch["note_id"] for ch in r.json()["changes"]] == ["n1"]

    # ruth must full-sync again; after that the new cursor works
    fresh = full_sync(ruth)
    assert {n["note_id"] for n in fresh["notes"]} == {"n1", "n2"}
    r = ruth.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": fresh["cursor"]})
    assert r.status_code == 200 and r.json()["changes"] == []


def test_epochs_are_monotonic_across_notes_and_revocations(srv):
    c = srv.client()
    create_note(c, "n1")
    create_note(c, "n2")
    e1 = grant(c, "n1", EDITOR, "editor")["grant_epoch"]
    e2 = grant(c, "n2", EDITOR, "editor")["grant_epoch"]
    e3 = grant(c, "n1", EDITOR, "reader")["grant_epoch"]
    assert e1 < e2 < e3
    revoke(c, "n1", EDITOR)
    # re-grant on n1 after a revoke continues above every earlier epoch
    e4 = grant(c, "n1", EDITOR, "editor")["grant_epoch"]
    assert e4 > e3
    # idempotent re-submission still does not move the epoch
    assert grant(c, "n1", EDITOR, "editor")["grant_epoch"] == e4


def test_revoke_then_identical_regrant_still_forces_full_sync(srv):
    c = srv.client()
    create_note(c, "n1")
    grant(c, "n1", READER, "reader")
    ruth = srv.client(READER)
    old_cursor = full_sync(ruth)["cursor"]

    revoke(c, "n1", READER)
    # while revoked the member cannot even enter the tenant
    assert ruth.get(f"/v1/tenants/{TENANT}/notes/n1").status_code == 403

    # immediate re-grant with the SAME role: still a brand-new epoch
    view = grant(c, "n1", READER, "reader")
    assert view["grant_epoch"] == 2 and view["changed"] is True
    r = ruth.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": old_cursor})
    assert r.status_code == 409 and r.json()["error"]["code"] == "resync_required"
    # full sync restores service
    assert full_sync(ruth)["notes"][0]["note_id"] == "n1"


def test_revocation_before_response_start_blocks_read_and_download(srv):
    import hashlib

    c = srv.client()
    data = b"download-me"
    digest = hashlib.sha256(data).hexdigest()
    c.post(
        f"/v1/tenants/{TENANT}/uploads",
        json={"upload_id": "up", "size_bytes": len(data), "sha256": digest},
    )
    c.put(f"/v1/tenants/{TENANT}/uploads/up/content", content=data)
    create_note(c, "n1")
    c.put(
        f"/v1/tenants/{TENANT}/notes/n1",
        json={"version": 1, "attachments": [{"upload_id": "up", "attachment_id": "a1"}]},
    )
    grant(c, "n1", READER, "reader")
    ruth = srv.client(READER)

    # gate the streaming read before its first byte, revoke, then release
    outcome = {}

    def read_stream():
        outcome["r"] = ruth.get(
            f"/v1/tenants/{TENANT}/notes/n1",
            params={"stream": 1, "pause": "read_before_stream"},
            timeout=30,
        )

    t = threading.Thread(target=read_stream)
    t.start()
    token = srv.wait_for_pause("read_before_stream", tenant=TENANT)
    revoke(c, "n1", READER)
    srv.release(token)
    t.join(timeout=20)
    assert outcome["r"].status_code == 403

    # same rule for a download whose pin transaction starts after the revoke
    r = ruth.get(f"/v1/tenants/{TENANT}/notes/n1/attachments/a1/download")
    assert r.status_code == 403
    assert r.headers["content-type"].startswith("application/json")
    assert data not in r.content


def test_started_stream_finishes_after_revoke(srv):
    c = srv.client()
    create_note(c, "n1", "streamed-body")
    grant(c, "n1", READER, "reader")
    ruth = srv.client(READER)

    outcome = {}

    def read_stream():
        outcome["r"] = ruth.get(
            f"/v1/tenants/{TENANT}/notes/n1",
            params={"stream": 1, "pause": "read_mid_stream"},
            timeout=30,
        )

    t = threading.Thread(target=read_stream)
    t.start()
    token = srv.wait_for_pause("read_mid_stream", tenant=TENANT)
    revoke(c, "n1", READER)  # after the first chunk was produced
    srv.release(token)
    t.join(timeout=20)
    r = outcome["r"]
    assert r.status_code == 200
    assert "streamed-body" in r.text


# ------------------------------------------------------------- drafts & claims
def _editor_base(srv: httpx.Client, note_id: str = "n1", user: str = EDITOR):
    member = srv.client(user)
    full = full_sync(member)
    base = next(n for n in full["notes"] if n["note_id"] == note_id)
    return member, base, full["cursor"]


def test_member_draft_requires_current_editor_and_claimed_credential(srv):
    c = srv.client()
    create_note(c, "n1", "orig")
    grant(c, "n1", EDITOR, "editor")
    edith, base, _ = _editor_base(srv)

    # an outsider cannot even reach the draft endpoint (no tenant access);
    # instead show that an unclaimed credential fails for a freshly granted
    # second editor.
    grant(c, "n1", "edith2", "editor")
    edith2 = srv.client("edith2")
    r = edith2.post(
        f"/v1/tenants/{TENANT}/sync/drafts",
        json={
            "draft_id": "unclaimed",
            "note_id": "n1",
            "base_version": base["version"],
            "credential": base["credential"],
            "body": "sneak",
        },
    )
    assert r.status_code == 409 and r.json()["error"]["code"] == "invalid_credential"

    # the original editor's claimed credential works
    r = edith.post(
        f"/v1/tenants/{TENANT}/sync/drafts",
        json={
            "draft_id": "d1",
            "note_id": "n1",
            "base_version": base["version"],
            "credential": base["credential"],
            "body": "draft-body",
        },
    )
    assert r.status_code == 200 and r.json()["status"] == "applied"
    assert c.get(f"/v1/tenants/{TENANT}/notes/n1").json()["note"]["body"] == "draft-body"

    # a reader's draft is rejected even with a claimed credential
    grant(c, "n1", READER, "reader")
    ruth = srv.client(READER)
    rfull = full_sync(ruth)
    rbase = next(n for n in rfull["notes"] if n["note_id"] == "n1")
    r = ruth.post(
        f"/v1/tenants/{TENANT}/sync/drafts",
        json={
            "draft_id": "reader-draft",
            "note_id": "n1",
            "base_version": rbase["version"],
            "credential": rbase["credential"],
            "body": "nope",
        },
    )
    assert r.status_code == 403 and r.json()["error"]["code"] == "editor_required"


def test_permission_change_requires_reclaim_then_draft_works(srv):
    c = srv.client()
    create_note(c, "n1", "orig")
    grant(c, "n1", EDITOR, "editor")
    edith, base, _ = _editor_base(srv)
    old_credential = base["credential"]

    # downgrade then re-upgrade: every change bumps the epoch
    grant(c, "n1", EDITOR, "reader")
    grant(c, "n1", EDITOR, "editor")

    # the credential claimed under the old epoch is dead
    r = edith.post(
        f"/v1/tenants/{TENANT}/sync/drafts",
        json={
            "draft_id": "stale-claim",
            "note_id": "n1",
            "base_version": base["version"],
            "credential": old_credential,
            "body": "late",
        },
    )
    assert r.status_code == 409 and r.json()["error"]["code"] == "invalid_credential"

    # re-sync claims the current credential; the draft now merges
    fresh = full_sync(edith)
    new_base = next(n for n in fresh["notes"] if n["note_id"] == "n1")
    r = edith.post(
        f"/v1/tenants/{TENANT}/sync/drafts",
        json={
            "draft_id": "reclaimed",
            "note_id": "n1",
            "base_version": new_base["version"],
            "credential": new_base["credential"],
            "body": "after-reclaim",
        },
    )
    assert r.status_code == 200 and r.json()["status"] == "applied"


def test_processed_draft_replays_only_for_submitter_and_never_rewrites(srv):
    c = srv.client()
    create_note(c, "n1", "orig")
    grant(c, "n1", EDITOR, "editor")
    grant(c, "n1", "edith2", "editor")
    edith, base, _ = _editor_base(srv)
    payload = {
        "draft_id": "shared-id",
        "note_id": "n1",
        "base_version": base["version"],
        "credential": base["credential"],
        "body": "first-write",
    }
    r = edith.post(f"/v1/tenants/{TENANT}/sync/drafts", json=payload)
    assert r.status_code == 200 and r.json()["status"] == "applied"
    version_after = c.get(f"/v1/tenants/{TENANT}/notes/n1").json()["note"]["version"]

    # identical re-send by the same member returns the stored result, no write
    r = edith.post(f"/v1/tenants/{TENANT}/sync/drafts", json=payload)
    assert r.status_code == 200 and r.json().get("replayed") is True
    assert c.get(f"/v1/tenants/{TENANT}/notes/n1").json()["note"]["version"] == version_after

    # another editor cannot replay someone else's draft id
    other = srv.client("edith2")
    r = other.post(f"/v1/tenants/{TENANT}/sync/drafts", json=payload)
    assert r.status_code == 403 and r.json()["error"]["code"] == "draft_submitter_only"

    # revoke the submitter then replay: still the stored outcome, still no write
    revoke(c, "n1", EDITOR)
    r = edith.post(f"/v1/tenants/{TENANT}/sync/drafts", json=payload)
    assert r.status_code == 200 and r.json().get("replayed") is True
    note = c.get(f"/v1/tenants/{TENANT}/notes/n1").json()["note"]
    assert note["version"] == version_after and note["body"] == "first-write"


def test_revoke_vs_write_race_commit_order_decides(srv):
    c = srv.client()
    create_note(c, "n1", "orig")
    grant(c, "n1", EDITOR, "editor")
    edith, base, _ = _editor_base(srv)

    # Pause the editor's write after admission but before the fenced commit.
    outcome = {}

    def write():
        outcome["r"] = edith.put(
            f"/v1/tenants/{TENANT}/notes/n1?pause=before_write_commit",
            json={"version": base["version"], "body": "raced-edit"},
            timeout=30,
        )

    t = threading.Thread(target=write)
    t.start()
    token = srv.wait_for_pause("before_write_commit", tenant=TENANT)
    # the later-committing operation is the revoke...
    revoke(c, "n1", EDITOR)
    srv.release(token)
    t.join(timeout=20)
    assert outcome["r"].status_code == 403
    # the write lost the race: with the grant gone it is refused, never applied
    assert outcome["r"].json()["error"]["code"] in ("access_denied", "editor_required")
    assert c.get(f"/v1/tenants/{TENANT}/notes/n1").json()["note"]["body"] == "orig"

    # reverse order: write commits first, then a revoke cannot un-commit it
    grant(c, "n1", EDITOR, "editor")
    edith2, base2, _ = _editor_base(srv)
    r = edith2.put(
        f"/v1/tenants/{TENANT}/notes/n1",
        json={"version": base2["version"], "body": "committed-first"},
    )
    assert r.status_code == 200
    revoke(c, "n1", EDITOR)
    assert c.get(f"/v1/tenants/{TENANT}/notes/n1").json()["note"]["body"] == "committed-first"


# ------------------------------------------------------------- restart durability
def test_grants_and_cursors_survive_restart(data_dir):
    srv = Server(data_dir, debug=True).start()
    c = srv.client()
    create_note(c, "n1", "before-restart")
    grant(c, "n1", EDITOR, "editor")
    edith = srv.client(EDITOR)
    base = full_sync(edith)["notes"][0]
    cursor = full_sync(edith)["cursor"]
    srv.stop()

    srv2 = Server(data_dir, debug=True).start()
    try:
        c2 = srv2.client()
        edith2 = srv2.client(EDITOR)
        # the grant is still in force: read and edit both work
        assert edith2.get(f"/v1/tenants/{TENANT}/notes/n1").json()["note"]["body"] == "before-restart"
        r = edith2.put(
            f"/v1/tenants/{TENANT}/notes/n1",
            json={"version": base["version"], "body": "after-restart"},
        )
        assert r.status_code == 200
        # the cursor issued before the restart keeps working
        changes, _ = drain(edith2, cursor)
        assert any(ch["body"] == "after-restart" for ch in changes)
        # a stranger is still shut out
        assert srv2.client(OUTSIDER).get(f"/v1/tenants/{TENANT}/notes/n1").status_code == 403
        # membership view survived too
        members = c2.get(f"/v1/tenants/{TENANT}/notes/n1/members").json()["members"]
        assert [(m["user_id"], m["role"]) for m in members] == [(EDITOR, "editor")]
    finally:
        srv2.stop()


# ---------------------------------------------------------------- restore rules
def test_restore_keeps_current_grants_by_note_id_and_drops_snapshot_state(srv):
    c = srv.client()
    note = create_note(c, "n1", "snapshot-body")
    sid = c.post(f"/v1/tenants/{TENANT}/snapshots", json={}).json()["snapshot_id"]
    # edit after the snapshot so gen 1 and the restored gen 2 differ
    update(c, "n1", note["version"], "live-edit")

    # a grant created AFTER the snapshot must survive the restore by note id
    grant(c, "n1", EDITOR, "editor")
    edith = srv.client(EDITOR)
    pre_cursor = full_sync(edith)["cursor"]
    pre_base = full_sync(edith)["notes"][0]

    prep = c.post(f"/v1/tenants/{TENANT}/restores", json={"snapshot_id": sid}).json()
    sw = c.post(f"/v1/tenants/{TENANT}/restores/{prep['restore_id']}/switch")
    assert sw.status_code == 200 and sw.json()["current_gen"] == 2

    # the grant still applies to the restored note with the same id
    restored = edith.get(f"/v1/tenants/{TENANT}/notes/n1")
    assert restored.status_code == 200
    assert restored.json()["note"]["body"] == "snapshot-body"  # snapshot content

    # old-workspace cursor is invalid; a fresh full sync is required
    r = edith.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": pre_cursor})
    assert r.status_code == 409 and r.json()["error"]["code"] == "resync_required"

    # an unprocessed draft carrying the old-generation credential is rejected
    r = edith.post(
        f"/v1/tenants/{TENANT}/sync/drafts",
        json={
            "draft_id": "old-gen-member-draft",
            "note_id": "n1",
            "base_version": pre_base["version"],
            "credential": pre_base["credential"],
            "body": "must-not-land",
        },
    )
    assert r.status_code == 409 and r.json()["error"]["code"] == "invalid_credential"

    # after re-syncing on the new generation the editor can write again
    fresh = full_sync(edith)
    new_base = next(n for n in fresh["notes"] if n["note_id"] == "n1")
    r = edith.post(
        f"/v1/tenants/{TENANT}/sync/drafts",
        json={
            "draft_id": "post-restore-draft",
            "note_id": "n1",
            "base_version": new_base["version"],
            "credential": new_base["credential"],
            "body": "post-restore",
        },
    )
    assert r.status_code == 200 and r.json()["status"] == "applied"

    # grants were not duplicated or reset by the restore
    members = c.get(f"/v1/tenants/{TENANT}/notes/n1/members").json()["members"]
    assert len(members) == 1 and members[0]["user_id"] == EDITOR
