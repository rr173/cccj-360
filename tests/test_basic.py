"""Basic correctness: notes CRUD, optimistic versions, tenant isolation."""

from __future__ import annotations

import httpx


def test_create_read_update_versions(server):
    c = server.client()
    r = c.post("/v1/tenants/acme/notes", json={"note_id": "n1", "title": "T", "body": "B"})
    assert r.status_code == 201, r.text
    assert r.json()["note"]["version"] == 1
    assert r.headers["x-workspace-gen"] == "1"

    r = c.get("/v1/tenants/acme/notes/n1")
    assert r.status_code == 200
    assert r.json()["note"]["body"] == "B"

    r = c.put("/v1/tenants/acme/notes/n1", json={"version": 1, "body": "B2"})
    assert r.status_code == 200, r.text
    assert r.json()["note"]["version"] == 2
    assert r.json()["note"]["title"] == "T"  # unchanged field preserved

    # stale version rejected, no partial write
    r = c.put("/v1/tenants/acme/notes/n1", json={"version": 1, "body": "B3"})
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "version_conflict"
    assert r.json()["error"]["current_version"] == 2
    r = c.get("/v1/tenants/acme/notes/n1")
    assert r.json()["note"]["body"] == "B2"
    assert r.json()["note"]["version"] == 2


def test_duplicate_note_conflict(server):
    c = server.client()
    assert c.post("/v1/tenants/acme/notes", json={"note_id": "n1", "title": "a"}).status_code == 201
    r = c.post("/v1/tenants/acme/notes", json={"note_id": "n1", "title": "b"})
    assert r.status_code == 409


def test_tenant_isolation(server):
    c = server.client()
    c.post("/v1/tenants/alice/notes", json={"note_id": "shared", "body": "alice"})
    c.post("/v1/tenants/bob/notes", json={"note_id": "shared", "body": "bob"})
    assert c.get("/v1/tenants/alice/notes/shared").json()["note"]["body"] == "alice"
    assert c.get("/v1/tenants/bob/notes/shared").json()["note"]["body"] == "bob"
    alice = c.get("/v1/tenants/alice").json()
    bob = c.get("/v1/tenants/bob").json()
    assert alice["workspaces"][0]["source"] == "initial"
    # separate physical files
    import os

    root = os.path.join(server.data_dir, "tenants")
    assert os.path.exists(os.path.join(root, "alice", "ws-1.db"))
    assert os.path.exists(os.path.join(root, "bob", "ws-1.db"))


def test_request_id_idempotent_replay(server):
    c = server.client()
    h = {"x-request-id": "rid-1"}
    r1 = c.post("/v1/tenants/acme/notes", json={"note_id": "n1", "body": "first"}, headers=h)
    assert r1.status_code == 201
    # same request id, different payload: replay returns original, no new write
    r2 = c.post("/v1/tenants/acme/notes", json={"note_id": "n2", "body": "second"}, headers=h)
    assert r2.status_code == 201
    assert r2.json()["note"]["note_id"] == "n1"
    assert r2.json().get("replayed") is True
    assert c.get("/v1/tenants/acme/notes/n2").status_code == 404


def test_invalid_tenant_and_body(server):
    c = server.client()
    assert c.post("/v1/tenants/bad tenant/notes", json={}).status_code in (400, 404, 422)
    assert c.post("/v1/tenants/acme/notes", content=b"not json").status_code == 400
    assert c.put("/v1/tenants/acme/notes/x", json={"body": "no version"}).status_code == 400
