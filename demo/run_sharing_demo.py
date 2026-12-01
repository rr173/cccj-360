#!/usr/bin/env python3
"""End-to-end demo of member sharing against REAL files on disk.

A small, fully scriptable walkthrough of the sharing feature:

  0. deployment configuration names each tenant's owner;
  1. the owner keeps private notes and shares one note to a reader and an editor;
  2. idempotent grant re-submission and a role change (with grant epochs);
  3. reader vs editor abilities on reads, lists, downloads and writes;
  4. per-member full sync and paged change feeds (hidden changes never skip a
     visible one);
  5. a grant change invalidates only that member's cursor; revoke then an
     identical re-grant still forces a full sync;
  6. draft credential claims, re-claim after a permission change, and an
     idempotent processed-draft replay that still works after revoke;
  7. a process restart: grants, cursors and claims survive;
  8. an online restore: grants keep applying by note id, old cursors/drafts
     stay invalid.

It starts its own service subprocess with a tiny page limit and writes a
``tenant_owners.json`` file, exactly like a real deployment.

Run:  python3 demo/run_sharing_demo.py
"""

from __future__ import annotations

import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.harness import Server  # noqa: E402

TENANT = "acme"
OWNER = "owner-1"
READER = "ruth"
EDITOR = "edith"


def banner(text: str) -> None:
    print("\n" + "=" * 78)
    print(text)
    print("=" * 78)


def show(label: str, payload) -> None:
    print(f"\n-- {label}")
    print(json.dumps(payload, indent=2, sort_keys=True))


def must(r, expected=200):
    if r.status_code != expected:
        raise SystemExit(f"expected {expected}, got {r.status_code}: {r.text}")
    return r


def drain(c, cursor):
    seen = []
    for _ in range(1000):
        r = must(c.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": cursor}))
        page = r.json()
        seen.extend(page["changes"])
        cursor = page["next_cursor"]
        if not page["has_more"]:
            return seen, cursor
    raise SystemExit("change feed never caught up")


def main() -> None:
    data_dir = tempfile.mkdtemp(prefix="notes-sharing-demo-")
    srv = Server(
        data_dir,
        debug=False,
        extra_env={"NOTES_SYNC_PAGE_LIMIT": "2", "NOTES_SYNC_CHANGE_RETENTION": "1000"},
    ).start()
    try:
        import httpx

        owner = srv.client(OWNER)
        ruth = srv.client(READER)
        edith = srv.client(EDITOR)

        banner("0. Deployment owner configuration (data/tenant_owners.json)")
        with open(os.path.join(data_dir, "tenant_owners.json"), encoding="utf-8") as f:
            print(f.read())
        print("Every request must present the gateway-verified X-User-ID header.")
        no_identity = httpx.Client(base_url=srv.base, timeout=30)
        r = no_identity.get(f"/v1/tenants/{TENANT}/notes")
        show("request without X-User-ID is rejected", r.json())

        banner("1. Owner creates a private note and shares it by note id")
        must(owner.post(
            f"/v1/tenants/{TENANT}/notes",
            json={"note_id": "plan", "title": "Plan", "body": "draft v1"},
        ), 201)
        must(owner.post(
            f"/v1/tenants/{TENANT}/notes",
            json={"note_id": "secret", "body": "owner only"},
        ), 201)
        g1 = must(owner.put(f"/v1/tenants/{TENANT}/notes/plan/members/{READER}",
                            json={"role": "reader"})).json()
        g2 = must(owner.put(f"/v1/tenants/{TENANT}/notes/plan/members/{EDITOR}",
                            json={"role": "editor"})).json()
        show("reader grant", g1)
        show("editor grant", g2)
        again = must(owner.put(f"/v1/tenants/{TENANT}/notes/plan/members/{READER}",
                               json={"role": "reader"})).json()
        show("identical re-submission changes nothing", again)

        banner("2. Visibility is identical on list, single read and stream")
        show("ruth's list (only 'plan')",
             must(ruth.get(f"/v1/tenants/{TENANT}/notes")).json())
        show("ruth reading the private note is refused",
             ruth.get(f"/v1/tenants/{TENANT}/notes/secret").json())
        show("owner still sees both notes",
             [n["note_id"] for n in must(owner.get(f"/v1/tenants/{TENANT}/notes")).json()["notes"]])

        banner("3. Reader cannot write; editor updates text through the normal API")
        r = ruth.put(f"/v1/tenants/{TENANT}/notes/plan",
                     json={"version": 1, "body": "ruth was here"})
        show("reader write -> 403 editor_required", r.json())
        r = must(edith.put(f"/v1/tenants/{TENANT}/notes/plan",
                           json={"version": 1, "body": "draft v2 (editor)"}))
        show("editor write succeeds", r.json()["note"])

        banner("4. Per-member full sync and paged change feed")
        r_full = must(ruth.get(f"/v1/tenants/{TENANT}/sync/full")).json()
        e_full = must(edith.get(f"/v1/tenants/{TENANT}/sync/full")).json()
        show("ruth full sync (visible notes + her own cursor)",
             {"notes": [n["note_id"] for n in r_full["notes"]], "cursor": r_full["cursor"]})
        # owner writes interleaved visible/hidden changes; pages are capped at 2
        for i in range(4):
            cur = must(owner.get(f"/v1/tenants/{TENANT}/notes/plan")).json()["note"]
            must(owner.put(f"/v1/tenants/{TENANT}/notes/plan",
                           json={"version": cur["version"], "body": f"plan rev {i + 3}"}))
            must(owner.post(f"/v1/tenants/{TENANT}/notes",
                            json={"note_id": f"hidden-{i}", "body": "not shared"}), 201)
        changes, _ = drain(ruth, r_full["cursor"])
        show("ruth receives only 'plan' changes, in commit order, no skips",
             [{"note_id": ch["note_id"], "body": ch["body"]} for ch in changes])

        banner("5. A grant change invalidates only that member's cursor")
        r_cursor = r_full["cursor"]
        must(owner.put(f"/v1/tenants/{TENANT}/notes/plan/members/{READER}",
                       json={"role": "editor"}))
        r = ruth.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": r_cursor})
        show("ruth's old cursor -> 409 resync_required", r.json())
        r = must(edith.get(f"/v1/tenants/{TENANT}/sync/changes",
                          params={"cursor": e_full["cursor"]}))
        show("edith's unrelated cursor still works",
             [ch["note_id"] for ch in r.json()["changes"]])

        banner("6. Revoke then identical re-grant still forces a full resync")
        before = must(ruth.get(f"/v1/tenants/{TENANT}/sync/full")).json()["cursor"]
        show("revoke", must(owner.delete(
            f"/v1/tenants/{TENANT}/notes/plan/members/{READER}")).json())
        show("re-grant the SAME role (note the new epoch)",
             must(owner.put(f"/v1/tenants/{TENANT}/notes/plan/members/{READER}",
                            json={"role": "editor"})).json())
        r = ruth.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": before})
        show("old cursor remains invalid", r.json())
        fresh = must(ruth.get(f"/v1/tenants/{TENANT}/sync/full")).json()
        base = next(n for n in fresh["notes"] if n["note_id"] == "plan")

        banner("7. Draft credential claims and submitter-only idempotent replay")
        draft = {
            "draft_id": "ruth-draft-1",
            "note_id": "plan",
            "base_version": base["version"],
            "credential": base["credential"],
            "body": "ruth offline edit",
        }
        show("first draft applies (current editor + claimed credential)",
             must(ruth.post(f"/v1/tenants/{TENANT}/sync/drafts", json=draft)).json())
        replay = must(ruth.post(f"/v1/tenants/{TENANT}/sync/drafts", json=draft)).json()
        show("identical re-send replays the stored outcome", replay)
        # downgrade ruth: the previously claimed credential must be re-claimed
        must(owner.put(f"/v1/tenants/{TENANT}/notes/plan/members/{READER}",
                       json={"role": "reader"}))
        r = ruth.post(f"/v1/tenants/{TENANT}/sync/drafts", json=draft)
        show("after a permission change the old credential is rejected", r.json())
        # even fully revoked, the processed draft still replays, without writing
        must(owner.delete(f"/v1/tenants/{TENANT}/notes/plan/members/{READER}"))
        replayed = must(ruth.post(f"/v1/tenants/{TENANT}/sync/drafts", json=draft)).json()
        show("revoked member still replays their own processed draft", replayed)
        must(owner.put(f"/v1/tenants/{TENANT}/notes/plan/members/{READER}",
                       json={"role": "editor"}))

        banner("8. Restart: grants, cursors and claims are durable")
        srv.stop()
        srv.start()
        ruth = srv.client(READER)
        full_after = must(ruth.get(f"/v1/tenants/{TENANT}/sync/full")).json()
        show("after restart ruth still sees the shared note",
             [n["note_id"] for n in full_after["notes"]])
        base2 = next(n for n in full_after["notes"] if n["note_id"] == "plan")
        show("editor draft still merges with a re-claimed credential",
             must(ruth.post(f"/v1/tenants/{TENANT}/sync/drafts", json={
                 "draft_id": "ruth-draft-2",
                 "note_id": "plan",
                 "base_version": base2["version"],
                 "credential": base2["credential"],
                 "body": "after restart",
             })).json())

        banner("9. Restore: grants follow note id; old cursor/draft stay invalid")
        sid = must(owner.post(f"/v1/tenants/{TENANT}/snapshots", json={}), 201).json()["snapshot_id"]
        prep = must(owner.post(f"/v1/tenants/{TENANT}/restores",
                               json={"snapshot_id": sid}), 201).json()
        must(owner.post(f"/v1/tenants/{TENANT}/restores/{prep['restore_id']}/switch"))
        r = ruth.get(f"/v1/tenants/{TENANT}/notes/plan")
        show("the grant still applies to the restored note id",
             {"status": r.status_code, "body": r.json()["note"]["body"]})
        r = ruth.get(f"/v1/tenants/{TENANT}/sync/changes",
                     params={"cursor": full_after["cursor"]})
        show("the old workspace cursor demands a full sync", r.json())
        restored_full = must(ruth.get(f"/v1/tenants/{TENANT}/sync/full")).json()
        show("a fresh full sync works on the restored workspace",
             {"gen": restored_full["workspace_gen"],
              "notes": [n["note_id"] for n in restored_full["notes"]]})

        print("\nDemo finished. Data directory:", data_dir)
    finally:
        srv.stop()


if __name__ == "__main__":
    main()
