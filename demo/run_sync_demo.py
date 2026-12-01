#!/usr/bin/env python3
"""End-to-end demo of the offline-sync flow against REAL files on disk.

Shows the device lifecycle end to end:

  1. first full sync (notes + version credentials + cursor);
  2. another device edits online while this one is offline;
  3. reconnecting: pull the online change through the cursor feed;
  4. submit an offline draft -> three-way merge (clean / conflict / no-op);
  5. idempotent replay of the same draft id;
  6. change-log trimming forcing a full resync, while the old credential still
     verifies.

It starts its own service subprocess with a tiny change retention so the
trim-and-resync path is visible immediately.

Run:  python3 demo/run_sync_demo.py
"""

from __future__ import annotations

import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tests.harness import Server  # noqa: E402

TENANT = "acme"


def banner(text: str) -> None:
    print("\n" + "=" * 78)
    print(text)
    print("=" * 78)


def show(label: str, payload) -> None:
    print(f"\n-- {label}")
    print(json.dumps(payload, indent=2, sort_keys=True))


def main() -> None:
    data_dir = tempfile.mkdtemp(prefix="notes-sync-demo-")
    srv = Server(
        data_dir,
        debug=False,
        extra_env={
            "NOTES_SYNC_CHANGE_RETENTION": "3",
            "NOTES_SYNC_PAGE_LIMIT": "2",
        },
    ).start()
    try:
        import httpx

        c = httpx.Client(base_url=srv.base, timeout=30)

        banner("1. Seed two notes through the ordinary API")
        for nid, title, body in [("note-1", "Title 1", "Body 1"), ("note-2", "Title 2", "Body 2")]:
            r = c.post(
                f"/v1/tenants/{TENANT}/notes",
                json={"note_id": nid, "title": title, "body": body},
            )
            r.raise_for_status()
            show(f"created {nid} (note the version credential)", r.json()["note"])

        banner("2. First full sync: snapshot + cursor")
        full = c.get(f"/v1/tenants/{TENANT}/sync/full")
        full.raise_for_status()
        full_json = full.json()
        show("full sync", {k: v for k, v in full_json.items() if k != "notes"})
        show("notes (each carries its current credential)", full_json["notes"])
        cursor = full_json["cursor"]
        base = next(n for n in full_json["notes"] if n["note_id"] == "note-1")

        banner("3. Another device edits note-1's title online")
        r = c.put(
            f"/v1/tenants/{TENANT}/notes/note-1",
            json={"version": base["version"], "title": "Title 1 (online edit)"},
        )
        r.raise_for_status()
        show("online write", r.json()["note"])

        banner("4. Reconnect and pull changes with the cursor")
        r = c.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": cursor})
        r.raise_for_status()
        page = r.json()
        show("changes page (origin=api, full post-write content)", page)
        cursor = page["next_cursor"]

        banner("5. Submit the offline draft (edits the body, not the title)")
        draft = {
            "draft_id": "device-a-draft-0001",
            "note_id": "note-1",
            "base_version": base["version"],
            "credential": base["credential"],
            "body": "Body 1 (offline edit)",
        }
        r = c.post(f"/v1/tenants/{TENANT}/sync/drafts", json=draft)
        r.raise_for_status()
        show("merge result (online title kept, offline body applied)", r.json())

        banner("6. Re-send the identical draft -> first outcome is replayed")
        r = c.post(f"/v1/tenants/{TENANT}/sync/drafts", json=draft)
        show("idempotent replay", r.json())

        banner("7. A draft that conflicts on the same field")
        current = c.get(f"/v1/tenants/{TENANT}/notes/note-1").json()["note"]
        conflict_draft = {
            "draft_id": "device-a-draft-0002",
            "note_id": "note-1",
            "base_version": base["version"],
            "credential": base["credential"],
            "title": "Title 1 (stale offline guess)",
        }
        r = c.post(f"/v1/tenants/{TENANT}/sync/drafts", json=conflict_draft)
        show("409 conflict with current values (nothing is written)", r.json())
        show("note is unchanged", c.get(f"/v1/tenants/{TENANT}/notes/note-1").json()["note"])

        banner("8. The merged draft is itself a pullable change")
        r = c.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": cursor})
        show("changes page (origin=draft)", r.json()["changes"])
        cursor = r.json()["next_cursor"]

        banner("9. Trim the change log -> old cursor forces a full resync")
        old_cursor = full_json["cursor"]
        for i in range(4):
            cur = c.get(f"/v1/tenants/{TENANT}/notes/note-2").json()["note"]
            c.put(
                f"/v1/tenants/{TENANT}/notes/note-2",
                json={"version": cur["version"], "body": f"Body 2 rev {i + 2}"},
            )
        r = c.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": old_cursor})
        show("old cursor after pruning", r.json())

        banner("10. Full resync; the original v1 credential still verifies")
        fresh = c.get(f"/v1/tenants/{TENANT}/sync/full").json()
        r = c.get(f"/v1/tenants/{TENANT}/sync/changes", params={"cursor": fresh["cursor"]})
        show("fresh cursor is usable", r.json())
        r = c.post(
            f"/v1/tenants/{TENANT}/sync/drafts",
            json={
                "draft_id": "very-late-draft",
                "note_id": "note-1",
                "base_version": base["version"],
                "credential": base["credential"],
                "body": current["body"],  # equals the current body -> no_change
            },
        )
        show("old credential still merges (no new version needed)", r.json())

        print("\nDemo finished. Data directory:", data_dir)
    finally:
        srv.stop()


if __name__ == "__main__":
    main()
