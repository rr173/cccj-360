"""Snapshot files: atomic creation, manifest, integrity verification.

A snapshot is a directory ``<data>/snapshots/<snapshot_id>/`` with

    manifest.json        canonical JSON: tenant, source generation, one entry
                         per note with byte length and sha256 of the exact file
                         bytes, plus the sha256 of the canonical manifest body.
    notes/<file>.json    one file per note (id, title, body, version, updated_at)

The directory is assembled under ``.building-<id>`` with every file fsync'd and
renamed into place only after the manifest is written, so a partially written
snapshot can never be observed.  Loading re-verifies the manifest hash, every
file length and every file hash, and rejects snapshots from another tenant.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import time
import uuid
from pathlib import Path

MANIFEST = "manifest.json"
NOTES_DIR = "notes"
SAFE_ID = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")


class SnapshotInvalid(Exception):
    """Snapshot failed existence / manifest / length / hash / tenant check."""


def canonical_json(obj) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )


def _fsync_file(path: Path) -> None:
    with open(path, "rb+") as f:
        os.fsync(f.fileno())


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _note_filename(note_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", note_id) + ".json"


def create_snapshot(
    snapshots_root: Path,
    tenant: str,
    source_gen: int,
    notes: list[dict],
    snapshot_id: str | None = None,
    fault_hook=None,
    attachments: list[dict] | None = None,
) -> dict:
    snapshots_root = Path(snapshots_root)
    snapshots_root.mkdir(parents=True, exist_ok=True)
    snapshot_id = snapshot_id or f"snap-{uuid.uuid4().hex}"
    if not SAFE_ID.match(snapshot_id):
        raise ValueError("bad snapshot id")
    final_dir = snapshots_root / snapshot_id
    if final_dir.exists():
        raise ValueError("snapshot already exists")
    building = snapshots_root / f".building-{snapshot_id}"
    if building.exists():
        shutil.rmtree(building)
    building.mkdir(parents=True)
    try:
        notes_dir = building / NOTES_DIR
        notes_dir.mkdir()
        entries = []
        for note in sorted(notes, key=lambda n: n["note_id"]):
            payload = {
                "note_id": note["note_id"],
                "title": note["title"],
                "body": note["body"],
                "version": int(note["version"]),
                "updated_at": float(note["updated_at"]),
            }
            raw = canonical_json(payload)
            fname = _note_filename(note["note_id"])
            p = notes_dir / fname
            with open(p, "wb") as f:
                f.write(raw)
                f.flush()
                os.fsync(f.fileno())
            entries.append(
                {
                    "note_id": note["note_id"],
                    "file": f"{NOTES_DIR}/{fname}",
                    "length": len(raw),
                    "sha256": hashlib.sha256(raw).hexdigest(),
                    "version": int(note["version"]),
                }
            )
        _fsync_dir(notes_dir)
        # Attachment associations fixed at snapshot time.  The blob bytes
        # themselves live in the content-addressed attachment store and are
        # pinned by the control DB's snapshot_attachments rows; the manifest
        # records the same associations so a restored workspace rebuilds them.
        attachment_entries = []
        for a in sorted(attachments or [], key=lambda x: (x["note_id"], x["attachment_id"])):
            attachment_entries.append(
                {
                    "note_id": a["note_id"],
                    "attachment_id": a["attachment_id"],
                    "sha256": a["sha256"],
                    "size_bytes": int(a["size_bytes"]),
                    "filename": a.get("filename"),
                    "media_type": a.get("media_type"),
                }
            )
        body = {
            "format": "note-snapshot/1",
            "tenant": tenant,
            "source_gen": source_gen,
            "created_at": time.time(),
            "note_count": len(entries),
            "notes": entries,
            "attachments": attachment_entries,
        }
        body_bytes = canonical_json(body)
        manifest = dict(body)
        manifest["content_sha256"] = hashlib.sha256(body_bytes).hexdigest()
        mpath = building / MANIFEST
        with open(mpath, "wb") as f:
            f.write(canonical_json(manifest))
            f.flush()
            os.fsync(f.fileno())
        _fsync_dir(building)
        if fault_hook:
            fault_hook("snapshot_before_publish", {"snapshot_id": snapshot_id})
        os.replace(building, final_dir)
        _fsync_dir(snapshots_root)
    except BaseException:
        shutil.rmtree(building, ignore_errors=True)
        raise
    return {
        "snapshot_id": snapshot_id,
        "tenant": tenant,
        "source_gen": source_gen,
        "dir_name": snapshot_id,
        "note_count": len(entries),
        "content_sha256": manifest["content_sha256"],
        "created_at": body["created_at"],
    }


def snapshot_dir(snapshots_root: Path, snapshot_id: str) -> Path:
    return Path(snapshots_root) / snapshot_id


def load_snapshot(snapshots_root: Path, snapshot_id: str, expect_tenant: str) -> dict:
    """Fully verify a snapshot; returns {"manifest", "notes"}. Raises SnapshotInvalid."""
    if not isinstance(snapshot_id, str) or not SAFE_ID.match(snapshot_id):
        raise SnapshotInvalid("bad snapshot id")
    root = snapshot_dir(snapshots_root, snapshot_id)
    if not root.is_dir() or not (root / MANIFEST).is_file():
        raise SnapshotInvalid("snapshot missing or incomplete")
    try:
        manifest = json.loads((root / MANIFEST).read_bytes())
    except (OSError, ValueError) as exc:
        raise SnapshotInvalid(f"manifest unreadable: {exc}") from exc
    if not isinstance(manifest, dict):
        raise SnapshotInvalid("manifest is not an object")
    stored_hash = manifest.pop("content_sha256", None)
    if not isinstance(stored_hash, str):
        raise SnapshotInvalid("manifest missing content hash")
    if hashlib.sha256(canonical_json(manifest)).hexdigest() != stored_hash:
        raise SnapshotInvalid("manifest content hash mismatch")
    if manifest.get("format") != "note-snapshot/1":
        raise SnapshotInvalid("unknown snapshot format")
    if manifest.get("tenant") != expect_tenant:
        raise SnapshotInvalid("snapshot belongs to a different tenant")
    if not isinstance(manifest.get("source_gen"), int):
        raise SnapshotInvalid("bad source generation")
    entries = manifest.get("notes")
    if not isinstance(entries, list) or manifest.get("note_count") != len(entries):
        raise SnapshotInvalid("note count mismatch")
    notes = []
    seen = set()
    for entry in entries:
        try:
            rel = entry["file"]
            expected_len = int(entry["length"])
            expected_hash = entry["sha256"]
            note_id = entry["note_id"]
        except (KeyError, TypeError, ValueError) as exc:
            raise SnapshotInvalid("malformed manifest entry") from exc
        if note_id in seen:
            raise SnapshotInvalid("duplicate note entry")
        seen.add(note_id)
        rel_path = Path(rel)
        if rel_path.is_absolute() or ".." in rel_path.parts:
            raise SnapshotInvalid("unsafe note path")
        try:
            raw = (root / rel_path).read_bytes()
        except OSError as exc:
            raise SnapshotInvalid(f"note file unreadable: {note_id}") from exc
        if len(raw) != expected_len:
            raise SnapshotInvalid(f"note length mismatch: {note_id}")
        if hashlib.sha256(raw).hexdigest() != expected_hash:
            raise SnapshotInvalid(f"note hash mismatch: {note_id}")
        try:
            note = json.loads(raw)
        except ValueError as exc:
            raise SnapshotInvalid(f"note json invalid: {note_id}") from exc
        if note.get("note_id") != note_id or not isinstance(note.get("version"), int):
            raise SnapshotInvalid("note payload inconsistent with manifest")
        notes.append(note)
    # Attachments are optional in the on-disk format: snapshots written before
    # attachments existed simply restore notes with no files.
    attachment_entries = manifest.get("attachments", [])
    if not isinstance(attachment_entries, list):
        raise SnapshotInvalid("attachments section is malformed")
    attachments = []
    seen_att: set[tuple[str, str]] = set()
    for a in attachment_entries:
        try:
            note_id = a["note_id"]
            attachment_id = a["attachment_id"]
            digest = a["sha256"]
            size = int(a["size_bytes"])
        except (KeyError, TypeError, ValueError) as exc:
            raise SnapshotInvalid("malformed attachment entry") from exc
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise SnapshotInvalid("attachment sha256 malformed")
        if size < 0:
            raise SnapshotInvalid("attachment size malformed")
        key = (note_id, attachment_id)
        if key in seen_att:
            raise SnapshotInvalid("duplicate attachment entry")
        seen_att.add(key)
        attachments.append(
            {
                "note_id": note_id,
                "attachment_id": attachment_id,
                "sha256": digest,
                "size_bytes": size,
                "filename": a.get("filename"),
                "media_type": a.get("media_type"),
            }
        )
    return {"manifest": manifest, "notes": notes, "attachments": attachments}


def delete_snapshot(snapshots_root: Path, snapshot_id: str) -> bool:
    root = snapshot_dir(snapshots_root, snapshot_id)
    if not root.exists():
        return False
    shutil.rmtree(root)
    _fsync_dir(Path(snapshots_root))
    return True
