"""Attachment storage: content-addressed blobs, upload credentials, quota.

Retention model (one tenant at a time; nothing crosses tenants)
================================================================

A *blob* is a verified, content-addressed file identified by
``(tenant, sha256)`` and stored once on disk regardless of how many uploads,
notes or snapshots reference it.  A blob counts exactly once against the
tenant quota while at least one of these retention sources exists:

1. an unexpired upload credential (``open`` or ``completed``) for its digest —
   quota is reserved when the credential is issued, before any byte arrives;
2. a ``note_attachments`` row of a workspace generation that has not been
   reclaimed;
3. a ``snapshot_attachments`` row of a retained snapshot;
4. an in-flight download that has started but not finished.

Every quota decision and every retention change runs inside one control-DB
write transaction (``BEGIN IMMEDIATE``), so parallel requests serialize on the
SQLite write lock and can never both observe capacity that only one of them
may take.

Upload lifecycle
================

* ``POST uploads`` reserves quota and stores the client's declaration
  (upload id, byte length, sha256).  Re-sending the same upload id with the
  same declaration returns the original credential; a different declaration is
  rejected.  The same digest declared with a different length is always
  rejected while any credential for it still occupies quota.
* ``PUT .../content`` streams bytes to a per-attempt temp file.  Verification
  (length + sha256) happens under the DB lock; a failed check never publishes a
  file and leaves a still-valid credential retryable.  Expired or cancelled
  credentials can neither complete nor gain new references.
* Identical content already verified and still retained is reused directly, so
  duplicate uploads publish nothing and reserve nothing extra.
"""

from __future__ import annotations

import hashlib
import os
import re
import sqlite3
import time
import uuid
from pathlib import Path

from .config import SHA256_RE, UPLOAD_ID_RE, Settings
from .schema import Database

CHUNK = 1024 * 1024

UPLOAD_OPEN = "open"
UPLOAD_COMPLETED = "completed"
UPLOAD_CANCELLED = "cancelled"
UPLOAD_EXPIRED = "expired"
UPLOAD_FAILED = "failed"
TERMINAL_UPLOAD_STATES = {UPLOAD_CANCELLED, UPLOAD_EXPIRED, UPLOAD_FAILED}


class AttachmentError(Exception):
    def __init__(self, status: int, code: str, message: str, **extra):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = extra


# --------------------------------------------------------------------- storage
class BlobStore:
    """Filesystem layout for verified blobs and in-flight upload temp files."""

    def __init__(self, settings: Settings):
        self.s = settings

    def ensure_dirs(self, tenant: str) -> None:
        root = self.s.tenant_attachment_root(tenant)
        (root / "tmp").mkdir(parents=True, exist_ok=True)

    def new_temp_path(self, tenant: str, upload_id: str) -> Path:
        self.ensure_dirs(tenant)
        attempt = uuid.uuid4().hex
        return self.s.temp_upload_path(tenant, upload_id).with_name(
            f".upload-{upload_id}.{attempt}.part"
        )

    def remove_temp(self, path: Path) -> None:
        try:
            Path(path).unlink()
        except FileNotFoundError:
            pass

    def clean_stale_temps(self, tenant: str | None = None) -> None:
        """Remove leftover ``.part`` files (dead processes cannot resume them;
        the client re-sends the bytes through a fresh temp file)."""
        roots = [self.s.attachments_root] if tenant is None else [self.s.tenant_attachment_root(tenant)]
        for root in roots:
            tmp = root / "tmp"
            if not tmp.is_dir():
                continue
            for p in tmp.iterdir():
                if p.name.startswith(".upload-") and p.name.endswith(".part"):
                    try:
                        p.unlink()
                    except OSError:
                        pass

    def final_path(self, tenant: str, sha256: str) -> Path:
        return self.s.blob_path(tenant, sha256)

    def publish(self, tenant: str, sha256: str, tmp_path: Path) -> Path:
        """Verify-independent placement: fsync temp, atomic rename, fsync dir."""
        dest = self.final_path(tenant, sha256)
        dest.parent.mkdir(parents=True, exist_ok=True)
        with open(tmp_path, "rb+") as f:
            os.fsync(f.fileno())
        os.replace(tmp_path, dest)
        fd = os.open(dest.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        return dest

    def remove_blob_file(self, tenant: str, sha256: str) -> None:
        path = self.final_path(tenant, sha256)
        try:
            path.unlink()
        except FileNotFoundError:
            pass

    def hash_file(self, path: Path) -> tuple[int, str]:
        h = hashlib.sha256()
        n = 0
        with open(path, "rb") as f:
            while True:
                chunk = f.read(CHUNK)
                if not chunk:
                    break
                n += len(chunk)
                h.update(chunk)
        return n, h.hexdigest()

    def sweep_garbage_files(self, db: Database) -> None:
        """Delete on-disk blob files that no ``blobs`` row describes.

        Runs at startup: a crash between file publish and the DB insert (or
        between DB delete and unlink) can leave such a file, and it must not be
        served because every read goes through a blob row.
        """
        root = self.s.attachments_root
        if not root.is_dir():
            return
        conn = db.connect()
        try:
            known = {
                (r["tenant"], r["sha256"])
                for r in conn.execute("SELECT tenant, sha256 FROM blobs").fetchall()
            }
        finally:
            conn.close()
        for tenant_dir in root.iterdir():
            if not tenant_dir.is_dir() or tenant_dir.name == "tmp":
                continue
            for shard in tenant_dir.iterdir():
                if not shard.is_dir() or not re.fullmatch(r"[0-9a-f]{2}", shard.name):
                    continue
                for f in shard.iterdir():
                    if f.is_file() and (tenant_dir.name, f.name) not in known:
                        try:
                            f.unlink()
                        except OSError:
                            pass


# --------------------------------------------------------------------- manager
class AttachmentManager:
    def __init__(self, settings: Settings, db: Database, boot_id: str = "unregistered"):
        self.s = settings
        self.db = db
        self.store = BlobStore(settings)
        self.boot_id = boot_id

    def attach_boot(self, boot_id: str) -> None:
        self.boot_id = boot_id

    # ------------------------------------------------------------ quota views
    def quota_for(self, conn: sqlite3.Connection, tenant: str) -> int:
        row = conn.execute(
            "SELECT quota_bytes FROM tenant_limits WHERE tenant=?", (tenant,)
        ).fetchone()
        if row is not None:
            return int(row["quota_bytes"])
        return int(self.s.default_tenant_quota_bytes)

    def set_quota(self, tenant: str, quota_bytes: int) -> dict:
        if not isinstance(quota_bytes, int) or quota_bytes < 0:
            raise AttachmentError(400, "invalid_quota", "quota_bytes must be a non-negative integer")
        conn = self.db.connect()
        try:
            conn.execute(
                "INSERT INTO tenant_limits(tenant, quota_bytes, updated_at) VALUES (?,?,?) "
                "ON CONFLICT(tenant) DO UPDATE SET quota_bytes=excluded.quota_bytes, "
                "updated_at=excluded.updated_at",
                (tenant, quota_bytes, time.time()),
            )
        finally:
            conn.close()
        return self.usage(tenant)

    def seed_quotas(self, seeds: dict[str, int]) -> None:
        """Deployment-time seed: fill limits that no row exists for yet."""
        conn = self.db.connect()
        try:
            for tenant, quota in seeds.items():
                conn.execute(
                    "INSERT OR IGNORE INTO tenant_limits(tenant, quota_bytes, updated_at) "
                    "VALUES (?,?,?)",
                    (tenant, int(quota), time.time()),
                )
        finally:
            conn.close()

    def _sweep_expired_locked(self, conn: sqlite3.Connection, now: float) -> None:
        conn.execute(
            "UPDATE uploads SET status='expired', error='credential expired' "
            "WHERE status='open' AND expires_at<=?",
            (now,),
        )

    def sweep_expired(self) -> int:
        """Expire due credentials and immediately release quota they held."""
        now = time.time()
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "UPDATE uploads SET status='expired', error='credential expired' "
                "WHERE status='open' AND expires_at<=?",
                (now,),
            )
            n = cur.rowcount
            removed = self._reclaim_locked(conn, now, None)
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        for t, sha, _size in removed:
            self.store.remove_blob_file(t, sha)
        return n

    def _reserved_bytes_locked(self, conn: sqlite3.Connection, tenant: str, now: float) -> int:
        """Distinct bytes currently billable to the tenant.

        UNION of the four retention sources, collapsed per digest so identical
        content is counted once even while several uploads for it are open.
        """
        row = conn.execute(
            """
            SELECT COALESCE(SUM(size_bytes), 0) AS used FROM (
                SELECT sha256, MAX(size_bytes) AS size_bytes FROM (
                    SELECT sha256, size_bytes FROM blobs
                      WHERE tenant=? AND status='present'
                    UNION ALL
                    SELECT u.sha256, u.size_bytes FROM uploads u
                      WHERE u.tenant=? AND u.status IN ('open','completed') AND u.expires_at > ?
                    UNION ALL
                    SELECT d.sha256, b.size_bytes FROM attachment_downloads d
                      JOIN blobs b ON b.tenant=d.tenant AND b.sha256=d.sha256
                      WHERE d.tenant=? AND d.finished_at IS NULL
                )
                GROUP BY sha256
            )
            """,
            (tenant, tenant, now, tenant),
        ).fetchone()
        return int(row["used"])

    def usage(self, tenant: str) -> dict:
        now = time.time()
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._sweep_expired_locked(conn, now)
            # The quota view is authoritative: expire credentials, then drop
            # blob rows whose last retention source disappeared.
            removed = self._reclaim_locked(conn, now, tenant)
            quota = self.quota_for(conn, tenant)
            used = self._reserved_bytes_locked(conn, tenant, now)
            open_res = conn.execute(
                "SELECT COALESCE(SUM(size_bytes),0) AS s FROM ("
                "SELECT DISTINCT sha256, size_bytes FROM uploads "
                "WHERE tenant=? AND status='open' AND expires_at>?)",
                (tenant, now),
            ).fetchone()["s"]
            n_blobs = conn.execute(
                "SELECT COUNT(*) AS n FROM blobs WHERE tenant=? AND status='present'", (tenant,)
            ).fetchone()["n"]
            n_open = conn.execute(
                "SELECT COUNT(*) AS n FROM uploads WHERE tenant=? AND status='open' AND expires_at>?",
                (tenant, now),
            ).fetchone()["n"]
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        for t, sha, _size in removed:
            self.store.remove_blob_file(t, sha)
        return {
            "tenant": tenant,
            "quota_bytes": quota,
            "used_bytes": used,
            "available_bytes": max(0, quota - used),
            "reserved_by_open_uploads_bytes": int(open_res),
            "retained_blobs": int(n_blobs),
            "open_uploads": int(n_open),
        }

    # ------------------------------------------------------------- uploads API
    def _upload_view(self, row: sqlite3.Row) -> dict:
        now = time.time()
        return {
            "upload_id": row["upload_id"],
            "tenant": row["tenant"],
            "sha256": row["sha256"],
            "size_bytes": int(row["size_bytes"]),
            "status": row["status"],
            "expires_at": float(row["expires_at"]),
            "expires_in": max(0.0, float(row["expires_at"]) - now),
            "created_at": float(row["created_at"]),
            "completed_at": row["completed_at"],
            "cancelled_at": row["cancelled_at"],
            "error": row["error"],
            "upload_url": f"/v1/tenants/{row['tenant']}/uploads/{row['upload_id']}/content",
        }

    def get_upload(self, tenant: str, upload_id: str) -> dict:
        conn = self.db.connect()
        try:
            row = conn.execute(
                "SELECT * FROM uploads WHERE tenant=? AND upload_id=?", (tenant, upload_id)
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            raise AttachmentError(404, "upload_not_found", "upload credential does not exist")
        return self._upload_view(row)

    def create_upload(self, tenant: str, upload_id: str, size_bytes: int, sha256: str) -> dict:
        """Reserve quota and issue a credential.  Serialized by the write lock."""
        if not UPLOAD_ID_RE.match(upload_id):
            raise AttachmentError(400, "invalid_upload_id", "upload id is malformed")
        if not SHA256_RE.match(sha256):
            raise AttachmentError(400, "invalid_sha256", "sha256 must be 64 lowercase hex chars")
        if not isinstance(size_bytes, int) or size_bytes < 0:
            raise AttachmentError(400, "invalid_size", "size_bytes must be a non-negative integer")
        now = time.time()
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._sweep_expired_locked(conn, now)

            # Idempotent replay: same upload id must carry the exact declaration.
            prior = conn.execute(
                "SELECT * FROM uploads WHERE tenant=? AND upload_id=?", (tenant, upload_id)
            ).fetchone()
            if prior is not None:
                if prior["sha256"] != sha256 or int(prior["size_bytes"]) != size_bytes:
                    conn.execute("ROLLBACK")
                    raise AttachmentError(
                        409,
                        "upload_declaration_conflict",
                        "upload id was already registered with a different sha256 or size",
                        existing={"sha256": prior["sha256"], "size_bytes": int(prior["size_bytes"])},
                    )
                conn.execute("COMMIT")
                return self._upload_view(prior)

            # A digest may only ever be declared with one length while occupied.
            clash = conn.execute(
                "SELECT size_bytes FROM blobs WHERE tenant=? AND sha256=?", (tenant, sha256)
            ).fetchone()
            if clash is None:
                clash = conn.execute(
                    "SELECT size_bytes FROM uploads WHERE tenant=? AND sha256=? "
                    "AND status IN ('open','completed') AND expires_at>?",
                    (tenant, sha256, now),
                ).fetchone()
            if clash is not None and int(clash["size_bytes"]) != size_bytes:
                conn.execute("ROLLBACK")
                raise AttachmentError(
                    409,
                    "digest_length_conflict",
                    "the same sha256 is already reserved with a different byte length",
                    existing_size_bytes=int(clash["size_bytes"]),
                )

            blob = conn.execute(
                "SELECT status FROM blobs WHERE tenant=? AND sha256=?", (tenant, sha256)
            ).fetchone()
            # Identical in-flight content is already counted once via the
            # uploads UNION in _reserved_bytes_locked, so a second open upload
            # for the same digest must not reserve again.
            active_upload = conn.execute(
                "SELECT 1 FROM uploads WHERE tenant=? AND sha256=? "
                "AND status IN ('open','completed') AND expires_at>? LIMIT 1",
                (tenant, sha256, now),
            ).fetchone()
            # Reclaimed rows are deleted rather than retained, so a blob row
            # here is always a present one.  Identical in-flight content is
            # already counted once via the uploads UNION, so a second open
            # upload for the same digest must not reserve again.
            need_reservation = blob is None and active_upload is None
            if need_reservation:
                quota = self.quota_for(conn, tenant)
                used = self._reserved_bytes_locked(conn, tenant, now)
                if used + size_bytes > quota:
                    conn.execute("ROLLBACK")
                    raise AttachmentError(
                        413,
                        "quota_exceeded",
                        "not enough tenant quota for this upload",
                        quota_bytes=quota,
                        used_bytes=used,
                        available_bytes=max(0, quota - used),
                        requested_bytes=size_bytes,
                    )

            expires_at = now + self.s.upload_ttl_seconds
            conn.execute(
                "INSERT INTO uploads(upload_id, tenant, sha256, size_bytes, status, expires_at, "
                "created_at, owner_boot) VALUES (?,?,?,?,'open',?,?,NULL)",
                (upload_id, tenant, sha256, size_bytes, expires_at, now),
            )
            row = conn.execute(
                "SELECT * FROM uploads WHERE tenant=? AND upload_id=?", (tenant, upload_id)
            ).fetchone()
            conn.execute("COMMIT")
            return self._upload_view(row)
        except AttachmentError:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def complete_from_temp(
        self, tenant: str, upload_id: str, tmp_path: Path
    ) -> dict:
        """Verify a streamed temp file against the declaration and publish it.

        The temp file is re-hashed here rather than trusting caller bookkeeping.
        A mismatch never publishes and leaves an unexpired credential open so
        the client can retry.
        """
        tmp_path = Path(tmp_path)
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            now = time.time()
            self._sweep_expired_locked(conn, now)
            row = conn.execute(
                "SELECT * FROM uploads WHERE tenant=? AND upload_id=?", (tenant, upload_id)
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                self.store.remove_temp(tmp_path)
                raise AttachmentError(404, "upload_not_found", "upload credential does not exist")
            status = row["status"]
            if status == UPLOAD_COMPLETED:
                # Idempotent retry of an already-verified upload: drop the temp.
                conn.execute("COMMIT")
                self.store.remove_temp(tmp_path)
                return self._upload_view(row)
            if status == UPLOAD_CANCELLED:
                conn.execute("ROLLBACK")
                self.store.remove_temp(tmp_path)
                raise AttachmentError(409, "upload_cancelled", "upload was cancelled and cannot complete")
            if status != UPLOAD_OPEN:
                conn.execute("ROLLBACK")
                self.store.remove_temp(tmp_path)
                raise AttachmentError(410, "upload_expired", "upload credential is no longer valid")
            if float(row["expires_at"]) <= now:
                conn.execute(
                    "UPDATE uploads SET status='expired', error='credential expired' WHERE upload_id=?",
                    (upload_id,),
                )
                conn.execute("COMMIT")
                self.store.remove_temp(tmp_path)
                raise AttachmentError(410, "upload_expired", "upload credential expired before verification")

            actual_len, actual_hash = self.store.hash_file(tmp_path)
            declared_len = int(row["size_bytes"])
            declared_hash = row["sha256"]
            if actual_len != declared_len or actual_hash != declared_hash:
                # Keep the credential open when it is still alive: retryable.
                conn.execute(
                    "UPDATE uploads SET error=? WHERE upload_id=?",
                    (
                        f"verification failed: got len={actual_len} sha256={actual_hash}",
                        upload_id,
                    ),
                )
                conn.execute("COMMIT")
                self.store.remove_temp(tmp_path)
                raise AttachmentError(
                    422,
                    "verification_failed",
                    "received bytes do not match the declared length or sha256; credential remains retryable",
                    declared_size_bytes=declared_len,
                    actual_size_bytes=actual_len,
                    declared_sha256=declared_hash,
                    actual_sha256=actual_hash,
                )

            blob = conn.execute(
                "SELECT status FROM blobs WHERE tenant=? AND sha256=?", (tenant, declared_hash)
            ).fetchone()
            dest = self.store.final_path(tenant, declared_hash)
            if blob is not None and dest.exists():
                # Verified identical content already retained: reuse, publish nothing.
                self.store.remove_temp(tmp_path)
            else:
                # File first (fsync + atomic rename), then the DB row flips.
                self.store.publish(tenant, declared_hash, tmp_path)
                conn.execute(
                    "INSERT INTO blobs(tenant, sha256, size_bytes, status, created_at) "
                    "VALUES (?,?,?,'present',?)",
                    (tenant, declared_hash, declared_len, now),
                )
            conn.execute(
                "UPDATE uploads SET status='completed', completed_at=?, error=NULL, owner_boot=NULL "
                "WHERE upload_id=?",
                (now, upload_id),
            )
            out = conn.execute(
                "SELECT * FROM uploads WHERE tenant=? AND upload_id=?", (tenant, upload_id)
            ).fetchone()
            conn.execute("COMMIT")
            return self._upload_view(out)
        except AttachmentError:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            self.store.remove_temp(tmp_path)
            raise
        finally:
            conn.close()

    def cancel_upload(self, tenant: str, upload_id: str) -> dict:
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            now = time.time()
            self._sweep_expired_locked(conn, now)
            row = conn.execute(
                "SELECT * FROM uploads WHERE tenant=? AND upload_id=?", (tenant, upload_id)
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                raise AttachmentError(404, "upload_not_found", "upload credential does not exist")
            if row["status"] == UPLOAD_COMPLETED:
                conn.execute("ROLLBACK")
                raise AttachmentError(
                    409, "upload_already_completed", "a completed credential cannot be cancelled"
                )
            if row["status"] in TERMINAL_UPLOAD_STATES:
                conn.execute("COMMIT")
                return self._upload_view(row)  # idempotent
            if float(row["expires_at"]) <= now:
                conn.execute(
                    "UPDATE uploads SET status='expired', error='credential expired' WHERE upload_id=?",
                    (upload_id,),
                )
            else:
                conn.execute(
                    "UPDATE uploads SET status='cancelled', cancelled_at=?, error='client cancelled' "
                    "WHERE upload_id=?",
                    (now, upload_id),
                )
            removed = self._reclaim_locked(conn, now, tenant)
            out = conn.execute(
                "SELECT * FROM uploads WHERE tenant=? AND upload_id=?", (tenant, upload_id)
            ).fetchone()
            conn.execute("COMMIT")
        except AttachmentError:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        for t, sha, _size in removed:
            self.store.remove_blob_file(t, sha)
        return self._upload_view(out)

    # --------------------------------------------------- note write integration
    def validate_specs_for_write(self, conn, tenant: str, specs: list[dict]) -> list[dict]:
        """Resolve attachment specs against completed credentials, in the write tx.

        Only credentials that belong to the tenant, are ``completed`` and have
        not expired can gain a new reference.  Returns the rows to insert.
        """
        now = time.time()
        resolved: list[dict] = []
        seen_ids: set[str] = set()
        for spec in specs:
            if not isinstance(spec, dict):
                raise AttachmentError(400, "invalid_attachment", "attachment entries must be objects")
            upload_id = spec.get("upload_id")
            if not isinstance(upload_id, str) or not UPLOAD_ID_RE.match(upload_id):
                raise AttachmentError(400, "invalid_attachment", "attachment upload_id is malformed")
            attachment_id = spec.get("attachment_id") or "att-" + uuid.uuid4().hex
            if not isinstance(attachment_id, str) or not re.match(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$", attachment_id):
                raise AttachmentError(400, "invalid_attachment_id", "attachment_id is malformed")
            if attachment_id in seen_ids:
                raise AttachmentError(400, "duplicate_attachment_id", f"duplicate attachment_id {attachment_id}")
            seen_ids.add(attachment_id)
            filename = spec.get("filename")
            media_type = spec.get("media_type")
            if filename is not None and not isinstance(filename, str):
                raise AttachmentError(400, "invalid_attachment", "filename must be a string")
            if media_type is not None and not isinstance(media_type, str):
                raise AttachmentError(400, "invalid_attachment", "media_type must be a string")
            row = conn.execute(
                "SELECT * FROM uploads WHERE tenant=? AND upload_id=?", (tenant, upload_id)
            ).fetchone()
            if row is None:
                raise AttachmentError(404, "upload_not_found", f"upload {upload_id} does not exist")
            if row["status"] != UPLOAD_COMPLETED:
                raise AttachmentError(
                    409, "upload_not_completed",
                    f"upload {upload_id} is {row['status']}, not completed",
                    upload_id=upload_id, upload_status=row["status"],
                )
            if float(row["expires_at"]) <= now:
                raise AttachmentError(
                    410, "upload_expired",
                    f"upload {upload_id} expired and can no longer be referenced",
                    upload_id=upload_id,
                )
            blob = conn.execute(
                "SELECT status, size_bytes FROM blobs WHERE tenant=? AND sha256=?",
                (tenant, row["sha256"]),
            ).fetchone()
            if blob is None or blob["status"] != "present":
                raise AttachmentError(
                    409, "upload_content_unavailable",
                    f"verified content for upload {upload_id} is no longer retained; re-upload",
                    upload_id=upload_id,
                )
            resolved.append(
                {
                    "attachment_id": attachment_id,
                    "sha256": row["sha256"],
                    "size_bytes": int(row["size_bytes"]),
                    "filename": filename,
                    "media_type": media_type,
                }
            )
        return resolved

    def replace_note_attachments(
        self, conn, tenant: str, gen: int, note_id: str, specs: list[dict] | None
    ) -> None:
        """Apply attachment changes inside the fenced note-write transaction.

        ``specs is None`` means the field was omitted: keep the current list.
        An explicit list (even empty) replaces the whole list.
        """
        if specs is None:
            return
        resolved = self.validate_specs_for_write(conn, tenant, specs)
        conn.execute(
            "DELETE FROM note_attachments WHERE tenant=? AND gen=? AND note_id=?",
            (tenant, gen, note_id),
        )
        now = time.time()
        for a in resolved:
            conn.execute(
                "INSERT INTO note_attachments(tenant, gen, note_id, attachment_id, sha256, "
                "size_bytes, filename, media_type, added_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (
                    tenant, gen, note_id, a["attachment_id"], a["sha256"], a["size_bytes"],
                    a["filename"], a["media_type"], now,
                ),
            )

    def attachments_for_note(self, tenant: str, gen: int, note_id: str) -> list[dict]:
        conn = self.db.connect()
        try:
            rows = conn.execute(
                "SELECT attachment_id, sha256, size_bytes, filename, media_type, added_at "
                "FROM note_attachments WHERE tenant=? AND gen=? AND note_id=? "
                "ORDER BY attachment_id",
                (tenant, gen, note_id),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def attachments_for_generation(self, tenant: str, gen: int) -> list[dict]:
        conn = self.db.connect()
        try:
            rows = conn.execute(
                "SELECT note_id, attachment_id, sha256, size_bytes, filename, media_type "
                "FROM note_attachments WHERE tenant=? AND gen=? ORDER BY note_id, attachment_id",
                (tenant, gen),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def drop_generation_attachments(self, tenant: str, gen: int) -> None:
        """Used when a workspace generation is reclaimed."""
        conn = self.db.connect()
        try:
            conn.execute(
                "DELETE FROM note_attachments WHERE tenant=? AND gen=?", (tenant, gen)
            )
        finally:
            conn.close()

    # ------------------------------------------------------- snapshot retention
    def reserve_snapshot_attachments(
        self, conn, tenant: str, gen: int, snapshot_id: str
    ) -> list[dict]:
        """Copy the generation's note associations into snapshot retention rows.

        Called inside the snapshot read transaction, before it commits, so the
        blobs cannot be garbage-collected between reading the note and
        registering the snapshot.
        """
        rows = conn.execute(
            "SELECT note_id, attachment_id, sha256, size_bytes, filename, media_type "
            "FROM note_attachments WHERE tenant=? AND gen=?",
            (tenant, gen),
        ).fetchall()
        now = time.time()
        for r in rows:
            conn.execute(
                "INSERT INTO snapshot_attachments(snapshot_id, tenant, note_id, sha256, size_bytes, "
                "attachment_id, filename, media_type) VALUES (?,?,?,?,?,?,?,?)",
                (
                    snapshot_id, tenant, r["note_id"], r["sha256"], int(r["size_bytes"]),
                    r["attachment_id"], r["filename"], r["media_type"],
                ),
            )
        # Touch for deterministic column ordering if the table ever gains ts.
        _ = now
        return [dict(r) for r in rows]

    def release_snapshot_attachments(self, snapshot_id: str) -> None:
        conn = self.db.connect()
        try:
            conn.execute(
                "DELETE FROM snapshot_attachments WHERE snapshot_id=?", (snapshot_id,)
            )
        finally:
            conn.close()

    def snapshot_attachments(self, snapshot_id: str) -> list[dict]:
        conn = self.db.connect()
        try:
            rows = conn.execute(
                "SELECT note_id, attachment_id, sha256, size_bytes, filename, media_type "
                "FROM snapshot_attachments WHERE snapshot_id=? ORDER BY note_id, attachment_id",
                (snapshot_id,),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def restore_generation_attachments(
        self, tenant: str, snapshot_id: str, candidate_gen: int
    ) -> list[dict]:
        """Rebuild note associations on a freshly materialized generation, and
        verify every retained blob is present on disk with the right hash."""
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                "SELECT note_id, attachment_id, sha256, size_bytes, filename, media_type "
                "FROM snapshot_attachments WHERE snapshot_id=? AND tenant=? "
                "ORDER BY note_id, attachment_id",
                (snapshot_id, tenant),
            ).fetchall()
            restored: list[dict] = []
            for r in rows:
                blob = conn.execute(
                    "SELECT status FROM blobs WHERE tenant=? AND sha256=?",
                    (tenant, r["sha256"]),
                ).fetchone()
                if blob is None or blob["status"] != "present":
                    conn.execute("ROLLBACK")
                    raise AttachmentError(
                        422, "snapshot_blob_missing",
                        f"blob {r['sha256'][:12]}... retained by snapshot is gone",
                    )
                dest = self.store.final_path(tenant, r["sha256"])
                if not dest.exists():
                    conn.execute("ROLLBACK")
                    raise AttachmentError(422, "snapshot_blob_missing", "blob file is missing on disk")
                conn.execute(
                    "INSERT INTO note_attachments(tenant, gen, note_id, attachment_id, sha256, "
                    "size_bytes, filename, media_type, added_at) VALUES (?,?,?,?,?,?,?,?,?)",
                    (
                        tenant, candidate_gen, r["note_id"], r["attachment_id"], r["sha256"],
                        int(r["size_bytes"]), r["filename"], r["media_type"], time.time(),
                    ),
                )
                restored.append(dict(r))
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        # Full rehash outside the lock: snapshot verification semantics mirror
        # the per-note length/sha256 checks of the snapshot loader.
        for r in restored:
            dest = self.store.final_path(tenant, r["sha256"])
            length, digest = self.store.hash_file(dest)
            if length != int(r["size_bytes"]) or digest != r["sha256"]:
                raise AttachmentError(
                    422, "snapshot_blob_corrupt",
                    f"retained blob failed verification: {r['attachment_id']}",
                )
        return restored

    # --------------------------------------------------------------- downloads
    def open_download(self, tenant: str, note_id: str, attachment_id: str,
                      actor_id: str | None = None) -> dict:
        """Pin the blob through a *current* note association and return the path.

        The association lookup, blob check and download-pin insert are one
        transaction so a concurrent reclaim can never unlink the file between
        the check and the first byte.  When ``actor_id`` is given the member
        must currently be able to read this note (owner or a grant holder);
        the check commits before any byte is sent, so a revocation that lands
        first makes the download fail instead of leaking content.
        """
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            trow = conn.execute(
                "SELECT current_gen, owner_id FROM tenants WHERE tenant=?", (tenant,)
            ).fetchone()
            if trow is None:
                conn.execute("ROLLBACK")
                raise AttachmentError(404, "tenant_not_found", "tenant does not exist")
            if not trow["owner_id"]:
                conn.execute("ROLLBACK")
                raise AttachmentError(
                    403,
                    "tenant_owner_not_configured",
                    "the tenant has no configured owner; its resources are not accessible",
                )
            gen = int(trow["current_gen"])
            row = conn.execute(
                "SELECT * FROM note_attachments WHERE tenant=? AND gen=? AND note_id=? AND attachment_id=?",
                (tenant, gen, note_id, attachment_id),
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                raise AttachmentError(
                    404, "attachment_not_found",
                    "the current note has no such attachment; downloads must go through a live association",
                )
            if actor_id is not None and actor_id != trow["owner_id"]:
                grant = conn.execute(
                    "SELECT 1 FROM note_grants WHERE tenant=? AND note_id=? AND user_id=? LIMIT 1",
                    (tenant, note_id, actor_id),
                ).fetchone()
                if grant is None:
                    conn.execute("ROLLBACK")
                    raise AttachmentError(
                        403, "access_denied", "the caller cannot read this note's attachments"
                    )
            blob = conn.execute(
                "SELECT status FROM blobs WHERE tenant=? AND sha256=?",
                (tenant, row["sha256"]),
            ).fetchone()
            path = self.store.final_path(tenant, row["sha256"])
            if blob is None or blob["status"] != "present" or not path.exists():
                conn.execute("ROLLBACK")
                raise AttachmentError(409, "attachment_unavailable", "retained file is unavailable")
            download_id = "dl-" + uuid.uuid4().hex
            conn.execute(
                "INSERT INTO attachment_downloads(download_id, tenant, sha256, owner_boot, "
                "started_at) VALUES (?,?,?,?,?)",
                (download_id, tenant, row["sha256"], self.boot_id, time.time()),
            )
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        return {
            "download_id": download_id,
            "tenant": tenant,
            "gen": gen,
            "note_id": note_id,
            "attachment_id": attachment_id,
            "sha256": row["sha256"],
            "size_bytes": int(row["size_bytes"]),
            "filename": row["filename"],
            "media_type": row["media_type"],
            "path": path,
        }

    def finish_download(self, download_id: str) -> None:
        conn = self.db.connect()
        try:
            conn.execute(
                "UPDATE attachment_downloads SET finished_at=? WHERE download_id=? AND finished_at IS NULL",
                (time.time(), download_id),
            )
        finally:
            conn.close()

    def finalize_stale_downloads(self, live_boots: set[str]) -> int:
        """After a crash, downloads owned by a boot that is gone cannot still be
        streaming; release their pins."""
        conn = self.db.connect()
        try:
            q = "UPDATE attachment_downloads SET finished_at=? WHERE finished_at IS NULL"
            params: list = [time.time()]
            if live_boots:
                placeholders = ",".join("?" for _ in live_boots)
                q += f" AND (owner_boot IS NULL OR owner_boot NOT IN ({placeholders}))"
                params.extend(sorted(live_boots))
            cur = conn.execute(q, params)
            return cur.rowcount
        finally:
            conn.close()

    # -------------------------------------------------------------- reclamation
    def _has_retention(self, conn, tenant: str, sha256: str, now: float) -> bool:
        row = conn.execute(
            "SELECT 1 FROM uploads WHERE tenant=? AND sha256=? "
            "AND status IN ('open','completed') AND expires_at>? LIMIT 1",
            (tenant, sha256, now),
        ).fetchone()
        if row:
            return True
        row = conn.execute(
            "SELECT 1 FROM note_attachments WHERE tenant=? AND sha256=? LIMIT 1",
            (tenant, sha256),
        ).fetchone()
        if row:
            return True
        row = conn.execute(
            "SELECT 1 FROM snapshot_attachments WHERE tenant=? AND sha256=? LIMIT 1",
            (tenant, sha256),
        ).fetchone()
        if row:
            return True
        row = conn.execute(
            "SELECT 1 FROM attachment_downloads WHERE tenant=? AND sha256=? AND finished_at IS NULL LIMIT 1",
            (tenant, sha256),
        ).fetchone()
        return row is not None

    def _reclaim_locked(self, conn: sqlite3.Connection, now: float, tenant: str | None) -> list[tuple[str, str, int]]:
        """Mark and delete rows of blobs that lost every retention source.

        Must run inside a write transaction.  A blob with an in-flight download
        is never touched.
        """
        removed: list[tuple[str, str, int]] = []
        tenants = [tenant] if tenant else [
            r["tenant"] for r in conn.execute("SELECT DISTINCT tenant FROM blobs").fetchall()
        ]
        for t in tenants:
            rows = conn.execute(
                "SELECT tenant, sha256, size_bytes FROM blobs "
                "WHERE tenant=? AND status='present'", (t,)
            ).fetchall()
            for r in rows:
                if self._has_retention(conn, t, r["sha256"], now):
                    continue
                downloading = conn.execute(
                    "SELECT 1 FROM attachment_downloads WHERE tenant=? AND sha256=? "
                    "AND finished_at IS NULL LIMIT 1",
                    (t, r["sha256"]),
                ).fetchone()
                if downloading:
                    continue
                conn.execute(
                    "UPDATE blobs SET status='orphaned', reclaimed_at=? WHERE tenant=? AND sha256=?",
                    (now, t, r["sha256"]),
                )
                conn.execute(
                    "DELETE FROM blobs WHERE tenant=? AND sha256=? AND status='orphaned'",
                    (t, r["sha256"]),
                )
                removed.append((t, r["sha256"], int(r["size_bytes"])))
        return removed

    def reclaim_orphans(self, tenant: str | None = None) -> dict:
        """Delete blobs whose last retention source is gone.

        A blob actively downloading is never touched; a blob re-reserved by a
        concurrent request stays because the write lock makes the retention
        check and reservation mutually exclusive.
        """
        now = time.time()
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._sweep_expired_locked(conn, now)
            removed = self._reclaim_locked(conn, now, tenant)
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
        # Unlink after the transaction commits; a crash here leaves a file whose
        # row is already gone, swept by startup garbage collection.
        for t, sha, _size in removed:
            self.store.remove_blob_file(t, sha)
        return {
            "reclaimed_blobs": len(removed),
            "reclaimed_bytes": sum(size for _t, _sha, size in removed),
        }

    def cleanup_orphan_snapshot_rows(self) -> int:
        """Drop snapshot retention rows whose snapshot registration is gone
        (e.g. process died after the locked read but before publishing)."""
        conn = self.db.connect()
        try:
            cur = conn.execute(
                "DELETE FROM snapshot_attachments WHERE snapshot_id NOT IN "
                "(SELECT snapshot_id FROM snapshots)"
            )
            return cur.rowcount
        finally:
            conn.close()

    def startup_recover(self, live_boots: set[str]) -> dict:
        self.store.clean_stale_temps()
        self.store.sweep_garbage_files(self.db)
        self.cleanup_orphan_snapshot_rows()
        self.sweep_expired()
        stale_dl = self.finalize_stale_downloads(live_boots)
        rec = self.reclaim_orphans()
        return {"stale_downloads_finalized": stale_dl, **rec}
