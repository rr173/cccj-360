"""Member sharing: per-tenant ownership, per-note grants, visibility, cursors.

All sharing state lives in the control SQLite database, so it is durable across
restarts and serialized through the same ``BEGIN IMMEDIATE`` write lock the rest
of the service uses.

Roles
=====

* The tenant **owner** is named by deployment configuration
  (``tenant_owners.json`` / ``NOTES_TENANT_OWNERS_FILE``), never by request
  data.  The same mapping is re-applied at every startup to existing and new
  tenants.  A tenant without a configured owner serves nobody.
* A **reader** grant on a note permits reading, syncing and downloading that
  note's currently associated attachments.
* An **editor** grant adds text edits through the ordinary update API and the
  offline-draft API.  Note creation, attachment writes and tenant administration
  stay owner-only.

Grant epochs
============

Every grant row carries a monotonically increasing ``grant_epoch``.  Inserting,
re-granting, changing the role of, or revoking a grant for a member:

* bumps that member's epoch (a revoke simply removes the row), and
* deletes the member's single ``sync_cursors`` row, so the next changes call
  fails with ``resync_required`` and the device must run a full sync.

Re-granting the *same* role is a no-op: no epoch bump and no cursor
invalidation.  Revoke followed by a fresh grant is always a new epoch, even
when the role is identical, so an old cursor can never survive a revoke.

Version credentials are claimed per member (``credential_claims``): a credential
only works in a draft while the claim's epoch equals the member's current
continuous grant epoch.  Any permission change breaks the equality and forces
the member to re-claim the current credential through a sync.

Cursors
=======

Cursor tokens bind ``(tenant, user, generation, seq, grant_epoch)`` and are only
honored for the tenant and user they were issued to.  Change pages are filtered
to the member's current visibility while the watermark still advances over the
underlying log, so a visible change can never be skipped; visibility itself only
changes together with an epoch bump, which invalidates the cursor.
"""

from __future__ import annotations

import base64
import json
import sqlite3
import time

from .config import GRANT_ROLES, Settings, validate_tenant, validate_user_id
from .schema import Database


class SharingError(Exception):
    def __init__(self, status: int, code: str, message: str, **extra):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = extra


def _now() -> float:
    return time.time()


# --------------------------------------------------------------------- cursors
def encode_cursor(gen: int, seq: int, tenant: str, user_id: str, grant_epoch: int) -> str:
    raw = json.dumps(
        {"g": int(gen), "s": int(seq), "t": tenant, "u": user_id, "e": int(grant_epoch)},
        sort_keys=True,
    ).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(token: str) -> dict:
    try:
        padded = token + "=" * (-len(token) % 4)
        raw = base64.urlsafe_b64decode(padded.encode())
        data = json.loads(raw.decode())
        gen = int(data["g"])
        seq = int(data["s"])
        tenant = str(data["t"])
        user_id = str(data["u"])
        grant_epoch = int(data["e"])
    except (ValueError, TypeError, KeyError, json.JSONDecodeError) as exc:
        raise SharingError(
            400, "invalid_cursor", "cursor is malformed; start from a full sync"
        ) from exc
    if gen < 1 or seq < 0 or grant_epoch < 0:
        raise SharingError(
            400, "invalid_cursor", "cursor is malformed; start from a full sync"
        )
    try:
        validate_tenant(tenant)
        validate_user_id(user_id)
    except ValueError as exc:
        raise SharingError(
            400, "invalid_cursor", "cursor is malformed; start from a full sync"
        ) from exc
    return {"gen": gen, "seq": seq, "tenant": tenant, "user_id": user_id, "grant_epoch": grant_epoch}


class SharingManager:
    def __init__(self, settings: Settings, db: Database):
        self.s = settings
        self.db = db

    # ------------------------------------------------------------ ownership
    def apply_configured_owner(self, tenant: str) -> None:
        """Re-apply the deployment owner mapping to one tenant row.

        Owners come exclusively from configuration; an absent mapping leaves
        the tenant unowned (and therefore closed) rather than inferring an
        owner from request traffic.
        """
        owner = self.s.load_tenant_owners().get(tenant)
        conn = self.db.connect()
        try:
            if owner is None:
                return
            conn.execute(
                "UPDATE tenants SET owner_id=? WHERE tenant=?", (owner, tenant)
            )
        finally:
            conn.close()

    def seed_all_configured_owners(self) -> int:
        """Startup sweep: configure owners for every tenant in the mapping."""
        owners = self.s.load_tenant_owners()
        if not owners:
            return 0
        conn = self.db.connect()
        try:
            n = 0
            for tenant, owner in owners.items():
                cur = conn.execute(
                    "UPDATE tenants SET owner_id=? WHERE tenant=?", (owner, tenant)
                )
                n += cur.rowcount
            return n
        finally:
            conn.close()

    def owner_of(self, conn: sqlite3.Connection, tenant: str) -> str | None:
        row = conn.execute(
            "SELECT owner_id FROM tenants WHERE tenant=?", (tenant,)
        ).fetchone()
        if row is None:
            raise SharingError(404, "tenant_not_found", "tenant does not exist")
        owner = row["owner_id"]
        return owner if owner else None

    def require_owner(self, conn: sqlite3.Connection, tenant: str, user_id: str) -> str:
        """Authorize an owner-only operation inside an open transaction."""
        owner = self.owner_of(conn, tenant)
        if owner is None:
            raise SharingError(
                403,
                "tenant_owner_not_configured",
                "the tenant has no configured owner; its resources are not accessible",
            )
        if user_id != owner:
            raise SharingError(
                403, "owner_required", "this operation is restricted to the tenant owner"
            )
        return owner

    def require_tenant_access(self, conn: sqlite3.Connection, tenant: str, user_id: str) -> str:
        """Authorize any tenant-scoped request: the tenant must have a configured
        owner and the caller must be that owner or hold at least one grant."""
        owner = self.owner_of(conn, tenant)
        if owner is None:
            raise SharingError(
                403,
                "tenant_owner_not_configured",
                "the tenant has no configured owner; its resources are not accessible",
            )
        if user_id == owner:
            return owner
        grant = conn.execute(
            "SELECT 1 FROM note_grants WHERE tenant=? AND user_id=? LIMIT 1",
            (tenant, user_id),
        ).fetchone()
        if grant is None:
            raise SharingError(
                403, "access_denied", "the caller has no access to this tenant"
            )
        return owner

    # ------------------------------------------------------------- grant CRUD
    def put_grant(
        self, tenant: str, actor: str, note_id: str, user_id: str, role: str
    ) -> dict:
        """Grant ``role`` on ``note_id`` to ``user_id`` (owner only).

        Re-submitting the existing role changes nothing (no epoch bump, the
        member's cursor stays valid).  A new grant or a role change bumps the
        member's epoch and invalidates their cursor.
        """
        if role not in GRANT_ROLES:
            raise SharingError(
                400, "invalid_role", f"role must be one of {sorted(GRANT_ROLES)}"
            )
        try:
            validate_user_id(user_id)
        except ValueError as exc:
            raise SharingError(400, "invalid_user_id", "user id is malformed") from exc
        now = _now()
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            owner = self.require_owner(conn, tenant, actor)
            if user_id == owner:
                raise SharingError(
                    409, "grant_to_owner", "the tenant owner already holds full access"
                )
            # The note must exist in the current workspace.
            from . import workspace as wsmod

            trow = conn.execute(
                "SELECT current_dir FROM tenants WHERE tenant=?", (tenant,)
            ).fetchone()
            if trow is None:
                conn.execute("ROLLBACK")
                raise SharingError(404, "tenant_not_found", "tenant does not exist")
            ws_path = self.s.tenant_root(tenant) / trow["current_dir"]
            if wsmod.get_note(ws_path, note_id) is None:
                conn.execute("ROLLBACK")
                raise SharingError(404, "note_not_found", "note does not exist")
            row = conn.execute(
                "SELECT role, grant_epoch FROM note_grants "
                "WHERE tenant=? AND note_id=? AND user_id=?",
                (tenant, note_id, user_id),
            ).fetchone()
            if row is None:
                # Epochs are continuous across revocations: the durable
                # high-water mark survives the deleted grant rows, so a
                # re-grant always starts above every epoch the member held
                # before and can never resurrect an old cursor or claim.
                conn.execute(
                    "INSERT INTO grant_epochs(tenant, user_id, next_epoch) VALUES (?,?,1) "
                    "ON CONFLICT(tenant, user_id) DO NOTHING",
                    (tenant, user_id),
                )
                wm = conn.execute(
                    "SELECT next_epoch FROM grant_epochs WHERE tenant=? AND user_id=?",
                    (tenant, user_id),
                ).fetchone()
                new_epoch = int(wm["next_epoch"])
                conn.execute(
                    "UPDATE grant_epochs SET next_epoch=? WHERE tenant=? AND user_id=?",
                    (new_epoch + 1, tenant, user_id),
                )
                conn.execute(
                    "INSERT INTO note_grants(tenant, note_id, user_id, role, grant_epoch, "
                    "created_at, updated_at) VALUES (?,?,?,?,?,?,?)",
                    (tenant, note_id, user_id, role, new_epoch, now, now),
                )
                self._invalidate_cursor_locked(conn, tenant, user_id)
                view = {
                    "tenant": tenant,
                    "note_id": note_id,
                    "user_id": user_id,
                    "role": role,
                    "grant_epoch": new_epoch,
                    "changed": True,
                    "status": "granted",
                }
            elif row["role"] == role:
                # Idempotent re-submission of the same setting.
                view = {
                    "tenant": tenant,
                    "note_id": note_id,
                    "user_id": user_id,
                    "role": role,
                    "grant_epoch": int(row["grant_epoch"]),
                    "changed": False,
                    "status": "unchanged",
                }
            else:
                # The watermark is the single authoritative epoch counter for
                # the member, so even with several concurrent grants every new
                # epoch is strictly greater than every previous one.
                wm = conn.execute(
                    "SELECT next_epoch FROM grant_epochs WHERE tenant=? AND user_id=?",
                    (tenant, user_id),
                ).fetchone()
                new_epoch = max(int(row["grant_epoch"]) + 1, int(wm["next_epoch"]))
                conn.execute(
                    "UPDATE grant_epochs SET next_epoch=? WHERE tenant=? AND user_id=?",
                    (new_epoch + 1, tenant, user_id),
                )
                conn.execute(
                    "UPDATE note_grants SET role=?, grant_epoch=?, updated_at=? "
                    "WHERE tenant=? AND note_id=? AND user_id=?",
                    (role, new_epoch, now, tenant, note_id, user_id),
                )
                self._invalidate_cursor_locked(conn, tenant, user_id)
                view = {
                    "tenant": tenant,
                    "note_id": note_id,
                    "user_id": user_id,
                    "role": role,
                    "grant_epoch": new_epoch,
                    "changed": True,
                    "status": "role_changed",
                }
            conn.execute("COMMIT")
            return view
        except SharingError:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def revoke_grant(self, tenant: str, actor: str, note_id: str, user_id: str) -> dict:
        """Remove a member's grant (owner only).  Idempotent: revoking a grant
        that does not exist reports ``absent`` without touching anything else."""
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self.require_owner(conn, tenant, actor)
            row = conn.execute(
                "SELECT role, grant_epoch FROM note_grants "
                "WHERE tenant=? AND note_id=? AND user_id=?",
                (tenant, note_id, user_id),
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                return {
                    "tenant": tenant,
                    "note_id": note_id,
                    "user_id": user_id,
                    "changed": False,
                    "status": "absent",
                }
            conn.execute(
                "DELETE FROM note_grants WHERE tenant=? AND note_id=? AND user_id=?",
                (tenant, note_id, user_id),
            )
            self._invalidate_cursor_locked(conn, tenant, user_id)
            conn.execute("COMMIT")
            return {
                "tenant": tenant,
                "note_id": note_id,
                "user_id": user_id,
                "changed": True,
                "status": "revoked",
                "previous_role": row["role"],
                "previous_grant_epoch": int(row["grant_epoch"]),
            }
        except SharingError:
            raise
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def list_note_grants(self, tenant: str, actor: str, note_id: str) -> list[dict]:
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self.require_owner(conn, tenant, actor)
            rows = conn.execute(
                "SELECT user_id, role, grant_epoch, created_at, updated_at "
                "FROM note_grants WHERE tenant=? AND note_id=? "
                "ORDER BY user_id",
                (tenant, note_id),
            ).fetchall()
            conn.execute("COMMIT")
            return [dict(r) for r in rows]
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def list_tenant_grants(self, tenant: str, actor: str) -> list[dict]:
        conn = self.db.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self.require_owner(conn, tenant, actor)
            rows = conn.execute(
                "SELECT note_id, user_id, role, grant_epoch, created_at, updated_at "
                "FROM note_grants WHERE tenant=? ORDER BY note_id, user_id",
                (tenant,),
            ).fetchall()
            conn.execute("COMMIT")
            return [dict(r) for r in rows]
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    # ---------------------------------------------------------- visibility
    def current_grant(
        self, conn: sqlite3.Connection, tenant: str, user_id: str, note_id: str
    ) -> sqlite3.Row | None:
        return conn.execute(
            "SELECT role, grant_epoch FROM note_grants "
            "WHERE tenant=? AND note_id=? AND user_id=?",
            (tenant, note_id, user_id),
        ).fetchone()

    def require_note_read(
        self, conn: sqlite3.Connection, tenant: str, user_id: str, note_id: str
    ) -> str:
        """Return the caller's effective role ('owner' | 'reader' | 'editor') or
        raise inside an open transaction.  Called before any content is served."""
        owner = self.owner_of(conn, tenant)
        if owner is None:
            raise SharingError(
                403,
                "tenant_owner_not_configured",
                "the tenant has no configured owner; its resources are not accessible",
            )
        if user_id == owner:
            return "owner"
        grant = self.current_grant(conn, tenant, user_id, note_id)
        if grant is None:
            raise SharingError(
                403, "access_denied", "the caller cannot read this note"
            )
        return str(grant["role"])

    def require_note_edit(
        self, conn: sqlite3.Connection, tenant: str, user_id: str, note_id: str
    ) -> str:
        role = self.require_note_read(conn, tenant, user_id, note_id)
        if role == "reader":
            raise SharingError(
                403, "editor_required", "the caller only holds reader access to this note"
            )
        return role

    def visible_note_ids(
        self, conn: sqlite3.Connection, tenant: str, user_id: str
    ) -> set[str] | None:
        """None means "all notes" (the owner); otherwise the granted note set."""
        owner = self.owner_of(conn, tenant)
        if owner is None:
            raise SharingError(
                403,
                "tenant_owner_not_configured",
                "the tenant has no configured owner; its resources are not accessible",
            )
        if user_id == owner:
            return None
        rows = conn.execute(
            "SELECT note_id FROM note_grants WHERE tenant=? AND user_id=?",
            (tenant, user_id),
        ).fetchall()
        return {r["note_id"] for r in rows}

    # ------------------------------------------------------------- cursors
    def current_epoch(self, conn: sqlite3.Connection, tenant: str, user_id: str) -> int:
        """MAX of the member's grant epochs (0 for the owner, who has no rows)."""
        row = conn.execute(
            "SELECT COALESCE(MAX(grant_epoch), 0) AS e FROM note_grants "
            "WHERE tenant=? AND user_id=?",
            (tenant, user_id),
        ).fetchone()
        return int(row["e"])

    def _invalidate_cursor_locked(
        self, conn: sqlite3.Connection, tenant: str, user_id: str
    ) -> None:
        """Delete the member's cursor row inside an already-open write txn."""
        conn.execute(
            "DELETE FROM sync_cursors WHERE tenant=? AND user_id=?",
            (tenant, user_id),
        )

    def store_cursor(
        self,
        conn: sqlite3.Connection,
        *,
        tenant: str,
        user_id: str,
        gen: int,
        seq: int,
        grant_epoch: int,
    ) -> str:
        """Upsert the member's single durable cursor and return its token."""
        now = _now()
        conn.execute(
            "INSERT INTO sync_cursors(tenant, user_id, gen, seq, grant_epoch, issued_at) "
            "VALUES (?,?,?,?,?,?) ON CONFLICT(tenant, user_id) DO UPDATE SET "
            "gen=excluded.gen, seq=excluded.seq, grant_epoch=excluded.grant_epoch, "
            "issued_at=excluded.issued_at",
            (tenant, user_id, int(gen), int(seq), int(grant_epoch), now),
        )
        return encode_cursor(int(gen), int(seq), tenant, user_id, int(grant_epoch))

    def verify_cursor_token(
        self, conn: sqlite3.Connection, token: str, *, tenant: str, user_id: str
    ) -> dict:
        """Validate a cursor presented on a changes request.

        Checks token binding (tenant+user), the durable cursor row (a grant
        change deletes it -> resync) and epoch continuity (an old token cannot
        be reused after a newer full sync or a re-grant).
        """
        data = decode_cursor(token)
        if data["tenant"] != tenant or data["user_id"] != user_id:
            raise SharingError(
                409,
                "resync_required",
                "this cursor was issued to a different tenant or user; run a full sync",
            )
        row = conn.execute(
            "SELECT gen, seq, grant_epoch FROM sync_cursors "
            "WHERE tenant=? AND user_id=?",
            (tenant, user_id),
        ).fetchone()
        if row is None:
            raise SharingError(
                409,
                "resync_required",
                "the sync position was invalidated by a permission change; run a full sync",
            )
        if (
            int(row["gen"]) != data["gen"]
            or int(row["seq"]) != data["seq"]
            or int(row["grant_epoch"]) != data["grant_epoch"]
        ):
            raise SharingError(
                409,
                "resync_required",
                "the cursor is stale; run a full sync",
            )
        return data

    # ----------------------------------------------------- credential claims
    def claim_credential(
        self,
        conn: sqlite3.Connection,
        *,
        tenant: str,
        user_id: str,
        gen: int,
        note_id: str,
        credential: str,
    ) -> None:
        """Record that a member obtained a version credential while their current
        grant epoch is in force.  Idempotent upsert; owner calls are skipped."""
        grant = self.current_grant(conn, tenant, user_id, note_id)
        if grant is None:
            return
        conn.execute(
            "INSERT INTO credential_claims(tenant, user_id, gen, note_id, credential, "
            "grant_epoch, claimed_at) VALUES (?,?,?,?,?,?,?) "
            "ON CONFLICT(tenant, user_id, credential) DO UPDATE SET "
            "gen=excluded.gen, note_id=excluded.note_id, grant_epoch=excluded.grant_epoch, "
            "claimed_at=excluded.claimed_at",
            (
                tenant,
                user_id,
                int(gen),
                note_id,
                credential,
                int(grant["grant_epoch"]),
                _now(),
            ),
        )

    def require_credential_claim(
        self,
        conn: sqlite3.Connection,
        *,
        tenant: str,
        user_id: str,
        note_id: str,
        credential: str,
    ) -> None:
        """A member's draft may only build on a credential they claimed during
        their current continuous grant.  Any permission change bumps the grant
        epoch, so a claim from before the change fails and must be re-claimed."""
        grant = self.current_grant(conn, tenant, user_id, note_id)
        if grant is None:
            raise SharingError(
                403, "access_denied", "the caller has no access to this note"
            )
        if str(grant["role"]) != "editor":
            raise SharingError(
                403, "editor_required", "the caller only holds reader access to this note"
            )
        claim = conn.execute(
            "SELECT grant_epoch FROM credential_claims "
            "WHERE tenant=? AND user_id=? AND credential=?",
            (tenant, user_id, credential),
        ).fetchone()
        if claim is None or int(claim["grant_epoch"]) != int(grant["grant_epoch"]):
            raise SharingError(
                409,
                "invalid_credential",
                "the credential is no longer valid after a permission change; "
                "re-sync and claim a current credential",
                note_id=note_id,
            )
