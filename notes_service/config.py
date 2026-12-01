"""Service configuration and filesystem layout."""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path

TENANT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
NOTE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
UPLOAD_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
# Operator identities arrive through the trusted gateway's X-User-ID header.
USER_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
GRANT_ROLES = ("reader", "editor")


def validate_tenant(tenant: str) -> str:
    if not isinstance(tenant, str) or not TENANT_RE.match(tenant):
        raise ValueError("invalid tenant id")
    return tenant


def validate_user_id(user_id: str) -> str:
    if not isinstance(user_id, str) or not USER_ID_RE.match(user_id):
        raise ValueError("invalid user id")
    return user_id


@dataclass
class Settings:
    data_dir: Path
    debug: bool = False
    pause_timeout: float = 60.0
    stale_after: float = 15.0
    heartbeat_interval: float = 2.0
    reclaim_pending_check: float = 30.0
    # Default per-tenant storage quota in bytes; overridable per tenant at
    # runtime through the control DB (tenant_limits) or the admin endpoint.
    default_tenant_quota_bytes: int = 100 * 1024 * 1024
    # How long an issued upload credential stays usable.
    upload_ttl_seconds: float = 900.0
    # Per-active-workspace retention of the offline-sync change log.  Only the
    # most recent ``sync_change_retention`` change rows of a current generation
    # are kept; a client whose cursor points past the retained horizon is told
    # to re-run a full sync.  Version credentials themselves are never pruned.
    sync_change_retention: int = 1000
    # Maximum number of change rows delivered in one changes page.
    sync_page_limit: int = 200

    def __post_init__(self):
        self.data_dir = Path(self.data_dir).resolve()
        self.data_dir.mkdir(parents=True, exist_ok=True)

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            data_dir=Path(os.environ.get("NOTES_DATA_DIR", "./data")),
            debug=os.environ.get("NOTES_DEBUG", "0") not in ("0", "", "false", "False"),
            pause_timeout=float(os.environ.get("NOTES_PAUSE_TIMEOUT", "60")),
            stale_after=float(os.environ.get("NOTES_STALE_AFTER", "15")),
            default_tenant_quota_bytes=int(
                os.environ.get("NOTES_TENANT_QUOTA_BYTES", str(100 * 1024 * 1024))
            ),
            upload_ttl_seconds=float(os.environ.get("NOTES_UPLOAD_TTL_SECONDS", "900")),
            sync_change_retention=max(1, int(os.environ.get("NOTES_SYNC_CHANGE_RETENTION", "1000"))),
            sync_page_limit=max(1, int(os.environ.get("NOTES_SYNC_PAGE_LIMIT", "200"))),
        )

    @property
    def state_db(self) -> Path:
        return self.data_dir / "state.db"

    @property
    def tenants_root(self) -> Path:
        return self.data_dir / "tenants"

    @property
    def snapshots_root(self) -> Path:
        return self.data_dir / "snapshots"

    @property
    def attachments_root(self) -> Path:
        return self.data_dir / "attachments"

    def tenant_attachment_root(self, tenant: str) -> Path:
        validate_tenant(tenant)
        return self.attachments_root / tenant

    def blob_path(self, tenant: str, sha256: str) -> Path:
        if not SHA256_RE.match(sha256):
            raise ValueError("bad sha256")
        # Shard by first two hex chars so a single directory never holds every
        # blob of a busy tenant.
        return self.tenant_attachment_root(tenant) / sha256[:2] / sha256

    def temp_upload_path(self, tenant: str, upload_id: str) -> Path:
        if not UPLOAD_ID_RE.match(upload_id):
            raise ValueError("bad upload id")
        return self.tenant_attachment_root(tenant) / "tmp" / f".upload-{upload_id}.part"

    def tenant_root(self, tenant: str) -> Path:
        validate_tenant(tenant)
        return self.tenants_root / tenant

    def workspace_path(self, tenant: str, gen: int) -> Path:
        return self.tenant_root(tenant) / f"ws-{int(gen)}.db"

    def workspace_name(self, gen: int) -> str:
        return f"ws-{int(gen)}.db"

    # Per-tenant quota overrides are read from the control DB at query time;
    # this file is only an optional deployment-time seed, applied at startup.
    def seed_quota_file(self) -> Path:
        return self.data_dir / "tenant_quotas.json"

    # Deployment-time mapping of tenant -> owner user id.  The same rule is
    # re-applied at every startup to existing and freshly provisioned tenants;
    # ownership is never derived from request data.
    def tenant_owners_file(self) -> Path:
        return Path(
            os.environ.get("NOTES_TENANT_OWNERS_FILE", str(self.data_dir / "tenant_owners.json"))
        )

    def load_tenant_owners(self) -> dict[str, str]:
        """Return the configured ``{tenant: owner_user_id}`` mapping.

        A JSON object is the canonical form.  A JSON array of
        ``{"tenant": ..., "owner": ...}`` entries is also accepted.  Malformed
        entries are skipped rather than failing startup, so a bad line cannot
        silently downgrade another tenant's configured owner.
        """
        path = self.tenant_owners_file()
        if not path.exists():
            return {}
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
        out: dict[str, str] = {}
        entries: list = []
        if isinstance(raw, dict):
            entries = list(raw.items())
        elif isinstance(raw, list):
            for item in raw:
                if isinstance(item, dict) and "tenant" in item and "owner" in item:
                    entries.append((item["tenant"], item["owner"]))
        for tenant, owner in entries:
            try:
                validate_tenant(str(tenant))
                validate_user_id(str(owner))
            except ValueError:
                continue
            out[str(tenant)] = str(owner)
        return out

    def load_seed_quotas(self) -> dict[str, int]:
        path = self.seed_quota_file()
        if not path.exists():
            return {}
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
        out: dict[str, int] = {}
        if isinstance(raw, dict):
            for k, v in raw.items():
                try:
                    validate_tenant(str(k))
                    out[str(k)] = int(v)
                except (ValueError, TypeError):
                    continue
        return out
