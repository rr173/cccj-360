"""Service configuration and filesystem layout."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

TENANT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
NOTE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


def validate_tenant(tenant: str) -> str:
    if not isinstance(tenant, str) or not TENANT_RE.match(tenant):
        raise ValueError("invalid tenant id")
    return tenant


@dataclass
class Settings:
    data_dir: Path
    debug: bool = False
    pause_timeout: float = 60.0
    stale_after: float = 15.0
    heartbeat_interval: float = 2.0
    reclaim_pending_check: float = 30.0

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

    def tenant_root(self, tenant: str) -> Path:
        validate_tenant(tenant)
        return self.tenants_root / tenant

    def workspace_path(self, tenant: str, gen: int) -> Path:
        return self.tenant_root(tenant) / f"ws-{int(gen)}.db"

    def workspace_name(self, gen: int) -> str:
        return f"ws-{int(gen)}.db"
