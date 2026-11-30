"""Application factory re-exported for ``uvicorn notes_service.app:app``."""

from __future__ import annotations

import os

from .app import create_app
from .config import Settings

_settings = Settings.from_env()
app = create_app(_settings)
