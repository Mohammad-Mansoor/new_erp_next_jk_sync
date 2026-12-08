"""Post-model-sync patch to initialize Sync v2 raw tables, sequence, indexes, custom field, and seed rows."""

from __future__ import annotations

from jk_sync.db.schema import ensure_sync_v2_schema


def execute() -> None:
	ensure_sync_v2_schema()
