# Copyright (c) 2026, Jahan Kodak and contributors
# For license information, please see license.txt

from frappe.model.document import Document

from jk_sync.db.schema import ensure_composite_indexes

OUTBOX_COMPOSITE_INDEXES: tuple[tuple[str, list[str]], ...] = (
	("idx_outbox_send", ["status", "next_retry_at", "seq_id"]),
	("idx_outbox_lease", ["status", "lease_expires_at"]),
	("idx_outbox_source", ["source_doctype", "source_docname"]),
	("idx_outbox_migrate", ["migrated_v2", "name"]),
	("idx_outbox_retain", ["status", "completed_at"]),
)


class BranchSyncOutbox(Document):
	pass


def on_doctype_update() -> None:
	ensure_composite_indexes("Branch Sync Outbox", OUTBOX_COMPOSITE_INDEXES)

