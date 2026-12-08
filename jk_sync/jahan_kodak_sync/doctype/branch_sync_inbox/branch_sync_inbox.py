# Copyright (c) 2026, Jahan Kodak and contributors
# For license information, please see license.txt

from frappe.model.document import Document

from jk_sync.db.schema import ensure_composite_indexes

INBOX_COMPOSITE_INDEXES: tuple[tuple[str, list[str]], ...] = (
	(
		"idx_inbox_s2_claim",
		["branch_id", "status", "unmet_stage2_deps", "next_retry_at", "stage2_priority", "branch_seq_id"],
	),
	(
		"idx_inbox_s2_branches",
		["status", "unmet_stage2_deps", "next_retry_at", "branch_id"],
	),
	(
		"idx_inbox_s3_claim",
		[
			"stage3_group_key",
			"status",
			"warehouses_verified",
			"unmet_stage3_deps",
			"next_retry_at",
			"posting_datetime",
			"branch_id",
			"branch_seq_id",
		],
	),
	(
		"idx_inbox_lease_scan",
		["status", "lease_expires_at", "branch_id", "locked_by"],
	),
	("idx_inbox_source", ["source_doctype", "source_docname"]),
	("idx_inbox_migrate", ["migrated_v2", "name"]),
	("idx_inbox_legacy_stub", ["awaiting_legacy_payload", "branch_id"]),
	("idx_inbox_retain", ["status", "processed_at", "payload_pruned_at"]),
)


class BranchSyncInbox(Document):
	pass


def on_doctype_update() -> None:
	ensure_composite_indexes("Branch Sync Inbox", INBOX_COMPOSITE_INDEXES)

