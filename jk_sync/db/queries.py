"""Canonical SQL query primitives for Sync v2 local sequencing and Stage 2/3 candidate ordering."""

from __future__ import annotations

from datetime import datetime

import frappe

from jk_sync.db.schema import OUTBOX_SEQUENCE_NAME

STAGE2_CANDIDATE_SQL = """
	SELECT
		`name`,
		`event_id`,
		`branch_id`,
		`branch_seq_id`,
		`event_type`,
		`stage2_priority`,
		`status`,
		`fence_version`
	FROM `tabBranch Sync Inbox`
	WHERE `branch_id` = %s
		AND `status` IN ('RECEIVED', 'STAGE2_RETRY_WAIT')
		AND `unmet_stage2_deps` = 0
		AND (`next_retry_at` IS NULL OR `next_retry_at` <= %s)
	ORDER BY `stage2_priority` ASC, `branch_seq_id` ASC, `name` ASC
	LIMIT %s
"""

STAGE3_CANDIDATE_SQL = """
	SELECT
		`name`,
		`event_id`,
		`branch_id`,
		`branch_seq_id`,
		`posting_datetime`,
		`status`,
		`fence_version`,
		`authoritative_warehouse`,
		`stage3_group_key`,
		`source_doctype`,
		`source_docname`,
		`merge_log_posting_date`,
		`merge_log_posting_time`
	FROM `tabBranch Sync Inbox`
	WHERE `stage3_group_key` = %s
		AND `status` IN ('STAGE2_DONE', 'STAGE3_RETRY_WAIT')
		AND `warehouses_verified` = 1
		AND `unmet_stage3_deps` = 0
		AND (`next_retry_at` IS NULL OR `next_retry_at` <= %s)
	ORDER BY `posting_datetime` ASC, `branch_id` ASC, `branch_seq_id` ASC, `name` ASC
	LIMIT %s
"""


def allocate_local_outbox_seq_id() -> int:
	"""Allocate the next branch-local sequence ID from this server's MariaDB SEQUENCE.

	Each branch runs an independent MariaDB database and sequence; this value is unique
	within the originating branch and is never allocated or coordinated globally across branches.
	"""
	rows = frappe.db.sql(f"SELECT NEXT VALUE FOR `{OUTBOX_SEQUENCE_NAME}`")
	return int(rows[0][0])


def fetch_stage2_candidates_for_branch(
	branch_id: str,
	*,
	now: datetime | None = None,
	limit: int = 1,
) -> list[frappe._dict]:
	"""Fetch ready Stage 2 Inbox candidates for one branch in priority + branch sequence order.

	Strictly scoped to ``branch_id = %s`` so one branch's ``branch_seq_id`` is never compared
	against another branch's sequence.
	"""
	if limit < 1:
		raise ValueError(f"limit must be >= 1, got {limit}")
	ts = now or frappe.utils.now_datetime()
	return frappe.db.sql(STAGE2_CANDIDATE_SQL, (branch_id, ts, int(limit)), as_dict=True)


def fetch_stage3_candidates_for_group(
	stage3_group_key: str,
	*,
	now: datetime | None = None,
	limit: int = 1,
) -> list[frappe._dict]:
	"""Fetch ready Stage 3 Inbox candidates for a single warehouse or non-stock lane.

	Ordering guarantees:
	1. ``posting_datetime ASC`` preserves chronological stock-ledger order across the lane.
	2. ``branch_id ASC`` isolates same-timestamp ties by branch BEFORE comparing ``branch_seq_id``,
	   so sequence numbers from different branches are never compared as one global sequence.
	3. ``branch_seq_id ASC`` orders same-timestamp events within the same branch (legacy ``NULL``
	   rows sort ahead of positive Sync v2 sequence values).
	4. ``name ASC`` (``event_id``) provides deterministic final tie-breaking.
	"""
	if limit < 1:
		raise ValueError(f"limit must be >= 1, got {limit}")
	ts = now or frappe.utils.now_datetime()
	return frappe.db.sql(STAGE3_CANDIDATE_SQL, (stage3_group_key, ts, int(limit)), as_dict=True)
