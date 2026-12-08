"""Phase 2.3 (Step 1) — Stage 3 Dynamic Lane Seeding, Claiming, Dual L5/L3 Fencing,
Dependency Gating, and Lease Expiry Recovery.

Implements the Stage 3 coordination primitives strictly on top of the Phase 1A/1B/2.1/2.2
schema and transaction infrastructure (zero schema changes, zero migrations):

Global Lock Hierarchy (Strictly Acyclic):
- ``L1``: ``jk_sync_branch_fairness`` (Stage 2 only; never co-locked with L5)
- ``L5``: ``jk_sync_stage3_group`` (PK: ``group_key ASC``)
- ``L3``: ``tabBranch Sync Inbox`` (PK: ``name ASC``)
- ``L4``: ``jk_sync_stage2_worker_lease`` (Stage 2 only; never co-locked with L5)
- ``L6``: ERPNext business tables (Phase 2.3 Step 2)
- ``L7``: ``jk_sync_dep_anchor`` (PK: ``doc_key ASC``)
- ``L8``: ``jk_sync_dependency``
- ``L9``: ``jk_sync_dep_recompute``
- ``L10``: ``jk_sync_dlq_propagation``

Because no Stage 1, Stage 2, L9, or L10 transaction acquires both L5 and L3, enforcing
``L5 -> L3`` uniformly across every Stage 3 multi-table transaction (and keeping dynamic
lane seeding in standalone L5-only micro-transactions strictly outside Stage 2 Phase B)
guarantees global deadlock freedom.
"""

from __future__ import annotations

import os
import socket
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import frappe

from jk_sync.db.schema import EPOCH_TIMESTAMP
from jk_sync.db.tx import (
	STAGE3_TIMEOUTS,
	FencingLostError,
	SyncTransactionBrokenError,
	execute_fenced_update,
	strict_sync_transaction,
)

STAGE3_WH_LANE_PREFIX = "S3::WH::"
STAGE3_NON_STOCK_LANE_PREFIX = "S3::NON_STOCK::"
STAGE3_LANE_TYPE_WAREHOUSE = "WAREHOUSE"
STAGE3_LANE_TYPE_NON_STOCK = "NON_STOCK"

MAX_STAGE3_GROUP_KEY_LEN = 255
MAX_WORKER_ID_LEN = 160

STAGE3_CLAIM_MAX_STATEMENT_TIME = 15
STAGE3_CLAIM_IDLE_TX_TIMEOUT = 30
STAGE3_CLAIM_CANDIDATE_PAGE_SIZE = 16
STAGE3_RECOVERY_CANDIDATE_PAGE_SIZE = 100
STAGE3_RECOVERY_MAX_SCAN_PAGES = 32
STAGE3_DEP_MAX_STATEMENT_TIME = 20
STAGE3_DEP_IDLE_TX_TIMEOUT = 40
DEFAULT_STAGE3_MAX_RETRIES = 5


@dataclass(frozen=True)
class Stage3LaneRecoveryResult:
	"""Summary returned by Layer 2 orphan-lane self-healing (``recover_missing_stage3_group_lanes``)."""

	discovered_count: int
	created_group_keys: tuple[str, ...]
	already_existed_keys: tuple[str, ...]
	skipped_invalid_keys: tuple[str, ...]


def make_stage3_worker_id(suffix: str | None = None) -> str:
	"""Construct a unique Stage 3 worker identifier (``hostname:pid:token``, <= 160 chars)."""
	host = socket.gethostname()
	pid = os.getpid()
	token = (suffix or uuid.uuid4().hex[:12]).strip()
	raw = f"s3:{host}:{pid}:{token}"
	return raw[:MAX_WORKER_ID_LEN]


# ---------------------------------------------------------------------------
# Step 1A: Canonical Lane Keys & Two-Layer Dynamic Stage 3 Lane Seeding
# ---------------------------------------------------------------------------


def make_stage3_group_key(authoritative_warehouse: str | None, branch_id: str) -> str:
	"""Build canonical ``jk_sync_stage3_group.group_key`` preserving Phase 1A/2.2 conventions.

	- Stock POS Invoices (single validated warehouse): ``S3::WH::{authoritative_warehouse}``
	- Service-only POS Invoices (no stock rows): ``S3::NON_STOCK::{branch_id}``
	"""
	wh = (authoritative_warehouse or "").strip()
	if wh:
		key = f"{STAGE3_WH_LANE_PREFIX}{wh}"
		if len(key) > MAX_STAGE3_GROUP_KEY_LEN:
			raise ValueError(f"Stage 3 warehouse group_key exceeds {MAX_STAGE3_GROUP_KEY_LEN} chars: {key!r}")
		return key

	br = (branch_id or "").strip()
	if not br:
		raise ValueError("branch_id is required to construct a Stage 3 NON_STOCK group_key")
	key = f"{STAGE3_NON_STOCK_LANE_PREFIX}{br}"
	if len(key) > MAX_STAGE3_GROUP_KEY_LEN:
		raise ValueError(f"Stage 3 non-stock group_key exceeds {MAX_STAGE3_GROUP_KEY_LEN} chars: {key!r}")
	return key


def parse_stage3_group_key(group_key: str) -> tuple[str, str | None, str | None]:
	"""Parse canonical ``group_key`` into ``(lane_type, warehouse, branch_id)``."""
	key = (group_key or "").strip()
	if not key or len(key) > MAX_STAGE3_GROUP_KEY_LEN:
		raise ValueError(f"Invalid Stage 3 group_key: {group_key!r}")

	if key.startswith(STAGE3_WH_LANE_PREFIX):
		wh = key[len(STAGE3_WH_LANE_PREFIX) :].strip()
		if not wh:
			raise ValueError(f"Empty warehouse in Stage 3 group_key: {group_key!r}")
		return STAGE3_LANE_TYPE_WAREHOUSE, wh, None

	if key.startswith(STAGE3_NON_STOCK_LANE_PREFIX):
		br = key[len(STAGE3_NON_STOCK_LANE_PREFIX) :].strip()
		if not br:
			raise ValueError(f"Empty branch_id in Stage 3 group_key: {group_key!r}")
		return STAGE3_LANE_TYPE_NON_STOCK, None, br

	raise ValueError(f"Unsupported Stage 3 group_key prefix: {group_key!r}")


def _is_valid_leaf_warehouse(warehouse_name: str) -> bool:
	"""Return True if ``warehouse_name`` exists in ``tabWarehouse`` as a non-group warehouse."""
	rows = frappe.db.sql(
		"""
		SELECT 1
		FROM `tabWarehouse`
		WHERE `name` = %s
			AND IFNULL(`is_group`, 0) = 0
		LIMIT 1
		""",
		(warehouse_name,),
	)
	return bool(rows)


def _resolve_lane_spec(
	*,
	group_key: str | None = None,
	authoritative_warehouse: str | None = None,
	branch_id: str | None = None,
) -> tuple[str, str, str | None, str | None]:
	"""Resolve and cross-validate ``(group_key, lane_type, warehouse, branch_id)``."""
	clean_key = (group_key or "").strip() or None
	clean_wh = (authoritative_warehouse or "").strip() or None
	clean_br = (branch_id or "").strip() or None

	if clean_key is None:
		clean_key = make_stage3_group_key(clean_wh, clean_br or "")

	lane_type, parsed_wh, parsed_br = parse_stage3_group_key(clean_key)

	if lane_type == STAGE3_LANE_TYPE_WAREHOUSE:
		if clean_wh is not None and clean_wh != parsed_wh:
			raise ValueError(
				f"Stage 3 warehouse group_key {clean_key!r} does not match authoritative_warehouse {clean_wh!r}"
			)
		return clean_key, STAGE3_LANE_TYPE_WAREHOUSE, parsed_wh, None

	# NON_STOCK lane
	if clean_wh is not None:
		raise ValueError(
			f"Stage 3 NON_STOCK group_key {clean_key!r} cannot be paired with authoritative_warehouse {clean_wh!r}"
		)
	if clean_br is not None and clean_br != parsed_br:
		raise ValueError(
			f"Stage 3 NON_STOCK group_key {clean_key!r} does not match branch_id {clean_br!r}"
		)
	return clean_key, STAGE3_LANE_TYPE_NON_STOCK, None, parsed_br


def ensure_stage3_group_row(
	*,
	group_key: str | None = None,
	authoritative_warehouse: str | None = None,
	branch_id: str | None = None,
	require_existing_warehouse: bool = False,
) -> bool:
	"""Idempotently ensure one ``jk_sync_stage3_group`` lane row exists in a standalone L5-only tx.

	Lock-order safety invariant:
	- MUST be called strictly outside any active ``strict_sync_transaction`` (never while holding
	  ``L3`` Inbox locks) so Stage 2 post-Phase-B seeding can never invert Stage 3's ``L5 -> L3``
	  lock hierarchy.
	- Fast-paths with a non-locking ``SELECT 1`` probe when the lane already exists (zero writes).
	- Uses ``INSERT IGNORE`` on ``PRIMARY KEY (group_key)`` so concurrent Stage 2 / Stage 3 callers
	  seeding the same new warehouse never collide or error.

	Returns ``True`` if a new row was inserted, ``False`` if the lane already existed.
	"""
	if getattr(frappe.local, "_in_strict_sync_tx", False):
		raise SyncTransactionBrokenError(
			"ensure_stage3_group_row() must execute outside strict_sync_transaction to prevent L3->L5 lock inversion"
		)

	resolved_key, lane_type, wh, br = _resolve_lane_spec(
		group_key=group_key,
		authoritative_warehouse=authoritative_warehouse,
		branch_id=branch_id,
	)

	# Ensure fast existence probe reads a fresh snapshot without holding an open read tx
	frappe.db.rollback()
	exists = frappe.db.sql(
		"SELECT 1 FROM `jk_sync_stage3_group` WHERE `group_key` = %s LIMIT 1",
		(resolved_key,),
	)
	if exists:
		frappe.db.rollback()
		return False

	if require_existing_warehouse and lane_type == STAGE3_LANE_TYPE_WAREHOUSE and wh:
		if not _is_valid_leaf_warehouse(wh):
			frappe.db.rollback()
			raise ValueError(f"Warehouse {wh!r} does not exist as a leaf Warehouse")

	# Release read snapshot before opening the standalone L5-only insert transaction
	frappe.db.rollback()
	with strict_sync_transaction(
		max_statement_time=STAGE3_CLAIM_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE3_CLAIM_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		frappe.db.sql(
			"""
			INSERT IGNORE INTO `jk_sync_stage3_group` (
				`group_key`,
				`lane_type`,
				`warehouse`,
				`branch_id`,
				`status`,
				`fence_version`,
				`last_served_at`
			)
			VALUES (%s, %s, %s, %s, 'IDLE', 0, %s)
			""",
			(resolved_key, lane_type, wh, br, EPOCH_TIMESTAMP),
		)
		cursor = getattr(frappe.db, "_cursor", None)
		inserted = int(cursor.rowcount) if cursor is not None and cursor.rowcount is not None else 0

	return inserted == 1


def recover_missing_stage3_group_lanes(
	*,
	limit: int = 50,
	branch_ids: list[str] | tuple[str, ...] | None = None,
	require_existing_warehouse: bool = True,
) -> Stage3LaneRecoveryResult:
	"""Layer 2 orphan-lane self-healing: discover and seed missing ``jk_sync_stage3_group`` lanes.

	Guarantees that even if a Stage 2 worker crashes between committing Phase B (``STAGE2_DONE``)
	and executing Layer 1's post-commit ``ensure_stage3_group_row()``, eligible Inbox events can
	never remain permanently stranded without a Stage 3 lane.

	Transaction & lock discipline:
	1. Non-locking discovery query (``tabBranch Sync Inbox LEFT JOIN jk_sync_stage3_group``) finds
	   distinct missing ``stage3_group_key`` values, then immediately releases the read snapshot.
	2. Validates each candidate key against its Inbox ``authoritative_warehouse`` / ``branch_id``
	   (and leaf ``Warehouse`` existence for ``WAREHOUSE`` lanes) so malformed keys are never seeded.
	3. Executes one standalone L5-only ``strict_sync_transaction`` performing ``INSERT IGNORE`` in
	   ascending ``group_key`` order — NEVER acquiring L3 and L5 in the same transaction.
	"""
	if int(limit) < 1:
		raise ValueError(f"limit must be >= 1, got {limit}")
	if getattr(frappe.local, "_in_strict_sync_tx", False):
		raise SyncTransactionBrokenError(
			"recover_missing_stage3_group_lanes() must execute outside strict_sync_transaction"
		)

	branch_filter_sql = ""
	params: list[Any] = []
	if branch_ids is not None:
		clean_ids = tuple(b for b in branch_ids if b)
		if not clean_ids:
			return Stage3LaneRecoveryResult(0, (), (), ())
		branch_filter_sql = " AND i.`branch_id` IN %s"
		params.append(clean_ids)
	params.append(int(limit))

	# Step 1: Non-locking discovery on a fresh snapshot
	frappe.db.rollback()
	missing_rows = frappe.db.sql(
		f"""
		SELECT DISTINCT
			i.`stage3_group_key`,
			i.`authoritative_warehouse`,
			i.`branch_id`
		FROM `tabBranch Sync Inbox` i
		LEFT JOIN `jk_sync_stage3_group` g
			ON g.`group_key` = i.`stage3_group_key`
		WHERE i.`status` IN ('STAGE2_DONE', 'STAGE3_RETRY_WAIT')
			AND i.`warehouses_verified` = 1
			AND i.`unmet_stage3_deps` = 0
			AND i.`stage3_group_key` IS NOT NULL
			AND i.`stage3_group_key` != ''
			AND g.`group_key` IS NULL
			{branch_filter_sql}
		ORDER BY i.`stage3_group_key` ASC
		LIMIT %s
		""",
		tuple(params),
		as_dict=True,
	)

	if not missing_rows:
		frappe.db.rollback()
		return Stage3LaneRecoveryResult(0, (), (), ())

	valid_specs: dict[str, tuple[str, str, str | None, str | None]] = {}
	invalid_keys: list[str] = []

	for row in missing_rows:
		raw_key = str(row.get("stage3_group_key") or "").strip()
		row_wh = (row.get("authoritative_warehouse") or "").strip() or None
		row_br = (row.get("branch_id") or "").strip() or None
		try:
			spec = _resolve_lane_spec(
				group_key=raw_key,
				authoritative_warehouse=row_wh,
				branch_id=row_br,
			)
		except ValueError:
			invalid_keys.append(raw_key)
			continue

		resolved_key, lane_type, wh, _br = spec
		if require_existing_warehouse and lane_type == STAGE3_LANE_TYPE_WAREHOUSE and wh:
			if not _is_valid_leaf_warehouse(wh):
				invalid_keys.append(raw_key)
				continue

		valid_specs[resolved_key] = spec

	# Release read snapshot before opening the standalone L5-only insert transaction
	frappe.db.rollback()

	if not valid_specs:
		return Stage3LaneRecoveryResult(
			discovered_count=len(missing_rows),
			created_group_keys=(),
			already_existed_keys=(),
			skipped_invalid_keys=tuple(sorted(set(invalid_keys))),
		)

	created: list[str] = []
	already_existed: list[str] = []

	# Step 2: Standalone L5-only transaction (never touches L3)
	with strict_sync_transaction(
		max_statement_time=STAGE3_CLAIM_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE3_CLAIM_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		for key in sorted(valid_specs.keys()):
			resolved_key, lane_type, wh, br = valid_specs[key]
			frappe.db.sql(
				"""
				INSERT IGNORE INTO `jk_sync_stage3_group` (
					`group_key`,
					`lane_type`,
					`warehouse`,
					`branch_id`,
					`status`,
					`fence_version`,
					`last_served_at`
				)
				VALUES (%s, %s, %s, %s, 'IDLE', 0, %s)
				""",
				(resolved_key, lane_type, wh, br, EPOCH_TIMESTAMP),
			)
			cursor = getattr(frappe.db, "_cursor", None)
			inserted = int(cursor.rowcount) if cursor is not None and cursor.rowcount is not None else 0
			if inserted == 1:
				created.append(resolved_key)
			else:
				already_existed.append(resolved_key)

	return Stage3LaneRecoveryResult(
		discovered_count=len(missing_rows),
		created_group_keys=tuple(created),
		already_existed_keys=tuple(already_existed),
		skipped_invalid_keys=tuple(sorted(set(invalid_keys))),
	)


# ---------------------------------------------------------------------------
# Step 1B: Stage 3 Lane Claiming, Dual L5/L3 Fencing & Guarded L5 Release
# ---------------------------------------------------------------------------

# Allowed columns for fenced Stage 3 Inbox state updates (prevents SQL injection via column names)
_ALLOWED_STAGE3_EVENT_UPDATE_COLUMNS = frozenset(
	{
		"status",
		"locked_by",
		"claim_token",
		"locked_at",
		"lease_expires_at",
		"retry_count",
		"next_retry_at",
		"failed_stage",
		"resume_status",
		"unmet_stage2_deps",
		"unmet_stage3_deps",
		"consolidated_sales_invoice",
		"processed_at",
		"blocked_reason_summary",
		"error_category",
		"last_error_summary",
		"last_attempt_at",
		"last_manual_retry_by",
		"last_manual_retry_at",
		"error_history",
		"error_log",
		"modified",
	}
)


@dataclass(frozen=True)
class Stage3ClaimedWork:
	"""Immutable dual-fenced lease handle for one claimed Stage 3 lane (L5) and event (L3)."""

	worker_id: str
	group_key: str
	lane_type: str
	warehouse: str | None
	branch_id: str
	claim_token: str
	claimed_at: datetime
	lease_expires_at: datetime
	group_fence_version: int
	event_id: str
	event_fence_version: int
	branch_seq_id: int | None
	source_doctype: str | None
	source_docname: str | None
	owner_user: str | None
	authoritative_warehouse: str | None
	posting_datetime: datetime | None
	merge_log_posting_date: Any
	merge_log_posting_time: Any
	retry_count: int


def list_claimable_stage3_groups(
	*,
	now: datetime | None = None,
	group_keys: list[str] | tuple[str, ...] | None = None,
	branch_ids: list[str] | tuple[str, ...] | None = None,
) -> list[dict[str, Any]]:
	"""Return IDLE Stage 3 lanes that have ready events in ``last_served_at ASC`` fairness order.

	Non-locking discovery only; expired ``LOCKED`` lanes are intentionally recovered via
	``recover_expired_stage3_leases()`` rather than silently overwritten here so retry counts
	and fence versions on abandoned events are always updated cleanly.
	"""
	ts = now or frappe.utils.now_datetime()
	extra_where: list[str] = []
	params: list[Any] = [ts]

	if branch_ids is not None:
		clean_branches = tuple(b for b in branch_ids if b)
		if not clean_branches:
			return []
		extra_where.append("AND i.`branch_id` IN %s")
		params.append(clean_branches)

	group_filter_sql = ""
	if group_keys is not None:
		clean_keys = tuple(k for k in group_keys if k)
		if not clean_keys:
			return []
		group_filter_sql = "AND g.`group_key` IN %s"
		params.append(clean_keys)

	branch_exists_sql = " ".join(extra_where)
	rows = frappe.db.sql(
		f"""
		SELECT
			g.`group_key`,
			g.`lane_type`,
			g.`warehouse`,
			g.`branch_id`,
			g.`status`,
			g.`fence_version`,
			g.`last_served_at`
		FROM `jk_sync_stage3_group` g
		WHERE g.`status` = 'IDLE'
			AND EXISTS (
				SELECT 1
				FROM `tabBranch Sync Inbox` i
				WHERE i.`stage3_group_key` = g.`group_key`
					AND i.`status` IN ('STAGE2_DONE', 'STAGE3_RETRY_WAIT')
					AND i.`warehouses_verified` = 1
					AND i.`unmet_stage3_deps` = 0
					AND (i.`next_retry_at` IS NULL OR i.`next_retry_at` <= %s)
					{branch_exists_sql}
			)
			{group_filter_sql}
		ORDER BY g.`last_served_at` ASC, g.`group_key` ASC
		""",
		tuple(params),
		as_dict=True,
	)
	return list(rows)


def _try_claim_stage3_group_in_strict_tx(
	*,
	group_key: str,
	worker_id: str,
	lease_ttl_seconds: int,
	now: datetime,
	branch_ids: list[str] | tuple[str, ...] | None = None,
	candidate_page_size: int = STAGE3_CLAIM_CANDIDATE_PAGE_SIZE,
) -> Stage3ClaimedWork | None:
	"""Attempt atomic ``L5 -> L3`` claim of one Stage 3 lane and its chronological head event.

	Avoids MariaDB secondary-index gap-lock deadlocks on ``idx_inbox_s3_claim`` by:
	1. Locking ``L5`` (``jk_sync_stage3_group`` PK ``FOR UPDATE SKIP LOCKED``).
	2. Discovering candidate Inbox PKs via non-locking paginated ``SELECT`` in chronological
	   order (zero secondary-index gap locks).
	3. Locking each candidate individually via point-PK ``WHERE name = %s FOR UPDATE SKIP LOCKED``
	   and revalidating all eligibility fields against the live locked row.
	"""
	if int(candidate_page_size) < 1:
		raise ValueError(f"candidate_page_size must be >= 1, got {candidate_page_size}")

	claim_token = str(uuid.uuid4())
	lease_expires_at = now + timedelta(seconds=int(lease_ttl_seconds))

	clean_branches: tuple[str, ...] | None = None
	branch_filter_sql = ""
	cand_params: list[Any] = [group_key, now]
	if branch_ids is not None:
		clean_branches = tuple(b for b in branch_ids if b)
		if not clean_branches:
			return None
		branch_filter_sql = " AND `branch_id` IN %s"
		cand_params.append(clean_branches)

	page_size = int(candidate_page_size)

	frappe.db.rollback()
	with strict_sync_transaction(
		max_statement_time=STAGE3_CLAIM_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE3_CLAIM_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	) as tx_ctx:
		# L5: point-PK lock on jk_sync_stage3_group (SKIP LOCKED prevents blocking on busy lanes)
		group_rows = frappe.db.sql(
			"""
			SELECT
				`group_key`,
				`lane_type`,
				`warehouse`,
				`branch_id`,
				`status`,
				`fence_version`,
				`last_served_at`
			FROM `jk_sync_stage3_group`
			WHERE `group_key` = %s
			FOR UPDATE SKIP LOCKED
			""",
			(group_key,),
			as_dict=True,
		)
		if not group_rows:
			return None

		group_row = group_rows[0]
		if group_row.get("status") != "IDLE":
			return None
		old_group_fence = int(group_row.get("fence_version") or 0)

		# Strict chronological head preservation for WAREHOUSE stock lanes:
		# Never let a newer event jump ahead of an older pending/retrying head in the same warehouse
		# (e.g. older invoice waiting on NegativeStockError replenishment). Other warehouses stay unblocked.
		if group_row.get("lane_type") == "WAREHOUSE":
			head_params: list[Any] = [group_key]
			if clean_branches is not None:
				head_params.append(clean_branches)
			head_rows = frappe.db.sql(
				f"""
				SELECT `name`, `status`, `next_retry_at`
				FROM `tabBranch Sync Inbox`
				WHERE `stage3_group_key` = %s
					AND `status` IN ('STAGE2_DONE', 'STAGE3_RETRY_WAIT')
					AND `warehouses_verified` = 1
					AND `unmet_stage3_deps` = 0
					{branch_filter_sql}
				ORDER BY `posting_datetime` ASC, `branch_id` ASC, `branch_seq_id` ASC, `name` ASC
				LIMIT 1
				""",
				tuple(head_params),
				as_dict=True,
			)
			if head_rows:
				head_next_retry = head_rows[0].get("next_retry_at")
				if head_next_retry is not None and head_next_retry > now:
					return None

		# L3 (Stage 1: non-locking paginated candidate PK discovery on idx_inbox_s3_claim;
		# Stage 2: point-PK FOR UPDATE SKIP LOCKED + full revalidation on locked row).
		ev: dict[str, Any] | None = None
		offset = 0
		while True:
			cand_names = frappe.db.sql(
				f"""
				SELECT `name`
				FROM `tabBranch Sync Inbox`
				WHERE `stage3_group_key` = %s
					AND `status` IN ('STAGE2_DONE', 'STAGE3_RETRY_WAIT')
					AND `warehouses_verified` = 1
					AND `unmet_stage3_deps` = 0
					AND (`next_retry_at` IS NULL OR `next_retry_at` <= %s)
					{branch_filter_sql}
				ORDER BY `posting_datetime` ASC, `branch_id` ASC, `branch_seq_id` ASC, `name` ASC
				LIMIT %s OFFSET %s
				""",
				tuple([*cand_params, page_size, offset]),
			)
			if not cand_names:
				break

			for (cand_name,) in cand_names:
				locked_rows = frappe.db.sql(
					"""
					SELECT
						`name`,
						`event_id`,
						`branch_id`,
						`branch_seq_id`,
						`event_type`,
						`source_doctype`,
						`source_docname`,
						`owner_user`,
						`posting_datetime`,
						`merge_log_posting_date`,
						`merge_log_posting_time`,
						`authoritative_warehouse`,
						`stage3_group_key`,
						`status`,
						`warehouses_verified`,
						`unmet_stage3_deps`,
						`next_retry_at`,
						`fence_version`,
						`retry_count`
					FROM `tabBranch Sync Inbox`
					WHERE `name` = %s
					FOR UPDATE SKIP LOCKED
					""",
					(cand_name,),
					as_dict=True,
				)
				if not locked_rows:
					# Candidate row is currently locked by another transaction -> skip cleanly
					continue

				cand = locked_rows[0]
				next_retry = cand.get("next_retry_at")
				if (
					cand.get("stage3_group_key") != group_key
					or cand.get("status") not in ("STAGE2_DONE", "STAGE3_RETRY_WAIT")
					or int(cand.get("warehouses_verified") or 0) != 1
					or int(cand.get("unmet_stage3_deps") or 0) != 0
					or (next_retry is not None and next_retry > now)
					or (clean_branches is not None and cand.get("branch_id") not in clean_branches)
				):
					# Stale candidate modified since snapshot -> skip cleanly
					continue

				ev = cand
				break

			if ev is not None or len(cand_names) < page_size:
				break
			offset += page_size

		if ev is None:
			# Do NOT rotate last_served_at or lock L5 when zero eligible events exist
			return None

		old_event_fence = int(ev.get("fence_version") or 0)

		# Fenced L3 update: transition event to STAGE3_PROCESSING and bump event fence_version
		execute_fenced_update(
			"""
			UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)
			SET
				`status` = 'STAGE3_PROCESSING',
				`locked_by` = %s,
				`claim_token` = %s,
				`locked_at` = %s,
				`lease_expires_at` = %s,
				`fence_version` = `fence_version` + 1,
				`modified` = %s
			WHERE `name` = %s
				AND `stage3_group_key` = %s
				AND `status` IN ('STAGE2_DONE', 'STAGE3_RETRY_WAIT')
				AND `warehouses_verified` = 1
				AND `unmet_stage3_deps` = 0
				AND `fence_version` = %s
			""",
			(
				worker_id,
				claim_token,
				now,
				lease_expires_at,
				now,
				ev["name"],
				group_key,
				old_event_fence,
			),
			expected_rows=1,
			context=f"stage3_claim_event:{group_key}:{ev['name']}",
		)

		# Fenced L5 update: lock lane, record current_event_id, bump group fence_version, rotate fairness
		execute_fenced_update(
			"""
			UPDATE `jk_sync_stage3_group`
			SET
				`status` = 'LOCKED',
				`locked_by` = %s,
				`claim_token` = %s,
				`current_event_id` = %s,
				`lease_expires_at` = %s,
				`fence_version` = `fence_version` + 1,
				`last_served_at` = GREATEST(
					%s,
					DATE_ADD(`last_served_at`, INTERVAL 1 MICROSECOND)
				)
			WHERE `group_key` = %s
				AND `status` = 'IDLE'
				AND `fence_version` = %s
			""",
			(
				worker_id,
				claim_token,
				ev["event_id"],
				lease_expires_at,
				now,
				group_key,
				old_group_fence,
			),
			expected_rows=1,
			context=f"stage3_claim_group:{group_key}",
		)

		from jk_sync.sync.status_feed import append_status_changes_in_tx

		append_status_changes_in_tx(
			[
				{
					"branch_id": str(ev["branch_id"]),
					"event_id": str(ev["event_id"]),
					"prev_status": ev.get("status"),
					"status": "STAGE3_PROCESSING",
					"changed_at": now,
				}
			],
			now=now,
		)

	if not tx_ctx.committed:
		return None

	return Stage3ClaimedWork(
		worker_id=worker_id,
		group_key=group_key,
		lane_type=str(group_row["lane_type"]),
		warehouse=group_row.get("warehouse"),
		branch_id=str(ev["branch_id"]),
		claim_token=claim_token,
		claimed_at=now,
		lease_expires_at=lease_expires_at,
		group_fence_version=old_group_fence + 1,
		event_id=str(ev["event_id"]),
		event_fence_version=old_event_fence + 1,
		branch_seq_id=int(ev["branch_seq_id"]) if ev.get("branch_seq_id") is not None else None,
		source_doctype=ev.get("source_doctype"),
		source_docname=ev.get("source_docname"),
		owner_user=ev.get("owner_user"),
		authoritative_warehouse=ev.get("authoritative_warehouse"),
		posting_datetime=ev.get("posting_datetime"),
		merge_log_posting_date=ev.get("merge_log_posting_date"),
		merge_log_posting_time=ev.get("merge_log_posting_time"),
		retry_count=int(ev.get("retry_count") or 0),
	)


def claim_next_stage3_event(
	*,
	worker_id: str | None = None,
	lease_ttl_seconds: int = STAGE3_TIMEOUTS.lease_ttl,
	now: datetime | None = None,
	group_keys: list[str] | tuple[str, ...] | None = None,
	branch_ids: list[str] | tuple[str, ...] | None = None,
	recover_missing_lanes: bool = True,
) -> Stage3ClaimedWork | None:
	"""Fairly select one claimable Stage 3 lane and atomically claim its head event (``L5 -> L3``).

	When ``recover_missing_lanes=True`` and initial discovery yields no claimable lane, invokes
	Layer 2 ``recover_missing_stage3_group_lanes()`` (standalone L5-only tx) and re-checks once
	so an unseeded new-warehouse lane is picked up automatically without stranding.
	"""
	if int(lease_ttl_seconds) < 1:
		raise ValueError(f"lease_ttl_seconds must be >= 1, got {lease_ttl_seconds}")

	effective_worker_id = (worker_id or make_stage3_worker_id()).strip()[:MAX_WORKER_ID_LEN]
	if not effective_worker_id:
		raise ValueError("worker_id must be a non-empty string")

	ts = now or frappe.utils.now_datetime()

	frappe.db.rollback()
	claimable = list_claimable_stage3_groups(now=ts, group_keys=group_keys, branch_ids=branch_ids)
	if not claimable and recover_missing_lanes:
		rec = recover_missing_stage3_group_lanes(branch_ids=branch_ids)
		if rec.created_group_keys:
			frappe.db.rollback()
			claimable = list_claimable_stage3_groups(now=ts, group_keys=group_keys, branch_ids=branch_ids)

	for group in claimable:
		claimed = _try_claim_stage3_group_in_strict_tx(
			group_key=str(group["group_key"]),
			worker_id=effective_worker_id,
			lease_ttl_seconds=int(lease_ttl_seconds),
			now=ts,
			branch_ids=branch_ids,
		)
		if claimed is not None:
			return claimed

	return None


def lock_and_verify_stage3_claim_in_tx(
	group_key: str,
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_group_fence_version: int,
	expected_event_fence_version: int,
	now: datetime | None = None,
) -> tuple[frappe._dict, frappe._dict]:
	"""Lock both ``L5`` (group) and ``L3`` (event) ``FOR UPDATE`` in ``L5 -> L3`` order and verify dual fencing.

	Must be called inside an active ``strict_sync_transaction()``. Raises ``FencingLostError``
	if either the L5 lane or the L3 event is missing, in the wrong status, owned by a different
	worker/token, has a mismatched ``fence_version``, or has an expired lease.
	"""
	check_now = now or frappe.utils.now_datetime()

	# L5: lock & verify lane ownership, current_event_id, fence_version, and lease TTL
	group_rows = frappe.db.sql(
		"""
		SELECT
			`group_key`,
			`lane_type`,
			`warehouse`,
			`branch_id`,
			`status`,
			`locked_by`,
			`claim_token`,
			`current_event_id`,
			`lease_expires_at`,
			`fence_version`,
			`last_served_at`
		FROM `jk_sync_stage3_group`
		WHERE `group_key` = %s
		FOR UPDATE
		""",
		(group_key,),
		as_dict=True,
	)
	if not group_rows:
		raise FencingLostError(1, 0, context=f"stage3_group_missing:{group_key}")

	g_row = group_rows[0]
	if g_row.get("status") != "LOCKED":
		raise FencingLostError(1, 0, context=f"stage3_group_wrong_status:{group_key}:{g_row.get('status')}")
	if (
		g_row.get("locked_by") != worker_id
		or g_row.get("claim_token") != claim_token
		or g_row.get("current_event_id") != event_id
	):
		raise FencingLostError(
			1,
			0,
			context=f"stage3_group_claim_stolen:{group_key}:owner={g_row.get('locked_by')}",
		)
	if int(g_row.get("fence_version") or 0) != int(expected_group_fence_version):
		raise FencingLostError(
			1,
			0,
			context=(
				f"stage3_group_fence_mismatch:{group_key}:"
				f"expected={expected_group_fence_version},actual={g_row.get('fence_version')}"
			),
		)
	g_exp = g_row.get("lease_expires_at")
	if g_exp is None or g_exp <= check_now:
		raise FencingLostError(1, 0, context=f"stage3_group_lease_expired:{group_key}:expires_at={g_exp}")

	# L3: lock & verify event ownership, status, group_key, fence_version, and lease TTL
	inbox_rows = frappe.db.sql(
		"""
		SELECT
			`name`,
			`event_id`,
			`branch_id`,
			`branch_seq_id`,
			`event_type`,
			`status`,
			`source_doctype`,
			`source_docname`,
			`owner_user`,
			`unmet_stage2_deps`,
			`unmet_stage3_deps`,
			`posting_datetime`,
			`merge_log_posting_date`,
			`merge_log_posting_time`,
			`authoritative_warehouse`,
			`stage3_group_key`,
			`warehouses_verified`,
			`locked_by`,
			`claim_token`,
			`locked_at`,
			`lease_expires_at`,
			`fence_version`,
			`retry_count`,
			`consolidated_sales_invoice`,
			`error_history`
		FROM `tabBranch Sync Inbox`
		WHERE `name` = %s
		FOR UPDATE
		""",
		(event_id,),
		as_dict=True,
	)
	if not inbox_rows:
		raise FencingLostError(1, 0, context=f"stage3_event_missing:{event_id}")

	e_row = inbox_rows[0]
	if e_row.get("status") != "STAGE3_PROCESSING":
		raise FencingLostError(1, 0, context=f"stage3_event_wrong_status:{event_id}:{e_row.get('status')}")
	if e_row.get("stage3_group_key") != group_key:
		raise FencingLostError(
			1,
			0,
			context=f"stage3_event_wrong_group:{event_id}:{e_row.get('stage3_group_key')}",
		)
	if e_row.get("locked_by") != worker_id or e_row.get("claim_token") != claim_token:
		raise FencingLostError(
			1,
			0,
			context=f"stage3_event_claim_stolen:{event_id}:owner={e_row.get('locked_by')}",
		)
	if int(e_row.get("fence_version") or 0) != int(expected_event_fence_version):
		raise FencingLostError(
			1,
			0,
			context=(
				f"stage3_event_fence_mismatch:{event_id}:"
				f"expected={expected_event_fence_version},actual={e_row.get('fence_version')}"
			),
		)
	e_exp = e_row.get("lease_expires_at")
	if e_exp is None or e_exp <= check_now:
		raise FencingLostError(1, 0, context=f"stage3_event_lease_expired:{event_id}:expires_at={e_exp}")

	return g_row, e_row


def fenced_update_stage3_claim_in_tx(
	group_key: str,
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_group_fence_version: int,
	expected_event_fence_version: int,
	event_updates: dict[str, Any],
	release_group: bool = True,
	clear_event_lease_fields: bool = True,
	new_group_lease_expires_at: datetime | None = None,
	now: datetime | None = None,
) -> tuple[int, int]:
	"""Apply dual-fenced pre-commit updates to ``L3`` (Inbox) and ``L5`` (Stage 3 group).

	Caller must already hold ``L5 -> L3`` locks via ``lock_and_verify_stage3_claim_in_tx()``
	inside an active ``strict_sync_transaction()``. Re-checks ownership, ``fence_version``,
	and ``lease_expires_at > now`` on BOTH tables and increments both ``fence_version``s.
	Raises ``FencingLostError`` if either ``rowcount != 1`` so stale workers roll back 100%.

	Returns ``(new_group_fence_version, new_event_fence_version)``.
	"""
	if not event_updates:
		raise ValueError("event_updates must be non-empty")

	invalid_cols = set(event_updates.keys()) - _ALLOWED_STAGE3_EVENT_UPDATE_COLUMNS
	if invalid_cols:
		raise ValueError(f"Disallowed Stage 3 Inbox update columns: {sorted(invalid_cols)}")

	check_now = now or frappe.utils.now_datetime()
	payload_updates = dict(event_updates)
	payload_updates.setdefault("modified", check_now)
	if clear_event_lease_fields:
		payload_updates["locked_by"] = None
		payload_updates["claim_token"] = None
		payload_updates["locked_at"] = None
		payload_updates["lease_expires_at"] = None

	set_clauses = [f"`{col}` = %s" for col in sorted(payload_updates.keys())]
	set_clauses.append("`fence_version` = `fence_version` + 1")
	e_params: list[Any] = [payload_updates[col] for col in sorted(payload_updates.keys())]
	e_params.extend(
		[
			event_id,
			group_key,
			worker_id,
			claim_token,
			int(expected_event_fence_version),
			check_now,
		]
	)

	execute_fenced_update(
		f"""
		UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)
		SET {", ".join(set_clauses)}
		WHERE `name` = %s
			AND `stage3_group_key` = %s
			AND `status` = 'STAGE3_PROCESSING'
			AND `locked_by` = %s
			AND `claim_token` = %s
			AND `fence_version` = %s
			AND `lease_expires_at` > %s
		""",
		tuple(e_params),
		expected_rows=1,
		context=f"stage3_fenced_event_update:{event_id}",
	)

	if release_group:
		execute_fenced_update(
			"""
			UPDATE `jk_sync_stage3_group`
			SET
				`status` = 'IDLE',
				`locked_by` = NULL,
				`claim_token` = NULL,
				`current_event_id` = NULL,
				`lease_expires_at` = NULL,
				`fence_version` = `fence_version` + 1
			WHERE `group_key` = %s
				AND `status` = 'LOCKED'
				AND `locked_by` = %s
				AND `claim_token` = %s
				AND `current_event_id` = %s
				AND `fence_version` = %s
				AND `lease_expires_at` > %s
			""",
			(
				group_key,
				worker_id,
				claim_token,
				event_id,
				int(expected_group_fence_version),
				check_now,
			),
			expected_rows=1,
			context=f"stage3_fenced_group_release:{group_key}",
		)
	else:
		if new_group_lease_expires_at is None:
			raise ValueError("new_group_lease_expires_at is required when release_group=False")
		execute_fenced_update(
			"""
			UPDATE `jk_sync_stage3_group`
			SET
				`lease_expires_at` = %s,
				`fence_version` = `fence_version` + 1
			WHERE `group_key` = %s
				AND `status` = 'LOCKED'
				AND `locked_by` = %s
				AND `claim_token` = %s
				AND `current_event_id` = %s
				AND `fence_version` = %s
				AND `lease_expires_at` > %s
			""",
			(
				new_group_lease_expires_at,
				group_key,
				worker_id,
				claim_token,
				event_id,
				int(expected_group_fence_version),
				check_now,
			),
			expected_rows=1,
			context=f"stage3_fenced_group_renew:{group_key}",
		)

	return int(expected_group_fence_version) + 1, int(expected_event_fence_version) + 1


def release_stage3_group_if_still_owned(
	group_key: str,
	*,
	worker_id: str,
	claim_token: str,
	current_event_id: str,
	expected_group_fence_version: int,
) -> bool:
	"""Guarded L5-only release used after an L3-side ``FencingLostError`` (e.g., concurrent L10 BLOCK).

	Matches ALL six ownership fields (``group_key``, ``status='LOCKED'``, ``locked_by``,
	``claim_token``, ``current_event_id``, ``fence_version``) without touching ``L3``:
	- If ``rowcount == 1``: releases the lane back to ``IDLE`` immediately (incrementing
	  ``fence_version``) so the lane does not remain unnecessarily locked until lease expiry.
	- If ``rowcount == 0``: safe no-op returning ``False`` — never disturbs a lane already
	  reclaimed or owned by a newer worker.
	"""
	if getattr(frappe.local, "_in_strict_sync_tx", False):
		raise SyncTransactionBrokenError(
			"release_stage3_group_if_still_owned() must execute in its own standalone L5-only transaction"
		)

	frappe.db.rollback()
	with strict_sync_transaction(
		max_statement_time=STAGE3_CLAIM_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE3_CLAIM_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		frappe.db.sql(
			"""
			UPDATE `jk_sync_stage3_group`
			SET
				`status` = 'IDLE',
				`locked_by` = NULL,
				`claim_token` = NULL,
				`current_event_id` = NULL,
				`lease_expires_at` = NULL,
				`fence_version` = `fence_version` + 1
			WHERE `group_key` = %s
				AND `status` = 'LOCKED'
				AND `locked_by` = %s
				AND `claim_token` = %s
				AND `current_event_id` = %s
				AND `fence_version` = %s
			""",
			(
				group_key,
				worker_id,
				claim_token,
				current_event_id,
				int(expected_group_fence_version),
			),
		)
		cursor = getattr(frappe.db, "_cursor", None)
		affected = int(cursor.rowcount) if cursor is not None and cursor.rowcount is not None else 0

	return affected == 1


# ---------------------------------------------------------------------------
# Step 1C: Stage 3 Dependency Gate (L5 -> L3 -> L7 -> L8 [-> L10])
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Stage3DependencyEvaluationResult:
	"""Result of evaluating Stage 3 dependencies for a claimed Stage 3 lane and event."""

	event_id: str
	group_key: str
	outcome: str  # "READY" | "DEFERRED_UNMET" | "BLOCKED_PERMANENT"
	unmet_stage2_deps: int
	unmet_stage3_deps: int
	missing_or_unmet: tuple[str, ...]
	blocked_anchors: tuple[str, ...]
	new_inbox_status: str
	new_group_status: str
	new_group_fence_version: int
	new_event_fence_version: int
	dlq_propagation_enqueued: bool = False


def _lock_stage3_l7_anchors_in_tx(
	doc_keys: list[str] | set[str] | tuple[str, ...],
	own_key: str | None,
	check_now: datetime,
) -> tuple[dict[str, dict[str, Any]], set[str]]:
	"""Acquire all required Stage 3 L7 anchor locks in strictly ascending ``doc_key`` order.

	- ``own_key`` (when present): exclusive lock (``FOR UPDATE``) at its sorted position,
	  creating the anchor row via ``INSERT IGNORE`` only if absent.
	- Upstream dependency keys: shared lock (``LOCK IN SHARE MODE``).
	"""
	all_l7_keys = sorted(set(doc_keys) | ({own_key} if own_key else set()))
	anchors: dict[str, dict[str, Any]] = {}
	for dk in all_l7_keys:
		if own_key and dk == own_key:
			a_rows = frappe.db.sql(
				"""
				SELECT
					`doc_key`,
					`stage2_done`,
					`processed`,
					`own_dead_letter_event_id`,
					`blocked_by_upstream`
				FROM `jk_sync_dep_anchor`
				WHERE `doc_key` = %s
				FOR UPDATE
				""",
				(dk,),
				as_dict=True,
			)
			if not a_rows:
				frappe.db.sql(
					"""
					INSERT IGNORE INTO `jk_sync_dep_anchor` (
						`doc_key`, `stage2_done`, `processed`,
						`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
					)
					VALUES (%s, 0, 0, NULL, 0, %s)
					""",
					(dk, check_now),
				)
				a_rows = frappe.db.sql(
					"""
					SELECT
						`doc_key`,
						`stage2_done`,
						`processed`,
						`own_dead_letter_event_id`,
						`blocked_by_upstream`
					FROM `jk_sync_dep_anchor`
					WHERE `doc_key` = %s
					FOR UPDATE
					""",
					(dk,),
					as_dict=True,
				)
		else:
			a_rows = frappe.db.sql(
				"""
				SELECT
					`doc_key`,
					`stage2_done`,
					`processed`,
					`own_dead_letter_event_id`,
					`blocked_by_upstream`
				FROM `jk_sync_dep_anchor`
				WHERE `doc_key` = %s
				LOCK IN SHARE MODE
				""",
				(dk,),
				as_dict=True,
			)
		if a_rows:
			anchors[dk] = a_rows[0]
	return anchors, set(all_l7_keys)


def evaluate_claimed_stage3_dependencies_in_tx(
	group_key: str,
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_group_fence_version: int,
	expected_event_fence_version: int,
	now: datetime | None = None,
	_prelocked_anchors: dict[str, dict[str, Any]] | None = None,
	_prelocked_l7_keys: set[str] | None = None,
) -> Stage3DependencyEvaluationResult:
	"""Evaluate ``STAGE3`` dependencies for a claimed event inside an active ``strict_sync_transaction``.

	Strict lock order: ``L5 (group PK FOR UPDATE) -> L3 (Inbox PK FOR UPDATE) ->
	L7 (sorted doc_key ASC: own_key FOR UPDATE, upstream LOCK IN SHARE MODE) ->
	L8 (sync newly-satisfied edges) [-> L10]``.

	Outcomes:
	- ``READY``: all ``STAGE3`` dependencies are satisfied and none are dead-lettered/blocked.
	  Both ``L5`` (``LOCKED``) and ``L3`` (``STAGE3_PROCESSING``) remain owned by the caller.
	- ``DEFERRED_UNMET``: at least one ``STAGE3`` dependency (e.g., original POS Invoice for a
	  linked return) has not yet reached ``PROCESSED``. Transitions ``L3`` back to ``STAGE2_DONE``
	  with accurate ``unmet_stage3_deps > 0`` and releases ``L5`` to ``IDLE`` (bumping both fences).
	- ``BLOCKED_PERMANENT``: an upstream dependency anchor is dead-lettered or upstream-blocked.
	  Transitions ``L3`` to ``BLOCKED_BY_DEPENDENCY`` with ``resume_status = 'STAGE2_DONE'``,
	  marks own L7 anchor ``blocked_by_upstream = 1``, enqueues deduplicated L10 ``BLOCK``, and
	  releases ``L5`` to ``IDLE`` (bumping both fences).
	"""
	from frappe.utils import cint

	from jk_sync.sync.dependencies import (
		_anchor_belongs_to_other_branch_only,
		_enqueue_dlq_propagation_in_tx,
		make_anchor_doc_key,
	)

	check_now = now or frappe.utils.now_datetime()

	# L5 -> L3: lock and verify dual ownership, fences, and lease TTL
	_g_row, inbox_row = lock_and_verify_stage3_claim_in_tx(
		group_key,
		event_id,
		worker_id=worker_id,
		claim_token=claim_token,
		expected_group_fence_version=expected_group_fence_version,
		expected_event_fence_version=expected_event_fence_version,
		now=check_now,
	)
	branch_id = str(inbox_row["branch_id"])

	# Non-locking discovery of declared dependency edges before locking L7
	dep_rows = frappe.db.sql(
		"""
		SELECT
			`id`,
			`depends_on_doctype`,
			`depends_on_name`,
			`required_stage`,
			`applies_to_stage`,
			`is_satisfied`
		FROM `jk_sync_dependency`
		WHERE `event_id` = %s
		ORDER BY `depends_on_doctype` ASC, `depends_on_name` ASC, `id` ASC
		""",
		(event_id,),
		as_dict=True,
	)

	if not dep_rows:
		if int(inbox_row.get("unmet_stage3_deps") or 0) != 0:
			frappe.db.sql(
				"""
				UPDATE `tabBranch Sync Inbox`
				SET `unmet_stage3_deps` = 0, `modified` = %s
				WHERE `name` = %s
				""",
				(check_now, event_id),
			)
		return Stage3DependencyEvaluationResult(
			event_id=event_id,
			group_key=group_key,
			outcome="READY",
			unmet_stage2_deps=int(inbox_row.get("unmet_stage2_deps") or 0),
			unmet_stage3_deps=0,
			missing_or_unmet=(),
			blocked_anchors=(),
			new_inbox_status="STAGE3_PROCESSING",
			new_group_status="LOCKED",
			new_group_fence_version=int(expected_group_fence_version),
			new_event_fence_version=int(expected_event_fence_version),
		)

	doc_keys = sorted(
		{make_anchor_doc_key(r["depends_on_doctype"], r["depends_on_name"]) for r in dep_rows}
	)
	src_dt = (inbox_row.get("source_doctype") or "").strip()
	src_dn = (inbox_row.get("source_docname") or "").strip()
	own_key = make_anchor_doc_key(src_dt, src_dn) if (src_dt and src_dn) else None
	required_l7_keys = set(doc_keys) | ({own_key} if own_key else set())

	# L7: either reuse complete pre-locked set (from register_missing_stage3_dependency_and_defer,
	# strictly preventing any post-L8 L7 lock acquisition) or acquire all L7 locks in sorted order.
	if _prelocked_anchors is not None:
		if _prelocked_l7_keys is None or not required_l7_keys.issubset(_prelocked_l7_keys):
			raise SyncTransactionBrokenError(
				"Nested Stage 3 dependency evaluation discovered an L7 key not locked before L8"
			)
		anchors = _prelocked_anchors
	else:
		anchors, _locked_keys = _lock_stage3_l7_anchors_in_tx(doc_keys, own_key, check_now)

	unmet_s2 = 0
	unmet_s3 = 0
	missing_or_unmet: list[str] = []
	blocked_anchors: list[str] = []
	dep_ids_to_mark_satisfied: list[int] = []

	for dep in dep_rows:
		dt = dep["depends_on_doctype"]
		dn = dep["depends_on_name"]
		dk = make_anchor_doc_key(dt, dn)
		anchor = anchors.get(dk)
		already_satisfied = cint(dep.get("is_satisfied")) == 1

		cross_branch_mismatch = (
			anchor is not None
			and not already_satisfied
			and _anchor_belongs_to_other_branch_only(dt, dn, branch_id)
		)

		if anchor is not None and not cross_branch_mismatch:
			is_perm_blocked = bool(
				anchor.get("own_dead_letter_event_id") or cint(anchor.get("blocked_by_upstream")) == 1
			)
		else:
			is_perm_blocked = False

		if is_perm_blocked and dep["applies_to_stage"] == "STAGE3":
			reason_ref = anchor.get("own_dead_letter_event_id") or dk  # type: ignore[union-attr]
			blocked_anchors.append(f"{dk} ({reason_ref})")

		if already_satisfied:
			is_sat = True
		elif anchor is None or cross_branch_mismatch:
			is_sat = False
		elif dep["required_stage"] == "STAGE2":
			is_sat = cint(anchor.get("stage2_done")) == 1
		else:
			is_sat = cint(anchor.get("processed")) == 1

		if is_sat and not already_satisfied:
			dep_ids_to_mark_satisfied.append(int(dep["id"]))

		if not is_sat:
			if dep["applies_to_stage"] == "STAGE3":
				unmet_s3 += 1
				missing_or_unmet.append(f"{dk}@{dep['required_stage']}")
			else:
				unmet_s2 += 1

	if blocked_anchors:
		# own_key is already X-locked in sorted L7 order above (never late-inserted or locked after L8)
		if own_key:
			frappe.db.sql(
				"""
				UPDATE `jk_sync_dep_anchor`
				SET `blocked_by_upstream` = 1, `updated_at` = %s
				WHERE `doc_key` = %s
				""",
				(check_now, own_key),
			)

		if dep_ids_to_mark_satisfied:
			frappe.db.sql(
				"""
				UPDATE `jk_sync_dependency`
				SET `is_satisfied` = 1, `satisfied_at` = %s
				WHERE `id` IN %s
					AND `is_satisfied` = 0
				""",
				(check_now, tuple(dep_ids_to_mark_satisfied)),
			)

		summary = (
			f"Blocked in Stage 3 by upstream failed dependency: {', '.join(sorted(set(blocked_anchors)))}"
		)[:500]
		new_gf, new_ef = fenced_update_stage3_claim_in_tx(
			group_key,
			event_id,
			worker_id=worker_id,
			claim_token=claim_token,
			expected_group_fence_version=expected_group_fence_version,
			expected_event_fence_version=expected_event_fence_version,
			event_updates={
				"status": "BLOCKED_BY_DEPENDENCY",
				"resume_status": "STAGE2_DONE",
				"blocked_reason_summary": summary,
				"unmet_stage2_deps": unmet_s2,
				"unmet_stage3_deps": unmet_s3,
			},
			release_group=True,
			clear_event_lease_fields=True,
			now=check_now,
		)

		dlq_enqueued = False
		if src_dt and src_dn:
			dlq_enqueued = _enqueue_dlq_propagation_in_tx(
				action="BLOCK",
				root_doctype=src_dt,
				root_docname=src_dn,
				now=check_now,
			)

		return Stage3DependencyEvaluationResult(
			event_id=event_id,
			group_key=group_key,
			outcome="BLOCKED_PERMANENT",
			unmet_stage2_deps=unmet_s2,
			unmet_stage3_deps=unmet_s3,
			missing_or_unmet=tuple(missing_or_unmet),
			blocked_anchors=tuple(sorted(set(blocked_anchors))),
			new_inbox_status="BLOCKED_BY_DEPENDENCY",
			new_group_status="IDLE",
			new_group_fence_version=new_gf,
			new_event_fence_version=new_ef,
			dlq_propagation_enqueued=bool(dlq_enqueued),
		)

	# L8: sync any newly satisfied dependency rows (idempotent)
	if dep_ids_to_mark_satisfied:
		frappe.db.sql(
			"""
			UPDATE `jk_sync_dependency`
			SET `is_satisfied` = 1, `satisfied_at` = %s
			WHERE `id` IN %s
				AND `is_satisfied` = 0
			""",
			(check_now, tuple(dep_ids_to_mark_satisfied)),
		)

	if unmet_s3 > 0:
		# Defer back to STAGE2_DONE with unmet_stage3_deps > 0 and release L5 to IDLE so
		# Stage 3 does not spin-claim this event until L7 -> L8 -> L9 unblocks it.
		new_gf, new_ef = fenced_update_stage3_claim_in_tx(
			group_key,
			event_id,
			worker_id=worker_id,
			claim_token=claim_token,
			expected_group_fence_version=expected_group_fence_version,
			expected_event_fence_version=expected_event_fence_version,
			event_updates={
				"status": "STAGE2_DONE",
				"unmet_stage2_deps": unmet_s2,
				"unmet_stage3_deps": unmet_s3,
			},
			release_group=True,
			clear_event_lease_fields=True,
			now=check_now,
		)
		return Stage3DependencyEvaluationResult(
			event_id=event_id,
			group_key=group_key,
			outcome="DEFERRED_UNMET",
			unmet_stage2_deps=unmet_s2,
			unmet_stage3_deps=unmet_s3,
			missing_or_unmet=tuple(missing_or_unmet),
			blocked_anchors=(),
			new_inbox_status="STAGE2_DONE",
			new_group_status="IDLE",
			new_group_fence_version=new_gf,
			new_event_fence_version=new_ef,
			dlq_propagation_enqueued=False,
		)

	# All STAGE3 dependencies are satisfied; keep counts accurate and remain STAGE3_PROCESSING / LOCKED
	if (
		int(inbox_row.get("unmet_stage2_deps") or 0) != unmet_s2
		or int(inbox_row.get("unmet_stage3_deps") or 0) != 0
	):
		frappe.db.sql(
			"""
			UPDATE `tabBranch Sync Inbox`
			SET `unmet_stage2_deps` = %s, `unmet_stage3_deps` = 0, `modified` = %s
			WHERE `name` = %s
			""",
			(unmet_s2, check_now, event_id),
		)

	return Stage3DependencyEvaluationResult(
		event_id=event_id,
		group_key=group_key,
		outcome="READY",
		unmet_stage2_deps=unmet_s2,
		unmet_stage3_deps=0,
		missing_or_unmet=(),
		blocked_anchors=(),
		new_inbox_status="STAGE3_PROCESSING",
		new_group_status="LOCKED",
		new_group_fence_version=int(expected_group_fence_version),
		new_event_fence_version=int(expected_event_fence_version),
		dlq_propagation_enqueued=False,
	)


def evaluate_claimed_stage3_dependencies(
	group_key: str,
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_group_fence_version: int,
	expected_event_fence_version: int,
	now: datetime | None = None,
) -> Stage3DependencyEvaluationResult:
	"""Run Stage 3 Phase A dependency gate in a dedicated ``L5 -> L3 -> L7 -> L8 [-> L10]`` tx."""
	ts = now or frappe.utils.now_datetime()
	frappe.db.rollback()
	with strict_sync_transaction(
		max_statement_time=STAGE3_DEP_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE3_DEP_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		return evaluate_claimed_stage3_dependencies_in_tx(
			group_key,
			event_id,
			worker_id=worker_id,
			claim_token=claim_token,
			expected_group_fence_version=expected_group_fence_version,
			expected_event_fence_version=expected_event_fence_version,
			now=ts,
		)


def register_missing_stage3_dependency_and_defer(
	group_key: str,
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_group_fence_version: int,
	expected_event_fence_version: int,
	depends_on_doctype: str,
	depends_on_name: str,
	required_stage: str = "PROCESSED",
	now: datetime | None = None,
) -> Stage3DependencyEvaluationResult:
	"""Record a runtime-discovered missing ``STAGE3`` dependency in L8 and defer/block atomically.

	Strict lock order: ``L5 -> L3 -> L7 (sorted doc_keys including new dep + own_key) ->
	L8 (INSERT IGNORE missing STAGE3 edge + sync) [-> L10]``.
	"""
	from jk_sync.sync.dependencies import VALID_ANCHOR_STAGES, make_anchor_doc_key

	if required_stage not in VALID_ANCHOR_STAGES:
		raise ValueError(f"Invalid required_stage: {required_stage!r}")

	dt = (depends_on_doctype or "").strip()
	dn = (depends_on_name or "").strip()
	if not dt or not dn:
		raise ValueError("depends_on_doctype and depends_on_name must be non-empty")

	check_now = now or frappe.utils.now_datetime()
	new_doc_key = make_anchor_doc_key(dt, dn)

	frappe.db.rollback()
	with strict_sync_transaction(
		max_statement_time=STAGE3_DEP_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE3_DEP_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		_g_row, inbox_row = lock_and_verify_stage3_claim_in_tx(
			group_key,
			event_id,
			worker_id=worker_id,
			claim_token=claim_token,
			expected_group_fence_version=expected_group_fence_version,
			expected_event_fence_version=expected_event_fence_version,
			now=check_now,
		)
		src_dt = (inbox_row.get("source_doctype") or "").strip()
		src_dn = (inbox_row.get("source_docname") or "").strip()
		if src_dt == dt and src_dn == dn:
			raise ValueError(f"Self-dependency cycle rejected for {dt}::{dn}")

		existing_dep_rows = frappe.db.sql(
			"""
			SELECT `depends_on_doctype`, `depends_on_name`
			FROM `jk_sync_dependency`
			WHERE `event_id` = %s
			""",
			(event_id,),
			as_dict=True,
		)
		dep_l7_keys = sorted(
			{make_anchor_doc_key(r["depends_on_doctype"], r["depends_on_name"]) for r in existing_dep_rows}
			| {new_doc_key}
		)
		own_key = make_anchor_doc_key(src_dt, src_dn) if (src_dt and src_dn) else None

		# Unconditionally acquire ALL required L7 locks (own_key FOR UPDATE + upstream LOCK IN SHARE MODE)
		# in strictly ascending doc_key order BEFORE inserting into L8.
		prelocked_anchors, prelocked_keys = _lock_stage3_l7_anchors_in_tx(
			dep_l7_keys, own_key, check_now
		)

		frappe.db.sql(
			"""
			INSERT IGNORE INTO `jk_sync_dependency` (
				`event_id`,
				`branch_id`,
				`depends_on_doctype`,
				`depends_on_name`,
				`required_stage`,
				`applies_to_stage`,
				`is_satisfied`,
				`satisfied_at`,
				`created_at`
			)
			VALUES (%s, %s, %s, %s, %s, 'STAGE3', 0, NULL, %s)
			""",
			(event_id, inbox_row["branch_id"], dt, dn, required_stage, check_now),
		)

		return evaluate_claimed_stage3_dependencies_in_tx(
			group_key,
			event_id,
			worker_id=worker_id,
			claim_token=claim_token,
			expected_group_fence_version=expected_group_fence_version,
			expected_event_fence_version=expected_event_fence_version,
			now=check_now,
			_prelocked_anchors=prelocked_anchors,
			_prelocked_l7_keys=prelocked_keys,
		)


# ---------------------------------------------------------------------------
# Step 1D: Stage 3 Lease Expiry & Recovery (Pass 1: L5 -> L3, Pass 2: Orphan L3)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Stage3LeaseRecoveryResult:
	"""Summary returned by ``recover_expired_stage3_leases()``."""

	recovered_groups: tuple[dict[str, Any], ...]
	recovered_events: tuple[dict[str, Any], ...]
	orphan_events_recovered: tuple[dict[str, Any], ...]
	preserved_events: tuple[dict[str, Any], ...]


def _fetch_expired_stage3_orphan_page_in_tx(
	*,
	ts: datetime,
	page_size: int,
	clean_gkeys: tuple[str, ...] | None,
	clean_branches: tuple[str, ...] | None,
	last_name: str | None,
) -> list[str]:
	"""Non-locking keyset-paginated discovery of one expired Stage 3 orphan Inbox page.

	Strictly ordered by ``name ASC`` using keyset cursor ``name > %s`` (no ``FOR UPDATE``,
	no ``OFFSET``) to avoid MariaDB secondary-index next-key/gap locks during Pass 2 recovery.
	"""
	params: list[Any] = [ts]
	extra_where: list[str] = []
	if clean_gkeys is not None:
		extra_where.append("AND `stage3_group_key` IN %s")
		params.append(clean_gkeys)
	if clean_branches is not None:
		extra_where.append("AND `branch_id` IN %s")
		params.append(clean_branches)
	if last_name is not None:
		extra_where.append("AND `name` > %s")
		params.append(last_name)
	params.append(int(page_size))
	extra_sql = "\n\t\t\t".join(extra_where)

	rows = frappe.db.sql(
		f"""
		SELECT `name`
		FROM `tabBranch Sync Inbox`
		WHERE `status` = 'STAGE3_PROCESSING'
			AND `lease_expires_at` IS NOT NULL
			AND `lease_expires_at` <= %s
			{extra_sql}
		ORDER BY `name` ASC
		LIMIT %s
		""",
		tuple(params),
	)
	return [str(r[0]) for r in rows]


def recover_expired_stage3_leases(
	*,
	now: datetime | None = None,
	limit: int = 100,
	max_retries: int = DEFAULT_STAGE3_MAX_RETRIES,
	group_keys: list[str] | tuple[str, ...] | None = None,
	branch_ids: list[str] | tuple[str, ...] | None = None,
) -> Stage3LeaseRecoveryResult:
	"""Recover expired Stage 3 ``L5`` lane leases and ``L3`` Inbox leases in two strict passes.

	Pass 1 (``L5 -> L3 [-> L7 (sorted doc_key ASC) -> L10]``):
	- Locks expired ``jk_sync_stage3_group`` rows (``status = 'LOCKED' AND lease_expires_at <= now``)
	  using ``ORDER BY group_key ASC LIMIT %s FOR UPDATE SKIP LOCKED``.
	- Resets each expired lane to ``IDLE`` and increments ``L5.fence_version``.
	- Locks any linked ``current_event_id`` rows in ``tabBranch Sync Inbox`` in ascending ``name`` order
	  and recovers ``L3`` **ONLY** if ``L3`` is still ``STAGE3_PROCESSING`` with the exact same
	  ``locked_by`` and ``claim_token`` as the expired lane. Newer valid states (such as L10
	  ``BLOCKED_BY_DEPENDENCY`` or already-completed ``PROCESSED``) are strictly preserved.
	- Recovered ``L3`` rows use ``USE INDEX (PRIMARY)``, increment ``L3.fence_version``, increment
	  ``retry_count``, clear lease fields, and transition to ``STAGE3_RETRY_WAIT`` (immediately
	  eligible via ``next_retry_at = now``) or ``DEAD_LETTER`` (with ``failed_stage = 'STAGE3'`` +
	  atomic L7 pre-locking in canonical ``doc_key ASC`` order & L10 ``BLOCK`` enqueue via
	  ``mark_anchor_dead_letter_in_tx()``) if ``retry_count + 1 >= max_retries``.

	Pass 2 (standalone ``L3 [-> L7 (sorted doc_key ASC) -> L10]``):
	- Recovers any remaining orphaned ``tabBranch Sync Inbox`` rows stuck in
	  ``STAGE3_PROCESSING`` with ``lease_expires_at <= now`` (e.g., if ``L5`` was already released)
	  using non-locking keyset-paginated candidate discovery (``name > last_name ORDER BY name ASC``,
	  bounded by ``STAGE3_RECOVERY_CANDIDATE_PAGE_SIZE`` and ``STAGE3_RECOVERY_MAX_SCAN_PAGES``),
	  individual point-PK ``WHERE name = %s FOR UPDATE SKIP LOCKED``, live eligibility revalidation,
	  and fenced point-PK ``USE INDEX (PRIMARY)`` updates checking ``lease_expires_at <= now``.
	"""
	from jk_sync.sync.dependencies import make_anchor_doc_key, mark_anchor_dead_letter_in_tx

	if limit < 1:
		raise ValueError(f"limit must be >= 1, got {limit}")
	if max_retries < 1:
		raise ValueError(f"max_retries must be >= 1, got {max_retries}")

	page_size = int(STAGE3_RECOVERY_CANDIDATE_PAGE_SIZE)
	max_scan_pages = int(STAGE3_RECOVERY_MAX_SCAN_PAGES)
	if page_size < 1:
		raise ValueError(f"STAGE3_RECOVERY_CANDIDATE_PAGE_SIZE must be >= 1, got {page_size}")
	if max_scan_pages < 1:
		raise ValueError(f"STAGE3_RECOVERY_MAX_SCAN_PAGES must be >= 1, got {max_scan_pages}")

	ts = now or frappe.utils.now_datetime()

	clean_gkeys: tuple[str, ...] | None = None
	if group_keys is not None:
		clean_gkeys = tuple(g for g in group_keys if g)
		if not clean_gkeys:
			return Stage3LeaseRecoveryResult((), (), (), ())

	clean_branches: tuple[str, ...] | None = None
	if branch_ids is not None:
		clean_branches = tuple(b for b in branch_ids if b)
		if not clean_branches:
			return Stage3LeaseRecoveryResult((), (), (), ())

	recovered_groups: list[dict[str, Any]] = []
	recovered_events: list[dict[str, Any]] = []
	preserved_events: list[dict[str, Any]] = []
	orphan_events: list[dict[str, Any]] = []

	# -----------------------------------------------------------------------
	# Pass 1: Expired L5 lanes + linked L3 events (L5 -> L3 -> L7 -> L10)
	# -----------------------------------------------------------------------
	p1_filters: list[str] = [
		"`status` = 'LOCKED'",
		"`lease_expires_at` IS NOT NULL",
		"`lease_expires_at` <= %s",
	]
	p1_params: list[Any] = [ts]
	if clean_gkeys is not None:
		p1_filters.append("`group_key` IN %s")
		p1_params.append(clean_gkeys)
	if clean_branches is not None:
		p1_filters.append("(`branch_id` IN %s OR `branch_id` IS NULL)")
		p1_params.append(clean_branches)
	p1_params.append(int(limit))

	frappe.db.rollback()
	with strict_sync_transaction(
		max_statement_time=STAGE3_CLAIM_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE3_CLAIM_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		expired_groups = frappe.db.sql(
			f"""
			SELECT
				`group_key`,
				`lane_type`,
				`warehouse`,
				`branch_id`,
				`locked_by`,
				`claim_token`,
				`current_event_id`,
				`lease_expires_at`,
				`fence_version`
			FROM `jk_sync_stage3_group`
			WHERE {" AND ".join(p1_filters)}
			ORDER BY `group_key` ASC
			LIMIT %s
			FOR UPDATE SKIP LOCKED
			""",
			tuple(p1_params),
			as_dict=True,
		)

		linked_claims: list[tuple[str, dict[str, Any]]] = []
		for g_row in expired_groups:
			gkey = str(g_row["group_key"])
			old_gf = int(g_row.get("fence_version") or 0)
			execute_fenced_update(
				"""
				UPDATE `jk_sync_stage3_group`
				SET
					`status` = 'IDLE',
					`locked_by` = NULL,
					`claim_token` = NULL,
					`current_event_id` = NULL,
					`lease_expires_at` = NULL,
					`fence_version` = `fence_version` + 1
				WHERE `group_key` = %s
					AND `status` = 'LOCKED'
					AND `fence_version` = %s
				""",
				(gkey, old_gf),
				expected_rows=1,
				context=f"stage3_recover_group:{gkey}",
			)
			recovered_groups.append(
				{
					"group_key": gkey,
					"previous_locked_by": g_row.get("locked_by"),
					"previous_claim_token": g_row.get("claim_token"),
					"previous_event_id": g_row.get("current_event_id"),
					"old_group_fence_version": old_gf,
					"new_group_fence_version": old_gf + 1,
				}
			)
			if g_row.get("current_event_id"):
				linked_claims.append((str(g_row["current_event_id"]), g_row))

		# Lock linked L3 rows in strictly ascending Inbox PK (`name`) order
		linked_claims.sort(key=lambda pair: pair[0])
		p1_dead_letters: list[tuple[str, str, str, int]] = []
		for eid, g_row in linked_claims:
			e_rows = frappe.db.sql(
				"""
				SELECT
					`name`,
					`event_id`,
					`branch_id`,
					`source_doctype`,
					`source_docname`,
					`status`,
					`locked_by`,
					`claim_token`,
					`fence_version`,
					`retry_count`,
					`lease_expires_at`
				FROM `tabBranch Sync Inbox`
				WHERE `name` = %s
				FOR UPDATE
				""",
				(eid,),
				as_dict=True,
			)
			if not e_rows:
				continue
			e_row = e_rows[0]

			# Preserve newer valid states (e.g., L10 BLOCKED_BY_DEPENDENCY or PROCESSED)
			if (
				e_row.get("status") != "STAGE3_PROCESSING"
				or e_row.get("locked_by") != g_row.get("locked_by")
				or e_row.get("claim_token") != g_row.get("claim_token")
			):
				preserved_events.append(
					{
						"event_id": eid,
						"group_key": g_row["group_key"],
						"preserved_status": e_row.get("status"),
						"fence_version": int(e_row.get("fence_version") or 0),
					}
				)
				continue

			old_ef = int(e_row.get("fence_version") or 0)
			next_retry_count = int(e_row.get("retry_count") or 0) + 1
			if next_retry_count >= max_retries:
				new_status = "DEAD_LETTER"
				next_retry_at = None
				note = (
					f"Stage 3 lease expired ({e_row.get('locked_by')}) on lane {g_row['group_key']} "
					f"and exceeded max retries ({max_retries})."
				)
			else:
				new_status = "STAGE3_RETRY_WAIT"
				next_retry_at = ts
				note = (
					f"Stage 3 lease expired ({e_row.get('locked_by')}) on lane {g_row['group_key']}; "
					f"recovered for retry #{next_retry_count}."
				)

			execute_fenced_update(
				"""
				UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)
				SET
					`status` = %s,
					`locked_by` = NULL,
					`claim_token` = NULL,
					`locked_at` = NULL,
					`lease_expires_at` = NULL,
					`fence_version` = `fence_version` + 1,
					`retry_count` = %s,
					`next_retry_at` = %s,
					`failed_stage` = 'STAGE3',
					`error_log` = %s,
					`modified` = %s
				WHERE `name` = %s
					AND `status` = 'STAGE3_PROCESSING'
					AND `fence_version` = %s
				""",
				(
					new_status,
					next_retry_count,
					next_retry_at,
					note,
					ts,
					eid,
					old_ef,
				),
				expected_rows=1,
				context=f"stage3_recover_event:{eid}",
			)

			rec_entry: dict[str, Any] = {
				"event_id": eid,
				"group_key": g_row["group_key"],
				"branch_id": e_row.get("branch_id"),
				"new_status": new_status,
				"retry_count": next_retry_count,
				"old_fence_version": old_ef,
				"new_fence_version": old_ef + 1,
				"dlq_propagation_enqueued": False,
			}
			recovered_events.append(rec_entry)
			if new_status == "DEAD_LETTER":
				src_dt = (e_row.get("source_doctype") or "").strip()
				src_dn = (e_row.get("source_docname") or "").strip()
				if src_dt and src_dn:
					p1_dead_letters.append((src_dt, src_dn, eid, len(recovered_events) - 1))

		# Phase 2 of Pass 1 (L7 sorted doc_key ASC -> L10): pre-lock ALL L7 anchors in canonical
		# doc_key ASC order BEFORE any L10 writes to strictly preserve L5 -> L3 -> L7 -> L10 order.
		if p1_dead_letters:
			ordered_p1 = sorted(
				p1_dead_letters,
				key=lambda item: (make_anchor_doc_key(item[0], item[1]), item[2]),
			)
			seen_p1_keys: set[str] = set()
			for src_dt, src_dn, _eid, _idx in ordered_p1:
				dk = make_anchor_doc_key(src_dt, src_dn)
				if dk in seen_p1_keys:
					continue
				seen_p1_keys.add(dk)
				frappe.db.sql(
					"""
					INSERT IGNORE INTO `jk_sync_dep_anchor` (
						`doc_key`, `stage2_done`, `processed`,
						`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
					)
					VALUES (%s, 0, 0, NULL, 0, %s)
					""",
					(dk, ts),
				)
				frappe.db.sql(
					"SELECT `doc_key` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s FOR UPDATE",
					(dk,),
				)

			for src_dt, src_dn, eid, idx in ordered_p1:
				enqueued = mark_anchor_dead_letter_in_tx(
					src_dt,
					src_dn,
					dead_letter_event_id=eid,
					now=ts,
				)
				recovered_events[idx]["dlq_propagation_enqueued"] = bool(enqueued)

	# -----------------------------------------------------------------------
	# Pass 2: Orphan expired L3 rows in STAGE3_PROCESSING (L3 -> L7 -> L10)
	# -----------------------------------------------------------------------
	frappe.db.rollback()
	with strict_sync_transaction(
		max_statement_time=STAGE3_CLAIM_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE3_CLAIM_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		# Stage 1 (non-locking keyset-paginated discovery) ->
		# Stage 2 (individual point-PK FOR UPDATE SKIP LOCKED + live eligibility revalidation)
		expired_orphans: list[dict[str, Any]] = []
		last_name: str | None = None
		pages_scanned = 0
		while len(expired_orphans) < int(limit) and pages_scanned < max_scan_pages:
			page_names = _fetch_expired_stage3_orphan_page_in_tx(
				ts=ts,
				page_size=page_size,
				clean_gkeys=clean_gkeys,
				clean_branches=clean_branches,
				last_name=last_name,
			)
			pages_scanned += 1
			if not page_names:
				break

			for cand_name in page_names:
				locked_rows = frappe.db.sql(
					"""
					SELECT
						`name`,
						`event_id`,
						`branch_id`,
						`stage3_group_key`,
						`source_doctype`,
						`source_docname`,
						`locked_by`,
						`claim_token`,
						`status`,
						`fence_version`,
						`retry_count`,
						`lease_expires_at`
					FROM `tabBranch Sync Inbox`
					WHERE `name` = %s
					FOR UPDATE SKIP LOCKED
					""",
					(cand_name,),
					as_dict=True,
				)
				if not locked_rows:
					# Currently locked by another transaction (active worker or peer recovery) -> skip cleanly
					continue

				cand = locked_rows[0]
				cand_lease_exp = cand.get("lease_expires_at")
				if (
					cand.get("status") != "STAGE3_PROCESSING"
					or cand_lease_exp is None
					or cand_lease_exp > ts
					or (clean_gkeys is not None and cand.get("stage3_group_key") not in clean_gkeys)
					or (clean_branches is not None and cand.get("branch_id") not in clean_branches)
				):
					# Stale candidate (renewed, completed, blocked, or already recovered) -> skip cleanly
					continue

				expired_orphans.append(cand)
				if len(expired_orphans) >= int(limit):
					break

			if len(expired_orphans) >= int(limit) or len(page_names) < page_size:
				break
			last_name = page_names[-1]

		p2_dead_letters: list[tuple[str, str, str, int]] = []
		for e_row in expired_orphans:
			eid = str(e_row["name"])
			old_ef = int(e_row.get("fence_version") or 0)
			next_retry_count = int(e_row.get("retry_count") or 0) + 1
			if next_retry_count >= max_retries:
				new_status = "DEAD_LETTER"
				next_retry_at = None
				note = (
					f"Orphan Stage 3 lease expired ({e_row.get('locked_by')}) "
					f"and exceeded max retries ({max_retries})."
				)
			else:
				new_status = "STAGE3_RETRY_WAIT"
				next_retry_at = ts
				note = (
					f"Orphan Stage 3 lease expired ({e_row.get('locked_by')}); "
					f"recovered for retry #{next_retry_count}."
				)

			execute_fenced_update(
				"""
				UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)
				SET
					`status` = %s,
					`locked_by` = NULL,
					`claim_token` = NULL,
					`locked_at` = NULL,
					`lease_expires_at` = NULL,
					`fence_version` = `fence_version` + 1,
					`retry_count` = %s,
					`next_retry_at` = %s,
					`failed_stage` = 'STAGE3',
					`error_log` = %s,
					`modified` = %s
				WHERE `name` = %s
					AND `status` = 'STAGE3_PROCESSING'
					AND `fence_version` = %s
					AND `lease_expires_at` IS NOT NULL
					AND `lease_expires_at` <= %s
				""",
				(
					new_status,
					next_retry_count,
					next_retry_at,
					note,
					ts,
					eid,
					old_ef,
					ts,
				),
				expected_rows=1,
				context=f"stage3_recover_orphan_event:{eid}",
			)

			rec_entry = {
				"event_id": eid,
				"group_key": e_row.get("stage3_group_key"),
				"branch_id": e_row.get("branch_id"),
				"new_status": new_status,
				"retry_count": next_retry_count,
				"old_fence_version": old_ef,
				"new_fence_version": old_ef + 1,
				"dlq_propagation_enqueued": False,
			}
			orphan_events.append(rec_entry)
			if new_status == "DEAD_LETTER":
				src_dt = (e_row.get("source_doctype") or "").strip()
				src_dn = (e_row.get("source_docname") or "").strip()
				if src_dt and src_dn:
					p2_dead_letters.append((src_dt, src_dn, eid, len(orphan_events) - 1))

		# Phase 2 of Pass 2 (L7 sorted doc_key ASC -> L10): pre-lock ALL L7 anchors in canonical
		# doc_key ASC order BEFORE any L10 writes to strictly preserve L3 -> L7 -> L10 order.
		if p2_dead_letters:
			ordered_p2 = sorted(
				p2_dead_letters,
				key=lambda item: (make_anchor_doc_key(item[0], item[1]), item[2]),
			)
			seen_p2_keys: set[str] = set()
			for src_dt, src_dn, _eid, _idx in ordered_p2:
				dk = make_anchor_doc_key(src_dt, src_dn)
				if dk in seen_p2_keys:
					continue
				seen_p2_keys.add(dk)
				frappe.db.sql(
					"""
					INSERT IGNORE INTO `jk_sync_dep_anchor` (
						`doc_key`, `stage2_done`, `processed`,
						`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
					)
					VALUES (%s, 0, 0, NULL, 0, %s)
					""",
					(dk, ts),
				)
				frappe.db.sql(
					"SELECT `doc_key` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s FOR UPDATE",
					(dk,),
				)

			for src_dt, src_dn, eid, idx in ordered_p2:
				enqueued = mark_anchor_dead_letter_in_tx(
					src_dt,
					src_dn,
					dead_letter_event_id=eid,
					now=ts,
				)
				orphan_events[idx]["dlq_propagation_enqueued"] = bool(enqueued)

	if recovered_events or orphan_events:
		from jk_sync.sync.status_feed import append_status_changes_in_tx, is_status_feed_enabled

		if is_status_feed_enabled():
			with strict_sync_transaction(max_statement_time=10, idle_tx_timeout=20):
				append_status_changes_in_tx(
					[
						{
							"branch_id": rec.get("branch_id"),
							"event_id": rec["event_id"],
							"prev_status": "STAGE3_PROCESSING",
							"status": rec["new_status"],
							"error_summary": "Stage 3 lease expired and recovered.",
							"changed_at": ts,
						}
						for rec in (recovered_events + orphan_events)
						if rec.get("branch_id")
					],
					now=ts,
				)

	return Stage3LeaseRecoveryResult(
		recovered_groups=tuple(recovered_groups),
		recovered_events=tuple(recovered_events),
		orphan_events_recovered=tuple(orphan_events),
		preserved_events=tuple(preserved_events),
	)



