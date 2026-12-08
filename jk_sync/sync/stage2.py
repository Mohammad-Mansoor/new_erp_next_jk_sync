"""Phase 2.2 (Steps 1 & 2) — Stage 2 Fair Branch Scheduling, Atomic Claiming, Leases & Fencing.

Implements the Cloud-side Stage 2 scheduling and claiming primitives on top of the Phase 1A/1B
database foundations (zero schema changes):

- **Step 1 (Fair Branch Scheduling & Candidate Selection)**:
  - Least-recently-dispatched (LRD) branch fairness via ``jk_sync_branch_fairness``
    (``last_dispatched_at ASC, branch_id ASC``), prioritizing idle branches with zero active
    Stage 2 workers (Pass 1) before optional overflow onto least-loaded busy branches (Pass 2).
  - Branches with zero eligible events are skipped cleanly without blocking other branches.
  - Branch-scoped candidate ordering delegates to Phase 1B's
    ``jk_sync.db.queries.fetch_stage2_candidates_for_branch()``
    (``stage2_priority ASC, branch_seq_id ASC, name ASC``), never comparing sequence numbers
    across different branches.

- **Step 2 (Atomic Claiming, Worker Leases, Recovery & Fencing)**:
  - Expired ``jk_sync_stage2_worker_lease`` cleanup runs in a standalone pre-transaction
    (strictly preserving ``L1 -> L3 -> L4`` lock monotonicity).
  - Atomic claim runs inside ``strict_sync_transaction()`` with ``forbid_inner_commit=True``:
    locks ``L1 (jk_sync_branch_fairness PK FOR UPDATE SKIP LOCKED)`` ->
    locks & claims up to ``batch_size`` eligible ``L3 (tabBranch Sync Inbox FOR UPDATE SKIP LOCKED)``
    rows using ``execute_fenced_update()`` ->
    rotates already-locked ``L1.last_dispatched_at`` monotonically ->
    records the worker slot in ``L4 (jk_sync_stage2_worker_lease)`` ->
    single verified commit.
  - Expired Inbox lease recovery (``L3`` only) bumps ``fence_version`` so crashed/zombie workers
    can never overwrite state after lease expiry.
  - Event-processing fencing helpers (``lock_and_verify_claimed_event_in_tx`` and
    ``fenced_update_claimed_event_in_tx``) guarantee a stale worker raises ``FencingLostError``
    and rolls back instead of committing stale transitions.
"""

from __future__ import annotations

import os
import socket
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import frappe

from jk_sync.db.queries import fetch_stage2_candidates_for_branch
from jk_sync.db.tx import (
	STAGE2_TIMEOUTS,
	FencingLostError,
	execute_fenced_update,
	strict_sync_transaction,
)

DEFAULT_STAGE2_CLAIM_BATCH_SIZE = 10
DEFAULT_STAGE2_MAX_RETRIES = 5
STAGE2_CLAIM_MAX_STATEMENT_TIME = 15
STAGE2_CLAIM_IDLE_TX_TIMEOUT = 30
STAGE2_CLAIM_CANDIDATE_PAGE_SIZE = 20
STAGE2_CLAIM_MAX_SCAN_PAGES = 32
STAGE2_RECOVERY_CANDIDATE_PAGE_SIZE = 100
STAGE2_RECOVERY_MAX_SCAN_PAGES = 32
MAX_WORKER_ID_LEN = 160

# Allowed columns for fenced Stage 2 Inbox state updates (prevents SQL injection via column names)
_ALLOWED_STAGE2_UPDATE_COLUMNS = frozenset(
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
		"remote_doctype",
		"remote_docname",
		"consolidated_sales_invoice",
		"authoritative_warehouse",
		"stage3_group_key",
		"warehouses_verified",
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
class Stage2ClaimedEvent:
	"""Immutable lease handle for one claimed Stage 2 Inbox event."""

	event_id: str
	branch_id: str
	branch_seq_id: int | None
	event_type: str | None
	source_doctype: str | None
	source_docname: str | None
	owner_user: str | None
	stage2_priority: int
	fence_version: int
	retry_count: int


@dataclass(frozen=True)
class Stage2ClaimedBatch:
	"""Immutable lease handle for an atomically claimed branch micro-batch."""

	worker_id: str
	branch_id: str
	claim_token: str
	claimed_at: datetime
	lease_expires_at: datetime
	events: tuple[Stage2ClaimedEvent, ...]


def make_stage2_worker_id(suffix: str | None = None) -> str:
	"""Construct a unique Stage 2 worker identifier (``hostname:pid:token``, <= 160 chars)."""
	host = socket.gethostname()
	pid = os.getpid()
	token = (suffix or uuid.uuid4().hex[:12]).strip()
	raw = f"{host}:{pid}:{token}"
	return raw[:MAX_WORKER_ID_LEN]


# ---------------------------------------------------------------------------
# Step 1: Fair Branch Scheduling & Candidate Selection
# ---------------------------------------------------------------------------


def list_eligible_branches_in_fairness_order(
	*,
	now: datetime | None = None,
	allow_overflow: bool = True,
	branch_ids: list[str] | tuple[str, ...] | None = None,
) -> list[dict[str, Any]]:
	"""Return eligible branches ordered by fairness without acquiring row locks.

	Ordering guarantees:
	1. Branches with zero active Stage 2 workers come ahead of branches with active workers
	   (Pass 1 fairness-first). When ``allow_overflow=False``, only branches with
	   ``active_workers == 0`` are returned.
	2. Among equal active-worker counts, least-recently-dispatched branches
	   (``last_dispatched_at ASC``) come first so one busy branch cannot starve quiet branches.
	3. ``branch_id ASC`` provides deterministic tie-breaking.
	4. Branches with zero eligible Inbox events are excluded without blocking other branches.
	"""
	ts = now or frappe.utils.now_datetime()

	branch_filter_sql = ""
	params: list[Any] = [ts, ts]
	if branch_ids is not None:
		clean_ids = tuple(b for b in branch_ids if b)
		if not clean_ids:
			return []
		branch_filter_sql = " AND f.`branch_id` IN %s"
		params.append(clean_ids)

	rows = frappe.db.sql(
		f"""
		SELECT
			f.`branch_id`,
			f.`last_dispatched_at`,
			(
				SELECT COUNT(*)
				FROM `jk_sync_stage2_worker_lease` l
				WHERE l.`branch_id` = f.`branch_id`
					AND l.`lease_expires_at` > %s
			) AS `active_workers`
		FROM `jk_sync_branch_fairness` f
		WHERE EXISTS (
			SELECT 1
			FROM `tabBranch Sync Inbox` i
			WHERE i.`branch_id` = f.`branch_id`
				AND i.`status` IN ('RECEIVED', 'STAGE2_RETRY_WAIT')
				AND i.`unmet_stage2_deps` = 0
				AND (i.`next_retry_at` IS NULL OR i.`next_retry_at` <= %s)
		)
		{branch_filter_sql}
		ORDER BY `active_workers` ASC, f.`last_dispatched_at` ASC, f.`branch_id` ASC
		""",
		tuple(params),
		as_dict=True,
	)

	if not allow_overflow:
		return [r for r in rows if int(r.get("active_workers") or 0) == 0]
	return list(rows)


def select_stage2_candidates_for_branch(
	branch_id: str,
	*,
	now: datetime | None = None,
	limit: int = DEFAULT_STAGE2_CLAIM_BATCH_SIZE,
) -> list[frappe._dict]:
	"""Select ready Stage 2 Inbox candidates for one branch using Phase 1B canonical ordering."""
	return fetch_stage2_candidates_for_branch(branch_id, now=now, limit=limit)


# ---------------------------------------------------------------------------
# Step 2: Atomic Claiming, Worker Leases, Recovery & Fencing
# ---------------------------------------------------------------------------


def purge_expired_stage2_worker_leases(*, now: datetime | None = None) -> int:
	"""Delete expired Stage 2 worker reservation rows (L4) in a standalone micro-transaction.

	Runs strictly outside ``L1 -> L3 -> L4`` claim transactions so ``L4`` is never locked
	before ``L1``.
	"""
	ts = now or frappe.utils.now_datetime()
	frappe.db.rollback()
	with strict_sync_transaction(
		max_statement_time=STAGE2_CLAIM_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE2_CLAIM_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		frappe.db.sql(
			"""
			DELETE FROM `jk_sync_stage2_worker_lease`
			WHERE `lease_expires_at` <= %s
			""",
			(ts,),
		)
		cursor = getattr(frappe.db, "_cursor", None)
		return int(cursor.rowcount) if cursor is not None and cursor.rowcount is not None else 0


def release_stage2_worker_lease(worker_id: str, claim_token: str) -> int:
	"""Release a worker's active Stage 2 branch reservation (L4) once its batch completes."""
	frappe.db.rollback()
	with strict_sync_transaction(
		max_statement_time=STAGE2_CLAIM_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE2_CLAIM_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		frappe.db.sql(
			"""
			DELETE FROM `jk_sync_stage2_worker_lease`
			WHERE `worker_id` = %s
				AND `claim_token` = %s
			""",
			(worker_id, claim_token),
		)
		cursor = getattr(frappe.db, "_cursor", None)
		return int(cursor.rowcount) if cursor is not None and cursor.rowcount is not None else 0


def _fetch_expired_stage2_lease_page_in_tx(
	*,
	ts: datetime,
	page_size: int,
	clean_branch_ids: tuple[str, ...] | None,
	last_name: str | None,
) -> list[str]:
	"""Non-locking covering-index discovery of one keyset-paginated expired Stage 2 lease page.

	Strictly ordered by ``name ASC`` using keyset cursor ``name > %s`` (no ``FOR UPDATE``,
	no ``OFFSET``), allowing MariaDB to use ``idx_inbox_lease_scan`` as a covering index.
	"""
	params: list[Any] = [ts]
	extra_where: list[str] = []
	if clean_branch_ids is not None:
		extra_where.append("AND `branch_id` IN %s")
		params.append(clean_branch_ids)
	if last_name is not None:
		extra_where.append("AND `name` > %s")
		params.append(last_name)
	params.append(int(page_size))
	extra_sql = "\n\t\t\t".join(extra_where)

	rows = frappe.db.sql(
		f"""
		SELECT `name`
		FROM `tabBranch Sync Inbox`
		WHERE `status` = 'STAGE2_PROCESSING'
			AND `lease_expires_at` IS NOT NULL
			AND `lease_expires_at` <= %s
			{extra_sql}
		ORDER BY `name` ASC
		LIMIT %s
		""",
		tuple(params),
	)
	return [str(r[0]) for r in rows]


def recover_expired_stage2_inbox_leases(
	*,
	now: datetime | None = None,
	limit: int = 100,
	max_retries: int = DEFAULT_STAGE2_MAX_RETRIES,
	branch_ids: list[str] | tuple[str, ...] | None = None,
) -> list[dict[str, Any]]:
	"""Recover expired ``STAGE2_PROCESSING`` Inbox leases cleanly in one strict transaction.

	Avoids MariaDB secondary-index next-key/gap-lock contention on ``idx_inbox_lease_scan`` /
	``idx_inbox_retain`` by:
	1. Discovering expired candidate PKs via non-locking, covering-index, keyset-paginated
	   ``SELECT`` (``name > last_name ORDER BY name ASC``; no ``FOR UPDATE``, no ``OFFSET``).
	2. Locking each candidate individually via point-PK ``WHERE name = %s FOR UPDATE SKIP LOCKED``
	   in strictly ascending ``name ASC`` order and revalidating live expiry/status/branch rules.
	3. Applying per-row fenced updates checking ``name``, ``status``, ``fence_version``, and
	   ``lease_expires_at <= now`` with ``expected_rows = 1``.

	Each recovered row:
	- Increments ``fence_version`` immediately so any surviving zombie worker holding the
	  expired ``claim_token`` / ``fence_version`` fails fencing and cannot commit.
	- Clears ``locked_by``, ``claim_token``, ``locked_at``, and ``lease_expires_at``.
	- Transitions to ``STAGE2_RETRY_WAIT`` (immediately eligible via ``next_retry_at = now``)
	  or ``DEAD_LETTER`` if ``retry_count + 1 >= max_retries``.
	- For any row reaching ``DEAD_LETTER``, atomically poisons its L7 anchor and enqueues
	  deduplicated L10 ``BLOCK`` propagation via ``mark_anchor_dead_letter_in_tx()`` in
	  canonical ``doc_key ASC`` order, strictly preserving global ``L3 -> L7 -> L10`` lock order.
	"""
	if limit < 1:
		raise ValueError(f"limit must be >= 1, got {limit}")
	if max_retries < 1:
		raise ValueError(f"max_retries must be >= 1, got {max_retries}")

	page_size = int(STAGE2_RECOVERY_CANDIDATE_PAGE_SIZE)
	max_scan_pages = int(STAGE2_RECOVERY_MAX_SCAN_PAGES)
	if page_size < 1:
		raise ValueError(f"STAGE2_RECOVERY_CANDIDATE_PAGE_SIZE must be >= 1, got {page_size}")
	if max_scan_pages < 1:
		raise ValueError(f"STAGE2_RECOVERY_MAX_SCAN_PAGES must be >= 1, got {max_scan_pages}")

	ts = now or frappe.utils.now_datetime()
	frappe.db.rollback()

	recovered: list[dict[str, Any]] = []
	clean_ids: tuple[str, ...] | None = None
	if branch_ids is not None:
		clean_ids = tuple(b for b in branch_ids if b)
		if not clean_ids:
			return []

	with strict_sync_transaction(
		max_statement_time=STAGE2_CLAIM_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE2_CLAIM_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		# Stage 1 (non-locking covering-index keyset discovery) ->
		# Stage 2 (point-PK FOR UPDATE SKIP LOCKED + live eligibility revalidation)
		expired_rows: list[dict[str, Any]] = []
		last_name: str | None = None
		pages_scanned = 0
		while len(expired_rows) < int(limit) and pages_scanned < max_scan_pages:
			page_names = _fetch_expired_stage2_lease_page_in_tx(
				ts=ts,
				page_size=page_size,
				clean_branch_ids=clean_ids,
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
					cand.get("status") != "STAGE2_PROCESSING"
					or cand_lease_exp is None
					or cand_lease_exp > ts
					or (clean_ids is not None and cand.get("branch_id") not in clean_ids)
				):
					# Stale candidate (e.g. renewed, completed, or recovered since snapshot) -> skip cleanly
					continue

				expired_rows.append(cand)
				if len(expired_rows) >= int(limit):
					break

			if len(expired_rows) >= int(limit) or len(page_names) < page_size:
				break
			last_name = page_names[-1]

		# Phase 1 (L3): complete all selected Inbox updates before acquiring any L7/L10 locks
		terminal_dead_letters: list[tuple[str, str, str, int]] = []
		for row in expired_rows:
			next_retry_count = int(row.get("retry_count") or 0) + 1
			old_fence = int(row.get("fence_version") or 0)
			if next_retry_count >= max_retries:
				new_status = "DEAD_LETTER"
				next_retry_at = None
				failed_stage = "STAGE2"
				note = (
					f"Stage 2 lease expired ({row.get('locked_by')}) and exceeded "
					f"max retries ({max_retries})."
				)
			else:
				new_status = "STAGE2_RETRY_WAIT"
				next_retry_at = ts
				failed_stage = "STAGE2"
				note = (
					f"Stage 2 lease expired ({row.get('locked_by')}); "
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
					`failed_stage` = %s,
					`error_log` = %s,
					`modified` = %s
				WHERE `name` = %s
					AND `status` = 'STAGE2_PROCESSING'
					AND `fence_version` = %s
					AND `lease_expires_at` IS NOT NULL
					AND `lease_expires_at` <= %s
				""",
				(
					new_status,
					next_retry_count,
					next_retry_at,
					failed_stage,
					note,
					ts,
					row["name"],
					old_fence,
					ts,
				),
				expected_rows=1,
				context=f"stage2_recover_expired_lease:{row['name']}",
			)

			rec_entry: dict[str, Any] = {
				"event_id": row["event_id"],
				"branch_id": row["branch_id"],
				"previous_locked_by": row.get("locked_by"),
				"new_status": new_status,
				"new_fence_version": old_fence + 1,
				"retry_count": next_retry_count,
				"dlq_propagation_enqueued": False,
			}
			rec_idx = len(recovered)
			recovered.append(rec_entry)

			if new_status == "DEAD_LETTER":
				src_dt = (row.get("source_doctype") or "").strip()
				src_dn = (row.get("source_docname") or "").strip()
				if src_dt and src_dn:
					terminal_dead_letters.append((src_dt, src_dn, str(row["event_id"]), rec_idx))

		# Phase 2 (L7 -> L10): for terminal DEAD_LETTER rows only, acquire all L7 anchor X-locks
		# in canonical doc_key ASC order (matching A1/Stage 1/Stage 3) before enqueueing any L10 task,
		# strictly preserving global L3 -> L7 -> L10 lock monotonicity within this transaction.
		if terminal_dead_letters:
			from jk_sync.sync.dependencies import make_anchor_doc_key, mark_anchor_dead_letter_in_tx

			ordered_terminals = sorted(
				terminal_dead_letters,
				key=lambda item: (make_anchor_doc_key(item[0], item[1]), item[2]),
			)

			# Pre-acquire all L7 anchor row locks in sorted doc_key ASC order before any L10 writes
			seen_keys: set[str] = set()
			for src_dt, src_dn, _eid, _rec_idx in ordered_terminals:
				dk = make_anchor_doc_key(src_dt, src_dn)
				if dk in seen_keys:
					continue
				seen_keys.add(dk)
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

			# Reuse Step 3's mark_anchor_dead_letter_in_tx() for L7 poisoning + deduplicated L10 enqueue
			for src_dt, src_dn, eid, rec_idx in ordered_terminals:
				enqueued = mark_anchor_dead_letter_in_tx(
					src_dt,
					src_dn,
					dead_letter_event_id=eid,
					now=ts,
				)
				recovered[rec_idx]["dlq_propagation_enqueued"] = bool(enqueued)

		if recovered:
			from jk_sync.sync.status_feed import append_status_changes_in_tx

			append_status_changes_in_tx(
				[
					{
						"branch_id": rec["branch_id"],
						"event_id": rec["event_id"],
						"prev_status": "STAGE2_PROCESSING",
						"status": rec["new_status"],
						"error_summary": "Stage 2 lease expired and recovered.",
						"changed_at": ts,
					}
					for rec in recovered
				],
				now=ts,
			)

	return recovered


def _fetch_stage2_candidate_page_in_tx(
	*,
	branch_id: str,
	now: datetime,
	page_size: int,
	cursor: tuple[int, int | None, str] | None,
) -> list[tuple[str, int, int | None]]:
	"""Non-locking covering-index discovery of one keyset-paginated Stage 2 candidate page.

	Strictly ordered by ``stage2_priority ASC, branch_seq_id ASC, name ASC`` with explicit
	NULL-safe cursor handling for legacy rows where ``branch_seq_id IS NULL`` (which sort
	ahead of non-NULL integers in MariaDB ``ASC`` order).
	"""
	params: list[Any] = [branch_id, now]
	cursor_sql = ""
	if cursor is not None:
		last_priority, last_seq, last_name = cursor
		if last_seq is None:
			cursor_sql = """
				AND (
					`stage2_priority` > %s
					OR (`stage2_priority` = %s AND `branch_seq_id` IS NOT NULL)
					OR (`stage2_priority` = %s AND `branch_seq_id` IS NULL AND `name` > %s)
				)
			"""
			params.extend([last_priority, last_priority, last_priority, last_name])
		else:
			cursor_sql = """
				AND (
					`stage2_priority` > %s
					OR (`stage2_priority` = %s AND `branch_seq_id` > %s)
					OR (`stage2_priority` = %s AND `branch_seq_id` = %s AND `name` > %s)
				)
			"""
			params.extend([last_priority, last_priority, last_seq, last_priority, last_seq, last_name])
	params.append(int(page_size))

	rows = frappe.db.sql(
		f"""
		SELECT `name`, `stage2_priority`, `branch_seq_id`
		FROM `tabBranch Sync Inbox`
		WHERE `branch_id` = %s
			AND `status` IN ('RECEIVED', 'STAGE2_RETRY_WAIT')
			AND `unmet_stage2_deps` = 0
			AND (`next_retry_at` IS NULL OR `next_retry_at` <= %s)
			{cursor_sql}
		ORDER BY `stage2_priority` ASC, `branch_seq_id` ASC, `name` ASC
		LIMIT %s
		""",
		tuple(params),
	)
	return [
		(str(r[0]), int(r[1]) if r[1] is not None else 20, int(r[2]) if r[2] is not None else None)
		for r in rows
	]


def _try_claim_branch_in_strict_tx(
	*,
	branch_id: str,
	expected_last_dispatched_at: datetime | None,
	require_unchanged_watermark: bool,
	worker_id: str,
	batch_size: int,
	lease_ttl_seconds: int,
	now: datetime,
	candidate_page_size: int | None = None,
	max_scan_pages: int = STAGE2_CLAIM_MAX_SCAN_PAGES,
) -> Stage2ClaimedBatch | None:
	"""Attempt atomic ``L1 -> L3 -> L4`` claim for one branch inside one ``strict_sync_transaction``.

	Avoids MariaDB secondary-index next-key/gap-lock collisions on ``idx_inbox_s2_claim`` by:
	1. Locking ``L1`` (``jk_sync_branch_fairness`` PK ``FOR UPDATE SKIP LOCKED``).
	2. Discovering candidate Inbox PKs via non-locking, NULL-safe keyset-paginated ``SELECT``
	   in Phase 1B canonical order (``stage2_priority ASC, branch_seq_id ASC, name ASC``).
	3. Locking each candidate individually via point-PK ``WHERE name = %s FOR UPDATE SKIP LOCKED``
	   and revalidating all Stage 2 eligibility predicates against the live locked row.
	4. Executing per-row fenced updates checking each candidate's original ``fence_version``.
	"""
	effective_page_size = (
		int(candidate_page_size)
		if candidate_page_size is not None
		else max(int(batch_size) * 2, STAGE2_CLAIM_CANDIDATE_PAGE_SIZE)
	)
	if effective_page_size < 1:
		raise ValueError(f"candidate_page_size must be >= 1, got {effective_page_size}")
	if int(max_scan_pages) < 1:
		raise ValueError(f"max_scan_pages must be >= 1, got {max_scan_pages}")

	claim_token = str(uuid.uuid4())
	lease_expires_at = now + timedelta(seconds=int(lease_ttl_seconds))

	frappe.db.rollback()
	with strict_sync_transaction(
		max_statement_time=STAGE2_CLAIM_MAX_STATEMENT_TIME,
		idle_tx_timeout=STAGE2_CLAIM_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	) as tx_ctx:
		# L1: point-PK lock on jk_sync_branch_fairness (zero subquery lock propagation)
		fairness_rows = frappe.db.sql(
			"""
			SELECT `branch_id`, `last_dispatched_at`
			FROM `jk_sync_branch_fairness`
			WHERE `branch_id` = %s
			FOR UPDATE SKIP LOCKED
			""",
			(branch_id,),
			as_dict=True,
		)
		if not fairness_rows:
			return None

		locked_last_dispatched = fairness_rows[0].get("last_dispatched_at")
		if (
			require_unchanged_watermark
			and expected_last_dispatched_at is not None
			and locked_last_dispatched != expected_last_dispatched_at
		):
			# Another concurrent worker just claimed and rotated this branch since discovery;
			# let caller prefer other untouched branches first.
			return None

		# L3: Stage 1 non-locking NULL-safe keyset candidate discovery ->
		#     Stage 2 point-PK FOR UPDATE SKIP LOCKED + live eligibility revalidation
		candidate_rows: list[dict[str, Any]] = []
		cursor: tuple[int, int | None, str] | None = None
		pages_scanned = 0
		while len(candidate_rows) < int(batch_size) and pages_scanned < int(max_scan_pages):
			page = _fetch_stage2_candidate_page_in_tx(
				branch_id=branch_id,
				now=now,
				page_size=effective_page_size,
				cursor=cursor,
			)
			pages_scanned += 1
			if not page:
				break

			for cand_name, _cand_prio, _cand_seq in page:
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
						`stage2_priority`,
						`status`,
						`unmet_stage2_deps`,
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
					cand.get("branch_id") != branch_id
					or cand.get("status") not in ("RECEIVED", "STAGE2_RETRY_WAIT")
					or int(cand.get("unmet_stage2_deps") or 0) != 0
					or (next_retry is not None and next_retry > now)
				):
					# Stale candidate modified since snapshot -> skip cleanly
					continue

				candidate_rows.append(cand)
				if len(candidate_rows) >= int(batch_size):
					break

			if len(candidate_rows) >= int(batch_size) or len(page) < effective_page_size:
				break
			last_name, last_prio, last_seq = page[-1]
			cursor = (last_prio, last_seq, last_name)

		if not candidate_rows:
			# Do NOT rotate fairness watermark or write worker lease when 0 events are claimed
			return None

		# Per-row fenced L3 claim updates verifying each candidate's original fence_version
		for row in candidate_rows:
			old_fence = int(row.get("fence_version") or 0)
			execute_fenced_update(
				"""
				UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)
				SET
					`status` = 'STAGE2_PROCESSING',
					`locked_by` = %s,
					`claim_token` = %s,
					`locked_at` = %s,
					`lease_expires_at` = %s,
					`fence_version` = `fence_version` + 1,
					`modified` = %s
				WHERE `name` = %s
					AND `branch_id` = %s
					AND `status` IN ('RECEIVED', 'STAGE2_RETRY_WAIT')
					AND `unmet_stage2_deps` = 0
					AND `fence_version` = %s
				""",
				(
					worker_id,
					claim_token,
					now,
					lease_expires_at,
					now,
					row["name"],
					branch_id,
					old_fence,
				),
				expected_rows=1,
				context=f"stage2_claim_inbox:{branch_id}:{row['name']}",
			)

		# Update already-locked L1 fairness watermark atomically with the claim.
		# GREATEST(..., +1 microsecond) guarantees strict forward progress even under rapid claims.
		execute_fenced_update(
			"""
			UPDATE `jk_sync_branch_fairness`
			SET
				`last_dispatched_at` = GREATEST(
					%s,
					DATE_ADD(`last_dispatched_at`, INTERVAL 1 MICROSECOND)
				),
				`updated_at` = %s
			WHERE `branch_id` = %s
			""",
			(now, now, branch_id),
			expected_rows=1,
			context=f"stage2_rotate_fairness:{branch_id}",
		)

		# L4: record active worker reservation for fairness-first scheduling across concurrent workers
		frappe.db.sql(
			"""
			REPLACE INTO `jk_sync_stage2_worker_lease` (
				`worker_id`,
				`branch_id`,
				`claim_token`,
				`lease_expires_at`,
				`created_at`
			)
			VALUES (%s, %s, %s, %s, %s)
			""",
			(worker_id, branch_id, claim_token, lease_expires_at, now),
		)

		from jk_sync.sync.status_feed import append_status_changes_in_tx

		append_status_changes_in_tx(
			[
				{
					"branch_id": row["branch_id"],
					"event_id": row["event_id"],
					"prev_status": row.get("status"),
					"status": "STAGE2_PROCESSING",
					"changed_at": now,
				}
				for row in candidate_rows
			],
			now=now,
		)

	if not tx_ctx.committed:
		return None

	claimed_events = tuple(
		Stage2ClaimedEvent(
			event_id=row["event_id"],
			branch_id=row["branch_id"],
			branch_seq_id=int(row["branch_seq_id"]) if row.get("branch_seq_id") is not None else None,
			event_type=row.get("event_type"),
			source_doctype=row.get("source_doctype"),
			source_docname=row.get("source_docname"),
			owner_user=row.get("owner_user"),
			stage2_priority=int(row.get("stage2_priority") or 20),
			fence_version=int(row.get("fence_version") or 0) + 1,
			retry_count=int(row.get("retry_count") or 0),
		)
		for row in candidate_rows
	)

	return Stage2ClaimedBatch(
		worker_id=worker_id,
		branch_id=branch_id,
		claim_token=claim_token,
		claimed_at=now,
		lease_expires_at=lease_expires_at,
		events=claimed_events,
	)


def claim_next_stage2_batch(
	*,
	worker_id: str | None = None,
	batch_size: int = DEFAULT_STAGE2_CLAIM_BATCH_SIZE,
	lease_ttl_seconds: int = STAGE2_TIMEOUTS.lease_ttl,
	now: datetime | None = None,
	allow_overflow: bool = True,
	purge_expired_leases: bool = True,
	branch_ids: list[str] | tuple[str, ...] | None = None,
) -> Stage2ClaimedBatch | None:
	"""Fairly select one branch and atomically claim up to ``batch_size`` Stage 2 Inbox events.

	Two-pass fairness strategy:
	1. Optional standalone pre-tx cleanup deletes expired ``jk_sync_stage2_worker_lease`` rows
	   (keeping ``L4`` outside ``L1 -> L3 -> L4``).
	2. Non-locking discovery fetches eligible branches ordered by
	   ``(active_workers ASC, last_dispatched_at ASC, branch_id ASC)``.
	3. Pass 1 tries branches with ``active_workers == 0`` first, preferring untouched watermarks
	   so concurrent workers spread across distinct branches without starvation.
	4. Pass 2 (only if Pass 1 claimed nothing and ``allow_overflow=True``) tries least-loaded
	   busy branches so idle workers can help drain single-branch backlog surges.
	"""
	if batch_size < 1:
		raise ValueError(f"batch_size must be >= 1, got {batch_size}")
	if lease_ttl_seconds < 1:
		raise ValueError(f"lease_ttl_seconds must be >= 1, got {lease_ttl_seconds}")

	effective_worker_id = (worker_id or make_stage2_worker_id()).strip()[:MAX_WORKER_ID_LEN]
	if not effective_worker_id:
		raise ValueError("worker_id must be a non-empty string")

	ts = now or frappe.utils.now_datetime()

	if purge_expired_leases:
		purge_expired_stage2_worker_leases(now=ts)

	# Ensure discovery read uses a fresh snapshot
	frappe.db.rollback()
	eligible = list_eligible_branches_in_fairness_order(
		now=ts,
		allow_overflow=allow_overflow,
		branch_ids=branch_ids,
	)
	if not eligible:
		return None

	idle_branches = [b for b in eligible if int(b.get("active_workers") or 0) == 0]
	busy_branches = [b for b in eligible if int(b.get("active_workers") or 0) > 0]

	# Pass 1: Fairness-first across idle branches (preferring branches not just rotated by a racer)
	skipped_rotated: list[dict[str, Any]] = []
	for cand in idle_branches:
		claimed = _try_claim_branch_in_strict_tx(
			branch_id=cand["branch_id"],
			expected_last_dispatched_at=cand.get("last_dispatched_at"),
			require_unchanged_watermark=True,
			worker_id=effective_worker_id,
			batch_size=batch_size,
			lease_ttl_seconds=lease_ttl_seconds,
			now=ts,
		)
		if claimed is not None:
			return claimed
		skipped_rotated.append(cand)

	if not allow_overflow:
		return None

	# Pass 2: Overflow / backlog surge across busy branches and any rotated branches that still have ready events
	overflow_candidates = busy_branches + skipped_rotated
	for cand in overflow_candidates:
		claimed = _try_claim_branch_in_strict_tx(
			branch_id=cand["branch_id"],
			expected_last_dispatched_at=None,
			require_unchanged_watermark=False,
			worker_id=effective_worker_id,
			batch_size=batch_size,
			lease_ttl_seconds=lease_ttl_seconds,
			now=ts,
		)
		if claimed is not None:
			return claimed

	return None


def lock_and_verify_claimed_event_in_tx(
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_fence_version: int,
	now: datetime | None = None,
) -> frappe._dict:
	"""Lock one claimed Inbox row ``FOR UPDATE`` (L3) and verify ownership, fence, and lease TTL.

	Must be called inside an active ``strict_sync_transaction()`` before executing ERPNext work.
	Raises ``FencingLostError`` if the row is missing, no longer ``STAGE2_PROCESSING``, owned by
	another worker/token, has a mismatched ``fence_version``, or has an expired lease.
	"""
	check_now = now or frappe.utils.now_datetime()
	rows = frappe.db.sql(
		"""
		SELECT
			`name`,
			`event_id`,
			`branch_id`,
			`branch_seq_id`,
			`event_type`,
			`status`,
			`payload_hash`,
			`source_doctype`,
			`source_docname`,
			`owner_user`,
			`stage2_priority`,
			`unmet_stage2_deps`,
			`unmet_stage3_deps`,
			`posting_datetime`,
			`merge_log_posting_date`,
			`merge_log_posting_time`,
			`locked_by`,
			`claim_token`,
			`locked_at`,
			`lease_expires_at`,
			`fence_version`,
			`retry_count`,
			`error_history`,
			`payload`
		FROM `tabBranch Sync Inbox`
		WHERE `name` = %s
		FOR UPDATE
		""",
		(event_id,),
		as_dict=True,
	)
	if not rows:
		raise FencingLostError(1, 0, context=f"stage2_event_missing:{event_id}")

	row = rows[0]
	if row.get("status") != "STAGE2_PROCESSING":
		raise FencingLostError(
			1,
			0,
			context=f"stage2_wrong_status:{event_id}:{row.get('status')}",
		)
	if row.get("locked_by") != worker_id or row.get("claim_token") != claim_token:
		raise FencingLostError(
			1,
			0,
			context=f"stage2_claim_stolen:{event_id}:owner={row.get('locked_by')}",
		)
	if int(row.get("fence_version") or 0) != int(expected_fence_version):
		raise FencingLostError(
			1,
			0,
			context=(
				f"stage2_fence_mismatch:{event_id}:"
				f"expected={expected_fence_version},actual={row.get('fence_version')}"
			),
		)

	lease_exp = row.get("lease_expires_at")
	if lease_exp is None or lease_exp <= check_now:
		raise FencingLostError(
			1,
			0,
			context=f"stage2_lease_expired:{event_id}:expires_at={lease_exp}",
		)

	return row


def fenced_update_claimed_event_in_tx(
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_fence_version: int,
	updates: dict[str, Any],
	now: datetime | None = None,
	clear_lease_fields: bool = True,
) -> int:
	"""Apply a pre-commit fenced UPDATE on a claimed ``STAGE2_PROCESSING`` Inbox row (L3).

	Re-checks ``status = 'STAGE2_PROCESSING'``, ``locked_by``, ``claim_token``,
	``fence_version``, and ``lease_expires_at > now`` and atomically increments
	``fence_version = fence_version + 1``. Raises ``FencingLostError`` if ``rowcount != 1``,
	guaranteeing a stale worker cannot commit state transitions after lease loss.
	"""
	if not updates:
		raise ValueError("updates must be non-empty")

	invalid_cols = set(updates.keys()) - _ALLOWED_STAGE2_UPDATE_COLUMNS
	if invalid_cols:
		raise ValueError(f"Disallowed Inbox update columns: {sorted(invalid_cols)}")

	check_now = now or frappe.utils.now_datetime()
	payload_updates = dict(updates)
	payload_updates.setdefault("modified", check_now)
	if clear_lease_fields:
		payload_updates["locked_by"] = None
		payload_updates["claim_token"] = None
		payload_updates["locked_at"] = None
		payload_updates["lease_expires_at"] = None

	set_clauses = [f"`{col}` = %s" for col in sorted(payload_updates.keys())]
	set_clauses.append("`fence_version` = `fence_version` + 1")
	params: list[Any] = [payload_updates[col] for col in sorted(payload_updates.keys())]
	params.extend(
		[
			event_id,
			worker_id,
			claim_token,
			int(expected_fence_version),
			check_now,
		]
	)

	execute_fenced_update(
		f"""
		UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)
		SET {", ".join(set_clauses)}
		WHERE `name` = %s
			AND `status` = 'STAGE2_PROCESSING'
			AND `locked_by` = %s
			AND `claim_token` = %s
			AND `fence_version` = %s
			AND `lease_expires_at` > %s
		""",
		tuple(params),
		expected_rows=1,
		context=f"stage2_fenced_update:{event_id}",
	)
	return int(expected_fence_version) + 1
