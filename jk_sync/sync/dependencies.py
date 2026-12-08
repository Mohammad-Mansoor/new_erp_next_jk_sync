"""Phase 2.2 (Step 3) — Stage 2 Dependency Evaluation, Deferral, Anchor Satisfaction,
Bounded Recomputation (L9), and Dead-Letter Propagation (L10).

Implements the dependency lifecycle strictly on top of the Phase 1A/1B/2.1/2.2(1-2) tables and
fencing primitives (zero schema changes):

Tables & Global Lock Hierarchy:
- ``L3``: ``tabBranch Sync Inbox`` (PK: ``name ASC``)
- ``L7``: ``jk_sync_dep_anchor`` (PK: ``doc_key ASC``, ``f"{doctype}::{docname}"``)
- ``L8``: ``jk_sync_dependency`` (edges ``(event_id, depends_on_doctype, depends_on_name, required_stage, applies_to_stage)``)
- ``L9``: ``jk_sync_dep_recompute`` (PK: ``event_id ASC`` — dirty downstream recompute queue)
- ``L10``: ``jk_sync_dlq_propagation`` (PK: ``id ASC`` — bounded ``BLOCK`` / ``UNBLOCK`` propagation queue)
- Standalone runner lease: ``jk_sync_dlq_runner_lock`` (singleton ``id = 1``, acquired/released in
  standalone micro-transactions outside ``L3 -> L7 -> L8 -> L10``).

Monotonic lock sequences enforced across all transactions:
- Claimed-event dependency evaluation / deferral: ``L3 -> L7 (sorted doc_key ASC) -> L8 [-> L10]``
- Fenced completion + anchor satisfaction: ``L3 -> L7 (own anchor) -> L8 -> L9``
- Bounded recompute drain: ``L3 (SKIP LOCKED, sorted event_id ASC) -> L8 (LOCK IN SHARE MODE) -> L9``
- Fenced permanent dead-letter + propagation enqueue: ``L3 -> L7 (own anchor) -> L10``
- Bounded DLQ propagation batch: ``L3 (sorted event_id ASC) -> L7 (sorted doc_key ASC) -> L8 -> L10``
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import frappe
from frappe.utils import cint

from jk_sync.db.tx import (
	STAGE2_TIMEOUTS,
	FencingLostError,
	SyncTransactionBrokenError,
	execute_fenced_update,
	strict_sync_transaction,
)
from jk_sync.sync.stage2 import (
	fenced_update_claimed_event_in_tx,
	lock_and_verify_claimed_event_in_tx,
	make_stage2_worker_id,
)

BRANCH_SCOPED_DOCTYPES = frozenset(
	{
		"POS Opening Entry",
		"POS Invoice",
		"POS Exchange",
		"POS Closing Entry",
	}
)

VALID_ANCHOR_STAGES = frozenset({"STAGE2", "PROCESSED"})
VALID_APPLIES_TO_STAGES = frozenset({"STAGE2", "STAGE3"})
VALID_DLQ_ACTIONS = frozenset({"BLOCK", "UNBLOCK"})

DEFAULT_RECOMPUTE_BATCH_LIMIT = 100
DEFAULT_DLQ_PROP_BATCH_LIMIT = 100
DEFAULT_DLQ_RUNNER_LEASE_TTL = 60

DEP_TX_MAX_STATEMENT_TIME = 20
DEP_TX_IDLE_TX_TIMEOUT = 40


@dataclass(frozen=True)
class DependencyEvaluationResult:
	"""Result of evaluating all dependencies for a claimed Stage 2 event."""

	event_id: str
	outcome: str  # "READY" | "DEFERRED_UNMET" | "BLOCKED_PERMANENT"
	unmet_stage2_deps: int
	unmet_stage3_deps: int
	missing_or_unmet: tuple[str, ...]
	blocked_anchors: tuple[str, ...]
	new_inbox_status: str
	new_fence_version: int


@dataclass(frozen=True)
class AnchorSatisfactionResult:
	"""Result of updating an L7 anchor and flagging L8/L9 downstream dependents."""

	doc_key: str
	stage: str
	flipped_dependency_rows: int
	enqueued_recompute_events: tuple[str, ...]


@dataclass(frozen=True)
class RecomputeDrainResult:
	"""Result of one bounded L9 dependency recomputation drain."""

	processed_events: tuple[str, ...]
	skipped_locked_events: tuple[str, ...]
	removed_orphan_events: tuple[str, ...]
	remaining_in_queue: int


@dataclass(frozen=True)
class DlqPropagationBatchResult:
	"""Result of one bounded L10 dead-letter propagation invocation."""

	acquired_runner_lock: bool
	task_id: int | None
	action: str | None
	root_doc_key: str | None
	task_completed: bool
	inspected_events: int
	transitioned_events: tuple[str, ...]
	enqueued_child_roots: tuple[str, ...]


def make_anchor_doc_key(doctype: str, docname: str) -> str:
	"""Build canonical L7 ``jk_sync_dep_anchor.doc_key`` matching Stage 1."""
	dt = (doctype or "").strip()
	dn = (docname or "").strip()
	if not dt or not dn:
		raise ValueError(f"Both doctype and docname must be non-empty (got {doctype!r}, {docname!r})")
	return f"{dt}::{dn}"


def _is_branch_scoped_doctype(doctype: str) -> bool:
	return (doctype or "").strip() in BRANCH_SCOPED_DOCTYPES


def _anchor_belongs_to_other_branch_only(doctype: str, docname: str, expected_branch_id: str) -> bool:
	"""Guard against cross-branch satisfaction of branch-scoped transactional anchors.

	``jk_sync_dep_anchor`` is keyed by ``doc_key`` without a ``branch_id`` column. For
	branch-scoped transactional doctypes, verify via ``tabBranch Sync Inbox`` (indexed by
	``idx_inbox_source``) whether existing Inbox rows for ``(doctype, docname)`` belong
	exclusively to a different branch.
	"""
	if not _is_branch_scoped_doctype(doctype) or not expected_branch_id:
		return False

	rows = frappe.db.sql(
		"""
		SELECT DISTINCT `branch_id`
		FROM `tabBranch Sync Inbox`
		WHERE `source_doctype` = %s
			AND `source_docname` = %s
			AND `status` IN ('STAGE2_DONE', 'PROCESSED', 'DEAD_LETTER', 'BLOCKED_BY_DEPENDENCY')
		""",
		(doctype, docname),
	)
	if not rows:
		return False
	branches = {r[0] for r in rows if r and r[0]}
	return bool(branches) and expected_branch_id not in branches


def _enqueue_dlq_propagation_in_tx(
	*,
	action: str,
	root_doctype: str,
	root_docname: str,
	now: datetime,
) -> bool:
	"""Idempotently enqueue a ``PENDING`` L10 task if one does not already exist for the root."""
	if action not in VALID_DLQ_ACTIONS:
		raise ValueError(f"Invalid DLQ propagation action: {action!r}")

	dt = root_doctype.strip()
	dn = root_docname.strip()
	if not dt or not dn:
		return False

	# L10 enqueue mutex: acquire point-PK lock on singleton jk_sync_dlq_runner_lock (id = 1)
	# strictly AFTER L5 -> L3 -> L7 -> L8 in the global lock hierarchy. Serializes concurrent
	# L10 enqueuers at a single non-gap PK row, eliminating InnoDB empty/adjacent-gap 1213
	# deadlocks on jk_sync_dlq_propagation while preserving current-read PENDING deduplication
	# under REPEATABLE READ and full transactional rollback atomicity.
	lock_rows = frappe.db.sql(
		"SELECT `id` FROM `jk_sync_dlq_runner_lock` WHERE `id` = 1 FOR UPDATE"
	)
	if not lock_rows:
		frappe.db.sql(
			"INSERT IGNORE INTO `jk_sync_dlq_runner_lock` (`id`, `fence_version`) VALUES (1, 0)"
		)
		frappe.db.sql(
			"SELECT `id` FROM `jk_sync_dlq_runner_lock` WHERE `id` = 1 FOR UPDATE"
		)

	existing = frappe.db.sql(
		"""
		SELECT `id`
		FROM `jk_sync_dlq_propagation`
		WHERE `root_doctype` = %s
			AND `root_docname` = %s
			AND `action` = %s
			AND `status` = 'PENDING'
		LIMIT 1
		FOR UPDATE
		""",
		(dt, dn, action),
	)
	if existing:
		return False

	frappe.db.sql(
		"""
		INSERT INTO `jk_sync_dlq_propagation` (
			`action`,
			`root_doctype`,
			`root_docname`,
			`last_event_id`,
			`status`,
			`created_at`,
			`updated_at`
		)
		VALUES (%s, %s, %s, '', 'PENDING', %s, %s)
		""",
		(action, dt, dn, now, now),
	)
	return True


# ---------------------------------------------------------------------------
# 1. Dependency Evaluation & Deferral (for a Claimed Stage 2 Event)
# ---------------------------------------------------------------------------


def _lock_stage2_l7_anchors_in_tx(
	doc_keys: list[str] | set[str] | tuple[str, ...],
	own_key: str | None,
	check_now: datetime,
) -> tuple[dict[str, dict[str, Any]], set[str]]:
	"""Acquire all required Stage 2 L7 anchor locks in strictly ascending ``doc_key`` order.

	- Builds the deduplicated, deterministically sorted set of upstream keys plus ``own_key``
	  (whenever present).
	- ``own_key`` (when present): exclusive lock (``FOR UPDATE``) at its sorted position.
	- Upstream dependency keys: shared lock (``LOCK IN SHARE MODE``).
	- Stage 2 anchor existence semantics: unlike Stage 3 (where ``own_key`` already exists
	  from Stage 2 completion), Stage 2 events being evaluated or deferred normally do not
	  yet have an anchor row, and ``stage2_processor._classify_existing_submitted_mode()``
	  relies on anchor absence for legacy reconciliation. Therefore, a missing ``own_key``
	  row is only materialized via ``INSERT IGNORE`` + ``SELECT ... FOR UPDATE`` (still
	  strictly BEFORE any L8 write) when at least one locked upstream anchor is dead-lettered
	  or upstream-blocked.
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

	# If own_key was absent AND any locked upstream anchor is permanently failed/blocked,
	# materialize own_key now (strictly BEFORE any L8 write) so downstream blocking can
	# UPDATE own_key without acquiring any post-L8 L7 locks.
	if own_key and own_key not in anchors:
		any_upstream_blocked = any(
			bool(a.get("own_dead_letter_event_id") or cint(a.get("blocked_by_upstream")) == 1)
			for dk, a in anchors.items()
			if dk != own_key
		)
		if any_upstream_blocked:
			frappe.db.sql(
				"""
				INSERT IGNORE INTO `jk_sync_dep_anchor` (
					`doc_key`, `stage2_done`, `processed`,
					`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
				)
				VALUES (%s, 0, 0, NULL, 0, %s)
				""",
				(own_key, check_now),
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
				(own_key,),
				as_dict=True,
			)
			if a_rows:
				anchors[own_key] = a_rows[0]

	return anchors, set(all_l7_keys)


def evaluate_claimed_event_dependencies_in_tx(
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_fence_version: int,
	now: datetime | None = None,
	_prelocked_anchors: dict[str, dict[str, Any]] | None = None,
	_prelocked_l7_keys: set[str] | None = None,
) -> DependencyEvaluationResult:
	"""Evaluate all recorded dependencies for a claimed Stage 2 event inside an active strict tx.

	Strict lock order: ``L3 (own Inbox FOR UPDATE) -> L7 (sorted doc_key ASC: own_key FOR UPDATE,
	upstream LOCK IN SHARE MODE) -> L8 (sync newly-satisfied edges) [-> L10]``.

	Outcomes:
	- ``READY``: all ``STAGE2`` dependencies are satisfied and none are permanently failed.
	  Event remains ``STAGE2_PROCESSING`` under the caller's active lease.
	- ``DEFERRED_UNMET``: at least one ``STAGE2`` dependency is missing or unresolved (and none
	  are dead-lettered). Event is transitioned back to ``RECEIVED`` with ``unmet_stage2_deps > 0``
	  and lease cleared, so Stage 2 will NOT repeatedly claim it until L7->L8->L9 unblocks it.
	- ``BLOCKED_PERMANENT``: at least one required dependency's anchor has
	  ``own_dead_letter_event_id`` or ``blocked_by_upstream = 1``. Event transitions to
	  ``BLOCKED_BY_DEPENDENCY`` (saving ``resume_status = 'RECEIVED'``), marks its own anchor
	  ``blocked_by_upstream = 1``, and enqueues a deduplicated L10 ``BLOCK`` task.
	"""
	check_now = now or frappe.utils.now_datetime()

	# L3: verify worker ownership, claim_token, fence_version, and lease TTL
	inbox_row = lock_and_verify_claimed_event_in_tx(
		event_id,
		worker_id=worker_id,
		claim_token=claim_token,
		expected_fence_version=expected_fence_version,
		now=check_now,
	)
	branch_id = inbox_row["branch_id"]

	# Non-locking discovery of this event's declared dependency edges before locking L7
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
		if int(inbox_row.get("unmet_stage2_deps") or 0) != 0 or int(inbox_row.get("unmet_stage3_deps") or 0) != 0:
			frappe.db.sql(
				"""
				UPDATE `tabBranch Sync Inbox`
				SET `unmet_stage2_deps` = 0, `unmet_stage3_deps` = 0, `modified` = %s
				WHERE `name` = %s
				""",
				(check_now, event_id),
			)
		return DependencyEvaluationResult(
			event_id=event_id,
			outcome="READY",
			unmet_stage2_deps=0,
			unmet_stage3_deps=0,
			missing_or_unmet=(),
			blocked_anchors=(),
			new_inbox_status="STAGE2_PROCESSING",
			new_fence_version=int(expected_fence_version),
		)

	doc_keys = sorted(
		{make_anchor_doc_key(r["depends_on_doctype"], r["depends_on_name"]) for r in dep_rows}
	)
	src_dt = (inbox_row.get("source_doctype") or "").strip()
	src_dn = (inbox_row.get("source_docname") or "").strip()
	own_key = make_anchor_doc_key(src_dt, src_dn) if (src_dt and src_dn) else None
	required_l7_keys = set(doc_keys) | ({own_key} if own_key else set())

	# L7: either reuse complete pre-locked set (from register_missing_dependency_and_defer,
	# strictly preventing any post-L8 L7 lock acquisition) or acquire all L7 locks in sorted order.
	if _prelocked_anchors is not None:
		if _prelocked_l7_keys is None or not required_l7_keys.issubset(_prelocked_l7_keys):
			raise SyncTransactionBrokenError(
				"Nested Stage 2 dependency evaluation discovered an L7 key not locked before L8"
			)
		anchors = _prelocked_anchors
	else:
		anchors, _locked_keys = _lock_stage2_l7_anchors_in_tx(doc_keys, own_key, check_now)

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

		# Check branch isolation before trusting an anchor for branch-scoped doctypes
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

		if is_perm_blocked:
			reason_ref = anchor.get("own_dead_letter_event_id") or dk  # type: ignore[union-attr]
			blocked_anchors.append(f"{dk} ({reason_ref})")

		if already_satisfied:
			is_sat = True
		elif anchor is None or cross_branch_mismatch:
			# Missing anchor (or another branch's anchor) is NEVER treated as satisfied
			is_sat = False
		elif dep["required_stage"] == "STAGE2":
			is_sat = cint(anchor.get("stage2_done")) == 1
		else:
			is_sat = cint(anchor.get("processed")) == 1

		if is_sat and not already_satisfied:
			dep_ids_to_mark_satisfied.append(int(dep["id"]))

		if not is_sat:
			if dep["applies_to_stage"] == "STAGE2":
				unmet_s2 += 1
				missing_or_unmet.append(f"{dk}@{dep['required_stage']}")
			else:
				unmet_s3 += 1

	if blocked_anchors:
		# own_key is already materialized & X-locked in sorted L7 order before any L8 write
		if own_key:
			if own_key not in anchors:
				raise SyncTransactionBrokenError(
					f"Stage 2 dependency evaluation attempted to block unmaterialized own anchor {own_key!r}"
				)
			frappe.db.sql(
				"""
				UPDATE `jk_sync_dep_anchor`
				SET `blocked_by_upstream` = 1, `updated_at` = %s
				WHERE `doc_key` = %s
				""",
				(check_now, own_key),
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

		summary = (
			f"Blocked by upstream failed dependency: {', '.join(sorted(set(blocked_anchors)))}"
		)[:500]
		new_fence = fenced_update_claimed_event_in_tx(
			event_id,
			worker_id=worker_id,
			claim_token=claim_token,
			expected_fence_version=expected_fence_version,
			updates={
				"status": "BLOCKED_BY_DEPENDENCY",
				"resume_status": "RECEIVED",
				"blocked_reason_summary": summary,
			},
			now=check_now,
			clear_lease_fields=True,
		)
		frappe.db.sql(
			"""
			UPDATE `tabBranch Sync Inbox`
			SET `unmet_stage2_deps` = %s, `unmet_stage3_deps` = %s
			WHERE `name` = %s
			""",
			(unmet_s2, unmet_s3, event_id),
		)

		if src_dt and src_dn:
			_enqueue_dlq_propagation_in_tx(
				action="BLOCK",
				root_doctype=src_dt,
				root_docname=src_dn,
				now=check_now,
			)

		return DependencyEvaluationResult(
			event_id=event_id,
			outcome="BLOCKED_PERMANENT",
			unmet_stage2_deps=unmet_s2,
			unmet_stage3_deps=unmet_s3,
			missing_or_unmet=tuple(missing_or_unmet),
			blocked_anchors=tuple(sorted(set(blocked_anchors))),
			new_inbox_status="BLOCKED_BY_DEPENDENCY",
			new_fence_version=new_fence,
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

	if unmet_s2 > 0:
		# Defer back to RECEIVED with unmet_stage2_deps > 0 so Stage 2 will NOT spin/re-claim it
		new_fence = fenced_update_claimed_event_in_tx(
			event_id,
			worker_id=worker_id,
			claim_token=claim_token,
			expected_fence_version=expected_fence_version,
			updates={"status": "RECEIVED"},
			now=check_now,
			clear_lease_fields=True,
		)
		frappe.db.sql(
			"""
			UPDATE `tabBranch Sync Inbox`
			SET `unmet_stage2_deps` = %s, `unmet_stage3_deps` = %s
			WHERE `name` = %s
			""",
			(unmet_s2, unmet_s3, event_id),
		)
		return DependencyEvaluationResult(
			event_id=event_id,
			outcome="DEFERRED_UNMET",
			unmet_stage2_deps=unmet_s2,
			unmet_stage3_deps=unmet_s3,
			missing_or_unmet=tuple(missing_or_unmet),
			blocked_anchors=(),
			new_inbox_status="RECEIVED",
			new_fence_version=new_fence,
		)

	# All STAGE2 dependencies are satisfied; keep counts accurate and remain STAGE2_PROCESSING
	if int(inbox_row.get("unmet_stage2_deps") or 0) != 0 or int(inbox_row.get("unmet_stage3_deps") or 0) != unmet_s3:
		frappe.db.sql(
			"""
			UPDATE `tabBranch Sync Inbox`
			SET `unmet_stage2_deps` = 0, `unmet_stage3_deps` = %s, `modified` = %s
			WHERE `name` = %s
			""",
			(unmet_s3, check_now, event_id),
		)

	return DependencyEvaluationResult(
		event_id=event_id,
		outcome="READY",
		unmet_stage2_deps=0,
		unmet_stage3_deps=unmet_s3,
		missing_or_unmet=(),
		blocked_anchors=(),
		new_inbox_status="STAGE2_PROCESSING",
		new_fence_version=int(expected_fence_version),
	)


def register_missing_dependency_and_defer(
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_fence_version: int,
	depends_on_doctype: str,
	depends_on_name: str,
	required_stage: str = "STAGE2",
	applies_to_stage: str = "STAGE2",
	now: datetime | None = None,
) -> DependencyEvaluationResult:
	"""Record a runtime-discovered missing dependency in L8 and re-evaluate/defer atomically.

	Strict lock order: ``L3 (own Inbox FOR UPDATE) -> L7 (sorted doc_keys including new dep +
	own_key) -> L8 (INSERT IGNORE missing edge + sync) [-> L10]``.
	"""
	if required_stage not in VALID_ANCHOR_STAGES:
		raise ValueError(f"Invalid required_stage: {required_stage!r}")
	if applies_to_stage not in VALID_APPLIES_TO_STAGES:
		raise ValueError(f"Invalid applies_to_stage: {applies_to_stage!r}")

	check_now = now or frappe.utils.now_datetime()
	dt = depends_on_doctype.strip()
	dn = depends_on_name.strip()
	if not dt or not dn:
		raise ValueError("depends_on_doctype and depends_on_name must be non-empty")
	new_doc_key = make_anchor_doc_key(dt, dn)

	frappe.db.rollback()
	with strict_sync_transaction(
		timeout_profile=STAGE2_TIMEOUTS,
		forbid_inner_commit=True,
	):
		inbox_row = lock_and_verify_claimed_event_in_tx(
			event_id,
			worker_id=worker_id,
			claim_token=claim_token,
			expected_fence_version=expected_fence_version,
			now=check_now,
		)
		# Self-dependency cycle protection
		src_dt = (inbox_row.get("source_doctype") or "").strip()
		src_dn = (inbox_row.get("source_docname") or "").strip()
		if src_dt == dt and src_dn == dn:
			raise ValueError(f"Self-dependency cycle rejected for {dt}::{dn}")
		own_key = make_anchor_doc_key(src_dt, src_dn) if (src_dt and src_dn) else None

		# Non-locking discovery of existing dep keys so ALL L7 locks (including own_key)
		# are acquired in strictly ascending doc_key order BEFORE any L8 write.
		existing_dep_rows = frappe.db.sql(
			"""
			SELECT `depends_on_doctype`, `depends_on_name`
			FROM `jk_sync_dependency`
			WHERE `event_id` = %s
			""",
			(event_id,),
			as_dict=True,
		)
		upstream_keys = {
			make_anchor_doc_key(r["depends_on_doctype"], r["depends_on_name"]) for r in existing_dep_rows
		} | {new_doc_key}
		prelocked_anchors, prelocked_keys = _lock_stage2_l7_anchors_in_tx(
			upstream_keys,
			own_key,
			check_now,
		)

		# L8: insert the newly discovered edge (strictly after all L7 locks)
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
			VALUES (%s, %s, %s, %s, %s, %s, 0, NULL, %s)
			""",
			(event_id, inbox_row["branch_id"], dt, dn, required_stage, applies_to_stage, check_now),
		)

		return evaluate_claimed_event_dependencies_in_tx(
			event_id,
			worker_id=worker_id,
			claim_token=claim_token,
			expected_fence_version=expected_fence_version,
			now=check_now,
			_prelocked_anchors=prelocked_anchors,
			_prelocked_l7_keys=prelocked_keys,
		)


# ---------------------------------------------------------------------------
# 2. Anchor Satisfaction & Dependency Updates (L7 -> L8 -> L9)
# ---------------------------------------------------------------------------


def satisfy_anchor_in_tx(
	doctype: str,
	docname: str,
	*,
	branch_id: str,
	stage: str = "STAGE2",
	now: datetime | None = None,
) -> AnchorSatisfactionResult:
	"""Upsert/advance an L7 anchor, satisfy matching L8 edges, and enqueue dirty L9 recomputes.

	Must be invoked inside an active ``strict_sync_transaction()`` **after** the caller has
	verified its own L3 lease/fencing and persisted the corresponding business state.

	Guarantees:
	- Monotonic & idempotent: repeated calls never downgrade ``processed=1`` to ``0`` and
	  only enqueue L9 rows for L8 edges actually flipped from ``0 -> 1``.
	- Branch isolation: for branch-scoped transactional doctypes, only L8 rows belonging to
	  ``branch_id`` are satisfied and enqueued.
	- Lock order: strictly ``L7 (own anchor FOR UPDATE) -> L8 -> L9``.
	"""
	if stage not in VALID_ANCHOR_STAGES:
		raise ValueError(f"stage must be one of {sorted(VALID_ANCHOR_STAGES)}, got {stage!r}")
	if not branch_id or not branch_id.strip():
		raise ValueError("branch_id is required for anchor satisfaction")

	ts = now or frappe.utils.now_datetime()
	dt = doctype.strip()
	dn = docname.strip()
	br = branch_id.strip()
	doc_key = make_anchor_doc_key(dt, dn)

	# L7: idempotently ensure row exists, then X-lock own anchor
	frappe.db.sql(
		"""
		INSERT IGNORE INTO `jk_sync_dep_anchor` (
			`doc_key`, `stage2_done`, `processed`,
			`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
		)
		VALUES (%s, 0, 0, NULL, 0, %s)
		""",
		(doc_key, ts),
	)
	frappe.db.sql(
		"""
		SELECT `doc_key`, `stage2_done`, `processed`
		FROM `jk_sync_dep_anchor`
		WHERE `doc_key` = %s
		FOR UPDATE
		""",
		(doc_key,),
	)

	if stage == "PROCESSED":
		frappe.db.sql(
			"""
			UPDATE `jk_sync_dep_anchor`
			SET
				`stage2_done` = 1,
				`processed` = 1,
				`own_dead_letter_event_id` = NULL,
				`blocked_by_upstream` = 0,
				`updated_at` = %s
			WHERE `doc_key` = %s
			""",
			(ts, doc_key),
		)
		satisfied_stages: tuple[str, ...] = ("STAGE2", "PROCESSED")
	else:
		frappe.db.sql(
			"""
			UPDATE `jk_sync_dep_anchor`
			SET
				`stage2_done` = 1,
				`own_dead_letter_event_id` = NULL,
				`blocked_by_upstream` = 0,
				`updated_at` = %s
			WHERE `doc_key` = %s
			""",
			(ts, doc_key),
		)
		satisfied_stages = ("STAGE2",)

	# L8: find & flip unsatisfied dependent edges (branch-isolated for transactional doctypes)
	if _is_branch_scoped_doctype(dt):
		unsat_rows = frappe.db.sql(
			"""
			SELECT `id`, `event_id`
			FROM `jk_sync_dependency`
			WHERE `depends_on_doctype` = %s
				AND `depends_on_name` = %s
				AND `required_stage` IN %s
				AND `branch_id` = %s
				AND `is_satisfied` = 0
			ORDER BY `event_id` ASC, `id` ASC
			FOR UPDATE
			""",
			(dt, dn, satisfied_stages, br),
			as_dict=True,
		)
	else:
		unsat_rows = frappe.db.sql(
			"""
			SELECT `id`, `event_id`
			FROM `jk_sync_dependency`
			WHERE `depends_on_doctype` = %s
				AND `depends_on_name` = %s
				AND `required_stage` IN %s
				AND `is_satisfied` = 0
			ORDER BY `event_id` ASC, `id` ASC
			FOR UPDATE
			""",
			(dt, dn, satisfied_stages),
			as_dict=True,
		)

	if not unsat_rows:
		return AnchorSatisfactionResult(
			doc_key=doc_key,
			stage=stage,
			flipped_dependency_rows=0,
			enqueued_recompute_events=(),
		)

	dep_ids = tuple(int(r["id"]) for r in unsat_rows)
	dirty_event_ids = tuple(sorted({str(r["event_id"]) for r in unsat_rows}))

	frappe.db.sql(
		"""
		UPDATE `jk_sync_dependency`
		SET `is_satisfied` = 1, `satisfied_at` = %s
		WHERE `id` IN %s
			AND `is_satisfied` = 0
		""",
		(ts, dep_ids),
	)

	# L9: enqueue affected downstream events in ascending event_id order (idempotent)
	for dirty_eid in dirty_event_ids:
		frappe.db.sql(
			"""
			INSERT IGNORE INTO `jk_sync_dep_recompute` (`event_id`, `created_at`)
			VALUES (%s, %s)
			""",
			(dirty_eid, ts),
		)

	return AnchorSatisfactionResult(
		doc_key=doc_key,
		stage=stage,
		flipped_dependency_rows=len(dep_ids),
		enqueued_recompute_events=dirty_event_ids,
	)


def complete_claimed_event_and_satisfy_anchor_in_tx(
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_fence_version: int,
	target_status: str,
	anchor_doctype: str | None = None,
	anchor_docname: str | None = None,
	extra_updates: dict[str, Any] | None = None,
	now: datetime | None = None,
) -> tuple[int, AnchorSatisfactionResult | None]:
	"""In-transaction fenced completion + L7->L8->L9 anchor satisfaction.

	Must be called inside an active ``strict_sync_transaction()`` (after any ``L6`` ERPNext work)
	so ERPNext writes, Inbox completion, and anchor satisfaction commit or roll back as one unit.
	"""
	if target_status not in ("STAGE2_DONE", "PROCESSED"):
		raise ValueError(f"target_status must be 'STAGE2_DONE' or 'PROCESSED', got {target_status!r}")

	ts = now or frappe.utils.now_datetime()
	inbox_row = lock_and_verify_claimed_event_in_tx(
		event_id,
		worker_id=worker_id,
		claim_token=claim_token,
		expected_fence_version=expected_fence_version,
		now=ts,
	)

	updates: dict[str, Any] = dict(extra_updates or {})
	updates["status"] = target_status
	if target_status == "PROCESSED":
		updates.setdefault("processed_at", ts)

	new_fence = fenced_update_claimed_event_in_tx(
		event_id,
		worker_id=worker_id,
		claim_token=claim_token,
		expected_fence_version=expected_fence_version,
		updates=updates,
		now=ts,
		clear_lease_fields=True,
	)

	dt = (anchor_doctype or inbox_row.get("source_doctype") or "").strip()
	dn = (anchor_docname or inbox_row.get("source_docname") or "").strip()
	anchor_stage = "PROCESSED" if target_status == "PROCESSED" else "STAGE2"

	sat_result: AnchorSatisfactionResult | None = None
	if dt and dn:
		sat_result = satisfy_anchor_in_tx(
			dt,
			dn,
			branch_id=inbox_row["branch_id"],
			stage=anchor_stage,
			now=ts,
		)

	from jk_sync.sync.status_feed import append_status_changes_in_tx

	append_status_changes_in_tx(
		[
			{
				"branch_id": inbox_row["branch_id"],
				"event_id": event_id,
				"prev_status": inbox_row.get("status"),
				"status": target_status,
				"remote_doctype": updates.get("remote_doctype") or dt or None,
				"remote_docname": updates.get("remote_docname") or dn or None,
				"consolidated_sales_invoice": updates.get("consolidated_sales_invoice"),
				"changed_at": ts,
			}
		],
		now=ts,
	)

	return new_fence, sat_result


def complete_claimed_event_and_satisfy_anchor(
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_fence_version: int,
	target_status: str,
	anchor_doctype: str | None = None,
	anchor_docname: str | None = None,
	extra_updates: dict[str, Any] | None = None,
	now: datetime | None = None,
) -> tuple[int, AnchorSatisfactionResult | None]:
	"""Atomically verify fencing, transition a claimed Stage 2 event, and satisfy its L7 anchor.

	Lock order: ``L3 (verify + fenced update) -> L7 -> L8 -> L9``, all in one
	``strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS)``.

	If the worker lost its fencing ownership (expired/stolen lease), raises ``FencingLostError``
	and rolls back so the stale worker can NEVER satisfy an anchor or release dependent events.
	"""
	if target_status not in ("STAGE2_DONE", "PROCESSED"):
		raise ValueError(f"target_status must be 'STAGE2_DONE' or 'PROCESSED', got {target_status!r}")

	ts = now or frappe.utils.now_datetime()
	frappe.db.rollback()

	with strict_sync_transaction(
		timeout_profile=STAGE2_TIMEOUTS,
		forbid_inner_commit=True,
	):
		return complete_claimed_event_and_satisfy_anchor_in_tx(
			event_id,
			worker_id=worker_id,
			claim_token=claim_token,
			expected_fence_version=expected_fence_version,
			target_status=target_status,
			anchor_doctype=anchor_doctype,
			anchor_docname=anchor_docname,
			extra_updates=extra_updates,
			now=ts,
		)


# ---------------------------------------------------------------------------
# 3. Bounded Recomputation Drain (L9: L3 -> L8 -> L9)
# ---------------------------------------------------------------------------


def drain_dependency_recompute_batch(
	*,
	limit: int = DEFAULT_RECOMPUTE_BATCH_LIMIT,
	now: datetime | None = None,
	event_ids_filter: list[str] | tuple[str, ...] | None = None,
) -> RecomputeDrainResult:
	"""Drain up to ``limit`` dirty events from ``jk_sync_dep_recompute`` safely and deterministically.

	Strict lock order: ``L3 (individual PK FOR UPDATE SKIP LOCKED in event_id ASC) ->
	L8 (COUNT(*) unsatisfied deps with LOCK IN SHARE MODE current read) -> L9 (DELETE)``.

	Why ``L8 LOCK IN SHARE MODE`` matters:
	- Prevents lost wakeups when an upstream anchor commits concurrently with recomputation:
	  the current read sees any already-committed L8 flips, while an uncommitted L8 flip either
	  blocks L8 until recompute commits (and then re-inserts L9 cleanly) or commits first.
	"""
	if limit < 1:
		raise ValueError(f"limit must be >= 1, got {limit}")

	ts = now or frappe.utils.now_datetime()
	frappe.db.rollback()

	# Non-locking deterministic selection with lookahead window so locked head-of-line
	# events cannot stall progress, while strictly capping processed rows at `limit`.
	fetch_window = min(int(limit) * 3, int(limit) + 50)
	if event_ids_filter is not None:
		clean_filter = tuple(sorted({e for e in event_ids_filter if e}))
		if not clean_filter:
			return RecomputeDrainResult((), (), (), 0)
		candidate_rows = frappe.db.sql(
			"""
			SELECT `event_id`
			FROM `jk_sync_dep_recompute`
			WHERE `event_id` IN %s
			ORDER BY `event_id` ASC
			LIMIT %s
			""",
			(clean_filter, fetch_window),
		)
	else:
		candidate_rows = frappe.db.sql(
			"""
			SELECT `event_id`
			FROM `jk_sync_dep_recompute`
			ORDER BY `event_id` ASC
			LIMIT %s
			""",
			(fetch_window,),
		)

	candidate_ids = [str(r[0]) for r in candidate_rows]
	if not candidate_ids:
		return RecomputeDrainResult((), (), (), 0)

	processed: list[str] = []
	skipped_locked: list[str] = []
	removed_orphans: list[str] = []

	frappe.db.rollback()
	with strict_sync_transaction(
		max_statement_time=DEP_TX_MAX_STATEMENT_TIME,
		idle_tx_timeout=DEP_TX_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		for eid in candidate_ids:
			if len(processed) + len(removed_orphans) >= int(limit):
				break
			# Check whether Inbox row exists at all vs currently locked by another tx
			locked_rows = frappe.db.sql(
				"""
				SELECT `name`, `unmet_stage2_deps`, `unmet_stage3_deps`
				FROM `tabBranch Sync Inbox`
				WHERE `name` = %s
				FOR UPDATE SKIP LOCKED
				""",
				(eid,),
				as_dict=True,
			)
			if not locked_rows:
				# Distinguish orphan (deleted Inbox row) from row actively locked by another tx
				exists_non_locking = frappe.db.sql(
					"SELECT 1 FROM `tabBranch Sync Inbox` WHERE `name` = %s LIMIT 1",
					(eid,),
				)
				if exists_non_locking:
					skipped_locked.append(eid)
					continue
				# Orphan L9 entry: remove so it never clogs the queue
				frappe.db.sql(
					"DELETE FROM `jk_sync_dep_recompute` WHERE `event_id` = %s",
					(eid,),
				)
				removed_orphans.append(eid)
				continue

			# L8: current read (LOCK IN SHARE MODE) of unsatisfied counts per stage
			unsat_counts = frappe.db.sql(
				"""
				SELECT `applies_to_stage`, COUNT(*) AS `cnt`
				FROM `jk_sync_dependency`
				WHERE `event_id` = %s
					AND `is_satisfied` = 0
				GROUP BY `applies_to_stage`
				LOCK IN SHARE MODE
				""",
				(eid,),
				as_dict=True,
			)
			unmet_s2 = 0
			unmet_s3 = 0
			for c_row in unsat_counts:
				if c_row["applies_to_stage"] == "STAGE2":
					unmet_s2 = int(c_row["cnt"] or 0)
				elif c_row["applies_to_stage"] == "STAGE3":
					unmet_s3 = int(c_row["cnt"] or 0)

			# Update already-locked L3 row
			frappe.db.sql(
				"""
				UPDATE `tabBranch Sync Inbox`
				SET
					`unmet_stage2_deps` = %s,
					`unmet_stage3_deps` = %s,
					`modified` = %s
				WHERE `name` = %s
				""",
				(unmet_s2, unmet_s3, ts, eid),
			)

			# L9: delete recomputed event_id from dirty queue
			frappe.db.sql(
				"DELETE FROM `jk_sync_dep_recompute` WHERE `event_id` = %s",
				(eid,),
			)
			processed.append(eid)

	# Non-locking post-commit remaining count
	if event_ids_filter is not None:
		clean_filter = tuple(sorted({e for e in event_ids_filter if e}))
		rem = int(
			frappe.db.sql(
				"SELECT COUNT(*) FROM `jk_sync_dep_recompute` WHERE `event_id` IN %s",
				(clean_filter,),
			)[0][0]
		)
	else:
		rem = int(frappe.db.sql("SELECT COUNT(*) FROM `jk_sync_dep_recompute`")[0][0])

	return RecomputeDrainResult(
		processed_events=tuple(processed),
		skipped_locked_events=tuple(skipped_locked),
		removed_orphan_events=tuple(removed_orphans),
		remaining_in_queue=rem,
	)


# ---------------------------------------------------------------------------
# 4. Dead-Letter Propagation & Cycle Protection (L10 + jk_sync_dlq_runner_lock)
# ---------------------------------------------------------------------------


def mark_anchor_dead_letter_in_tx(
	doctype: str,
	docname: str,
	*,
	dead_letter_event_id: str,
	now: datetime | None = None,
) -> bool:
	"""Mark an L7 anchor permanently failed and idempotently enqueue an L10 ``BLOCK`` task.

	Must only be called for permanent ``DEAD_LETTER`` failures — NEVER for retryable failures.
	Returns True if a new L10 ``BLOCK`` task was enqueued (False if already pending).
	"""
	ts = now or frappe.utils.now_datetime()
	dt = doctype.strip()
	dn = docname.strip()
	doc_key = make_anchor_doc_key(dt, dn)

	# L7: X-lock own anchor and mark permanent dead-letter root
	frappe.db.sql(
		"""
		INSERT IGNORE INTO `jk_sync_dep_anchor` (
			`doc_key`, `stage2_done`, `processed`,
			`own_dead_letter_event_id`, `blocked_by_upstream`, `updated_at`
		)
		VALUES (%s, 0, 0, NULL, 0, %s)
		""",
		(doc_key, ts),
	)
	frappe.db.sql(
		"SELECT `doc_key` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s FOR UPDATE",
		(doc_key,),
	)
	frappe.db.sql(
		"""
		UPDATE `jk_sync_dep_anchor`
		SET
			`own_dead_letter_event_id` = %s,
			`blocked_by_upstream` = 1,
			`updated_at` = %s
		WHERE `doc_key` = %s
		""",
		(dead_letter_event_id, ts, doc_key),
	)

	# L10: deduplicated BLOCK propagation task
	return _enqueue_dlq_propagation_in_tx(
		action="BLOCK",
		root_doctype=dt,
		root_docname=dn,
		now=ts,
	)


def mark_claimed_event_dead_letter_and_enqueue_propagation(
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_fence_version: int,
	error_message: str,
	failed_stage: str = "STAGE2",
	now: datetime | None = None,
) -> tuple[int, bool]:
	"""Atomically verify fencing, dead-letter a claimed event, mark its L7 anchor, and enqueue L10.

	Lock order: ``L3 (verify + fenced update) -> L7 (own anchor) -> L10``.
	A stale worker raises ``FencingLostError`` and rolls back without poisoning anchors or L10.
	"""
	ts = now or frappe.utils.now_datetime()
	frappe.db.rollback()

	with strict_sync_transaction(
		timeout_profile=STAGE2_TIMEOUTS,
		forbid_inner_commit=True,
	):
		inbox_row = lock_and_verify_claimed_event_in_tx(
			event_id,
			worker_id=worker_id,
			claim_token=claim_token,
			expected_fence_version=expected_fence_version,
			now=ts,
		)

		new_fence = fenced_update_claimed_event_in_tx(
			event_id,
			worker_id=worker_id,
			claim_token=claim_token,
			expected_fence_version=expected_fence_version,
			updates={
				"status": "DEAD_LETTER",
				"failed_stage": failed_stage,
				"next_retry_at": None,
				"error_log": (error_message or "Permanent Stage 2 failure")[:4000],
			},
			now=ts,
			clear_lease_fields=True,
		)

		enqueued = False
		src_dt = (inbox_row.get("source_doctype") or "").strip()
		src_dn = (inbox_row.get("source_docname") or "").strip()
		if src_dt and src_dn:
			enqueued = mark_anchor_dead_letter_in_tx(
				src_dt,
				src_dn,
				dead_letter_event_id=event_id,
				now=ts,
			)

		from jk_sync.sync.status_feed import append_status_changes_in_tx

		append_status_changes_in_tx(
			[
				{
					"branch_id": inbox_row["branch_id"],
					"event_id": event_id,
					"prev_status": inbox_row.get("status"),
					"status": "DEAD_LETTER",
					"error_summary": error_message,
					"changed_at": ts,
				}
			],
			now=ts,
		)

		return new_fence, enqueued


def reopen_dead_letter_event_and_enqueue_unblock(
	event_id: str,
	*,
	now: datetime | None = None,
) -> bool:
	"""Reopen a ``DEAD_LETTER`` event to its resumable status, clear L7 anchor, and enqueue UNBLOCK.

	Lock order: ``L3 (event FOR UPDATE) -> L7 (own anchor FOR UPDATE) -> L10``.
	"""
	ts = now or frappe.utils.now_datetime()
	frappe.db.rollback()

	with strict_sync_transaction(
		max_statement_time=DEP_TX_MAX_STATEMENT_TIME,
		idle_tx_timeout=DEP_TX_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		rows = frappe.db.sql(
			"""
			SELECT `name`, `branch_id`, `status`, `failed_stage`, `source_doctype`, `source_docname`
			FROM `tabBranch Sync Inbox`
			WHERE `name` = %s
			FOR UPDATE
			""",
			(event_id,),
			as_dict=True,
		)
		if not rows or rows[0].get("status") != "DEAD_LETTER":
			return False

		row = rows[0]
		reopen_status = "STAGE2_DONE" if row.get("failed_stage") == "STAGE3" else "RECEIVED"
		execute_fenced_update(
			"""
			UPDATE `tabBranch Sync Inbox` USE INDEX (PRIMARY)
			SET
				`status` = %s,
				`failed_stage` = NULL,
				`retry_count` = 0,
				`next_retry_at` = NULL,
				`blocked_reason_summary` = NULL,
				`fence_version` = `fence_version` + 1,
				`modified` = %s
			WHERE `name` = %s
				AND `status` = 'DEAD_LETTER'
			""",
			(reopen_status, ts, event_id),
			expected_rows=1,
			context=f"reopen_dlq:{event_id}",
		)

		from jk_sync.sync.status_feed import append_status_changes_in_tx

		src_dt = (row.get("source_doctype") or "").strip()
		src_dn = (row.get("source_docname") or "").strip()
		if not src_dt or not src_dn:
			append_status_changes_in_tx(
				[
					{
						"branch_id": row["branch_id"],
						"event_id": event_id,
						"prev_status": "DEAD_LETTER",
						"status": reopen_status,
						"changed_at": ts,
					}
				],
				now=ts,
			)
			return False

		doc_key = make_anchor_doc_key(src_dt, src_dn)
		frappe.db.sql(
			"SELECT `doc_key` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s FOR UPDATE",
			(doc_key,),
		)
		frappe.db.sql(
			"""
			UPDATE `jk_sync_dep_anchor`
			SET
				`own_dead_letter_event_id` = NULL,
				`blocked_by_upstream` = 0,
				`updated_at` = %s
			WHERE `doc_key` = %s
				AND `own_dead_letter_event_id` = %s
			""",
			(ts, doc_key, event_id),
		)

		unblock_enq = _enqueue_dlq_propagation_in_tx(
			action="UNBLOCK",
			root_doctype=src_dt,
			root_docname=src_dn,
			now=ts,
		)
		append_status_changes_in_tx(
			[
				{
					"branch_id": row["branch_id"],
					"event_id": event_id,
					"prev_status": "DEAD_LETTER",
					"status": reopen_status,
					"changed_at": ts,
				}
			],
			now=ts,
		)
		return unblock_enq


def _acquire_dlq_runner_lock(
	worker_id: str,
	*,
	lease_ttl_seconds: int,
	now: datetime,
) -> str | None:
	"""Acquire singleton lease on ``jk_sync_dlq_runner_lock (id = 1)`` in a standalone micro-tx."""
	claim_token = str(uuid.uuid4())
	lease_exp = now + timedelta(seconds=int(lease_ttl_seconds))
	frappe.db.rollback()

	with strict_sync_transaction(
		max_statement_time=DEP_TX_MAX_STATEMENT_TIME,
		idle_tx_timeout=DEP_TX_IDLE_TX_TIMEOUT,
		forbid_inner_commit=True,
	):
		frappe.db.sql("INSERT IGNORE INTO `jk_sync_dlq_runner_lock` (`id`, `fence_version`) VALUES (1, 0)")
		rows = frappe.db.sql(
			"""
			SELECT `id`, `locked_by`, `claim_token`, `lease_expires_at`, `fence_version`
			FROM `jk_sync_dlq_runner_lock`
			WHERE `id` = 1
			FOR UPDATE SKIP LOCKED
			""",
			as_dict=True,
		)
		if not rows:
			return None

		lock_row = rows[0]
		cur_exp = lock_row.get("lease_expires_at")
		if lock_row.get("claim_token") and cur_exp is not None and cur_exp > now:
			return None

		execute_fenced_update(
			"""
			UPDATE `jk_sync_dlq_runner_lock`
			SET
				`locked_by` = %s,
				`claim_token` = %s,
				`lease_expires_at` = %s,
				`fence_version` = `fence_version` + 1
			WHERE `id` = 1
				AND `fence_version` = %s
			""",
			(worker_id, claim_token, lease_exp, int(lock_row.get("fence_version") or 0)),
			expected_rows=1,
			context="dlq_runner_lock_acquire",
		)
		return claim_token


def _release_dlq_runner_lock(worker_id: str, claim_token: str) -> None:
	"""Release singleton ``jk_sync_dlq_runner_lock`` in a standalone micro-tx."""
	try:
		frappe.db.rollback()
		with strict_sync_transaction(
			max_statement_time=DEP_TX_MAX_STATEMENT_TIME,
			idle_tx_timeout=DEP_TX_IDLE_TX_TIMEOUT,
			forbid_inner_commit=True,
		):
			frappe.db.sql(
				"""
				UPDATE `jk_sync_dlq_runner_lock`
				SET
					`locked_by` = NULL,
					`claim_token` = NULL,
					`lease_expires_at` = NULL
				WHERE `id` = 1
					AND `locked_by` = %s
					AND `claim_token` = %s
				""",
				(worker_id, claim_token),
			)
	except Exception:
		pass


def _resolve_root_origin_context(root_doctype: str, root_docname: str) -> tuple[str | None, str | None]:
	"""Return ``(origin_dlq_event_id, root_branch_id)`` for diagnostic summary & branch scoping."""
	root_key = make_anchor_doc_key(root_doctype, root_docname)
	a_rows = frappe.db.sql(
		"SELECT `own_dead_letter_event_id` FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s LIMIT 1",
		(root_key,),
		as_dict=True,
	)
	origin_event_id = a_rows[0].get("own_dead_letter_event_id") if a_rows else None

	root_branch_id: str | None = None
	if origin_event_id:
		b_rows = frappe.db.sql(
			"SELECT `branch_id` FROM `tabBranch Sync Inbox` WHERE `name` = %s LIMIT 1",
			(origin_event_id,),
		)
		if b_rows:
			root_branch_id = b_rows[0][0]
	elif _is_branch_scoped_doctype(root_doctype):
		b_rows = frappe.db.sql(
			"""
			SELECT DISTINCT `branch_id`
			FROM `tabBranch Sync Inbox`
			WHERE `source_doctype` = %s AND `source_docname` = %s
			LIMIT 2
			""",
			(root_doctype, root_docname),
		)
		if len(b_rows) == 1:
			root_branch_id = b_rows[0][0]

	return origin_event_id, root_branch_id


def process_dlq_propagation_batch(
	*,
	worker_id: str | None = None,
	batch_limit: int = DEFAULT_DLQ_PROP_BATCH_LIMIT,
	lease_ttl_seconds: int = DEFAULT_DLQ_RUNNER_LEASE_TTL,
	now: datetime | None = None,
) -> DlqPropagationBatchResult:
	"""Execute one bounded ``BLOCK`` / ``UNBLOCK`` batch from ``jk_sync_dlq_propagation`` (L10).

	Guarantees:
	- Serialized cleanly via ``jk_sync_dlq_runner_lock`` (expired leases auto-recover).
	- Strictly bounded to ``batch_limit`` direct dependents per transaction using ascending
	  ``event_id > last_event_id`` keyset pagination, resuming cleanly after interruption.
	- Strictly monotonic lock order: ``L3 (sorted event_id ASC) -> L7 (sorted doc_key ASC) -> L8 -> L10``.
	- Cycle-safe & idempotent:
	  - ``BLOCK`` skips events already ``PROCESSED``, ``DEAD_LETTER``, or ``BLOCKED_BY_DEPENDENCY``
	    and enqueues a child ``BLOCK`` task ONLY when a candidate's anchor flips
	    ``blocked_by_upstream: 0 -> 1`` (and has no ``own_dead_letter_event_id``).
	  - ``UNBLOCK`` only unblocks a ``BLOCKED_BY_DEPENDENCY`` event when ALL of its upstream
	    anchors are clear, and enqueues a child ``UNBLOCK`` task ONLY when the candidate's anchor
	    flips ``blocked_by_upstream: 1 -> 0``.
	"""
	if batch_limit < 1:
		raise ValueError(f"batch_limit must be >= 1, got {batch_limit}")

	ts = now or frappe.utils.now_datetime()
	effective_worker_id = worker_id or make_stage2_worker_id("DLQPROP")

	runner_token = _acquire_dlq_runner_lock(
		effective_worker_id,
		lease_ttl_seconds=lease_ttl_seconds,
		now=ts,
	)
	if runner_token is None:
		return DlqPropagationBatchResult(
			acquired_runner_lock=False,
			task_id=None,
			action=None,
			root_doc_key=None,
			task_completed=False,
			inspected_events=0,
			transitioned_events=(),
			enqueued_child_roots=(),
		)

	try:
		frappe.db.rollback()
		task_rows = frappe.db.sql(
			"""
			SELECT `id`, `action`, `root_doctype`, `root_docname`, `last_event_id`, `status`
			FROM `jk_sync_dlq_propagation`
			WHERE `status` = 'PENDING'
			ORDER BY `id` ASC
			LIMIT 1
			""",
			as_dict=True,
		)
		if not task_rows:
			return DlqPropagationBatchResult(
				acquired_runner_lock=True,
				task_id=None,
				action=None,
				root_doc_key=None,
				task_completed=False,
				inspected_events=0,
				transitioned_events=(),
				enqueued_child_roots=(),
			)

		task = task_rows[0]
		task_id = int(task["id"])
		action = str(task["action"])
		root_dt = str(task["root_doctype"]).strip()
		root_dn = str(task["root_docname"]).strip()
		root_key = make_anchor_doc_key(root_dt, root_dn)
		last_event_id = str(task.get("last_event_id") or "")

		origin_dlq_event_id, root_branch_id = _resolve_root_origin_context(root_dt, root_dn)

		# Fetch batch_limit + 1 direct dependent event_ids via deterministic keyset pagination
		# so exact multiples of batch_limit mark DONE immediately without an extra empty pass.
		fetch_limit = int(batch_limit) + 1
		if _is_branch_scoped_doctype(root_dt) and root_branch_id:
			dep_event_rows = frappe.db.sql(
				"""
				SELECT DISTINCT `event_id`
				FROM `jk_sync_dependency`
				WHERE `depends_on_doctype` = %s
					AND `depends_on_name` = %s
					AND `branch_id` = %s
					AND `event_id` > %s
				ORDER BY `event_id` ASC
				LIMIT %s
				""",
				(root_dt, root_dn, root_branch_id, last_event_id, fetch_limit),
			)
		else:
			dep_event_rows = frappe.db.sql(
				"""
				SELECT DISTINCT `event_id`
				FROM `jk_sync_dependency`
				WHERE `depends_on_doctype` = %s
					AND `depends_on_name` = %s
					AND `event_id` > %s
				ORDER BY `event_id` ASC
				LIMIT %s
				""",
				(root_dt, root_dn, last_event_id, fetch_limit),
			)

		all_fetched_ids = [str(r[0]) for r in dep_event_rows]
		has_more = len(all_fetched_ids) > int(batch_limit)
		candidate_event_ids = all_fetched_ids[: int(batch_limit)]
		next_cursor = candidate_event_ids[-1] if candidate_event_ids else last_event_id

		# Pre-discover candidate upstream dependencies (non-locking) for UNBLOCK so L7 locks can be sorted
		candidate_upstream_keys: dict[str, set[str]] = {}
		if action == "UNBLOCK" and candidate_event_ids:
			up_rows = frappe.db.sql(
				"""
				SELECT `event_id`, `depends_on_doctype`, `depends_on_name`
				FROM `jk_sync_dependency`
				WHERE `event_id` IN %s
				""",
				(tuple(candidate_event_ids),),
				as_dict=True,
			)
			for u in up_rows:
				candidate_upstream_keys.setdefault(str(u["event_id"]), set()).add(
					make_anchor_doc_key(u["depends_on_doctype"], u["depends_on_name"])
				)

		transitioned: list[str] = []
		enqueued_children: list[str] = []

		frappe.db.rollback()
		with strict_sync_transaction(
			max_statement_time=DEP_TX_MAX_STATEMENT_TIME,
			idle_tx_timeout=DEP_TX_IDLE_TX_TIMEOUT,
			forbid_inner_commit=True,
		):
			# L3: lock candidate dependents individually in strictly ascending event_id order
			locked_events: list[dict[str, Any]] = []
			for eid in candidate_event_ids:
				e_rows = frappe.db.sql(
					"""
					SELECT
						`name`,
						`event_id`,
						`branch_id`,
						`status`,
						`resume_status`,
						`source_doctype`,
						`source_docname`,
						`fence_version`
					FROM `tabBranch Sync Inbox`
					WHERE `name` = %s
					FOR UPDATE
					""",
					(eid,),
					as_dict=True,
				)
				if e_rows:
					locked_events.append(e_rows[0])

			# Build complete sorted set of L7 anchor keys (own candidate anchors + UNBLOCK upstream anchors)
			own_anchor_keys: set[str] = set()
			for ev in locked_events:
				sdt = (ev.get("source_doctype") or "").strip()
				sdn = (ev.get("source_docname") or "").strip()
				if sdt and sdn:
					own_anchor_keys.add(make_anchor_doc_key(sdt, sdn))

			all_l7_keys = set(own_anchor_keys)
			for up_set in candidate_upstream_keys.values():
				all_l7_keys.update(up_set)

			# L7: lock anchors in strictly ascending doc_key order (X-lock candidate anchors, S-lock upstream-only)
			anchors_by_key: dict[str, dict[str, Any]] = {}
			for dk in sorted(all_l7_keys):
				if dk in own_anchor_keys:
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
					a_rows = frappe.db.sql(
						"""
						SELECT `doc_key`, `stage2_done`, `processed`, `own_dead_letter_event_id`, `blocked_by_upstream`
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
						SELECT `doc_key`, `stage2_done`, `processed`, `own_dead_letter_event_id`, `blocked_by_upstream`
						FROM `jk_sync_dep_anchor`
						WHERE `doc_key` = %s
						LOCK IN SHARE MODE
						""",
						(dk,),
						as_dict=True,
					)
				if a_rows:
					anchors_by_key[dk] = a_rows[0]

			child_roots_to_enqueue: list[tuple[str, str]] = []
			status_feed_items: list[dict[str, Any]] = []

			if action == "BLOCK":
				diag_origin = origin_dlq_event_id or root_key
				reason_text = f"Blocked by dead-letter upstream {root_key} (origin={diag_origin})"[:500]

				for ev in locked_events:
					cur_status = ev.get("status")
					# Never overwrite terminal/already-blocked events (cycle & idempotency guard #1)
					if cur_status in ("PROCESSED", "DEAD_LETTER", "BLOCKED_BY_DEPENDENCY"):
						continue

					saved_resume = (
						"STAGE2_DONE"
						if cur_status in ("STAGE2_DONE", "STAGE3_PROCESSING", "STAGE3_RETRY_WAIT")
						else "RECEIVED"
					)
					frappe.db.sql(
						"""
						UPDATE `tabBranch Sync Inbox`
						SET
							`status` = 'BLOCKED_BY_DEPENDENCY',
							`resume_status` = %s,
							`blocked_reason_summary` = %s,
							`error_category` = 'DEPENDENCY_BLOCKED',
							`last_error_summary` = %s,
							`locked_by` = NULL,
							`claim_token` = NULL,
							`locked_at` = NULL,
							`lease_expires_at` = NULL,
							`fence_version` = `fence_version` + 1,
							`modified` = %s
						WHERE `name` = %s
						""",
						(saved_resume, reason_text, reason_text[:350], ts, ev["name"]),
					)
					transitioned.append(str(ev["event_id"]))
					status_feed_items.append(
						{
							"branch_id": ev["branch_id"],
							"event_id": str(ev["event_id"]),
							"prev_status": cur_status,
							"status": "BLOCKED_BY_DEPENDENCY",
							"error_summary": reason_text,
							"changed_at": ts,
						}
					)

					sdt = (ev.get("source_doctype") or "").strip()
					sdn = (ev.get("source_docname") or "").strip()
					if sdt and sdn:
						cand_key = make_anchor_doc_key(sdt, sdn)
						anchor = anchors_by_key.get(cand_key)
						was_blocked = bool(
							anchor
							and (anchor.get("own_dead_letter_event_id") or cint(anchor.get("blocked_by_upstream")) == 1)
						)
						# Flip 0 -> 1 and enqueue child BLOCK ONLY on first transition (cycle guard #2)
						if not was_blocked:
							frappe.db.sql(
								"""
								UPDATE `jk_sync_dep_anchor`
								SET `blocked_by_upstream` = 1, `updated_at` = %s
								WHERE `doc_key` = %s
								""",
								(ts, cand_key),
							)
							if anchor is not None:
								anchor["blocked_by_upstream"] = 1
							if cand_key != root_key:
								child_roots_to_enqueue.append((sdt, sdn))

			elif action == "UNBLOCK":
				for ev in locked_events:
					if ev.get("status") != "BLOCKED_BY_DEPENDENCY":
						continue

					# Re-check ALL upstream anchors; keep blocked if ANY other upstream is still failed
					up_keys = candidate_upstream_keys.get(str(ev["event_id"]), set())
					still_blocked = False
					for uk in up_keys:
						u_anchor = anchors_by_key.get(uk)
						if u_anchor and (
							u_anchor.get("own_dead_letter_event_id")
							or cint(u_anchor.get("blocked_by_upstream")) == 1
						):
							still_blocked = True
							break
					if still_blocked:
						continue

					# L8: recompute exact unmet dependency counts before restoring
					unsat_rows = frappe.db.sql(
						"""
						SELECT `applies_to_stage`, COUNT(*) AS `cnt`
						FROM `jk_sync_dependency`
						WHERE `event_id` = %s AND `is_satisfied` = 0
						GROUP BY `applies_to_stage`
						LOCK IN SHARE MODE
						""",
						(ev["event_id"],),
						as_dict=True,
					)
					unmet_s2 = 0
					unmet_s3 = 0
					for c_row in unsat_rows:
						if c_row["applies_to_stage"] == "STAGE2":
							unmet_s2 = int(c_row["cnt"] or 0)
						elif c_row["applies_to_stage"] == "STAGE3":
							unmet_s3 = int(c_row["cnt"] or 0)

					restored_status = ev.get("resume_status") or "RECEIVED"
					frappe.db.sql(
						"""
						UPDATE `tabBranch Sync Inbox`
						SET
							`status` = %s,
							`resume_status` = NULL,
							`blocked_reason_summary` = NULL,
							`error_category` = NULL,
							`last_error_summary` = NULL,
							`unmet_stage2_deps` = %s,
							`unmet_stage3_deps` = %s,
							`fence_version` = `fence_version` + 1,
							`modified` = %s
						WHERE `name` = %s
						""",
						(restored_status, unmet_s2, unmet_s3, ts, ev["name"]),
					)
					transitioned.append(str(ev["event_id"]))
					status_feed_items.append(
						{
							"branch_id": ev["branch_id"],
							"event_id": str(ev["event_id"]),
							"prev_status": "BLOCKED_BY_DEPENDENCY",
							"status": restored_status,
							"changed_at": ts,
						}
					)

					sdt = (ev.get("source_doctype") or "").strip()
					sdn = (ev.get("source_docname") or "").strip()
					if sdt and sdn:
						cand_key = make_anchor_doc_key(sdt, sdn)
						anchor = anchors_by_key.get(cand_key)
						if (
							anchor
							and not anchor.get("own_dead_letter_event_id")
							and cint(anchor.get("blocked_by_upstream")) == 1
						):
							frappe.db.sql(
								"""
								UPDATE `jk_sync_dep_anchor`
								SET `blocked_by_upstream` = 0, `updated_at` = %s
								WHERE `doc_key` = %s
								""",
								(ts, cand_key),
							)
							anchor["blocked_by_upstream"] = 0
							if cand_key != root_key:
								child_roots_to_enqueue.append((sdt, sdn))

			# L10: enqueue deduplicated child tasks and advance/complete the current task
			for c_dt, c_dn in sorted(set(child_roots_to_enqueue)):
				if _enqueue_dlq_propagation_in_tx(
					action=action,
					root_doctype=c_dt,
					root_docname=c_dn,
					now=ts,
				):
					enqueued_children.append(make_anchor_doc_key(c_dt, c_dn))

			new_task_status = "PENDING" if has_more else "DONE"
			execute_fenced_update(
				"""
				UPDATE `jk_sync_dlq_propagation`
				SET
					`last_event_id` = %s,
					`status` = %s,
					`updated_at` = %s
				WHERE `id` = %s
					AND `status` = 'PENDING'
				""",
				(next_cursor, new_task_status, ts, task_id),
				expected_rows=1,
				context=f"dlq_prop_advance:{task_id}",
			)

			if status_feed_items:
				from jk_sync.sync.status_feed import append_status_changes_in_tx

				append_status_changes_in_tx(status_feed_items, now=ts)

		return DlqPropagationBatchResult(
			acquired_runner_lock=True,
			task_id=task_id,
			action=action,
			root_doc_key=root_key,
			task_completed=not has_more,
			inspected_events=len(candidate_event_ids),
			transitioned_events=tuple(transitioned),
			enqueued_child_roots=tuple(enqueued_children),
		)

	finally:
		_release_dlq_runner_lock(effective_worker_id, runner_token)
