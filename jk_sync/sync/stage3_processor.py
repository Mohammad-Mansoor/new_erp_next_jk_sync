"""Phase 2.3 (Step 2) — Fenced Stage 3 1:1 POS Invoice Consolidation Processor,
Idempotent Reconciliation, and Unknown-Commit Handling.

Executes Stage 3 consolidation strictly on top of the Phase 1B/1C/2.3-Step-1 primitives
(zero schema changes, zero migrations, zero edits to ``jahan_kodak``):

Transaction & Lock-Order Boundaries:
- **Phase A (only if L8 edges exist for ``event_id``)**:
  Dedicated ``strict_sync_transaction`` via ``evaluate_claimed_stage3_dependencies()``
  (``L5 -> L3 -> sorted L7 -> L8 [-> L10]``). Defers or permanently blocks cleanly
  without touching ERPNext business tables.
- **Phase B (single atomic ``strict_sync_transaction(timeout_profile=STAGE3_TIMEOUTS, forbid_inner_commit=True)``)**:
  ``L5 (group PK FOR UPDATE) -> L3 (Inbox PK FOR UPDATE) -> L6 (POS Invoice FOR UPDATE +
  1:1 POS Invoice Merge Log / Sales Invoice / GL / SLE / PLE via consolidate_single_pos_invoice_in_tx) ->
  L3/L5 (pre-commit dual-fenced completion to PROCESSED / IDLE with fresh commit_ts) ->
  L7 -> L8 -> L9 (satisfy_anchor_in_tx stage='PROCESSED')``.
- On any failure (ERPNext error, missing original consolidation, stale/expired lease,
  or concurrent L10 BLOCK), Phase B rolls back 100% atomically — leaving zero partial
  Sales Invoices, Merge Logs, GL/SLE/PLE rows, or falsely satisfied anchors.
- When ``FencingLostError`` occurs on an L3-side mismatch (e.g., concurrent L10 BLOCK),
  ``release_stage3_group_if_still_owned()`` is invoked in a standalone L5-only transaction
  to free the lane immediately without disturbing any newer worker's claim.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Iterator

import frappe
from frappe.utils import cint

from jk_sync.db.tx import (
	STAGE3_TIMEOUTS,
	FencingLostError,
	strict_sync_transaction,
)
from jk_sync.sync.consolidation import ConsolidationResult, consolidate_single_pos_invoice_in_tx
from jk_sync.sync.dependencies import satisfy_anchor_in_tx
from jk_sync.sync.stage3 import (
	evaluate_claimed_stage3_dependencies,
	fenced_update_stage3_claim_in_tx,
	lock_and_verify_stage3_claim_in_tx,
	register_missing_stage3_dependency_and_defer,
	release_stage3_group_if_still_owned,
)


class Stage3ProcessingError(Exception):
	"""Base exception for Stage 3 POS Invoice consolidation errors."""


class Stage3PermanentError(Stage3ProcessingError):
	"""Non-retryable Stage 3 validation or data-integrity error."""

	def __init__(self, error_code: str, message: str) -> None:
		self.error_code = error_code
		super().__init__(f"[{error_code}] {message}")


class Stage3RetryableDependencyError(Stage3ProcessingError):
	"""Retryable runtime-discovered Stage 3 dependency (e.g., unconsolidated original invoice)."""

	def __init__(
		self,
		message: str,
		*,
		depends_on_doctype: str,
		depends_on_name: str,
		required_stage: str = "PROCESSED",
	) -> None:
		self.depends_on_doctype = depends_on_doctype
		self.depends_on_name = depends_on_name
		self.required_stage = required_stage
		super().__init__(message)


@dataclass(frozen=True)
class Stage3ProcessResult:
	"""Structured outcome returned by ``process_claimed_stage3_event()`` and unknown-commit reconciliation."""

	event_id: str
	group_key: str
	outcome: str  # "COMPLETED" | "DEFERRED" | "BLOCKED"
	pos_invoice: str | None
	consolidated_sales_invoice: str | None
	merge_log: str | None
	new_inbox_status: str
	new_group_status: str
	new_group_fence_version: int
	new_event_fence_version: int
	reconciliation_mode: str | None = None  # "CONSOLIDATED" | "ALREADY_CONSOLIDATED" | "UNKNOWN_COMMIT_RECONCILED"
	anchor_satisfied: str | None = None
	enqueued_recompute_events: tuple[str, ...] = ()
	retryable: bool = False


def _sample_stage3_timestamp(
	now: datetime | None,
	clock: Callable[[], datetime] | None,
) -> datetime:
	"""Sample a phase-boundary timestamp (fresh at each boundary unless fixed ``now`` is given)."""
	if clock is not None:
		return clock()
	if now is not None:
		return now
	return frappe.utils.now_datetime()


@contextmanager
def _stage3_erpnext_sync_context() -> Iterator[None]:
	"""Set Sync v2 Stage 3 flags around ERPNext consolidation and restore cleanly in ``finally``."""
	prev_is_syncing = getattr(frappe.flags, "is_syncing", False)
	prev_skip_auto = getattr(frappe.flags, "skip_pos_auto_consolidation", False)
	frappe.flags.is_syncing = True
	frappe.flags.skip_pos_auto_consolidation = True
	try:
		yield
	finally:
		frappe.flags.is_syncing = prev_is_syncing
		frappe.flags.skip_pos_auto_consolidation = prev_skip_auto


def _find_submitted_merge_log_for_pos_invoice(pos_invoice_name: str) -> str | None:
	rows = frappe.db.sql(
		"""
		SELECT ml.`name`
		FROM `tabPOS Invoice Reference` pir
		INNER JOIN `tabPOS Invoice Merge Log` ml ON ml.`name` = pir.`parent`
		WHERE pir.`pos_invoice` = %s
			AND pir.`parenttype` = 'POS Invoice Merge Log'
			AND ml.`docstatus` = 1
		ORDER BY ml.`creation` DESC
		LIMIT 1
		""",
		(pos_invoice_name,),
	)
	return str(rows[0][0]) if rows else None


def _find_sales_invoice_references_for_pos_invoice(pos_invoice_name: str) -> list[dict[str, Any]]:
	"""Return distinct Sales Invoices referencing ``pos_invoice_name`` via ``tabSales Invoice Item.pos_invoice``.

	Non-locking read (no ``FOR UPDATE`` / ``LOCK IN SHARE MODE``) to avoid InnoDB secondary-index
	gap-lock deadlocks on ``tabSales Invoice Item.pos_invoice`` between parallel Stage 3 workers.
	``DISTINCT`` collapses multi-item rows belonging to the same Sales Invoice into one entry.
	"""
	rows = frappe.db.sql(
		"""
		SELECT DISTINCT
			si.`name`,
			si.`docstatus`,
			si.`is_return`,
			si.`is_consolidated`
		FROM `tabSales Invoice Item` sii
		INNER JOIN `tabSales Invoice` si ON si.`name` = sii.`parent`
		WHERE sii.`pos_invoice` = %s
		ORDER BY si.`name` ASC
		""",
		(pos_invoice_name,),
		as_dict=True,
	)
	return [dict(r) for r in rows]


def _run_stage3_dependency_gate_if_needed(
	group_key: str,
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_group_fence_version: int,
	expected_event_fence_version: int,
	now: datetime,
) -> Stage3ProcessResult | None:
	"""Run Stage 3 Phase A dependency gate if the event has any L8 dependency rows."""
	frappe.db.rollback()
	has_deps = bool(
		frappe.db.sql(
			"SELECT 1 FROM `jk_sync_dependency` WHERE `event_id` = %s LIMIT 1",
			(event_id,),
		)
	)
	if not has_deps:
		return None

	dep_eval = evaluate_claimed_stage3_dependencies(
		group_key,
		event_id,
		worker_id=worker_id,
		claim_token=claim_token,
		expected_group_fence_version=expected_group_fence_version,
		expected_event_fence_version=expected_event_fence_version,
		now=now,
	)
	if dep_eval.outcome == "READY":
		return None

	if dep_eval.outcome == "DEFERRED_UNMET":
		return Stage3ProcessResult(
			event_id=event_id,
			group_key=group_key,
			outcome="DEFERRED",
			pos_invoice=None,
			consolidated_sales_invoice=None,
			merge_log=None,
			new_inbox_status=dep_eval.new_inbox_status,
			new_group_status=dep_eval.new_group_status,
			new_group_fence_version=dep_eval.new_group_fence_version,
			new_event_fence_version=dep_eval.new_event_fence_version,
			reconciliation_mode=None,
			retryable=True,
		)

	return Stage3ProcessResult(
		event_id=event_id,
		group_key=group_key,
		outcome="BLOCKED",
		pos_invoice=None,
		consolidated_sales_invoice=None,
		merge_log=None,
		new_inbox_status=dep_eval.new_inbox_status,
		new_group_status=dep_eval.new_group_status,
		new_group_fence_version=dep_eval.new_group_fence_version,
		new_event_fence_version=dep_eval.new_event_fence_version,
		reconciliation_mode=None,
		retryable=False,
	)


def _validate_and_consolidate_pos_invoice_in_tx(
	inbox_row: dict[str, Any],
	group_key: str,
) -> tuple[str, ConsolidationResult, str]:
	"""Validate prerequisites and execute/reconcile 1:1 POS Invoice consolidation inside Phase B.

	Acquires ``FOR UPDATE`` on ``tabPOS Invoice`` (L6) and returns
	``(pos_invoice_name, consolidation_result, reconciliation_mode)``.
	"""
	src_dt = (inbox_row.get("source_doctype") or "").strip()
	if src_dt != "POS Invoice":
		raise Stage3PermanentError(
			"INVALID_SOURCE_DOCTYPE",
			f"Stage 3 only consolidates POS Invoice events, got {src_dt!r}.",
		)

	if cint(inbox_row.get("warehouses_verified")) != 1:
		raise Stage3PermanentError(
			"WAREHOUSE_NOT_VERIFIED",
			f"Inbox event {inbox_row.get('name')} does not have warehouses_verified=1.",
		)

	if (inbox_row.get("stage3_group_key") or "").strip() != group_key:
		raise Stage3PermanentError(
			"GROUP_KEY_MISMATCH",
			f"Inbox event {inbox_row.get('name')} stage3_group_key={inbox_row.get('stage3_group_key')!r} "
			f"does not match claimed lane {group_key!r}.",
		)

	pos_invoice_name = (inbox_row.get("source_docname") or "").strip()
	if not pos_invoice_name:
		raise Stage3PermanentError(
			"MISSING_POS_INVOICE_NAME",
			f"Inbox event {inbox_row.get('name')} has no source_docname.",
		)

	# L6: lock POS Invoice row FOR UPDATE before reading consolidation state
	inv_rows = frappe.db.sql(
		"""
		SELECT
			`name`,
			`docstatus`,
			`status`,
			`company`,
			`customer`,
			`posting_date`,
			`posting_time`,
			`is_return`,
			`return_against`,
			`consolidated_invoice`,
			`owner`
		FROM `tabPOS Invoice`
		WHERE `name` = %s
		FOR UPDATE
		""",
		(pos_invoice_name,),
		as_dict=True,
	)
	if not inv_rows:
		raise Stage3PermanentError(
			"MISSING_POS_INVOICE",
			f"POS Invoice {pos_invoice_name!r} does not exist on Cloud.",
		)

	pos_inv = inv_rows[0]
	docstatus = cint(pos_inv.get("docstatus"))
	if docstatus == 0:
		raise Stage3PermanentError(
			"POS_INVOICE_NOT_SUBMITTED",
			f"POS Invoice {pos_invoice_name!r} is still Draft (docstatus=0).",
		)
	if docstatus == 2:
		raise Stage3PermanentError(
			"POS_INVOICE_CANCELLED",
			f"POS Invoice {pos_invoice_name!r} is Cancelled (docstatus=2).",
		)

	# Non-locking audit of existing Sales Invoice Item references (after L5 -> L3 -> L6 locks).
	# Active references are Draft (0) or Submitted (1); Cancelled (2) references are ignored so
	# legitimate post-cancellation re-consolidation succeeds per ERPNext Merge Log semantics.
	si_refs = _find_sales_invoice_references_for_pos_invoice(pos_invoice_name)
	active_si_refs = [r for r in si_refs if cint(r.get("docstatus")) in (0, 1)]

	# Case B & C: POS Invoice already has a consolidated_invoice link
	existing_si = (pos_inv.get("consolidated_invoice") or "").strip()
	if existing_si:
		si_docstatus = frappe.db.get_value("Sales Invoice", existing_si, "docstatus")
		if si_docstatus is None or cint(si_docstatus) != 1:
			raise Stage3PermanentError(
				"CONSOLIDATION_INCONSISTENT",
				f"POS Invoice {pos_invoice_name!r} references consolidated_invoice={existing_si!r} "
				f"with invalid docstatus={si_docstatus!r}.",
			)
		conflicting_active = [r for r in active_si_refs if str(r.get("name") or "") != existing_si]
		if conflicting_active:
			conflict_desc = ", ".join(
				f"{r.get('name')}(docstatus={cint(r.get('docstatus'))})" for r in conflicting_active
			)
			raise Stage3PermanentError(
				"CONSOLIDATION_CONFLICT",
				f"POS Invoice {pos_invoice_name!r} is linked to {existing_si!r} but also referenced by "
				f"conflicting active Sales Invoice(s): {conflict_desc}.",
			)
		existing_ml = _find_submitted_merge_log_for_pos_invoice(pos_invoice_name)
		if (pos_inv.get("status") or "").strip() != "Consolidated":
			frappe.db.set_value(
				"POS Invoice",
				pos_invoice_name,
				"status",
				"Consolidated",
				update_modified=False,
			)
			frappe.clear_document_cache("POS Invoice", pos_invoice_name)
		return (
			pos_invoice_name,
			ConsolidationResult(
				pos_invoice=pos_invoice_name,
				consolidated_invoice=existing_si,
				merge_log=existing_ml,
				already_consolidated=True,
				posting_date=str(pos_inv.get("posting_date")) if pos_inv.get("posting_date") else None,
				posting_time=str(pos_inv.get("posting_time")) if pos_inv.get("posting_time") else None,
			),
			"ALREADY_CONSOLIDATED",
		)

	# Case D: Consolidated status with empty consolidated_invoice link
	if (pos_inv.get("status") or "").strip() == "Consolidated":
		raise Stage3PermanentError(
			"CONSOLIDATION_INCONSISTENT",
			f"POS Invoice {pos_invoice_name!r} is marked Consolidated but has no linked consolidated_invoice.",
		)

	# Case A: Empty consolidated_invoice link — reject any active orphan Draft/Submitted/duplicate SI
	if active_si_refs:
		conflict_desc = ", ".join(
			f"{r.get('name')}(docstatus={cint(r.get('docstatus'))})" for r in active_si_refs
		)
		raise Stage3PermanentError(
			"CONSOLIDATION_CONFLICT",
			f"POS Invoice {pos_invoice_name!r} has empty consolidated_invoice but is already referenced "
			f"by active Sales Invoice(s): {conflict_desc}.",
		)

	# Linked return prerequisite: original POS Invoice must already be consolidated (PROCESSED)
	if cint(pos_inv.get("is_return")) == 1:
		orig_name = (pos_inv.get("return_against") or "").strip()
		if orig_name:
			orig_row = frappe.db.get_value(
				"POS Invoice",
				orig_name,
				["name", "docstatus", "status", "consolidated_invoice"],
				as_dict=True,
			)
			if not orig_row or cint(orig_row.get("docstatus")) == 0:
				raise Stage3RetryableDependencyError(
					f"Linked return POS Invoice {pos_invoice_name!r} awaits original POS Invoice {orig_name!r}.",
					depends_on_doctype="POS Invoice",
					depends_on_name=orig_name,
					required_stage="PROCESSED",
				)
			if cint(orig_row.get("docstatus")) == 2:
				raise Stage3PermanentError(
					"RETURN_ORIGINAL_CANCELLED",
					f"Linked return POS Invoice {pos_invoice_name!r} references Cancelled original {orig_name!r}.",
				)
			orig_si = (orig_row.get("consolidated_invoice") or "").strip()
			if not orig_si:
				raise Stage3RetryableDependencyError(
					f"Original POS Invoice {orig_name!r} is not yet consolidated; deferring return {pos_invoice_name!r}.",
					depends_on_doctype="POS Invoice",
					depends_on_name=orig_name,
					required_stage="PROCESSED",
				)
			if (orig_row.get("status") or "").strip() != "Consolidated":
				orig_si_docstatus = frappe.db.get_value("Sales Invoice", orig_si, "docstatus")
				if orig_si_docstatus is None or cint(orig_si_docstatus) != 1:
					raise Stage3PermanentError(
						"CONSOLIDATION_INCONSISTENT",
						f"Original POS Invoice {orig_name!r} references consolidated_invoice={orig_si!r} "
						f"with invalid docstatus={orig_si_docstatus!r}.",
					)
				# Self-heal drifted status (e.g. overwritten to 'Credit Note Issued' by ERPNext
				# v15.123+ update_status_of_return_against under concurrent Stage 2/Stage 3) so
				# POSInvoiceMergeLog.validate_pos_invoice_status() recognizes it as Consolidated.
				frappe.db.set_value(
					"POS Invoice",
					orig_name,
					"status",
					"Consolidated",
					update_modified=False,
				)
				frappe.clear_document_cache("POS Invoice", orig_name)

	# Accounting B1: replay exact branch posting_date / posting_time onto POS Invoice Merge Log
	replay_date = inbox_row.get("merge_log_posting_date") or pos_inv.get("posting_date")
	replay_time = inbox_row.get("merge_log_posting_time") or pos_inv.get("posting_time")
	target_owner = (inbox_row.get("owner_user") or "").strip() or (pos_inv.get("owner") or None)

	with _stage3_erpnext_sync_context():
		cons_res = consolidate_single_pos_invoice_in_tx(
			pos_invoice_name,
			posting_date=replay_date,
			posting_time=replay_time,
			owner=target_owner,
			preserve_owner=True,
			suppress_notifications=True,
			suppress_notify_update=True,
		)

	if not (cons_res.consolidated_invoice or "").strip():
		raise Stage3PermanentError(
			"CONSOLIDATION_INCONSISTENT",
			f"Consolidation of POS Invoice {pos_invoice_name!r} returned empty consolidated_invoice.",
		)

	mode = "ALREADY_CONSOLIDATED" if cons_res.already_consolidated else "CONSOLIDATED"
	return pos_invoice_name, cons_res, mode


def _best_effort_release_group_after_fencing_loss(
	group_key: str,
	*,
	worker_id: str,
	claim_token: str,
	current_event_id: str,
	expected_group_fence_version: int,
) -> bool:
	"""Safely release L5 if still owned by this worker after an L3-side ``FencingLostError``."""
	try:
		return release_stage3_group_if_still_owned(
			group_key,
			worker_id=worker_id,
			claim_token=claim_token,
			current_event_id=current_event_id,
			expected_group_fence_version=expected_group_fence_version,
		)
	except Exception as rel_exc:
		frappe.logger("jk_sync").warning(
			"Stage 3 guarded L5 release after FencingLostError failed for lane=%s event=%s: %s",
			group_key,
			current_event_id,
			rel_exc,
		)
		return False


def process_claimed_stage3_event(
	group_key: str,
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_group_fence_version: int,
	expected_event_fence_version: int,
	now: datetime | None = None,
	clock: Callable[[], datetime] | None = None,
	auto_defer_missing_dependencies: bool = True,
	release_group_on_l3_fencing_loss: bool = True,
) -> Stage3ProcessResult:
	"""Execute fenced Stage 3 1:1 POS Invoice consolidation for one already-claimed lane & event.

	- **Phase A**: Runs ``evaluate_claimed_stage3_dependencies()`` if L8 edges exist.
	- **Phase B**: Single atomic ``strict_sync_transaction``:
	  ``L5 -> L3 -> L6 (1:1 consolidation or idempotent reconciliation) ->
	  L3/L5 dual-fenced completion (fresh commit_ts) -> L7 -> L8 -> L9 (PROCESSED anchor)``.
	- On ``Stage3RetryableDependencyError`` with ``auto_defer_missing_dependencies=True``,
	  rolls back Phase B and durably registers the missing ``STAGE3`` edge in L8 via
	  ``register_missing_stage3_dependency_and_defer()``.
	- On ``FencingLostError``, rolls back Phase B 100%, optionally invokes guarded L5 release
	  (``release_stage3_group_if_still_owned()``) so concurrent L10 ``BLOCK`` does not leave
	  the lane locked until lease expiry, and re-raises ``FencingLostError``.
	"""
	# Boundary 1: Phase A dependency gate
	phase_a_ts = _sample_stage3_timestamp(now, clock)
	try:
		gate_res = _run_stage3_dependency_gate_if_needed(
			group_key,
			event_id,
			worker_id=worker_id,
			claim_token=claim_token,
			expected_group_fence_version=expected_group_fence_version,
			expected_event_fence_version=expected_event_fence_version,
			now=phase_a_ts,
		)
	except FencingLostError:
		if release_group_on_l3_fencing_loss:
			_best_effort_release_group_after_fencing_loss(
				group_key,
				worker_id=worker_id,
				claim_token=claim_token,
				current_event_id=event_id,
				expected_group_fence_version=expected_group_fence_version,
			)
		raise

	if gate_res is not None:
		return gate_res

	# Phase B: Atomic 1:1 consolidation + dual-fenced completion + L7/L8/L9 PROCESSED satisfaction
	frappe.db.rollback()
	try:
		with strict_sync_transaction(
			timeout_profile=STAGE3_TIMEOUTS,
			forbid_inner_commit=True,
		):
			# Boundary 2: Phase B entry — L5 -> L3 dual ownership, fence, and lease verification
			phase_b_start_ts = _sample_stage3_timestamp(now, clock)
			_g_row, inbox_row = lock_and_verify_stage3_claim_in_tx(
				group_key,
				event_id,
				worker_id=worker_id,
				claim_token=claim_token,
				expected_group_fence_version=expected_group_fence_version,
				expected_event_fence_version=expected_event_fence_version,
				now=phase_b_start_ts,
			)
			branch_id = str(inbox_row["branch_id"])

			# L6: validate POS Invoice & execute 1:1 consolidation (or idempotent reconciliation)
			pos_invoice_name, cons_res, reconciliation_mode = _validate_and_consolidate_pos_invoice_in_tx(
				inbox_row,
				group_key,
			)

			# Boundary 3: Post-consolidation fresh timestamp for pre-commit dual-fenced completion
			commit_ts = _sample_stage3_timestamp(now, clock)
			new_gf, new_ef = fenced_update_stage3_claim_in_tx(
				group_key,
				event_id,
				worker_id=worker_id,
				claim_token=claim_token,
				expected_group_fence_version=expected_group_fence_version,
				expected_event_fence_version=expected_event_fence_version,
				event_updates={
					"status": "PROCESSED",
					"consolidated_sales_invoice": cons_res.consolidated_invoice,
					"processed_at": commit_ts,
					"next_retry_at": None,
					"failed_stage": None,
					"unmet_stage3_deps": 0,
				},
				release_group=True,
				clear_event_lease_fields=True,
				now=commit_ts,
			)

			# L7 -> L8 -> L9: satisfy PROCESSED anchor (unblocks linked returns & POS Closing Entries)
			sat_res = satisfy_anchor_in_tx(
				"POS Invoice",
				pos_invoice_name,
				branch_id=branch_id,
				stage="PROCESSED",
				now=commit_ts,
			)

			# L11: durable status change for Cloud-to-Branch feedback
			from jk_sync.sync.status_feed import append_status_changes_in_tx

			append_status_changes_in_tx(
				[
					{
						"branch_id": branch_id,
						"event_id": event_id,
						"prev_status": "STAGE3_PROCESSING",
						"status": "PROCESSED",
						"remote_doctype": "POS Invoice",
						"remote_docname": pos_invoice_name,
						"consolidated_sales_invoice": cons_res.consolidated_invoice,
						"changed_at": commit_ts,
					}
				],
				now=commit_ts,
			)

		return Stage3ProcessResult(
			event_id=event_id,
			group_key=group_key,
			outcome="COMPLETED",
			pos_invoice=pos_invoice_name,
			consolidated_sales_invoice=cons_res.consolidated_invoice,
			merge_log=cons_res.merge_log,
			new_inbox_status="PROCESSED",
			new_group_status="IDLE",
			new_group_fence_version=new_gf,
			new_event_fence_version=new_ef,
			reconciliation_mode=reconciliation_mode,
			anchor_satisfied=sat_res.doc_key,
			enqueued_recompute_events=sat_res.enqueued_recompute_events,
			retryable=False,
		)

	except Stage3RetryableDependencyError as dep_exc:
		if auto_defer_missing_dependencies and dep_exc.depends_on_doctype and dep_exc.depends_on_name:
			# Boundary 4: Fresh timestamp before runtime dependency registration & deferral
			defer_ts = _sample_stage3_timestamp(now, clock)
			defer_res = register_missing_stage3_dependency_and_defer(
				group_key,
				event_id,
				worker_id=worker_id,
				claim_token=claim_token,
				expected_group_fence_version=expected_group_fence_version,
				expected_event_fence_version=expected_event_fence_version,
				depends_on_doctype=dep_exc.depends_on_doctype,
				depends_on_name=dep_exc.depends_on_name,
				required_stage=dep_exc.required_stage,
				now=defer_ts,
			)
			return Stage3ProcessResult(
				event_id=event_id,
				group_key=group_key,
				outcome="BLOCKED" if defer_res.outcome == "BLOCKED_PERMANENT" else "DEFERRED",
				pos_invoice=None,
				consolidated_sales_invoice=None,
				merge_log=None,
				new_inbox_status=defer_res.new_inbox_status,
				new_group_status=defer_res.new_group_status,
				new_group_fence_version=defer_res.new_group_fence_version,
				new_event_fence_version=defer_res.new_event_fence_version,
				reconciliation_mode=None,
				retryable=(defer_res.outcome != "BLOCKED_PERMANENT"),
			)
		raise

	except FencingLostError:
		if release_group_on_l3_fencing_loss:
			_best_effort_release_group_after_fencing_loss(
				group_key,
				worker_id=worker_id,
				claim_token=claim_token,
				current_event_id=event_id,
				expected_group_fence_version=expected_group_fence_version,
			)
		raise


def reconcile_stage3_unknown_commit(
	group_key: str,
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_group_fence_version: int,
	expected_event_fence_version: int,
	now: datetime | None = None,
) -> Stage3ProcessResult | None:
	"""Reconcile an unknown commit outcome (e.g., connection dropped at Phase B ``COMMIT``).

	Opens a fresh snapshot on ``development.localhost`` / Cloud MariaDB and determines whether:
	1. **Phase B actually committed**: ``L3.status == 'PROCESSED'`` and ``consolidated_sales_invoice``
	   is populated -> returns ``Stage3ProcessResult(outcome='COMPLETED',
	   reconciliation_mode='UNKNOWN_COMMIT_RECONCILED', ...)``.
	2. **Phase B rolled back and our claim is still valid**: ``L3`` is still ``STAGE3_PROCESSING``
	   and ``L5`` is still ``LOCKED`` with matching ownership, fences, and unexpired lease ->
	   returns ``None`` (caller knows the commit rolled back cleanly and may safely retry/fail).
	3. **Ownership/fencing was lost** (expired, recovered, or L10 ``BLOCKED_BY_DEPENDENCY``):
	   performs guarded L5 release if still owned and raises ``FencingLostError``.
	"""
	check_now = now or frappe.utils.now_datetime()

	# Ensure a live connection and fresh snapshot
	if not getattr(frappe.db, "_conn", None) or not getattr(frappe.db._conn, "open", False):
		frappe.db.connect()
	else:
		frappe.db.rollback()

	e_rows = frappe.db.sql(
		"""
		SELECT
			`name`,
			`status`,
			`source_docname`,
			`consolidated_sales_invoice`,
			`locked_by`,
			`claim_token`,
			`lease_expires_at`,
			`fence_version`
		FROM `tabBranch Sync Inbox`
		WHERE `name` = %s
		LIMIT 1
		""",
		(event_id,),
		as_dict=True,
	)
	if not e_rows:
		raise FencingLostError(1, 0, context=f"stage3_unknown_commit_event_missing:{event_id}")
	e_row = e_rows[0]

	g_rows = frappe.db.sql(
		"""
		SELECT
			`group_key`,
			`status`,
			`locked_by`,
			`claim_token`,
			`current_event_id`,
			`lease_expires_at`,
			`fence_version`
		FROM `jk_sync_stage3_group`
		WHERE `group_key` = %s
		LIMIT 1
		""",
		(group_key,),
		as_dict=True,
	)
	g_row = g_rows[0] if g_rows else None
	frappe.db.rollback()

	# Case 1: Phase B actually committed!
	if e_row.get("status") == "PROCESSED" and (e_row.get("consolidated_sales_invoice") or "").strip():
		pos_inv_name = (e_row.get("source_docname") or "").strip() or None
		ml_name = _find_submitted_merge_log_for_pos_invoice(pos_inv_name) if pos_inv_name else None
		return Stage3ProcessResult(
			event_id=event_id,
			group_key=group_key,
			outcome="COMPLETED",
			pos_invoice=pos_inv_name,
			consolidated_sales_invoice=str(e_row["consolidated_sales_invoice"]).strip(),
			merge_log=ml_name,
			new_inbox_status="PROCESSED",
			new_group_status=str(g_row["status"]) if g_row else "IDLE",
			new_group_fence_version=int(g_row["fence_version"]) if g_row else int(expected_group_fence_version) + 1,
			new_event_fence_version=int(e_row["fence_version"]),
			reconciliation_mode="UNKNOWN_COMMIT_RECONCILED",
			anchor_satisfied=f"POS Invoice::{pos_inv_name}" if pos_inv_name else None,
			enqueued_recompute_events=(),
			retryable=False,
		)

	# Case 2: Phase B rolled back and our dual claim is still intact & unexpired
	e_exp = e_row.get("lease_expires_at")
	g_exp = g_row.get("lease_expires_at") if g_row else None
	still_owned = (
		g_row is not None
		and g_row.get("status") == "LOCKED"
		and g_row.get("locked_by") == worker_id
		and g_row.get("claim_token") == claim_token
		and g_row.get("current_event_id") == event_id
		and int(g_row.get("fence_version") or 0) == int(expected_group_fence_version)
		and g_exp is not None
		and g_exp > check_now
		and e_row.get("status") == "STAGE3_PROCESSING"
		and e_row.get("locked_by") == worker_id
		and e_row.get("claim_token") == claim_token
		and int(e_row.get("fence_version") or 0) == int(expected_event_fence_version)
		and e_exp is not None
		and e_exp > check_now
	)
	if still_owned:
		return None

	# Case 3: Ownership/fencing was lost (e.g., L10 BLOCK or lease expiry/reclaim)
	_best_effort_release_group_after_fencing_loss(
		group_key,
		worker_id=worker_id,
		claim_token=claim_token,
		current_event_id=event_id,
		expected_group_fence_version=expected_group_fence_version,
	)
	raise FencingLostError(
		1,
		0,
		context=f"stage3_unknown_commit_fencing_lost:{group_key}:{event_id}:status={e_row.get('status')}",
	)
