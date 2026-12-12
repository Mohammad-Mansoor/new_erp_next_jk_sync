"""Phase 2.2 (Step 4) — Fenced Stage 2 ERPNext Document Processing.

Processes a single already-claimed Stage 2 Inbox event for the four supported POS DocTypes:
1. ``POS Opening Entry`` (``event_type == "POS Opening"``) -> ``PROCESSED``
2. ``POS Invoice`` (``event_type == "POS Invoice"``) -> ``STAGE2_DONE`` (or ``PROCESSED`` only when
   reconciling an already-consolidated legacy submitted invoice)
3. ``POS Exchange`` (``event_type == "POS Exchange"``) -> ``PROCESSED``
4. ``POS Closing Entry`` (``event_type == "POS Closing"``) -> ``PROCESSED``

Design guarantees:
- Strictly reuses Steps 1-3 (``lock_and_verify_claimed_event_in_tx``,
  ``evaluate_claimed_event_dependencies_in_tx``, ``register_missing_dependency_and_defer``,
  ``complete_claimed_event_and_satisfy_anchor_in_tx``) and Phase 1D
  (``validate_pos_single_warehouse``) without modifying Steps 1-3 logic or running migrations.
- Enforces strict global lock hierarchy with zero ``L7 -> L6`` inversion:
  - Phase A (Dependency Gate, only when L8 rows or unmet counters exist): ``L3 -> L7 -> L8 [-> L10]``
  - Phase B (ERPNext Execution + Fenced Completion + Anchor Satisfaction):
    ``L3 -> L6 (ERPNext doc) -> L3 (already locked, fenced update) -> L7 -> L8 -> L9``
  all inside ``strict_sync_transaction(timeout_profile=STAGE2_TIMEOUTS, forbid_inner_commit=True)``.
- Runs ERPNext document lifecycle hooks with ``frappe.flags.is_syncing = True`` and
  ``frappe.flags.skip_pos_auto_consolidation = True`` while preserving standard ERPNext
  validations and Phase 1D pre-submission single-warehouse validation.
- Safely reconciles existing drafts, duplicate submitted docs, and legacy anchor-less submitted
  docs after verifying DocType, docname, branch ownership, lifecycle status, and business payload
  consistency; rejects conflicts without silently creating or satisfying anchors.
"""

from __future__ import annotations

import copy
import json
import types
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Iterator

import frappe
from frappe.utils import cint, flt, getdate, get_datetime

from jk_sync.db.tx import STAGE2_TIMEOUTS, FencingLostError, strict_sync_transaction
from jk_sync.handlers.pos_invoice import resolve_canonical_customer
from jk_sync.sync.dependencies import (
	complete_claimed_event_and_satisfy_anchor_in_tx,
	evaluate_claimed_event_dependencies_in_tx,
	make_anchor_doc_key,
	register_missing_dependency_and_defer,
)
from jk_sync.sync.stage2 import lock_and_verify_claimed_event_in_tx
from jk_sync.sync.validators import (
	MultiWarehouseNotAllowedError,
	WarehouseValidationError,
	validate_pos_single_warehouse,
)

EVENT_TYPE_TO_DOCTYPE: dict[str, str] = {
	"Customer": "Customer",
	"POS Opening": "POS Opening Entry",
	"POS Invoice": "POS Invoice",
	"POS Exchange": "POS Exchange",
	"POS Closing": "POS Closing Entry",
}

SUPPORTED_STAGE2_EVENT_TYPES = frozenset(EVENT_TYPE_TO_DOCTYPE.keys())

# Standard Frappe metadata fields stripped from incoming branch snapshots before fresh insert
_TOP_LEVEL_STRIP_FIELDS = frozenset(
	{
		"modified",
		"modified_by",
		"creation",
		"idx",
		"amended_from",
		"_user_tags",
		"_comments",
		"_assign",
		"_liked_by",
		"__islocal",
		"__unsaved",
	}
)

_CHILD_STRIP_FIELDS = frozenset(
	{
		"modified",
		"modified_by",
		"creation",
		"parent",
		"parenttype",
		"parentfield",
		"__islocal",
		"__unsaved",
	}
)


class Stage2ProcessingError(Exception):
	"""Base exception for Stage 2 ERPNext document processing failures."""

	def __init__(self, error_code: str, message: str) -> None:
		self.error_code = error_code
		self.message = message
		super().__init__(f"[{error_code}] {message}")


class Stage2PermanentError(Stage2ProcessingError):
	"""Permanent validation/structural error (do not silently accept or retry blindly)."""


class Stage2DocumentConflictError(Stage2PermanentError):
	"""Existing ERPNext document conflicts with the incoming event's identity, branch, or payload."""


class Stage2RetryableError(Stage2ProcessingError):
	"""Transient / retryable error during Stage 2 document processing."""


class Stage2RetryableDependencyError(Stage2RetryableError):
	"""Raised when a required upstream ERPNext document is missing, still draft, or unconsolidated."""

	def __init__(
		self,
		message: str,
		*,
		depends_on_doctype: str | None = None,
		depends_on_name: str | None = None,
		required_stage: str = "STAGE2",
		applies_to_stage: str = "STAGE2",
	) -> None:
		self.depends_on_doctype = depends_on_doctype
		self.depends_on_name = depends_on_name
		self.required_stage = required_stage
		self.applies_to_stage = applies_to_stage
		super().__init__("MISSING_DEPENDENCY", message)


@dataclass(frozen=True)
class Stage2ProcessResult:
	"""Structured outcome of processing one claimed Stage 2 Inbox event."""

	event_id: str
	outcome: str  # "COMPLETED" | "DEFERRED" | "BLOCKED"
	remote_doctype: str | None
	remote_docname: str | None
	new_inbox_status: str
	new_fence_version: int
	reconciliation_mode: str | None  # "CREATED" | "SUBMITTED_EXISTING_DRAFT" | "IDEMPOTENT_SUBMITTED" | "LEGACY_RECONCILED"
	authoritative_warehouse: str | None = None
	stage3_group_key: str | None = None
	warehouses_verified: int = 0
	consolidated_sales_invoice: str | None = None
	anchor_satisfied: str | None = None
	enqueued_recompute_events: tuple[str, ...] = ()
	missing_dependency: tuple[str, str, str] | None = None
	retryable: bool = False


@dataclass(frozen=True)
class _ParsedDocPayload:
	event_type: str
	doctype: str
	docname: str
	branch_id: str
	owner_user: str
	doc_dict: dict[str, Any]
	superseded_closing_entries: tuple[str, ...] = ()


@dataclass(frozen=True)
class _DocExecutionOutcome:
	doctype: str
	docname: str
	target_inbox_status: str  # "STAGE2_DONE" | "PROCESSED"
	reconciliation_mode: str
	authoritative_warehouse: str | None = None
	stage3_group_key: str | None = None
	warehouses_verified: int = 0
	consolidated_sales_invoice: str | None = None


@contextmanager
def _stage2_erpnext_sync_context() -> Iterator[None]:
	"""Activate Stage 2 ERPNext synchronization flags cleanly and restore on exit.

	- ``is_syncing = True``: suppresses branch autoname rewrites, Outbox re-enqueue hooks, and
	  realtime desk notifications while keeping Phase 1D warehouse validation active.
	- ``skip_pos_auto_consolidation = True``: suppresses real-time local POS consolidation so
	  Stage 3 exclusively owns 1:1 consolidation on Cloud.
	- Runs ERPNext document calls under ``Administrator`` so internal ``frappe.get_list`` checks
	  (e.g., ``POSInvoice.validate_pos_opening_entry()``) are never blocked by restricted cashier
	  roles, while explicitly preserving ``doc.owner = owner_user`` in the same transaction.
	"""
	prev_is_syncing = getattr(frappe.flags, "is_syncing", False)
	prev_skip_auto_cons = getattr(frappe.flags, "skip_pos_auto_consolidation", False)
	prev_user = getattr(frappe.session, "user", "Administrator")

	frappe.flags.is_syncing = True
	frappe.flags.skip_pos_auto_consolidation = True
	frappe.set_user("Administrator")
	try:
		yield
	finally:
		frappe.flags.is_syncing = prev_is_syncing
		frappe.flags.skip_pos_auto_consolidation = prev_skip_auto_cons
		frappe.set_user(prev_user)


def _validate_and_parse_event_payload(inbox_row: dict[str, Any]) -> _ParsedDocPayload:
	"""Validate event identity, branch ownership, DocType, docname, and JSON payload structure."""
	event_type = (inbox_row.get("event_type") or "").strip()
	if event_type not in SUPPORTED_STAGE2_EVENT_TYPES:
		raise Stage2PermanentError(
			"UNSUPPORTED_EVENT_TYPE",
			f"Stage 2 does not support event_type '{event_type}'.",
		)

	expected_doctype = EVENT_TYPE_TO_DOCTYPE[event_type]
	branch_id = (inbox_row.get("branch_id") or "").strip()
	if not branch_id:
		raise Stage2PermanentError("MISSING_BRANCH_ID", "Inbox event is missing branch_id.")

	owner_user = (inbox_row.get("owner_user") or "").strip()
	if not owner_user:
		raise Stage2PermanentError("MISSING_OWNER", "Inbox event is missing owner_user.")

	if owner_user == "Administrator":
		raise Stage2PermanentError(
			"UNAUTHORIZED_USER",
			"User 'Administrator' is not permitted to own synced branch documents.",
		)

	user_info = frappe.db.get_value("User", owner_user, ["name", "branch_id", "enabled"], as_dict=True)
	if not user_info:
		raise Stage2PermanentError("UNAUTHORIZED_USER", f"User '{owner_user}' does not exist.")
	if cint(user_info.get("enabled")) != 1:
		raise Stage2PermanentError("USER_DISABLED", f"User '{owner_user}' is disabled.")
	if user_info.get("branch_id") != branch_id:
		raise Stage2PermanentError(
			"UNAUTHORIZED_USER",
			f"User '{owner_user}' belongs to branch '{user_info.get('branch_id')}', not '{branch_id}'.",
		)

	raw_payload = inbox_row.get("payload")
	if isinstance(raw_payload, str):
		try:
			payload_dict = json.loads(raw_payload)
		except Exception as exc:
			raise Stage2PermanentError("INVALID_PAYLOAD", f"Inbox payload is not valid JSON: {exc}") from exc
	elif isinstance(raw_payload, dict):
		payload_dict = raw_payload
	else:
		raise Stage2PermanentError("INVALID_PAYLOAD", "Inbox payload is empty or non-JSON.")

	if not isinstance(payload_dict, dict):
		raise Stage2PermanentError("INVALID_PAYLOAD", "Inbox payload must decode to a JSON object.")

	doc_dict = payload_dict.get("doc")
	if not isinstance(doc_dict, dict) or not doc_dict:
		raise Stage2PermanentError("INVALID_PAYLOAD", "Inbox payload missing non-empty 'doc' object.")

	doc_copy = copy.deepcopy(doc_dict)

	source_doctype = (inbox_row.get("source_doctype") or "").strip()
	doc_doctype = (doc_copy.get("doctype") or "").strip()
	if source_doctype and source_doctype != expected_doctype:
		raise Stage2PermanentError(
			"DOCTYPE_MISMATCH",
			f"source_doctype '{source_doctype}' does not match event_type '{event_type}' ({expected_doctype}).",
		)
	if doc_doctype and doc_doctype != expected_doctype:
		raise Stage2PermanentError(
			"DOCTYPE_MISMATCH",
			f"payload.doc.doctype '{doc_doctype}' does not match expected '{expected_doctype}'.",
		)
	doc_copy["doctype"] = expected_doctype

	source_docname = (inbox_row.get("source_docname") or "").strip()
	doc_name = (doc_copy.get("name") or "").strip()
	if source_docname and doc_name and source_docname != doc_name:
		raise Stage2PermanentError(
			"DOCNAME_MISMATCH",
			f"source_docname '{source_docname}' != payload.doc.name '{doc_name}'.",
		)
	resolved_name = doc_name or source_docname
	if not resolved_name:
		raise Stage2PermanentError("MISSING_DOCNAME", "Event payload is missing required document name.")
	doc_copy["name"] = resolved_name

	# Reject explicit cross-branch payload contamination
	payload_branch = doc_copy.get("branch_id")
	if isinstance(payload_branch, str) and payload_branch.strip() and payload_branch.strip() != branch_id:
		raise Stage2PermanentError(
			"BRANCH_MISMATCH",
			f"payload.doc.branch_id '{payload_branch}' does not match Inbox branch_id '{branch_id}'.",
		)

	superseded_list: list[str] = []
	if event_type == "POS Closing":
		raw_superseded = payload_dict.get("superseded_closing_entries")
		if isinstance(raw_superseded, list):
			for item in raw_superseded:
				if isinstance(item, str):
					cleaned = item.strip()
					if cleaned and cleaned != resolved_name and cleaned not in superseded_list:
						superseded_list.append(cleaned)
		amended_ref = doc_copy.get("amended_from")
		if isinstance(amended_ref, str):
			cleaned_amended = amended_ref.strip()
			if cleaned_amended and cleaned_amended != resolved_name and cleaned_amended not in superseded_list:
				superseded_list.append(cleaned_amended)

	return _ParsedDocPayload(
		event_type=event_type,
		doctype=expected_doctype,
		docname=resolved_name,
		branch_id=branch_id,
		owner_user=owner_user,
		doc_dict=doc_copy,
		superseded_closing_entries=tuple(superseded_list),
	)


def _prepare_doc_dict_for_insert(parsed: _ParsedDocPayload) -> tuple[dict[str, Any], bool]:
	"""Sanitize branch document dict for clean Cloud Draft insertion without bypassing validations.

	Returns ``(sanitized_dict, set_child_names)``.
	"""
	d = copy.deepcopy(parsed.doc_dict)
	for field in _TOP_LEVEL_STRIP_FIELDS:
		d.pop(field, None)

	d["doctype"] = parsed.doctype
	d["name"] = parsed.docname
	d["docstatus"] = 0
	d["owner"] = parsed.owner_user

	if parsed.doctype == "POS Invoice":
		# Cloud Stage 3 will generate Cloud's own consolidated Sales Invoice; never link a branch SI name
		d["consolidated_invoice"] = None
		# Preserve branch's exact posting_date / posting_time (Accounting B1)
		if d.get("posting_date"):
			d["set_posting_time"] = 1
		# Reset submitted status strings to Draft before fresh insert
		if d.get("status") in ("Consolidated", "Paid", "Return", "Credit Note Issued", "Submitted"):
			d["status"] = "Draft"
	elif parsed.doctype == "POS Opening Entry":
		d["pos_closing_entry"] = None
		d["status"] = "Draft"
	elif parsed.doctype == "POS Closing Entry":
		d["status"] = "Draft"
		d["error_message"] = ""

	# Sanitize child tables and determine whether all child rows carry explicit unique names
	meta = frappe.get_meta(parsed.doctype)
	table_fields = [df.fieldname for df in meta.get_table_fields()]
	has_any_child = False
	all_children_named = True

	for tf in table_fields:
		rows = d.get(tf)
		if not isinstance(rows, list):
			continue
		for row in rows:
			if not isinstance(row, dict):
				continue
			has_any_child = True
			for cf in _CHILD_STRIP_FIELDS:
				row.pop(cf, None)
			row["docstatus"] = 0
			row["owner"] = parsed.owner_user
			if not (isinstance(row.get("name"), str) and row["name"].strip()):
				all_children_named = False
			if parsed.doctype == "POS Closing Entry" and tf == "pos_transactions":
				# Clear any branch-side transient fields if present
				pass

	# Preserve child row names (needed for Product Bundle packed_items.parent_detail_docname)
	# only when every child row already has a non-empty name and none collide in Cloud DB.
	set_child_names = True
	if has_any_child and all_children_named:
		collision = False
		for tf in table_fields:
			rows = d.get(tf)
			if not isinstance(rows, list) or not rows:
				continue
			child_dt = meta.get_field(tf).options
			names = [r["name"] for r in rows if isinstance(r, dict) and r.get("name")]
			if len(names) != len(set(names)):
				collision = True
				break
			if names and frappe.db.sql(f"SELECT 1 FROM `tab{child_dt}` WHERE `name` IN %s LIMIT 1", (tuple(names),)):
				collision = True
				break
		set_child_names = collision

	return d, set_child_names


def _stamp_owner_in_tx(doctype: str, docname: str, owner_user: str) -> None:
	"""Ensure persisted document owner matches the branch cashier inside the current transaction."""
	if not owner_user:
		return
	current_owner = frappe.db.get_value(doctype, docname, "owner")
	if current_owner != owner_user:
		frappe.db.sql(
			f"UPDATE `tab{doctype}` SET `owner` = %s WHERE `name` = %s",
			(owner_user, docname),
		)
		frappe.clear_document_cache(doctype, docname)


def _validate_pos_profile_and_warehouse(pos_profile: str, company: str) -> str | None:
	"""Validate POS Profile existence, active status, company match, and configured warehouse."""
	if not pos_profile:
		raise Stage2PermanentError("MISSING_POS_PROFILE", "Document is missing required pos_profile.")

	prof = frappe.db.get_value(
		"POS Profile",
		pos_profile,
		["name", "company", "warehouse", "disabled"],
		as_dict=True,
	)
	if not prof:
		raise Stage2PermanentError("INVALID_POS_PROFILE", f"POS Profile '{pos_profile}' does not exist.")
	if cint(prof.get("disabled")):
		raise Stage2PermanentError("INVALID_POS_PROFILE", f"POS Profile '{pos_profile}' is disabled.")
	if company and prof.get("company") != company:
		raise Stage2PermanentError(
			"INVALID_POS_PROFILE",
			f"POS Profile '{pos_profile}' belongs to company '{prof.get('company')}', not '{company}'.",
		)

	wh = (prof.get("warehouse") or "").strip() or None
	if wh:
		wh_company = frappe.db.get_value("Warehouse", wh, "company")
		if not wh_company:
			raise Stage2PermanentError("INVALID_WAREHOUSE", f"POS Profile warehouse '{wh}' does not exist.")
		if company and wh_company != company:
			raise Stage2PermanentError(
				"INVALID_WAREHOUSE",
				f"POS Profile warehouse '{wh}' belongs to company '{wh_company}', not '{company}'.",
			)
	return wh


def _verify_existing_document_consistency(
	parsed: _ParsedDocPayload,
	existing_doc: Any,
) -> None:
	"""Verify an existing Cloud ERPNext document matches the incoming event's identity & payload.

	Raises ``Stage2DocumentConflictError`` on any DocType, branch ownership, lifecycle (cancelled),
	or business-field conflict so duplicate/legacy reconciliation NEVER accepts a mismatched record.
	"""
	if existing_doc.doctype != parsed.doctype or existing_doc.name != parsed.docname:
		raise Stage2DocumentConflictError(
			"IDENTITY_CONFLICT",
			f"Existing document ({existing_doc.doctype}/{existing_doc.name}) does not match "
			f"incoming ({parsed.doctype}/{parsed.docname}).",
		)

	if cint(existing_doc.docstatus) == 2:
		raise Stage2DocumentConflictError(
			"EXISTING_DOCUMENT_CANCELLED",
			f"{parsed.doctype} '{parsed.docname}' already exists in Cancelled state (docstatus=2).",
		)

	inc = parsed.doc_dict

	# Branch ownership check via document owner's User.branch_id
	existing_owner = (existing_doc.get("owner") or "").strip()
	if existing_owner and existing_owner != "Administrator":
		existing_owner_branch = frappe.db.get_value("User", existing_owner, "branch_id")
		if existing_owner_branch and existing_owner_branch != parsed.branch_id:
			raise Stage2DocumentConflictError(
				"BRANCH_OWNERSHIP_CONFLICT",
				f"Existing {parsed.doctype} '{parsed.docname}' is owned by user '{existing_owner}' "
				f"(branch '{existing_owner_branch}'), conflicting with branch '{parsed.branch_id}'.",
			)

	# Common header checks
	if inc.get("company") and existing_doc.get("company") != inc.get("company"):
		raise Stage2DocumentConflictError(
			"PAYLOAD_CONFLICT",
			f"Company mismatch on {parsed.doctype} '{parsed.docname}': "
			f"existing '{existing_doc.get('company')}' != incoming '{inc.get('company')}'.",
		)
	if inc.get("pos_profile") and existing_doc.get("pos_profile") != inc.get("pos_profile"):
		raise Stage2DocumentConflictError(
			"PAYLOAD_CONFLICT",
			f"POS Profile mismatch on {parsed.doctype} '{parsed.docname}': "
			f"existing '{existing_doc.get('pos_profile')}' != incoming '{inc.get('pos_profile')}'.",
		)

	if parsed.doctype == "POS Opening Entry":
		if inc.get("user") and existing_doc.get("user") != inc.get("user"):
			raise Stage2DocumentConflictError(
				"PAYLOAD_CONFLICT",
				f"POS Opening Entry '{parsed.docname}' user mismatch: "
				f"existing '{existing_doc.get('user')}' != incoming '{inc.get('user')}'.",
			)
		inc_bal = inc.get("balance_details")
		if isinstance(inc_bal, list) and inc_bal:
			existing_sig = sorted(
				(str(r.mode_of_payment or ""), round(flt(r.opening_amount), 2))
				for r in (existing_doc.get("balance_details") or [])
			)
			incoming_sig = sorted(
				(str(r.get("mode_of_payment") or ""), round(flt(r.get("opening_amount")), 2))
				for r in inc_bal
				if isinstance(r, dict)
			)
			if existing_sig != incoming_sig:
				raise Stage2DocumentConflictError(
					"PAYLOAD_CONFLICT",
					f"POS Opening Entry '{parsed.docname}' balance_details conflict.",
				)

	elif parsed.doctype == "POS Invoice":
		if inc.get("customer") and existing_doc.get("customer") != inc.get("customer"):
			raise Stage2DocumentConflictError(
				"PAYLOAD_CONFLICT",
				f"POS Invoice '{parsed.docname}' customer mismatch: "
				f"existing '{existing_doc.get('customer')}' != incoming '{inc.get('customer')}'.",
			)
		if cint(existing_doc.get("is_return")) != cint(inc.get("is_return")):
			raise Stage2DocumentConflictError(
				"PAYLOAD_CONFLICT",
				f"POS Invoice '{parsed.docname}' is_return mismatch.",
			)
		if (existing_doc.get("return_against") or "") != (inc.get("return_against") or ""):
			raise Stage2DocumentConflictError(
				"PAYLOAD_CONFLICT",
				f"POS Invoice '{parsed.docname}' return_against mismatch.",
			)
		if inc.get("posting_date") and getdate(existing_doc.get("posting_date")) != getdate(inc.get("posting_date")):
			raise Stage2DocumentConflictError(
				"PAYLOAD_CONFLICT",
				f"POS Invoice '{parsed.docname}' posting_date mismatch.",
			)
		if inc.get("grand_total") is not None:
			if abs(flt(existing_doc.get("grand_total")) - flt(inc.get("grand_total"))) > 0.01:
				raise Stage2DocumentConflictError(
					"PAYLOAD_CONFLICT",
					f"POS Invoice '{parsed.docname}' grand_total mismatch: "
					f"existing {existing_doc.get('grand_total')} != incoming {inc.get('grand_total')}.",
				)
		inc_items = inc.get("items")
		if isinstance(inc_items, list) and inc_items:
			existing_items_sig = sorted(
				(str(r.item_code or ""), round(flt(r.qty), 4), str(r.warehouse or ""))
				for r in (existing_doc.get("items") or [])
			)
			incoming_items_sig = sorted(
				(str(r.get("item_code") or ""), round(flt(r.get("qty")), 4), str(r.get("warehouse") or ""))
				for r in inc_items
				if isinstance(r, dict)
			)
			# Allow incoming rows where warehouse was omitted and ERPNext defaulted from POS Profile
			if existing_items_sig != incoming_items_sig:
				existing_no_wh = sorted((ic, q) for ic, q, _ in existing_items_sig)
				incoming_no_wh = sorted((ic, q) for ic, q, _ in incoming_items_sig)
				has_explicit_wh_mismatch = any(
					w_in and w_ex != w_in
					for (_, _, w_ex), (_, _, w_in) in zip(existing_items_sig, incoming_items_sig)
				)
				if existing_no_wh != incoming_no_wh or has_explicit_wh_mismatch:
					raise Stage2DocumentConflictError(
						"PAYLOAD_CONFLICT",
						f"POS Invoice '{parsed.docname}' items signature conflict.",
					)

	elif parsed.doctype == "POS Exchange":
		for fld in ("customer", "original_invoice", "return_invoice", "replacement_invoice"):
			if inc.get(fld) is not None and (existing_doc.get(fld) or "") != (inc.get(fld) or ""):
				raise Stage2DocumentConflictError(
					"PAYLOAD_CONFLICT",
					f"POS Exchange '{parsed.docname}' field '{fld}' mismatch: "
					f"existing '{existing_doc.get(fld)}' != incoming '{inc.get(fld)}'.",
				)
		if inc.get("idempotency_key") and existing_doc.get("idempotency_key") != inc.get("idempotency_key"):
			raise Stage2DocumentConflictError(
				"PAYLOAD_CONFLICT",
				f"POS Exchange '{parsed.docname}' idempotency_key mismatch.",
			)
		if inc.get("difference") is not None:
			if abs(flt(existing_doc.get("difference")) - flt(inc.get("difference"))) > 0.01:
				raise Stage2DocumentConflictError(
					"PAYLOAD_CONFLICT",
					f"POS Exchange '{parsed.docname}' difference mismatch.",
				)

	elif parsed.doctype == "POS Closing Entry":
		if inc.get("user") and existing_doc.get("user") != inc.get("user"):
			raise Stage2DocumentConflictError(
				"PAYLOAD_CONFLICT",
				f"POS Closing Entry '{parsed.docname}' user mismatch.",
			)
		if inc.get("pos_opening_entry") and existing_doc.get("pos_opening_entry") != inc.get("pos_opening_entry"):
			raise Stage2DocumentConflictError(
				"PAYLOAD_CONFLICT",
				f"POS Closing Entry '{parsed.docname}' pos_opening_entry mismatch.",
			)
		inc_txns = inc.get("pos_transactions")
		if isinstance(inc_txns, list):
			existing_invs = sorted(str(r.pos_invoice or "") for r in (existing_doc.get("pos_transactions") or []))
			incoming_invs = sorted(
				str(r.get("pos_invoice") or "") for r in inc_txns if isinstance(r, dict)
			)
			if existing_invs != incoming_invs:
				raise Stage2DocumentConflictError(
					"PAYLOAD_CONFLICT",
					f"POS Closing Entry '{parsed.docname}' pos_transactions mismatch.",
				)


def _classify_existing_submitted_mode(doctype: str, docname: str) -> str:
	"""Distinguish idempotent retry (anchor exists) vs legacy reconciliation (no anchor yet)."""
	dk = make_anchor_doc_key(doctype, docname)
	has_anchor = bool(
		frappe.db.sql("SELECT 1 FROM `jk_sync_dep_anchor` WHERE `doc_key` = %s LIMIT 1", (dk,))
	)
	return "IDEMPOTENT_SUBMITTED" if has_anchor else "LEGACY_RECONCILED"


def _process_pos_opening_in_tx(parsed: _ParsedDocPayload) -> _DocExecutionOutcome:
	doc_dict = parsed.doc_dict
	company = (doc_dict.get("company") or "").strip()
	pos_profile = (doc_dict.get("pos_profile") or "").strip()
	user = (doc_dict.get("user") or "").strip()
	if not company or not pos_profile or not user:
		raise Stage2PermanentError(
			"MISSING_REQUIRED_FIELDS",
			"POS Opening Entry requires company, pos_profile, and user.",
		)

	_validate_pos_profile_and_warehouse(pos_profile, company)

	if frappe.db.exists("POS Opening Entry", parsed.docname):
		existing = frappe.get_doc("POS Opening Entry", parsed.docname, for_update=True)
		_verify_existing_document_consistency(parsed, existing)
		if cint(existing.docstatus) == 1:
			return _DocExecutionOutcome(
				doctype="POS Opening Entry",
				docname=existing.name,
				target_inbox_status="PROCESSED",
				reconciliation_mode=_classify_existing_submitted_mode("POS Opening Entry", existing.name),
			)
		# Existing verified Draft -> submit cleanly
		existing.flags.ignore_permissions = True
		_stamp_owner_in_tx("POS Opening Entry", existing.name, parsed.owner_user)
		existing.owner = parsed.owner_user
		existing.submit()
		_stamp_owner_in_tx("POS Opening Entry", existing.name, parsed.owner_user)
		return _DocExecutionOutcome(
			doctype="POS Opening Entry",
			docname=existing.name,
			target_inbox_status="PROCESSED",
			reconciliation_mode="SUBMITTED_EXISTING_DRAFT",
		)

	sanitized, set_child_names = _prepare_doc_dict_for_insert(parsed)
	doc = frappe.get_doc(sanitized)
	doc.insert(set_name=parsed.docname, set_child_names=set_child_names, ignore_permissions=True)
	_stamp_owner_in_tx("POS Opening Entry", doc.name, parsed.owner_user)
	doc.owner = parsed.owner_user
	doc.submit()
	_stamp_owner_in_tx("POS Opening Entry", doc.name, parsed.owner_user)
	return _DocExecutionOutcome(
		doctype="POS Opening Entry",
		docname=doc.name,
		target_inbox_status="PROCESSED",
		reconciliation_mode="CREATED",
	)


def _noop_validate_pos_opening_entry(self: Any, *args: Any, **kwargs: Any) -> None:
	"""Picklable instance-level bypass for delayed POS Invoices backed by a valid Closed shift."""
	return None


def _noop_update_status_of_return_against(self: Any, *args: Any, **kwargs: Any) -> None:
	"""Suppress ERPNext v15.123+ ``POSInvoice.update_status_of_return_against()`` in Stage 2.

	Under concurrent Stage 2 (return submit) and Stage 3 (original consolidation), InnoDB
	``REPEATABLE READ`` causes ``update_status_of_return_against()`` to read a stale snapshot
	of ``return_against`` with ``consolidated_invoice = NULL`` and overwrite ``status`` from
	``Consolidated`` back to ``Credit Note Issued`` (and risks AB-BA lock inversion with Stage 3).
	Stage 3 owns consolidation status transitions on ``POS Invoice`` and the consolidated
	``Sales Invoice``/Credit Note.
	"""
	return None


def _resolve_renamed_item_code_in_tx(item_code: str) -> str:
	"""Resolve an obsolete branch Item code via Cloud Rename Log when the Item was renamed on Cloud."""
	code = (item_code or "").strip()
	if not code or frappe.db.exists("Item", code):
		return code
	if not frappe.db.table_exists("Cloud Rename Log"):
		return code

	current = code
	visited = {current}
	for _ in range(16):
		rows = frappe.db.sql(
			"""
			SELECT `new_name`
			FROM `tabCloud Rename Log`
			WHERE `reference_doctype` = 'Item' AND `old_name` = %s
			ORDER BY `creation` DESC
			LIMIT 1
			""",
			(current,),
		)
		if not rows or not rows[0] or not rows[0][0]:
			break
		nxt = str(rows[0][0]).strip()
		if not nxt or nxt in visited:
			break
		visited.add(nxt)
		current = nxt
		if frappe.db.exists("Item", current):
			return current
	return code


def _resolve_renamed_items_in_tx(doc_dict: dict[str, Any]) -> None:
	"""Rewrite renamed item_codes in items and packed_items rows to current Cloud Item names."""
	for table_field in ("items", "packed_items"):
		rows = doc_dict.get(table_field)
		if not isinstance(rows, list):
			continue
		for row in rows:
			if not isinstance(row, dict):
				continue
			ic = row.get("item_code")
			if isinstance(ic, str) and ic.strip():
				resolved = _resolve_renamed_item_code_in_tx(ic)
				if resolved != ic:
					row["item_code"] = resolved
			if table_field == "packed_items":
				parent_item = row.get("parent_item")
				if isinstance(parent_item, str) and parent_item.strip():
					resolved_parent = _resolve_renamed_item_code_in_tx(parent_item)
					if resolved_parent != parent_item:
						row["parent_item"] = resolved_parent


def _find_covering_closed_opening_for_unlinked_invoice(doc_dict: dict[str, Any]) -> bool:
	"""Return True if a submitted POS Closing Entry + POS Opening Entry covers this unlinked invoice."""
	inv_name = (doc_dict.get("name") or "").strip()
	if inv_name:
		explicit_closing = frappe.db.sql(
			"""
			SELECT pce.`pos_opening_entry`, poe.`docstatus` AS `opening_docstatus`
			FROM `tabPOS Invoice Reference` pir
			INNER JOIN `tabPOS Closing Entry` pce
				ON pce.`name` = pir.`parent` AND pir.`parenttype` = 'POS Closing Entry'
			INNER JOIN `tabPOS Opening Entry` poe
				ON poe.`name` = pce.`pos_opening_entry`
			WHERE pir.`pos_invoice` = %s
				AND pce.`docstatus` = 1
				AND poe.`docstatus` = 1
			LIMIT 1
			""",
			(inv_name,),
		)
		if explicit_closing:
			return True

	pos_profile = (doc_dict.get("pos_profile") or "").strip()
	company = (doc_dict.get("company") or "").strip()
	posting_date = doc_dict.get("posting_date")
	if not pos_profile or not posting_date:
		return False

	posting_time = doc_dict.get("posting_time") or "00:00:00"
	try:
		inv_dt = get_datetime(f"{getdate(posting_date)} {posting_time}")
	except Exception:
		inv_dt = None

	if inv_dt is not None:
		covering = frappe.db.sql(
			"""
			SELECT pce.`name`
			FROM `tabPOS Closing Entry` pce
			INNER JOIN `tabPOS Opening Entry` poe
				ON poe.`name` = pce.`pos_opening_entry`
			WHERE pce.`docstatus` = 1
				AND poe.`docstatus` = 1
				AND pce.`pos_profile` = %s
				AND (%s = '' OR pce.`company` = %s)
				AND pce.`period_start_date` <= %s
				AND pce.`period_end_date` >= %s
			LIMIT 1
			""",
			(pos_profile, company, company, inv_dt, inv_dt),
		)
		if covering:
			return True

	return False


def _find_inflight_pos_opening_in_inbox(branch_id: str | None, pos_profile: str) -> str | None:
	"""Return pending POS Opening Entry docname from Inbox matching branch/pos_profile if in flight."""
	br = (branch_id or "").strip()
	if not br or not pos_profile:
		return None
	rows = frappe.db.sql(
		"""
		SELECT `source_docname`, `payload`
		FROM `tabBranch Sync Inbox`
		WHERE `branch_id` = %s
			AND `event_type` = 'POS Opening'
			AND `status` IN ('RECEIVED', 'STAGE2_PROCESSING', 'STAGE2_RETRY_WAIT', 'BLOCKED_BY_DEPENDENCY')
			AND `source_docname` IS NOT NULL
			AND `source_docname` != ''
		ORDER BY `branch_seq_id` ASC
		LIMIT 20
		""",
		(br,),
		as_dict=True,
	)
	for row in rows:
		try:
			payload_obj = json.loads(row.get("payload") or "{}")
			p_doc = payload_obj.get("doc") if isinstance(payload_obj, dict) else None
			if isinstance(p_doc, dict) and (p_doc.get("pos_profile") or "").strip() == pos_profile:
				return str(row["source_docname"]).strip()
		except Exception:
			continue
	return None


def _check_pos_invoice_prerequisites_in_tx(
	doc_dict: dict[str, Any],
	*,
	branch_id: str | None = None,
) -> bool:
	"""Check retryable upstream prerequisites for POS Invoice BEFORE ERPNext insert/submit."""
	# 1. Return against original POS Invoice: missing or still-draft original MUST be retryable
	if cint(doc_dict.get("is_return")) == 1:
		return_against = (doc_dict.get("return_against") or "").strip()
		if return_against:
			orig_row = frappe.db.get_value(
				"POS Invoice",
				return_against,
				["name", "docstatus"],
				as_dict=True,
			)
			if not orig_row:
				raise Stage2RetryableDependencyError(
					f"Original POS Invoice '{return_against}' does not exist yet.",
					depends_on_doctype="POS Invoice",
					depends_on_name=return_against,
					required_stage="STAGE2",
					applies_to_stage="STAGE2",
				)
			if cint(orig_row.get("docstatus")) == 0:
				raise Stage2RetryableDependencyError(
					f"Original POS Invoice '{return_against}' is still Draft (not submitted yet).",
					depends_on_doctype="POS Invoice",
					depends_on_name=return_against,
					required_stage="STAGE2",
					applies_to_stage="STAGE2",
				)
			if cint(orig_row.get("docstatus")) == 2:
				raise Stage2PermanentError(
					"ORIGINAL_INVOICE_CANCELLED",
					f"Original POS Invoice '{return_against}' is Cancelled.",
				)

	# 2. Explicit custom_pos_opening_entry reference must exist, be submitted, match company/profile, and be Open/Closed
	opening_ref = (doc_dict.get("custom_pos_opening_entry") or "").strip()
	if opening_ref:
		poe_row = frappe.db.get_value(
			"POS Opening Entry",
			opening_ref,
			["name", "docstatus", "status", "company", "pos_profile", "pos_closing_entry"],
			as_dict=True,
		)
		if not poe_row or cint(poe_row.get("docstatus")) == 0:
			raise Stage2RetryableDependencyError(
				f"POS Opening Entry '{opening_ref}' is not yet submitted on Cloud.",
				depends_on_doctype="POS Opening Entry",
				depends_on_name=opening_ref,
				required_stage="STAGE2",
				applies_to_stage="STAGE2",
			)
		if cint(poe_row.get("docstatus")) == 2:
			raise Stage2PermanentError(
				"OPENING_ENTRY_CANCELLED",
				f"POS Opening Entry '{opening_ref}' is Cancelled.",
			)
		doc_company = (doc_dict.get("company") or "").strip()
		doc_profile = (doc_dict.get("pos_profile") or "").strip()
		if doc_company and poe_row.get("company") != doc_company:
			raise Stage2PermanentError(
				"INVALID_OPENING_ENTRY",
				f"POS Opening Entry '{opening_ref}' company '{poe_row.get('company')}' does not match POS Invoice company '{doc_company}'.",
			)
		if doc_profile and poe_row.get("pos_profile") != doc_profile:
			raise Stage2PermanentError(
				"INVALID_OPENING_ENTRY",
				f"POS Opening Entry '{opening_ref}' pos_profile '{poe_row.get('pos_profile')}' does not match POS Invoice pos_profile '{doc_profile}'.",
			)

		poe_status = (poe_row.get("status") or "").strip()
		if poe_status == "Open":
			return False
		if poe_status == "Closed":
			closing_ref = (poe_row.get("pos_closing_entry") or "").strip()
			closing_docstatus = (
				frappe.db.get_value("POS Closing Entry", closing_ref, "docstatus")
				if closing_ref
				else None
			)
			if not closing_ref or cint(closing_docstatus) != 1:
				closing_exists = frappe.db.exists(
					"POS Closing Entry",
					{"pos_opening_entry": opening_ref, "docstatus": 1},
				)
				if not closing_exists:
					raise Stage2PermanentError(
						"INVALID_OPENING_ENTRY",
						f"POS Opening Entry '{opening_ref}' is Closed without a submitted POS Closing Entry.",
					)
			return True

		raise Stage2PermanentError(
			"INVALID_OPENING_ENTRY",
			f"POS Opening Entry '{opening_ref}' has unsupported status '{poe_status}'.",
		)

	# 3. Unlinked POS Invoice fallback: check Open shift, covering Closed shift, or in-flight Inbox shift
	pos_profile = (doc_dict.get("pos_profile") or "").strip()
	if pos_profile:
		open_exists = frappe.db.exists(
			"POS Opening Entry",
			{"pos_profile": pos_profile, "status": "Open", "docstatus": 1},
		)
		if not open_exists:
			if _find_covering_closed_opening_for_unlinked_invoice(doc_dict):
				return True
			pending_opening = _find_inflight_pos_opening_in_inbox(branch_id, pos_profile)
			raise Stage2RetryableDependencyError(
				f"No open POS Opening Entry found yet for POS Profile '{pos_profile}'.",
				depends_on_doctype="POS Opening Entry" if pending_opening else None,
				depends_on_name=pending_opening,
				required_stage="STAGE2",
				applies_to_stage="STAGE2",
			)

	return False


def _compute_stage3_group_key(authoritative_warehouse: str | None, branch_id: str) -> str:
	from jk_sync.sync.stage3 import make_stage3_group_key

	return make_stage3_group_key(authoritative_warehouse, branch_id)


def _process_pos_invoice_in_tx(parsed: _ParsedDocPayload) -> _DocExecutionOutcome:
	# Canonical Customer merge and Item rename resolution
	resolve_canonical_customer(parsed.doc_dict)
	_resolve_renamed_items_in_tx(parsed.doc_dict)

	company = (parsed.doc_dict.get("company") or "").strip()
	pos_profile = (parsed.doc_dict.get("pos_profile") or "").strip()
	customer = (parsed.doc_dict.get("customer") or "").strip()
	if not company or not pos_profile or not customer:
		raise Stage2PermanentError(
			"MISSING_REQUIRED_FIELDS",
			"POS Invoice requires company, pos_profile, and customer.",
		)

	_validate_pos_profile_and_warehouse(pos_profile, company)

	# Handle duplicate / existing draft / legacy submitted reconciliation
	if frappe.db.exists("POS Invoice", parsed.docname):
		existing = frappe.get_doc("POS Invoice", parsed.docname, for_update=True)
		_verify_existing_document_consistency(parsed, existing)

		# Always enforce Phase 1D single-warehouse validation even on existing/legacy docs!
		try:
			auth_wh = validate_pos_single_warehouse(existing, is_synced=True)
		except frappe.DoesNotExistError as exc:
			return_against = (existing.get("return_against") or "").strip() or None
			raise Stage2RetryableDependencyError(
				str(exc),
				depends_on_doctype="POS Invoice" if return_against else None,
				depends_on_name=return_against,
				required_stage="STAGE2",
				applies_to_stage="STAGE2",
			) from exc

		stage3_key = _compute_stage3_group_key(auth_wh, parsed.branch_id)

		if cint(existing.docstatus) == 1:
			mode = _classify_existing_submitted_mode("POS Invoice", existing.name)
			consolidated_si = (existing.get("consolidated_invoice") or "").strip() or None
			if consolidated_si and cint(frappe.db.get_value("Sales Invoice", consolidated_si, "docstatus")) == 1:
				# Already consolidated (e.g. pre-v2 legacy real-time sync) -> directly PROCESSED
				return _DocExecutionOutcome(
					doctype="POS Invoice",
					docname=existing.name,
					target_inbox_status="PROCESSED",
					reconciliation_mode=mode,
					authoritative_warehouse=auth_wh,
					stage3_group_key=stage3_key,
					warehouses_verified=1,
					consolidated_sales_invoice=consolidated_si,
				)
			# Submitted & unconsolidated -> STAGE2_DONE (Stage 3 will consolidate 1:1)
			return _DocExecutionOutcome(
				doctype="POS Invoice",
				docname=existing.name,
				target_inbox_status="STAGE2_DONE",
				reconciliation_mode=mode,
				authoritative_warehouse=auth_wh,
				stage3_group_key=stage3_key,
				warehouses_verified=1,
			)

		# Existing verified Draft -> verify prerequisites & submit cleanly (with skip_pos_auto_consolidation=True)
		bypass_open_shift_check = _check_pos_invoice_prerequisites_in_tx(
			existing.as_dict(),
			branch_id=parsed.branch_id,
		)
		if existing.get("posting_date"):
			existing.set_posting_time = 1
		existing.flags.ignore_permissions = True
		if bypass_open_shift_check:
			# Scoped instance bypass ONLY for verified delayed invoices linked to a valid Closed shift
			existing.validate_pos_opening_entry = types.MethodType(_noop_validate_pos_opening_entry, existing)
		if (
			cint(existing.get("is_return")) == 1
			and (existing.get("return_against") or "").strip()
			and hasattr(existing, "update_status_of_return_against")
		):
			existing.update_status_of_return_against = types.MethodType(
				_noop_update_status_of_return_against, existing
			)
		_stamp_owner_in_tx("POS Invoice", existing.name, parsed.owner_user)
		existing.owner = parsed.owner_user
		existing.submit()
		_stamp_owner_in_tx("POS Invoice", existing.name, parsed.owner_user)
		return _DocExecutionOutcome(
			doctype="POS Invoice",
			docname=existing.name,
			target_inbox_status="STAGE2_DONE",
			reconciliation_mode="SUBMITTED_EXISTING_DRAFT",
			authoritative_warehouse=auth_wh,
			stage3_group_key=stage3_key,
			warehouses_verified=1,
		)

	# New POS Invoice: check upstream prerequisites before Phase 1D & insert/submit
	bypass_open_shift_check = _check_pos_invoice_prerequisites_in_tx(
		parsed.doc_dict,
		branch_id=parsed.branch_id,
	)

	sanitized, set_child_names = _prepare_doc_dict_for_insert(parsed)
	doc = frappe.get_doc(sanitized)
	if bypass_open_shift_check:
		# Scoped instance bypass ONLY for verified delayed invoices linked to a valid Closed shift
		doc.validate_pos_opening_entry = types.MethodType(_noop_validate_pos_opening_entry, doc)
	if (
		cint(doc.get("is_return")) == 1
		and (doc.get("return_against") or "").strip()
		and hasattr(doc, "update_status_of_return_against")
	):
		doc.update_status_of_return_against = types.MethodType(
			_noop_update_status_of_return_against, doc
		)

	# Phase 1D (Refinements #1 & #4): validate BEFORE doc.insert() so ERPNext's update_packing_list()
	# can NEVER silently substitute parent item warehouse for a blank packed_items[].warehouse!
	try:
		auth_wh = validate_pos_single_warehouse(doc, is_synced=True)
	except frappe.DoesNotExistError as exc:
		return_against = (doc.get("return_against") or "").strip() or None
		raise Stage2RetryableDependencyError(
			str(exc),
			depends_on_doctype="POS Invoice" if return_against else None,
			depends_on_name=return_against,
			required_stage="STAGE2",
			applies_to_stage="STAGE2",
		) from exc

	doc.insert(set_name=parsed.docname, set_child_names=set_child_names, ignore_permissions=True)
	_stamp_owner_in_tx("POS Invoice", doc.name, parsed.owner_user)
	doc.owner = parsed.owner_user
	doc.submit()
	_stamp_owner_in_tx("POS Invoice", doc.name, parsed.owner_user)

	# Re-verify authoritative warehouse on the submitted document (defense-in-depth)
	auth_wh = validate_pos_single_warehouse(doc, is_synced=True)
	stage3_key = _compute_stage3_group_key(auth_wh, parsed.branch_id)

	return _DocExecutionOutcome(
		doctype="POS Invoice",
		docname=doc.name,
		target_inbox_status="STAGE2_DONE",
		reconciliation_mode="CREATED",
		authoritative_warehouse=auth_wh,
		stage3_group_key=stage3_key,
		warehouses_verified=1,
	)


def _check_pos_exchange_prerequisites_and_warehouses_in_tx(doc_dict: dict[str, Any]) -> str | None:
	"""Verify linked POS Invoices exist, are submitted, and satisfy Phase 1D single-warehouse rules."""
	company = (doc_dict.get("company") or "").strip()
	pos_profile = (doc_dict.get("pos_profile") or "").strip()
	profile_wh = _validate_pos_profile_and_warehouse(pos_profile, company)

	original_inv = (doc_dict.get("original_invoice") or "").strip()
	if not original_inv:
		raise Stage2PermanentError("MISSING_REQUIRED_FIELDS", "POS Exchange requires original_invoice.")

	for field_name, required in (
		("original_invoice", True),
		("return_invoice", False),
		("replacement_invoice", False),
	):
		inv_name = (doc_dict.get(field_name) or "").strip()
		if not inv_name:
			if required:
				raise Stage2PermanentError("MISSING_REQUIRED_FIELDS", f"POS Exchange requires {field_name}.")
			continue
		inv_row = frappe.db.get_value("POS Invoice", inv_name, ["name", "docstatus"], as_dict=True)
		if not inv_row or cint(inv_row.get("docstatus")) == 0:
			raise Stage2RetryableDependencyError(
				f"POS Exchange linked {field_name} '{inv_name}' is not yet submitted on Cloud.",
				depends_on_doctype="POS Invoice",
				depends_on_name=inv_name,
				required_stage="STAGE2",
				applies_to_stage="STAGE2",
			)
		if cint(inv_row.get("docstatus")) == 2:
			raise Stage2PermanentError(
				"LINKED_INVOICE_CANCELLED",
				f"POS Exchange linked {field_name} '{inv_name}' is Cancelled.",
			)

		# Apply Phase 1D single-warehouse validation on linked return/replacement POS Invoices
		if field_name in ("return_invoice", "replacement_invoice"):
			linked_doc = frappe.get_doc("POS Invoice", inv_name)
			validate_pos_single_warehouse(linked_doc, is_synced=True)

	return profile_wh


def _process_pos_exchange_in_tx(parsed: _ParsedDocPayload) -> _DocExecutionOutcome:
	resolve_canonical_customer(parsed.doc_dict)
	_resolve_renamed_items_in_tx(parsed.doc_dict)

	company = (parsed.doc_dict.get("company") or "").strip()
	pos_profile = (parsed.doc_dict.get("pos_profile") or "").strip()
	customer = (parsed.doc_dict.get("customer") or "").strip()
	if not company or not pos_profile or not customer:
		raise Stage2PermanentError(
			"MISSING_REQUIRED_FIELDS",
			"POS Exchange requires company, pos_profile, and customer.",
		)

	profile_wh = _check_pos_exchange_prerequisites_and_warehouses_in_tx(parsed.doc_dict)

	if frappe.db.exists("POS Exchange", parsed.docname):
		existing = frappe.get_doc("POS Exchange", parsed.docname, for_update=True)
		_verify_existing_document_consistency(parsed, existing)
		if cint(existing.docstatus) == 1:
			return _DocExecutionOutcome(
				doctype="POS Exchange",
				docname=existing.name,
				target_inbox_status="PROCESSED",
				reconciliation_mode=_classify_existing_submitted_mode("POS Exchange", existing.name),
				authoritative_warehouse=profile_wh,
				warehouses_verified=1,
			)
		existing.flags.ignore_permissions = True
		_stamp_owner_in_tx("POS Exchange", existing.name, parsed.owner_user)
		existing.owner = parsed.owner_user
		existing.submit()
		_stamp_owner_in_tx("POS Exchange", existing.name, parsed.owner_user)
		return _DocExecutionOutcome(
			doctype="POS Exchange",
			docname=existing.name,
			target_inbox_status="PROCESSED",
			reconciliation_mode="SUBMITTED_EXISTING_DRAFT",
			authoritative_warehouse=profile_wh,
			warehouses_verified=1,
		)

	sanitized, set_child_names = _prepare_doc_dict_for_insert(parsed)
	doc = frappe.get_doc(sanitized)
	doc.insert(set_name=parsed.docname, set_child_names=set_child_names, ignore_permissions=True)
	_stamp_owner_in_tx("POS Exchange", doc.name, parsed.owner_user)
	doc.owner = parsed.owner_user
	doc.submit()
	_stamp_owner_in_tx("POS Exchange", doc.name, parsed.owner_user)
	return _DocExecutionOutcome(
		doctype="POS Exchange",
		docname=doc.name,
		target_inbox_status="PROCESSED",
		reconciliation_mode="CREATED",
		authoritative_warehouse=profile_wh,
		warehouses_verified=1,
	)


def _check_pos_closing_prerequisites_in_tx(
	doc_dict: dict[str, Any],
	closing_name: str,
	*,
	superseded_closing_entries: tuple[str, ...] = (),
) -> list[str]:
	"""Verify POS Opening Entry is open (or closed only by explicitly superseded closings) and
	ALL pos_transactions are already consolidated.

	Crucial Stage 2 boundary: prevents ``CustomPOSClosingEntry.on_submit()`` from accidentally
	triggering synchronous or background POS consolidation inside Stage 2! Any referenced POS
	Invoice not yet consolidated by Stage 3 defers cleanly as a retryable PROCESSED dependency.

	Returns a list of submitted superseded ``POS Closing Entry`` names that may be safely
	cancelled atomically before submitting ``closing_name``.
	"""
	company = (doc_dict.get("company") or "").strip()
	pos_profile = (doc_dict.get("pos_profile") or "").strip()
	user = (doc_dict.get("user") or "").strip()
	opening_ref = (doc_dict.get("pos_opening_entry") or "").strip()
	if not company or not pos_profile or not user or not opening_ref:
		raise Stage2PermanentError(
			"MISSING_REQUIRED_FIELDS",
			"POS Closing Entry requires company, pos_profile, user, and pos_opening_entry.",
		)

	_validate_pos_profile_and_warehouse(pos_profile, company)

	poe = frappe.db.get_value(
		"POS Opening Entry",
		opening_ref,
		["name", "docstatus", "status", "pos_closing_entry"],
		as_dict=True,
	)
	if not poe or cint(poe.get("docstatus")) == 0:
		raise Stage2RetryableDependencyError(
			f"POS Opening Entry '{opening_ref}' is not yet submitted on Cloud.",
			depends_on_doctype="POS Opening Entry",
			depends_on_name=opening_ref,
			required_stage="STAGE2",
			applies_to_stage="STAGE2",
		)
	if cint(poe.get("docstatus")) == 2:
		raise Stage2PermanentError(
			"OPENING_ENTRY_CANCELLED",
			f"POS Opening Entry '{opening_ref}' is Cancelled.",
		)

	superseded_set = {s.strip() for s in superseded_closing_entries if isinstance(s, str) and s.strip()}
	conflicting_closings: list[str] = []
	linked_closing = (poe.get("pos_closing_entry") or "").strip()
	if linked_closing and linked_closing != closing_name:
		conflicting_closings.append(linked_closing)

	other_submitted = frappe.db.sql(
		"""
		SELECT `name`
		FROM `tabPOS Closing Entry`
		WHERE `pos_opening_entry` = %s
			AND `docstatus` = 1
			AND `name` != %s
		ORDER BY `creation` ASC, `name` ASC
		""",
		(opening_ref, closing_name),
	)
	for row in other_submitted:
		nm = str(row[0] or "").strip()
		if nm and nm not in conflicting_closings:
			conflicting_closings.append(nm)

	if conflicting_closings:
		unsuperseded = [nm for nm in conflicting_closings if nm not in superseded_set]
		if unsuperseded:
			raise Stage2DocumentConflictError(
				"OPENING_ALREADY_CLOSED",
				f"POS Opening Entry '{opening_ref}' is already closed by '{unsuperseded[0]}'.",
			)

	pos_txns = doc_dict.get("pos_transactions") or []
	if isinstance(pos_txns, list):
		for row in pos_txns:
			inv_name = (row.get("pos_invoice") if isinstance(row, dict) else getattr(row, "pos_invoice", None) or "")
			inv_name = str(inv_name or "").strip()
			if not inv_name:
				continue
			inv_row = frappe.db.get_value(
				"POS Invoice",
				inv_name,
				["name", "docstatus", "consolidated_invoice"],
				as_dict=True,
			)
			if not inv_row or cint(inv_row.get("docstatus")) == 0:
				raise Stage2RetryableDependencyError(
					f"POS Closing Entry references POS Invoice '{inv_name}' which is not submitted yet.",
					depends_on_doctype="POS Invoice",
					depends_on_name=inv_name,
					required_stage="PROCESSED",
					applies_to_stage="STAGE2",
				)
			if cint(inv_row.get("docstatus")) == 2:
				raise Stage2PermanentError(
					"CLOSING_INVOICE_CANCELLED",
					f"POS Closing Entry references Cancelled POS Invoice '{inv_name}'.",
				)
			if not (inv_row.get("consolidated_invoice") or "").strip():
				raise Stage2RetryableDependencyError(
					f"POS Invoice '{inv_name}' is not consolidated by Stage 3 yet; deferring POS Closing Entry.",
					depends_on_doctype="POS Invoice",
					depends_on_name=inv_name,
					required_stage="PROCESSED",
					applies_to_stage="STAGE2",
				)

	return conflicting_closings


def _cancel_superseded_pos_closings_in_tx(
	superseded_names: list[str],
	*,
	opening_ref: str,
	company: str,
	pos_profile: str,
) -> None:
	"""Atomically cancel superseded Cloud POS Closing Entries that have zero linked Merge Logs.

	Runs inside Stage 2's open ``strict_sync_transaction`` (no inner commit/rollback).
	Refuses to auto-cancel any closing entry linked to submitted ``POS Invoice Merge Log``
	records so no consolidated Sales Invoice, GL Entry, or Stock Ledger Entry can ever be
	reversed implicitly.
	"""
	if not superseded_names:
		return

	for prev_name in superseded_names:
		if not frappe.db.exists("POS Closing Entry", prev_name):
			continue
		prev_doc = frappe.get_doc("POS Closing Entry", prev_name, for_update=True)
		if cint(prev_doc.docstatus) != 1:
			continue
		if (
			(prev_doc.get("pos_opening_entry") or "").strip() != opening_ref
			or (prev_doc.get("company") or "").strip() != company
			or (prev_doc.get("pos_profile") or "").strip() != pos_profile
		):
			raise Stage2DocumentConflictError(
				"OPENING_ALREADY_CLOSED",
				f"POS Opening Entry '{opening_ref}' is already closed by '{prev_name}' "
				f"with mismatched shift metadata.",
			)
		linked_ml = frappe.db.sql(
			"""
			SELECT `name`
			FROM `tabPOS Invoice Merge Log`
			WHERE `pos_closing_entry` = %s
				AND `docstatus` = 1
			LIMIT 1
			""",
			(prev_name,),
		)
		if linked_ml:
			raise Stage2DocumentConflictError(
				"OPENING_ALREADY_CLOSED",
				f"POS Opening Entry '{opening_ref}' is already closed by '{prev_name}' "
				f"which has submitted POS Invoice Merge Log '{linked_ml[0][0]}'.",
			)
		prev_doc.flags.ignore_permissions = True
		prev_doc.cancel()
		frappe.clear_document_cache("POS Closing Entry", prev_name)

	# If POS Opening Entry still points to one of the already-cancelled superseded closings, clear it cleanly.
	poe_doc = frappe.get_doc("POS Opening Entry", opening_ref, for_update=True)
	if (poe_doc.get("pos_closing_entry") or "").strip() in set(superseded_names):
		poe_doc.pos_closing_entry = None
		poe_doc.set_status()
		poe_doc.flags.ignore_permissions = True
		poe_doc.save()

	frappe.clear_document_cache("POS Opening Entry", opening_ref)


def _process_pos_closing_in_tx(parsed: _ParsedDocPayload) -> _DocExecutionOutcome:
	if frappe.db.exists("POS Closing Entry", parsed.docname):
		existing = frappe.get_doc("POS Closing Entry", parsed.docname, for_update=True)
		_verify_existing_document_consistency(parsed, existing)
		if cint(existing.docstatus) == 1:
			return _DocExecutionOutcome(
				doctype="POS Closing Entry",
				docname=existing.name,
				target_inbox_status="PROCESSED",
				reconciliation_mode=_classify_existing_submitted_mode("POS Closing Entry", existing.name),
			)
		# Existing verified Draft -> verify prerequisites (0 unconsolidated invoices!) & submit cleanly
		existing_dict = existing.as_dict()
		superseded_to_cancel = _check_pos_closing_prerequisites_in_tx(
			existing_dict,
			existing.name,
			superseded_closing_entries=parsed.superseded_closing_entries,
		)
		_cancel_superseded_pos_closings_in_tx(
			superseded_to_cancel,
			opening_ref=(existing_dict.get("pos_opening_entry") or "").strip(),
			company=(existing_dict.get("company") or "").strip(),
			pos_profile=(existing_dict.get("pos_profile") or "").strip(),
		)
		existing.flags.ignore_permissions = True
		_stamp_owner_in_tx("POS Closing Entry", existing.name, parsed.owner_user)
		existing.owner = parsed.owner_user
		existing.submit()
		_stamp_owner_in_tx("POS Closing Entry", existing.name, parsed.owner_user)
		return _DocExecutionOutcome(
			doctype="POS Closing Entry",
			docname=existing.name,
			target_inbox_status="PROCESSED",
			reconciliation_mode="SUBMITTED_EXISTING_DRAFT",
		)

	superseded_to_cancel = _check_pos_closing_prerequisites_in_tx(
		parsed.doc_dict,
		parsed.docname,
		superseded_closing_entries=parsed.superseded_closing_entries,
	)
	_cancel_superseded_pos_closings_in_tx(
		superseded_to_cancel,
		opening_ref=(parsed.doc_dict.get("pos_opening_entry") or "").strip(),
		company=(parsed.doc_dict.get("company") or "").strip(),
		pos_profile=(parsed.doc_dict.get("pos_profile") or "").strip(),
	)

	sanitized, set_child_names = _prepare_doc_dict_for_insert(parsed)
	doc = frappe.get_doc(sanitized)
	doc.insert(set_name=parsed.docname, set_child_names=set_child_names, ignore_permissions=True)
	_stamp_owner_in_tx("POS Closing Entry", doc.name, parsed.owner_user)
	doc.owner = parsed.owner_user
	doc.submit()
	_stamp_owner_in_tx("POS Closing Entry", doc.name, parsed.owner_user)
	return _DocExecutionOutcome(
		doctype="POS Closing Entry",
		docname=doc.name,
		target_inbox_status="PROCESSED",
		reconciliation_mode="CREATED",
	)


def _process_customer_in_tx(parsed: _ParsedDocPayload) -> _DocExecutionOutcome:
	doc_dict = parsed.doc_dict
	customer_name = (doc_dict.get("customer_name") or parsed.docname or "").strip()
	if not customer_name:
		raise Stage2PermanentError("MISSING_REQUIRED_FIELDS", "Customer requires customer_name or name.")

	if frappe.db.exists("Customer", parsed.docname):
		return _DocExecutionOutcome(
			doctype="Customer",
			docname=parsed.docname,
			target_inbox_status="PROCESSED",
			reconciliation_mode=_classify_existing_submitted_mode("Customer", parsed.docname),
		)

	sync_id = (doc_dict.get("customer_sync_id") or "").strip()
	if sync_id and frappe.db.has_column("Customer", "customer_sync_id"):
		existing_by_sync = frappe.db.get_value("Customer", {"customer_sync_id": sync_id}, "name")
		if existing_by_sync:
			return _DocExecutionOutcome(
				doctype="Customer",
				docname=str(existing_by_sync),
				target_inbox_status="PROCESSED",
				reconciliation_mode=_classify_existing_submitted_mode("Customer", str(existing_by_sync)),
			)

	sanitized, set_child_names = _prepare_doc_dict_for_insert(parsed)
	doc = frappe.get_doc(sanitized)
	doc.insert(set_name=parsed.docname, set_child_names=set_child_names, ignore_permissions=True)
	_stamp_owner_in_tx("Customer", doc.name, parsed.owner_user)
	return _DocExecutionOutcome(
		doctype="Customer",
		docname=doc.name,
		target_inbox_status="PROCESSED",
		reconciliation_mode="CREATED",
	)


def _execute_doctype_handler_in_tx(parsed: _ParsedDocPayload) -> _DocExecutionOutcome:
	if parsed.doctype == "Customer":
		return _process_customer_in_tx(parsed)
	if parsed.doctype == "POS Opening Entry":
		return _process_pos_opening_in_tx(parsed)
	if parsed.doctype == "POS Invoice":
		return _process_pos_invoice_in_tx(parsed)
	if parsed.doctype == "POS Exchange":
		return _process_pos_exchange_in_tx(parsed)
	if parsed.doctype == "POS Closing Entry":
		return _process_pos_closing_in_tx(parsed)
	raise Stage2PermanentError("UNSUPPORTED_DOCTYPE", f"Unsupported Stage 2 DocType '{parsed.doctype}'.")


def _run_dependency_gate_if_needed(
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_fence_version: int,
	now: datetime,
) -> Stage2ProcessResult | None:
	"""Phase A: verify L8/L7 dependencies in a dedicated ``L3 -> L7 -> L8 [-> L10]`` tx before L6.

	Separating Phase A from Phase B guarantees strict lock-order monotonicity (never holding L7
	locks while acquiring L6 ERPNext table locks).
	"""
	has_deps = bool(
		frappe.db.sql("SELECT 1 FROM `jk_sync_dependency` WHERE `event_id` = %s LIMIT 1", (event_id,))
	)
	if not has_deps:
		return None

	frappe.db.rollback()
	with strict_sync_transaction(
		timeout_profile=STAGE2_TIMEOUTS,
		forbid_inner_commit=True,
	):
		dep_eval = evaluate_claimed_event_dependencies_in_tx(
			event_id,
			worker_id=worker_id,
			claim_token=claim_token,
			expected_fence_version=expected_fence_version,
			now=now,
		)

	if dep_eval.outcome == "READY":
		return None

	if dep_eval.outcome == "DEFERRED_UNMET":
		return Stage2ProcessResult(
			event_id=event_id,
			outcome="DEFERRED",
			remote_doctype=None,
			remote_docname=None,
			new_inbox_status=dep_eval.new_inbox_status,
			new_fence_version=dep_eval.new_fence_version,
			reconciliation_mode=None,
			retryable=True,
		)

	return Stage2ProcessResult(
		event_id=event_id,
		outcome="BLOCKED",
		remote_doctype=None,
		remote_docname=None,
		new_inbox_status=dep_eval.new_inbox_status,
		new_fence_version=dep_eval.new_fence_version,
		reconciliation_mode=None,
		retryable=False,
	)


def _sample_stage2_timestamp(
	now: datetime | None,
	clock: Callable[[], datetime] | None,
) -> datetime:
	"""Sample a phase-boundary timestamp.

	- If ``clock`` is provided, calls ``clock()`` at every boundary so tests (or live wrappers)
	  can observe advancing wall-clock time across ERPNext execution.
	- Otherwise, preserves an explicit fixed ``now`` for backwards-compatible callers, or
	  samples fresh ``frappe.utils.now_datetime()`` at each boundary when ``now`` is ``None``.
	"""
	if clock is not None:
		return clock()
	if now is not None:
		return now
	return frappe.utils.now_datetime()


def process_claimed_stage2_event(
	event_id: str,
	*,
	worker_id: str,
	claim_token: str,
	expected_fence_version: int,
	now: datetime | None = None,
	clock: Callable[[], datetime] | None = None,
	auto_defer_missing_dependencies: bool = True,
) -> Stage2ProcessResult:
	"""Execute fenced Stage 2 ERPNext document processing for one already-claimed Inbox event.

	Transaction boundaries:
	- **Phase A (only if L8 edges exist)**: ``L3 -> L7 -> L8 [-> L10]`` dependency gate. Defers
	  or blocks cleanly without touching ERPNext if dependencies are unresolved/failed.
	- **Phase B (single atomic ``strict_sync_transaction``)**:
	  ``L3 (verify ownership/fence/TTL) -> L6 (ERPNext validate/insert/submit or reconcile) ->
	  L3 (fenced completion update) -> L7 -> L8 -> L9 (anchor satisfaction & recompute enqueue)``.
	- Timestamps are sampled freshly at each phase boundary (Phase A, Phase B entry, post-ERPNext
	  pre-commit completion, and runtime deferral) so a long-running ERPNext operation cannot
	  silently outlive its ownership lease and commit after ``lease_expires_at``.
	- On successful fenced completion, stale Stage 2 retry metadata (``next_retry_at``,
	  ``failed_stage``) is cleared atomically inside the same L3 completion UPDATE.
	- On any failure (ERPNext error, Phase 1D warehouse error, document conflict, fencing loss),
	  Phase B rolls back 100% atomically — leaving zero partial ERPNext documents, zero satisfied
	  anchors, and zero falsely completed Inbox rows.
	- When ``auto_defer_missing_dependencies=True`` and a retryable missing upstream document is
	  discovered at runtime, rolls back Phase B and durably registers the missing edge in L8 via
	  ``register_missing_dependency_and_defer()``, returning ``Stage2ProcessResult(outcome="DEFERRED",
	  retryable=True)``.
	"""
	# Boundary 1: Phase A dependency gate (L3 -> L7 -> L8 [-> L10])
	phase_a_ts = _sample_stage2_timestamp(now, clock)
	gate_result = _run_dependency_gate_if_needed(
		event_id,
		worker_id=worker_id,
		claim_token=claim_token,
		expected_fence_version=expected_fence_version,
		now=phase_a_ts,
	)
	if gate_result is not None:
		return gate_result

	# Phase B: Atomic ERPNext document processing + fenced completion + L7/L8/L9 anchor satisfaction
	frappe.db.rollback()
	try:
		with strict_sync_transaction(
			timeout_profile=STAGE2_TIMEOUTS,
			forbid_inner_commit=True,
		):
			# Boundary 2: Phase B entry — L3 lock & verify ownership, claim_token, fence_version, and lease TTL
			phase_b_start_ts = _sample_stage2_timestamp(now, clock)
			inbox_row = lock_and_verify_claimed_event_in_tx(
				event_id,
				worker_id=worker_id,
				claim_token=claim_token,
				expected_fence_version=expected_fence_version,
				now=phase_b_start_ts,
			)

			# 2. Validate event envelope, identity, branch & user authorization
			parsed = _validate_and_parse_event_payload(inbox_row)

			# 3. L6: execute ERPNext document processing under strict Stage 2 sync flags
			with _stage2_erpnext_sync_context():
				exec_out = _execute_doctype_handler_in_tx(parsed)

			# Boundary 3: Post-ERPNext commit-time timestamp — re-verify lease_expires_at > commit_ts
			# so a long-running document operation that outlived its lease MUST fail with FencingLostError.
			commit_ts = _sample_stage2_timestamp(now, clock)

			# 4. Pre-commit fenced L3 update (atomically clearing stale retry metadata) + L7 -> L8 -> L9
			extra_updates: dict[str, Any] = {
				"remote_doctype": exec_out.doctype,
				"remote_docname": exec_out.docname,
				"warehouses_verified": exec_out.warehouses_verified,
				"next_retry_at": None,
				"failed_stage": None,
			}
			if exec_out.authoritative_warehouse is not None:
				extra_updates["authoritative_warehouse"] = exec_out.authoritative_warehouse
			if exec_out.stage3_group_key is not None:
				extra_updates["stage3_group_key"] = exec_out.stage3_group_key
			if exec_out.consolidated_sales_invoice is not None:
				extra_updates["consolidated_sales_invoice"] = exec_out.consolidated_sales_invoice

			new_fence, sat_res = complete_claimed_event_and_satisfy_anchor_in_tx(
				event_id,
				worker_id=worker_id,
				claim_token=claim_token,
				expected_fence_version=expected_fence_version,
				target_status=exec_out.target_inbox_status,
				anchor_doctype=exec_out.doctype,
				anchor_docname=exec_out.docname,
				extra_updates=extra_updates,
				now=commit_ts,
			)

		# Phase 2.3 Step 1A (Layer 1): idempotently ensure the Stage 3 lane exists strictly AFTER
		# Phase B has committed (zero L3 locks held, preventing any L3->L5 lock-order inversion).
		# A seeding failure must never undo or misrepresent the already-committed Stage 2 result;
		# Stage 3's Layer 2 orphan-lane self-healing recovers any missed lane safely.
		if exec_out.target_inbox_status == "STAGE2_DONE" and exec_out.stage3_group_key:
			try:
				from jk_sync.sync.stage3 import ensure_stage3_group_row

				ensure_stage3_group_row(
					group_key=exec_out.stage3_group_key,
					authoritative_warehouse=exec_out.authoritative_warehouse,
					branch_id=parsed.branch_id,
				)
			except Exception as seed_exc:
				frappe.logger("jk_sync").warning(
					"Stage 2 post-Phase-B Stage 3 lane seeding failed for event=%s branch=%s "
					"warehouse=%s group_key=%s (Stage 2 commit preserved; Layer 2 recovery will self-heal): %s",
					event_id,
					parsed.branch_id,
					exec_out.authoritative_warehouse,
					exec_out.stage3_group_key,
					seed_exc,
				)

		return Stage2ProcessResult(
			event_id=event_id,
			outcome="COMPLETED",
			remote_doctype=exec_out.doctype,
			remote_docname=exec_out.docname,
			new_inbox_status=exec_out.target_inbox_status,
			new_fence_version=new_fence,
			reconciliation_mode=exec_out.reconciliation_mode,
			authoritative_warehouse=exec_out.authoritative_warehouse,
			stage3_group_key=exec_out.stage3_group_key,
			warehouses_verified=exec_out.warehouses_verified,
			consolidated_sales_invoice=exec_out.consolidated_sales_invoice,
			anchor_satisfied=sat_res.doc_key if sat_res else None,
			enqueued_recompute_events=sat_res.enqueued_recompute_events if sat_res else (),
			retryable=False,
		)

	except Stage2RetryableDependencyError as dep_exc:
		if auto_defer_missing_dependencies and dep_exc.depends_on_doctype and dep_exc.depends_on_name:
			# Boundary 4: Fresh timestamp immediately before runtime dependency deferral
			defer_ts = _sample_stage2_timestamp(now, clock)
			defer_res = register_missing_dependency_and_defer(
				event_id,
				worker_id=worker_id,
				claim_token=claim_token,
				expected_fence_version=expected_fence_version,
				depends_on_doctype=dep_exc.depends_on_doctype,
				depends_on_name=dep_exc.depends_on_name,
				required_stage=dep_exc.required_stage,
				applies_to_stage=dep_exc.applies_to_stage,
				now=defer_ts,
			)
			return Stage2ProcessResult(
				event_id=event_id,
				outcome="BLOCKED" if defer_res.outcome == "BLOCKED_PERMANENT" else "DEFERRED",
				remote_doctype=None,
				remote_docname=None,
				new_inbox_status=defer_res.new_inbox_status,
				new_fence_version=defer_res.new_fence_version,
				reconciliation_mode=None,
				missing_dependency=(
					dep_exc.depends_on_doctype,
					dep_exc.depends_on_name,
					dep_exc.required_stage,
				),
				retryable=defer_res.outcome != "BLOCKED_PERMANENT",
			)
		raise
