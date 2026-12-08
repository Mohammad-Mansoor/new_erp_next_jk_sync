"""Safe operator bulk retry and sanitized CSV/Excel log export for Branch Sync Outbox & Inbox (Phase D)."""

from __future__ import annotations

import csv
import io
import json
from datetime import datetime, timedelta
from typing import Any

import frappe
from frappe.utils import cint, now_datetime
from frappe.utils.xlsxutils import make_xlsx

from jk_sync.db.tx import FencingLostError, execute_fenced_update, strict_sync_transaction
from jk_sync.sync.dependencies import reopen_dead_letter_event_and_enqueue_unblock
from jk_sync.sync.runtime_locks import append_error_history, redact_sensitive_text

OUTBOX_TABLE = "`tabBranch Sync Outbox`"
INBOX_TABLE = "`tabBranch Sync Inbox`"

_FORMULA_PREFIX_CHARS = ("=", "+", "-", "@", "\t", "\r")


def _parse_names_arg(names: Any) -> list[str]:
	if isinstance(names, str):
		stripped = names.strip()
		if not stripped:
			return []
		if stripped.startswith("["):
			loaded = json.loads(stripped)
			return [str(x) for x in loaded if x]
		return [s.strip() for s in stripped.split(",") if s.strip()]
	if isinstance(names, (list, tuple, set)):
		return [str(x) for x in names if x]
	return []


def _coerce_dt(value: Any) -> datetime | None:
	if value is None:
		return None
	if isinstance(value, datetime):
		return value
	if isinstance(value, str) and value.strip():
		return datetime.fromisoformat(value.strip().replace(" ", "T"))
	return None


def _fmt_dt(value: Any) -> str:
	if value is None:
		return ""
	if isinstance(value, datetime):
		return value.strftime("%Y-%m-%d %H:%M:%S")
	return str(value)


def sanitize_csv_cell(value: Any) -> str:
	"""Protect Excel/LibreOffice exports from CSV formula injection without corrupting numbers/dates."""
	if value is None:
		return ""
	text = redact_sensitive_text(value, max_len=1000) or ""
	stripped = text.lstrip(" ")
	if stripped and stripped[0] in _FORMULA_PREFIX_CHARS:
		return "'" + text
	return text


def _get_configured_branch_id() -> str:
	rows = frappe.db.sql(
		"SELECT value FROM `tabSingles` WHERE doctype = 'Branch Sync Config' AND field = 'branch_id' LIMIT 1"
	)
	return str(rows[0][0] or "").strip() if rows and rows[0] else ""


@frappe.whitelist()
def bulk_retry_outbox_events(
	names: Any,
	reason: str | None = None,
	allow_dead_letter: int | bool = 0,
	allow_blocked: int | bool = 0,
) -> dict[str, Any]:
	"""Safely queue multiple failed/stalled Branch Sync Outbox records for retry with fencing."""
	frappe.has_permission("Branch Sync Outbox", "write", throw=True)
	requested_names = _parse_names_arg(names)
	if not requested_names:
		frappe.throw("Select at least one Branch Sync Outbox record.")

	allow_dlq = cint(allow_dead_letter) == 1
	allow_blk = cint(allow_blocked) == 1
	if allow_dlq and "System Manager" not in frappe.get_roles():
		raise frappe.PermissionError("System Manager role is required to retry DEAD_LETTER_CLOUD records.")

	now_dt = now_datetime().replace(microsecond=0) if isinstance(now_datetime(), datetime) else now_datetime()
	actor = frappe.session.user or "Administrator"
	clean_reason = redact_sensitive_text(reason or "Manual operator bulk retry", max_len=300) or "Manual operator bulk retry"

	results: list[dict[str, Any]] = []
	unique_names: list[str] = []
	seen: set[str] = set()
	for nm in requested_names:
		if nm in seen:
			results.append(
				{
					"name": nm,
					"status": "REJECTED",
					"reason": "DUPLICATE_SELECTION",
					"previous_status": None,
					"new_status": None,
				}
			)
			continue
		seen.add(nm)
		unique_names.append(nm)

	with strict_sync_transaction(max_statement_time=20, idle_tx_timeout=40):
		placeholders = ", ".join(["%s"] * len(unique_names))
		locked_rows = frappe.db.sql(
			f"""
			SELECT name, event_id, seq_id, status, locked_by, claim_token,
			       locked_at, lease_expires_at, fence_version, error_log, error_history
			FROM {OUTBOX_TABLE} USE INDEX (PRIMARY)
			WHERE name IN ({placeholders})
			ORDER BY name ASC
			FOR UPDATE SKIP LOCKED
			""",
			tuple(unique_names),
			as_dict=True,
		)
		locked_by_name = {r["name"]: r for r in locked_rows}

		# Non-locking check to distinguish missing record vs currently locked by active worker
		present_rows = {
			r[0]
			for r in frappe.db.sql(
				f"SELECT name FROM {OUTBOX_TABLE} WHERE name IN ({placeholders})",
				tuple(unique_names),
			)
		}

		for nm in unique_names:
			row = locked_by_name.get(nm)
			if not row:
				rej_reason = "ACTIVE_WORKER_LOCK" if nm in present_rows else "NOT_FOUND"
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": rej_reason,
						"previous_status": None,
						"new_status": None,
					}
				)
				continue

			prev_status = str(row.get("status") or "")
			if prev_status in ("PROCESSED", "SUCCESS", "SENT_AWAITING_PROCESSING"):
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": "ALREADY_DELIVERED_OR_PROCESSED",
						"previous_status": prev_status,
						"new_status": prev_status,
					}
				)
				continue

			lease_exp = _coerce_dt(row.get("lease_expires_at"))
			locked_at = _coerce_dt(row.get("locked_at"))
			active_sending_lease = (
				prev_status == "SENDING"
				and row.get("locked_by")
				and lease_exp is not None
				and lease_exp > now_dt
			)
			active_legacy_lease = (
				prev_status == "PROCESSING"
				and row.get("locked_by")
				and (locked_at is None or locked_at > (now_dt - timedelta(minutes=5)))
			)
			if active_sending_lease or active_legacy_lease:
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": "ACTIVE_LEASE",
						"previous_status": prev_status,
						"new_status": prev_status,
					}
				)
				continue

			if prev_status == "DEAD_LETTER_CLOUD" and not allow_dlq:
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": "DEAD_LETTER_REQUIRES_EXPLICIT_REOPEN",
						"previous_status": prev_status,
						"new_status": prev_status,
					}
				)
				continue

			if prev_status == "BLOCKED_CLOUD" and not allow_blk:
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": "BLOCKED_CLOUD_REQUIRES_UPSTREAM_RESOLUTION",
						"previous_status": prev_status,
						"new_status": prev_status,
					}
				)
				continue

			if prev_status == "PENDING":
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": "ALREADY_PENDING",
						"previous_status": prev_status,
						"new_status": prev_status,
					}
				)
				continue

			if prev_status not in (
				"RETRY_SEND",
				"RETRYABLE_FAILED",
				"PERMANENT_FAILED",
				"DEAD_LETTER_CLOUD",
				"BLOCKED_CLOUD",
				"SENDING",
				"PROCESSING",
			):
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": f"INELIGIBLE_STATUS:{prev_status}",
						"previous_status": prev_status,
						"new_status": prev_status,
					}
				)
				continue

			expected_fv = int(row.get("fence_version") or 0)
			new_hist = append_error_history(
				row.get("error_history"),
				ts=now_dt,
				action="MANUAL_RETRY",
				prev_status=prev_status,
				new_status="RETRY_SEND",
				error_category="MANUAL_RETRY",
				actor=actor,
				summary=clean_reason,
			)
			try:
				execute_fenced_update(
					f"""
					UPDATE {OUTBOX_TABLE} USE INDEX (PRIMARY)
					SET status = 'RETRY_SEND',
					    next_retry_at = %s,
					    locked_by = NULL,
					    claim_token = NULL,
					    locked_at = NULL,
					    lease_expires_at = NULL,
					    last_manual_retry_by = %s,
					    last_manual_retry_at = %s,
					    error_history = %s,
					    fence_version = COALESCE(fence_version, 0) + 1
					WHERE name = %s
					  AND status = %s
					  AND COALESCE(fence_version, 0) = %s
					""",
					(now_dt, actor, now_dt, new_hist, nm, prev_status, expected_fv),
					expected_rows=1,
					context=f"bulk_retry_outbox:{nm}",
				)
				results.append(
					{
						"name": nm,
						"status": "QUEUED",
						"reason": clean_reason,
						"previous_status": prev_status,
						"new_status": "RETRY_SEND",
						"event_id": row["event_id"],
						"seq_id": row["seq_id"],
					}
				)
			except FencingLostError:
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": "CONCURRENT_STATE_CHANGE",
						"previous_status": prev_status,
						"new_status": None,
					}
				)

	queued_cnt = sum(1 for r in results if r["status"] == "QUEUED")
	rejected_cnt = sum(1 for r in results if r["status"] == "REJECTED")
	return {
		"summary": {"requested": len(requested_names), "queued": queued_cnt, "rejected": rejected_cnt},
		"results": results,
	}


@frappe.whitelist()
def bulk_retry_inbox_events(
	names: Any,
	reason: str | None = None,
	allow_dead_letter: int | bool = 0,
) -> dict[str, Any]:
	"""Safely retry eligible Branch Sync Inbox records without bypassing dependencies or replaying accounting."""
	frappe.has_permission("Branch Sync Inbox", "write", throw=True)
	requested_names = _parse_names_arg(names)
	if not requested_names:
		frappe.throw("Select at least one Branch Sync Inbox record.")

	allow_dlq = cint(allow_dead_letter) == 1
	if allow_dlq and "System Manager" not in frappe.get_roles():
		raise frappe.PermissionError("System Manager role is required to reopen DEAD_LETTER Inbox records.")

	now_dt = now_datetime().replace(microsecond=0) if isinstance(now_datetime(), datetime) else now_datetime()
	actor = frappe.session.user or "Administrator"
	clean_reason = redact_sensitive_text(reason or "Manual operator bulk retry", max_len=300) or "Manual operator bulk retry"

	results: list[dict[str, Any]] = []
	unique_names: list[str] = []
	seen: set[str] = set()
	for nm in requested_names:
		if nm in seen:
			results.append(
				{
					"name": nm,
					"status": "REJECTED",
					"reason": "DUPLICATE_SELECTION",
					"previous_status": None,
					"new_status": None,
				}
			)
			continue
		seen.add(nm)
		unique_names.append(nm)

	dlq_candidates: list[dict[str, Any]] = []

	with strict_sync_transaction(max_statement_time=20, idle_tx_timeout=40):
		placeholders = ", ".join(["%s"] * len(unique_names))
		locked_rows = frappe.db.sql(
			f"""
			SELECT name, event_id, branch_id, branch_seq_id, status, failed_stage,
			       locked_by, claim_token, lease_expires_at, fence_version, error_history
			FROM {INBOX_TABLE} USE INDEX (PRIMARY)
			WHERE name IN ({placeholders})
			ORDER BY name ASC
			FOR UPDATE SKIP LOCKED
			""",
			tuple(unique_names),
			as_dict=True,
		)
		locked_by_name = {r["name"]: r for r in locked_rows}
		present_rows = {
			r[0]
			for r in frappe.db.sql(
				f"SELECT name FROM {INBOX_TABLE} WHERE name IN ({placeholders})",
				tuple(unique_names),
			)
		}

		for nm in unique_names:
			row = locked_by_name.get(nm)
			if not row:
				rej_reason = "ACTIVE_WORKER_LOCK" if nm in present_rows else "NOT_FOUND"
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": rej_reason,
						"previous_status": None,
						"new_status": None,
					}
				)
				continue

			prev_status = str(row.get("status") or "")
			if prev_status in ("PROCESSED", "STAGE2_DONE"):
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": "ALREADY_PROCESSED_NO_REPLAY",
						"previous_status": prev_status,
						"new_status": prev_status,
					}
				)
				continue

			if prev_status == "BLOCKED_BY_DEPENDENCY":
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": "DEPENDENCY_BLOCKED_UNBLOCK_UPSTREAM_FIRST",
						"previous_status": prev_status,
						"new_status": prev_status,
					}
				)
				continue

			lease_exp = _coerce_dt(row.get("lease_expires_at"))
			if prev_status in ("STAGE2_PROCESSING", "STAGE3_PROCESSING", "PROCESSING") and row.get("locked_by") and lease_exp and lease_exp > now_dt:
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": "ACTIVE_LEASE",
						"previous_status": prev_status,
						"new_status": prev_status,
					}
				)
				continue

			if prev_status == "DEAD_LETTER":
				if not allow_dlq:
					results.append(
						{
							"name": nm,
							"status": "REJECTED",
							"reason": "DEAD_LETTER_REQUIRES_EXPLICIT_REOPEN",
							"previous_status": prev_status,
							"new_status": prev_status,
						}
					)
				else:
					dlq_candidates.append(row)
				continue

			if prev_status not in ("STAGE2_RETRY_WAIT", "STAGE3_RETRY_WAIT", "FAILED"):
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": f"INELIGIBLE_STATUS:{prev_status}",
						"previous_status": prev_status,
						"new_status": prev_status,
					}
				)
				continue

			target_status = (
				prev_status
				if prev_status in ("STAGE2_RETRY_WAIT", "STAGE3_RETRY_WAIT")
				else ("STAGE2_DONE" if row.get("failed_stage") == "STAGE3" else "RECEIVED")
			)
			expected_fv = int(row.get("fence_version") or 0)
			new_hist = append_error_history(
				row.get("error_history"),
				ts=now_dt,
				action="MANUAL_RETRY",
				prev_status=prev_status,
				new_status=target_status,
				error_category="MANUAL_RETRY",
				actor=actor,
				summary=clean_reason,
			)
			try:
				execute_fenced_update(
					f"""
					UPDATE {INBOX_TABLE} USE INDEX (PRIMARY)
					SET status = %s,
					    next_retry_at = %s,
					    locked_by = NULL,
					    claim_token = NULL,
					    locked_at = NULL,
					    lease_expires_at = NULL,
					    last_manual_retry_by = %s,
					    last_manual_retry_at = %s,
					    error_history = %s,
					    fence_version = COALESCE(fence_version, 0) + 1,
					    modified = %s
					WHERE name = %s
					  AND status = %s
					  AND COALESCE(fence_version, 0) = %s
					""",
					(target_status, now_dt, actor, now_dt, new_hist, now_dt, nm, prev_status, expected_fv),
					expected_rows=1,
					context=f"bulk_retry_inbox:{nm}",
				)
				results.append(
					{
						"name": nm,
						"status": "QUEUED",
						"reason": clean_reason,
						"previous_status": prev_status,
						"new_status": target_status,
					}
				)
			except FencingLostError:
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": "CONCURRENT_STATE_CHANGE",
						"previous_status": prev_status,
						"new_status": None,
					}
				)

	# Process DLQ reopen outside the outer batch lock via canonical L3->L7->L10 helper
	for row in dlq_candidates:
		nm = row["name"]
		try:
			reopened_ok = reopen_dead_letter_event_and_enqueue_unblock(nm, now=now_dt)
			if not reopened_ok and frappe.db.get_value("Branch Sync Inbox", nm, "status") == "DEAD_LETTER":
				results.append(
					{
						"name": nm,
						"status": "REJECTED",
						"reason": "DLQ_REOPEN_FAILED_OR_NO_LONGER_DLQ",
						"previous_status": "DEAD_LETTER",
						"new_status": "DEAD_LETTER",
					}
				)
				continue

			new_status = str(frappe.db.get_value("Branch Sync Inbox", nm, "status") or "")
			cur_hist = frappe.db.get_value("Branch Sync Inbox", nm, "error_history")
			new_hist = append_error_history(
				cur_hist,
				ts=now_dt,
				action="MANUAL_DLQ_REOPEN",
				prev_status="DEAD_LETTER",
				new_status=new_status,
				error_category="MANUAL_DLQ_REOPEN",
				actor=actor,
				summary=clean_reason,
			)
			frappe.db.sql(
				f"""
				UPDATE {INBOX_TABLE} USE INDEX (PRIMARY)
				SET last_manual_retry_by = %s,
				    last_manual_retry_at = %s,
				    error_history = %s
				WHERE name = %s
				""",
				(actor, now_dt, new_hist, nm),
			)
			frappe.db.commit()
			results.append(
				{
					"name": nm,
					"status": "QUEUED",
					"reason": clean_reason,
					"previous_status": "DEAD_LETTER",
					"new_status": new_status,
				}
			)
		except Exception as exc:
			results.append(
				{
					"name": nm,
					"status": "REJECTED",
					"reason": redact_sensitive_text(f"DLQ_REOPEN_ERROR:{exc}", max_len=200),
					"previous_status": "DEAD_LETTER",
					"new_status": "DEAD_LETTER",
				}
			)

	queued_cnt = sum(1 for r in results if r["status"] == "QUEUED")
	rejected_cnt = sum(1 for r in results if r["status"] == "REJECTED")
	return {
		"summary": {"requested": len(requested_names), "queued": queued_cnt, "rejected": rejected_cnt},
		"results": results,
	}


@frappe.whitelist()
def export_sync_logs(
	doctype: str,
	names: Any = None,
	filters: Any = None,
	file_format: str = "csv",
) -> dict[str, Any]:
	"""Generate sanitized UTF-8 CSV or Excel-compatible export excluding secrets and raw payloads."""
	if doctype not in ("Branch Sync Outbox", "Branch Sync Inbox"):
		frappe.throw("Export is only supported for Branch Sync Outbox and Branch Sync Inbox.")

	frappe.has_permission(doctype, "read", throw=True)
	frappe.has_permission(doctype, "export", throw=True)

	parsed_names = _parse_names_arg(names)
	parsed_filters = json.loads(filters) if isinstance(filters, str) and filters.strip() else (filters or {})
	if parsed_names:
		parsed_filters = {"name": ["in", parsed_names]}

	if doctype == "Branch Sync Outbox":
		default_branch = _get_configured_branch_id()
		rows = frappe.get_all(
			"Branch Sync Outbox",
			filters=parsed_filters,
			fields=[
				"branch_id",
				"event_id",
				"seq_id",
				"event_type",
				"source_doctype",
				"source_docname",
				"status",
				"cloud_status",
				"retry_count",
				"last_attempt_at",
				"next_retry_at",
				"error_category",
				"last_error_summary",
				"error_log",
				"cloud_docname",
				"consolidated_sales_invoice",
				"creation",
				"completed_at",
			],
			order_by="creation desc",
			limit_page_length=5000,
		)
		headers = [
			"Branch ID",
			"Event ID",
			"Sequence ID",
			"Event Type",
			"Source DocType",
			"Source Document",
			"Status",
			"Cloud Status",
			"Retry Count",
			"Last Attempt",
			"Next Retry",
			"Error Category",
			"Error Message",
			"Cloud Reference",
			"Consolidated Sales Invoice",
			"Created Time",
			"Completed Time",
		]
		matrix: list[list[Any]] = [headers]
		for r in rows:
			err_msg = r.get("last_error_summary") or r.get("error_log") or ""
			matrix.append(
				[
					sanitize_csv_cell(r.get("branch_id") or default_branch),
					sanitize_csv_cell(r.get("event_id")),
					r.get("seq_id") if r.get("seq_id") is not None else "",
					sanitize_csv_cell(r.get("event_type")),
					sanitize_csv_cell(r.get("source_doctype")),
					sanitize_csv_cell(r.get("source_docname")),
					sanitize_csv_cell(r.get("status")),
					sanitize_csv_cell(r.get("cloud_status")),
					int(r.get("retry_count") or 0),
					_fmt_dt(r.get("last_attempt_at")),
					_fmt_dt(r.get("next_retry_at")),
					sanitize_csv_cell(r.get("error_category")),
					sanitize_csv_cell(err_msg),
					sanitize_csv_cell(r.get("cloud_docname")),
					sanitize_csv_cell(r.get("consolidated_sales_invoice")),
					_fmt_dt(r.get("creation")),
					_fmt_dt(r.get("completed_at")),
				]
			)
	else:
		rows = frappe.get_all(
			"Branch Sync Inbox",
			filters=parsed_filters,
			fields=[
				"branch_id",
				"event_id",
				"branch_seq_id",
				"event_type",
				"source_doctype",
				"source_docname",
				"status",
				"failed_stage",
				"retry_count",
				"last_attempt_at",
				"next_retry_at",
				"error_category",
				"last_error_summary",
				"blocked_reason_summary",
				"error_log",
				"remote_docname",
				"consolidated_sales_invoice",
				"creation",
				"processed_at",
			],
			order_by="creation desc",
			limit_page_length=5000,
		)
		headers = [
			"Branch ID",
			"Event ID",
			"Sequence ID",
			"Event Type",
			"Source DocType",
			"Source Document",
			"Status",
			"Failed Stage",
			"Retry Count",
			"Last Attempt",
			"Next Retry",
			"Error Category",
			"Error Message",
			"Cloud Reference",
			"Consolidated Sales Invoice",
			"Created Time",
			"Completed Time",
		]
		matrix = [headers]
		for r in rows:
			err_msg = r.get("last_error_summary") or r.get("blocked_reason_summary") or r.get("error_log") or ""
			matrix.append(
				[
					sanitize_csv_cell(r.get("branch_id")),
					sanitize_csv_cell(r.get("event_id")),
					r.get("branch_seq_id") if r.get("branch_seq_id") is not None else "",
					sanitize_csv_cell(r.get("event_type")),
					sanitize_csv_cell(r.get("source_doctype")),
					sanitize_csv_cell(r.get("source_docname")),
					sanitize_csv_cell(r.get("status")),
					sanitize_csv_cell(r.get("failed_stage")),
					int(r.get("retry_count") or 0),
					_fmt_dt(r.get("last_attempt_at")),
					_fmt_dt(r.get("next_retry_at")),
					sanitize_csv_cell(r.get("error_category")),
					sanitize_csv_cell(err_msg),
					sanitize_csv_cell(r.get("remote_docname")),
					sanitize_csv_cell(r.get("consolidated_sales_invoice")),
					_fmt_dt(r.get("creation")),
					_fmt_dt(r.get("processed_at")),
				]
			)

	fmt = (file_format or "csv").strip().lower()
	slug = doctype.lower().replace(" ", "_")
	if fmt in ("xlsx", "excel"):
		xlsx_bytes = make_xlsx(matrix, doctype[:31]).getvalue()
		return {
			"format": "xlsx",
			"filename": f"{slug}_logs.xlsx",
			"mimetype": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
			"content": xlsx_bytes,
			"row_count": len(matrix) - 1,
		}

	buf = io.StringIO()
	writer = csv.writer(buf)
	writer.writerows(matrix)
	csv_bytes = ("\ufeff" + buf.getvalue()).encode("utf-8")
	return {
		"format": "csv",
		"filename": f"{slug}_logs.csv",
		"mimetype": "text/csv; charset=utf-8",
		"content": csv_bytes,
		"row_count": len(matrix) - 1,
	}


@frappe.whitelist()
def download_sync_logs(
	doctype: str,
	names: Any = None,
	filters: Any = None,
	file_format: str = "csv",
) -> None:
	"""Stream sanitized CSV or XLSX export directly as a browser file download."""
	result = export_sync_logs(doctype=doctype, names=names, filters=filters, file_format=file_format)
	frappe.response["filename"] = result["filename"]
	frappe.response["filecontent"] = result["content"]
	frappe.response["type"] = "download"
	frappe.response["display_content_as"] = "attachment"

